"""REST client handling, including GoogleAdsStream base class."""

from datetime import datetime, timedelta, timezone
from backports.cached_property import cached_property
from typing import Any, Dict, Optional
import json
import logging
import re
import uuid

import requests
from singer_sdk.authenticators import OAuthAuthenticator
from singer_sdk.streams import RESTStream

from tap_googleads.auth import GoogleAdsAuthenticator, ProxyGoogleAdsAuthenticator

from pendulum import parse
import typing as t
import singer_sdk._singerlib as singer
from singer_sdk.helpers._catalog import pop_deselected_record_properties
from singer_sdk.helpers._typing import (
    conform_record_data_types,
)
from singer_sdk.helpers._util import utc_now


def lift_deep_properties(record: dict, schema: dict, max_depth: int) -> dict:
    """Copy nested values the flattener would lose onto their flattened schema names.

    The SDK flattens a record only `max_depth` levels down; anything deeper becomes one JSON
    string named after the level it stopped at (adGroupAd__ad__responsiveSearchAd). Schemas here
    declare the deeper names (adGroupAd__ad__responsiveSearchAd__path1), so that string matched no
    property and was dropped: those columns always loaded null. For every declared property more
    than `max_depth` levels down, read its value from the nested record and set it on the record's
    top level under the declared name, where the flattener keeps it as is (lists and objects as
    JSON strings, like the shallower ones).
    """
    for name in (schema or {}).get("properties", {}):
        parts = name.split("__")
        if len(parts) <= max_depth + 1 or name in record:
            continue
        node: t.Any = record
        for part in parts:
            if not isinstance(node, dict) or part not in node:
                node = None
                break
            node = node[part]
        if node is not None:
            record[name] = node
    return record


class ResumableAPIError(Exception):
    def __init__(self, message: str, response: requests.Response) -> None:
        super().__init__(message)
        self.response = response


# A request the tap gave up on is logged as one line, "REQUEST FAILED {json}" (the runner's
# connector reads it: aria-singer-taps singer_connector/errors.py request_failure): which request
# (stream, customer, dates) and what Google returned (HTTP status, gRPC status, and its error code,
# e.g. authorizationError.USER_PERMISSION_DENIED). Never a token, the query or a record value.
REQUEST_FAILED_MARKER = "REQUEST FAILED"
_CUSTOMER_IN_URL = re.compile(r"/customers/(\d+)")
_REASON = re.compile(r"[A-Za-z0-9_.]{1,80}")
_GRPC_STATUS = re.compile(r"[A-Z_]{1,40}")


def google_error(response: Optional[requests.Response]) -> Dict[str, Any]:
    """Google's error body ({"error": {...}}; searchStream sends it in a list), else {}."""
    if response is None:
        return {}
    try:
        body = response.json()
    except Exception:
        return {}
    if isinstance(body, list):
        body = body[0] if body else {}
    error = body.get("error") if isinstance(body, dict) else None
    return error if isinstance(error, dict) else {}


def google_error_code(error: Dict[str, Any]) -> Optional[str]:
    """The first Google Ads error code in the error's details, as <family>.<CODE>
    (errorCode {"authorizationError": "USER_PERMISSION_DENIED"} ->
    "authorizationError.USER_PERMISSION_DENIED"), else None."""
    for detail in error.get("details") or []:
        if not isinstance(detail, dict):
            continue
        for item in detail.get("errors") or []:
            code = item.get("errorCode") if isinstance(item, dict) else None
            if not isinstance(code, dict):
                continue
            for family, value in code.items():
                if isinstance(value, str):
                    reason = f"{family}.{value}"
                    if _REASON.fullmatch(reason):
                        return reason
    return None


def request_failure(
    response: Optional[requests.Response],
    *,
    stream: str,
    customer_id: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    attempts: Optional[int] = None,
) -> Dict[str, Any]:
    """The REQUEST FAILED fields for a failed response: tap, stream, account_id (the customer the
    request was for: its URL's, else the given one), start_date / end_date, status, grpc_status,
    reason (Google's error code) and attempts; only those known."""
    found: Dict[str, Any] = {"tap": "tap-googleads", "stream": stream}
    url = getattr(getattr(response, "request", None), "url", None) or getattr(response, "url", None) or ""
    match = _CUSTOMER_IN_URL.search(str(url))
    account = match.group(1) if match else (_sanitise_customer_id(str(customer_id)) if customer_id else None)
    if account and account.isdigit():
        found["account_id"] = account
    if start_date and end_date:
        found["start_date"] = start_date
        found["end_date"] = end_date
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        found["status"] = status
    error = google_error(response)
    grpc_status = error.get("status")
    if isinstance(grpc_status, str) and _GRPC_STATUS.fullmatch(grpc_status):
        found["grpc_status"] = grpc_status
    reason = google_error_code(error)
    if reason:
        found["reason"] = reason
    if attempts:
        found["attempts"] = attempts
    return found


class GoogleAdsStream(RESTStream):
    """GoogleAds stream class."""

    url_base = "https://googleads.googleapis.com/v26"
    rest_method = "POST"
    records_jsonpath = "$[*]"  # Or override `parse_response`.
    next_page_token_jsonpath = "$.nextPageToken"  # Or override `get_next_page_token`.
    _LOG_REQUEST_METRIC_URLS: bool = True
    
    # Class variable to store the run_id shared across all streams
    _shared_run_id = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if self.config.get("customer_id"):
            self._config["customer_ids"] = [_sanitise_customer_id(self.config.get("customer_id"))]
        elif self.config.get("customer_ids"):
            raw_customer_ids = self.config.get("customer_ids").split(",")
            self._config["customer_ids"] = list(map(_sanitise_customer_id, raw_customer_ids))
        
        # Generate a unique run_id for this tap run if not already set
        if GoogleAdsStream._shared_run_id is None:
            GoogleAdsStream._shared_run_id = int(datetime.now().timestamp() * 1000)

    @property
    def run_id(self) -> int:
        """Return the unique run_id for this tap run."""
        return GoogleAdsStream._shared_run_id

    def response_error_message(self, response: requests.Response) -> str:
        """Build error message for invalid http statuses.

        WARNING - Override this method when the URL path may contain secrets or PII

        Args:
            response: A :class:`requests.Response` object.

        Returns:
            str: The error message
        """
        base_msg = super().response_error_message(response)
        try:
            error = response.json()["error"]
            main_message = (
                f"Error {error['code']}: {error['message']} ({error['status']})"
            )

            if "details" in error and error["details"]:
                detail = error["details"][0]
                if "errors" in detail and detail["errors"]:
                    error_detail = detail["errors"][0]
                    detailed_message = error_detail.get("message", "")
                    request_id = detail.get("requestId", "")

                    return f"{base_msg}. {main_message}\nDetails: {detailed_message}\nRequest ID: {request_id}"

            return base_msg + main_message
        except Exception:
            return base_msg

    @cached_property
    def authenticator(self) -> OAuthAuthenticator:
        """Return a new authenticator object."""
        # The refresh token and client secret go in the POST body, never in the URL: a failed
        # refresh raises requests' HTTPError, whose text ("... for url: <url>") reaches the logs.
        base_auth_url = "https://www.googleapis.com/oauth2/v4/token"

        client_id = self.config.get("client_id", None)
        client_secret = self.config.get("client_secret", None)
        refresh_token = self.config.get("refresh_token", None)

        if client_id and client_secret and refresh_token:
            return GoogleAdsAuthenticator(
                stream=self,
                auth_endpoint=base_auth_url,
                auth_body={
                    "refresh_token": refresh_token,
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "grant_type": "refresh_token",
                },
            )

        auth_body = {}
        auth_headers = {}

        auth_body["refresh_token"] = self.config.get("refresh_token")
        auth_body["grant_type"] = "refresh_token"

        auth_headers["authorization"] = self.config.get("refresh_proxy_url_auth")
        auth_headers["Content-Type"] = "application/json"
        auth_headers["Accept"] = "application/json"

        return ProxyGoogleAdsAuthenticator(
            stream=self,
            auth_endpoint=self.config.get("refresh_proxy_url"),
            auth_body=auth_body,
            auth_headers=auth_headers,
        )

    @property
    def http_headers(self) -> dict:
        """Return the http headers needed."""
        headers = {}
        if "user_agent" in self.config:
            headers["User-Agent"] = self.config.get("user_agent")
        headers["developer-token"] = self.config["developer_token"]
        return headers

    def get_login_customer_id(self, context: Optional[dict] = None) -> Optional[str]:
        """Return login-customer-id for a request.

        When ``login_customer_id`` is set in config, that value is always used
        (manager/MCC access). Otherwise the current partition's ``customer_id``
        is used so unrelated standalone accounts can sync in one job.
        """
        if self.config.get("login_customer_id"):
            return _sanitise_customer_id(self.config.get("login_customer_id"))

        if context and context.get("customer_id"):
            return _sanitise_customer_id(str(context["customer_id"]))

        customer_ids = self.customer_ids
        if customer_ids:
            return customer_ids[0]

        return None

    def prepare_request(self, context, next_page_token):
        """Attach a context-aware login-customer-id header to each request."""
        prepared_request = super().prepare_request(context, next_page_token)
        login_customer_id = self.get_login_customer_id(context)
        if login_customer_id:
            prepared_request.headers["login-customer-id"] = login_customer_id
        return prepared_request

    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params: dict = {}
        if next_page_token:
            params["pageToken"] = next_page_token
        if self.replication_key:
            params["sort"] = "asc"
            params["order_by"] = self.replication_key
        return params

    # The customer whose records are being read (start_dates_by_customer): partitions run one at a time.
    _date_customer: Optional[str] = None
    # Per customer, its longest conversion window in days (lookback_by_conversion_window), read once
    # per tap run and shared by every stream; None when it couldn't be read.
    _conversion_windows: Dict[str, Optional[int]] = {}
    # Report streams (ReportsStream) read their customer's window; the account listings don't.
    uses_conversion_window: bool = False

    CONVERSION_WINDOW_QUERY = (
        "SELECT conversion_action.click_through_lookback_window_days FROM conversion_action "
        "WHERE conversion_action.status = 'ENABLED'"
    )

    def conversion_window_days(self, context: Optional[dict]) -> Optional[int]:
        """The context's customer's longest conversion window (its enabled conversion actions'
        click-through lookback window), in days. Read once per customer; a failed read logs a
        warning and leaves the customer's window as configured."""
        customer = self._date_customer
        if not customer:
            return None
        if customer in GoogleAdsStream._conversion_windows:
            return GoogleAdsStream._conversion_windows[customer]
        days: Optional[int] = None
        try:
            headers = {**self.http_headers, **self.authenticator.auth_headers, "Content-Type": "application/json"}
            login = self.get_login_customer_id(context)
            if login:
                headers["login-customer-id"] = login
            url = f"{self.url_base}/customers/{customer}/googleAds:search"
            token = None
            while True:
                body = {"query": self.CONVERSION_WINDOW_QUERY}
                if token:
                    body["pageToken"] = token
                response = requests.post(url, headers=headers, json=body, timeout=60)
                if response.status_code != 200:
                    raise RuntimeError(self.response_error_message(response))
                data = response.json()
                for row in data.get("results") or []:
                    value = (row.get("conversionAction") or {}).get("clickThroughLookbackWindowDays")
                    if value is not None:
                        days = max(days or 0, int(value))
                token = data.get("nextPageToken")
                if not token:
                    break
            self.logger.info("Customer %s: longest conversion window %s days", customer, days)
        except Exception as exc:  # the configured window still applies
            self.logger.warning("Customer %s: couldn't read its conversion windows (%s); its lookback is as configured", customer, exc)
            days = None
        GoogleAdsStream._conversion_windows[customer] = days
        return days

    def get_records(self, context):
        """Get records from the stream."""
        self.logger.debug("Starting get_records for stream: %s", self.name)
        self._date_customer = _sanitise_customer_id(str(context["customer_id"])) if context and context.get("customer_id") else None
        if self.uses_conversion_window and self.config.get("lookback_by_conversion_window") and not self.stream_window():
            self.conversion_window_days(context)
        try:
            for record in super().get_records(context):
                yield record
        except ResumableAPIError as e:
            self.logger.error("ResumableAPIError in get_records: %s", str(e))
            self.logger.warning(e)
        except Exception as e:
            self.logger.error("Unexpected error in get_records: %s", str(e))
            raise

    @property
    def gaql(self):
        raise NotImplementedError

    # The query goes in the request body; streams whose queries can be long (IN lists of ids) leave
    # it out of the URL too.
    query_in_url: bool = True
    # A query run instead of gaql (search()), while set.
    _query_override: Optional[str] = None

    @property
    def path(self) -> str:
        # Paramas
        path = "/customers/{customer_id}/googleAds:search"
        if not self.query_in_url:
            return path
        return path + "?query=" + self.current_query()

    def current_query(self) -> str:
        return self._query_override if self._query_override is not None else self.gaql

    def search(self, context: Optional[dict], query: str):
        """The raw rows of one GAQL query for the context's customer, every page (records_jsonpath
        rows, before post_process). Errors raise as for the stream's own query."""
        saved = self._query_override
        self._query_override = query
        try:
            yield from self.request_records(context)
        finally:
            self._query_override = saved

    def stream_window(self) -> Dict[str, Any]:
        """This stream's own window from the runner (config stream_windows[<stream>]: start_date,
        end_date), or {}. A stream with one ignores start_date, end_date and start_dates_by_customer:
        the runner set it from the stream's sync policy (e.g. a rolling window of the last N days)."""
        return dict((self.config.get("stream_windows") or {}).get(self.name) or {})

    def _start_value(self) -> datetime:
        """The first day for the customer being read: the stream's own window when the runner gave
        one, else start_dates_by_customer[customer_id] when set (an account re-read further back
        for its own conversion window), else start_date."""
        by_customer = self.config.get("start_dates_by_customer") or {}
        window = self.stream_window().get("start_date")
        raw = window
        if not raw:
            raw = by_customer.get(self._date_customer) if self._date_customer else None
        raw = raw or self.config["start_date"]
        try:
            start = datetime.fromisoformat(str(raw))
        except Exception:
            start = datetime.strptime(str(raw), "%Y-%m-%dT%H:%M:%SZ")
        # lookback_by_conversion_window: a customer whose conversions land later re-reads its
        # longest conversion window, when that reaches further back.
        days = GoogleAdsStream._conversion_windows.get(self._date_customer) if self._date_customer else None
        if not window and days and self.config.get("lookback_by_conversion_window"):
            today = datetime.now(timezone.utc).replace(tzinfo=None)
            reach = datetime(today.year, today.month, today.day) - timedelta(days=days)
            if reach < start.replace(tzinfo=None):
                start = reach
        return start

    @property
    def start_date(self):
        return self._start_value().strftime(r"'%Y-%m-%d'")

    def _end_raw(self) -> Optional[str]:
        return self.stream_window().get("end_date") or self.config.get("end_date")

    @cached_property
    def end_date(self):
        raw = self._end_raw()
        return parse(raw).strftime(r"'%Y-%m-%d'") if raw else datetime.now().strftime(r"'%Y-%m-%d'")

    @property
    def week_start_date(self):
        """Convert start_date to the Monday of that week for weekly reporting."""
        start_date = self._start_value()
        # Get the Monday of the week containing start_date
        monday = start_date - timedelta(days=start_date.weekday())
        return monday.strftime(r"'%Y-%m-%d'")

    @cached_property
    def week_end_date(self):
        """Convert end_date to the Monday of that week for weekly reporting."""
        end_date = parse(self._end_raw()) if self._end_raw() else datetime.now()
        # Get the Monday of the week containing end_date
        monday = end_date - timedelta(days=end_date.weekday())
        return monday.strftime(r"'%Y-%m-%d'")

    @property
    def month_start_date(self):
        """Convert start_date to the first day of that month for monthly reporting."""
        start_date = self._start_value()
        # Get the first day of the month
        first_day = start_date.replace(day=1)
        return first_day.strftime(r"'%Y-%m-%d'")

    @cached_property
    def month_end_date(self):
        """Convert end_date to the first day of that month for monthly reporting."""
        end_date = parse(self._end_raw()) if self._end_raw() else datetime.now()
        # Get the first day of the month
        first_day = end_date.replace(day=1)
        return first_day.strftime(r"'%Y-%m-%d'")

    @cached_property
    def customer_ids(self):
        customer_ids = self.config.get("customer_ids")
        customer_id = self.config.get("customer_id")

        if customer_ids is None:
            if customer_id is None:
                return
            customer_ids = [customer_id]

        return list(map(_sanitise_customer_id, customer_ids))

    @property
    def login_customer_id(self):
        """Return login-customer-id when no request context is available."""
        return self.get_login_customer_id(None)


    def _generate_record_messages(
        self,
        record: dict,
    ) -> t.Generator[singer.RecordMessage, None, None]:
        """Write out a RECORD message.

        Args:
            record: A single stream record.

        Yields:
            Record message objects.
        """
        # Add run_id to every record
        record['run_id'] = self.run_id
        if self.config.get("flattening_enabled"):
            lift_deep_properties(
                record, self.schema, int(self.config.get("flattening_max_depth") or 0)
            )

        for stream_map in self.stream_maps:
            mapped_record = stream_map.transform(record)
            pop_deselected_record_properties(mapped_record, self.schema, self.mask, self.logger)
            mapped_record = conform_record_data_types(
                stream_name=self.name,
                record=mapped_record,
                schema=self.schema,
                level=self.TYPE_CONFORMANCE_LEVEL,
                logger=self.logger,
            )
            # Emit record if not filtered
            if mapped_record is not None:
                yield singer.RecordMessage(
                    stream=stream_map.stream_alias,
                    record=mapped_record,
                    version=None,
                    time_extracted=utc_now(),
                )

    def prepare_request_payload(self, context: Optional[dict], next_page_token: Optional[Any]) -> Optional[dict]:
        """Prepare the data payload for the REST API request.

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary with the JSON body for a POST request.
        """
        if hasattr(self, 'path') and 'googleAds:search' in self.path:
            try:
                return {"query": self.current_query()}
            except NotImplementedError:
                return None
        return None

    # The request being sent and how many times it has been (retries send the same one again).
    _sending: Any = None
    _sends: int = 0

    def _request(self, prepared_request, context):
        """Send the request; a failed response stays on the error (response, attempts) for its
        REQUEST FAILED line."""
        if prepared_request is not self._sending:
            self._sending, self._sends = prepared_request, 0
        self._sends += 1
        try:
            return super()._request(prepared_request, context)
        except Exception as exc:
            if not hasattr(exc, "attempts"):
                try:
                    exc.attempts = self._sends  # type: ignore[attr-defined]
                except Exception:
                    pass
            raise

    def validate_response(self, response: requests.Response) -> None:
        """As the SDK's, with the failed response kept on the error it raises."""
        try:
            super().validate_response(response)
        except Exception as exc:
            if getattr(exc, "response", None) is None:
                try:
                    exc.response = response  # type: ignore[attr-defined]
                except Exception:
                    pass
            raise

    def request_failure_handled(self, exc: BaseException) -> bool:
        """Whether this stream carries on past this failed request (no REQUEST FAILED line: the
        run doesn't fail on it). ResumableAPIError is always handled (get_records logs it)."""
        return isinstance(exc, ResumableAPIError)

    def request_dates(self) -> Optional[tuple]:
        """The (first, last) day the current query asks for (ISO), when it is a dated query."""
        try:
            query = self.current_query()
        except Exception:
            return None
        pairs = (
            ("start_date", "end_date"),
            ("week_start_date", "week_end_date"),
            ("month_start_date", "month_end_date"),
        )
        for lower, upper in pairs:
            try:
                first, last = getattr(self, lower), getattr(self, upper)
            except Exception:
                continue
            if isinstance(first, str) and isinstance(last, str) and first in query and last in query:
                return first.strip("'"), last.strip("'")
        return None

    def log_request_failure(self, exc: BaseException, context: Optional[dict]) -> None:
        """One REQUEST FAILED line for a request the run fails on."""
        response = getattr(exc, "response", None)
        if response is None or self.request_failure_handled(exc):
            return
        dates = self.request_dates() or (None, None)
        detail = request_failure(
            response,
            stream=self.name,
            customer_id=(context or {}).get("customer_id"),
            start_date=dates[0],
            end_date=dates[1],
            attempts=getattr(exc, "attempts", None),
        )
        self.logger.error("%s %s", REQUEST_FAILED_MARKER, json.dumps(detail))

    def request_records(self, context):
        """Request records, with the request described at DEBUG (never its secrets)."""
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug(
                "Request: stream=%s customer_id=%s login_customer_id=%s %s %s headers=%s params=%s",
                self.name,
                context.get("customer_id") if context else None,
                self.get_login_customer_id(context),
                self.rest_method,
                self.get_url(context),
                redact_headers(self.http_headers),
                self.get_url_params(context, None),
            )
            if hasattr(self, "path") and "googleAds:search" in self.path:
                try:
                    self.logger.debug("GAQL query: %s", self.current_query())
                except NotImplementedError:
                    pass
        try:
            yield from super().request_records(context)
        except Exception as e:
            self.logger.error("Request failed for stream %s: %s", self.name, str(e))
            self.log_request_failure(e, context)
            raise


# Header names whose values are credentials (compared lower-case). login-customer-id is not a
# secret but is left out of header dumps too.
SECRET_HEADERS = frozenset(
    {"developer-token", "authorization", "proxy-authorization", "login-customer-id", "x-goog-api-key", "cookie"}
)


def redact_headers(headers: Optional[dict]) -> dict:
    """Headers safe to log: credential values replaced by "<redacted>"."""
    return {k: ("<redacted>" if str(k).lower() in SECRET_HEADERS else v) for k, v in (headers or {}).items()}


def _sanitise_customer_id(customer_id: str):
    return customer_id.replace("-", "").strip()
