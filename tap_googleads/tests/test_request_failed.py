"""A request the run fails on logs one REQUEST FAILED {json} line with Google's error code."""

import json
import logging
import re

import pytest
import responses

from tap_googleads.auth import GoogleAdsAuthenticator
from tap_googleads.client import REQUEST_FAILED_MARKER, google_error_code, request_failure
from tap_googleads.custom_reports import CustomReportStream
from tap_googleads.streams import CampaignReportsStream, CampaignsStream, CustomerHierarchyStream
from tap_googleads.tap import TapGoogleAds

TOKEN_URL = "https://www.googleapis.com/oauth2/v4/token"
SECRETS = {"client_secret": "CLIENTSECRET-x", "refresh_token": "REFRESHTOKEN-x", "developer_token": "DEVTOKEN-x"}
ACCESS_TOKEN = "ACCESSTOKEN-x"
CONFIG = {
    "client_id": "client-1",
    **SECRETS,
    "customer_ids": "1111111111,2222222222",
    "login_customer_id": "9999999999",
    "start_date": "2026-11-01",
    "end_date": "2026-11-30",
}
CUSTOMER = "2222222222"
SEARCH = re.compile(rf"https://googleads\.googleapis\.com/v26/customers/{CUSTOMER}/googleAds:search.*")


def google_ads_error(code, message, status, error_code, detail):
    """An error body as Google Ads sends it (REST: GoogleAdsFailure in error.details)."""
    return {
        "error": {
            "code": code,
            "message": message,
            "status": status,
            "details": [
                {
                    "@type": "type.googleapis.com/google.ads.googleads.v26.errors.GoogleAdsFailure",
                    "errors": [{"errorCode": error_code, "message": detail}],
                    "requestId": "Xy1AbCdEfGhIjKlMnOpQrS",
                }
            ],
        }
    }


USER_PERMISSION_DENIED = google_ads_error(
    403,
    "The caller does not have permission",
    "PERMISSION_DENIED",
    {"authorizationError": "USER_PERMISSION_DENIED"},
    "User doesn't have permission to access customer. Note: If you're accessing a client customer, the "
    "manager's customer id must be set in the 'login-customer-id' header. See "
    "https://developers.google.com/google-ads/api/docs/concepts/call-structure#cid",
)
CUSTOMER_NOT_ENABLED = google_ads_error(
    403,
    "The caller does not have permission",
    "PERMISSION_DENIED",
    {"authorizationError": "CUSTOMER_NOT_ENABLED"},
    "The customer account can't be accessed because it is not yet enabled or has been deactivated.",
)
QUERY_ERROR = google_ads_error(
    400,
    "Request contains an invalid argument.",
    "INVALID_ARGUMENT",
    {"queryError": "PROHIBITED_RESOURCE_TYPE_IN_SELECT_CLAUSE"},
    "The following resource types cannot be selected with the FROM clause resource: 'segments.date'.",
)


class Kept(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(record)


@pytest.fixture
def caplog():
    """The tap's own logger's records (it doesn't propagate to pytest's)."""
    kept = Kept()
    logger = logging.getLogger("tap-googleads")
    logger.addHandler(kept)
    kept.set_level = lambda level: None
    yield kept
    logger.removeHandler(kept)


@pytest.fixture(autouse=True)
def _fresh_authenticator():
    GoogleAdsAuthenticator._SingletonMeta__single_instance = None
    yield
    GoogleAdsAuthenticator._SingletonMeta__single_instance = None


def failed_lines(caplog):
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith(REQUEST_FAILED_MARKER + " ")]


def detail_of(line):
    return json.loads(line[len(REQUEST_FAILED_MARKER) + 1 :])


def run(stream_cls, body, status, caplog, **config):
    caplog.set_level(logging.INFO)
    responses.add(responses.POST, TOKEN_URL, json={"access_token": ACCESS_TOKEN, "expires_in": 3600})
    responses.add(responses.POST, SEARCH, json=body, status=status)
    tap = TapGoogleAds(config={**CONFIG, **config})
    stream = stream_cls(tap)
    with pytest.raises(Exception):
        list(stream.request_records({"customer_id": CUSTOMER}))
    return failed_lines(caplog)


@pytest.mark.parametrize(
    "body,status,grpc,reason",
    [
        (USER_PERMISSION_DENIED, 403, "PERMISSION_DENIED", "authorizationError.USER_PERMISSION_DENIED"),
        (CUSTOMER_NOT_ENABLED, 403, "PERMISSION_DENIED", "authorizationError.CUSTOMER_NOT_ENABLED"),
        (QUERY_ERROR, 400, "INVALID_ARGUMENT", "queryError.PROHIBITED_RESOURCE_TYPE_IN_SELECT_CLAUSE"),
    ],
)
@responses.activate
def test_report_request_failed_line(caplog, body, status, grpc, reason):
    lines = run(CampaignReportsStream, body, status, caplog)
    assert len(lines) == 1
    assert detail_of(lines[0]) == {
        "tap": "tap-googleads",
        "stream": "stream_campaign_report",
        "account_id": CUSTOMER,
        "start_date": "2026-11-01",
        "end_date": "2026-11-30",
        "status": status,
        "grpc_status": grpc,
        "reason": reason,
        "attempts": 1,
    }
    text = "\n".join(lines)
    for secret in [*SECRETS.values(), ACCESS_TOKEN, "segments.date >=", "from campaign", "login-customer-id", "requestId"]:
        assert secret not in text


@responses.activate
def test_undated_stream_has_no_dates(caplog):
    lines = run(CampaignsStream, USER_PERMISSION_DENIED, 403, caplog)
    detail = detail_of(lines[0])
    assert "start_date" not in detail and "end_date" not in detail
    assert detail["reason"] == "authorizationError.USER_PERMISSION_DENIED"


@responses.activate
def test_retried_server_error_counts_attempts(caplog, monkeypatch):
    import backoff

    monkeypatch.setattr(CampaignsStream, "backoff_wait_generator", lambda self: backoff.constant(interval=0))
    monkeypatch.setattr(CampaignsStream, "backoff_max_tries", lambda self: 3)
    body = {"error": {"code": 500, "message": "Internal error encountered.", "status": "INTERNAL"}}
    lines = run(CampaignsStream, body, 500, caplog)
    assert len(lines) == 1
    detail = detail_of(lines[0])
    assert detail["status"] == 500 and detail["grpc_status"] == "INTERNAL" and detail["attempts"] == 3
    assert "reason" not in detail


@responses.activate
def test_hierarchy_listing_logs_no_request_failed(caplog):
    caplog.set_level(logging.INFO)
    responses.add(responses.POST, TOKEN_URL, json={"access_token": ACCESS_TOKEN, "expires_in": 3600})
    responses.add(responses.POST, SEARCH, json=QUERY_ERROR, status=400)
    stream = CustomerHierarchyStream(TapGoogleAds(config=CONFIG))
    list(stream.get_records({"customer_ids": [CUSTOMER]}))
    assert failed_lines(caplog) == []


def test_custom_report_refused_query_is_handled():
    stream = CustomReportStream.__new__(CustomReportStream)
    stream._query_override = None

    class Refused(Exception):
        pass

    exc = Refused()
    exc.response = type("R", (), {"status_code": 400})()
    assert stream.request_failure_handled(exc)
    exc.response.status_code = 403
    assert not stream.request_failure_handled(exc)
    # A location-name query (search) is not the report's own.
    stream._query_override = "SELECT geo_target_constant.name FROM geo_target_constant"
    exc.response.status_code = 400
    assert not stream.request_failure_handled(exc)


def test_search_stream_list_body_and_codes():
    class Response:
        status_code = 403
        url = f"https://googleads.googleapis.com/v26/customers/{CUSTOMER}/googleAds:searchStream"

        def json(self):
            return [{"error": {**CUSTOMER_NOT_ENABLED["error"]}}]

    detail = request_failure(Response(), stream="s")
    assert detail["account_id"] == CUSTOMER
    assert detail["reason"] == "authorizationError.CUSTOMER_NOT_ENABLED"
    assert google_error_code({"details": [{"errors": [{"errorCode": {"customerError": "CUSTOMER_NOT_ACTIVE"}}]}]}) == (
        "customerError.CUSTOMER_NOT_ACTIVE"
    )
    assert google_error_code({}) is None
    assert google_error_code({"details": [{"errors": [{"errorCode": {"x": "has space"}}]}]}) is None
