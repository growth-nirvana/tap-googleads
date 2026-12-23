"""Stream type classes for tap-googleads."""

from __future__ import annotations

import copy
import datetime
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional
import json
import re

from singer_sdk import typing as th  # JSON Schema typing helpers

from tap_googleads.client import GoogleAdsStream, ResumableAPIError, _sanitise_customer_id
from pendulum import parse

if TYPE_CHECKING:
    from singer_sdk.helpers.types import Context, Record

SCHEMAS_DIR = Path(__file__).parent / Path("./schemas")


def _pick_ad_asset_text(assets, preferred_pinned_field=None):
    """Return text from RSA/RDA asset lists, preferring a pinned slot when set."""
    if not assets:
        return None
    if preferred_pinned_field:
        for asset in assets:
            text = asset.get("text")
            if text and asset.get("pinnedField") == preferred_pinned_field:
                return text
    for asset in assets:
        text = asset.get("text")
        if text:
            return text
    return None


def _resolve_ad_headline(ad: Dict[str, Any]):
    """Pick a representative headline across common Google Ads ad types."""
    if not ad:
        return None
    text_ad = ad.get("textAd") or {}
    if text_ad.get("headline"):
        return text_ad["headline"]
    expanded_text_ad = ad.get("expandedTextAd") or {}
    for key in ("headlinePart1", "headlinePart2", "headlinePart3"):
        if expanded_text_ad.get(key):
            return expanded_text_ad[key]
    responsive_search_ad = ad.get("responsiveSearchAd") or {}
    headline = _pick_ad_asset_text(
        responsive_search_ad.get("headlines"),
        preferred_pinned_field="HEADLINE_1",
    )
    if headline:
        return headline
    responsive_display_ad = ad.get("responsiveDisplayAd") or {}
    headline = _pick_ad_asset_text(responsive_display_ad.get("headlines"))
    if headline:
        return headline
    legacy_responsive_display_ad = ad.get("legacyResponsiveDisplayAd") or {}
    return legacy_responsive_display_ad.get("shortHeadline") or legacy_responsive_display_ad.get(
        "longHeadline"
    )


def _resolve_ad_description(ad: Dict[str, Any]):
    """Pick a representative description across common Google Ads ad types."""
    if not ad:
        return None
    text_ad = ad.get("textAd") or {}
    if text_ad.get("description1"):
        return text_ad["description1"]
    expanded_text_ad = ad.get("expandedTextAd") or {}
    if expanded_text_ad.get("description"):
        return expanded_text_ad["description"]
    call_ad = ad.get("callAd") or {}
    if call_ad.get("description1"):
        return call_ad["description1"]
    responsive_search_ad = ad.get("responsiveSearchAd") or {}
    description = _pick_ad_asset_text(
        responsive_search_ad.get("descriptions"),
        preferred_pinned_field="DESCRIPTION_1",
    )
    if description:
        return description
    responsive_display_ad = ad.get("responsiveDisplayAd") or {}
    description = _pick_ad_asset_text(responsive_display_ad.get("descriptions"))
    if description:
        return description
    legacy_responsive_display_ad = ad.get("legacyResponsiveDisplayAd") or {}
    return legacy_responsive_display_ad.get("description")


# change_event keeps 30 days, counted by the account's own date: a query whose first day is 30 days
# back fails ("The requested start date is too old"). The oldest day asked for is 28 days before
# today in UTC, so the window (29 days, today included) holds in every time zone.
CHANGE_EVENT_MAX_DAYS = 29
# change_event needs a LIMIT, 10,000 at most: pages are cut by time instead of page tokens.
CHANGE_EVENT_LIMIT = 10000


# click_view keeps 90 days: "The requested date is too old. It cannot be older than 90 days."
# (INVALID_ARGUMENT, the whole run fails). The oldest day asked for is 88 days before today in
# UTC, so the window (89 days, today included) holds in every account's time zone.
CLICK_VIEW_MAX_DAYS = 89


def click_view_oldest_day(today: Optional[datetime.date] = None) -> datetime.date:
    today = today or datetime.datetime.now(datetime.timezone.utc).date()
    return today - datetime.timedelta(days=CLICK_VIEW_MAX_DAYS - 1)


def change_event_oldest_day(today: Optional[datetime.date] = None) -> datetime.date:
    today = today or datetime.datetime.now(datetime.timezone.utc).date()
    return today - datetime.timedelta(days=CHANGE_EVENT_MAX_DAYS - 1)


def _next_moment(moment: str) -> str:
    """change_date_time one microsecond later ("YYYY-MM-DD HH:MM:SS[.ffffff]")."""
    fmt = "%Y-%m-%d %H:%M:%S.%f" if "." in moment else "%Y-%m-%d %H:%M:%S"
    later = datetime.datetime.strptime(moment, fmt) + datetime.timedelta(microseconds=1)
    return later.strftime("%Y-%m-%d %H:%M:%S.%f")


def _camel(field: str) -> List[str]:
    """change_event.change_date_time -> ["changeEvent", "changeDateTime"] (the JSON row's path)."""
    def camel(part):
        head, *rest = part.split("_")
        return head + "".join(w.title() for w in rest)
    return [camel(p) for p in field.split(".")]


def _at(row: dict, path: List[str]):
    for part in path:
        row = (row or {}).get(part) if isinstance(row, dict) else None
    return row


def time_paged(stream, context, *, resource: str, moment: str, key: str, fields: List[str], lower: str, upper: str,
               where: str = "", limit: int = CHANGE_EVENT_LIMIT):
    """Every row of a GAQL resource that needs a date filter and a LIMIT (change_event, change_status),
    oldest first, each once (by `key`). Each query takes at most `limit` rows ordered by `moment`; the
    next starts at the last row's moment (rows seen are skipped), and a page whose rows all share one
    moment moves past it, so paging always ends."""
    if key not in fields or moment not in fields:
        raise ValueError(f"time_paged needs {key} and {moment} among the fields")
    key_path, moment_path = _camel(key), _camel(moment)
    seen = set()
    while True:
        query = (
            f"SELECT {', '.join(fields)} FROM {resource} "
            f"WHERE {moment} >= '{lower}' AND {moment} <= '{upper}'{where} "
            f"ORDER BY {moment} LIMIT {limit}"
        )
        rows = list(stream.search(context, query))
        for row in rows:
            name = _at(row, key_path)
            if name in seen:
                continue
            seen.add(name)
            yield row
        if len(rows) < limit:
            return
        first, newest = _at(rows[0], moment_path), _at(rows[-1], moment_path)
        if not newest:
            return
        if newest == first:
            stream.logger.warning("%s: %d %s rows at one moment; moving past it", stream.name, len(rows), resource)
            lower = _next_moment(newest)
        else:
            lower = newest


def _bounds(start: datetime.date, end: Optional[datetime.date]):
    """(lower, upper) moments for days start..end in the account's own time (end None: today; the
    account's today may be UTC's tomorrow, so the window then ends with the day after)."""
    today = datetime.datetime.now(datetime.timezone.utc).date()
    last = min(end, today) if end else today
    upper = (last + datetime.timedelta(days=1)) if last >= today else last
    return start.isoformat() + " 00:00:00.000000", upper.isoformat() + " 23:59:59.999999"


def change_events(stream, context, start: datetime.date, end: Optional[datetime.date], *, fields: List[str],
                  resource_types: Optional[List[str]] = None, limit: int = CHANGE_EVENT_LIMIT):
    """Every change event of the context's customer from `start` to `end` (days, the account's own
    time; end None: today), oldest first, each once. The first day is clamped to the oldest day
    change_event keeps."""
    oldest = change_event_oldest_day()
    if start < oldest:
        start = oldest
    lower, upper = _bounds(start, end)
    where = ""
    if resource_types:
        where = " AND change_event.change_resource_type IN (" + ", ".join(f"'{t}'" for t in resource_types) + ")"
    yield from time_paged(stream, context, resource="change_event", moment="change_event.change_date_time",
                          key="change_event.resource_name", fields=fields, lower=lower, upper=upper, where=where, limit=limit)


def changed_ad_group_ads(stream, context, start: datetime.date, limit: int = CHANGE_EVENT_LIMIT):
    """Ad ids of the customer's ad group ads added or changed since `start` (change_status, which
    keeps 90 days and, unlike change_event, lists every ad group ad that changed: ads made with new
    ad groups in bulk have no change event, 2026-12-01, OpenRouter)."""
    lower, upper = _bounds(start, None)
    for row in time_paged(
        stream, context, resource="change_status", moment="change_status.last_change_date_time",
        key="change_status.resource_name",
        fields=["change_status.resource_name", "change_status.last_change_date_time", "change_status.ad_group_ad"],
        lower=lower, upper=upper, where=" AND change_status.resource_type = 'AD_GROUP_AD'", limit=limit,
    ):
        ad_id = ad_id_of((row.get("changeStatus") or {}).get("adGroupAd"))
        if ad_id:
            yield ad_id


_AD_ID = re.compile(r"/(?:ads|adGroupAds)/(?:\d+~)?(\d+)$")
_ID_AT_END = re.compile(r"/(?:[^/~]+~)?([^/~]+)$")


def ad_id_of(resource_name: Optional[str]) -> Optional[str]:
    """The ad id in customers/C/ads/AD or customers/C/adGroupAds/AG~AD, else None."""
    match = _AD_ID.search(resource_name or "")
    return match.group(1) if match else None


def last_id_of(resource_name: Optional[str]) -> Optional[str]:
    """The last id of a resource name: customers/C/campaigns/123 -> 123, .../adGroupAds/AG~AD -> AD."""
    if not resource_name:
        return None
    match = _ID_AT_END.search(resource_name)
    return match.group(1) if match else None


class AccessibleCustomers(GoogleAdsStream):
    """Accessible Customers."""

    rest_method = "GET"
    path = "/customers:listAccessibleCustomers"
    name = "stream_accessible_customers"
    primary_keys = ["resourceNames"]
    replication_key = None
    schema = th.PropertiesList(
        th.Property("resourceNames", th.ArrayType(th.StringType)),
    ).to_dict()

    def get_child_context(
        self,
        record: Record,
        context,
    ):
        """Generate child contexts.

        Args:
            record: Individual record in the stream.
            context: Stream partition or context dictionary.

        Yields:
            A child context for each child stream.

        """
        customer_ids = []
        for customer in record.get("resourceNames", []):
            customer_id = customer.split("/")[1]
            customer_ids.append(customer_id.replace("-", ""))

        return {"customer_ids": customer_ids}

class CustomerHierarchyStream(GoogleAdsStream):
    """Customer Hierarchy.

    Inspiration from Google here
    https://developers.google.com/google-ads/api/docs/account-management/get-account-hierarchy.

    This query retrieves all 1-degree subaccounts given a manager account's subaccounts. Subaccounts can be either managers or clients.
    
    This stream spawns child streams only for customers that are active clients (not managers).
    If a `customer_ids` config is provided, only the customers in the list (or their children) will be synced.
    """

    @property
    def gaql(self):
        return """
	SELECT
          customer_client.client_customer,
          customer_client.level,
          customer_client.status,
          customer_client.manager,
          customer_client.descriptive_name,
          customer_client.currency_code,
          customer_client.time_zone,
          customer_client.id
        FROM customer_client
        WHERE customer_client.level <= 1
	"""

    records_jsonpath = "$.results[*]"
    name = "stream_customer_hierarchy"
    primary_keys = ["id"]
    replication_key = None
    parent_stream_type = AccessibleCustomers
    state_partitioning_keys = ["customer_id"]
    schema = th.PropertiesList(
        th.Property("customer_id", th.StringType),
        th.Property("resourceName", th.StringType),
        th.Property("clientCustomer", th.StringType),
        th.Property("level", th.StringType),
        th.Property("status", th.StringType),
        th.Property("timeZone", th.StringType),
        th.Property("manager", th.BooleanType),
        th.Property("descriptiveName", th.StringType),
        th.Property("currencyCode", th.StringType),
        th.Property("id", th.StringType),
    ).to_dict()

    seen_customer_ids = set()

    def request_failure_handled(self, exc):
        # get_records logs a customer it can't list and goes on to the next.
        return True

    def validate_response(self, response):
        if response.status_code == HTTPStatus.FORBIDDEN:
            msg = self.response_error_message(response)
            raise ResumableAPIError(msg, response)

        super().validate_response(response)

    def get_records(self, context):
        for customer_id in context.get("customer_ids", []):
            try:
                context["customer_id"] = customer_id
                records = list(super().get_records(context))
                for record in records:
                    yield record
                    if record.get("manager") == True and record.get("status") == "ENABLED":
                        manager_id = record.get("id")
                        context["customer_id"] = manager_id
                        self.logger.info(f"Syncing children for manager {manager_id}")
                        child_records = list(super().get_records(context))
                        for child_record in child_records:
                            yield child_record
            except Exception as e:
                self.logger.info(f"Error processing customer ID {customer_id}: {str(e)}")
                continue

    def post_process(self, row, context):
        row = row["customerClient"]
        row["customer_id"] = _sanitise_customer_id(row["id"])
        return row
    
    def _sync_children(self, child_context: dict | None) -> None:
        if child_context:
            self.seen_customer_ids.add(child_context.get("customer_id"))
            super()._sync_children({"customer_id": child_context.get("customer_id")})

    def get_customer_family_line(self, resource_name) -> list:
        # resource name looks like 'customers/8435753557/customerClients/8105937676'
        family_line = [x for x in resource_name.split('/') if not 'customer' in x]
        return family_line

    def get_child_context(self, record: Record, context):
        customer_id = record.get("customer_id")
        is_active_client = record.get("manager") == False and record.get("status") == "ENABLED"
        is_manager = record.get("manager") == True and record.get("status") == "ENABLED"
        already_synced = customer_id in self.seen_customer_ids

        family_line = self.get_customer_family_line(record.get("resourceName"))

        if (is_active_client or is_manager) and not already_synced:
            if not self.customer_ids or len(set(self.customer_ids).intersection(set(family_line))) > 0:
                return {"customer_id": record.get("id"), "is_active_client": is_active_client}
        return None

class ReportsStream(GoogleAdsStream):
    parent_stream_type = CustomerHierarchyStream
    uses_conversion_window = True

    def get_records(self, context):
        records =  super().get_records(context)
        customer_id = context.get("customer_id")
        if customer_id:
            for record in records:
                record["customer_id"] = customer_id
                yield record

class GeotargetsStream(ReportsStream):
    """Geotargets, worldwide, constant across all customers"""

    gaql = """
    SELECT
        geo_target_constant.canonical_name,
        geo_target_constant.country_code,
        geo_target_constant.id,
        geo_target_constant.name,
        geo_target_constant.status,
        geo_target_constant.target_type
    FROM geo_target_constant
    """
    records_jsonpath = "$.results[*]"
    name = "stream_geo_target_constant"
    primary_keys = ["geoTargetConstant__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "geo_target_constant.json"

    def get_records(self, context: Context) -> Iterable[Dict[str, Any]]:
        """Return a generator of record-type dictionary objects.

        Each record emitted should be a dictionary of property names to their values.

        Args:
            context: Stream partition or context dictionary.

        Yields:
            One item per (possibly processed) record in the API.

        """
        yield from super().get_records(context)
        self.selected = False  # sync once only

class ClickViewReportStream(ReportsStream):
    date: datetime.date

    @property
    def gaql(self):
        return f"""
        SELECT
            click_view.gclid
            , customer.id
            , click_view.ad_group_ad
            , ad_group.id
            , ad_group.name
            , campaign.id
            , campaign.name
            , segments.ad_network_type
            , segments.device
            , segments.date
            , segments.slot
            , metrics.clicks
            , segments.click_type
            , click_view.keyword
            , click_view.keyword_info.match_type
        FROM click_view
        WHERE segments.date = '{self.date.isoformat()}'
        """

    records_jsonpath = "$.results[*]"
    name = "stream_click_view_report"
    primary_keys = [
        "clickView__gclid",
        "clickView__keyword",
        "clickView__keywordInfo__matchType",
        "customer__id",
        "adGroup__id",
        "campaign__id",
        "segments__device",
        "segments__adNetworkType",
        "segments__slot",
        "date",
    ]
    replication_key = "date"
    schema_filepath = SCHEMAS_DIR / "click_view_report.json"

    def post_process(self, row, context):
        row["date"] = row["segments"].pop("date")

        if row.get("clickView", {}).get("keyword") is None:
            row["clickView"]["keyword"] = "null"
            row["clickView"]["keywordInfo"] = {"matchType": "null"}

        return row

    def get_url_params(self, context, next_page_token):
        """Return a dictionary of values to be used in URL parameterization.

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary of URL query parameters.

        """
        params: dict = {}
        if next_page_token:
            params["pageToken"] = next_page_token
        return params

    def days(self, context) -> List[datetime.date]:
        """The days read for the context's customer: the runner's window for this stream
        (stream_windows) when it gave one, else from the bookmark or start_date to end_date
        (else today), both ends included; never a day older than click_view keeps
        (click_view_oldest_day): such a day fails the whole run."""
        window = self.stream_window()
        raw_start = window.get("start_date") or self.get_starting_replication_key_value(context) or self.config["start_date"]
        start = parse(str(raw_start)).date()
        today = datetime.datetime.now(datetime.timezone.utc).date()
        raw_end = window.get("end_date") or self.config.get("end_date")
        end = min(parse(str(raw_end)).date(), today) if raw_end else today
        oldest = click_view_oldest_day(today)
        if start < oldest:
            self.logger.info("%s: starting at %s, the oldest day click_view keeps, not %s", self.name, oldest, start)
            start = oldest
        return [start + datetime.timedelta(days=i) for i in range((end - start).days + 1)]

    def request_dates(self):
        day = getattr(self, "date", None)
        return (day.isoformat(), day.isoformat()) if day else None

    # One query per day, the days in order: the rows are sorted by date within a customer (one
    # state partition each). So each STATE the SDK writes (every 10,000 rows) carries the day
    # reached as the bookmark, not a "not resumable" progress marker: the runner commits what
    # loaded up to it, and a run that dies resumes from that day. Not checked: a run's first day
    # (its window less the overlap) is earlier than the bookmark it starts from.
    is_sorted = True
    check_sorted = False

    def request_records(self, context):
        """Each day's rows as its pages arrive, never a day held in memory: a busy account sends
        ~600k click rows a day (UIDE 2026-09-18), and holding them took the tap past 3.5 GB (run
        f777aeb4, killed at the job's 4 GB)."""
        for self.date in self.days(context):
            sent = False
            for record in super().request_records(context):
                sent = True
                yield record

            if not sent:
                self._increment_stream_state(
                    {"date": self.date.isoformat()},
                    context=context,
                )

    def validate_response(self, response):
        if response.status_code == HTTPStatus.FORBIDDEN:
            error = response.json()["error"]["details"][0]["errors"][0]
            customer_id = response.request.url.split("/customers/")[1].split("/")[0]
            msg = (
                "Click view report not accessible to customer "
                f"'{customer_id}': {error['message']}"
            )
            raise ResumableAPIError(msg, response)

        super().validate_response(response)

class AccountsStream(ReportsStream):
    """Define custom stream."""

    @property
    def gaql(self):
        return f"""
            select
              customer.id,
              customer.auto_tagging_enabled,
              customer.currency_code,
              customer.descriptive_name,
              customer.final_url_suffix,
              customer.manager,
              customer.optimization_score,
              customer.pay_per_conversion_eligibility_failure_reasons,
              customer.test_account,
              customer.time_zone,
              customer.tracking_url_template,
              customer.status
            from
              customer
        """

    records_jsonpath = "$.results[*]"
    name = "stream_account"
    primary_keys = ["customer__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "account.json"

class AdPerformanceReportConversionStats(ReportsStream):
    """Ad Performance Report Conversion Stats stream."""
    
    @property
    def gaql(self) -> str:
        return f"""
        SELECT 
            customer.id,
            ad_group_ad.ad.id,
            ad_group.id,
            campaign.id,
            metrics.all_conversions,
            metrics.all_conversions_value,
            metrics.conversions,
            metrics.conversions_value,
            segments.conversion_action_name,
            segments.device,
            segments.date
        FROM ad_group_ad
        WHERE segments.date >= {self.start_date}
        AND segments.date <= {self.end_date}
        """

    name = "stream_ad_performance_report_conversion_stats"
    records_jsonpath = "$.results[*]"
    primary_keys = [
        "customer__id",
        "ad_group_ad__ad__id",
        "ad_group__id",  # Added ad_group_id as primary key
        "segments__date",
        "segments__conversion_action_name",
        "segments__device"
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "ad_performance_report_conversion_stats.json"

class CampaignsStream(ReportsStream):
    """Define custom stream."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          campaign.id,
          campaign.ad_serving_optimization_status,
          campaign.advertising_channel_type,
          campaign.advertising_channel_sub_type,
          campaign.base_campaign,
          campaign.end_date_time,
          campaign.experiment_type,
          campaign.final_url_suffix,
          campaign.frequency_caps,
          campaign.name,
          campaign.optimization_score,
          campaign.payment_mode,
          campaign.serving_status,
          campaign.start_date_time,
          campaign.status,
          campaign.tracking_url_template,
          campaign.vanity_pharma.vanity_pharma_display_url_mode,
          campaign.vanity_pharma.vanity_pharma_text,
          customer.video_brand_safety_suitability,
          campaign.labels,
          campaign.campaign_budget,
          campaign_budget.resource_name,
          campaign_budget.id,
          campaign_budget.name,
          campaign_budget.amount_micros,
          campaign_budget.total_amount_micros,
          campaign_budget.period,
          campaign_budget.status,
          campaign_budget.explicitly_shared,
          campaign_budget.reference_count,
          campaign_budget.delivery_method,
          campaign_budget.type
        from
          campaign
        """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign"
    primary_keys = ["campaign__id", "customer__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign.json"

    def post_process(self, row, context):
        """Keep legacy campaign date and brand-safety keys after the v23+ renames."""
        campaign = row.setdefault("campaign", {})
        for source_key, dest_key in (
            ("startDateTime", "startDate"),
            ("endDateTime", "endDate"),
        ):
            value = campaign.get(source_key)
            if isinstance(value, str) and len(value) >= 10:
                campaign[dest_key] = value[:10]
        suitability = (row.get("customer") or {}).get("videoBrandSafetySuitability")
        if suitability:
            campaign["videoBrandSafetySuitability"] = suitability
        return row

class CampaignReportsStream(ReportsStream):
    """Define custom stream."""

    @property
    def gaql(self):
        return f"""
            select
                customer.id,
                campaign.id,
                campaign.name,
                metrics.absolute_top_impression_percentage,
                metrics.all_conversions,
                metrics.clicks,
                metrics.conversions,
                metrics.conversions_value,
                metrics.cost_micros,
                metrics.impressions,
                metrics.phone_calls,
                metrics.search_budget_lost_absolute_top_impression_share,
                metrics.search_budget_lost_impression_share,
                metrics.search_budget_lost_top_impression_share,
                metrics.search_absolute_top_impression_share,
                metrics.search_exact_match_impression_share,
                metrics.search_impression_share,
                metrics.search_rank_lost_absolute_top_impression_share,
                metrics.search_rank_lost_impression_share,
                metrics.search_rank_lost_top_impression_share,
                metrics.search_top_impression_share,
                metrics.top_impression_percentage,
                metrics.video_quartile_p100_rate,
                metrics.video_quartile_p75_rate,
                metrics.video_quartile_p50_rate,
                metrics.video_quartile_p25_rate,
                metrics.video_trueview_view_rate,
                metrics.video_trueview_views,
                segments.date
            from
                campaign
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_report"
    primary_keys = ["campaign__id", "segments__date", "customer__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_report.json"

class CampaignReportCustomConversionsStream(ReportsStream):
    """Define custom stream."""

    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                campaign.id,
                campaign.name,
                metrics.all_conversions,
                metrics.all_conversions_value,
                metrics.conversions,
                metrics.conversions_value,
                segments.conversion_action_name,
                segments.date
            from
                campaign
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "segments__conversionActionName", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_report_custom_conversions.json"

class CampaignReportByMonthStream(ReportsStream):
    """Campaign Report by Month - Monthly performance data for campaigns"""

    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                campaign.id,
                campaign.name,
                segments.month,
                metrics.absolute_top_impression_percentage,
                metrics.all_conversions,
                metrics.clicks,
                metrics.conversions,
                metrics.conversions_value,
                metrics.cost_micros,
                metrics.impressions,
                metrics.phone_calls,
                metrics.search_budget_lost_absolute_top_impression_share,
                metrics.search_budget_lost_impression_share,
                metrics.search_budget_lost_top_impression_share,
                metrics.search_absolute_top_impression_share,
                metrics.search_exact_match_impression_share,
                metrics.search_impression_share,
                metrics.search_rank_lost_absolute_top_impression_share,
                metrics.search_rank_lost_impression_share,
                metrics.search_rank_lost_top_impression_share,
                metrics.search_top_impression_share,
                metrics.top_impression_percentage
            FROM
                campaign
            WHERE segments.month >= {self.month_start_date} AND segments.month <= {self.month_end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_report_by_month"
    primary_keys = ["customer__id", "campaign__id", "segments__month"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_report_by_month.json"

class CampaignReportByHourStream(ReportsStream):
    """Campaign Report by Hour - Hourly performance data for campaigns"""

    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                campaign.id,
                campaign.name,
                segments.date,
                segments.hour,
                metrics.absolute_top_impression_percentage,
                metrics.all_conversions,
                metrics.clicks,
                metrics.conversions,
                metrics.conversions_value,
                metrics.cost_micros,
                metrics.impressions,
                metrics.phone_calls,
                metrics.search_budget_lost_absolute_top_impression_share,
                metrics.search_budget_lost_impression_share,
                metrics.search_budget_lost_top_impression_share,
                metrics.search_absolute_top_impression_share,
                metrics.search_impression_share,
                metrics.search_rank_lost_absolute_top_impression_share,
                metrics.search_rank_lost_impression_share,
                metrics.search_rank_lost_top_impression_share,
                metrics.search_top_impression_share,
                metrics.top_impression_percentage
            FROM
                campaign
            WHERE segments.date >= {self.start_date} AND segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_report_by_hour"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "segments__hour"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_report_by_hour.json"

class CityReportStream(ReportsStream):
    """Define custom stream for city-level reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          geographic_view.resource_name,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          segments.geo_target_city,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_city_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "segments__date", "segments__geoTargetCity", "geographicView__locationType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "city_report.json"

class CityReportCustomConversionsStream(ReportsStream):
    """Define custom stream for city-level conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          geographic_view.resource_name,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.conversions,
          metrics.conversions_value,
          segments.conversion_action_name,
          segments.geo_target_city,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_city_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "segments__date", "segments__conversionActionName", "segments__geoTargetCity", "geographicView__locationType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "city_report_custom_conversions.json"

class CountryReportStream(ReportsStream):
    """Define country report stream."""

    @property
    def gaql(self):
        return f"""
            select
                customer.id,
                campaign.id,
                ad_group.id,
                geographic_view.country_criterion_id,
                geographic_view.location_type,
                metrics.clicks,
                metrics.conversions,
                metrics.conversions_value,
                metrics.impressions,
                metrics.cost_micros,
                segments.date
            from
                geographic_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_country_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__date", "geographicView__locationType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "country_report.json"

class CountryReportCustomConversionsStream(ReportsStream):
    """Define country report custom conversions stream."""

    @property
    def gaql(self):
        return f"""
            select
                customer.id,
                campaign.id,
                ad_group.id,
                geographic_view.country_criterion_id,
                geographic_view.location_type,
                metrics.all_conversions,
                metrics.all_conversions_value,
                metrics.conversions,
                metrics.conversions_value,
                segments.conversion_action_name,
                segments.date
            from
                geographic_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_country_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__conversionActionName", "segments__date", "geographicView__locationType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "country_report_custom_conversions.json"

class DemoDeviceStream(ReportsStream):
    """Define custom stream for device-level campaign reporting."""

    @property
    def gaql(self):
        return f"""
        SELECT
          customer.id,
          campaign.id,
          segments.date,
          segments.device,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          metrics.view_through_conversions
        FROM
          campaign
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_demo_device"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "segments__device"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "demo_device.json"

class DemoDeviceCustomConversionsStream(ReportsStream):
    """Define custom stream for device-level campaign conversion reporting."""

    @property
    def gaql(self):
        return f"""
        SELECT
          customer.id,
          campaign.id,
          segments.date,
          segments.device,
          segments.conversion_action_name,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.conversions,
          metrics.conversions_value,
          metrics.view_through_conversions
        FROM
          campaign
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_demo_device_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "segments__device", "segments__conversionActionName"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "demo_device_custom_conversions.json"

class DemoRegionStream(ReportsStream):
    """Define custom stream for region-level reporting."""

    @property
    def gaql(self):
        return f"""
        SELECT
          geographic_view.country_criterion_id,
          segments.date,
          segments.geo_target_region,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          metrics.view_through_conversions,
          customer.id,
          campaign.id
        FROM
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_demo_region"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "geographicView__countryCriterionId", "segments__geoTargetRegion"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "demo_region.json"

class DemoRegionCustomConversionsStream(ReportsStream):
    """Define custom stream for region-level conversion reporting."""

    @property
    def gaql(self):
        return f"""
        SELECT
          geographic_view.country_criterion_id,
          segments.date,
          segments.geo_target_region,
          segments.conversion_action_name,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.conversions,
          metrics.conversions_value,
          metrics.view_through_conversions,
          customer.id,
          campaign.id
        FROM
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_demo_region_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "geographicView__countryCriterionId", "segments__conversionActionName", "segments__geoTargetRegion"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "demo_region_custom_conversions.json"

class ExpandedTextAdStream(ReportsStream):
    """Define custom stream for expanded text ads."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          campaign.id,
          ad_group.id,
          ad_group_ad.ad.id,
          ad_group_ad.ad.expanded_text_ad.description,
          ad_group_ad.ad.expanded_text_ad.description2,
          ad_group_ad.ad.expanded_text_ad.headline_part1,
          ad_group_ad.ad.expanded_text_ad.headline_part2,
          ad_group_ad.ad.expanded_text_ad.headline_part3,
          ad_group_ad.ad.expanded_text_ad.path1,
          ad_group_ad.ad.expanded_text_ad.path2
        from
          ad_group_ad
        where
          ad_group_ad.ad.type = 'EXPANDED_TEXT_AD'
        """

    records_jsonpath = "$.results[*]"
    name = "stream_expanded_text_ad"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "adGroupAd__ad__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "expanded_text_ad.json"

class GenderReportStream(ReportsStream):
    """Define custom stream for gender-level reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          ad_group_criterion.criterion_id,
          ad_group_criterion.gender.type,
          campaign.id,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          segments.date
        from
          gender_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_gender_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "adGroupCriterion__criterionId", "segments__date", "adGroupCriterion__gender__type"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "gender_report.json"

class GenderReportCustomConversionsStream(ReportsStream):
    """Define custom stream for gender-level conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          ad_group_criterion.criterion_id,
          ad_group_criterion.gender.type,
          campaign.id,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.conversions,
          metrics.conversions_value,
          segments.conversion_action_name,
          segments.date
        from
          gender_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_gender_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "adGroupCriterion__criterionId", "segments__date", "segments__conversionActionName", "adGroupCriterion__gender__type"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "gender_report_custom_conversions.json"

class MetroReportStream(ReportsStream):
    """Define custom stream for metro-level reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.resource_name,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          metrics.all_conversions,
          metrics.all_conversions_value,
          segments.geo_target_metro,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_metro_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__date", "geographicView__locationType", "segments__geoTargetMetro"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "metro_report.json"

class MetroReportCustomConversionsStream(ReportsStream):
    """Define custom stream for metro-level conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.resource_name,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          metrics.conversions,
          metrics.conversions_value,
          metrics.all_conversions,
          metrics.all_conversions_value,
          segments.conversion_action_name,
          segments.geo_target_metro,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_metro_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__date", "segments__conversionActionName", "geographicView__locationType", "segments__geoTargetMetro"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "metro_report_custom_conversions.json"

class PostalCodeReportStream(ReportsStream):
    """Define custom stream for postal code-level reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.resource_name,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          metrics.all_conversions,
          metrics.all_conversions_value,
          segments.geo_target_city,
          segments.geo_target_postal_code,
          segments.geo_target_state,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_postal_code_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__date", "geographicView__locationType", "segments__geoTargetCity", "segments__geoTargetPostalCode", "segments__geoTargetState"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "postal_code_report.json"

class PostalCodeReportCustomConversionsStream(ReportsStream):
    """Define custom stream for postal code-level conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.resource_name,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          metrics.conversions,
          metrics.conversions_value,
          metrics.all_conversions,
          metrics.all_conversions_value,
          segments.geo_target_city,
          segments.geo_target_postal_code,
          segments.geo_target_state,
          segments.conversion_action_name,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_postal_code_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__date", "segments__conversionActionName", "geographicView__locationType", "segments__geoTargetCity", "segments__geoTargetPostalCode", "segments__geoTargetState"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "postal_code_report_custom_conversions.json"

class PostalCodeReportCampaignLevelStream(ReportsStream):
    """Define custom stream for campaign-level postal code reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          campaign.id,
          geographic_view.resource_name,
          geographic_view.location_type,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          metrics.all_conversions,
          metrics.all_conversions_value,
          segments.geo_target_postal_code,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_postal_code_report_campaign_level"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "geographicView__locationType", "segments__geoTargetPostalCode"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "postal_code_report_campaign_level.json"

class PostalCodeReportCampaignLevelCustomConversionsStream(ReportsStream):
    """Define custom stream for campaign-level postal code conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          campaign.id,
          geographic_view.resource_name,
          geographic_view.location_type,
          metrics.conversions,
          metrics.conversions_value,
          metrics.all_conversions,
          metrics.all_conversions_value,
          segments.geo_target_postal_code,
          segments.conversion_action_name,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_postal_code_report_campaign_level_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "segments__conversionActionName", "geographicView__locationType", "segments__geoTargetPostalCode"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "postal_code_report_campaign_level_custom_conversions.json"

class RegionReportStream(ReportsStream):
    """Define custom stream for region-level reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          geographic_view.resource_name,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          segments.geo_target_region,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_region_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__date", "geographicView__locationType", "segments__geoTargetRegion"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "region_report.json"

class RegionReportCustomConversionsStream(ReportsStream):
    """Define custom stream for region-level conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          geographic_view.country_criterion_id,
          geographic_view.location_type,
          geographic_view.resource_name,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.conversions,
          metrics.conversions_value,
          segments.conversion_action_name,
          segments.geo_target_region,
          segments.date
        from
          geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_region_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "geographicView__countryCriterionId", "segments__date", "segments__conversionActionName", "geographicView__locationType", "segments__geoTargetRegion"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "region_report_custom_conversions.json"

class ResponsiveSearchAdStream(ReportsStream):
    """Define custom stream for responsive search ads."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          ad_group_ad.ad.id,
          ad_group_ad.ad.type,
          ad_group_ad.ad.responsive_search_ad.descriptions,
          ad_group_ad.ad.responsive_search_ad.headlines,
          ad_group_ad.ad.responsive_search_ad.path1,
          ad_group_ad.ad.responsive_search_ad.path2,
          ad_group_ad.status,
          ad_group_ad.primary_status
        from
          ad_group_ad
        where
          ad_group_ad.ad.type = 'RESPONSIVE_SEARCH_AD'
        """

    records_jsonpath = "$.results[*]"
    name = "stream_responsive_search_ad"
    primary_keys = ["customer__id", "adGroup__id", "adGroupAd__ad__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "responsive_search_ad.json"

class ResponsiveSearchAdAssetStream(ReportsStream):
    """Fetches RSA headlines and descriptions from the asset-based view."""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            campaign.id,
            ad_group.id,
            ad_group_ad.ad.id,
            ad_group_ad_asset_view.asset,
            ad_group_ad_asset_view.field_type,
            ad_group_ad_asset_view.pinned_field,
            ad_group_ad_asset_view.enabled,
            ad_group_ad_asset_view.performance_label,
            ad_group_ad_asset_view.source,
            asset.text_asset.text,
            asset.image_asset.file_size,
            asset.image_asset.full_size.url,
            asset.image_asset.full_size.height_pixels,
            asset.image_asset.full_size.width_pixels,
            asset.name,
            asset.type
        FROM ad_group_ad_asset_view
        """

    records_jsonpath = "$.results[*]"
    name = "stream_responsive_search_ad_assets"
    primary_keys = [
        "customer__id",
        "campaign__id",
        "adGroup__id",
        "adGroupAd__ad__id",
        "asset"
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "responsive_search_ad_assets.json"


# An RSA's text assets as the ad lists them (AdTextAsset), by the asset view's field type.
_RSA_TEXT_LISTS = {"HEADLINE": "headlines", "DESCRIPTION": "descriptions"}


class AdAssetReportStream(ReportsStream):
    """Each asset of each ad by day, with its metrics (ad_group_ad_asset_view, segments.date).

    One row per customer, ad group, ad, asset, field type and day the asset served. The view's
    own performance_label is NOT_APPLICABLE for responsive search ads (API v26), so an RSA's text
    assets also carry the label and position the ad itself lists them with
    (ad_group_ad.ad.responsive_search_ad.headlines / descriptions): assetPerformanceLabel and
    assetIndex (0-based), read once per customer for the ads that served in the window.
    """

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            campaign.id,
            ad_group.id,
            ad_group_ad.ad.id,
            ad_group_ad.ad.type,
            ad_group_ad_asset_view.asset,
            ad_group_ad_asset_view.field_type,
            ad_group_ad_asset_view.pinned_field,
            ad_group_ad_asset_view.enabled,
            ad_group_ad_asset_view.performance_label,
            ad_group_ad_asset_view.source,
            ad_group_ad_asset_view.policy_summary,
            asset.id,
            asset.type,
            asset.name,
            asset.text_asset.text,
            asset.image_asset.full_size.url,
            asset.youtube_video_asset.youtube_video_id,
            asset.youtube_video_asset.youtube_video_title,
            metrics.impressions,
            metrics.clicks,
            metrics.cost_micros,
            metrics.conversions,
            metrics.conversions_value,
            metrics.all_conversions,
            metrics.all_conversions_value,
            metrics.view_through_conversions,
            metrics.interactions,
            metrics.engagements,
            metrics.video_trueview_views,
            segments.date
        FROM ad_group_ad_asset_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    @property
    def rsa_text_assets_gaql(self):
        # segments.date only filters (the ads that served in the window): one row per ad.
        return f"""
        SELECT
            ad_group.id,
            ad_group_ad.ad.id,
            ad_group_ad.ad.responsive_search_ad.headlines,
            ad_group_ad.ad.responsive_search_ad.descriptions
        FROM ad_group_ad
        WHERE ad_group_ad.ad.type = 'RESPONSIVE_SEARCH_AD'
            AND metrics.impressions > 0
            AND segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_ad_asset_report"
    primary_keys = [
        "customer__id",
        "adGroup__id",
        "adGroupAd__ad__id",
        "adGroupAdAssetView__asset",
        "adGroupAdAssetView__fieldType",
        "segments__date",
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "ad_asset_report.json"

    def _search(self, context, query: str) -> Iterable[Dict[str, Any]]:
        """Every row of one GAQL query for the context's customer, page by page."""
        customer_id = _sanitise_customer_id(str(context["customer_id"]))
        url = f"{self.url_base}/customers/{customer_id}/googleAds:search"
        headers = dict(self.http_headers)
        login_customer_id = self.get_login_customer_id(context)
        if login_customer_id:
            headers["login-customer-id"] = login_customer_id
        body: Dict[str, Any] = {"query": query}
        while True:
            prepared = self.build_prepared_request(method="POST", url=url, headers=headers, json=body)
            page = self._request(prepared, context).json()
            yield from page.get("results", [])
            token = page.get("nextPageToken")
            if not token:
                return
            body = {"query": query, "pageToken": token}

    def rsa_text_assets(self, context) -> Dict[tuple, Dict[str, Any]]:
        """(ad group id, ad id, field type, text) -> {"label", "index"} for the customer's RSAs."""
        found: Dict[tuple, Dict[str, Any]] = {}
        for row in self._search(context, self.rsa_text_assets_gaql):
            ad_group_id = str((row.get("adGroup") or {}).get("id"))
            ad = (row.get("adGroupAd") or {}).get("ad") or {}
            rsa = ad.get("responsiveSearchAd") or {}
            for field_type, key in _RSA_TEXT_LISTS.items():
                for index, text_asset in enumerate(rsa.get(key) or []):
                    found[(ad_group_id, str(ad.get("id")), field_type, text_asset.get("text"))] = {
                        "label": text_asset.get("assetPerformanceLabel"),
                        "index": index,
                    }
        return found

    def get_records(self, context):
        labels = self.rsa_text_assets(context) if context and context.get("customer_id") else {}
        for record in super().get_records(context):
            view = record.get("adGroupAdAssetView") or {}
            key = (
                str((record.get("adGroup") or {}).get("id")),
                str(((record.get("adGroupAd") or {}).get("ad") or {}).get("id")),
                view.get("fieldType"),
                ((record.get("asset") or {}).get("textAsset") or {}).get("text"),
            )
            found = labels.get(key) or {}
            record["assetPerformanceLabel"] = found.get("label")
            record["assetIndex"] = found.get("index")
            yield record


class GroupPlacementReportStream(ReportsStream):
    """Where each ad group's ads showed, by day (group_placement_view, segments.date).

    One row per customer, ad group, placement, network, device and day: YouTube channels and
    videos, websites, apps and YouTube TV networks (display names like "(YouTube TV) Hallmark TV"),
    with their metrics. The placement is the view's own string (a channel id, video id, domain or
    app id); placement_type says which.
    """

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            customer.descriptive_name,
            campaign.id,
            campaign.name,
            ad_group.id,
            ad_group.name,
            group_placement_view.placement,
            group_placement_view.placement_type,
            group_placement_view.display_name,
            group_placement_view.target_url,
            group_placement_view.resource_name,
            segments.ad_network_type,
            segments.device,
            metrics.impressions,
            metrics.clicks,
            metrics.cost_micros,
            metrics.conversions,
            metrics.conversions_value,
            metrics.all_conversions,
            metrics.all_conversions_value,
            metrics.view_through_conversions,
            metrics.interactions,
            metrics.video_trueview_views,
            segments.date
        FROM group_placement_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_group_placement_report"
    primary_keys = [
        "customer__id",
        "adGroup__id",
        "groupPlacementView__placement",
        "segments__adNetworkType",
        "segments__device",
        "segments__date",
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "group_placement_report.json"


class SearchQueryReportStream(ReportsStream):
    """Define custom stream for search query reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          search_term_view.search_term,
          segments.keyword.ad_group_criterion,
          segments.keyword.info.match_type,
          segments.keyword.info.text,
          segments.search_term_match_type,
          segments.date
        from
          search_term_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_search_query_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "searchTermView__searchTerm", "segments__date", "segments__keyword__adGroupCriterion", "segments__keyword__info", "segments__searchTermMatchType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "search_query_report.json"

class SearchQueryReportCustomConversionsStream(ReportsStream):
    """Define custom stream for search query conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          ad_group.id,
          campaign.id,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.conversions,
          metrics.conversions_value,
          search_term_view.search_term,
          segments.conversion_action_name,
          segments.keyword.ad_group_criterion,
          segments.search_term_match_type,
          segments.date
        from
          search_term_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_search_query_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "searchTermView__searchTerm", "segments__date", "segments__conversionActionName", "segments__keyword__adGroupCriterion", "segments__searchTermMatchType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "search_query_report_custom_conversions.json"

class VideoStream(ReportsStream):
    """Define custom stream for video reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          video.id,
          video.channel_id,
          video.duration_millis,
          video.resource_name,
          video.title
        from
          video
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_video"
    primary_keys = ["customer__id", "video__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "video.json"

class VideoReportStream(ReportsStream):
    """Define custom stream for video performance reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          customer.descriptive_name,
          campaign.id,
          ad_group.id,
          video.id,
          video.channel_id,
          video.title,
          video.duration_millis,
          ad_group_ad.ad.id,
          ad_group_ad.ad.name,
          metrics.clicks,
          metrics.conversions,
          metrics.conversions_value,
          metrics.cost_micros,
          metrics.impressions,
          metrics.all_conversions,
          metrics.all_conversions_value,
          metrics.video_quartile_p100_rate,
          metrics.video_quartile_p75_rate,
          metrics.video_quartile_p50_rate,
          metrics.video_quartile_p25_rate,
          metrics.video_trueview_view_rate,
          metrics.video_trueview_views,
          segments.date
        from
          video
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_video_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "video__id", "segments__date", "adGroupAd__ad__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "video_report.json"

    def post_process(self, row, context):
        # Google Ads API may return 'id' for video view, or 'video__id' after mapping
        video_id = row.get("video", {}).get("id")
        if not video_id:
            row["video__id"] = "noId"
        else:
            row["video__id"] = video_id
        return row

class VideoReportCustomConversionsStream(ReportsStream):
    """Define custom stream for video conversion reporting."""

    @property
    def gaql(self):
        return f"""
        select
          customer.id,
          campaign.id,
          ad_group.id,
          video.id,
          video.channel_id,
          ad_group_ad.ad.id,
          metrics.conversions,
          metrics.conversions_value,
          metrics.all_conversions,
          metrics.all_conversions_value,
          segments.conversion_action_name,
          segments.date
        from
          video
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_video_report_custom_conversions"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "video__id", "segments__date", "segments__conversionActionName", "adGroupAd__ad__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "video_report_custom_conversions.json"

    def post_process(self, row, context):
        # Google Ads API may return 'id' for video view, or 'video__id' after mapping
        video_id = row.get("video", {}).get("id")
        if not video_id:
            row["video__id"] = "noId"
        else:
            row["video__id"] = video_id
        return row

class KeywordReportsStream(ReportsStream):
    """Define custom stream."""

    @property
    def gaql(self):
        return f"""
            select
                customer.id,
                ad_group.id,
                ad_group_criterion.criterion_id,
                ad_group_criterion.keyword.match_type,
                ad_group_criterion.keyword.text,
                ad_group_criterion.labels,
                ad_group_criterion.position_estimates.first_page_cpc_micros,
                ad_group_criterion.position_estimates.first_position_cpc_micros,
                ad_group_criterion.status,
                campaign.id,
                metrics.absolute_top_impression_percentage,
                metrics.all_conversions,
                metrics.all_conversions_value,
                metrics.clicks,
                metrics.conversions,
                metrics.conversions_value,
                metrics.cost_micros,
                metrics.historical_creative_quality_score,
                metrics.historical_landing_page_quality_score,
                metrics.historical_quality_score,
                metrics.historical_search_predicted_ctr,
                metrics.impressions,
                metrics.search_absolute_top_impression_share,
                metrics.search_budget_lost_absolute_top_impression_share,
                metrics.search_budget_lost_top_impression_share,
                metrics.search_impression_share,
                metrics.search_rank_lost_absolute_top_impression_share,
                metrics.search_rank_lost_impression_share,
                metrics.search_rank_lost_top_impression_share,
                metrics.search_top_impression_share,
                metrics.top_impression_percentage,
                metrics.view_through_conversions,
                segments.date
            from
                keyword_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_keyword_report"
    primary_keys = ["customer__id", "adGroup__id", "adGroupCriterion__criterionId", "campaign__id", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "keyword_report.json"

class KeywordReportCustomConversionsStream(ReportsStream):
    """Define custom stream."""

    @property
    def gaql(self):
        return f"""
            select
                customer.id,
                ad_group.id,
                ad_group_criterion.criterion_id,
                ad_group_criterion.keyword.match_type,
                ad_group_criterion.keyword.text,
                campaign.id,
                metrics.all_conversions,
                metrics.all_conversions_value,
                metrics.conversions,
                metrics.conversions_value,
                segments.conversion_action_name,
                segments.date
            from
                keyword_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_keyword_report_custom_conversions"
    primary_keys = ["customer__id", "adGroup__id", "adGroupCriterion__criterionId", "campaign__id", "segments__conversionActionName", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "keyword_report_custom_conversions.json"

class AdStream(ReportsStream):
    """Stream for basic ad information from Google Ads.

    Every ad (ad_group_ad) of the customer, or, when the runner sends stream_since[stream_ad] (a
    day: its last sync less an overlap), only the ads that may have changed since: ad group ads
    change_status lists as added or changed since that day (change_event misses some: ads created
    with new ad groups in bulk), ads a change event names (AD, AD_GROUP_AD: an ad edited in place),
    and ads that had impressions since that day. The runner merges them into the table by key and
    re-reads every ad on its own schedule (a weekly full refresh). A customer whose change events
    can't be read (the day is past change_event's 30-day limit, or the query fails) is read whole.
    """

    # IN lists of ad ids are long: the query goes in the request body only.
    query_in_url = False
    # Ad ids per query of changed ads.
    IDS_PER_QUERY = 1000

    @property
    def gaql(self):
        query = """
        SELECT
            customer.id,
            ad_group_ad.ad.id,
            ad_group.id,
            ad_group_ad.ad.display_url,
            ad_group_ad.ad.final_app_urls,
            ad_group_ad.ad.final_mobile_urls,
            ad_group_ad.ad.final_url_suffix,
            ad_group_ad.ad.final_urls,
            ad_group_ad.ad.name,
            ad_group_ad.status,
            ad_group_ad.ad.tracking_url_template,
            ad_group_ad.ad.type
        FROM
            ad_group_ad
        """
        return query

    records_jsonpath = "$.results[*]"
    name = "stream_ad"
    primary_keys = ["customer__id", "adGroupAd__ad__id", "adGroup__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "ad.json"

    def since(self) -> Optional[datetime.date]:
        """The day the runner asks for changes since (config stream_since[stream_ad]), or None: every ad."""
        raw = (self.config.get("stream_since") or {}).get(self.name)
        if not raw:
            return None
        try:
            return datetime.date.fromisoformat(str(raw)[:10])
        except ValueError:
            self.logger.warning("stream_ad: stream_since %r is not a day; reading every ad", raw)
            return None

    def get_records(self, context):
        since = self.since()
        if since is None or not context or not context.get("customer_id"):
            yield from super().get_records(context)
            return
        customer = _sanitise_customer_id(str(context["customer_id"]))
        oldest = change_event_oldest_day()
        if since < oldest:
            self.logger.info("stream_ad: customer %s: changes since %s are past change_event's limit; reading every ad", customer, since)
            yield from super().get_records(context)
            return
        try:
            changed = self._changed_ad_ids(context, since)
            served = self._served_ad_ids(context, since)
        except Exception as exc:  # noqa: BLE001 - any failure: read the customer whole instead
            self.logger.warning("stream_ad: customer %s: could not list changed ads (%s); reading every ad", customer, type(exc).__name__)
            yield from super().get_records(context)
            return
        ids = sorted(changed | served, key=int)
        self.logger.info(
            "stream_ad: customer %s: %d ads changed or served since %s (%d changed, %d served)",
            customer, len(ids), since, len(changed), len(served),
        )
        base = self.gaql
        for start in range(0, len(ids), self.IDS_PER_QUERY):
            chunk = ids[start:start + self.IDS_PER_QUERY]
            self._query_override = base + f" WHERE ad_group_ad.ad.id IN ({', '.join(chunk)})"
            try:
                yield from super().get_records(context)
            finally:
                self._query_override = None

    def _changed_ad_ids(self, context, since: datetime.date) -> set:
        # change_status: every ad group ad added or changed; change_event: ads edited in place (AD).
        ids = set(changed_ad_group_ads(self, context, since))
        for row in change_events(
            self, context, since, None,
            fields=["change_event.resource_name", "change_event.change_date_time", "change_event.change_resource_name"],
            resource_types=["AD", "AD_GROUP_AD"],
        ):
            ad_id = ad_id_of((row.get("changeEvent") or {}).get("changeResourceName"))
            if ad_id:
                ids.add(ad_id)
        return ids

    def _served_ad_ids(self, context, since: datetime.date) -> set:
        today = datetime.datetime.now(datetime.timezone.utc).date()
        query = (
            "SELECT ad_group_ad.ad.id FROM ad_group_ad "
            f"WHERE segments.date >= '{since.isoformat()}' AND segments.date <= '{today.isoformat()}' AND metrics.impressions > 0"
        )
        return {
            str(((row.get("adGroupAd") or {}).get("ad") or {}).get("id"))
            for row in self.search(context, query)
            if ((row.get("adGroupAd") or {}).get("ad") or {}).get("id")
        }

class ChangeEventStream(ReportsStream):
    """Who changed what, when, from what to what: the account's change history (change_event).

    One row per change event (change_event.resource_name, unique). Google keeps 30 days and
    answers at most 10,000 rows a query, so the stream reads its own window (the runner's
    stream_windows[stream_change_event], else the last 29 days), clamped to the last 29 days
    whatever it is given, page by page in time order. old_resource and new_resource are the
    resource before and after the change, as JSON; changed_fields lists the fields that changed.
    change_date_time is the account's own time (customer.time_zone). The ids of the campaign, ad
    group, ad and asset are parsed from their resource names.
    """

    FIELDS = [
        "customer.id",
        "customer.time_zone",
        "change_event.resource_name",
        "change_event.change_date_time",
        "change_event.change_resource_type",
        "change_event.change_resource_name",
        "change_event.client_type",
        "change_event.user_email",
        "change_event.resource_change_operation",
        "change_event.changed_fields",
        "change_event.old_resource",
        "change_event.new_resource",
        "change_event.campaign",
        "change_event.ad_group",
        "change_event.asset",
    ]

    @property
    def gaql(self):
        return f"SELECT {', '.join(self.FIELDS)} FROM change_event"

    records_jsonpath = "$.results[*]"
    name = "stream_change_event"
    primary_keys = ["changeEvent__resourceName"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "change_event.json"

    def window(self):
        """(first day, last day or None) of this run: the runner's window clamped to change_event's."""
        own = self.stream_window()
        start = end = None
        try:
            start = datetime.date.fromisoformat(str(own["start_date"])[:10]) if own.get("start_date") else None
            end = datetime.date.fromisoformat(str(own["end_date"])[:10]) if own.get("end_date") else None
        except ValueError:
            self.logger.warning("%s: stream_windows is not a pair of days; reading the last %d days", self.name, CHANGE_EVENT_MAX_DAYS)
            start = end = None
        oldest = change_event_oldest_day()
        if start is None or start < oldest:
            start = oldest
        if end is not None and end < start:
            end = start
        return start, end

    def get_records(self, context):
        if not context or not context.get("customer_id"):
            return
        customer = _sanitise_customer_id(str(context["customer_id"]))
        start, end = self.window()
        count = 0
        for row in change_events(self, context, start, end, fields=self.FIELDS):
            count += 1
            yield self.post_process(row, context)
        self.logger.info("%s: customer %s: %d change events from %s to %s", self.name, customer, count, start, end or "today")

    def post_process(self, row, context):
        row = dict(row)
        event = dict(row.get("changeEvent") or {})
        for key in ("oldResource", "newResource"):
            if key in event:
                event[key] = json.dumps(event[key], sort_keys=True)
        changed = event.get("changedFields")
        if isinstance(changed, (list, dict)):
            event["changedFields"] = json.dumps(changed)
        row["changeEvent"] = event
        row["customer_id"] = _sanitise_customer_id(str(context["customer_id"]))
        row["campaign_id"] = last_id_of(event.get("campaign"))
        row["ad_group_id"] = last_id_of(event.get("adGroup"))
        row["asset_id"] = last_id_of(event.get("asset"))
        row["ad_id"] = ad_id_of(event.get("changeResourceName"))
        return row


class AdReportStream(ReportsStream):
    """Stream for ad report information from Google Ads."""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            ad_group.id,
            ad_group.name,
            ad_group.status,
            ad_group_ad.ad.added_by_google_ads,
            ad_group_ad.ad.device_preference,
            ad_group_ad.ad.display_url,
            ad_group_ad.ad.expanded_text_ad.description,
            ad_group_ad.ad.expanded_text_ad.description2,
            ad_group_ad.ad.expanded_text_ad.headline_part1,
            ad_group_ad.ad.expanded_text_ad.headline_part2,
            ad_group_ad.ad.expanded_text_ad.headline_part3,
            ad_group_ad.ad.expanded_text_ad.path1,
            ad_group_ad.ad.expanded_text_ad.path2,
            ad_group_ad.ad.final_mobile_urls,
            ad_group_ad.ad.final_urls,
            ad_group_ad.ad.id,
            ad_group_ad.ad.legacy_responsive_display_ad.call_to_action_text,
            ad_group_ad.ad.legacy_responsive_display_ad.description,
            ad_group_ad.ad.text_ad.description1,
            ad_group_ad.ad.text_ad.description2,
            ad_group_ad.ad.text_ad.headline,
            ad_group_ad.ad.responsive_search_ad.headlines,
            ad_group_ad.ad.responsive_search_ad.descriptions,
            ad_group_ad.ad.responsive_search_ad.path1,
            ad_group_ad.ad.responsive_search_ad.path2,
            ad_group_ad.ad.responsive_display_ad.headlines,
            ad_group_ad.ad.responsive_display_ad.descriptions,
            ad_group_ad.ad.responsive_display_ad.long_headline,
            ad_group_ad.ad.tracking_url_template,
            ad_group_ad.ad.type,
            ad_group_ad.ad.url_custom_parameters,
            ad_group_ad.labels,
            ad_group_ad.policy_summary.approval_status,
            ad_group_ad.status,
            campaign.id,
            campaign.name,
            campaign.status,
            metrics.all_conversions,
            metrics.all_conversions_value,
            metrics.clicks,
            metrics.conversions,
            metrics.conversions_value,
            metrics.cost_micros,
            metrics.impressions,
            metrics.video_quartile_p100_rate,
            metrics.video_quartile_p75_rate,
            metrics.video_quartile_p50_rate,
            metrics.video_quartile_p25_rate,
            metrics.video_trueview_view_rate,
            metrics.video_trueview_views,
            metrics.view_through_conversions,
            segments.date
        FROM
            ad_group_ad
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """
    records_jsonpath = "$.results[*]"
    name = "stream_ad_report"
    primary_keys = ["customer__id", "adGroupAd__ad__id", "adGroup__id", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "ad_report.json"

    def post_process(self, row, context):
        ad = row.get("adGroupAd", {}).get("ad", {})
        row["headline"] = _resolve_ad_headline(ad)
        row["description"] = _resolve_ad_description(ad)
        return row

class AdStatsStream(ReportsStream):
    """Stream for ad stats information from Google Ads."""

    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                ad_group.id,
                ad_group_ad.ad.id,
                campaign.id,
                metrics.active_view_impressions,
                metrics.active_view_measurability,
                metrics.active_view_measurable_cost_micros,
                metrics.active_view_measurable_impressions,
                metrics.active_view_viewability,
                metrics.clicks,
                metrics.conversions_value,
                metrics.conversions,
                metrics.cost_micros,
                metrics.impressions,
                metrics.interaction_event_types,
                metrics.interactions,
                metrics.view_through_conversions,
                segments.ad_network_type,
                segments.device,
                segments.date
            FROM
                ad_group_ad
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """
    records_jsonpath = "$.results[*]"
    name = "stream_ad_stats"
    primary_keys = ["customer__id", "adGroupAd__ad__id", "adGroup__id", "segments__date", "segments__device", "segments__adNetworkType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "ad_stats.json"

class AdGroupsStream(ReportsStream):
    """Define custom stream."""

    @property
    def gaql(self):
        return """
       SELECT 
        customer.id,
        campaign.id,
        ad_group.url_custom_parameters,
        ad_group.type,
        ad_group.tracking_url_template,
        ad_group.targeting_setting.target_restrictions,
        ad_group.target_roas,
        ad_group.target_cpm_micros,
        ad_group.status,
        ad_group.target_cpa_micros,
        ad_group.resource_name,
        ad_group.percent_cpc_bid_micros,
        ad_group.name,
        ad_group.labels,
        ad_group.id,
        ad_group.final_url_suffix,
        ad_group.excluded_parent_asset_field_types,
        ad_group.effective_target_roas_source,
        ad_group.effective_target_roas,
        ad_group.effective_target_cpa_source,
        ad_group.effective_target_cpa_micros,
        ad_group.display_custom_bid_dimension,
        ad_group.cpv_bid_micros,
        ad_group.cpm_bid_micros,
        ad_group.cpc_bid_micros,
        ad_group.campaign,
        ad_group.base_ad_group,
        ad_group.ad_rotation_mode
       FROM ad_group
       """

    records_jsonpath = "$.results[*]"
    name = "stream_adgroups"
    primary_keys = ["adGroup__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "ad_group.json"

class AdGroupsPerformance(ReportsStream):
    """AdGroups Performance"""

    @property
    def gaql(self):
        return f"""
        SELECT campaign.id, ad_group.id, metrics.impressions, metrics.clicks,
               metrics.cost_micros
               FROM ad_group
               WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_adgroupsperformance"
    primary_keys = ["campaign__id", "adGroup__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "adgroups_performance.json"

class AdGroupReportByWeekStream(ReportsStream):
    """Ad Group Report by Week - Weekly performance data for ad groups"""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            customer.descriptive_name,
            ad_group.campaign,
            ad_group.id,
            ad_group.name,
            segments.week,
            metrics.clicks,
            metrics.content_rank_lost_impression_share,
            metrics.cost_micros,
            metrics.impressions,
            metrics.phone_impressions,
            metrics.search_top_impression_share,
            metrics.search_absolute_top_impression_share,
            metrics.search_budget_lost_absolute_top_impression_share,
            metrics.search_budget_lost_top_impression_share,
            metrics.search_exact_match_impression_share,
            metrics.search_impression_share,
            metrics.search_rank_lost_absolute_top_impression_share,
            metrics.search_rank_lost_impression_share,
            metrics.search_rank_lost_top_impression_share
        FROM ad_group
        WHERE segments.week >= {self.week_start_date} AND segments.week <= {self.week_end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_ad_group_report_by_week"
    primary_keys = ["adGroup__id", "segments__week"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "ad_group_report_by_week.json"

class AgeReportStream(ReportsStream):
    """Age Report"""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            ad_group.id,
            ad_group_criterion.age_range.type,
            ad_group_criterion.criterion_id,
            campaign.id,
            metrics.clicks,
            metrics.conversions,
            metrics.conversions_value,
            metrics.impressions,
            metrics.cost_micros,
            segments.date
        FROM
            age_range_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_age_report"
    primary_keys = ["customer__id", "adGroup__id", "adGroupCriterion__ageRange__type", "campaign__id", "segments__date", "adGroupCriterion__criterionId"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "age_report.json"

class AgeReportCustomConversionsStream(ReportsStream):
    """Age Report Custom Conversions"""

    @property
    def gaql(self):
        return f"""
            select
                customer.id,
                ad_group.id,
                ad_group_criterion.age_range.type,
                ad_group_criterion.criterion_id,
                campaign.id,
                metrics.all_conversions,
                metrics.all_conversions_value,
                metrics.conversions,
                metrics.conversions_value,
                segments.conversion_action_name,
                segments.date
            FROM
                age_range_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_age_report_custom_conversions"
    primary_keys = ["customer__id", "adGroup__id", "adGroupCriterion__ageRange__type", "campaign__id", "segments__date", "adGroupCriterion__criterionId", "segments__conversionActionName"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "age_report_custom_conversions.json"
        
class CampaignPerformance(ReportsStream):
    """Campaign Performance"""

    @property
    def gaql(self):
        return f"""
    SELECT campaign.name, campaign.status, segments.device, segments.date, metrics.impressions, metrics.clicks, metrics.ctr, metrics.average_cpc, metrics.cost_micros FROM campaign WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
    """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_performance"
    primary_keys = [
        "campaign__name",
        "campaign__status",
        "segments__date",
        "segments__device",
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_performance.json"

class CampaignPerformanceByAgeRangeAndDevice(ReportsStream):
    """Campaign Performance By Age Range and Device"""

    @property
    def gaql(self):
        return f"""
    SELECT ad_group_criterion.age_range.type, campaign.name, campaign.status, ad_group.name, segments.date, segments.device, ad_group_criterion.system_serving_status, ad_group_criterion.bid_modifier, metrics.clicks, metrics.impressions, metrics.ctr, metrics.average_cpc, metrics.cost_micros, campaign.advertising_channel_type FROM age_range_view WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
    """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_performance_by_age_range_and_device"
    primary_keys = [
        "adGroup__name",
        "adGroupCriterion__ageRange__type",
        "campaign__name",
        "segments__date",
        "campaign__status",
        "segments__device",
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_performance_by_age_range_and_device.json"

class CampaignPerformanceByGenderAndDevice(ReportsStream):
    """Campaign Performance By Age Range and Device"""

    @property
    def gaql(self):
        return f"""
    SELECT ad_group_criterion.gender.type, campaign.name, campaign.status, ad_group.name, segments.date, segments.device, ad_group_criterion.system_serving_status, ad_group_criterion.bid_modifier, metrics.clicks, metrics.impressions, metrics.ctr, metrics.average_cpc, metrics.cost_micros, campaign.advertising_channel_type FROM gender_view WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
    """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_performance_by_gender_and_device"
    primary_keys = [
        "adGroup__name",
        "adGroupCriterion__gender__type",
        "campaign__name",
        "segments__date",
        "campaign__status",
        "segments__device",
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_performance_by_gender_and_device.json"

class CampaignPerformanceByLocation(ReportsStream):
    """Campaign Performance By Age Range and Device"""

    @property
    def gaql(self):
        return f"""
    SELECT campaign_criterion.location.geo_target_constant, campaign.name, campaign_criterion.bid_modifier, segments.date, metrics.clicks, metrics.impressions, metrics.ctr, metrics.average_cpc, metrics.cost_micros FROM location_view WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date} AND campaign_criterion.status != 'REMOVED'
    """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_performance_by_location"
    primary_keys = [
        "campaignCriterion__location__geoTargetConstant",
        "campaign__name",
        "segments__date",
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_performance_by_location.json"

class CampaignStatsStream(ReportsStream):
    """Campaign Stats Stream"""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            campaign.id,
            campaign.base_campaign,
            metrics.conversions_value,
            metrics.conversions,
            metrics.interactions,
            segments.ad_network_type,
            metrics.interaction_event_types,
            metrics.impressions,
            segments.device,
            metrics.view_through_conversions,
            metrics.active_view_viewability,
            metrics.active_view_impressions,
            metrics.clicks,
            metrics.active_view_measurable_impressions,
            metrics.active_view_measurable_cost_micros,
            metrics.active_view_measurability,
            metrics.cost_micros,
            segments.date
        FROM
            campaign
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_campaign_stats"
    primary_keys = [
        "customer__id",
        "campaign__id",
        "segments__date",
        "segments__device",
        "segments__adNetworkType"
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "campaign_stats.json"

class GeoPerformance(ReportsStream):
    """Geo performance"""

    @property
    def gaql(self):
        return f"""
    SELECT
        campaign.name,
        campaign.status,
        segments.date,
        metrics.clicks,
        metrics.cost_micros,
        metrics.impressions,
        metrics.conversions,
        geographic_view.location_type,
        geographic_view.country_criterion_id
    FROM geographic_view
    WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
    """

    records_jsonpath = "$.results[*]"
    name = "stream_geo_performance"
    primary_keys = [
        "geographicView__countryCriterionId",
        "geographicView__locationType",
        "customer_id",
        "campaign__name",
        "campaign__status",
        "segments__date"
    ]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "geo_performance.json"

class LabelStream(ReportsStream):
    """Define custom stream for labels."""

    @property
    def gaql(self):
        return """
        SELECT
            label.id,
            label.name,
            label.status,
            label.text_label.background_color,
            label.text_label.description
        FROM
            label
        """

    records_jsonpath = "$.results[*]"
    name = "stream_label"
    primary_keys = ["label__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "label.json"

    def post_process(self, row, context):
        """Keep the pre-v26 flat label keys alongside the nested text_label fields."""
        label = row.setdefault("label", {})
        text_label = label.get("textLabel") or {}
        background = text_label.get("backgroundColor")
        description = text_label.get("description")
        if background is not None:
            label["text_label_background_color"] = background
        if description is not None:
            label["text_label_description"] = description
        return row

class LabelReportStream(ReportsStream):
    """Define custom stream for label reporting."""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            campaign.id,
            ad_group.id,
            ad_group_ad.ad.id,
            ad_group_ad.ad.final_urls,
            ad_group.labels,
            ad_group_ad.labels,
            metrics.all_conversions,
            metrics.all_conversions_value,
            metrics.clicks,
            metrics.conversions,
            metrics.conversions_value,
            metrics.cost_micros,
            metrics.impressions,
            segments.date
        FROM
            ad_group_ad
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_label_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "adGroupAd__ad__id", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "label_report.json"

class CountyReportStream(ReportsStream):
    """Define custom stream for county-level reporting."""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            campaign.id,
            campaign.name,
            geographic_view.location_type,
            metrics.clicks,
            metrics.cost_micros,
            metrics.impressions,
            segments.geo_target_county,
            segments.date
        FROM
            geographic_view
        WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_county_report"
    primary_keys = ["customer__id", "campaign__id", "segments__date", "segments__geoTargetCounty", "geographicView__locationType"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "county_report.json"

class CallViewReportStream(ReportsStream):
    """Define custom stream for call tracking reporting (call_view)."""

    @property
    def gaql(self):
        return f"""
        SELECT
            customer.id,
            campaign.id,
            ad_group.id,
            call_view.call_duration_seconds,
            call_view.call_status,
            call_view.call_tracking_display_location,
            call_view.caller_area_code,
            call_view.caller_country_code,
            call_view.end_call_date_time,
            call_view.resource_name,
            call_view.start_call_date_time,
            call_view.type
        FROM call_view
        WHERE call_view.start_call_date_time >= {self.start_date} and call_view.start_call_date_time <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_call_view_report"
    primary_keys = ["customer__id", "campaign__id", "adGroup__id", "callView__resourceName"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "call_view_report.json"

class LandingPageReportStream(ReportsStream):
    """Landing Page Report stream using landing_page_view resource."""

    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                campaign.id,
                landing_page_view.unexpanded_final_url,
                metrics.clicks,
                metrics.impressions,
                metrics.conversions,
                metrics.all_conversions,
                metrics.conversions_value,
                metrics.all_conversions_value,
                metrics.cost_micros,
                metrics.mobile_friendly_clicks_percentage,
                metrics.speed_score,
                metrics.valid_accelerated_mobile_pages_clicks_percentage,
                segments.date
            FROM landing_page_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_landing_page_report"
    primary_keys = ["customer__id", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "landing_page_report.json"

class LandingPageReportCustomConversionsStream(ReportsStream):
    """Landing Page Report Custom Conversions stream using landing_page_view resource."""

    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                campaign.id,
                landing_page_view.unexpanded_final_url,
                metrics.conversions,
                metrics.conversions_value,
                metrics.all_conversions,
                metrics.all_conversions_value,
                segments.conversion_action_name,
                segments.date
            FROM landing_page_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """

    records_jsonpath = "$.results[*]"
    name = "stream_landing_page_report_custom_conversions"
    primary_keys = ["customer__id", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "landing_page_report_custom_conversions.json"

class ShoppingReportStream(ReportsStream):
    """Define custom stream for shopping report."""
    
    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                segments.date,
                metrics.all_conversions,
                metrics.all_conversions_value,
                metrics.clicks,
                metrics.conversions,
                metrics.conversions_value,
                metrics.cost_micros,
                metrics.cost_of_goods_sold_micros,
                metrics.gross_profit_margin,
                metrics.gross_profit_micros,
                metrics.impressions,
                metrics.lead_cost_of_goods_sold_micros,
                metrics.lead_gross_profit_micros,
                metrics.lead_revenue_micros,
                metrics.lead_units_sold,
                metrics.orders,
                metrics.revenue_micros,
                metrics.units_sold,
                segments.product_brand,
                segments.product_title
            FROM
                shopping_performance_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """
    
    records_jsonpath = "$.results[*]"
    name = "stream_shopping_report"
    primary_keys = ["customer__id", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "shopping_report.json"


class ShoppingReportCustomConversionsStream(ReportsStream):
    """Define custom stream for shopping report with custom conversions."""
    
    @property
    def gaql(self):
        return f"""
            SELECT
                customer.id,
                segments.date,
                metrics.all_conversions,
                metrics.all_conversions_value,
                metrics.conversions,
                metrics.conversions_value,
                segments.conversion_action_name,
                segments.product_brand,
                segments.product_title
            FROM
                shopping_performance_view
            WHERE segments.date >= {self.start_date} and segments.date <= {self.end_date}
        """
    
    records_jsonpath = "$.results[*]"
    name = "stream_shopping_report_custom_conversions"
    primary_keys = ["customer__id", "segments__date"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "shopping_report_custom_conversions.json"


class ConversionActionsStream(ReportsStream):
    """Define custom stream for conversion actions."""
    
    @property
    def gaql(self):
        return """
            SELECT
                customer.id,
                conversion_action.id,
                conversion_action.name,
                conversion_action.status,
                conversion_action.type,
                conversion_action.category,
                conversion_action.origin,
                conversion_action.primary_for_goal,
                conversion_action.include_in_conversions_metric,
                conversion_action.counting_type,
                conversion_action.click_through_lookback_window_days,
                conversion_action.view_through_lookback_window_days,
                conversion_action.value_settings.default_value,
                conversion_action.value_settings.default_currency_code,
                conversion_action.value_settings.always_use_default_value,
                conversion_action.phone_call_duration_seconds,
                conversion_action.app_id,
                conversion_action.mobile_app_vendor,
                conversion_action.owner_customer,
                conversion_action.resource_name
            FROM
                conversion_action
        """
    
    records_jsonpath = "$.results[*]"
    name = "stream_conversion_actions"
    primary_keys = ["customer__id", "conversionAction__id"]
    replication_key = None
    schema_filepath = SCHEMAS_DIR / "conversion_actions.json"