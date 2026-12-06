"""GoogleAds tap class."""

import sys
from datetime import datetime, timedelta, timezone
from typing import List

from singer_sdk import Stream, Tap
from singer_sdk import typing as th  # JSON schema typing helpers
from singer_sdk.exceptions import ConfigValidationError

from tap_googleads import custom_reports

from tap_googleads.streams import (
    AccessibleCustomers,
    AccountsStream,
    AdGroupsPerformance,
    AdGroupReportByWeekStream,
    AdGroupsStream,
    AdPerformanceReportConversionStats,
    AdReportStream,
    AdStream,
    AdStatsStream,
    AgeReportStream,
    AgeReportCustomConversionsStream,
    CampaignPerformance,
    CampaignPerformanceByAgeRangeAndDevice,
    CampaignPerformanceByGenderAndDevice,
    CampaignPerformanceByLocation,
    CampaignStatsStream,
    CampaignsStream,
    CampaignReportsStream,
    ChangeEventStream,
    CampaignReportCustomConversionsStream,
    CampaignReportByMonthStream,
    CampaignReportByHourStream,
    CityReportStream,
    CityReportCustomConversionsStream,
    ClickViewReportStream,
    ConversionActionsStream,
    CountyReportStream,
    CountryReportStream,
    CountryReportCustomConversionsStream,
    CustomerHierarchyStream,
    DemoDeviceStream,
    DemoDeviceCustomConversionsStream,
    DemoRegionStream,
    DemoRegionCustomConversionsStream,
    ExpandedTextAdStream,
    GenderReportStream,
    GenderReportCustomConversionsStream,
    GeoPerformance,
    GeotargetsStream,
    KeywordReportsStream,
    KeywordReportCustomConversionsStream,
    LabelReportStream,
    LabelStream,
    LandingPageReportStream,
    LandingPageReportCustomConversionsStream,
    MetroReportStream,
    MetroReportCustomConversionsStream,
    PostalCodeReportStream,
    PostalCodeReportCustomConversionsStream,
    PostalCodeReportCampaignLevelStream,
    PostalCodeReportCampaignLevelCustomConversionsStream,
    RegionReportStream,
    RegionReportCustomConversionsStream,
    ResponsiveSearchAdStream,
    ResponsiveSearchAdAssetStream,
    AdAssetReportStream,
    GroupPlacementReportStream,
    SearchQueryReportStream,
    SearchQueryReportCustomConversionsStream,
    ShoppingReportStream,
    ShoppingReportCustomConversionsStream,
    VideoStream,
    VideoReportStream,
    VideoReportCustomConversionsStream,
)

STREAM_TYPES = [
    AccountsStream,
    AdStream,
    AdReportStream,
    AdGroupsStream,
    AdStatsStream,
    AdGroupsPerformance,
    AdGroupReportByWeekStream,
    AdPerformanceReportConversionStats,
    AccessibleCustomers,
    AgeReportStream,
    AgeReportCustomConversionsStream,
    CampaignPerformance,
    CampaignPerformanceByAgeRangeAndDevice,
    CampaignPerformanceByGenderAndDevice,
    CampaignPerformanceByLocation,
    CampaignStatsStream,
    CampaignReportsStream,
    CampaignReportCustomConversionsStream,
    CampaignReportByMonthStream,
    CampaignReportByHourStream,
    CampaignsStream,
    ChangeEventStream,
    CityReportStream,
    CityReportCustomConversionsStream,
    ClickViewReportStream,
    ConversionActionsStream,
    CountryReportStream,
    CountryReportCustomConversionsStream,
    CountyReportStream,
    CustomerHierarchyStream,
    DemoDeviceStream,
    DemoDeviceCustomConversionsStream,
    DemoRegionStream,
    DemoRegionCustomConversionsStream,
    ExpandedTextAdStream,
    GenderReportStream,
    GenderReportCustomConversionsStream,
    GeotargetsStream,
    GeoPerformance,
    KeywordReportsStream,
    KeywordReportCustomConversionsStream,
    LabelStream,
    LabelReportStream,
    LandingPageReportStream,
    LandingPageReportCustomConversionsStream,
    MetroReportStream,
    MetroReportCustomConversionsStream,
    PostalCodeReportStream,
    PostalCodeReportCustomConversionsStream,
    PostalCodeReportCampaignLevelStream,
    PostalCodeReportCampaignLevelCustomConversionsStream,
    RegionReportStream,
    RegionReportCustomConversionsStream,
    ResponsiveSearchAdStream,
    ResponsiveSearchAdAssetStream,
    AdAssetReportStream,
    GroupPlacementReportStream,
    SearchQueryReportStream,
    SearchQueryReportCustomConversionsStream,
    ShoppingReportStream,
    ShoppingReportCustomConversionsStream,
    VideoStream,
    VideoReportStream,
    VideoReportCustomConversionsStream,
]

CUSTOMER_ID_TYPE = th.StringType()


class TapGoogleAds(Tap):
    """GoogleAds tap class."""

    name = "tap-googleads"

    _refresh_token = th.Property(
        "refresh_token",
        th.StringType,
        required=True,
        secret=True,
    )
    _end_date = datetime.now(timezone.utc).date()
    _start_date = _end_date - timedelta(days=30)

    config_jsonschema = th.PropertiesList(
        th.Property(
            "client_id",
            th.StringType,
        ),
        th.Property(
            "client_secret",
            th.StringType,
            secret=True,
        ),
        th.Property(
            "refresh_proxy_url",
            th.StringType,
        ),
        th.Property(
            "refresh_proxy_url_auth",
            th.StringType,
            secret=True,
        ),
        _refresh_token,
        th.Property(
            "developer_token",
            th.StringType,
            required=True,
            secret=True,
        ),
        th.Property(
            "login_customer_id",
            CUSTOMER_ID_TYPE,
            description="Value to use in the login-customer-id header if using a manager customer account. See https://developers.google.com/search-ads/reporting/concepts/login-customer-id for more info.",
        ),
        th.Property(
            "customer_ids",
            CUSTOMER_ID_TYPE,
            description="Comma seperated string. Get data for the provided customers only, rather than all accessible customers. Takes precedence over `customer_id`.",
        ),
        th.Property(
            "customer_id",
            CUSTOMER_ID_TYPE,
            description="Get data for the provided customer only, rather than all accessible customers. Superseeded by `customer_ids`.",
        ),
        th.Property(
            "lookback_days",
            th.IntegerType,
            description="Number of days to look back when no start_date is provided. Defaults to 30.",
            default=30,
        ),
        th.Property(
            "start_date",
            th.DateType,
            # No schema default: the SDK fills defaults into the config, which made lookback_days
            # unreachable (every run started 30 days back). __init__ applies lookback_days.
            description="ISO start date for all of the streams that use date-based filtering. If not provided, defaults to lookback_days before the current day.",
        ),
        th.Property(
            "start_dates_by_customer",
            th.ObjectType(additional_properties=th.DateType),
            description="Per customer id, an ISO start date that replaces start_date for that customer's reports (e.g. a 90-day conversion window). Others use start_date.",
        ),
        th.Property(
            "lookback_by_conversion_window",
            th.BooleanType,
            description="Each customer's reports start at least its longest conversion window back (its enabled conversion actions' click-through lookback window, read once per run), when that is before its start date: conversions are booked on the day of the click. Not for streams with their own window (stream_windows).",
            default=False,
        ),
        th.Property(
            "end_date",
            th.DateType,
            description="ISO end date for all of the streams that use date-based filtering. Defaults to the current day.",
            default=_end_date.isoformat(),
        ),
        th.Property(
            "stream_windows",
            th.ObjectType(additional_properties=th.ObjectType(
                th.Property("start_date", th.DateType),
                th.Property("end_date", th.DateType),
            )),
            description="Per stream, its own window (start_date, end_date) instead of start_date / end_date: set by the runner from the stream's sync policy (stream_change_event: a rolling window, clamped to change_event's 30 days).",
        ),
        th.Property(
            "stream_since",
            th.ObjectType(additional_properties=th.DateType),
            description="Per stream, read only what changed since this day (stream_ad: ads named by change events or with impressions since then). Missing: the stream is read whole.",
        ),
        th.Property(
            "custom_reports",
            th.ArrayType(th.ObjectType(
                th.Property("name", th.StringType, required=True),
                th.Property("resource", th.StringType, required=True),
                th.Property("fields", th.ArrayType(th.StringType), required=True),
            )),
            description=(
                "Reports of your own, each a stream named stream_custom_<name>: one Google Ads view "
                "(resource, the GAQL FROM) and its fields (attributes, segments, metrics), exactly one of "
                "segments.date, segments.week or segments.month among them. The ids the view carries and its "
                "resource_name are added. A report Google refuses fails alone (the others sync; exit 1)."
            ),
        ),
        th.Property(
            "enable_click_view_report_stream",
            th.BooleanType,
            description="Enables the tap's ClickViewReportStream. This requires setting up / permission on your google ads account(s)",
            default=False,
        ),
    ).to_dict()

    def __init__(self, *args, **kwargs):
        # Custom reports Google refused this run: stream name -> Google's message.
        self.failed_custom_reports = {}
        # Location names of custom reports' location segments, by resource name, looked up once a run.
        self.geo_target_names = {}
        self._custom_streams = None
        super().__init__(*args, **kwargs)
        if "start_date" not in self.config:
            lookback_days = self.config.get("lookback_days", 30)
            self._config["start_date"] = (datetime.now(timezone.utc).date() - timedelta(days=lookback_days)).isoformat()

    def setup_mapper(self):
        self._config.setdefault("flattening_enabled", True)
        self._config.setdefault("flattening_max_depth", 2)

        return super().setup_mapper()


    def discover_streams(self) -> List[Stream]:
        """Return a list of discovered streams."""
        if self.config["enable_click_view_report_stream"]:
            STREAM_TYPES.append(ClickViewReportStream)
        return [stream_class(tap=self) for stream_class in STREAM_TYPES] + self.custom_report_streams()

    def custom_report_streams(self) -> List[Stream]:
        """The config's custom reports, one stream each (typed from Google's field list, read once)."""
        if self._custom_streams is None:
            try:
                reports = custom_reports.check(self.config.get("custom_reports") or [])
            except custom_reports.CustomReportError as exc:
                raise ConfigValidationError(str(exc)) from None
            self._custom_streams = custom_reports.build_streams(self, reports)
        return self._custom_streams

    def sync_all(self) -> None:
        """Every selected stream; then, when Google refused a custom report, name it and exit 1
        (the others synced; the runner loads them and leaves that report's table as it was)."""
        super().sync_all()
        if self.failed_custom_reports:
            names = ", ".join(sorted(self.failed_custom_reports))
            print(f"CRITICAL Streams failed: {names}", file=sys.stderr, flush=True)
            sys.exit(1)

    def _validate_config(self, *, raise_errors: bool = True) -> None:
        """Validate configuration.

        Raises:
            ConfigValidationError: If the configuration is invalid.
        """
        super()._validate_config(raise_errors=raise_errors)

        client_id = self.config.get("client_id")
        client_secret = self.config.get("client_secret")
        refresh_proxy_url = self.config.get("refresh_proxy_url")
        refresh_proxy_url_auth = self.config.get("refresh_proxy_url_auth")

        # Validate that either standard OAuth or proxy OAuth credentials are provided
        has_standard_oauth = bool(client_id) and bool(client_secret)
        has_proxy_oauth = bool(refresh_proxy_url) and bool(refresh_proxy_url_auth)

        if not (has_standard_oauth or has_proxy_oauth):
            raise ConfigValidationError(
                "Authentication configuration is invalid. Must provide either:\n"
                "1. Both 'client_id' and 'client_secret' for standard OAuth, or\n"
                "2. Both 'refresh_proxy_url' and 'refresh_proxy_url_auth' for proxy OAuth"
            )

        if has_standard_oauth and has_proxy_oauth:
            self.logger.warning(
                "Both standard OAuth and proxy OAuth credentials provided. "
                "Standard OAuth credentials will take precedence."
            )

if __name__ == "__main__":
    TapGoogleAds.cli()

