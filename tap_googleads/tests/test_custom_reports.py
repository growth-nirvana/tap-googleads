"""custom_reports: one stream per report, its GAQL, schema and key from the report and Google's
field list; a report Google refuses fails alone."""

import io
import json
import unittest
from contextlib import redirect_stderr
from unittest import mock

import responses

from tap_googleads import custom_reports
from tap_googleads.tap import TapGoogleAds

TOKEN_URL = "https://www.googleapis.com/oauth2/v4/token"
FIELDS_URL = "https://googleads.googleapis.com/v26/googleAdsFields:search"

REPORT = {
    "name": "keyword_device_daily",
    "resource": "keyword_view",
    "fields": [
        "campaign.name",
        "ad_group_criterion.keyword.text",
        "ad_group_criterion.keyword.match_type",
        "segments.date",
        "segments.device",
        "metrics.cost_micros",
        "metrics.clicks",
        "metrics.conversions",
    ],
}

# googleAdsFields:search rows as Google returns them (v26).
FIELD_ROWS = [
    {"name": "keyword_view", "category": "RESOURCE", "dataType": "MESSAGE", "isRepeated": False,
     "attributeResources": ["ad_group", "ad_group_criterion", "campaign", "customer"]},
    {"name": "campaign.name", "category": "ATTRIBUTE", "dataType": "STRING", "isRepeated": False},
    {"name": "campaign.id", "category": "ATTRIBUTE", "dataType": "INT64", "isRepeated": False},
    {"name": "customer.id", "category": "ATTRIBUTE", "dataType": "INT64", "isRepeated": False},
    {"name": "ad_group.id", "category": "ATTRIBUTE", "dataType": "INT64", "isRepeated": False},
    {"name": "ad_group_criterion.criterion_id", "category": "ATTRIBUTE", "dataType": "INT64", "isRepeated": False},
    {"name": "ad_group_criterion.keyword.text", "category": "ATTRIBUTE", "dataType": "STRING", "isRepeated": False},
    {"name": "ad_group_criterion.keyword.match_type", "category": "ATTRIBUTE", "dataType": "ENUM", "isRepeated": False},
    {"name": "segments.date", "category": "SEGMENT", "dataType": "DATE", "isRepeated": False},
    {"name": "segments.device", "category": "SEGMENT", "dataType": "ENUM", "isRepeated": False},
    {"name": "metrics.cost_micros", "category": "METRIC", "dataType": "INT64", "isRepeated": False},
    {"name": "metrics.clicks", "category": "METRIC", "dataType": "INT64", "isRepeated": False},
    {"name": "metrics.conversions", "category": "METRIC", "dataType": "DOUBLE", "isRepeated": False},
]

REFUSED = {
    "error": {
        "code": 400,
        "message": "Request contains an invalid argument.",
        "status": "INVALID_ARGUMENT",
        "details": [{
            "@type": "type.googleapis.com/google.ads.googleads.v26.errors.GoogleAdsFailure",
            "errors": [{
                "errorCode": {"queryError": "PROHIBITED_SEGMENT_WITH_METRIC_IN_SELECT_OR_WHERE_CLAUSE"},
                "message": "Cannot select the following segments because at least one unsupported metric is found "
                "in SELECT or WHERE clause: 'segments.conversion_action_name'(unsupported metrics: 'cost_micros').",
            }],
            "requestId": "IqKQRVri0mnGy9g4djehVw",
        }],
    }
}


def _config(**extra):
    return {
        "client_id": "c", "client_secret": "s", "refresh_token": "r", "developer_token": "d",
        "customer_ids": "1111111111", "start_date": "2026-11-28", "end_date": "2026-12-04",
        "custom_reports": [REPORT], **extra,
    }


def _mock_google():
    responses.add(responses.POST, TOKEN_URL, json={"access_token": "t", "expires_in": 3600})
    responses.add(responses.POST, FIELDS_URL, json={"results": FIELD_ROWS, "totalResultsCount": len(FIELD_ROWS)})


class TestCheck(unittest.TestCase):
    def test_a_good_report_passes(self) -> None:
        self.assertEqual(custom_reports.check([REPORT])[0]["fields"], REPORT["fields"])

    def test_exactly_one_time_segment(self) -> None:
        with self.assertRaisesRegex(custom_reports.CustomReportError, "exactly one of segments.date"):
            custom_reports.check([{**REPORT, "fields": ["campaign.name", "metrics.clicks"]}])
        with self.assertRaisesRegex(custom_reports.CustomReportError, "exactly one"):
            custom_reports.check([{**REPORT, "fields": ["segments.date", "segments.week", "metrics.clicks"]}])

    def test_a_metric_a_name_and_one_view(self) -> None:
        with self.assertRaisesRegex(custom_reports.CustomReportError, "at least one metric"):
            custom_reports.check([{**REPORT, "fields": ["segments.date", "campaign.name"]}])
        with self.assertRaisesRegex(custom_reports.CustomReportError, "letters, numbers"):
            custom_reports.check([{**REPORT, "name": "bad name"}])
        with self.assertRaisesRegex(custom_reports.CustomReportError, "another report"):
            custom_reports.check([REPORT, {**REPORT, "name": "KEYWORD_device_daily"}])
        with self.assertRaisesRegex(custom_reports.CustomReportError, "one Google Ads view"):
            custom_reports.check([{**REPORT, "resource": "keyword_view, campaign"}])
        with self.assertRaisesRegex(custom_reports.CustomReportError, "not a Google Ads field"):
            custom_reports.check([{**REPORT, "fields": [*REPORT["fields"], "metrics.clicks FROM campaign --"]}])


class TestStream(unittest.TestCase):
    @responses.activate
    def _stream(self, report=REPORT, **extra):
        _mock_google()
        tap = TapGoogleAds(config=_config(custom_reports=[report], **extra))
        streams = {s.name: s for s in tap.discover_streams()}
        return tap, streams["stream_custom_" + report["name"]]

    def test_ids_and_resource_name_are_added_and_the_query_has_the_window(self) -> None:
        _, stream = self._stream()
        self.assertEqual(
            stream.fields[:5],
            ["customer.id", "campaign.id", "ad_group.id", "ad_group_criterion.criterion_id", "keyword_view.resource_name"],
        )
        q = stream.gaql
        self.assertIn("FROM keyword_view", q)
        self.assertIn("WHERE segments.date >= '2026-11-28' AND segments.date <= '2026-12-04'", q)
        self.assertNotIn("ad_group_ad.ad.id", q)

    def test_joinable_resources_are_attribute_resources_and_selectable_with_resources(self) -> None:
        meta = {"attributeResources": ["customer"],
                "selectableWith": ["campaign", "ad_group", "segments.date", "metrics.clicks", "ad_group.name"]}
        self.assertEqual(custom_reports.joinable_resources(meta), ["customer", "campaign", "ad_group"])
        self.assertEqual(custom_reports.joinable_resources(None), [])

    @responses.activate
    def test_geographic_view_rows_carry_campaign_and_ad_group_ids(self) -> None:
        # geographic_view: Google lists campaign and ad_group in selectable_with, not attribute_resources.
        rows = [r for r in FIELD_ROWS if r["name"] != "keyword_view"] + [
            {"name": "geographic_view", "category": "RESOURCE", "dataType": "MESSAGE", "isRepeated": False,
             "attributeResources": ["customer"],
             "selectableWith": ["ad_group", "campaign", "customer", "segments.date", "metrics.clicks"]},
        ]
        responses.add(responses.POST, TOKEN_URL, json={"access_token": "t", "expires_in": 3600})
        responses.add(responses.POST, FIELDS_URL, json={"results": rows})
        report = {"name": "geo", "resource": "geographic_view",
                  "fields": ["segments.date", "segments.geo_target_city", "metrics.clicks"]}
        tap = TapGoogleAds(config=_config(custom_reports=[report]))
        stream = next(s for s in tap.discover_streams() if s.name == "stream_custom_geo")
        self.assertEqual(stream.fields[:4], ["customer.id", "campaign.id", "ad_group.id", "geographic_view.resource_name"])
        self.assertEqual(
            stream.primary_keys,
            ["customer__id", "geographicView__resourceName", "campaign__id", "adGroup__id",
             "segments__date", "segments__geoTargetCity"],
        )

    def test_week_and_month_windows_are_whole(self) -> None:
        fields = [f for f in REPORT["fields"] if f != "segments.date"]
        _, weekly = self._stream({**REPORT, "name": "w", "fields": [*fields, "segments.week"]})
        self.assertIn("segments.week >= '2026-11-23' AND segments.week <= '2026-11-30'", weekly.gaql)
        _, monthly = self._stream({**REPORT, "name": "m", "fields": [*fields, "segments.month"]})
        self.assertIn("segments.month >= '2026-11-01' AND segments.month <= '2026-12-01'", monthly.gaql)

    def test_customer_window(self) -> None:
        _, stream = self._stream(start_dates_by_customer={"1111111111": "2026-09-01"})
        stream._date_customer = "1111111111"
        self.assertIn("segments.date >= '2026-09-01'", stream.gaql)

    def test_schema_types_and_key(self) -> None:
        _, stream = self._stream()
        props = stream.schema["properties"]
        self.assertEqual(props["metrics__costMicros"]["type"], ["integer", "null"])
        self.assertEqual(props["metrics__conversions"]["type"], ["number", "null"])
        self.assertEqual(props["campaign__id"]["type"], ["string", "null"])
        self.assertEqual(props["adGroupCriterion__keyword__matchType"]["type"], ["string", "null"])
        self.assertEqual(props["segments__date"], {"type": ["string", "null"], "format": "date"})
        self.assertIn("keywordView__resourceName", props)
        self.assertEqual(
            stream.primary_keys,
            ["customer__id", "keywordView__resourceName", "campaign__id", "adGroup__id",
             "adGroupCriterion__criterionId", "segments__date", "segments__device"],
        )

    def test_int64_values_become_integers(self) -> None:
        _, stream = self._stream()
        row = stream.post_process({"metrics": {"costMicros": "133400000", "clicks": "1", "conversions": 2.0}})
        self.assertEqual(row["metrics"], {"costMicros": 133400000, "clicks": 1, "conversions": 2.0})

    def test_without_custom_reports_the_field_list_is_never_read(self) -> None:
        with responses.RequestsMock() as rsps:
            tap = TapGoogleAds(config=_config(custom_reports=[]))
            self.assertFalse([s for s in tap.discover_streams() if s.name.startswith("stream_custom_")])
            self.assertEqual(len(rsps.calls), 0)

    def test_a_bad_report_fails_the_config(self) -> None:
        from singer_sdk.exceptions import ConfigValidationError

        with self.assertRaises(ConfigValidationError):
            TapGoogleAds(config=_config(custom_reports=[{**REPORT, "fields": ["metrics.clicks"]}]))


class TestRefused(unittest.TestCase):
    @responses.activate
    def test_a_refused_report_fails_alone_with_googles_words(self) -> None:
        _mock_google()
        tap = TapGoogleAds(config=_config())
        stream = next(s for s in tap.discover_streams() if s.name == "stream_custom_keyword_device_daily")
        responses.add(
            responses.POST,
            "https://googleads.googleapis.com/v26/customers/1111111111/googleAds:search",
            json=REFUSED,
            status=400,
        )
        err = io.StringIO()
        with redirect_stderr(err):
            rows = list(stream.get_records({"customer_id": "1111111111"}))
            # A second customer isn't asked: the fields are refused for all.
            rows += list(stream.get_records({"customer_id": "2222222222"}))
        self.assertEqual(rows, [])
        out = err.getvalue()
        self.assertIn("CUSTOM REPORT FAILED stream_custom_keyword_device_daily customer 1111111111:", out)
        self.assertIn("unsupported metrics: 'cost_micros'", out)
        self.assertIn("PROHIBITED_SEGMENT_WITH_METRIC_IN_SELECT_OR_WHERE_CLAUSE", out)
        self.assertIn("request IqKQRVri0mnGy9g4djehVw", out)
        self.assertIn("stream_custom_keyword_device_daily", tap.failed_custom_reports)
        search_calls = [c for c in responses.calls if "googleAds:search" in c.request.url]
        self.assertEqual(len(search_calls), 1)
        self.assertIn("FROM keyword_view", json.loads(search_calls[0].request.body)["query"])

    def test_sync_all_names_the_failed_streams_and_exits_1(self) -> None:
        tap = TapGoogleAds(config=_config(custom_reports=[]))
        tap.failed_custom_reports = {"stream_custom_a": "no"}
        err = io.StringIO()
        with mock.patch("singer_sdk.Tap.sync_all"), redirect_stderr(err), self.assertRaises(SystemExit) as stop:
            tap.sync_all()
        self.assertEqual(stop.exception.code, 1)
        self.assertIn("CRITICAL Streams failed: stream_custom_a", err.getvalue())

    @responses.activate
    def test_other_errors_still_fail_the_run(self) -> None:
        _mock_google()
        tap = TapGoogleAds(config=_config())
        stream = next(s for s in tap.discover_streams() if s.name == "stream_custom_keyword_device_daily")
        responses.add(responses.POST, "https://googleads.googleapis.com/v26/customers/1111111111/googleAds:search",
                      json={"error": {"code": 500, "message": "boom", "status": "INTERNAL"}}, status=500)
        with mock.patch("time.sleep"), self.assertRaises(Exception):
            list(stream.get_records({"customer_id": "1111111111"}))
        self.assertEqual(tap.failed_custom_reports, {})


if __name__ == "__main__":
    unittest.main()
