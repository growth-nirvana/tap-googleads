"""stream_group_placement_report: where each ad group's ads showed, by day."""

import unittest

from tap_googleads.streams import GroupPlacementReportStream
from tap_googleads.tap import TapGoogleAds

# GAQL field -> the column it arrives as (flattened).
FIELDS = {
    "customer.id": "customer__id",
    "customer.descriptive_name": "customer__descriptiveName",
    "campaign.id": "campaign__id",
    "campaign.name": "campaign__name",
    "ad_group.id": "adGroup__id",
    "ad_group.name": "adGroup__name",
    "group_placement_view.placement": "groupPlacementView__placement",
    "group_placement_view.placement_type": "groupPlacementView__placementType",
    "group_placement_view.display_name": "groupPlacementView__displayName",
    "group_placement_view.target_url": "groupPlacementView__targetUrl",
    "group_placement_view.resource_name": "groupPlacementView__resourceName",
    "segments.ad_network_type": "segments__adNetworkType",
    "segments.device": "segments__device",
    "metrics.impressions": "metrics__impressions",
    "metrics.clicks": "metrics__clicks",
    "metrics.cost_micros": "metrics__costMicros",
    "metrics.conversions": "metrics__conversions",
    "metrics.conversions_value": "metrics__conversionsValue",
    "metrics.all_conversions": "metrics__allConversions",
    "metrics.all_conversions_value": "metrics__allConversionsValue",
    "metrics.view_through_conversions": "metrics__viewThroughConversions",
    "metrics.interactions": "metrics__interactions",
    "metrics.video_trueview_views": "metrics__videoTrueviewViews",
    "segments.date": "segments__date",
}

# A row as the API returns it (customer 1332155717's YouTube TV campaign, 2026-11-29).
ROW = {
    "customer": {"id": "1332155717", "descriptiveName": "Family Leisure",
                 "resourceName": "customers/1332155717"},
    "campaign": {"id": "24555283084", "name": "Family Leisure - YouTube TV - IO 55555"},
    "adGroup": {"id": "203304844998", "name": "Video - Non-skippable reach - YouTube TV"},
    "groupPlacementView": {
        "placement": "UCS06B06HneHRJbMkH6lP52A",
        "placementType": "YOUTUBE_CHANNEL",
        "displayName": "(YouTube TV) Hallmark TV",
        "targetUrl": "",
        "resourceName": "customers/1332155717/groupPlacementViews/203304844998~OTBfVUNTMDZCMDZIbmVIUkpiTWtINmxQNTJB",
    },
    "segments": {"date": "2026-11-29", "device": "CONNECTED_TV", "adNetworkType": "YOUTUBE"},
    "metrics": {"impressions": "134", "clicks": "0", "costMicros": "7504707", "conversions": 0,
                "videoTrueviewViews": "0"},
}


def _tap() -> TapGoogleAds:
    return TapGoogleAds(
        config={
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "refresh_token": "test_refresh",
            "developer_token": "test_dev_token",
            "start_date": "2026-11-28",
            "end_date": "2026-11-30",
        }
    )


class TestGroupPlacementReport(unittest.TestCase):
    def setUp(self) -> None:
        self.stream = GroupPlacementReportStream(tap=_tap())

    def test_registered(self) -> None:
        self.assertIn("stream_group_placement_report", [s.name for s in _tap().discover_streams()])

    def test_gaql_selects_every_field_by_day(self) -> None:
        q = self.stream.gaql.lower()
        self.assertIn("from group_placement_view", q)
        self.assertIn("segments.date >= '2026-11-28' and segments.date <= '2026-11-30'", q)
        for field in FIELDS:
            with self.subTest(field=field):
                self.assertIn(field + ",", q.replace("segments.date\n", "segments.date,\n"))

    def test_schema_declares_every_column(self) -> None:
        props = self.stream.schema["properties"]
        for column in FIELDS.values():
            with self.subTest(column=column):
                self.assertIn(column, props)
        self.assertEqual(props["segments__date"]["format"], "date")
        self.assertEqual(props["metrics__conversions"]["type"], ["number", "null"])

    def test_keys_are_the_placement_network_device_and_day(self) -> None:
        self.assertEqual(
            self.stream.primary_keys,
            ["customer__id", "adGroup__id", "groupPlacementView__placement",
             "segments__adNetworkType", "segments__device", "segments__date"],
        )

    def test_record_flattens_to_the_schema(self) -> None:
        record = list(self.stream._generate_record_messages(dict(ROW)))[0].record
        self.assertEqual(record["groupPlacementView__displayName"], "(YouTube TV) Hallmark TV")
        self.assertEqual(record["groupPlacementView__placementType"], "YOUTUBE_CHANNEL")
        self.assertEqual(record["segments__device"], "CONNECTED_TV")
        self.assertEqual(record["segments__adNetworkType"], "YOUTUBE")
        self.assertEqual(record["campaign__name"], "Family Leisure - YouTube TV - IO 55555")
        self.assertEqual(record["metrics__costMicros"], "7504707")
        self.assertEqual(record["segments__date"], "2026-11-29")


if __name__ == "__main__":
    unittest.main()
