"""Tests for the campaign report stream (stream_campaign_report) video metrics."""

import json
import unittest
from pathlib import Path

from tap_googleads.streams import SCHEMAS_DIR, CampaignReportsStream
from tap_googleads.tap import TapGoogleAds

# GAQL field -> the flattened column it arrives as (v20+ names: video_views became
# video_trueview_views, video_view_rate became video_trueview_view_rate).
VIDEO_METRICS = {
    "metrics.video_quartile_p100_rate": "metrics__videoQuartileP100Rate",
    "metrics.video_quartile_p75_rate": "metrics__videoQuartileP75Rate",
    "metrics.video_quartile_p50_rate": "metrics__videoQuartileP50Rate",
    "metrics.video_quartile_p25_rate": "metrics__videoQuartileP25Rate",
    "metrics.video_trueview_view_rate": "metrics__videoTrueviewViewRate",
    "metrics.video_trueview_views": "metrics__videoTrueviewViews",
}


def _minimal_tap_config() -> dict:
    return {
        "client_id": "test_client_id",
        "client_secret": "test_client_secret",
        "refresh_token": "test_refresh",
        "developer_token": "test_dev_token",
    }


class TestCampaignReportVideoMetrics(unittest.TestCase):
    def setUp(self) -> None:
        self.tap = TapGoogleAds(config=_minimal_tap_config())
        self.stream = CampaignReportsStream(tap=self.tap)

    def test_gaql_selects_video_metrics(self) -> None:
        q = self.stream.gaql.lower()
        for field in VIDEO_METRICS:
            with self.subTest(field=field):
                self.assertIn(field + ",", q)

    def test_gaql_has_no_pre_v20_video_metrics(self) -> None:
        q = self.stream.gaql.lower()
        self.assertNotIn("metrics.video_views", q)
        self.assertNotIn("metrics.video_view_rate", q)

    def test_schema_declares_video_metrics(self) -> None:
        with open(Path(SCHEMAS_DIR) / "campaign_report.json", encoding="utf-8") as f:
            props = json.load(f)["properties"]
        for column in VIDEO_METRICS.values():
            with self.subTest(column=column):
                self.assertEqual(props[column], {"type": ["number", "null"]})

    def test_schema_matches_stream(self) -> None:
        for column in VIDEO_METRICS.values():
            with self.subTest(column=column):
                self.assertIn(column, self.stream.schema["properties"])


if __name__ == "__main__":
    unittest.main()
