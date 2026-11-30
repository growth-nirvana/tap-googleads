"""stream_ad_asset_report: each ad's assets by day, with metrics and RSA labels."""

import unittest
from unittest import mock

from tap_googleads.streams import AdAssetReportStream
from tap_googleads.tap import TapGoogleAds

# GAQL field -> the column it arrives as (flattened, deeper ones lifted).
FIELDS = {
    "customer.id": "customer__id",
    "campaign.id": "campaign__id",
    "ad_group.id": "adGroup__id",
    "ad_group_ad.ad.id": "adGroupAd__ad__id",
    "ad_group_ad.ad.type": "adGroupAd__ad__type",
    "ad_group_ad_asset_view.asset": "adGroupAdAssetView__asset",
    "ad_group_ad_asset_view.field_type": "adGroupAdAssetView__fieldType",
    "ad_group_ad_asset_view.pinned_field": "adGroupAdAssetView__pinnedField",
    "ad_group_ad_asset_view.enabled": "adGroupAdAssetView__enabled",
    "ad_group_ad_asset_view.performance_label": "adGroupAdAssetView__performanceLabel",
    "ad_group_ad_asset_view.source": "adGroupAdAssetView__source",
    "asset.id": "asset__id",
    "asset.type": "asset__type",
    "asset.name": "asset__name",
    "asset.text_asset.text": "asset__textAsset__text",
    "asset.image_asset.full_size.url": "asset__imageAsset__fullSize__url",
    "asset.youtube_video_asset.youtube_video_id": "asset__youtubeVideoAsset__youtubeVideoId",
    "asset.youtube_video_asset.youtube_video_title": "asset__youtubeVideoAsset__youtubeVideoTitle",
    "metrics.impressions": "metrics__impressions",
    "metrics.clicks": "metrics__clicks",
    "metrics.cost_micros": "metrics__costMicros",
    "metrics.conversions": "metrics__conversions",
    "metrics.conversions_value": "metrics__conversionsValue",
    "metrics.all_conversions": "metrics__allConversions",
    "metrics.all_conversions_value": "metrics__allConversionsValue",
    "metrics.view_through_conversions": "metrics__viewThroughConversions",
    "metrics.interactions": "metrics__interactions",
    "metrics.engagements": "metrics__engagements",
    "metrics.video_trueview_views": "metrics__videoTrueviewViews",
    "segments.date": "segments__date",
}


def _tap() -> TapGoogleAds:
    return TapGoogleAds(
        config={
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "refresh_token": "test_refresh",
            "developer_token": "test_dev_token",
            "start_date": "2026-11-20",
            "end_date": "2026-11-21",
        }
    )


def _view_row(field_type: str, text: str, asset_id: str) -> dict:
    return {
        "customer": {"id": "123"},
        "campaign": {"id": "9"},
        "adGroup": {"id": "1"},
        "adGroupAd": {"ad": {"id": "2", "type": "RESPONSIVE_SEARCH_AD"}},
        "adGroupAdAssetView": {
            "asset": f"customers/123/assets/{asset_id}",
            "fieldType": field_type,
            "performanceLabel": "NOT_APPLICABLE",
            "enabled": True,
            "source": "ADVERTISER",
            "policySummary": {"reviewStatus": "REVIEWED", "approvalStatus": "APPROVED"},
        },
        "asset": {"id": asset_id, "type": "TEXT", "textAsset": {"text": text}},
        "metrics": {"impressions": "5", "clicks": "1", "costMicros": "1140000", "conversions": 1},
        "segments": {"date": "2026-11-20"},
    }


RSA_ROW = {
    "adGroup": {"id": "1"},
    "adGroupAd": {
        "ad": {
            "id": "2",
            "responsiveSearchAd": {
                "headlines": [
                    {"text": "First", "assetPerformanceLabel": "GOOD"},
                    {"text": "Second", "assetPerformanceLabel": "LEARNING", "pinnedField": "HEADLINE_1"},
                ],
                "descriptions": [{"text": "Desc", "assetPerformanceLabel": "BEST"}],
            },
        }
    },
}


class TestAdAssetReport(unittest.TestCase):
    def setUp(self) -> None:
        self.stream = AdAssetReportStream(tap=_tap())

    def test_registered(self) -> None:
        self.assertIn("stream_ad_asset_report", [s.name for s in _tap().discover_streams()])

    def test_gaql_selects_every_field_by_day(self) -> None:
        q = self.stream.gaql.lower()
        self.assertIn("from ad_group_ad_asset_view", q)
        self.assertIn("segments.date >= '2026-11-20' and segments.date <= '2026-11-21'", q)
        for field in FIELDS:
            with self.subTest(field=field):
                self.assertIn(field + ",", q.replace("segments.date\n", "segments.date,\n"))

    def test_schema_declares_every_column(self) -> None:
        props = self.stream.schema["properties"]
        for column in [*FIELDS.values(), "assetPerformanceLabel", "assetIndex",
                       "adGroupAdAssetView__policySummary__reviewStatus",
                       "adGroupAdAssetView__policySummary__approvalStatus"]:
            with self.subTest(column=column):
                self.assertIn(column, props)
        self.assertEqual(props["segments__date"]["format"], "date")

    def test_keys_are_the_view_and_day(self) -> None:
        self.assertEqual(
            self.stream.primary_keys,
            ["customer__id", "adGroup__id", "adGroupAd__ad__id", "adGroupAdAssetView__asset",
             "adGroupAdAssetView__fieldType", "segments__date"],
        )

    def test_rsa_query_lists_only_ads_that_served(self) -> None:
        q = self.stream.rsa_text_assets_gaql.lower()
        self.assertIn("from ad_group_ad", q)
        self.assertIn("responsive_search_ad.headlines", q)
        self.assertIn("metrics.impressions > 0", q)
        self.assertNotIn("segments.date,", q)

    def test_rsa_labels_and_positions_join_the_view_rows(self) -> None:
        rows = [_view_row("HEADLINE", "Second", "11"), _view_row("DESCRIPTION", "Desc", "12"),
                _view_row("HEADLINE", "Unlisted", "13")]
        with mock.patch.object(AdAssetReportStream, "_search", return_value=iter([RSA_ROW])), \
                mock.patch("tap_googleads.client.GoogleAdsStream.get_records", return_value=iter(rows)):
            out = list(self.stream.get_records({"customer_id": "123"}))
        self.assertEqual([(r["assetPerformanceLabel"], r["assetIndex"]) for r in out],
                         [("LEARNING", 1), ("BEST", 0), (None, None)])
        self.assertTrue(all(r["customer_id"] == "123" for r in out))

    def test_record_flattens_to_the_schema(self) -> None:
        row = _view_row("HEADLINE", "First", "11")
        row.update(assetPerformanceLabel="GOOD", assetIndex=0)
        record = list(self.stream._generate_record_messages(row))[0].record
        self.assertEqual(record["adGroupAdAssetView__policySummary__reviewStatus"], "REVIEWED")
        self.assertEqual(record["adGroupAdAssetView__policySummary__approvalStatus"], "APPROVED")
        self.assertEqual(record["asset__textAsset__text"], "First")
        self.assertEqual(record["adGroupAd__ad__id"], "2")
        self.assertEqual(record["metrics__costMicros"], "1140000")
        self.assertEqual(record["assetIndex"], 0)
        self.assertEqual(record["segments__date"], "2026-11-20")


if __name__ == "__main__":
    unittest.main()
