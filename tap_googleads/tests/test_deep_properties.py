"""Properties declared deeper than flattening_max_depth reach the record (RSA paths)."""

import json
import unittest

from tap_googleads.client import lift_deep_properties
from tap_googleads.streams import AdReportStream, ResponsiveSearchAdStream
from tap_googleads.tap import TapGoogleAds


def _tap() -> TapGoogleAds:
    return TapGoogleAds(
        config={
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "refresh_token": "test_refresh",
            "developer_token": "test_dev_token",
            "start_date": "2025-01-01",
        }
    )


def _api_row() -> dict:
    return {
        "customer": {"id": "9457924848"},
        "adGroup": {"id": "139550162129"},
        "campaign": {"id": "1"},
        "adGroupAd": {
            "ad": {
                "id": "598483820858",
                "type": "RESPONSIVE_SEARCH_AD",
                "finalUrls": ["https://example.com"],
                "responsiveSearchAd": {
                    "path1": "ing_en",
                    "path2": "alimentos",
                    "headlines": [{"text": "Estudia en UAG", "pinnedField": "HEADLINE_1"}],
                },
            },
            "status": "ENABLED",
        },
        "segments": {"date": "2026-11-20"},
        "metrics": {"impressions": "10"},
    }


def _emitted(stream, row: dict) -> dict:
    row = stream.post_process(row, None) or row
    messages = list(stream._generate_record_messages(row))
    assert len(messages) == 1
    return messages[0].record


class TestDeepProperties(unittest.TestCase):
    def test_ad_report_keeps_rsa_paths(self) -> None:
        tap = _tap()
        stream = AdReportStream(tap=tap)
        tap.setup_mapper()
        stream._tap.mapper.register_raw_stream_schema(stream.name, stream.schema, stream.primary_keys)
        record = _emitted(stream, _api_row())
        self.assertEqual(record["adGroupAd__ad__responsiveSearchAd__path1"], "ing_en")
        self.assertEqual(record["adGroupAd__ad__responsiveSearchAd__path2"], "alimentos")
        self.assertEqual(
            json.loads(record["adGroupAd__ad__responsiveSearchAd__headlines"])[0]["text"],
            "Estudia en UAG",
        )
        # Shallower properties are flattened as before.
        self.assertEqual(json.loads(record["adGroupAd__ad__finalUrls"]), ["https://example.com"])
        self.assertEqual(record["adGroupAd__ad__id"], "598483820858")

    def test_responsive_search_ad_stream_keeps_paths(self) -> None:
        tap = _tap()
        stream = ResponsiveSearchAdStream(tap=tap)
        tap.setup_mapper()
        stream._tap.mapper.register_raw_stream_schema(stream.name, stream.schema, stream.primary_keys)
        record = _emitted(stream, _api_row())
        self.assertEqual(record["adGroupAd__ad__responsiveSearchAd__path1"], "ing_en")

    def test_lift_only_fills_properties_past_max_depth(self) -> None:
        schema = {
            "properties": {
                "a__b": {},
                "a__b__c__d": {},
                "a__x__y__z": {},
            }
        }
        record = {"a": {"b": {"c": {"d": 1}}}}
        lift_deep_properties(record, schema, 2)
        self.assertEqual(record["a__b__c__d"], 1)
        self.assertNotIn("a__b", record)
        self.assertNotIn("a__x__y__z", record)


if __name__ == "__main__":
    unittest.main()
