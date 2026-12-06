"""custom_reports: every picked location segment (segments.geo_target_*) gets a name column next to
it, looked up from geo_target_constant in batches, once per id per run; an unknown id leaves the
name null and the row is still emitted."""

import json
import unittest
from unittest import mock

import responses

from tap_googleads import custom_reports
from tap_googleads.tap import TapGoogleAds

from tap_googleads.tests.test_custom_reports import FIELD_ROWS, TOKEN_URL, FIELDS_URL, _config

SEARCH_URL = "https://googleads.googleapis.com/v26/customers/{}/googleAds:search"

GEO_REPORT = {
    "name": "city_daily",
    "resource": "geographic_view",
    "fields": [
        "segments.date",
        "segments.geo_target_city",
        "segments.geo_target_region",
        "segments.device",
        "metrics.clicks",
    ],
}

GEO_FIELD_ROWS = [
    *FIELD_ROWS,
    {"name": "geographic_view", "category": "RESOURCE", "dataType": "MESSAGE", "isRepeated": False,
     "attributeResources": ["ad_group", "campaign", "customer"]},
    {"name": "segments.geo_target_city", "category": "SEGMENT", "dataType": "RESOURCE_NAME", "isRepeated": False},
    {"name": "segments.geo_target_region", "category": "SEGMENT", "dataType": "RESOURCE_NAME", "isRepeated": False},
]

# geo_target_constant as Google returns it (v26); 9999999 is an id Google doesn't know.
GEO = {
    "geoTargetConstants/1014221": "Chicago",
    "geoTargetConstants/1023191": "New York",
    "geoTargetConstants/21137": "Illinois",
    "geoTargetConstants/21167": "New York",
}


def _report_row(city, region, clicks="3"):
    return {
        "customer": {"resourceName": "customers/1111111111", "id": "1111111111"},
        "geographicView": {"resourceName": "customers/1111111111/geographicViews/2840~LOCATION_OF_PRESENCE"},
        "segments": {"date": "2026-12-01", "geoTargetCity": city, "geoTargetRegion": region, "device": "MOBILE"},
        "metrics": {"clicks": clicks},
    }


REPORT_ROWS = [
    _report_row("geoTargetConstants/1014221", "geoTargetConstants/21137"),
    _report_row("geoTargetConstants/1023191", "geoTargetConstants/21167"),
    _report_row("geoTargetConstants/9999999", "geoTargetConstants/21137"),
    _report_row(None, "geoTargetConstants/21137"),
]


def _search(request):
    query = json.loads(request.body)["query"]
    if "FROM geo_target_constant" in query:
        asked = [r for r in GEO if f"'{r}'" in query]
        results = [
            {"geoTargetConstant": {"resourceName": r, "id": r.split("/")[1], "name": GEO[r]}} for r in asked
        ]
        return 200, {}, json.dumps({"results": results})
    return 200, {}, json.dumps({"results": REPORT_ROWS})


def _geo_queries(calls):
    return [
        json.loads(c.request.body)["query"]
        for c in calls
        if "googleAds:search" in c.request.url and "FROM geo_target_constant" in json.loads(c.request.body)["query"]
    ]


class TestGeoNames(unittest.TestCase):
    def _tap(self, report=GEO_REPORT):
        responses.add(responses.POST, TOKEN_URL, json={"access_token": "t", "expires_in": 3600})
        responses.add(responses.POST, FIELDS_URL, json={"results": GEO_FIELD_ROWS})
        for customer in ("1111111111", "2222222222"):
            responses.add_callback(responses.POST, SEARCH_URL.format(customer), callback=_search)
        tap = TapGoogleAds(config=_config(custom_reports=[report]))
        stream = next(s for s in tap.discover_streams() if s.name == "stream_custom_" + report["name"])
        return tap, stream

    @responses.activate
    def test_name_columns_only_for_picked_location_segments_next_to_their_ids(self) -> None:
        _, stream = self._tap()
        names = list(stream.schema["properties"])
        city = names.index("segments__geoTargetCity")
        self.assertEqual(names[city + 1], "segments__geoTargetCity_name")
        region = names.index("segments__geoTargetRegion")
        self.assertEqual(names[region + 1], "segments__geoTargetRegion_name")
        self.assertEqual(stream.schema["properties"]["segments__geoTargetCity_name"]["type"], ["string", "null"])
        self.assertEqual([n for n in names if n.endswith("_name")],
                         ["segments__geoTargetCity_name", "segments__geoTargetRegion_name"])
        # Names aren't part of the key.
        self.assertNotIn("segments__geoTargetCity_name", stream.primary_keys)

    @responses.activate
    def test_no_location_segment_no_name_column_and_no_lookup(self) -> None:
        report = {**GEO_REPORT, "name": "device_daily",
                  "fields": ["segments.date", "segments.device", "metrics.clicks"]}
        _, stream = self._tap(report)
        self.assertFalse([n for n in stream.schema["properties"] if n.endswith("_name")])
        rows = list(stream.get_records({"customer_id": "1111111111"}))
        self.assertEqual(len(rows), 4)
        self.assertEqual(_geo_queries(responses.calls), [])

    @responses.activate
    def test_rows_carry_the_names_unknown_ids_null(self) -> None:
        _, stream = self._tap()
        rows = list(stream.get_records({"customer_id": "1111111111"}))
        self.assertEqual(len(rows), 4)
        seg = [r["segments"] for r in rows]
        self.assertEqual(seg[0]["geoTargetCity_name"], "Chicago")
        self.assertEqual(seg[0]["geoTargetRegion_name"], "Illinois")
        self.assertEqual(seg[1]["geoTargetCity_name"], "New York")
        self.assertEqual(seg[1]["geoTargetRegion_name"], "New York")
        # Unknown id: null name, row kept with its id.
        self.assertEqual(seg[2]["geoTargetCity"], "geoTargetConstants/9999999")
        self.assertIsNone(seg[2]["geoTargetCity_name"])
        # No location: null name.
        self.assertIsNone(seg[3]["geoTargetCity_name"])
        queries = _geo_queries(responses.calls)
        self.assertEqual(len(queries), 1)
        self.assertIn("SELECT geo_target_constant.resource_name, geo_target_constant.id, geo_target_constant.name", queries[0])
        self.assertIn("WHERE geo_target_constant.resource_name IN (", queries[0])

    @responses.activate
    def test_batched_and_each_id_looked_up_once_a_run(self) -> None:
        tap, stream = self._tap()
        with mock.patch.object(custom_reports, "GEO_BATCH_SIZE", 2):
            list(stream.get_records({"customer_id": "1111111111"}))
            # Same ids for another customer: all cached (unknown ones too).
            list(stream.get_records({"customer_id": "2222222222"}))
        queries = _geo_queries(responses.calls)
        # 5 distinct ids, 2 a query.
        self.assertEqual(len(queries), 3)
        asked = [r for q in queries for r in GEO.keys() | {"geoTargetConstants/9999999"} if f"'{r}'" in q]
        self.assertEqual(sorted(asked), sorted(GEO.keys() | {"geoTargetConstants/9999999"}))
        self.assertIsNone(tap.geo_target_names["geoTargetConstants/9999999"])


class TestResolve(unittest.TestCase):
    def test_only_geo_resource_names_are_asked_for(self) -> None:
        cache = {"geoTargetConstants/1": "Known"}
        asked = []

        def search(query):
            asked.append(query)
            return [{"geoTargetConstant": {"resourceName": "geoTargetConstants/2", "name": "Two"}}]

        queries = custom_reports.resolve_geo_names(
            ["geoTargetConstants/1", "geoTargetConstants/2", "geoTargetConstants/2", "x') OR ('1'='1", "geoTargetConstants/3"],
            cache, search, batch_size=10,
        )
        self.assertEqual(queries, 1)
        self.assertNotIn("OR", asked[0].split("IN", 1)[1])
        self.assertNotIn("geoTargetConstants/1'", asked[0])
        self.assertEqual(cache["geoTargetConstants/2"], "Two")
        self.assertIsNone(cache["geoTargetConstants/3"])
        self.assertIsNone(cache["x') OR ('1'='1"])

    def test_nothing_new_no_query(self) -> None:
        self.assertEqual(custom_reports.resolve_geo_names(["geoTargetConstants/1"], {"geoTargetConstants/1": None},
                                                          lambda q: self.fail("asked")), 0)


if __name__ == "__main__":
    unittest.main()
