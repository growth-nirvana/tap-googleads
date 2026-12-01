"""stream_change_event (change history) and stream_ad's changed-ads mode: windows clamped to
change_event's 30 days, paging by time with LIMIT 10,000, ids parsed from resource names."""

import datetime
import json
import unittest

from tap_googleads import streams as s
from tap_googleads.streams import AdStream, ChangeEventStream, ad_id_of, change_event_oldest_day, last_id_of
from tap_googleads.tap import TapGoogleAds

TODAY = datetime.datetime.now(datetime.timezone.utc).date()


def _tap(**extra) -> TapGoogleAds:
    return TapGoogleAds(config={
        "client_id": "c", "client_secret": "s", "refresh_token": "r", "developer_token": "d",
        "customer_ids": "1111111111", "start_date": "2021-01-01", **extra,
    })


def _event(n, moment, kind="AD_GROUP_AD", changed="customers/1/adGroupAds/22~33"):
    return {"changeEvent": {
        "resourceName": f"customers/1111111111/changeEvents/{n}",
        "changeDateTime": moment,
        "changeResourceType": kind,
        "changeResourceName": changed,
    }}


class FakeSearch:
    """Answers stream.search(context, query) from a list of events, as Google would (ORDER BY
    change_date_time, LIMIT n, >= lower bound)."""

    def __init__(self, events):
        self.events = sorted(events, key=lambda e: e["changeEvent"]["changeDateTime"])
        self.queries = []

    def __call__(self, context, query):
        self.queries.append(query)
        lower = query.split("change_event.change_date_time >= '")[1].split("'")[0]
        limit = int(query.rsplit("LIMIT ", 1)[1])
        rows = [e for e in self.events if e["changeEvent"]["changeDateTime"] >= lower]
        return iter(rows[:limit])


class TestWindows(unittest.TestCase):
    def test_oldest_day_is_inside_30_days(self) -> None:
        self.assertEqual(change_event_oldest_day(datetime.date(2026, 12, 1)), datetime.date(2026, 11, 3))
        self.assertLess((TODAY - change_event_oldest_day()).days, 30)

    def test_old_start_date_is_clamped(self) -> None:
        stream = ChangeEventStream(tap=_tap())
        start, end = stream.window()
        self.assertEqual(start, change_event_oldest_day())
        self.assertIsNone(end)

    def test_runner_window_from_2021_is_clamped(self) -> None:
        stream = ChangeEventStream(tap=_tap(stream_windows={"stream_change_event": {"start_date": "2021-01-01", "end_date": "2021-01-31"}}))
        start, end = stream.window()
        self.assertEqual(start, change_event_oldest_day())
        self.assertEqual(end, start)

    def test_runner_window_inside_the_limit_is_kept(self) -> None:
        day = TODAY - datetime.timedelta(days=3)
        stream = ChangeEventStream(tap=_tap(stream_windows={"stream_change_event": {"start_date": day.isoformat()}}))
        self.assertEqual(stream.window(), (day, None))

    def test_other_streams_ignore_the_window(self) -> None:
        tap = _tap(stream_windows={"stream_change_event": {"start_date": "2026-11-20"}})
        self.assertIn("2021-01-01", s.CampaignReportsStream(tap=tap).gaql)

    def test_query_never_starts_past_the_limit(self) -> None:
        stream = ChangeEventStream(tap=_tap())
        fake = FakeSearch([])
        stream.search = fake
        list(stream.get_records({"customer_id": "1111111111"}))
        lower = fake.queries[0].split(">= '")[1][:10]
        self.assertGreaterEqual(datetime.date.fromisoformat(lower), change_event_oldest_day())
        self.assertIn("LIMIT 10000", fake.queries[0])
        self.assertIn("ORDER BY change_event.change_date_time", fake.queries[0])


class TestPaging(unittest.TestCase):
    def test_pages_by_time_each_event_once(self) -> None:
        events = [_event(i, f"{TODAY - datetime.timedelta(days=i // 4)} 10:00:0{i % 4}.000000") for i in range(10)]
        stream = ChangeEventStream(tap=_tap())
        fake = FakeSearch(events)
        stream.search = fake
        got = list(s.change_events(stream, {"customer_id": "1"}, TODAY - datetime.timedelta(days=5), None, fields=stream.FIELDS, limit=3))
        self.assertEqual([g["changeEvent"]["resourceName"] for g in got], [e["changeEvent"]["resourceName"] for e in fake.events])
        self.assertGreater(len(fake.queries), 3)

    def test_a_full_page_at_one_moment_moves_on(self) -> None:
        events = [_event(i, f"{TODAY} 10:00:00.000001") for i in range(3)] + [_event(9, f"{TODAY} 11:00:00.000000")]
        stream = ChangeEventStream(tap=_tap())
        fake = FakeSearch(events)
        stream.search = fake
        got = list(s.change_events(stream, {"customer_id": "1"}, TODAY - datetime.timedelta(days=5), None, fields=stream.FIELDS, limit=3))
        self.assertEqual(len(got), 4)
        self.assertIn(f"{TODAY} 10:00:00.000002", fake.queries[1])


class TestRecords(unittest.TestCase):
    def test_resources_as_json_and_ids(self) -> None:
        stream = ChangeEventStream(tap=_tap())
        row = {"customer": {"id": "1111111111", "timeZone": "America/New_York"}, "changeEvent": {
            "resourceName": "customers/1111111111/changeEvents/1~0~0",
            "changeDateTime": "2026-11-25 10:00:00.000001",
            "changeResourceType": "AD_GROUP_AD",
            "changeResourceName": "customers/1111111111/adGroupAds/22~33",
            "oldResource": {"adGroupAd": {"status": "ENABLED"}},
            "newResource": {"adGroupAd": {"status": "PAUSED"}},
            "changedFields": "status",
            "campaign": "customers/1111111111/campaigns/11",
            "adGroup": "customers/1111111111/adGroups/22",
        }}
        out = stream.post_process(row, {"customer_id": "111-111-1111"})
        self.assertEqual(json.loads(out["changeEvent"]["oldResource"]), {"adGroupAd": {"status": "ENABLED"}})
        self.assertEqual(json.loads(out["changeEvent"]["newResource"]), {"adGroupAd": {"status": "PAUSED"}})
        self.assertEqual((out["campaign_id"], out["ad_group_id"], out["ad_id"], out["asset_id"]), ("11", "22", "33", None))
        self.assertEqual(out["customer_id"], "1111111111")

    def test_ids_from_resource_names(self) -> None:
        self.assertEqual(ad_id_of("customers/1/ads/44"), "44")
        self.assertEqual(ad_id_of("customers/1/adGroupAds/22~33"), "33")
        self.assertIsNone(ad_id_of("customers/1/adGroups/22"))
        self.assertEqual(last_id_of("customers/1/assets/77"), "77")
        self.assertIsNone(last_id_of(None))

    def test_schema_has_every_column_the_records_carry(self) -> None:
        stream = ChangeEventStream(tap=_tap())
        for col in ("changeEvent__resourceName", "changeEvent__oldResource", "changeEvent__userEmail", "customer__timeZone", "ad_id"):
            self.assertIn(col, stream.schema["properties"])
        self.assertEqual(stream.primary_keys, ["changeEvent__resourceName"])


class TestIncrementalAds(unittest.TestCase):
    def _stream(self, **extra):
        stream = AdStream(tap=_tap(**extra))
        self.queries = []
        events = [_event(1, f"{TODAY} 10:00:00.000000", "AD", "customers/1111111111/ads/501"),
                  _event(2, f"{TODAY} 11:00:00.000000", "AD_GROUP_AD", "customers/1111111111/adGroupAds/22~502")]

        def search(context, query):
            self.queries.append(query)
            if "FROM change_status" in query:
                return iter([{"changeStatus": {"resourceName": "customers/1111111111/changeStatus/9", "lastChangeDateTime": f"{TODAY} 09:00:00",
                                               "adGroupAd": "customers/1111111111/adGroupAds/23~504"}}])
            if "FROM change_event" in query:
                return iter(FakeSearch(events)(context, query))
            return iter([{"adGroupAd": {"ad": {"id": "503"}}}, {"adGroupAd": {"ad": {"id": "501"}}}])

        def request_records(context):
            self.queries.append(stream.current_query())
            return iter([{"customer": {"id": "1111111111"}, "adGroup": {"id": "22"}, "adGroupAd": {"ad": {"id": "501"}}}])

        stream.search = search
        stream.request_records = request_records
        return stream

    def test_without_since_every_ad(self) -> None:
        stream = self._stream()
        rows = list(stream.get_records({"customer_id": "1111111111"}))
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(self.queries), 1)
        self.assertNotIn("WHERE", self.queries[0])

    def test_since_reads_changed_and_served_ads_only(self) -> None:
        since = (TODAY - datetime.timedelta(days=2)).isoformat()
        stream = self._stream(stream_since={"stream_ad": since})
        list(stream.get_records({"customer_id": "1111111111"}))
        change_query = next(q for q in self.queries if "FROM change_event" in q)
        self.assertIn("change_event.change_resource_type IN ('AD', 'AD_GROUP_AD')", change_query)
        self.assertIn(f">= '{since} 00:00:00.000000'", change_query)
        served = next(q for q in self.queries if "metrics.impressions > 0" in q)
        self.assertIn(f"segments.date >= '{since}'", served)
        ads = [q for q in self.queries if "ad_group_ad.ad.id IN" in q]
        self.assertEqual(len(ads), 1)
        self.assertIn("IN (501, 502, 503, 504)", ads[0])
        status = next(q for q in self.queries if "FROM change_status" in q)
        self.assertIn("change_status.resource_type = 'AD_GROUP_AD'", status)
        self.assertIn(f"change_status.last_change_date_time >= '{since} 00:00:00.000000'", status)
        self.assertIn("LIMIT 10000", status)

    def test_since_past_the_limit_reads_every_ad(self) -> None:
        stream = self._stream(stream_since={"stream_ad": "2021-01-01"})
        list(stream.get_records({"customer_id": "1111111111"}))
        self.assertFalse(any("FROM change_event" in q for q in self.queries))
        self.assertEqual(len(self.queries), 1)

    def test_a_failed_change_listing_reads_every_ad(self) -> None:
        stream = self._stream(stream_since={"stream_ad": TODAY.isoformat()})

        def broken(context, query):
            raise RuntimeError("400")

        stream.search = broken
        rows = list(stream.get_records({"customer_id": "1111111111"}))
        self.assertEqual(len(rows), 1)
        self.assertNotIn("IN (", self.queries[-1])

    def test_query_stays_out_of_the_url(self) -> None:
        stream = self._stream()
        self.assertNotIn("query=", stream.path)


if __name__ == "__main__":
    unittest.main()
