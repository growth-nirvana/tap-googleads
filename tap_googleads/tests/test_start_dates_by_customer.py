"""start_dates_by_customer: each customer's reports start on its own day (its conversion window);
customers not named start on start_date."""

import unittest

from tap_googleads.streams import CampaignReportsStream
from tap_googleads.tap import TapGoogleAds


def _tap(**extra) -> TapGoogleAds:
    return TapGoogleAds(config={
        "client_id": "c", "client_secret": "s", "refresh_token": "r", "developer_token": "d",
        "customer_ids": "1111111111,2222222222", "start_date": "2026-10-31", **extra,
    })


class TestStartDatesByCustomer(unittest.TestCase):
    def _gaql_for(self, stream, customer_id):
        stream._date_customer = customer_id
        return stream.gaql

    def test_each_customer_reads_its_own_window(self) -> None:
        stream = CampaignReportsStream(tap=_tap(start_dates_by_customer={"2222222222": "2026-09-01"}))
        self.assertIn("segments.date >= '2026-10-31'", self._gaql_for(stream, "1111111111"))
        q = self._gaql_for(stream, "2222222222")
        self.assertIn("segments.date >= '2026-09-01'", q)
        self.assertNotIn("2026-10-31", q)
        self.assertIn("'2026-10-31'", self._gaql_for(stream, "1111111111"))

    def test_get_records_sets_the_customer_before_the_query(self) -> None:
        stream = CampaignReportsStream(tap=_tap(start_dates_by_customer={"2222222222": "2026-09-01"}))
        seen = []
        stream.request_records = lambda context: (seen.append(stream.start_date) or iter(()))
        list(stream.get_records({"customer_id": "222-222-2222"}))
        list(stream.get_records({"customer_id": "1111111111"}))
        self.assertEqual(seen, ["'2026-09-01'", "'2026-10-31'"])

    def test_without_the_map_every_customer_starts_on_start_date(self) -> None:
        stream = CampaignReportsStream(tap=_tap())
        self.assertEqual(self._gaql_for(stream, "2222222222").count("2026-10-31") >= 1, True)
        stream._date_customer = "2222222222"
        self.assertEqual(stream.month_start_date, "'2026-10-01'")


if __name__ == "__main__":
    unittest.main()


class TestLookbackDays(unittest.TestCase):
    def test_without_start_date_lookback_days_sets_it(self) -> None:
        from datetime import datetime, timedelta, timezone

        tap = TapGoogleAds(config={"client_id": "c", "client_secret": "s", "refresh_token": "r", "developer_token": "d", "lookback_days": 90})
        self.assertEqual(tap.config["start_date"], (datetime.now(timezone.utc).date() - timedelta(days=90)).isoformat())
        tap = TapGoogleAds(config={"client_id": "c", "client_secret": "s", "refresh_token": "r", "developer_token": "d"})
        self.assertEqual(tap.config["start_date"], (datetime.now(timezone.utc).date() - timedelta(days=30)).isoformat())
