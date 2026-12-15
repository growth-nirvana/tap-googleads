"""stream_click_view_report: never a day older than click_view keeps (90 days); the runner's
window (stream_windows) when given."""

import datetime
import unittest
from unittest import mock

from tap_googleads.streams import ClickViewReportStream, click_view_oldest_day
from tap_googleads.tap import TapGoogleAds

TODAY = datetime.datetime.now(datetime.timezone.utc).date()


def _stream(**extra) -> ClickViewReportStream:
    tap = TapGoogleAds(config={
        "client_id": "c", "client_secret": "s", "refresh_token": "r", "developer_token": "d",
        "customer_ids": "1111111111", "start_date": "2026-01-01", **extra,
    })
    return ClickViewReportStream(tap=tap)


class TestClickViewDays(unittest.TestCase):
    def test_oldest_day_is_inside_90_days(self) -> None:
        self.assertEqual(click_view_oldest_day(datetime.date(2026, 12, 2)), datetime.date(2026, 9, 5))
        self.assertLess((TODAY - click_view_oldest_day()).days, 90)

    def test_old_start_date_is_clamped(self) -> None:
        # 2026-12-02: a run from 2026-01-01 failed with "The requested date is too old".
        days = _stream(end_date=TODAY.isoformat()).days(None)
        self.assertEqual(days[0], click_view_oldest_day())
        self.assertEqual(days[-1], TODAY)

    def test_runner_window_is_used_and_clamped(self) -> None:
        start = (TODAY - datetime.timedelta(days=400)).isoformat()
        end = (TODAY - datetime.timedelta(days=3)).isoformat()
        days = _stream(stream_windows={"stream_click_view_report": {"start_date": start, "end_date": end}}).days(None)
        self.assertEqual(days[0], click_view_oldest_day())
        self.assertEqual(days[-1], TODAY - datetime.timedelta(days=3))

    def test_recent_window_kept_as_is(self) -> None:
        start = TODAY - datetime.timedelta(days=5)
        days = _stream(stream_windows={"stream_click_view_report": {"start_date": start.isoformat()}}).days(None)
        self.assertEqual(days, [start + datetime.timedelta(days=i) for i in range(6)])

    def test_window_entirely_too_old_reads_nothing(self) -> None:
        days = _stream(start_date="2025-01-01", end_date="2025-01-31").days(None)
        self.assertEqual(days, [])


class TestClickViewStreamsDays(unittest.TestCase):
    """Run f777aeb4 (UIDE, 2026-12-15): ~600k rows a day held in a list took the tap past 3.5 GB and
    the kernel killed it; with no resumable bookmark, only 10,000 rows of 3M loaded."""

    def setUp(self) -> None:
        start = TODAY - datetime.timedelta(days=3)
        self.stream = _stream(stream_windows={"stream_click_view_report": {"start_date": start.isoformat(), "end_date": (start + datetime.timedelta(days=2)).isoformat()}})
        self.asked: list = []
        self.rows = {start: 3, start + datetime.timedelta(days=1): 0, start + datetime.timedelta(days=2): 2}

    def _pages(self, _context):
        day = self.stream.date
        self.asked.append(day)
        for i in range(self.rows[day]):
            yield {"date": day.isoformat(), "n": i}

    def test_rows_go_out_as_they_arrive_not_a_day_at_a_time(self) -> None:
        with mock.patch("tap_googleads.client.GoogleAdsStream.request_records", autospec=True, side_effect=lambda _self, ctx: self._pages(ctx)):
            records = self.stream.request_records({"customer_id": "1111111111"})
            first = next(records)
            # The first row is out before the day's last page was even asked for.
            self.assertEqual(first["n"], 0)
            self.assertEqual(len(self.asked), 1)
            rest = list(records)
        self.assertEqual(len(rest), 4)
        self.assertEqual(len(self.asked), 3)

    def test_bookmark_is_the_day_reached_and_resumable(self) -> None:
        self.assertTrue(self.stream.is_sorted)
        context = {"customer_id": "1111111111"}
        state = self.stream.get_context_state(context)
        state["replication_key"] = "date"
        state["replication_key_value"] = TODAY.isoformat()  # last run's bookmark, later than this window
        start = TODAY - datetime.timedelta(days=3)
        # Earlier than the bookmark it started from (the window's overlap): no sort error.
        self.stream._increment_stream_state({"date": start.isoformat()}, context=context)
        state = self.stream.get_context_state(context)
        self.assertEqual(state["replication_key_value"], start.isoformat())
        self.assertNotIn("progress_markers", state)

    def test_an_empty_day_still_moves_the_bookmark(self) -> None:
        context = {"customer_id": "1111111111"}
        with mock.patch("tap_googleads.client.GoogleAdsStream.request_records", autospec=True, side_effect=lambda _self, ctx: self._pages(ctx)):
            list(self.stream.request_records(context))
        # Rows move the bookmark in the SDK's sync loop (not run here); the empty middle day moves it itself.
        self.assertEqual(self.stream.get_context_state(context)["replication_key_value"], (TODAY - datetime.timedelta(days=2)).isoformat())


if __name__ == "__main__":
    unittest.main()
