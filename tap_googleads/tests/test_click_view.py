"""stream_click_view_report: never a day older than click_view keeps (90 days); the runner's
window (stream_windows) when given."""

import datetime
import unittest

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


if __name__ == "__main__":
    unittest.main()
