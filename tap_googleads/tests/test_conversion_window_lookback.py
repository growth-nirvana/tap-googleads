"""lookback_by_conversion_window: each customer's reports start at least its longest conversion
window back, read once per run; streams with their own window and failed reads are unaffected."""

import unittest
from datetime import datetime, timedelta, timezone

import responses

from tap_googleads.client import GoogleAdsStream
from tap_googleads.streams import CampaignReportsStream
from tap_googleads.tap import TapGoogleAds

TOKEN_URL = "https://www.googleapis.com/oauth2/v4/token"


def _search(customer):
    return f"https://googleads.googleapis.com/v26/customers/{customer}/googleAds:search"


def _tap(**extra) -> TapGoogleAds:
    return TapGoogleAds(config={
        "client_id": "c", "client_secret": "s", "refresh_token": "r", "developer_token": "d",
        "customer_ids": "1111111111,2222222222", "lookback_days": 30, **extra,
    })


def _ago(days):
    today = datetime.now(timezone.utc).date()
    return (today - timedelta(days=days)).isoformat()


class TestConversionWindowLookback(unittest.TestCase):
    def setUp(self) -> None:
        GoogleAdsStream._conversion_windows = {}

    def _read(self, stream, customer):
        stream.request_records = lambda context: iter(())
        list(stream.get_records({"customer_id": customer}))
        return stream.gaql

    @responses.activate
    def test_a_90_day_window_reaches_back_90_days(self) -> None:
        responses.add(responses.POST, TOKEN_URL, json={"access_token": "t", "expires_in": 3600})
        responses.add(responses.POST, _search("1111111111"), json={"results": [
            {"conversionAction": {"clickThroughLookbackWindowDays": "30"}},
            {"conversionAction": {"clickThroughLookbackWindowDays": "90"}},
        ]})
        responses.add(responses.POST, _search("2222222222"), json={"results": [{"conversionAction": {"clickThroughLookbackWindowDays": "7"}}]})
        stream = CampaignReportsStream(tap=_tap(lookback_by_conversion_window=True))
        self.assertIn(f"segments.date >= '{_ago(90)}'", self._read(stream, "1111111111"))
        # A shorter window than the lookback changes nothing.
        self.assertIn(f"segments.date >= '{_ago(30)}'", self._read(stream, "2222222222"))
        # Read once per customer, whatever the streams.
        other = CampaignReportsStream(tap=_tap(lookback_by_conversion_window=True))
        self._read(other, "1111111111")
        self.assertEqual(len([c for c in responses.calls if "googleAds:search" in c.request.url]), 2)
        self.assertIn("conversion_action.click_through_lookback_window_days", responses.calls[1].request.body.decode())

    @responses.activate
    def test_off_or_a_failed_read_keeps_the_configured_window(self) -> None:
        stream = CampaignReportsStream(tap=_tap())
        self.assertIn(f"segments.date >= '{_ago(30)}'", self._read(stream, "1111111111"))
        self.assertEqual(len(responses.calls), 0)
        responses.add(responses.POST, TOKEN_URL, json={"access_token": "t", "expires_in": 3600})
        responses.add(responses.POST, _search("1111111111"), json={"error": {"code": 403, "message": "no", "status": "PERMISSION_DENIED"}}, status=403)
        stream = CampaignReportsStream(tap=_tap(lookback_by_conversion_window=True))
        self.assertIn(f"segments.date >= '{_ago(30)}'", self._read(stream, "1111111111"))

    def test_a_stream_with_its_own_window_is_left_alone(self) -> None:
        GoogleAdsStream._conversion_windows = {"1111111111": 90}
        stream = CampaignReportsStream(tap=_tap(lookback_by_conversion_window=True,
                                                stream_windows={"stream_campaign_report": {"start_date": _ago(10)}}))
        stream._date_customer = "1111111111"
        self.assertIn(f"segments.date >= '{_ago(10)}'", stream.gaql)


if __name__ == "__main__":
    unittest.main()
