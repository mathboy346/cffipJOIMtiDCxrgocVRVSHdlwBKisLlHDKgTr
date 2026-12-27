"""Date/mode correctness tests (no network).

Covers: BMS daily rows stamped with the fetched date_code (not a second
now()), minutes_left parse-failure alignment (None, not a silent-exclusion
sentinel), runner enrich stamping, and District daily-vs-advance mode
classification for a post-midnight ingest.
"""

import itertools
import os
import sys
import tempfile
import unittest
from datetime import date
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.jobs.ingest_district_combined import _mode_for_date
from backend.scrapers.sharded import client, daily_shard, runner


class BmsDailyStampTest(unittest.TestCase):
    def test_row_filter_uses_the_fetched_date_code(self):
        rows = [{"time": "7:30 PM"}, {"time": "not a time"}]
        meta = {"City": "Mumbai", "State": "Maharashtra"}
        out = daily_shard.daily_row_filter(
            rows, "V1", meta, date_code="20260101"
        )
        # Both rows stamped with the SAME fetched date_code, not a second
        # now() inside the filter.
        self.assertEqual([r["date"] for r in out], ["20260101", "20260101"])
        self.assertEqual(out[0]["source"], "BMS")
        self.assertEqual(out[0]["city"], "Mumbai")
        self.assertEqual(out[0]["state"], "Maharashtra")

    def test_minutes_left_unparseable_is_none_not_a_sentinel(self):
        # None keeps the row in the live-cutoff aggregate (see
        # ingest_combined._cutoff_rows_for_aggregation); a 9999.0-style
        # sentinel would silently exclude it.
        self.assertIsNone(daily_shard.minutes_left("soonish"))
        self.assertIsNone(daily_shard.minutes_left(""))
        self.assertIsNotNone(daily_shard.minutes_left("07:30 PM"))

    def test_unparseable_time_row_kept_with_none_minsleft(self):
        out = daily_shard.daily_row_filter(
            [{"time": "garbage"}], "V1", {}, date_code="20260101"
        )
        self.assertIsNone(out[0]["minsLeft"])

    def test_runner_enrich_stamps_rows_with_date_code(self):
        # Advance-mode path: no row_filter -> runner.enrich() stamps every
        # row with the date_code the shard fetched with.
        venues = {"V1": {"City": "Mumbai", "State": "Maharashtra"}}
        log_file = os.path.join(tempfile.mkdtemp(), "shard.log")

        def parse(raw, date_code):
            return [{
                "movie": "M", "venue": "V", "address": "", "chain": "C",
                "time": "7:00 PM", "audi": "", "session_id": "s1",
                "totalSeats": 100, "sold": 50, "available": 50, "gross": 0.0,
            }]

        with mock.patch.object(client, "fetch_api_raw", return_value={}), \
             mock.patch.object(runner, "parse_payload", side_effect=parse), \
             mock.patch.object(client, "sleep_between_requests", return_value=0.0), \
             mock.patch("time.sleep"), \
             mock.patch("time.monotonic", side_effect=itertools.count(0.0)):
            result = runner.scrape_shard(venues, "20260214", log_file)

        self.assertEqual(len(result["rows"]), 1)
        self.assertEqual(result["rows"][0]["date"], "20260214")
        self.assertEqual(result["rows"][0]["source"], "BMS")


class DistrictModeTest(unittest.TestCase):
    def test_mode_for_date_uses_the_scrape_date_not_now(self):
        # A scrape starting late at night (2026-01-01) and ingested after
        # midnight: today's rows must still classify as "daily".
        scrape_date = date(2026, 1, 1)
        self.assertEqual(_mode_for_date(date(2026, 1, 1), scrape_date), "daily")
        self.assertEqual(_mode_for_date(date(2026, 1, 2), scrape_date), "advance")
        self.assertEqual(_mode_for_date(date(2026, 1, 3), scrape_date), "advance")


if __name__ == "__main__":
    unittest.main()
