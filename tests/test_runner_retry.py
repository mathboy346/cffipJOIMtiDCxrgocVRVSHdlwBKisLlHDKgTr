"""Retry-classification tests for the BMS sharded runner (no network).

Covers the block-aware retry policy ported from bh: distinct
BlockedError / TransientError / HardTimeoutError handling, at most one
blocked recovery pass, early shard abort on sustained blocks, and pacing via
client.sleep_between_requests() instead of a flat sleep.
"""

import itertools
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.scrapers.sharded import client, runner
from backend.scrapers.sharded.client import (
    BlockedError,
    HardTimeoutError,
    TransientError,
)


def make_venues(n: int) -> dict:
    return {f"V{i}": {"City": "Mumbai", "State": "Maharashtra"} for i in range(1, n + 1)}


def fake_parse(raw: dict, date_code: str) -> list[dict]:
    """Stand-in for parser.parse_payload: one full row per venue so the
    runner's dedupe/enrich path gets realistic input."""
    venue = raw["venue_code"]
    return [{
        "movie": f"M-{venue}",
        "venue": venue,
        "address": "",
        "chain": "C",
        "time": "7:00 PM",
        "audi": "",
        "session_id": "s1",
        "totalSeats": 100,
        "sold": 50,
        "available": 50,
        "gross": 12500.0,
        "source": "BMS",
    }]


class RunnerRetryTest(unittest.TestCase):
    def run_shard(self, fetch_side_effect, n_venues=6, env=None, clock=None):
        """Run scrape_shard with fetch/parse/pacing mocked (and optionally a
        fake clock). Returns (result, fetch_mock, pacing_mock)."""
        venues = make_venues(n_venues)
        log_file = os.path.join(tempfile.mkdtemp(), "shard.log")
        env = env or {}
        with mock.patch.dict(os.environ, env, clear=False), \
             mock.patch.object(client, "fetch_api_raw", side_effect=fetch_side_effect) as fetch, \
             mock.patch.object(runner, "parse_payload", side_effect=fake_parse), \
             mock.patch.object(client, "sleep_between_requests", return_value=0.0) as pacing, \
             mock.patch("time.sleep"), \
             mock.patch(
                 "time.monotonic",
                 side_effect=clock if clock is not None else itertools.count(0.0),
             ):
            result = runner.scrape_shard(venues, "20260101", log_file)
        return result, fetch, pacing

    def test_blocked_gets_exactly_one_recovery_pass(self):
        # Every venue blocked on the first pass, succeeds on the single
        # blocked-recovery pass: 6 first-pass + 6 recovery calls, nothing lost.
        calls: dict[str, int] = {}

        def fetch(venue, date):
            calls[venue] = calls.get(venue, 0) + 1
            if calls[venue] == 1:
                raise BlockedError("HTTP 403", status=403)
            return {"venue_code": venue}

        result, fetch_mock, pacing = self.run_shard(fetch)
        self.assertEqual(fetch_mock.call_count, 12)
        self.assertEqual(result["failed"], [])
        self.assertEqual(result["blocked"], [])
        self.assertEqual(len(result["rows"]), 6)
        # Pacing via client.sleep_between_requests, not a flat sleep:
        # 6 main-loop + 6 blocked-recovery calls.
        self.assertEqual(pacing.call_count, 12)

    def test_blocked_recovery_pass_count_is_configurable(self):
        calls: dict[str, int] = {}

        def fetch(venue, date):
            calls[venue] = calls.get(venue, 0) + 1
            raise BlockedError("HTTP 403", status=403)

        with mock.patch.object(runner, "BLOCKED_MAX_RECOVERY_ROUNDS", 2):
            result, fetch_mock, _ = self.run_shard(fetch, n_venues=4)
        # 4 first-pass + 2 blocked-recovery passes, all still blocked.
        self.assertEqual(fetch_mock.call_count, 12)
        self.assertEqual(result["blocked"], ["V1", "V2", "V3", "V4"])
        self.assertEqual(result["failed"], ["V1", "V2", "V3", "V4"])
        self.assertEqual(result["rows"], [])

    def test_transient_and_hard_timeout_are_retried(self):
        calls: dict[str, int] = {}

        def fetch(venue, date):
            calls[venue] = calls.get(venue, 0) + 1
            if calls[venue] == 1 and venue == "V1":
                raise TransientError("HTTP 503")
            if calls[venue] == 1 and venue == "V2":
                raise HardTimeoutError("Hard timeout hit")
            return {"venue_code": venue}

        result, fetch_mock, _ = self.run_shard(fetch)
        # 6 first-pass + 1 recovery retry each for the two failed venues.
        self.assertEqual(fetch_mock.call_count, 8)
        self.assertEqual(result["failed"], [])
        self.assertEqual(len(result["rows"]), 6)

    def test_unexpected_exception_is_not_retried_as_transient(self):
        # A bug (not the network) must not eat the transient recovery budget.
        def fetch(venue, date):
            if venue == "V1":
                raise ValueError("parser bug")
            return {"venue_code": venue}

        result, fetch_mock, _ = self.run_shard(fetch)
        self.assertEqual(fetch_mock.call_count, 6)  # V1 fetched exactly once
        self.assertEqual(result["errored"], ["V1"])
        self.assertEqual(result["failed"], ["V1"])
        self.assertEqual(len(result["rows"]), 5)

    def test_sustained_blocks_abort_the_shard_early(self):
        # All-blocked shard: after BLOCK_ABORT_STREAK consecutive blocks with
        # the abort fraction met, the shard stops instead of running recovery.
        def fetch(venue, date):
            raise BlockedError("HTTP 403", status=403)

        n = runner.BLOCK_ABORT_STREAK + 5
        result, fetch_mock, _ = self.run_shard(fetch, n_venues=n)
        self.assertEqual(fetch_mock.call_count, runner.BLOCK_ABORT_STREAK)
        self.assertTrue(result["aborted_early"])
        self.assertEqual(result["failed"], [f"V{i}" for i in range(1, n + 1)])
        # blocked is returned sorted() -> lexicographic venue-code order.
        self.assertEqual(
            result["blocked"],
            sorted(f"V{i}" for i in range(1, runner.BLOCK_ABORT_STREAK + 1)),
        )

    def test_pacing_streaks_are_passed_to_sleep_between_requests(self):
        calls: dict[str, int] = {}

        def fetch(venue, date):
            calls[venue] = calls.get(venue, 0) + 1
            if venue == "V1" and calls[venue] == 1:
                raise BlockedError("HTTP 403", status=403)
            if venue == "V2" and calls[venue] == 1:
                raise TransientError("HTTP 429")
            return {"venue_code": venue}

        result, fetch_mock, pacing = self.run_shard(fetch, n_venues=3)
        # Main loop: V1 blocked -> (1, 0); V2 transient -> (0, 1); V3 ok -> (0, 0).
        # Then V2's transient retry and V1's blocked recovery pass, both with
        # default pacing args.
        self.assertEqual(pacing.call_args_list[0], mock.call(1, 0))
        self.assertEqual(pacing.call_args_list[1], mock.call(0, 1))
        self.assertEqual(pacing.call_args_list[2], mock.call(0, 0))
        self.assertEqual(pacing.call_count, 5)
        self.assertEqual(fetch_mock.call_count, 5)
        self.assertEqual(result["failed"], [])

    def test_time_budget_stops_the_shard_and_reports_partial(self):
        def fetch(venue, date):
            return {"venue_code": venue}

        # started=0.0; first budget check 0.5 (within a 1s budget) -> process
        # V1; second check 100.0 -> budget hit.
        clock = itertools.chain([0.0, 0.5], itertools.repeat(100.0))
        result, fetch_mock, _ = self.run_shard(
            fetch, n_venues=6, env={"SHARD_TIME_BUDGET_S": "1"}, clock=clock
        )
        self.assertTrue(result["budget_hit"])
        self.assertEqual(fetch_mock.call_count, 1)  # only V1 processed
        self.assertEqual(result["failed"], ["V2", "V3", "V4", "V5", "V6"])
        self.assertEqual(len(result["rows"]), 1)


if __name__ == "__main__":
    unittest.main()
