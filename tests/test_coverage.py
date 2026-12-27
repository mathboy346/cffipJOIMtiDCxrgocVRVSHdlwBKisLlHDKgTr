"""Coverage-denominator tests (no network).

Covers: BMS venue coverage against the citiesbms.json city universe (per-city
report), the daily-vs-advance offset denominators, and District's expected
movie x city x date pair coverage.
"""

import json
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.scrapers.sharded import combine as bms_combine
from backend.scrapers.sharded import paths

DISTRICT_CITIES_FILE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "backend", "data", "district_cities.json",
)


class BmsCoverageTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        # Real catalog (v1..v8): total venues and the venue->city mapping.
        self.venues: dict[str, dict] = {}
        for sid in range(1, paths.SHARD_COUNT + 1):
            self.venues.update(
                json.load(open(paths.venues_path(sid), encoding="utf-8"))
            )
        self.by_city: dict[str, list[str]] = {}
        for code, meta in self.venues.items():
            self.by_city.setdefault(meta.get("City", "Unknown"), []).append(code)

    def write_statuses(self, offsets, failed_codes=()):
        """One status file per (shard, offset); `failed_codes` fail in shard 1
        at the first offset only."""
        shard_counts = {}
        for sid in range(1, paths.SHARD_COUNT + 1):
            shard_counts[sid] = len(
                json.load(open(paths.venues_path(sid), encoding="utf-8"))
            )
        for sid in range(1, paths.SHARD_COUNT + 1):
            for off in offsets:
                failed = list(failed_codes) if (sid == 1 and off == offsets[0]) else []
                st = {
                    "shard": sid,
                    "day_offset": off,
                    "assigned": shard_counts[sid],
                    "failed": failed,
                    "budget_hit": False,
                }
                with open(
                    os.path.join(self.tmp, f"status{sid}-{off}.json"), "w",
                    encoding="utf-8",
                ) as f:
                    json.dump(st, f)
        return shard_counts

    def test_advance_coverage_denominator_matches_matrix_offsets(self):
        fail_codes = sorted(self.venues)[:2]
        shard_counts = self.write_statuses([1, 2, 3], failed_codes=fail_codes)
        total = len(self.venues)
        with mock.patch.dict(os.environ, {"ADVANCE_OFFSETS": "1,2,3"}, clear=False):
            report = bms_combine.coverage_report(self.tmp, "advance", 0)
        # 8 shards x 3 offsets, every venue expected once per unit.
        self.assertEqual(report["venues_expected"], total * 3)
        # The two failed venues fail once (shard 1 / T+1) -> lose 2 of 3 slots.
        self.assertEqual(report["venues_scraped"], total * 3 - 2)
        self.assertEqual(report["units_with_no_output"], [])
        self.assertEqual(len(report["units_partial"]), 1)
        self.assertTrue(report["units_partial"][0].startswith("shard 1 / T+1"))

    def test_daily_coverage_denominator_single_offset(self):
        self.write_statuses([0])
        total = len(self.venues)
        report = bms_combine.coverage_report(self.tmp, "daily", 0)
        self.assertEqual(report["venues_expected"], total)
        self.assertEqual(report["venues_scraped"], total)

    def test_per_city_coverage_anchored_on_citiesbms_universe(self):
        fail_codes = sorted(self.venues)[:2]
        self.write_statuses([1, 2, 3], failed_codes=fail_codes)
        with mock.patch.dict(os.environ, {"ADVANCE_OFFSETS": "1,2,3"}, clear=False):
            report = bms_combine.coverage_report(self.tmp, "advance", 0)
        cc = report["city_coverage"]

        # The universe anchor is citiesbms.json's RegionName list.
        universe = {
            c["RegionName"]
            for c in json.load(open(paths.cities_path(), encoding="utf-8"))
            if c.get("RegionName")
        }
        self.assertEqual(cc["citiesbms_universe"], len(universe))

        # Every catalogued city: expected = its venues x 3 offsets; the two
        # failed venues each lose one slot in their own city.
        for city, entry in cc["per_city"].items():
            expected = len(self.by_city[city]) * 3
            lost = sum(
                1 for c in fail_codes
                if self.venues[c].get("City", "Unknown") == city
            )
            self.assertEqual(entry["expected"], expected, city)
            self.assertEqual(entry["scraped"], expected - lost, city)

        # Cities in the universe with catalogued venues can't be flagged as
        # "without venues"; cities with no venues must be flagged.
        without = set(cc["citiesbms_cities_without_venues"])
        shared = universe & set(self.by_city)
        self.assertTrue(shared)
        self.assertFalse(shared & without)
        self.assertEqual(without, universe - set(self.by_city))

    def test_missing_status_files_are_reported_as_no_output(self):
        # Only shard 1 produced output; shards 2-8 count as no-output units.
        st = {"shard": 1, "day_offset": 1, "assigned": 10, "failed": [], "budget_hit": False}
        with open(os.path.join(self.tmp, "status1.json"), "w", encoding="utf-8") as f:
            json.dump(st, f)
        with mock.patch.dict(os.environ, {"ADVANCE_OFFSETS": "1"}, clear=False):
            report = bms_combine.coverage_report(self.tmp, "advance", 0)
        self.assertEqual(len(report["units_with_no_output"]), 7)


class DistrictPairCoverageTest(unittest.TestCase):
    def test_pair_coverage_denominator(self):
        from backend.scrapers.district import combine as d_combine

        n_cities = len(
            json.load(open(DISTRICT_CITIES_FILE, encoding="utf-8"))["cities"]
        )
        statuses = [
            {"shard": 1, "movies": 3, "discovered_total": 6,
             "fetch": {"ok": 10, "not_found": 5, "failed": 1, "denied": 0}},
            {"shard": 2, "movies": 3, "discovered_total": 6,
             "fetch": {"ok": 8, "not_found": 2, "failed": 0, "denied": 0}},
        ]
        pc = d_combine.pair_coverage(statuses)
        # discovered_total wins over the summed per-shard slices (3+3).
        self.assertEqual(pc["movies"], 6)
        self.assertEqual(pc["cities"], n_cities)
        self.assertEqual(pc["dates"], 1)  # DISTRICT_ADVANCE_DAYS default 0
        self.assertEqual(pc["expected_pairs"], 6 * n_cities)
        # ok + not_found + failed all count as attempted pairs (a 404 is a
        # valid outcome, not a missing pair).
        self.assertEqual(pc["attempted_pairs"], 26)
        self.assertEqual(pc["coverage"], round(26 / (6 * n_cities), 4))

        with mock.patch.dict(os.environ, {"DISTRICT_ADVANCE_DAYS": "1"}, clear=False):
            pc2 = d_combine.pair_coverage(statuses)
        self.assertEqual(pc2["dates"], 2)
        self.assertEqual(pc2["expected_pairs"], 6 * n_cities * 2)

    def test_pair_coverage_falls_back_to_summed_slices(self):
        from backend.scrapers.district import combine as d_combine

        # Status files without discovered_total (older shards): fall back to
        # summing the per-shard assigned movie counts.
        statuses = [
            {"shard": 1, "movies": 4,
             "fetch": {"ok": 1, "not_found": 0, "failed": 0, "denied": 0}},
            {"shard": 2, "movies": 4,
             "fetch": {"ok": 1, "not_found": 0, "failed": 0, "denied": 0}},
        ]
        pc = d_combine.pair_coverage(statuses)
        self.assertEqual(pc["movies"], 8)

    def test_movie_assignment_flags_duplicates_and_inconsistent_totals(self):
        from backend.scrapers.district import combine as d_combine

        statuses = [
            {"shard": 1, "movie_ids": ["1", "2"], "discovered_total": 4},
            {"shard": 2, "movie_ids": ["2", "3"], "discovered_total": 4},
            {"shard": 3, "movie_ids": ["4"], "discovered_total": 5},
        ]
        ma = d_combine.movie_assignment_check(statuses)
        # Movie "2" assigned to two shards -> duplicate scraping.
        self.assertEqual(ma["duplicate_movies"], ["2"])
        # Shard 3's discovered_total disagrees with shards 1-2.
        self.assertEqual(ma["inconsistent_total_shards"], [3])
        self.assertEqual(ma["assigned_movies"], 4)


if __name__ == "__main__":
    unittest.main()
