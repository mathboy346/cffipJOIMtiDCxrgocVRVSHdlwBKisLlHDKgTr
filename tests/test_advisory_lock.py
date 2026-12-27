"""Advisory-lock consistency tests (no network).

BMS and District aggregate ingests both upsert the SHARED movies /
movie_variants tables, so they must serialize on the SAME pg advisory lock --
otherwise two concurrent ingests can each claim the same norm_key for
different slugs and trip the UNIQUE constraint.
"""

import inspect
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import backend.ingest
import backend.jobs.ingest_district_aggregates as dagg
from backend.ingest import INGEST_ADVISORY_LOCK_ID
from backend.jobs.ingest_district_aggregates import (
    DISTRICT_INGEST_ADVISORY_LOCK_ID,
)


class AdvisoryLockTest(unittest.TestCase):
    def test_district_lock_id_matches_bms(self):
        self.assertEqual(
            DISTRICT_INGEST_ADVISORY_LOCK_ID, INGEST_ADVISORY_LOCK_ID
        )

    def test_both_ingests_take_an_advisory_xact_lock(self):
        for mod in (backend.ingest, dagg):
            src = inspect.getsource(mod)
            self.assertIn("pg_advisory_xact_lock", src, mod.__name__)

    def test_lock_is_taken_before_any_shared_table_write(self):
        # The lock must be acquired before the movies/movie_variants upserts,
        # not after -- check the statement order in both modules' sources.
        for mod in (backend.ingest, dagg):
            src = inspect.getsource(mod)
            lock_pos = src.index("pg_advisory_xact_lock")
            movie_pos = src.index("Movie, movie_list")
            self.assertLess(lock_pos, movie_pos, mod.__name__)


if __name__ == "__main__":
    unittest.main()
