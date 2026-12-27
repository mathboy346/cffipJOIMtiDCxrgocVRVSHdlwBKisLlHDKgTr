"""District shard durability tests (no network).

Covers: DISTRICT_SHARD_TIME_BUDGET_S partial runs, checkpoint writes,
per-(movie, city) task-failure isolation, artifact-driven movie discovery
with live-listing fallback, and the discover job's pure transform.
"""

import contextlib
import glob
import itertools
import json
import os
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.scrapers.district import client as district_client

IST = timezone(timedelta(hours=5, minutes=30))
TODAY_CODE = datetime.now(IST).strftime("%Y%m%d")
CITIES_FILE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "backend", "data", "district_cities.json",
)
N_CITIES = len(json.load(open(CITIES_FILE, encoding="utf-8"))["cities"])


def district_payload(movie: str, venue: str, city: str) -> dict:
    """A minimal-but-valid District __NEXT_DATA__ shape for the real parser."""
    return {
        "props": {"pageProps": {"data": {"serverState": {"movieSessions": {"q": {
            "meta": {"movie": {
                "name": movie,
                "content_id": "42",
                "duration": "125",
                "primary_language": "hindi",
            }},
            "arrangedSessions": [{
                "data": {
                    "name": venue, "id": "v1", "city": city,
                    "state": "maharashtra", "chainKey": "Chain",
                    "clientId": "ticketnew",
                },
                "sessions": [{
                    "showTime": f"{datetime.now(IST).strftime('%Y-%m-%d')}T09:50",
                    "audi": "",
                    "sid": f"s-{city}",
                    "areas": [{"sTotal": 100, "sAvail": 40, "price": 250.0}],
                }],
            }],
        }}}}}}}


class DistrictShardTest(unittest.TestCase):
    DEFAULT_LISTING_HTML = (
        "<a href='https://www.district.in/movies/x-movie-tickets-MV9'>x</a>"
    )

    def run_main(
        self,
        env,
        fetch_side_effect,
        parse_side_effect=None,
        clock=None,
        listing_html=None,
    ):
        """(Re)load district.daily_shard with `env` (module-level constants
        read at import) and run main() with the network mocks in place."""
        with mock.patch.dict(os.environ, env, clear=False):
            import importlib

            import backend.scrapers.district.daily_shard as ds
            importlib.reload(ds)

            fetch_mock = mock.Mock(side_effect=fetch_side_effect)
            with contextlib.ExitStack() as stack:
                stack.enter_context(
                    mock.patch.object(district_client, "fetch_with_retry", fetch_mock)
                )
                stack.enter_context(
                    mock.patch.object(
                        district_client,
                        "fetch_movies_listing_html",
                        return_value=listing_html or self.DEFAULT_LISTING_HTML,
                    )
                )
                if parse_side_effect is not None:
                    stack.enter_context(
                        mock.patch.object(
                            ds, "parse_payload", side_effect=parse_side_effect
                        )
                    )
                if clock is not None:
                    fake_time = mock.MagicMock()
                    fake_time.monotonic.side_effect = clock
                    fake_time.sleep = mock.Mock()
                    stack.enter_context(mock.patch.object(ds, "time", fake_time))
                rc = ds.main()
        return ds, rc, fetch_mock

    def read_status(self, tmp: str, sid: int) -> dict:
        # Layout depends on whether DISTRICT_SHARD_OUTPUT_DIR is set (files
        # land directly in it) or not (mode/date subdirs) -- glob both.
        paths = glob.glob(
            os.path.join(tmp, "**", f"status{sid}.json"), recursive=True
        )
        self.assertEqual(len(paths), 1, f"expected one status file under {tmp}")
        return json.load(open(paths[0], encoding="utf-8"))

    def read_rows(self, tmp: str, sid: int) -> list:
        paths = glob.glob(
            os.path.join(tmp, "**", f"detailed{sid}.json"), recursive=True
        )
        self.assertEqual(len(paths), 1)
        return json.load(open(paths[0], encoding="utf-8"))

    def movies_env(self, tmp: str, movie_ids: list[str], **extra) -> dict:
        movies_file = os.path.join(tmp, "movies.json")
        with open(movies_file, "w", encoding="utf-8") as f:
            json.dump({"movie_ids": movie_ids, "count": len(movie_ids)}, f)
        env = {
            "DISTRICT_SHARD_OUTPUT_DIR": tmp,
            "DISTRICT_MOVIES_FILE": movies_file,
            "DISTRICT_SHARD_COUNT": "1",
            "SHARD_ID": "1",
            "DISTRICT_CITY_WORKERS": "4",
            "DISTRICT_ADVANCE_DAYS": "0",
        }
        env.update(extra)
        return env

    @staticmethod
    def counting_fetch(payload_fn):
        """Thread-safe call-counting fetch stand-in: the shard fetches cities
        concurrently, and mock.Mock's bookkeeping is not thread-safe (lost
        increments), so count under a lock instead."""
        lock = threading.Lock()
        calls = {"n": 0}

        def fetch(mid, city, from_date=None):
            with lock:
                calls["n"] += 1
            return payload_fn(mid, city)

        return fetch, calls

    def test_time_budget_hit_writes_partial_output(self):
        tmp = tempfile.mkdtemp()
        env = self.movies_env(
            tmp, ["1", "2", "3", "4", "5"],
            DISTRICT_SHARD_TIME_BUDGET_S="3000",
            DISTRICT_CHECKPOINT_EVERY_S="300",
        )

        fetch, calls = self.counting_fetch(
            lambda mid, city: district_payload(
                movie=f"M-{mid}", venue=f"V-{city}", city=city
            )
        )

        # started=0.0; movie 1 processed (check 0.0 within budget); checkpoint
        # + next check at 5000.0 -> budget hit, movies 2-5 never fetched.
        clock = itertools.chain([0.0, 0.0], itertools.repeat(5000.0))
        ds, rc, _ = self.run_main(env, fetch, clock=clock)
        self.assertEqual(rc, 0)

        status = self.read_status(tmp, 1)
        self.assertTrue(status["budget_hit"])
        self.assertEqual(status["movies"], 5)
        self.assertEqual(status["movie_ids"], ["1", "2", "3", "4", "5"])
        self.assertEqual(status["movie_source"], "artifact")
        self.assertEqual(status["discovered_total"], 5)
        self.assertEqual(
            [m["movie"] for m in status["failed_movies"]], ["2", "3", "4", "5"]
        )
        # Only movie 1 was fetched: one fetch per city, one date.
        self.assertEqual(calls["n"], N_CITIES)
        rows = self.read_rows(tmp, 1)
        self.assertTrue(rows)
        self.assertEqual({r["movie"] for r in rows}, {"M-1"})

    def test_checkpoint_written_mid_run(self):
        tmp = tempfile.mkdtemp()
        env = self.movies_env(
            tmp, ["1", "2", "3", "4", "5"],
            DISTRICT_SHARD_TIME_BUDGET_S="0",  # unlimited
            DISTRICT_CHECKPOINT_EVERY_S="300",
        )

        seen = []
        seen_lock = threading.Lock()

        def fetch(mid, city, from_date=None):
            # At movie 2's first fetch, movie 1's checkpoint must already be
            # on disk (the run is not finished yet). Cities are fetched
            # concurrently, so guard the record with a lock.
            with seen_lock:
                if mid == "2" and not seen:
                    seen.append(bool(self.read_rows(tmp, 1)))
            return district_payload(movie=f"M-{mid}", venue=f"V-{city}", city=city)

        clock = itertools.chain([0.0, 0.0, 0.0, 400.0, 800.0], itertools.repeat(800.0))
        ds, rc, fetch_mock = self.run_main(env, fetch, clock=clock)
        self.assertEqual(rc, 0)
        self.assertEqual(seen, [True])

        status = self.read_status(tmp, 1)
        self.assertFalse(status["budget_hit"])
        self.assertEqual(status["failed_movies"], [])
        rows = self.read_rows(tmp, 1)
        self.assertEqual(
            {r["movie"] for r in rows}, {"M-1", "M-2", "M-3", "M-4", "M-5"}
        )

    def test_single_bad_task_does_not_kill_the_movie(self):
        tmp = tempfile.mkdtemp()
        env = self.movies_env(
            tmp, ["1", "2"],
            DISTRICT_SHARD_TIME_BUDGET_S="3000",
            DISTRICT_CHECKPOINT_EVERY_S="300",
        )
        bad_city = sorted(
            json.load(open(CITIES_FILE, encoding="utf-8"))["cities"]
        )[0]

        fetch, calls = self.counting_fetch(
            lambda mid, city: {
                "bad": city == bad_city,
                "city": city,
                "movie": mid,
            }
        )

        def parse(raw, wanted):
            if raw.get("bad"):
                raise ValueError("malformed payload")
            return [{
                "movie": raw["movie"],
                "venue": f"V-{raw['city']}",
                "time": "9:50 AM",
                "audi": "",
                "session_id": f"s-{raw['city']}",
                "totalSeats": 100,
                "sold": 60,
                "available": 40,
                "gross": 15000.0,
                "date": TODAY_CODE,
                "source": "District",
            }]

        clock = itertools.chain([0.0, 0.0, 0.0, 400.0, 800.0], itertools.repeat(800.0))
        ds, rc, _ = self.run_main(
            env, fetch, parse_side_effect=parse, clock=clock
        )
        self.assertEqual(rc, 0)

        # Every (movie, city) task ran despite one city raising per movie:
        # the failure is isolated to that task, not the movie or the shard.
        self.assertEqual(calls["n"], 2 * N_CITIES)
        status = self.read_status(tmp, 1)
        self.assertEqual([m["movie"] for m in status["failed_movies"]], ["1", "2"])
        self.assertTrue(
            all("city tasks failed" in m["reason"] for m in status["failed_movies"])
        )
        rows = self.read_rows(tmp, 1)
        # All cities except the bad one, for both movies.
        self.assertEqual(len(rows), 2 * (N_CITIES - 1))

    def test_falls_back_to_listing_when_artifact_missing(self):
        tmp = tempfile.mkdtemp()
        env = self.movies_env(tmp, [], DISTRICT_SHARD_TIME_BUDGET_S="0")
        env["DISTRICT_MOVIES_FILE"] = os.path.join(tmp, "does-not-exist.json")

        html = (
            "<a href='https://www.district.in/movies/evil-dead-burn-movie-tickets-MV123'>a</a>"
            "<a href='https://www.district.in/movies/lenin-in-chennai-MV456'>b</a>"
            "<a href='https://www.district.in/movies/gatta-kusthi-2-in-mumbai-MV789'>c</a>"
        )

        fetch, calls = self.counting_fetch(
            lambda mid, city: district_payload(
                movie=f"M-{mid}", venue=f"V-{city}", city=city
            )
        )
        clock = itertools.repeat(800.0)
        ds, rc, _ = self.run_main(env, fetch, clock=clock, listing_html=html)
        self.assertEqual(rc, 0)
        status = self.read_status(tmp, 1)
        self.assertEqual(status["movie_source"], "listing")
        self.assertEqual(status["discovered_total"], 3)
        self.assertEqual(status["movie_ids"], ["123", "456", "789"])
        # 3 movies x all cities, one date each.
        self.assertEqual(calls["n"], 3 * N_CITIES)


class DiscoverJobTest(unittest.TestCase):
    def test_build_movie_list_is_pure_and_sorted(self):
        from backend.scrapers.district.discover import build_movie_list

        html = (
            "<a href='https://www.district.in/movies/x-movie-tickets-MV300'>a</a>"
            "<a href='https://www.district.in/movies/y-in-pune-MV120'>b</a>"
            "<a href='https://www.district.in/movies/z-in-delhi-MV45'>c</a>"
            "<a href='https://www.district.in/movies/y-in-pune-MV120'>duplicate link</a>"
        )
        payload = build_movie_list(html)
        # Sorted by numeric id, deduplicated.
        self.assertEqual(payload["movie_ids"], ["45", "120", "300"])
        self.assertEqual(payload["count"], 3)
        self.assertEqual(payload["city_links"]["120"], ["pune"])
        self.assertEqual(payload["city_links"]["300"], [])


if __name__ == "__main__":
    unittest.main()
