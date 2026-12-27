"""District shard scraper. Mirrors the shape of
backend/scrapers/sharded/daily_shard.py (BMS) but shards by movie rather than
venue, since a single District page fetch is (movie, city) -> every cinema
and every showtime in that city at once, not (venue, date) -> one venue's
full day.

Full-coverage: every movie assigned to this shard is checked against every
known District city (discovery.py:all_target_cities()), fetched
concurrently within the shard (mirroring refresh_venues.py's
ThreadPoolExecutor pattern on the BMS side) since serial fetching against
~830 cities per movie would blow well past the job timeout.

Advance dates cost a full extra fetch each, not "free" from one request:
a page fetch only ever returns ONE day's sessions (whatever
`selectedShowDate` defaults to — today) even though its own metadata lists
several available `sessionDates`. A different date needs an explicit
`fromdate=YYYY-MM-DD` param (client.py's `from_date` arg) — discovered from
the site's own date-tab links, not something inferred from the first
response. DISTRICT_ADVANCE_DAYS defaults to 0 (today only) — District's job
is plugging gaps in BMS's live dashboard numbers, not Advance-page parity,
so T+1/T+2 aren't worth 3x the request volume/cost. Shard count/timeout in
district_daily.yml are sized with this in
mind; revisit both if real runs show it's not enough.
"""

import json
import os
import random
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from backend.scrapers.district import client, discovery
from backend.scrapers.district.parser import dedupe_rows, parse_payload

IST = timezone(timedelta(hours=5, minutes=30))
SHARD_COUNT = int(os.environ.get("DISTRICT_SHARD_COUNT", "24"))
CITY_WORKERS = int(os.environ.get("DISTRICT_CITY_WORKERS", "10"))
# Live-day only: District's role is filling BMS gaps on the dashboard, not
# Advance-page parity, so T+1/T+2 aren't worth 3x the request volume/cost.
ADVANCE_DAYS = int(os.environ.get("DISTRICT_ADVANCE_DAYS", "0"))
# Wall-clock budget for one shard run (seconds; 0/unset = unlimited). Set a
# little under the workflow's step timeout (district_daily.yml: 65 min) so a
# slow shard stops cleanly, writes the rows it has (partial checkpoint), and
# reports budget_hit instead of being killed by the CI timeout and losing
# everything.
SHARD_TIME_BUDGET_S = float(os.environ.get("DISTRICT_SHARD_TIME_BUDGET_S", "3300"))
# Checkpoint interval: rewrite the detailed output every this many seconds so
# a hard kill (CI timeout, runner loss) still leaves the rows scraped so far.
CHECKPOINT_EVERY_S = float(os.environ.get("DISTRICT_CHECKPOINT_EVERY_S", "300"))


def shard_id() -> int:
    return int(os.environ.get("SHARD_ID", "1"))


_URL_RE = re.compile(r"https?://\S+")


def redact_urls(text: str) -> str:
    """Strip URLs from error text before it is logged or written to the status
    file. HTTP error messages embed the request URL, and for a request routed
    through the proxy Worker that URL is a repository secret: masked in this
    job's own log, but NOT in the combine job (which reads the status file and
    doesn't have the secret in scope) -- in a public repo that would leak it."""
    return _URL_RE.sub("<url>", text)


def _log(msg: str) -> None:
    """Progress/diagnostics go to stderr: stdout is reserved for the final output
    path (the workflow reads the last stdout line)."""
    print(msg, file=sys.stderr, flush=True)


def daily_date_code() -> str:
    return datetime.now(IST).strftime("%Y%m%d")


def fetch_dates(now: datetime | None = None) -> list[str]:
    """Today plus ADVANCE_DAYS more, as YYYY-MM-DD strings for the
    `fromdate` param — one fetch per date, per city, per movie. `now` is
    optional so main() can stamp the run with ONE timestamp (dates + the
    output date_code) instead of a fresh now() per call."""
    now = now or datetime.now(IST)
    return [(now + timedelta(days=n)).strftime("%Y-%m-%d") for n in range(ADVANCE_DAYS + 1)]


def output_path(mode: str, date_code: str, sid: int) -> str:
    base = os.environ.get(
        "DISTRICT_SHARD_OUTPUT_DIR",
        os.path.join("/tmp/district_shard_out", mode, date_code),
    )
    os.makedirs(base, exist_ok=True)
    return os.path.join(base, f"detailed{sid}.json")


def _my_movies(movie_ids: list[str], sid: int, shard_count: int) -> list[str]:
    ids = sorted(movie_ids, key=int)
    return ids[sid - 1 :: shard_count]


def _load_movie_ids() -> tuple[list[str], str]:
    """The movie universe for this run, as (ids, source).

    Preferred source: the discover job's artifact (DISTRICT_MOVIES_FILE), so
    every shard scrapes the SAME movie list deterministically instead of 24
    shards each fetching -- and possibly parsing differently -- the live
    listing. Falls back to fetching the listing itself when the artifact is
    absent/unreadable (e.g. the discover job failed), so a shard is never
    blocked by the job above it."""
    path = os.environ.get("DISTRICT_MOVIES_FILE", "")
    if path and os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            ids = [str(m) for m in data.get("movie_ids", [])]
            if ids:
                return sorted(set(ids), key=int), "artifact"
        except Exception as e:
            _log(
                f"discover artifact unreadable ({type(e).__name__}) — "
                "falling back to the live listing"
            )
    listing_html = client.fetch_movies_listing_html()
    return sorted(discovery.discover_movies(listing_html).keys(), key=int), "listing"


def scrape_movie(mid: str, cities: set[str], dates: list[str]) -> tuple[list[dict], dict]:
    """Fetch one movie's sessions across all cities/dates. Returns
    (rows, task_stats). A failing (movie, city) task is counted and skipped --
    one bad payload must not take down the rest of the movie's cities."""
    rows: list[dict] = []
    lock = threading.Lock()
    task_stats = {"tasks": 0, "failed": 0}
    stats_lock = threading.Lock()
    # today's fetch needs no fromdate param (it's the default); later dates
    # do — see client.py's from_date arg.
    tasks = [(city, date if i > 0 else None) for city in cities for i, date in enumerate(dates)]
    wanted_dates = {d.replace("-", "") for d in dates}

    def worker(task: tuple[str, str | None]) -> None:
        city, from_date = task
        with stats_lock:
            task_stats["tasks"] += 1
        try:
            raw = client.fetch_with_retry(mid, city, from_date=from_date)
            time.sleep(random.uniform(0.15, 0.35))
            if raw is None:
                return
            parsed = parse_payload(raw, wanted_dates)
            if parsed:
                with lock:
                    rows.extend(parsed)
        except Exception as e:
            # Isolate per-task failures: a single malformed payload (or an
            # unexpected client error) counts as one failed task and lets the
            # movie's remaining cities proceed.
            with stats_lock:
                task_stats["failed"] += 1
            _log(
                f"  task failed | movie {mid} city {city} | "
                f"{type(e).__name__}: {redact_urls(str(e))[:120]}"
            )

    with ThreadPoolExecutor(max_workers=CITY_WORKERS) as pool:
        list(pool.map(worker, tasks))

    return rows, task_stats


def _write_outputs(out_path: str, sid: int, rows: list[dict], status: dict) -> None:
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False)
    status_file = os.path.join(os.path.dirname(out_path), f"status{sid}.json")
    with open(status_file, "w", encoding="utf-8") as f:
        json.dump({"shard": sid, "rows": len(rows), **status}, f, separators=(",", ":"))


def main() -> int:
    sid = shard_id()
    # ONE timestamp for the whole shard run: the fetched dates and the output
    # date_code must agree even if the run crosses midnight.
    now = datetime.now(IST)
    dates = fetch_dates(now)
    date_code = now.strftime("%Y%m%d")
    out_path = output_path("daily", date_code, sid)
    started = time.monotonic()

    def out_of_time() -> bool:
        return SHARD_TIME_BUDGET_S > 0 and (time.monotonic() - started) > SHARD_TIME_BUDGET_S

    def write(rows: list[dict], status: dict) -> None:
        _write_outputs(out_path, sid, dedupe_rows(rows), status)

    def build_status(
        all_movie_ids: list[str],
        my_movie_ids: list[str],
        movie_source: str,
        failed_movies: list[dict],
        budget_hit: bool,
    ) -> dict:
        return {
            "listing_ok": True,
            "error": None,
            "movies": len(my_movie_ids),
            "movie_ids": my_movie_ids,
            "discovered_total": len(all_movie_ids),
            "movie_source": movie_source,
            "failed_movies": failed_movies,
            "budget_hit": budget_hit,
            "fetch": dict(client.STATS),
            "proxy": client.selected_proxy_description(),
        }

    try:
        all_movie_ids, movie_source = _load_movie_ids()
    except Exception as e:
        # The listing/artifact is the first thing every shard needs. If it can't
        # be loaded this shard has nothing to scrape: finish cleanly with an
        # empty result so the run completes, and let the combine job raise ONE
        # visible warning for the whole run instead of 24 red shard failures.
        reason = f"{type(e).__name__}: {redact_urls(str(e))[:200]}"
        _log(f"DISTRICT SHARD {sid} | movie list unavailable | {reason}")
        write([], {
            "listing_ok": False,
            "error": reason,
            "movies": 0,
            "movie_ids": [],
            "discovered_total": 0,
            "movie_source": "none",
            "failed_movies": [],
            "budget_hit": False,
            "fetch": dict(client.STATS),
            "proxy": client.selected_proxy_description(),
        })
        print(out_path, flush=True)
        return 0

    my_movie_ids = _my_movies(all_movie_ids, sid, SHARD_COUNT)
    city_catalog = discovery.load_city_catalog()
    cities = discovery.all_target_cities(city_catalog)

    _log(
        f"DISTRICT SHARD {sid} | {len(my_movie_ids)}/{len(all_movie_ids)} movies "
        f"(source={movie_source}) | {len(cities)} cities x {len(dates)} dates each | "
        f"dates={dates}"
    )

    all_rows: list[dict] = []
    failed_movies: list[dict] = []
    budget_hit = False
    last_checkpoint = started
    for i, mid in enumerate(my_movie_ids, 1):
        if out_of_time():
            budget_hit = True
            _log(
                f"TIME BUDGET ({int(SHARD_TIME_BUDGET_S)}s) HIT at movie "
                f"{i}/{len(my_movie_ids)} — stopping; the remaining movies are "
                "left for the next cycle"
            )
            failed_movies.extend(
                {"movie": m, "reason": "time budget hit (not reached)"}
                for m in my_movie_ids[i - 1 :]
            )
            break
        t0 = time.monotonic()
        try:
            rows, task_stats = scrape_movie(mid, cities, dates)
            all_rows.extend(rows)
            _log(
                f"[{i}/{len(my_movie_ids)}] movie {mid} -> {len(rows)} rows "
                f"({task_stats['failed']}/{task_stats['tasks']} city tasks failed) "
                f"in {time.monotonic() - t0:.1f}s"
            )
            if task_stats["failed"]:
                failed_movies.append(
                    {
                        "movie": mid,
                        "reason": f"{task_stats['failed']} of {task_stats['tasks']} "
                        "city tasks failed",
                    }
                )
        except Exception as e:
            # One movie's total failure must not kill the shard: record it and
            # keep going -- combine reports the gap.
            _log(f"FAIL movie {mid} | {type(e).__name__}: {redact_urls(str(e))}")
            failed_movies.append(
                {"movie": mid, "reason": redact_urls(str(e))[:200]}
            )

        # Partial checkpoint: if the run is killed hard (CI timeout, runner
        # loss), the rows scraped so far are still on disk for combine.
        if time.monotonic() - last_checkpoint >= CHECKPOINT_EVERY_S:
            write(all_rows, build_status(
                all_movie_ids, my_movie_ids, movie_source, failed_movies, budget_hit
            ))
            last_checkpoint = time.monotonic()

    deduped = dedupe_rows(all_rows)
    stats = dict(client.STATS)
    write(all_rows, build_status(
        all_movie_ids, my_movie_ids, movie_source, failed_movies, budget_hit
    ))

    _log(
        f"DONE | rows={len(deduped)} | page fetches {stats} | wrote {out_path}"
        + (", time budget hit (partial)" if budget_hit else "")
    )
    print(out_path, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
