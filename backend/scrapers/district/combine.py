"""Combine District shard detailed JSON files. Mirrors
backend/scrapers/sharded/combine.py's shape for BMS, including the report: a
cycle where District returned little or nothing never fails this step. It is
surfaced as ONE warning annotation + job summary (built from the per-shard
status files), and whatever rows do exist still flow on to ingest."""

import argparse
import glob
import json
import os
import sys
from collections import Counter

from backend.scrapers.district import discovery
from backend.scrapers.district.daily_shard import SHARD_COUNT, redact_urls
from backend.scrapers.district.parser import dedupe_rows

# Share of failed page fetches above which the cycle is flagged as degraded.
WARN_FAILED_FRACTION = 0.05
# Share of expected movie x city x date fetch pairs below which the cycle is
# flagged as under-covered.
WARN_PAIR_COVERAGE = 0.9


def load_json(path: str):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def load_rows(path: str) -> list[dict]:
    data = load_json(path)
    return data if isinstance(data, list) else []


def combine_shards(input_dir: str) -> list[dict]:
    all_rows: list[dict] = []
    for path in sorted(glob.glob(os.path.join(input_dir, "detailed*.json"))):
        data = load_rows(path)
        if data:
            print(f"{os.path.basename(path)} -> {len(data)} rows", flush=True)
            all_rows.extend(data)

    print(f"Raw rows: {len(all_rows)}", flush=True)
    final_rows = dedupe_rows(all_rows)
    print(f"Final detailed rows: {len(final_rows)}", flush=True)
    final_rows.sort(key=lambda x: (x["movie"], x["city"], x["venue"], x["time"]))
    return final_rows


def pair_coverage(statuses: list[dict]) -> dict:
    """Expected movie x city x date fetch coverage.

    Denominator: every (movie, city, date) pair the shards were supposed to
    fetch -- the full movie universe x the entire District city catalog
    (district_cities.json) x the dates this run covers (DISTRICT_ADVANCE_DAYS).
    Numerator: page fetches that actually ran (ok + not_found + failed; a 404
    is a valid outcome -- the pair WAS checked, the movie just isn't running
    in that city -- so it counts as covered)."""
    n_cities = len(discovery.load_city_catalog()["cities"])
    n_dates = int(os.environ.get("DISTRICT_ADVANCE_DAYS", "0")) + 1
    # Total movies: prefer the listing total each shard recorded (with the
    # discover job every shard sees the same list); fall back to summing the
    # per-shard assigned slices for status files without it.
    totals = [int(s["discovered_total"]) for s in statuses if s.get("discovered_total")]
    total_movies = max(totals) if totals else sum(int(s.get("movies", 0)) for s in statuses)
    fetch = {"ok": 0, "not_found": 0, "failed": 0, "denied": 0}
    for s in statuses:
        for k in fetch:
            fetch[k] += int((s.get("fetch") or {}).get(k, 0))
    attempted = fetch["ok"] + fetch["not_found"] + fetch["failed"]
    expected = total_movies * n_cities * n_dates
    return {
        "movies": total_movies,
        "cities": n_cities,
        "dates": n_dates,
        "expected_pairs": expected,
        "attempted_pairs": attempted,
        "coverage": round(attempted / expected, 4) if expected else 0.0,
    }


def movie_assignment_check(statuses: list[dict]) -> dict:
    """With the discover job every shard gets the SAME movie list, so each
    movie should appear in exactly one shard's assigned slice. Flag movies
    assigned to more than one shard (duplicate scraping) and shards whose
    discovered_total disagrees with the rest (inconsistent listing parse)."""
    owner: dict[str, list[int]] = {}
    totals: dict[int, int] = {}
    for s in statuses:
        sid = int(s["shard"])
        for mid in s.get("movie_ids") or []:
            owner.setdefault(str(mid), []).append(sid)
        if s.get("discovered_total") is not None:
            totals[sid] = int(s["discovered_total"])
    duplicates = sorted((mid for mid, sids in owner.items() if len(sids) > 1), key=int)
    # Shards whose discovered_total disagrees with the majority total (the
    # common case: one shard parsed the listing differently).
    if totals:
        majority = Counter(totals.values()).most_common(1)[0][0]
        inconsistent = sorted(sid for sid, t in totals.items() if t != majority)
    else:
        inconsistent = []
    return {
        "assigned_movies": len(owner),
        "duplicate_movies": duplicates,
        "inconsistent_total_shards": inconsistent,
    }


def shard_report(input_dir: str, rows: int) -> dict:
    statuses = []
    for path in glob.glob(os.path.join(input_dir, "status*.json")):
        st = load_json(path)
        if isinstance(st, dict) and "shard" in st:
            statuses.append(st)

    reported = {int(s["shard"]) for s in statuses}
    no_output = [n for n in range(1, SHARD_COUNT + 1) if n not in reported]
    listing_failed = sorted(int(s["shard"]) for s in statuses if not s.get("listing_ok", True))
    first_error = next((s.get("error") for s in statuses if s.get("error")), None)
    if first_error:
        first_error = redact_urls(str(first_error))  # belt and braces: never echo a URL into public logs

    fetch = {"ok": 0, "not_found": 0, "failed": 0, "denied": 0}
    for s in statuses:
        for k in fetch:
            fetch[k] += int((s.get("fetch") or {}).get(k, 0))

    return {
        "rows": rows,
        "shards_expected": SHARD_COUNT,
        "shards_reported": len(reported),
        "shards_no_output": no_output,
        "shards_listing_failed": listing_failed,
        "first_error": first_error,
        "fetch": fetch,
        "pair_coverage": pair_coverage(statuses),
        "movie_assignment": movie_assignment_check(statuses),
    }


def annotate(report: dict) -> None:
    fetch = report["fetch"]
    attempted = fetch["ok"] + fetch["not_found"] + fetch["failed"]
    failed_frac = (fetch["failed"] / attempted) if attempted else 0.0
    pc = report["pair_coverage"]
    ma = report["movie_assignment"]

    line = (
        f"shows={report['rows']} shards_reported={report['shards_reported']}/{report['shards_expected']} "
        f"listing_failed={len(report['shards_listing_failed'])} no_output={len(report['shards_no_output'])} "
        f"page_fetches ok={fetch['ok']} not_found={fetch['not_found']} failed={fetch['failed']} denied={fetch['denied']} "
        f"pair_coverage={pc['coverage'] * 100:.1f}% ({pc['attempted_pairs']}/{pc['expected_pairs']} "
        f"movie x city x date pairs)"
    )
    print(f"COVERAGE {line}", flush=True)

    problems = []
    if report["shards_listing_failed"]:
        problems.append(
            f"{len(report['shards_listing_failed'])}/{report['shards_expected']} shards could not load "
            f"District's movie listing (first error: {report['first_error']})"
        )
    if report["shards_no_output"]:
        problems.append(f"{len(report['shards_no_output'])} shards produced no output")
    if failed_frac > WARN_FAILED_FRACTION:
        problems.append(
            f"{fetch['failed']}/{attempted} page fetches failed ({fetch['denied']} of them HTTP 403)"
        )
    if pc["expected_pairs"] and pc["coverage"] < WARN_PAIR_COVERAGE:
        problems.append(
            f"movie x city x date coverage {pc['coverage'] * 100:.0f}% "
            f"({pc['attempted_pairs']}/{pc['expected_pairs']} pairs fetched)"
        )
    if ma["duplicate_movies"]:
        problems.append(
            f"{len(ma['duplicate_movies'])} movies assigned to more than one shard "
            f"(duplicate scraping): {', '.join(ma['duplicate_movies'][:10])}"
        )
    if ma["inconsistent_total_shards"]:
        problems.append(
            f"shards disagree on the discovered movie total: "
            f"{', '.join(str(s) for s in ma['inconsistent_total_shards'])}"
        )
    problem_text = "; ".join(problems)

    if report["rows"] == 0:
        print(f"::warning title=No District sessions scraped::{problem_text or line}", flush=True)
    elif problems:
        print(f"::warning title=District scrape degraded::{problem_text}", flush=True)

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write("### District scrape\n\n")
            f.write("| shows | shards reported | page fetches ok / not found / failed (403) | pair coverage |\n|---|---|---|---|\n")
            f.write(
                f"| {report['rows']} | {report['shards_reported']} / {report['shards_expected']} "
                f"| {fetch['ok']} / {fetch['not_found']} / {fetch['failed']} ({fetch['denied']}) "
                f"| {pc['coverage'] * 100:.1f}% ({pc['attempted_pairs']}/{pc['expected_pairs']}) |\n"
            )
            for p in problems:
                f.write(f"\n- {p}")
            f.write("\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Combine District shard outputs")
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--output")
    args = parser.parse_args()

    rows = combine_shards(args.input_dir)
    out = args.output or os.path.join(args.input_dir, "final_rows.json")
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False)

    # Persist the report next to the rows (same as BMS combine) so the
    # coverage numbers survive the run as an artifact, not just stdout.
    report = shard_report(args.input_dir, len(rows))
    cov_path = os.path.join(os.path.dirname(out) or ".", "coverage.json")
    with open(cov_path, "w", encoding="utf-8") as f:
        json.dump(report, f)

    annotate(report)
    print(f"Wrote {out} ({len(rows)} rows)", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
