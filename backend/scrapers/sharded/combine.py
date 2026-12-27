"""Combine shard detailed JSON files, and report how complete the cycle was.

Missing data never fails this step: a shard that produced no output, only some
of its venues, or nothing at all is reported as a GitHub warning annotation + a
job summary (and in coverage.json) instead of a red build, and the combined
rows that do exist still flow on to ingest.
"""

import argparse
import glob
import json
import os
import sys

from backend.scrapers.parser import dedupe_rows
from backend.scrapers.sharded.paths import (
    SHARD_COUNT,
    advance_date_code,
    cities_path,
    daily_date_code,
    venues_path,
)

# Below this share of venues scraped the cycle is flagged as partial.
WARN_COVERAGE = 0.98


def load_json(path: str):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def load_rows(path: str) -> list[dict]:
    data = load_json(path)
    return data if isinstance(data, list) else []


def normalize_row(r: dict, date_code: str) -> dict:
    r = dict(r)
    r["movie"] = r.get("movie") or "Unknown"
    r["city"] = r.get("city") or "Unknown"
    r["state"] = r.get("state") or "Unknown"
    r["venue"] = r.get("venue") or "Unknown"
    r["address"] = r.get("address") or ""
    r["time"] = r.get("time") or ""
    r["audi"] = r.get("audi") or ""
    r["session_id"] = str(r.get("session_id") or "")
    r["chain"] = r.get("chain") or "Unknown"
    r["source"] = r.get("source") or "BMS"
    r["date"] = r.get("date") or date_code
    r["totalSeats"] = int(r.get("totalSeats") or 0)
    r["available"] = int(r.get("available") or 0)
    r["sold"] = int(r.get("sold") or 0)
    r["gross"] = float(r.get("gross") or 0.0)
    if "minsLeft" in r and r["minsLeft"] is not None:
        r["minsLeft"] = float(r["minsLeft"])
    return r


def combine_shards(input_dir: str, date_code: str) -> list[dict]:
    """Merge every detailed*.json shard output found in input_dir. Glob-based
    rather than a fixed shard-count loop since advance runs emit one file per
    (shard, day_offset) pair — the count varies by mode. Scoped to the
    `detailed*` prefix (not a bare `*.json`) so the status files that sit next to
    them, or a stale final_rows.json left over from a prior local run, never get
    ingested as if they were shard input."""
    all_rows: list[dict] = []

    for path in sorted(glob.glob(os.path.join(input_dir, "detailed*.json"))):
        data = load_rows(path)
        if data:
            print(f"{os.path.basename(path)} -> {len(data)} rows", flush=True)
            all_rows.extend(data)

    print(f"Raw rows: {len(all_rows)}", flush=True)
    all_rows = [normalize_row(r, date_code) for r in all_rows]
    final_rows = dedupe_rows(all_rows)
    print(f"Final detailed rows: {len(final_rows)}", flush=True)

    final_rows.sort(key=lambda x: (x["movie"], x["city"], x["venue"], x["time"]))
    return final_rows


def _shard_venue_count(sid: int) -> int:
    data = load_json(venues_path(sid))
    return len(data) if isinstance(data, dict) else 0


def _cycle_offsets(mode: str) -> list[int]:
    """The day offsets this cycle expected to scrape (daily: just today)."""
    return [0] if mode == "daily" else [
        int(x) for x in os.environ.get("ADVANCE_OFFSETS", "1,2,3").split(",") if x.strip()
    ]


def city_coverage(input_dir: str, mode: str) -> dict:
    """Per-city scrape coverage, anchored on the BMS city universe
    (backend/data/citiesbms.json) and the venue catalog it seeds
    (backend/data/v{1..8}.json).

    Denominator: every catalogued venue in a city, counted once per
    (shard, day_offset) unit in this cycle. Numerator: venues NOT listed as
    failed in that unit's status file. Also reports citiesbms cities that have
    NO venues in the catalog at all -- those can never be scraped, so they are
    a catalog gap, not a scrape gap."""
    offsets = _cycle_offsets(mode)

    # venue code -> city, from the catalog the shards scrape from.
    venues: dict[str, str] = {}
    for sid in range(1, SHARD_COUNT + 1):
        data = load_json(venues_path(sid))
        if isinstance(data, dict):
            for vcode, meta in data.items():
                venues[vcode] = (meta or {}).get("City", "Unknown")

    # failed venue codes per (shard, day_offset), from the status files.
    failed_by_offset: dict[int, set[str]] = {off: set() for off in offsets}
    for path in glob.glob(os.path.join(input_dir, "status*.json")):
        st = load_json(path)
        if not isinstance(st, dict) or "shard" not in st:
            continue
        off = int(st.get("day_offset", 0))
        if off in failed_by_offset:
            failed_by_offset[off].update(st.get("failed", []))

    per_city: dict[str, dict] = {}
    for vcode, city in venues.items():
        entry = per_city.setdefault(
            city, {"expected": 0, "scraped": 0}
        )
        entry["expected"] += len(offsets)
        for off in offsets:
            if vcode not in failed_by_offset[off]:
                entry["scraped"] += 1

    # Cities in the universe that the catalog has never seeded venues for.
    universe_data = load_json(cities_path())
    universe = {
        c.get("RegionName", "")
        for c in (universe_data if isinstance(universe_data, list) else [])
        if c.get("RegionName")
    }
    without_venues = sorted(universe - set(per_city))

    # Worst-covered cities first, for the job summary (cap the list so the
    # summary stays readable).
    worst = sorted(
        (
            {"city": c, **v, "coverage": round(v["scraped"] / v["expected"], 4) if v["expected"] else 0.0}
            for c, v in per_city.items()
        ),
        key=lambda x: (x["coverage"], -x["expected"]),
    )[:10]

    return {
        "cities_expected": len(per_city),
        "citiesbms_universe": len(universe),
        "citiesbms_cities_without_venues": without_venues,
        "per_city": per_city,
        "worst_cities": worst,
    }


def coverage_report(input_dir: str, mode: str, rows: int) -> dict:
    """How much of the expected scrape landed. A (shard, day) unit with no status
    file produced nothing at all (its job failed or timed out before finishing)."""
    offsets = _cycle_offsets(mode)

    statuses: dict[tuple[int, int], dict] = {}
    for path in glob.glob(os.path.join(input_dir, "status*.json")):
        st = load_json(path)
        if isinstance(st, dict) and "shard" in st:
            statuses[(int(st["shard"]), int(st.get("day_offset", 0)))] = st

    def label(sid: int, off: int) -> str:
        return f"shard {sid}" if mode == "daily" else f"shard {sid} / T+{off}"

    expected = scraped = 0
    no_output: list[str] = []
    nothing: list[str] = []
    partial: list[str] = []
    budget_hit: list[str] = []
    for sid in range(1, SHARD_COUNT + 1):
        n = _shard_venue_count(sid)
        for off in offsets:
            expected += n
            st = statuses.get((sid, off))
            if st is None:
                no_output.append(label(sid, off))
                continue
            assigned = int(st.get("assigned", 0))
            failed = len(st.get("failed", []))
            ok = max(0, assigned - failed)
            scraped += ok
            if assigned and ok == 0:
                nothing.append(label(sid, off))
            elif failed:
                partial.append(f"{label(sid, off)} ({ok}/{assigned})")
            if st.get("budget_hit"):
                budget_hit.append(label(sid, off))

    coverage = (scraped / expected) if expected else 0.0
    return {
        "mode": mode,
        "rows": rows,
        "venues_expected": expected,
        "venues_scraped": scraped,
        "coverage": round(coverage, 4),
        "units_with_no_output": no_output,
        "units_nothing_scraped": nothing,
        "units_partial": partial,
        "units_time_budget_hit": budget_hit,
        "city_coverage": city_coverage(input_dir, mode),
    }


def annotate(report: dict) -> None:
    """Print the coverage line, and surface problems as warning annotations
    (visible on the run page) plus a job summary — without failing the step."""
    pct = report["coverage"] * 100
    line = (
        f"mode={report['mode']} shows={report['rows']} coverage={pct:.1f}% "
        f"({report['venues_scraped']}/{report['venues_expected']} venues scraped)"
    )
    print(f"COVERAGE {line}", flush=True)

    details = []
    if report["units_with_no_output"]:
        details.append("no output from: " + ", ".join(report["units_with_no_output"]))
    if report["units_nothing_scraped"]:
        details.append("every venue failed in: " + ", ".join(report["units_nothing_scraped"]))
    if report["units_partial"]:
        details.append("partial: " + ", ".join(report["units_partial"]))
    if report["units_time_budget_hit"]:
        details.append("time budget hit: " + ", ".join(report["units_time_budget_hit"]))

    # Per-city coverage against the citiesbms.json universe.
    city = report.get("city_coverage") or {}
    per_city = city.get("per_city") or {}
    if per_city:
        full = sum(1 for v in per_city.values() if v["scraped"] >= v["expected"])
        details.append(f"city coverage: {full}/{len(per_city)} cities fully scraped")
        for w in (city.get("worst_cities") or [])[:5]:
            if w["coverage"] < 1.0:
                details.append(
                    f"worst city: {w['city']} ({w['scraped']}/{w['expected']} venues)"
                )
    if city.get("citiesbms_cities_without_venues"):
        details.append(
            f"{len(city['citiesbms_cities_without_venues'])} citiesbms cities have no "
            "venues in the catalog (catalog gap, not scrape gap)"
        )
    detail_text = "; ".join(details)

    if report["rows"] == 0:
        print(f"::warning title=No shows scraped ({report['mode']})::{line}. {detail_text}", flush=True)
    elif report["coverage"] < WARN_COVERAGE:
        print(f"::warning title=Partial scrape coverage ({report['mode']})::{line}. {detail_text}", flush=True)

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(f"### Scrape coverage — {report['mode']}\n\n")
            f.write("| shows | venues scraped | coverage |\n|---|---|---|\n")
            f.write(
                f"| {report['rows']} | {report['venues_scraped']} / {report['venues_expected']} | {pct:.1f}% |\n"
            )
            for text in details:
                f.write(f"\n- {text}")
            f.write("\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Combine shard outputs")
    parser.add_argument("--mode", choices=["advance", "daily"], required=True)
    parser.add_argument("--input-dir", required=True)
    parser.add_argument(
        "--output",
        help="Write combined rows JSON (default: <input-dir>/final_rows.json)",
    )
    args = parser.parse_args()

    date_code = daily_date_code() if args.mode == "daily" else advance_date_code()
    rows = combine_shards(args.input_dir, date_code)

    out = args.output or os.path.join(args.input_dir, "final_rows.json")
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, ensure_ascii=False)

    report = coverage_report(args.input_dir, args.mode, len(rows))
    cov_path = os.path.join(os.path.dirname(out) or ".", "coverage.json")
    with open(cov_path, "w", encoding="utf-8") as f:
        json.dump(report, f)

    annotate(report)
    print(f"Wrote {out} ({len(rows)} rows)", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
