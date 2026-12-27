"""Daily shard scraper. Refreshes every show for today's date on every run —
the BMS byvenue API already returns the full day per venue on each call, so
keeping every row costs no extra requests and keeps evening/night shows from
going stale between the overnight advance scrape and their own showtime."""

import functools
import json
import sys
from datetime import datetime

from backend.scrapers.sharded.paths import (
    daily_date_code,
    detailed_path,
    log_path,
    shard_id,
    venues_path,
    IST,
)
from backend.scrapers.sharded.runner import finish_shard, make_logger, scrape_shard


def minutes_left(show_time_str: str) -> float | None:
    """Minutes from now until the show; None when the time string can't be
    parsed. None (not a large sentinel like 9999.0) matters downstream:
    ingest_combined._cutoff_rows_for_aggregation treats minsLeft None as
    "unknown, keep in the aggregate", while a huge value would push the row
    past the live cutoff and silently drop it."""
    try:
        now = datetime.now(IST)
        t = datetime.strptime(show_time_str, "%I:%M %p")
        t = t.replace(year=now.year, month=now.month, day=now.day, tzinfo=IST)
        return (t - now).total_seconds() / 60
    except Exception:
        return None


def daily_row_filter(
    rows: list[dict], vcode: str, meta: dict, date_code: str
) -> list[dict]:
    """Stamp each row with the SAME date_code the shard fetched with (passed
    in by main()) -- calling daily_date_code() again here would be a second
    now() and could stamp a different day if the run crosses midnight."""
    kept = []
    for r in rows:
        mins = minutes_left(r.get("time", ""))
        row = dict(r)
        row["minsLeft"] = round(mins, 1) if mins is not None else None
        row["city"] = meta.get("City", "Unknown")
        row["state"] = meta.get("State", "Unknown")
        row["source"] = "BMS"
        row["date"] = date_code
        kept.append(row)
    return kept


def main() -> int:
    sid = shard_id()
    date_code = daily_date_code()
    vpath = venues_path(sid)
    lf = log_path("daily", date_code, sid)

    log = make_logger(lf)
    log(f"DAILY SHARD {sid} STARTED | date={date_code}")

    with open(vpath, encoding="utf-8") as f:
        venues = json.load(f)

    result = scrape_shard(
        venues,
        date_code,
        lf,
        # Bind the fetched date_code so every row is stamped with it instead
        # of a second now() inside the filter (midnight-crossing safety).
        row_filter=functools.partial(daily_row_filter, date_code=date_code),
    )

    out_path = detailed_path("daily", date_code, sid)
    finish_shard("daily", sid, 0, date_code, venues, result, out_path)
    log(f"DONE | Shows={len(result['rows'])} | wrote {out_path}")
    print(out_path, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
