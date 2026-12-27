"""Discover job for the District daily pipeline: fetch District's /movies/
listing ONCE and write the movie-id universe to a JSON artifact that every
shard then reads (DISTRICT_MOVIES_FILE), instead of 24 shards each fetching
-- and possibly parsing differently -- the live listing page.

Makes movie discovery deterministic across shards: the same ids, the same
order. Shards still fall back to fetching the listing themselves when the
artifact is missing (see daily_shard._load_movie_ids), so a failed discover
job degrades gracefully instead of emptying the run.

Mirrors the shard scripts' contract: the output path is printed to stdout as
the last line (workflows capture it); diagnostics go to stderr.
"""

import json
import os
import sys
from datetime import datetime, timezone

from backend.scrapers.district import client, discovery


def build_movie_list(listing_html: str) -> dict:
    """Pure transform (no I/O): listing HTML -> the artifact payload."""
    movies = discovery.discover_movies(listing_html)
    ids = sorted(movies.keys(), key=int)
    return {
        "movie_ids": ids,
        "count": len(ids),
        # Per-city link sample from the listing, informational only -- shards
        # target the full city catalog (discovery.all_target_cities), not
        # these.
        "city_links": {mid: sorted(cities) for mid, cities in movies.items()},
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }


def main() -> int:
    listing_html = client.fetch_movies_listing_html()
    payload = build_movie_list(listing_html)

    out_dir = os.environ.get("DISCOVER_OUTPUT_DIR", ".")
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, "district_movies.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)

    print(
        f"Discovered {payload['count']} movies from District's /movies/ listing "
        f"-> {out_path}",
        file=sys.stderr,
        flush=True,
    )
    print(out_path, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
