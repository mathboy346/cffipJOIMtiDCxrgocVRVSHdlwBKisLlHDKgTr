"""HTTP client for District's showtimes data.

District's per-movie showtimes page is a plain, unauthenticated public
webpage (server-rendered with the full dataset embedded in a
`__NEXT_DATA__` script tag) — no auth, no JS challenge.

Both direct-from-runner and Worker-proxied fetches have each independently
been observed getting blocked (403) by District at different times — direct
GH Actions runner IPs in mid-July, then the district-proxy Worker itself in
early August, likely because Cloudflare Workers are a common enough scraping
vector that District (or whatever's in front of it) started blocking that
traffic class specifically. Neither path has proven durably reliable on its
own, so every fetch tries direct first and falls back only on a 403: through
FlareSolverr when FLARESOLVERR_URL is set, else the Worker (district_worker/,
bh repo) when DISTRICT_WORKER_URL/DISTRICT_WORKER_KEY are set — never on a
404 or other error, so a movie that's genuinely not showing in a city doesn't
trigger a pointless extra round-trip. Both fallbacks are no-ops when their
env is unset, leaving the direct-only behaviour exactly as before.

Direct fetches also go through ONE persistent session per shard (a cookie jar
kept across movies/cities) and, when DISTRICT_PROXY_POOL / PROXY_POOL is set,
through a single proxy pinned by SHARD_ID for the shard's whole run (see
backend/scrapers/proxy_pool.py). DISTRICT_HTTP_CLIENT=curl_cffi selects a
fingerprint-consistent curl_cffi session (safari/edge) instead of plain
requests; it falls back to requests when curl_cffi is unavailable.
"""

import os
import re
import threading
import time

import requests

from backend.scrapers import flaresolverr, proxy_pool

try:
    from curl_cffi import requests as cffi_requests
except ImportError:
    cffi_requests = None

API_TIMEOUT = 15
WORKER_URL = os.environ.get("DISTRICT_WORKER_URL", "")
WORKER_KEY = os.environ.get("DISTRICT_WORKER_KEY", "")

# curl_cffi impersonation profiles for DISTRICT_HTTP_CLIENT=curl_cffi. Same
# reasoning as the BMS client: a coherent browser fingerprint (not a spoofed
# header set) is the cheapest way to stop being classified as a bot.
CURL_CFFI_PROFILES = ("safari", "edge")

_BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-IN,en;q=0.9",
}



def _partner_header() -> dict[str, str]:
    """Optional partner header issued by the data owner ("Name: value" in the
    DISTRICT_PARTNER_HEADER secret). Unset/empty -> no header."""
    raw = os.environ.get("DISTRICT_PARTNER_HEADER", "").strip()
    name, _, value = raw.partition(":")
    name, value = name.strip(), value.strip()
    return {name: value} if name and value else {}


_BROWSER_HEADERS.update(_partner_header())


def _shard_id() -> int:
    """SHARD_ID as a positive int (default 1), matching daily_shard.shard_id()."""
    try:
        return max(int(os.environ.get("SHARD_ID", "1")), 1)
    except ValueError:
        return 1


def _cffi_profile() -> str:
    sid = _shard_id()
    return CURL_CFFI_PROFILES[(sid - 1) % len(CURL_CFFI_PROFILES)]


def build_session():
    """A persistent session (cookie jar) for this shard's whole run, pinned to
    one proxy from DISTRICT_PROXY_POOL / PROXY_POOL when set (sticky per
    SHARD_ID). Unset pool -> plain direct session, as before.

    DISTRICT_HTTP_CLIENT=curl_cffi selects a fingerprint-consistent curl_cffi
    session (safari/edge profiles) instead of a plain requests session; it
    falls back to requests when curl_cffi is not installed."""
    proxy = proxy_pool.select_sticky_proxy(
        proxy_pool.proxy_pool_for(("DISTRICT_PROXY_POOL", "PROXY_POOL")), _shard_id()
    )
    choice = os.environ.get("DISTRICT_HTTP_CLIENT", "").strip().lower().replace("-", "_")
    if choice == "curl_cffi" and cffi_requests is not None:
        session = cffi_requests.Session(impersonate=_cffi_profile())
    else:
        session = requests.Session()
    if proxy:
        session.proxies.update({"http": proxy, "https": proxy})
    return session


_SESSION = None


def _get_session():
    """Lazily-built shard-local session, reused by every direct fetch so
    District sees one consistent client (cookies included) per shard."""
    global _SESSION
    if _SESSION is None:
        _SESSION = build_session()
    return _SESSION


def selected_proxy_description() -> str:
    """Masked (credentials stripped) proxy for logs/status files; empty = direct."""
    proxy = proxy_pool.select_sticky_proxy(
        proxy_pool.proxy_pool_for(("DISTRICT_PROXY_POOL", "PROXY_POOL")), _shard_id()
    )
    return proxy_pool.describe_proxy(proxy)


_NEXT_DATA_RE = re.compile(
    r'<script id="__NEXT_DATA__" type="application/json">([\s\S]*?)</script>'
)


def _next_data_from_html(html: str) -> dict:
    """Extract + parse the __NEXT_DATA__ blob from a District page; RuntimeError
    when it's missing (page shape changed)."""
    match = _NEXT_DATA_RE.search(html)
    if not match:
        raise RuntimeError("No __NEXT_DATA__ found — page shape may have changed")
    import json

    return json.loads(match.group(1))


class NotFoundError(Exception):
    """The movie/city combination doesn't exist on District (404)."""


# Outcome counters for fetch_with_retry, so a run can report how many fetches
# actually succeeded instead of silently swallowing every failure (a pair that
# fails all retries just returns None). "denied" is the subset of "failed"
# whose error was an HTTP 403.
STATS = {"ok": 0, "not_found": 0, "failed": 0, "denied": 0}
_STATS_LOCK = threading.Lock()


def _bump(key: str) -> None:
    with _STATS_LOCK:
        STATS[key] += 1


def _worker_configured() -> bool:
    return bool(WORKER_URL and WORKER_KEY)


def _via_worker(params: dict) -> requests.Response:
    return requests.get(
        WORKER_URL,
        params=params,
        headers={"x-worker-key": WORKER_KEY},
        timeout=API_TIMEOUT,
    )


def fetch_movie_sessions_raw(movie_id: str, city_slug: str, from_date: str | None = None) -> dict:
    """Fetch the __NEXT_DATA__ payload for a (movie, city) pair. Tries
    district.in directly first, falling back to the district-proxy Worker
    only if that gets a 403 (see module docstring). Returns the parsed JSON
    blob (same shape as window.__NEXT_DATA__ in the browser).

    `from_date` (YYYY-MM-DD): a page fetch only ever returns ONE day's
    sessions (whatever `selectedShowDate` defaults to — today), even though
    the page's own metadata lists several available `sessionDates`. Getting
    a different date's sessions requires this explicit param (discovered by
    inspecting the site's own date-tab links, which carry
    `?fromdate=YYYY-MM-DD`) — one full extra fetch per date, not something
    that comes back for free in a single request."""
    # The page's own slug text is ignored by District's router — only the
    # "-in-{city}-MV{id}" suffix is actually resolved.
    url = f"https://www.district.in/movies/x-movie-tickets-in-{city_slug}-MV{movie_id}"
    direct_params = {"fromdate": from_date} if from_date else None
    resp = _get_session().get(
        url, params=direct_params, headers=_BROWSER_HEADERS, timeout=API_TIMEOUT
    )

    if resp.status_code == 403:
        # Optional FlareSolverr fallback first (no-op when FLARESOLVERR_URL is
        # unset): solve the challenge, then parse __NEXT_DATA__ from its HTML.
        if flaresolverr.enabled():
            html = flaresolverr.fetch_html(
                url, session=f"shard-{_shard_id()}-district"
            )
            if html:
                return _next_data_from_html(html)
        if _worker_configured():
            direct_status = resp.status_code
            worker_params = {"movie_id": movie_id, "city": city_slug}
            if from_date:
                worker_params["from_date"] = from_date
            resp = _via_worker(worker_params)
            if resp.status_code == 404:
                raise NotFoundError(f"{movie_id}/{city_slug} not found on District")
            if resp.status_code != 200:
                raise RuntimeError(
                    f"District blocked the direct fetch ({direct_status}) and the "
                    f"fallback also failed ({resp.status_code}): {resp.text[:200]}"
                )
            return resp.json()

    if resp.status_code == 404:
        raise NotFoundError(f"{movie_id}/{city_slug} not found on District")
    if resp.status_code != 200:
        raise RuntimeError(f"District returned {resp.status_code}")

    return _next_data_from_html(resp.text)


def fetch_movies_listing_html() -> str:
    """Fetch the general /movies/ listing page — used to discover currently
    showing/upcoming movie IDs and a sample of cities each is linked for.
    Same direct-first, fallback-on-403 pattern as fetch_movie_sessions_raw
    (FlareSolverr when FLARESOLVERR_URL is set, else the Worker)."""
    url = "https://www.district.in/movies/"
    resp = _get_session().get(url, headers=_BROWSER_HEADERS, timeout=API_TIMEOUT)
    if resp.status_code == 403:
        if flaresolverr.enabled():
            html = flaresolverr.fetch_html(url, session=f"shard-{_shard_id()}-district")
            if html:
                return html
        if _worker_configured():
            resp = _via_worker({"mode": "discover"})
    resp.raise_for_status()
    return resp.text


def fetch_with_retry(
    movie_id: str, city_slug: str, retries: int = 2, from_date: str | None = None
) -> dict | None:
    """Best-effort fetch — returns None (not an exception) on persistent
    failure, since a single bad (movie, city) pair shouldn't stop the shard.
    A 404 short-circuits immediately (no session data to retry for; the
    movie just isn't running in that city)."""
    for attempt in range(retries + 1):
        try:
            data = fetch_movie_sessions_raw(movie_id, city_slug, from_date=from_date)
            _bump("ok")
            return data
        except NotFoundError:
            _bump("not_found")
            return None
        except Exception as e:
            if attempt == retries:
                _bump("failed")
                if "403" in str(e):
                    _bump("denied")
                return None
            time.sleep(1.5 * (attempt + 1))
    return None
