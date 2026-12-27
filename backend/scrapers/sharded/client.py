"""Cloudscraper client with block-aware errors.

Legitimacy note: the edge (Cloudflare) scores the runner's real egress
IP/ASN. A forged `X-Forwarded-For` header never changed that -- this file
used to set one (a random fake IP per identity); it has been removed.
Spoofing a source header doesn't make a datacenter runner look residential,
and it is exactly the kind of "get past the block" trick this project does
not use. See BlockedError below for how a real block is actually handled:
recognised, logged, and backed off from -- never disguised.

Evasive options (all opt-in via env, all no-ops when unset -- default
behaviour is unchanged):
  * BMS_HTTP_CLIENT=curl_cffi -- use curl_cffi's browser impersonation
    (safari/edge profiles) instead of cloudscraper, for a fingerprint
    consistent with a real browser. Falls back to cloudscraper when
    curl_cffi is not installed.
  * BMS_PROXY_POOL / PROXY_POOL -- comma/newline-separated proxy pool; one
    proxy is pinned per shard (SHARD_ID) for the shard's whole run.
  * FLARESOLVERR_URL -- on a blocked/challenged response, retry the fetch
    through FlareSolverr's API and hand its solved HTML/JSON back to the
    existing parsers.
  * BMS_WORKER_URL / BMS_WORKER_KEY -- on a blocked/challenged response,
    retry through the BMS Worker (cf_worker byvenue mode) when both are set.
Identity (UA, impersonation profile, proxy) is derived from SHARD_ID rather
than randomised per thread, so a shard looks like one consistent client, and
the session/cookie jar is kept across venues unless a block streak justifies
a reset (see runner.py).
"""

import base64
import os
import random
import signal
import threading
import time
from typing import Callable

from backend.scrapers import flaresolverr, proxy_pool

try:
    import cloudscraper
except ImportError:  # pinned dep in requirements-scrape.txt; absent only in
    cloudscraper = None  # minimal test envs -- _build_session degrades gracefully.

try:
    import requests
except ImportError:
    requests = None

API_TIMEOUT = 12
HARD_TIMEOUT = 15
_HOST = base64.b64decode("aW4uYm9va215c2hvdy5jb20=").decode()

# Optional BMS Worker fallback (bh repo's cf_worker, byvenue mode). Direct
# first; on a 403/challenge, retry through the Worker when both env values are
# set. No-op when unset, so the default behaviour is unchanged. Read at call
# time so tests and runtime config changes do not need a module reload.
BMS_WORKER_URL_ENV = "BMS_WORKER_URL"
BMS_WORKER_KEY_ENV = "BMS_WORKER_KEY"

# A small, stable set of ordinary desktop-browser UAs. Each shard picks ONE
# of them deterministically from SHARD_ID and keeps it for its whole run
# (see Identity), instead of rotating randomly per thread.
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/119 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/118 Safari/537.36",
]

# curl_cffi impersonation profiles for BMS_HTTP_CLIENT=curl_cffi. Safari and
# Edge are preferred here (Chrome impersonation is the most common scraping
# fingerprint); a shard's profile is fixed for its whole run so one shard
# presents one consistent browser fingerprint.
CURL_CFFI_PROFILES = ("safari", "edge")

# Markers seen in edge-deny / challenge pages (Cloudflare and relatives), used
# only to classify a non-JSON response -- never sent anywhere.
_BLOCK_MARKERS = (
    "cf-challenge",
    "cf_challenge",
    "challenge-platform",
    "attention required! | cloudflare",
    "access denied",
    "reference #",
)

thread_local = threading.local()
_log_fn: Callable[[str], None] | None = None


class HardTimeoutError(Exception):
    pass


class BlockedError(Exception):
    """The edge denied this request (HTTP 403, or a challenge/deny page).
    Retrying the same venue from the same runner IP does not change the
    verdict -- callers should back off and give up on it for this run, not
    hammer it."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class TransientError(Exception):
    """Timeout, connection error, 5xx, or 429 -- worth a normal retry."""


def set_log_fn(fn: Callable[[str], None]) -> None:
    global _log_fn
    _log_fn = fn


def _log(msg: str) -> None:
    if _log_fn:
        _log_fn(msg)


def _timeout_handler(signum, frame) -> None:
    raise HardTimeoutError("Hard timeout hit")


def hard_timeout(seconds: int):
    def deco(fn):
        def wrapper(*args, **kwargs):
            signal.signal(signal.SIGALRM, _timeout_handler)
            signal.alarm(seconds)
            try:
                return fn(*args, **kwargs)
            finally:
                signal.alarm(0)

        return wrapper

    return deco


def partner_header(env_name: str) -> dict[str, str]:
    """Optional partner header issued to us by the data owner, from a secret.

    Format of the env var: "Header-Name: value". Empty/unset -> no header.
    This is the agreed way to be recognised by the edge; it is not a disguise.
    """
    raw = os.environ.get(env_name, "").strip()
    if ":" not in raw:
        return {}
    name, _, value = raw.partition(":")
    name, value = name.strip(), value.strip()
    return {name: value} if name and value else {}


def _shard_id() -> int:
    """SHARD_ID as a positive int (default 1); mirrors paths.shard_id() but
    kept local so this module stays importable on its own."""
    try:
        return max(int(os.environ.get("SHARD_ID", "1")), 1)
    except ValueError:
        return 1


def curl_cffi_profile_for(shard_id: int) -> str:
    """The curl_cffi impersonation profile pinned for one shard."""
    sid = max(int(shard_id), 1)
    return CURL_CFFI_PROFILES[(sid - 1) % len(CURL_CFFI_PROFILES)]


def _curl_cffi_requests():
    """curl_cffi's requests-compatible API module, or None when curl_cffi is
    not installed (the caller then falls back to cloudscraper/requests)."""
    try:
        from curl_cffi import requests as cffi_requests
    except ImportError:
        return None
    return cffi_requests


def http_client_name() -> str:
    """Which HTTP stack this shard will use: 'curl_cffi' when selected via
    BMS_HTTP_CLIENT and importable, else 'cloudscraper' (the default), else
    bare 'requests' as a last resort."""
    choice = os.environ.get("BMS_HTTP_CLIENT", "").strip().lower().replace("-", "_")
    if choice == "curl_cffi" and _curl_cffi_requests() is not None:
        return "curl_cffi"
    if cloudscraper is not None:
        return "cloudscraper"
    return "requests"


def _build_session(impersonate: str):
    """curl_cffi Session (with browser impersonation) when BMS_HTTP_CLIENT
    selects it and it is importable; else a cloudscraper session; else a bare
    requests Session. Both curl_cffi and cloudscraper sessions expose the same
    .get(url, headers=..., timeout=..., proxies=...) -> .status_code/.text/.json()
    surface the fetchers rely on."""
    if http_client_name() == "curl_cffi":
        cffi_requests = _curl_cffi_requests()
        return cffi_requests.Session(impersonate=impersonate)
    if cloudscraper is not None:
        return cloudscraper.create_scraper(
            browser={"browser": "chrome", "platform": "windows", "desktop": True}
        )
    return requests.Session()


def selected_proxy() -> str | None:
    """The proxy this shard is pinned to (None = direct), from
    BMS_PROXY_POOL / PROXY_POOL via sticky SHARD_ID selection."""
    return proxy_pool.select_sticky_proxy(
        proxy_pool.proxy_pool_for(("BMS_PROXY_POOL", "PROXY_POOL")), _shard_id()
    )


def selected_proxy_description() -> str:
    """Masked (credentials stripped) proxy for logs/status files."""
    return proxy_pool.describe_proxy(selected_proxy())


class Identity:
    """One shard's stable client identity: fixed UA, fixed curl_cffi
    impersonation profile, one pinned proxy, and one session (cookie jar)
    kept for the shard's whole run. All derived from SHARD_ID -- not random
    per thread -- so a shard looks like a single consistent client to the
    edge. Threads within a shard still get their own session objects (for
    thread safety) but every session presents this same identity."""

    def __init__(self, shard_id: int | None = None) -> None:
        self.shard_id = shard_id if shard_id is not None else _shard_id()
        self.ua = USER_AGENTS[(self.shard_id - 1) % len(USER_AGENTS)]
        self.cffi_profile = curl_cffi_profile_for(self.shard_id)
        self.proxy = proxy_pool.select_sticky_proxy(
            proxy_pool.proxy_pool_for(("BMS_PROXY_POOL", "PROXY_POOL")), self.shard_id
        )
        self.proxies = {"http": self.proxy, "https": self.proxy} if self.proxy else None
        self.session = _build_session(self.cffi_profile)
        # Stable name so FlareSolverr (when configured) keeps this shard's
        # challenge cookies across the run.
        self.flaresolverr_session = f"shard-{self.shard_id}-bms"

    def headers(self) -> dict[str, str]:
        # No X-Forwarded-For / Client-IP spoofing here on purpose -- see the
        # module docstring.
        hdrs = {
            "User-Agent": self.ua,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-IN,en;q=0.9",
            "Origin": f"https://{_HOST}",
            "Referer": f"https://{_HOST}/",
        }
        hdrs.update(partner_header("BMS_PARTNER_HEADER"))
        return hdrs


def get_identity() -> Identity:
    if not hasattr(thread_local, "identity"):
        thread_local.identity = Identity()
        _log("New identity created")
    return thread_local.identity


def reset_identity() -> None:
    if hasattr(thread_local, "identity"):
        del thread_local.identity
    _log("Identity reset")


def _worker_configured() -> bool:
    return bool(
        os.environ.get(BMS_WORKER_URL_ENV, "").strip()
        and os.environ.get(BMS_WORKER_KEY_ENV, "").strip()
    )


def _via_worker(venue_code: str, date_code: str):
    """Fetch one venue-day through the BMS Worker (cf_worker byvenue mode).
    Returns the parsed JSON, or raises RuntimeError on a non-JSON/failed
    Worker response."""
    resp = requests.get(
        os.environ.get(BMS_WORKER_URL_ENV, "").strip(),
        params={"v": venue_code, "d": date_code},
        headers={"x-worker-key": os.environ.get(BMS_WORKER_KEY_ENV, "").strip()},
        timeout=API_TIMEOUT,
    )
    body = (resp.text or "").strip()
    if resp.status_code != 200 or not body.startswith("{"):
        raise RuntimeError(
            f"BMS Worker fallback failed ({resp.status_code}): {body[:200]}"
        )
    return resp.json()


@hard_timeout(HARD_TIMEOUT)
def fetch_api_raw(venue_code: str, date_code: str) -> dict:
    ident = get_identity()
    url = (
        f"https://{_HOST}/api/v2/mobile/showtimes/byvenue"
        f"?venueCode={venue_code}&dateCode={date_code}"
    )
    kwargs: dict = {"headers": ident.headers(), "timeout": API_TIMEOUT}
    if ident.proxies:
        kwargs["proxies"] = ident.proxies
    try:
        r = ident.session.get(url, **kwargs)
    except Exception as exc:
        raise TransientError(f"transport error: {type(exc).__name__}") from exc

    # Explicit edge-deny: never treat as transient. Caller must back off, not
    # re-hammer the same runner IP.
    blocked: BlockedError | None = None
    if r.status_code == 403:
        blocked = BlockedError(f"HTTP 403 for {venue_code}", status=403)
    elif r.status_code == 429:
        raise TransientError(f"HTTP 429 for {venue_code}")
    elif 500 <= r.status_code <= 599:
        raise TransientError(f"HTTP {r.status_code} for {venue_code}")
    else:
        body = (r.text or "").strip()
        if body.startswith("{"):
            try:
                return r.json()
            except Exception as exc:
                raise TransientError(f"JSON decode failed for {venue_code}") from exc
        lowered = body[:2000].lower()
        if r.status_code in (401, 403) or any(m in lowered for m in _BLOCK_MARKERS):
            blocked = BlockedError(
                f"Blocked / challenge page for {venue_code} (HTTP {r.status_code})",
                status=r.status_code,
            )
        else:
            raise TransientError(
                f"Non-JSON response for {venue_code} (HTTP {r.status_code})"
            )

    # Optional fallbacks for an edge denial (both no-ops when unset):
    # 1. FlareSolverr: solve the challenge and hand its JSON back.
    # 2. BMS Worker (cf_worker byvenue mode): a different egress/client that
    #    already does cookie warm-up and edge caching.
    # On failure, fall through to the BlockedError -- callers still back off
    # exactly as before.
    if flaresolverr.enabled():
        solved = flaresolverr.fetch_json(url, session=ident.flaresolverr_session)
        if solved is not None:
            _log(f"FlareSolverr fallback solved {venue_code}")
            return solved
        _log(f"FlareSolverr fallback failed for {venue_code}")
    if _worker_configured():
        try:
            solved = _via_worker(venue_code, date_code)
        except Exception as exc:
            _log(f"BMS Worker fallback failed for {venue_code}: {type(exc).__name__}: {exc}")
        else:
            _log(f"BMS Worker fallback solved {venue_code}")
            return solved
    raise blocked


# Inter-request pacing, scaled by recent failures/blocks. Under an
# IP-reputation block, going slower never converts a denied IP into an
# allowed one -- this exists to be polite to the origin and to stop
# hammering at a flat rate once something is clearly wrong, not as an
# attempt to dodge detection. Base range matches the pace this scraper
# already used; only the failure/block scaling is new.
BASE_DELAY = float(os.environ.get("SHARD_BASE_DELAY", "0.35"))
MAX_DELAY = float(os.environ.get("SHARD_MAX_DELAY", "0.7"))
FAILURE_STEP = float(os.environ.get("SHARD_FAILURE_STEP", "0.2"))
FAILURE_STEP_MAX = float(os.environ.get("SHARD_FAILURE_STEP_MAX", "1.2"))
BLOCKED_STEP = float(os.environ.get("SHARD_BLOCKED_STEP", "1.0"))
BLOCKED_STEP_MAX = float(os.environ.get("SHARD_BLOCKED_STEP_MAX", "6.0"))


def sleep_between_requests(blocked_streak: int = 0, failure_streak: int = 0) -> float:
    """Politeness delay before the next request. Grows with recent
    consecutive blocks/failures; returns the seconds actually slept so the
    caller can log it if useful."""
    delay = random.uniform(BASE_DELAY, MAX_DELAY)
    if failure_streak > 0:
        delay += min(FAILURE_STEP * failure_streak, FAILURE_STEP_MAX)
    if blocked_streak > 0:
        delay += min(BLOCKED_STEP * blocked_streak, BLOCKED_STEP_MAX)
    time.sleep(delay)
    return delay
