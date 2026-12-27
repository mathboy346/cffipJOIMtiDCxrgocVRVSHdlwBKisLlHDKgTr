"""Optional FlareSolverr fallback for challenge/blocked responses.

When FLARESOLVERR_URL is set (e.g. "http://flaresolverr:8191"), a blocked or
challenged fetch is retried through a FlareSolverr instance's API
(cmd=request.get) and its solved HTML/JSON is handed back to the existing
parsers. Unset/empty -> every function here is a no-op (returns None / False)
and callers behave exactly as before; nothing requires FlareSolverr to exist.

FlareSolverr also keeps cookies per named "session", so callers pass a stable
session name derived from SHARD_ID (e.g. "shard-3-bms") and its challenge
cookies persist across that shard's run.
"""

import json
import os

import requests

DEFAULT_MAX_TIMEOUT_MS = 45_000
# HTTP timeout for the POST to FlareSolverr itself; it may spend most of
# maxTimeout solving the challenge, so leave headroom on top of that.
HTTP_TIMEOUT_S = 60


def enabled() -> bool:
    """True when FLARESOLVERR_URL is set to a non-empty value."""
    return bool(os.environ.get("FLARESOLVERR_URL", "").strip())


def endpoint_url() -> str:
    """The FlareSolverr API endpoint. Appends /v1 when the env value is a bare
    host root (FlareSolverr serves its API under /v1); a value that already
    ends in /v1 is used as-is."""
    base = os.environ.get("FLARESOLVERR_URL", "").strip().rstrip("/")
    if not base.endswith("/v1"):
        base = f"{base}/v1"
    return base


def build_request(url: str, session: str, max_timeout_ms: int = DEFAULT_MAX_TIMEOUT_MS) -> dict:
    """The JSON body POSTed to FlareSolverr (separate from the transport so the
    request shape is unit-testable without a network)."""
    return {
        "cmd": "request.get",
        "url": url,
        "maxTimeout": max_timeout_ms,
        "session": session,
    }


def fetch_response(url: str, session: str) -> dict | None:
    """POST one request.get to FlareSolverr; returns its JSON response dict
    (status/message/solution) or None on any failure."""
    try:
        r = requests.post(
            endpoint_url(), json=build_request(url, session), timeout=HTTP_TIMEOUT_S
        )
        r.raise_for_status()
        data = r.json()
    except Exception:
        return None
    if not isinstance(data, dict) or data.get("status") != "ok":
        return None
    return data


def _solution(data: dict) -> dict | None:
    sol = data.get("solution")
    return sol if isinstance(sol, dict) else None


def fetch_html(url: str, session: str) -> str | None:
    """Solved page HTML via FlareSolverr, or None when it is disabled/fails."""
    if not enabled():
        return None
    data = fetch_response(url, session)
    if data is None:
        return None
    sol = _solution(data)
    html = sol.get("html") if sol else None
    return html if isinstance(html, str) and html else None


def fetch_json(url: str, session: str) -> dict | None:
    """Solved page parsed as a JSON object (BMS's API returns JSON), or None."""
    html = fetch_html(url, session)
    if html is None:
        return None
    try:
        data = json.loads(html)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None
