"""Proxy-pool parsing and sticky per-shard selection.

The BMS and District scrapers can spread their requests across a pool of
proxies (env: BMS_PROXY_POOL / DISTRICT_PROXY_POOL, with a shared PROXY_POOL
fallback checked second). Each shard pins ONE proxy for its whole run, chosen
deterministically from SHARD_ID, so the edge sees a single consistent client
IP per shard instead of a different one per request -- sticky sessions are
what make per-shard cookie/session persistence meaningful.

Pool format (env value): comma- or newline-separated proxy entries, e.g.
    "http://user:pass@proxy-a.example:8000, http://proxy-b.example:8000"
Bare "host:port" entries are accepted and normalised to http:// URLs;
other schemes (socks5://, https://) are kept as-is. Unset/empty pool ->
direct connection, exactly as before this option existed.
"""

import os
import re

_SPLIT_RE = re.compile(r"[,\n]")


def parse_proxy_pool(raw: str) -> list[str]:
    """Split a comma/newline-separated pool into normalised proxy URLs."""
    if not raw:
        return []
    out: list[str] = []
    for entry in _SPLIT_RE.split(raw):
        entry = entry.strip().strip("\"'")
        if not entry:
            continue
        if "://" not in entry:
            entry = f"http://{entry}"
        out.append(entry)
    return out


def select_sticky_proxy(pool: list[str], shard_id: int) -> str | None:
    """Deterministically pin one proxy for a shard's whole run (None = direct)."""
    if not pool:
        return None
    sid = max(int(shard_id), 1)
    return pool[(sid - 1) % len(pool)]


def describe_proxy(proxy: str | None) -> str:
    """Masked form for logs/status files: keep scheme+host+port, drop userinfo
    (pool entries may carry credentials, and status files land in artifacts)."""
    if not proxy:
        return ""
    if "://" not in proxy:
        proxy = f"http://{proxy}"
    scheme, _, rest = proxy.partition("://")
    if "@" in rest:
        _, _, hostpart = rest.rpartition("@")
        rest = hostpart
    return f"{scheme}://{rest}" if rest else f"{scheme}://"


def proxy_pool_for(env_names: tuple[str, ...] | list[str]) -> list[str]:
    """First non-empty pool found among the given env vars (callers pass their
    scraper-specific name plus the shared PROXY_POOL as fallback)."""
    for name in env_names:
        pool = parse_proxy_pool(os.environ.get(name, ""))
        if pool:
            return pool
    return []
