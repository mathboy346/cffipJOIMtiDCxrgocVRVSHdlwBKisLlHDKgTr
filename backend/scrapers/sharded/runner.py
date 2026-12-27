"""Shared shard scrape loop.

Important: in CI we must keep stdout clean so workflows can capture the final
output path reliably. Human-readable summaries go to stderr.

Blocking policy (ported from bh's backend/scrapers/sharded/runner.py): a
BlockedError means this runner IP is denied at the edge. Retrying the same
venue from the same IP does not change the verdict, so blocked venues get at
most ONE limited recovery pass with a long cooldown, and a sustained block
aborts the shard early instead of burning through every recovery round.
TransientError / HardTimeoutError keep the full recovery budget.

Every shard also writes a small status file next to its rows (venues assigned /
missing, request count, whether the time budget was hit) so the combine job can
report how complete a cycle was instead of only seeing which row files exist.

Session policy: a shard keeps one session/cookie jar across its venues and
retry rounds (so the edge sees a consistent client); the identity is only
reset when a streak of consecutive BlockedErrors (BMS_BLOCK_RESET_STREAK,
default 3) justifies throwing the session away. A fresh Identity keeps the
same shard-derived UA/profile/proxy -- only the session and cookies are new.
"""

import json
import os
import random
import sys
import time
from datetime import datetime
from typing import Callable

from backend.scrapers import flaresolverr
from backend.scrapers.parser import dedupe_rows, parse_payload
from backend.scrapers.sharded import client
from backend.scrapers.sharded.client import BlockedError, HardTimeoutError, TransientError
from backend.scrapers.sharded.paths import IST, MAX_RECOVERY_ROUNDS, shard_id, status_path

# Consecutive BlockedErrors before the shard's session is reset. Transient /
# hard-timeout failures keep the session so its cookies persist across venues.
BLOCK_RESET_STREAK = int(os.environ.get("BMS_BLOCK_RESET_STREAK", "3"))

# Retry-policy tunables (env-overridable), mirroring bh's sharded runner.
# Defaults encode "be polite, stop when denied".
BLOCKED_MAX_RECOVERY_ROUNDS = int(os.environ.get("BLOCKED_MAX_RECOVERY_ROUNDS", "1"))
BLOCK_ABORT_STREAK = int(os.environ.get("BLOCK_ABORT_STREAK", "25"))
BLOCK_ABORT_FRACTION = float(os.environ.get("BLOCK_ABORT_FRACTION", "0.9"))
# Transient circuit breaker: after this many consecutive transient failures,
# pause instead of grinding on at the flat pace (bh's FAILURE_THRESHOLD).
TRANSIENT_ABORT_STREAK = int(os.environ.get("TRANSIENT_ABORT_STREAK", "5"))
TRANSIENT_COOLDOWN_SECONDS = float(os.environ.get("TRANSIENT_COOLDOWN_SECONDS", "30"))


def make_logger(log_file: str):
    echo_stdout = os.environ.get("SHARD_ECHO_LOGS", "") == "1"

    def log(msg: str) -> None:
        ts = datetime.now(IST).strftime("%H:%M:%S")
        line = f"[{ts}] {msg}"
        if echo_stdout:
            print(line, flush=True)
        with open(log_file, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    return log


def _time_budget_s() -> float:
    """Wall-clock budget for one shard run (SHARD_TIME_BUDGET_S, seconds; 0 or
    unset = unlimited). Set a little under the workflow's step timeout so a slow
    shard stops cleanly and still writes the rows it has, rather than being
    killed by the CI timeout and losing everything."""
    try:
        return float(os.environ.get("SHARD_TIME_BUDGET_S", "0"))
    except ValueError:
        return 0.0


def scrape_shard(
    venues: dict,
    date_code: str,
    log_file: str,
    row_filter: Callable[[list[dict], str, dict], list[dict]] | None = None,
) -> dict:
    """
    Scrape all venues in one shard dict (keyed by venue code).
    row_filter receives (rows, vcode, venue_meta) and returns rows to keep.

    Returns {rows, failed, attempts, elapsed_s, budget_hit, blocked, errored,
    aborted_early, cooldowns}: `failed` lists every venue that was never
    scraped successfully (failed all retries, or not reached because the time
    budget ran out or the shard aborted early on sustained blocks).
    """
    log = make_logger(log_file)
    client.set_log_fn(log)
    log(
        f"CONFIG http_client={client.http_client_name()} "
        f"proxy={client.selected_proxy_description() or 'direct'} "
        f"flaresolverr={'on' if flaresolverr.enabled() else 'off'} "
        f"shard={shard_id()}"
    )

    started = time.monotonic()
    budget = _time_budget_s()

    def out_of_time() -> bool:
        return budget > 0 and (time.monotonic() - started) > budget

    all_rows: list[dict] = []
    retry: set[str] = set()     # transient failures with recovery budget left
    blocked: set[str] = set()   # edge-denied (BlockedError)
    errored: set[str] = set()   # unexpected exceptions -- not retried as transient
    done: set[str] = set()
    attempts = 0
    budget_hit = False
    aborted_early = False
    blocked_streak = 0
    failure_streak = 0
    cooldowns = 0
    # Consecutive-block counter for session reset only. Kept separate from
    # blocked_streak (the early-abort counter) so a session reset does not
    # also reset the sustained-block abort threshold.
    session_block_streak = 0

    def note_block(vcode: str, exc: Exception) -> None:
        """Record an edge denial. Only a streak of consecutive blocks resets
        the shard's session; transient failures keep it (cookies persist)."""
        nonlocal session_block_streak
        session_block_streak += 1
        if session_block_streak >= BLOCK_RESET_STREAK:
            client.reset_identity()
            session_block_streak = 0
            log(f"BLOCKED {vcode} | {exc} | block streak >= {BLOCK_RESET_STREAK} -> identity reset")

    def enrich(rows: list[dict], vcode: str) -> list[dict]:
        meta = venues[vcode]
        out = []
        for r in rows:
            r = dict(r)
            r["city"] = meta.get("City", "Unknown")
            r["state"] = meta.get("State", "Unknown")
            r["source"] = "BMS"
            r["date"] = date_code
            out.append(r)
        return out

    def process_venue(vcode: str) -> None:
        raw = client.fetch_api_raw(vcode, date_code)
        rows = parse_payload(raw, date_code)
        if row_filter:
            rows = row_filter(rows, vcode, venues[vcode])
        else:
            rows = enrich(rows, vcode)
        all_rows.extend(rows)

    for i, vcode in enumerate(venues, 1):
        if out_of_time():
            budget_hit = True
            log(
                f"TIME BUDGET ({int(budget)}s) HIT at venue {i}/{len(venues)} — "
                "stopping; the remaining venues are left for the next cycle"
            )
            break
        log(f"[{i}/{len(venues)}] {vcode}")
        attempts += 1
        try:
            process_venue(vcode)
            done.add(vcode)
            blocked_streak = 0
            failure_streak = 0
            session_block_streak = 0
        except BlockedError as e:
            # Edge deny for THIS runner IP. Record, cool down, do not hammer:
            # same IP => same verdict, so extra passes only add denied load.
            blocked.add(vcode)
            blocked_streak += 1
            note_block(vcode, e)
            # Sustained deny => this IP is burned for the run. Stop early so we
            # don't waste origin load and runner minutes pretending otherwise.
            # Partial output + the status file is the honest result.
            if blocked_streak >= BLOCK_ABORT_STREAK and (
                len(blocked) / max(i, 1)
            ) >= BLOCK_ABORT_FRACTION:
                log(
                    f"EARLY ABORT | {len(blocked)}/{i} blocked "
                    f"(streak={blocked_streak}) — runner IP denied, stopping shard"
                )
                aborted_early = True
                break
        except (TransientError, HardTimeoutError) as e:
            retry.add(vcode)
            blocked_streak = 0
            failure_streak += 1
            log(f"FAIL {vcode} | {type(e).__name__}: {str(e)[:80]}")
            # Circuit breaker: pause instead of hammering a struggling origin.
            if failure_streak >= TRANSIENT_ABORT_STREAK:
                cooldowns += 1
                log(
                    f"COOLDOWN | {failure_streak} consecutive transient failures "
                    f"— sleeping {TRANSIENT_COOLDOWN_SECONDS:.0f}s"
                )
                time.sleep(TRANSIENT_COOLDOWN_SECONDS)
                failure_streak = 0
        except Exception as e:
            # A bug, not the network: client.fetch_api_raw normalizes transport
            # and JSON failures into TransientError, so anything landing here is
            # unexpected. Count it separately instead of retrying it as
            # transient -- retrying masks real defects and blames coverage on
            # the network.
            errored.add(vcode)
            blocked_streak = 0
            failure_streak = 0
            log(f"ERROR {vcode} | {type(e).__name__}: {e}")
        # Failure/block-scaled pacing (client.py) instead of the old flat sleep.
        client.sleep_between_requests(blocked_streak, failure_streak)

    # Transient failures: full recovery budget, classified the same way.
    for attempt in range(1, MAX_RECOVERY_ROUNDS + 1):
        if not retry or budget_hit:
            break

        log(f"RETRY ROUND {attempt} | Remaining transient: {len(retry)}")
        current_retry = list(retry)
        retry.clear()

        for idx, vcode in enumerate(current_retry):
            if out_of_time():
                budget_hit = True
                retry.update(current_retry[idx:])
                log(f"TIME BUDGET ({int(budget)}s) HIT during retry round {attempt} — stopping")
                break
            log(f"[RETRY-{attempt}] {vcode}")
            attempts += 1
            try:
                process_venue(vcode)
                done.add(vcode)
            except BlockedError as e:
                blocked.add(vcode)
                note_block(vcode, e)
                log(f"RETRY BLOCKED {vcode} | {e}")
            except (TransientError, HardTimeoutError) as e:
                retry.add(vcode)
                log(f"RETRY FAIL {vcode} | {type(e).__name__}: {str(e)[:80]}")
            except Exception as e:
                errored.add(vcode)
                log(f"RETRY ERROR {vcode} | {type(e).__name__}: {e}")
            client.sleep_between_requests()

    # Blocked venues: limited recovery only (default ONE pass) with a long
    # cooldown first. Rationale: same runner IP => same verdict. Extra passes
    # never flip a 403 to a 200; they only multiply denied load.
    # BLOCKED_MAX_RECOVERY_ROUNDS=0 disables the blocked pass entirely.
    for blocked_round in range(max(BLOCKED_MAX_RECOVERY_ROUNDS, 0)):
        if not blocked or budget_hit or aborted_early:
            break
        log(
            f"BLOCKED RECOVERY (pass {blocked_round + 1}/"
            f"{BLOCKED_MAX_RECOVERY_ROUNDS}) | Remaining: {len(blocked)}"
        )
        time.sleep(random.uniform(15.0, 30.0))
        still_blocked: set[str] = set()
        blocked_sorted = sorted(blocked)
        for idx, vcode in enumerate(blocked_sorted):
            if out_of_time():
                budget_hit = True
                still_blocked.update(blocked_sorted[idx:])
                log(f"TIME BUDGET ({int(budget)}s) HIT during blocked recovery — stopping")
                break
            log(f"[BLOCKED-RETRY] {vcode}")
            attempts += 1
            try:
                process_venue(vcode)
                done.add(vcode)
            except BlockedError as e:
                still_blocked.add(vcode)
                log(f"BLOCKED RETRY FAIL {vcode} | {e}")
            except (TransientError, HardTimeoutError) as e:
                retry.add(vcode)
                log(f"BLOCKED RETRY TRANSIENT {vcode} | {type(e).__name__}")
            except Exception as e:
                errored.add(vcode)
                log(f"BLOCKED RETRY ERROR {vcode} | {type(e).__name__}: {e}")
            client.sleep_between_requests()
        blocked = still_blocked

    failed = [c for c in venues if c not in done]
    if failed:
        log(f"FINAL FAILED VENUES: {len(failed)}")
    if blocked:
        log(f"FINAL BLOCKED VENUES: {len(blocked)} (edge-deny, not retried further)")
    if errored:
        log(f"ERRORED VENUES (unexpected exceptions, not retried): {len(errored)}")

    log("Deduping shows")
    return {
        "rows": dedupe_rows(all_rows),
        "failed": failed,
        "attempts": attempts,
        "elapsed_s": round(time.monotonic() - started, 1),
        "budget_hit": budget_hit,
        "blocked": sorted(blocked),
        "errored": sorted(errored),
        "aborted_early": aborted_early,
        "cooldowns": cooldowns,
    }


def save_detailed(path: str, rows: list[dict]) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, ensure_ascii=False)


def finish_shard(
    mode: str,
    sid: int,
    day_offset: int,
    date_code: str,
    venues: dict,
    result: dict,
    detailed_out: str,
) -> None:
    """Write the shard's rows and status file, and print a one-line summary
    (stderr, so stdout stays reserved for the output path)."""
    rows = result["rows"]
    save_detailed(detailed_out, rows)

    status = {
        "mode": mode,
        "shard": sid,
        "day_offset": day_offset,
        "date": date_code,
        "assigned": len(venues),
        "failed": result["failed"],
        "rows": len(rows),
        "attempts": result["attempts"],
        "elapsed_s": result["elapsed_s"],
        "budget_hit": result["budget_hit"],
        "blocked": result.get("blocked", []),
        "errored": result.get("errored", []),
        "aborted_early": result.get("aborted_early", False),
        # Masked (credentials stripped) so the status file stays safe to keep
        # in artifacts; empty string = direct connection.
        "proxy": client.selected_proxy_description(),
    }
    with open(status_path(mode, date_code, sid), "w", encoding="utf-8") as f:
        json.dump(status, f, separators=(",", ":"))

    ok = len(venues) - len(result["failed"])
    extra = ""
    if result.get("aborted_early"):
        extra += ", aborted early (sustained blocks)"
    if result.get("blocked"):
        extra += f", blocked={len(result['blocked'])}"
    print(
        f"SHARD {sid} ({mode}, day+{day_offset}): {ok}/{len(venues)} venues scraped, "
        f"{len(rows)} shows, {len(result['failed'])} missing, {result['attempts']} requests, "
        f"{result['elapsed_s']}s" + (", time budget hit" if result["budget_hit"] else "")
        + extra,
        file=sys.stderr,
        flush=True,
    )
