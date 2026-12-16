"""Cumulative "today so far" / "tomorrow so far" totals from bms_show_log.

current_daily/current_advance/daily_city/daily_chain/advance_city/advance_chain are
fully REPLACED on every scrape cycle with only that cycle's rows (see
backend/ingest.py:ingest_rows — upsert keyed by variant_key alone, or
(variant_key, date_for, city|chain)), so they only ever reflect the most recent
scrape's live window, not the true cumulative total for the day.

bms_show_log accumulates every session seen for a show_date via
`ON CONFLICT (show_date, session_key) DO UPDATE` (backend/scrapers/bms_daily.py), so
it never loses a show once seen. These helpers compute cumulative totals straight
from bms_show_log, at whatever grain is needed (ungrouped / per variant / per city /
per chain), for use wherever a "today, live" figure is displayed.
"""

from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import date

from sqlalchemy import and_, case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from backend.models import BmsShowLog, MovieVariant
from backend.money import to_cr
from backend.processors.live_cutoff import is_today_ist, live_cutoff_clause, today_ist
from backend.processors.nett import estimate_nett_cr
from backend.processors.normalizer import state_to_region
from backend.processors.pic import apply_block_rate, detect_pic_chain
from backend.schemas import ChainBreakdown, CityBreakdown


@dataclass
class LiveTotals:
    shows: int = 0
    gross: float = 0.0
    gross_cr: float = 0.0
    sold: int = 0
    total_seats: int = 0
    venues: int = 0
    cities: int = 0
    fastfilling: int = 0
    housefull: int = 0
    occupancy: float = 0.0
    nett_cr_est: float = 0.0
    avg_ticket_price: float = 0.0
    shows_per_venue: float = 0.0


@dataclass
class CityLiveTotals(LiveTotals):
    city: str = ""
    state: str = ""
    region: str = ""


@dataclass
class ChainLiveTotals(LiveTotals):
    chain: str = ""
    is_pic: bool = False
    sold_adj: int = 0
    gross_adj: float = 0.0


def _zero_totals() -> LiveTotals:
    return LiveTotals()


def _finalize(row) -> dict:
    """Row -> LiveTotals field kwargs, matching aggregator.py's per-day-total math exactly."""
    gross = float(row.gross or 0)
    sold = int(row.sold or 0)
    total_seats = int(row.total_seats or 0)
    venues = int(row.venues or 0)
    shows = int(row.shows or 0)
    cities = int(getattr(row, "cities", 0) or 0)
    occupancy = round((sold / total_seats) * 100, 2) if total_seats > 0 else 0.0
    return dict(
        shows=shows,
        gross=gross,
        gross_cr=to_cr(gross),
        sold=sold,
        total_seats=total_seats,
        venues=venues,
        cities=cities,
        fastfilling=int(row.fastfilling or 0),
        housefull=int(row.housefull or 0),
        occupancy=occupancy,
        nett_cr_est=estimate_nett_cr(gross, shows),
        avg_ticket_price=round(gross / sold, 2) if sold else 0.0,
        shows_per_venue=round(shows / venues, 2) if venues else 0.0,
    )


def _agg_columns() -> list:
    """Shared SELECT list for every grain. FF/HF are per-session thresholds (matches
    backend/processors/aggregator.py:21-23: 50<=occ<98 fastfilling, occ>=98 housefull),
    counted then summed — not derived from the aggregate ratio."""
    occ = BmsShowLog.occupancy
    return [
        func.count(BmsShowLog.session_key).label("shows"),
        func.coalesce(func.sum(BmsShowLog.gross), 0.0).label("gross"),
        func.coalesce(func.sum(BmsShowLog.sold), 0).label("sold"),
        func.coalesce(func.sum(BmsShowLog.total_seats), 0).label("total_seats"),
        func.count(func.distinct(BmsShowLog.venue)).label("venues"),
        func.count(func.distinct(BmsShowLog.city)).label("cities"),
        func.coalesce(
            func.sum(case((and_(occ >= 50, occ < 98), 1), else_=0)), 0
        ).label("fastfilling"),
        func.coalesce(func.sum(case((occ >= 98, 1), else_=0)), 0).label("housefull"),
    ]


def _base_filters(
    variant_keys: list[str] | None,
    show_date: date,
    *,
    city: str | None = None,
    chain: str | None = None,
    state: str | None = None,
) -> list:
    filters = [BmsShowLog.show_date == show_date]
    if is_today_ist(show_date):
        filters.append(live_cutoff_clause())
    if variant_keys is not None:
        filters.append(BmsShowLog.variant_key.in_(variant_keys))
    if city is not None:
        filters.append(BmsShowLog.city == city)
    if chain is not None:
        filters.append(BmsShowLog.chain == chain)
    if state is not None:
        filters.append(BmsShowLog.state == state)
    return filters


def _empty_scope(variant_keys: list[str] | None) -> bool:
    """variant_keys=None means 'no filter' (all variants); [] means 'nothing matches'."""
    return variant_keys is not None and len(variant_keys) == 0


async def fetch_live_totals(
    db: AsyncSession,
    variant_keys: list[str] | None,
    show_date: date,
    *,
    city: str | None = None,
    chain: str | None = None,
    state: str | None = None,
    lang_group: str | None = None,
) -> LiveTotals:
    """Single cumulative total across variant_keys (and optional city/chain/state scope)
    for show_date. variant_keys=None means no variant filter (all variants)."""
    if _empty_scope(variant_keys):
        return _zero_totals()

    filters = _base_filters(variant_keys, show_date, city=city, chain=chain, state=state)
    q = select(*_agg_columns())
    if lang_group and lang_group != "all":
        q = q.join(MovieVariant, BmsShowLog.variant_key == MovieVariant.variant_key)
        filters.append(MovieVariant.lang_group == lang_group)
    q = q.where(*filters)
    row = (await db.execute(q)).one()
    return LiveTotals(**_finalize(row))


async def fetch_live_totals_by_variant(
    db: AsyncSession,
    variant_keys: list[str] | None,
    show_date: date,
    *,
    lang_group: str | None = None,
    city: str | None = None,
    chain: str | None = None,
    state: str | None = None,
) -> dict[str, LiveTotals]:
    """GROUP BY variant_key. variant_keys=None means every variant active that date
    (used by the home-page-wide case) — still a single query, not N+1."""
    if _empty_scope(variant_keys):
        return {}

    filters = _base_filters(variant_keys, show_date, city=city, chain=chain, state=state)
    q = select(BmsShowLog.variant_key, *_agg_columns())
    if lang_group and lang_group != "all":
        q = q.join(MovieVariant, BmsShowLog.variant_key == MovieVariant.variant_key)
        filters.append(MovieVariant.lang_group == lang_group)
    q = q.where(*filters).group_by(BmsShowLog.variant_key)
    rows = (await db.execute(q)).all()
    return {r.variant_key: LiveTotals(**_finalize(r)) for r in rows if r.variant_key}


async def fetch_live_totals_by_date(
    db: AsyncSession,
    variant_keys: list[str] | None,
    start: date,
    end: date,
) -> dict[date, LiveTotals]:
    """GROUP BY show_date across [start, end] — cumulative bms_show_log totals per
    day. The live cutoff is gated per-row (mirrors movies.py's day_wise_q) so only
    today's bucket, if it falls in range, applies it — every other date is a no-op.

    Use this instead of sum_latest_history_by_date for DAILY (non-advance) trend
    series: daily_history's last snapshot per day undercounts by up to ~18x (see
    commit 91e3c9b), the same bug this module already fixes for headline totals.
    """
    if _empty_scope(variant_keys) or start > end:
        return {}

    today_cutoff_ok = case(
        (BmsShowLog.show_date == today_ist(), live_cutoff_clause()),
        else_=True,
    )
    filters = [BmsShowLog.show_date >= start, BmsShowLog.show_date <= end, today_cutoff_ok]
    if variant_keys is not None:
        filters.append(BmsShowLog.variant_key.in_(variant_keys))
    q = (
        select(BmsShowLog.show_date, *_agg_columns())
        .where(*filters)
        .group_by(BmsShowLog.show_date)
    )
    rows = (await db.execute(q)).all()
    return {r.show_date: LiveTotals(**_finalize(r)) for r in rows}


async def fetch_live_totals_by_hour(
    db: AsyncSession,
    variant_keys: list[str] | None,
    show_date: date,
) -> dict[int, LiveTotals]:
    """GROUP BY each session's own hour-of-day, parsed from BmsShowLog.time (format
    confirmed table-wide as "HH:MM AM/PM" — see live_cutoff.py's docstring).

    For reconstructing a genuine intraday curve for a SETTLED day straight from
    each session's real showtime — independent of daily_history's snapshot
    cadence and bms_show_log.first_seen_at, both scraper-observation artifacts
    that only make sense for a live-scraped day. A day populated by the one-time
    historical backfill (backend/scripts/backfill_historical.py) gets exactly one
    daily_history row (fixed snapshot_at of 23:55) and every one of its
    bms_show_log rows gets the SAME first_seen_at (whenever the backfill script
    itself ran, long after the historical show_date) — so first_seen_at-gated
    "as of" replay (fetch_show_log_totals_as_of) can never find any row "known"
    by that one snapshot time and returns zero for every backfilled day. Each
    row's own `time` has no such issue: it's the session's real showtime,
    populated identically for backfilled and live-scraped data alike.

    Caller must only use this for a genuinely settled day (never today) — there
    is no live-cutoff gating here, so a same-day call would leak not-yet-elapsed
    showtimes into the total.
    """
    if _empty_scope(variant_keys):
        return {}
    hour_expr = func.extract("hour", func.to_timestamp(BmsShowLog.time, "HH12:MI AM"))
    filters = [BmsShowLog.show_date == show_date]
    if variant_keys is not None:
        filters.append(BmsShowLog.variant_key.in_(variant_keys))
    q = (
        select(hour_expr.label("hour"), *_agg_columns())
        .where(*filters)
        .group_by(hour_expr)
        .order_by(hour_expr)
    )
    rows = (await db.execute(q)).all()
    return {int(r.hour): LiveTotals(**_finalize(r)) for r in rows if r.hour is not None}


async def fetch_live_totals_by_city(
    db: AsyncSession,
    variant_keys: list[str] | None,
    show_date: date,
    *,
    lang_group: str | None = None,
) -> dict[str, CityLiveTotals]:
    """GROUP BY city, across all matching variant_keys — this is the merge-across-
    variants step (SQL GROUP BY does it natively, no Python roll-up needed)."""
    if _empty_scope(variant_keys):
        return {}

    filters = _base_filters(variant_keys, show_date)
    needs_lang_join = bool(lang_group and lang_group != "all")
    if needs_lang_join:
        filters.append(MovieVariant.lang_group == lang_group)

    q = select(BmsShowLog.city, *_agg_columns())
    if needs_lang_join:
        q = q.join(MovieVariant, BmsShowLog.variant_key == MovieVariant.variant_key)
    q = q.where(*filters).group_by(BmsShowLog.city)
    rows = (await db.execute(q)).all()

    # Dominant state per city by summed gross — mirrors aggregator.py's `_state_gross`
    # tie-break (a city name can in principle map to >1 state across scraped rows).
    state_q = select(
        BmsShowLog.city, BmsShowLog.state, func.sum(BmsShowLog.gross).label("g")
    )
    if needs_lang_join:
        state_q = state_q.join(MovieVariant, BmsShowLog.variant_key == MovieVariant.variant_key)
    state_q = state_q.where(*filters).group_by(BmsShowLog.city, BmsShowLog.state)
    state_rows = (await db.execute(state_q)).all()
    dominant_state: dict[str, tuple[str, float]] = {}
    for sr in state_rows:
        if not sr.city:
            continue
        g = float(sr.g or 0)
        cur = dominant_state.get(sr.city)
        if cur is None or g > cur[1]:
            dominant_state[sr.city] = (sr.state or "", g)

    out: dict[str, CityLiveTotals] = {}
    for r in rows:
        if not r.city:
            continue
        state = dominant_state.get(r.city, ("", 0.0))[0]
        out[r.city] = CityLiveTotals(
            city=r.city,
            state=state,
            region=state_to_region(state) if state else "Other",
            **_finalize(r),
        )
    return out


async def fetch_live_totals_by_chain(
    db: AsyncSession,
    variant_keys: list[str] | None,
    show_date: date,
    *,
    lang_group: str | None = None,
) -> dict[str, ChainLiveTotals]:
    """GROUP BY chain, across all matching variant_keys. Applies PIC block-rate
    adjustment exactly as aggregator.py:100-103 / rollup_chain_breakdown_rows do."""
    if _empty_scope(variant_keys):
        return {}

    filters = _base_filters(variant_keys, show_date)
    needs_lang_join = bool(lang_group and lang_group != "all")
    if needs_lang_join:
        filters.append(MovieVariant.lang_group == lang_group)

    q = select(BmsShowLog.chain, *_agg_columns())
    if needs_lang_join:
        q = q.join(MovieVariant, BmsShowLog.variant_key == MovieVariant.variant_key)
    q = q.where(*filters).group_by(BmsShowLog.chain)
    rows = (await db.execute(q)).all()

    out: dict[str, ChainLiveTotals] = {}
    for r in rows:
        if not r.chain:
            continue
        kwargs = _finalize(r)
        pic = detect_pic_chain(r.chain)
        if pic:
            sold_adj, gross_adj = apply_block_rate(pic, kwargs["sold"], kwargs["gross"], kwargs["total_seats"])
        else:
            sold_adj, gross_adj = kwargs["sold"], round(kwargs["gross"], 2)
        out[r.chain] = ChainLiveTotals(
            chain=r.chain,
            is_pic=bool(pic),
            sold_adj=sold_adj,
            gross_adj=gross_adj,
            **kwargs,
        )
    return out


def cities_to_breakdown(city_totals: dict[str, CityLiveTotals]) -> list[CityBreakdown]:
    """Convert a fetch_live_totals_by_city() result into schema rows, gross-desc."""
    return [
        CityBreakdown(
            city=c.city, state=c.state, region=c.region or "Other",
            venues=c.venues, shows=c.shows, gross=c.gross, sold=c.sold,
            totalSeats=c.total_seats, fastfilling=c.fastfilling, housefull=c.housefull,
            occupancy=c.occupancy,
        )
        for c in sorted(city_totals.values(), key=lambda x: x.gross, reverse=True)
    ]


async def fetch_live_rows(
    db: AsyncSession,
    variant_keys: list[str] | None,
    show_date: date,
    *,
    city: str | None = None,
    chain: str | None = None,
    state: str | None = None,
) -> list[BmsShowLog]:
    """Raw bms_show_log rows for a scope. Use this (once) instead of calling
    fetch_live_totals*() multiple times for the same scope — each of those issues
    its own table scan, so fetching once and deriving every view from the same rows
    (via totals_from_rows/city_totals_from_rows/chain_totals_from_rows below, plus
    period_occupancy.py's compute_period_occupancy/period_map_by_*) avoids redundant
    scans of a large, continuously-growing table."""
    if _empty_scope(variant_keys):
        return []
    filters = _base_filters(variant_keys, show_date, city=city, chain=chain, state=state)
    q = select(BmsShowLog).where(*filters)
    return list((await db.execute(q)).scalars().all())


def totals_from_rows(rows: list[BmsShowLog]) -> LiveTotals:
    """In-memory equivalent of fetch_live_totals(), for a pre-fetched row set."""
    if not rows:
        return _zero_totals()
    shows = len(rows)
    gross = sum(float(r.gross or 0) for r in rows)
    sold = sum(int(r.sold or 0) for r in rows)
    total_seats = sum(int(r.total_seats or 0) for r in rows)
    venues = len({r.venue for r in rows if r.venue})
    cities = len({r.city for r in rows if r.city})
    fastfilling = sum(1 for r in rows if r.occupancy is not None and 50 <= r.occupancy < 98)
    housefull = sum(1 for r in rows if r.occupancy is not None and r.occupancy >= 98)
    occupancy = round((sold / total_seats) * 100, 2) if total_seats > 0 else 0.0
    return LiveTotals(
        shows=shows,
        gross=gross,
        gross_cr=to_cr(gross),
        sold=sold,
        total_seats=total_seats,
        venues=venues,
        cities=cities,
        fastfilling=fastfilling,
        housefull=housefull,
        occupancy=occupancy,
        nett_cr_est=estimate_nett_cr(gross, shows),
        avg_ticket_price=round(gross / sold, 2) if sold else 0.0,
        shows_per_venue=round(shows / venues, 2) if venues else 0.0,
    )


def city_totals_from_rows(rows: list[BmsShowLog]) -> dict[str, CityLiveTotals]:
    """In-memory equivalent of fetch_live_totals_by_city(), for a pre-fetched row set."""
    by_city: dict[str, list] = {}
    for r in rows:
        if not r.city:
            continue
        by_city.setdefault(r.city, []).append(r)

    base_fields = [f.name for f in fields(LiveTotals)]
    out: dict[str, CityLiveTotals] = {}
    for city, crows in by_city.items():
        state_gross: dict[str, float] = {}
        for r in crows:
            s = r.state or ""
            state_gross[s] = state_gross.get(s, 0.0) + float(r.gross or 0)
        dominant_state = max(state_gross, key=state_gross.get) if state_gross else ""
        t = totals_from_rows(crows)
        out[city] = CityLiveTotals(
            city=city,
            state=dominant_state,
            region=state_to_region(dominant_state) if dominant_state else "Other",
            **{name: getattr(t, name) for name in base_fields},
        )
    return out


def chain_totals_from_rows(rows: list[BmsShowLog]) -> dict[str, ChainLiveTotals]:
    """In-memory equivalent of fetch_live_totals_by_chain(), for a pre-fetched row set."""
    by_chain: dict[str, list] = {}
    for r in rows:
        if not r.chain:
            continue
        by_chain.setdefault(r.chain, []).append(r)

    base_fields = [f.name for f in fields(LiveTotals)]
    out: dict[str, ChainLiveTotals] = {}
    for chain, crows in by_chain.items():
        t = totals_from_rows(crows)
        pic = detect_pic_chain(chain)
        if pic:
            sold_adj, gross_adj = apply_block_rate(pic, t.sold, t.gross, t.total_seats)
        else:
            sold_adj, gross_adj = t.sold, round(t.gross, 2)
        out[chain] = ChainLiveTotals(
            chain=chain,
            is_pic=bool(pic),
            sold_adj=sold_adj,
            gross_adj=gross_adj,
            **{name: getattr(t, name) for name in base_fields},
        )
    return out


def chains_to_breakdown(chain_totals: dict[str, ChainLiveTotals]) -> list[ChainBreakdown]:
    """Convert a fetch_live_totals_by_chain() result into schema rows, gross-desc."""
    return [
        ChainBreakdown(
            chain=c.chain, venues=c.venues, shows=c.shows, gross=c.gross, sold=c.sold,
            totalSeats=c.total_seats, fastfilling=c.fastfilling, housefull=c.housefull,
            occupancy=c.occupancy, is_pic=c.is_pic, sold_adj=c.sold_adj, gross_adj=c.gross_adj,
        )
        for c in sorted(chain_totals.values(), key=lambda x: x.gross, reverse=True)
    ]
