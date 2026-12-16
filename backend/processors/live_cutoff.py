"""Time-of-day cutoff for "live, today" bms_show_log aggregations.

For the CURRENT IST calendar day only, a session counts toward "live right
now" totals once its showtime is within LIVE_CUTOFF_HOURS from now (or has
already passed) — not only once the show has actually started. A show later
this afternoon already has real, largely-settled advance bookings; waiting
for it to physically begin just means the (hourly-scraped) figure lags behind
what's already been sold. This is a no-op for advance (tomorrow) data, where
every showtime is legitimately "not yet happened," and for archive/historical
dates, which are always fully in the past already.

The +LIVE_CUTOFF_HOURS window was chosen by comparing gross at several fixed
windows (showtime already passed / +2h / +3h / no cutoff at all) against an
external reference tracker for the same movies at the same moments — +3h
tracked the reference most consistently across the movies compared.

100% of production bms_show_log.time values are "HH:MM AM/PM" (confirmed via a
full-table query across 8M+ rows), so a Postgres-side to_timestamp cast is
safe here.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone

from sqlalchemy import Time, func

from backend.models import BmsShowLog

IST = timezone(timedelta(hours=5, minutes=30))
LIVE_CUTOFF_HOURS = 3


def today_ist() -> date:
    return datetime.now(IST).date()


def is_today_ist(show_date: date) -> bool:
    """True only for the current IST calendar day — never for tomorrow/advance
    or any past/historical date (cutoff must be a no-op in both those cases)."""
    return show_date == today_ist()


def live_cutoff_clause(time_column=BmsShowLog.time):
    """time_column (as time-of-day) <= (now + LIVE_CUTOFF_HOURS) IST.

    Defaults to BmsShowLog.time; pass DistrictShowLog.time to apply the same
    window to gap-fill rows (both columns share the "H:MM AM/PM" format).
    Caller must only add this when the row's own show_date is today (see
    is_today_ist) — this expression does not check show_date itself.
    """
    return cutoff_as_of_clause(datetime.now(IST), time_column)


def cutoff_as_of_clause(as_of: datetime, time_column=BmsShowLog.time):
    """time_column <= (as_of + LIVE_CUTOFF_HOURS) IST — for historical intraday replay.

    Same window as live_cutoff_clause(), but anchored to a past scrape timestamp
    instead of the current clock. Caller must only use when show_date is today.
    """
    if as_of.tzinfo is None:
        as_of_dt = as_of.replace(tzinfo=IST)
    else:
        as_of_dt = as_of.astimezone(IST)
    boundary_dt = as_of_dt + timedelta(hours=LIVE_CUTOFF_HOURS)
    if boundary_dt.date() > as_of_dt.date():
        boundary_t = time(23, 59, 59, 999999)
    else:
        boundary_t = boundary_dt.time()
    return func.to_timestamp(time_column, "HH12:MI AM").cast(Time) <= boundary_t
