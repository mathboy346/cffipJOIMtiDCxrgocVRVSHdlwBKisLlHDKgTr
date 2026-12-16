from datetime import date, datetime
from typing import Optional
from pydantic import BaseModel


class CityBreakdown(BaseModel):
    city: str
    state: str
    region: str
    venues: int
    shows: int
    gross: float
    sold: int
    totalSeats: int
    fastfilling: int
    housefull: int
    occupancy: float
    periods: list["PeriodOccupancy"] = []


class ChainBreakdown(BaseModel):
    chain: str
    venues: int
    shows: int
    gross: float
    sold: int
    totalSeats: int
    fastfilling: int
    housefull: int
    occupancy: float
    is_pic: bool
    sold_adj: int
    gross_adj: float
    periods: list["PeriodOccupancy"] = []


class PeriodOccupancy(BaseModel):
    period: str
    label: str
    time_range: str
    shows: int
    sold: int
    gross_cr: float
    occupancy: float


class MovieSummary(BaseModel):
    slug: str
    canonical_name: str
    variant_key: str
    language: str
    lang_group: str
    format: str
    shows: int
    gross_cr: float
    sold: int
    total_seats: int
    venues: int
    cities: int
    fastfilling: int
    housefull: int
    occupancy: float
    nett_cr_est: float
    avg_ticket_price: float
    shows_per_venue: float
    # India Estimator correction (see backend/processors/estimator.py) — this
    # variant's share of its movie's estimated true India total, allocated
    # proportional to gross_cr so summing across a movie's variants (e.g. when
    # the frontend combines language/format variants into one row) reconstructs
    # the correct movie-level estimate. None where the estimate doesn't apply
    # (e.g. Advance/booking rows, which aren't a "gross so far" figure).
    india_est_cr: Optional[float] = None
    fetched_at: Optional[datetime] = None


class MovieDetail(BaseModel):
    slug: str
    canonical_name: str
    variant_key: str
    language: str
    lang_group: str
    format: str
    shows: int
    gross_cr: float
    sold: int
    total_seats: int
    venues: int
    cities: int
    fastfilling: int
    housefull: int
    occupancy: float
    nett_cr_est: float
    avg_ticket_price: float
    shows_per_venue: float
    city_breakdown: list[CityBreakdown]
    chain_breakdown: list[ChainBreakdown]
    period_occupancy: list[PeriodOccupancy] = []
    fetched_at: Optional[datetime] = None


class HistoryPoint(BaseModel):
    snapshot_at: datetime
    shows: int
    gross: float
    sold: int
    total_seats: int
    occupancy: float
    nett_cr_est: float
    show_date: Optional[date] = None


class HistoryDayPoint(BaseModel):
    date_for: date
    gross: float
    sold: int
    occupancy: float


class DayWisePoint(BaseModel):
    show_date: date
    bms_gross_cr: float
    india_est_cr: float
    shows: int
    sold: int
    avg_occupancy: float
    venues: int


class PageTotals(BaseModel):
    gross_cr: float
    sold: int
    shows: int
    venues: int
    movies: int


class AdvancePageResponse(BaseModel):
    date_for: date
    last_updated: Optional[datetime]
    movies: list[MovieSummary]
    totals: PageTotals


class BoxOfficePageResponse(BaseModel):
    date_for: date
    last_updated: Optional[datetime]
    movies: list[MovieSummary]
    totals: PageTotals


class PicChainStats(BaseModel):
    chain: str
    shows: int
    gross_cr: float
    gross_adj_cr: float
    nett_cr_est: float
    sold: int
    sold_adj: int
    avg_ticket_price: float
    venues: int
    occupancy: float


class PicMovieRow(BaseModel):
    slug: str
    canonical_name: str
    variant_key: str
    pvr: Optional[PicChainStats] = None
    inox: Optional[PicChainStats] = None
    cinepolis: Optional[PicChainStats] = None
    pvr_inox: Optional[PicChainStats] = None
    total: PicChainStats
    total_pic_gross_cr: float


class PicPageResponse(BaseModel):
    date_for: date
    last_updated: Optional[datetime]
    chains: dict[str, PicChainStats]
    movies: list[PicMovieRow]


class MoviePageVariant(BaseModel):
    variant_key: str
    language: str
    lang_group: str
    format: str
    advance: Optional[MovieDetail] = None
    daily: Optional[MovieDetail] = None


class MoviePageResponse(BaseModel):
    slug: str
    canonical_name: str
    release_date: Optional[date] = None
    as_of: Optional[date] = None
    is_live: bool = True
    current_advance: Optional[MovieDetail] = None
    current_daily: Optional[MovieDetail] = None
    bms_daily_gross_cr: float
    india_est_cr: float
    nett_cr_est: float
    day_of_release: Optional[int] = None
    daily_collection_history: list[DayWisePoint]
    advance_history_today: list[HistoryPoint]
    daily_history_today: list[HistoryPoint]
    daily_history_series: list[HistoryDayPoint] = []
    advance_history_series: list[HistoryDayPoint] = []
    daily_gross_hourly_series: list[HistoryPoint] = []
    variant_comparisons: list[MoviePageVariant]


class SystemStatus(BaseModel):
    advance_fetched_at: Optional[datetime] = None
    daily_fetched_at: Optional[datetime] = None
    venue_count: int = 0
    show_log_today: int = 0


# ── Entity pages (city / chain / state) ─────────────────────────────────────

class EntityIndexItem(BaseModel):
    slug: str
    name: str
    state: Optional[str] = None
    region: Optional[str] = None
    is_pic: bool = False
    gross: float = 0
    sold: int = 0
    shows: int = 0
    venues: int = 0
    occupancy: float = 0
    share_pct: Optional[float] = None


class EntityTotals(BaseModel):
    gross: float = 0
    sold: int = 0
    shows: int = 0
    venues: int = 0
    cities: int = 0
    total_seats: int = 0
    fastfilling: int = 0
    housefull: int = 0
    occupancy: float = 0
    gross_cr: float = 0


class EntityMarketContext(BaseModel):
    rank: int = 0
    of_total: int = 0
    share_pct: float = 0


class EntityMovieRow(BaseModel):
    slug: str
    canonical_name: str
    variant_key: str
    language: str
    lang_group: str
    format: str
    shows: int
    gross_cr: float
    sold: int
    total_seats: int
    venues: int
    fastfilling: int
    housefull: int
    occupancy: float


class EntityTrajectoryPoint(BaseModel):
    date_for: date
    gross: float
    sold: int
    shows: int = 0
    occupancy: float = 0


class EntityMomentumPoint(BaseModel):
    snapshot_at: datetime
    sold: int
    gross_cr: float
    nett_cr_est: float = 0.0
    occupancy: float = 0


class EntityPageResponse(BaseModel):
    entity_type: str
    name: str
    slug: str
    state: Optional[str] = None
    region: Optional[str] = None
    is_pic: bool = False
    date_for: date
    is_live: bool = True
    last_updated: Optional[datetime] = None
    totals: EntityTotals
    market_context: EntityMarketContext
    movies: list[EntityMovieRow] = []
    chains: list[ChainBreakdown] = []
    cities: list[CityBreakdown] = []
    periods: list[PeriodOccupancy] = []
    trajectory: list[EntityTrajectoryPoint] = []
    momentum: list[EntityMomentumPoint] = []
    hourly_gross_net_series: list[HistoryPoint] = []


class EntityIndexResponse(BaseModel):
    kind: str
    date_for: date
    is_live: bool = True
    items: list[EntityIndexItem]
    market_gross: float = 0
    market_sold: int = 0


class AnnualSnapshotResponse(BaseModel):
    year: int
    month: int  # 0 = full calendar year, 1–12 = Jan–Dec
    period_start: date
    period_end: date
    available_years: list[int]
    movies: list[MovieSummary]
    totals: PageTotals


class AnnualMovieDetailResponse(BaseModel):
    slug: str
    canonical_name: str
    year: int
    month: int
    period_start: date
    period_end: date
    totals: MovieDetail
    variants: list[MovieSummary]
    city_breakdown: list[CityBreakdown]
    chain_breakdown: list[ChainBreakdown]
