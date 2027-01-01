"""Pydantic models for the FinAiMine platform API contract.

Every field is required; "number | null" in the contract is ``float | None`` here, so a missing
value must be sent as an explicit null, never omitted and never 0.
"""

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

Role = Literal["viewer", "reader", "reader_plus", "writer", "contributor", "admin"]


class _Contract(BaseModel):
    model_config = ConfigDict(extra="forbid")


Spark = list[float | None]  # 30 closes or NAVs, oldest first, one per session
Sentiment = Literal["bullish", "bearish", "neutral"]
MapRange = Literal["1D", "2D", "1W", "2W", "1M", "2M", "3M", "6M", "YTD", "1Y", "2Y", "3Y", "5Y", "10Y", "All"]
MAP_RANGES: tuple[MapRange, ...] = (
    "1D", "2D", "1W", "2W", "1M", "2M", "3M", "6M", "YTD", "1Y", "2Y", "3Y", "5Y", "10Y", "All",
)

# ---- shared types ----------------------------------------------------------------------


class Sentiment7d(_Contract):
    bullish: int
    bearish: int
    neutral: int
    avg: float | None


class RowModel(_Contract):
    predicted_return_pct: float
    implied_close: float
    beats_baseline: bool


class StockRow(_Contract):
    symbol: str
    ticker: str
    name: str
    logo_url: str | None
    date: str | None
    close: float | None
    change: float | None
    ret_1d_pct: float | None
    ret_1w_pct: float | None
    ret_1m_pct: float | None
    ret_1y_pct: float | None
    excess_1d_pts: float | None
    excess_1m_pts: float | None
    rsi_14: float | None
    delivery_pct: float | None
    delivery_avg_20_pct: float | None
    delivery_spike: bool
    sentiment_7d: Sentiment7d
    model: RowModel | None
    pe: float | None
    market_cap: float | None
    volatility_20d_pct: float | None
    pos_52w: float | None
    above_sma_200: bool | None
    spark_30: Spark
    f_score: int | None = None
    magic_rank: int | None = None
    magic_ranked: int | None = None


class FundRow(_Contract):
    code: str
    name: str
    nav: float | None
    nav_date: str | None
    ret_1d_pct: float | None
    ret_1m_pct: float | None
    ret_6m_pct: float | None
    ret_1y_pct: float | None
    cagr_3y_pct: float | None
    spark_30: Spark


class DayCounts(_Contract):
    date: str
    bullish: int
    bearish: int
    neutral: int


class SentimentDay(DayCounts):
    avg: float | None


class TopEstimate(_Contract):
    symbol: str
    name: str
    predicted_return_pct: float
    implied_close: float


class CoveredSymbol(_Contract):
    symbol: str
    count: int


class CloseBar(_Contract):
    date: str
    close: float | None


# ---- GET /api/me -----------------------------------------------------------------------


class Me(_Contract):
    username: str
    role: Role
    predictions: bool
    workspace_url: str | None = None
    account_id: str
    us_access: bool  # may ask for US stocks (market=us)


RequestStatus = Literal["pending", "approved", "rejected", "withdrawn", "cancelled"]
RequestableRole = Literal["reader", "reader_plus", "writer", "contributor"]


class AccessRequestOut(_Contract):
    id: str
    requested_role: RequestableRole
    reason: str
    status: RequestStatus
    created_at: str


class ProfileOut(_Contract):
    username: str
    role: Role
    email: str | None
    access_request: AccessRequestOut | None


class EmailIn(_Contract):
    email: str


class PasswordChangeIn(_Contract):
    current: str
    new: str
    confirm: str


class AccessRequestIn(_Contract):
    requested_role: str
    reason: str = ""


class EmptyBodyIn(_Contract):
    pass


class OkOut(_Contract):
    ok: bool = True


# ---- GET /api/market/overview ----------------------------------------------------------


class NiftyOverview(_Contract):
    close: float | None
    change: float | None
    change_pct: float | None
    date: str | None
    bars_1y: list[CloseBar]


class IndexOverview(NiftyOverview):
    id: str
    name: str


class Breadth(_Contract):
    up: int
    down: int
    unchanged: int
    missing: int
    delivery_spikes: int


class Movers(_Contract):
    gainers: list[StockRow]
    losers: list[StockRow]
    delivery_spikes: list[StockRow]
    most_news: list[StockRow]


class MapEntry(_Contract):
    symbol: str
    maps: list[str] | None = None
    name: str
    market_cap: float | None
    ret_1d_pct: float | None
    returns_pct: dict[MapRange, float | None]


class SentimentCounts(_Contract):
    bullish: int
    bearish: int
    neutral: int


class SentimentOverview(_Contract):
    last_session: SentimentCounts
    daily_14: list[DayCounts]
    most_covered: list[CoveredSymbol]


class OverviewModel(_Contract):
    as_of_date: str | None
    rows_total: int
    rows_beating: int
    test_direction_accuracy_pct: float | None
    baseline_direction_accuracy_pct: float | None
    top_up: list[TopEstimate]
    top_down: list[TopEstimate]


class MarketOverview(_Contract):
    as_of: str | None
    source: str
    nifty: NiftyOverview
    indexes: list[IndexOverview]
    breadth: Breadth
    movers: Movers
    map: list[MapEntry]
    sentiment: SentimentOverview
    model: OverviewModel | None


# ---- GET /api/stocks -------------------------------------------------------------------


class StocksResponse(_Contract):
    as_of: str | None
    source: str
    nifty_spark_30: Spark
    stocks: list[StockRow]


# ---- GET /api/stocks/{symbol} ----------------------------------------------------------


class Quote(_Contract):
    date: str | None
    close: float | None
    change: float | None
    change_pct: float | None
    excess_1d_pts: float | None
    prev_close: float | None
    open: float | None
    high: float | None
    low: float | None
    volume: float | None
    delivery_qty: float | None
    delivery_pct: float | None
    delivery_avg_20_pct: float | None
    delivery_spike: bool
    week_52_high: float | None
    week_52_low: float | None
    pos_52w: float | None


class Technicals(_Contract):
    rsi_14: float | None
    macd: float | None
    macd_signal: float | None
    macd_hist: float | None
    sma_20: float | None
    sma_50: float | None
    sma_200: float | None
    atr_14: float | None
    volatility_20d_pct: float | None


class ModelOut(_Contract):
    as_of_date: str
    predicted_return_pct: float
    implied_close: float
    baseline_return_pct: float
    beats_baseline: bool
    test_direction_accuracy_pct: float | None
    baseline_direction_accuracy_pct: float | None
    test_mae_return_pct: float | None
    baseline_mae_return_pct: float | None
    model_version: str
    horizon: str
    train_end_date: str | None


class Fundamentals(_Contract):
    period: str | None
    pe: float | None
    pb: float | None
    eps: float | None
    market_cap: float | None
    dividend_yield_pct: float | None
    profit_margin_pct: float | None
    debt_to_equity: float | None
    revenue: float | None
    net_income: float | None
    scope: Literal["consolidated", "standalone"] | None = None
    price_as_of: str | None = None
    ttm_end: str | None = None
    balance_as_of: str | None = None
    profile_as_of: str | None = None
    industry: str | None = None
    sector: str | None = None
    sector_pe: float | None = None
    roe_pct: float | None = None
    book_value: float | None = None
    face_value: float | None = None
    issued_shares: float | None = None
    metric_sources: dict[str, str] = Field(default_factory=dict)


class ShareholdingQuarter(_Contract):
    quarter_end: str
    published_at: str | None
    promoters_pct: float | None
    dii_pct: float | None
    fii_pct: float | None
    public_pct: float | None
    mutual_funds_pct: float | None
    government_pct: float | None
    coverage: str
    source: str


class ShareholdingResponse(_Contract):
    symbol: str
    source: str
    quarters: list[ShareholdingQuarter]


class ShareholdingSnapshot(_Contract):
    as_of: str
    insiders_pct: float | None
    institutions_pct: float | None  # may pass 100: lent shares count for both holders


class USShareholdingResponse(_Contract):
    symbol: str
    source: str
    snapshots: list[ShareholdingSnapshot]  # newest first


class FinancialPeriod(_Contract):
    period_start: str | None
    period_end: str
    published_at: str | None
    revenue: float | None
    profit: float | None
    revenue_change: float | None
    revenue_change_pct: float | None
    profit_change: float | None
    profit_change_pct: float | None
    comparison_end: str | None
    source: str
    # US only: worked out from the year and its other quarters. Left out of the answer, not null, when it isn't.
    derived: Literal[True] | None = Field(default=None, exclude_if=lambda value: value is None)


class FinancialPerformanceResponse(_Contract):
    symbol: str
    source: str
    scope: Literal["consolidated", "standalone"] | None
    available_scopes: list[Literal["consolidated", "standalone"]]
    quarters: list[FinancialPeriod]
    years: list[FinancialPeriod]


class PiotroskiChecks(_Contract):
    profit: bool | None
    cash_flow: bool | None
    roa_up: bool | None
    cash_over_profit: bool | None
    debt_down: bool | None
    liquidity_up: bool | None
    no_new_shares: bool | None
    margin_up: bool | None
    turnover_up: bool | None


class PiotroskiPoint(_Contract):
    period_end: str
    known_from: str
    known_from_estimated: bool
    score: int | None
    checks: PiotroskiChecks


class MagicPoint(_Contract):
    date: str
    rank: int
    ranked: int
    earnings_yield_pct: float
    return_on_capital_pct: float


class MagicScores(_Contract):
    reason: Literal["sector", "no_data"] | None
    points: list[MagicPoint]


class StockScoresResponse(_Contract):
    symbol: str
    source: str
    piotroski: list[PiotroskiPoint]
    magic: MagicScores


class StockForecast(_Contract):
    horizon: str
    sessions: int
    experimental: bool
    as_of_date: str
    target_date: str
    direction: Literal["UP", "DOWN"]
    predicted_return_pct: float
    implied_close: float | None


class StockDetail(_Contract):
    as_of: str | None
    source: str
    symbol: str
    ticker: str
    name: str
    quote: Quote
    technicals: Technicals
    model: ModelOut | None
    forecasts: list[StockForecast] | None
    fundamentals: Fundamentals | None
    sentiment_daily: list[SentimentDay]  # last 7 dates with data, oldest first


# ---- predictions leaderboard and history -----------------------------------------------


class HorizonInfo(_Contract):
    id: str
    sessions: int
    experimental: bool


class ScoreOut(_Contract):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    counted: int
    right: int
    right_pct: float | None
    always_up_pct: float | None
    up_said: int
    up_right: int
    down_said: int
    down_right: int
    mean_abs_error_pct: float | None
    pending: int
    days: int | None  # None for past-data tests, which record no such count
    stocks: int | None
    periods: int | None
    from_: str | None = Field(alias="from")
    to: str | None


class HorizonScores(_Contract):
    horizon: str
    live: ScoreOut
    backtest: ScoreOut | None


class BoardModel(_Contract):
    id: str
    label: str
    version: str
    description: str
    active: bool
    scores: list[HorizonScores]


class PredictionsBoard(_Contract):
    as_of: str | None
    source: str
    default_model: str
    horizons: list[HorizonInfo]
    models: list[BoardModel]


class PreviousGuess(_Contract):
    as_of_date: str
    direction: Literal["UP", "DOWN"]
    predicted_return_pct: float


class LatestGuessRow(_Contract):
    symbol: str
    name: str
    logo_url: str | None
    as_of_date: str
    target_date: str
    direction: Literal["UP", "DOWN"]
    predicted_return_pct: float
    close: float | None
    implied_close: float | None
    previous: PreviousGuess | None


class PredictionsLatest(_Contract):
    as_of: str | None
    source: str
    model: str
    horizon: str
    run_at: str | None
    guesses: list[LatestGuessRow]


class StockGuessItem(_Contract):
    as_of_date: str
    issued_at: str | None
    target_date: str
    target_final: bool
    direction: Literal["UP", "DOWN"]
    predicted_return_pct: float
    close: float | None
    implied_close: float | None
    realized_return_pct: float | None
    result: Literal["pending", "right", "wrong", "not_counted"]
    reason: str | None


class StockPredictionsResponse(_Contract):
    symbol: str
    name: str
    model: str
    horizon: str
    source: str
    score: ScoreOut
    guesses: list[StockGuessItem]


# ---- GET /api/stocks/{symbol}/history, GET /api/index/{nifty50,sp500}/history ------------------


class HistoryBar(_Contract):
    date: str
    open: float | None
    high: float | None
    low: float | None
    close: float | None
    volume: float | None
    delivery_pct: float | None
    delivery_spike: bool
    avg_sentiment: float | None
    news_count: float | None


class StockHistory(_Contract):
    as_of: str | None
    source: str
    symbol: str
    bars: list[HistoryBar]


class IndexHistory(_Contract):
    as_of: str | None
    source: str
    bars: list[CloseBar]


# ---- GET /api/stocks/{symbol}/intraday -------------------------------------------------


class IntradayBar(_Contract):
    t: int
    open: float | None
    high: float | None
    low: float | None
    close: float | None
    volume: float | None


class StockIntraday(_Contract):
    symbol: str
    source: str
    interval_min: int
    sessions: list[str]
    prev_close: float | None
    bars: list[IntradayBar]
    market: Literal["open", "closed"]
    status: Literal["live", "final", "delayed", "none"]
    updated_at: str | None
    next_refresh_at: str | None


# ---- funds -----------------------------------------------------------------------------


class FundsResponse(_Contract):
    as_of: str | None
    source: str
    funds: list[FundRow]


class FundReturns(_Contract):
    ret_1m_pct: float | None
    ret_3m_pct: float | None
    ret_6m_pct: float | None
    ret_1y_pct: float | None
    cagr_3y_pct: float | None
    cagr_5y_pct: float | None
    since_start_pct: float | None


class FundDetail(_Contract):
    as_of: str | None
    source: str
    fund: FundRow
    returns: FundReturns
    history_start: str | None
    history_points: int


class NavPoint(_Contract):
    date: str
    nav: float | None


class FundNav(_Contract):
    as_of: str | None
    source: str
    code: str
    points: list[NavPoint]


# ---- news ------------------------------------------------------------------------------


class NewsItem(_Contract):
    id: str  # sha1 of the article URL
    published_at_ist: str
    source: str
    headline: str
    url: str
    snippet: str
    symbols: list[str]
    sentiment_label: Sentiment | None
    sentiment_compound: float | None


class NewsSummary(_Contract):
    total: int
    bullish: int
    bearish: int
    neutral: int
    daily_14: list[DayCounts]
    most_covered: list[CoveredSymbol]
    sources: list[str]


class NewsResponse(_Contract):
    as_of: str | None
    source: str
    items: list[NewsItem]
    next_cursor: str | None
    summary: NewsSummary


# ---- search ----------------------------------------------------------------------------


class SearchResult(_Contract):
    kind: Literal["stock", "fund", "index"]
    id: str
    name: str
    last: float | None
    ret_1d_pct: float | None


class SearchResponse(_Contract):
    results: list[SearchResult]


# ---- saved UI state --------------------------------------------------------------------


class StateOut(_Contract):
    key: str
    value: Any | None
    version: int


class StatePutIn(_Contract):
    value: Any
    version: int


class StatePutOut(_Contract):
    key: str
    version: int


# ---- portfolios and uploaded holdings --------------------------------------------------

InstrumentType = Literal["EQUITY", "ETF", "MUTUALFUND"]
TrackingState = Literal["configured", "pending", "on_hold", "rejected", "none", "unknown"]
_Quantity = Annotated[float, Field(gt=0, le=1e12, allow_inf_nan=False)]
_Cost = Annotated[float, Field(ge=0, le=1e15, allow_inf_nan=False)]
_Key = Annotated[str, Field(min_length=4, max_length=20)]


_EXCHANGE_VARIANTS: dict[str, str] = {
    "NSE": "NSE", "NSI": "NSE", "XNSE": "NSE", "NSE_EQ": "NSE", "NSE-EQ": "NSE", "NSE EQ": "NSE", "NSEI": "NSE",
    "BSE": "BSE", "BOM": "BSE", "XBOM": "BSE", "BSE_EQ": "BSE", "BSE-EQ": "BSE", "BSE EQ": "BSE",
}


class MatchRowIn(_Contract):
    row: int
    isin: Annotated[str, Field(max_length=20)] = ""
    symbol: Annotated[str, Field(max_length=60)] = ""
    exchange: Annotated[str, Field(max_length=20)] = ""
    scheme_code: Annotated[str, Field(max_length=12)] = ""
    name: Annotated[str, Field(max_length=200)] = ""

    @field_validator("exchange")
    @classmethod
    def _normalise_exchange(cls, value: str) -> str:
        return _EXCHANGE_VARIANTS.get(value.strip().upper(), "")


class MatchIn(_Contract):
    rows: Annotated[list[MatchRowIn], Field(min_length=1, max_length=500)]


class CandidateOut(_Contract):
    key: str
    type: InstrumentType
    name: str
    symbol: str | None
    scheme_code: str | None
    exchange: str
    tracking: TrackingState


class MatchRowOut(_Contract):
    row: int
    status: Literal["matched", "choose", "unmatched"]
    reason: Literal["bad_isin", "foreign", "partly_paid", "bond", "not_listed", "name_only"] | None
    exact: bool  # the first candidate has exactly the words of the name asked for
    candidates: list[CandidateOut]


class MatchOut(_Contract):
    lists_date: str | None
    rows: list[MatchRowOut]


class TrackIn(_Contract):
    keys: Annotated[list[_Key], Field(min_length=1, max_length=500)]


class TrackResult(_Contract):
    key: str
    status: TrackingState
    created: bool


class TrackOut(_Contract):
    results: list[TrackResult]


class HoldingIn(_Contract):
    key: _Key
    quantity: _Quantity
    cost: _Cost | None


_Holdings = Annotated[list[HoldingIn], Field(min_length=1, max_length=500)]


class PortfolioCreateIn(_Contract):
    name: Annotated[str, Field(max_length=200)]
    holdings: _Holdings


class PortfolioReplaceIn(_Contract):
    version: int
    holdings: _Holdings


class PortfolioRenameIn(_Contract):
    version: int
    name: Annotated[str, Field(max_length=200)]


class PortfolioDeleteIn(_Contract):
    version: int


class PortfolioItem(_Contract):
    id: str
    name: str
    version: int
    holdings: int
    updated_at: str


class PortfoliosOut(_Contract):
    portfolios: list[PortfolioItem]
    max_portfolios: int
    max_holdings: int


class PortfolioDay(_Contract):
    change: float | None
    pct: float | None
    counted: int  # holdings with a latest price and the one before it


class PortfolioPnl(_Contract):
    amount: float | None
    pct: float | None
    cost: float | None  # what the counted holdings were bought for
    counted: int  # priced holdings whose cost is known


class PortfolioBreadth(_Contract):
    up: int
    down: int
    unchanged: int
    missing: int


class PortfolioPoint(_Contract):
    date: str
    value: float | None
    nifty: float | None


class PortfolioChart(_Contract):
    points: list[PortfolioPoint]
    counted: int
    limited_by: str | None  # the holding whose short price history the chart starts with


class HoldingRow(_Contract):
    key: str
    type: InstrumentType
    name: str
    ticker: str | None
    symbol: str | None
    scheme_code: str | None
    logo_url: str | None
    quantity: float
    cost: float | None
    average_cost: float | None
    price: float | None
    price_date: str | None
    value: float | None
    weight_pct: float | None
    day_change: float | None
    day_pct: float | None
    returns_pct: dict[MapRange, float | None]
    pnl: float | None
    pnl_pct: float | None
    spark_30: Spark
    tracking: TrackingState
    reason: Literal["not_tracked", "waiting", "old_price"] | None


class PortfolioOverview(_Contract):
    as_of: str | None
    stock_date: str | None
    fund_date: str | None
    holdings_total: int
    holdings_priced: int
    value: float | None
    day: PortfolioDay
    pnl: PortfolioPnl
    breadth: PortfolioBreadth
    chart: PortfolioChart
    sentiment: SentimentOverview | None
    model: OverviewModel | None
    holdings: list[HoldingRow]
