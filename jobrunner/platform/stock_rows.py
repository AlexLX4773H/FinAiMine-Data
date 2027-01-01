"""Stock rows and stock detail, built from the warehouse and nothing else.

Every per-stock series is put on the market's session calendar (its index's dates, or the union
of all dates when the index is absent) ending at the latest session of the same snapshot (the max
of those dates) before anything is calculated. A stock with no row, or a null close, on the
latest session therefore has no close, change or return: it never borrows an older value.
Numbers are rounded here, at the response boundary; ``jobrunner.platform.calc`` stays unrounded.
Missing is ``None``, never 0. "Nifty" in names here and in the API means the index of the warehouse's
market: the Nifty 50, or the S&P 500 for the US.

The snapshot is built once per set of table versions and the stock views once per those versions,
universe and spike ratio (``Warehouse.derived`` / ``Warehouse.memo``). A memo's token names ``Snapshot.versions``,
never the snapshot: a token that holds an old snapshot keeps all of its rows in memory. Both are shared between
requests: nothing here or in a caller may mutate them.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from functools import lru_cache, partial
from types import MappingProxyType

import numpy as np
import pandas as pd

from config.markets import Market
from jobrunner.config import Settings
from jobrunner.platform.calc import (
    dated,
    excess_pts,
    iso_dates,
    num,
    pct,
    prev_value,
    returns_by_range,
    round_price,
    round_returns,
    round_value,
    spark_30,
    window_return_pct,
)
from jobrunner.platform.company_financials import (
    PROFILE_SOURCE,
    RESULTS_SOURCE,
    build_fundamentals,
    latest_profile_row,
    load_profiles_map,
    load_results_map,
)
from jobrunner.platform.logos import logos_for
from jobrunner.platform.predictions import forecasts_for
from jobrunner.platform.scores import SCORE_TABLES, ScoresSnapshot, latest_scores_for, load_scores_snapshot
from jobrunner.platform.schemas import (
    CloseBar,
    Fundamentals,
    HistoryBar,
    IndexHistory,
    MapRange,
    ModelOut,
    Quote,
    RowModel,
    Sentiment7d,
    SentimentDay,
    StockDetail,
    StockHistory,
    StockRow,
    StocksResponse,
    Technicals,
)
from jobrunner.platform.universe import Universe, UniverseStock, find_stock, symbol_of
from jobrunner.platform.warehouse import FeatureHistory, Warehouse

STOCK_SOURCE = "gold_stock_features,gold_sentiment_agg,gold_predictions,silver_fundamentals"
STOCK_SOURCE_NO_PREDICTIONS = "gold_stock_features,gold_sentiment_agg,silver_fundamentals"
HISTORY_SOURCE = "gold_stock_features"
SNAPSHOT_TABLES = ("gold_stock_features", "gold_sentiment_agg", "gold_predictions", "silver_fundamentals")
MIN_SECTOR_COMPANIES = 3  # fewer profitable companies than this say little about a sector
PREDICTION_DATES = ("as_of_date", "train_end_date")

ROW_SENTIMENT_DAYS = 7  # days of sentiment on a stock row / detail
SENTIMENT_COUNTS = ["bullish_count", "bearish_count", "neutral_count"]
SENTIMENT_DAY_COLUMNS = ["ticker", "date", "news_count", *SENTIMENT_COUNTS]

_EMPTY_ROW = pd.Series(dtype=float)


def _flag(x: object) -> bool | None:
    """A nullable boolean as a plain bool, or None when it is missing."""
    return None if x is None or pd.isna(x) else bool(x)


def _field(row: pd.Series, column: str) -> float | None:
    """A numeric cell, or None when the column is absent or the cell is null / NaN."""
    return num(row.get(column))


def _is_spike(ratio: float | None, s: Settings) -> bool:
    """The contract's delivery-spike rule; ``False`` (never None) when the ratio is missing."""
    return ratio is not None and ratio >= s.delivery_spike_ratio


def _text(x: object) -> str | None:
    return None if x is None or pd.isna(x) else str(x)


def normalise_symbol(raw: str) -> str:
    """``" reliance.ns "`` -> ``"RELIANCE"``."""
    return symbol_of(raw.strip().upper())


# ---- market calendar -------------------------------------------------------------------


def _session_dates(features: pd.DataFrame, index_ticker: str) -> pd.Series:
    """The market's session dates as ISO strings: its index's dates, else every date seen."""
    if features.empty or "date" not in features.columns:
        return pd.Series(dtype=object)
    nifty_dates = features.loc[features["ticker"] == index_ticker, "date"].dropna()
    return nifty_dates if not nifty_dates.empty else features["date"].dropna()


def _latest_session(features: pd.DataFrame, index_ticker: str) -> str | None:
    """The latest session (ISO): the index's last date, else the last date of any row."""
    dates = _session_dates(features, index_ticker)
    return None if dates.empty else str(dates.max())


def _calendar(features: pd.DataFrame, latest: str | None, index_ticker: str) -> pd.Index:
    """The market's sessions up to ``latest`` (ISO), ascending, as ``datetime.date``."""
    if latest is None:
        return pd.Index([], dtype=object)
    sessions = {date.fromisoformat(d) for d in _session_dates(features, index_ticker) if d <= latest}
    return pd.Index(sorted(sessions), dtype=object)


@lru_cache(maxsize=20_000)
def _day(iso: str) -> date:
    """One session's date. Every stock has the same ones, so each is parsed once."""
    return date.fromisoformat(iso)


def on_calendar(frame: pd.DataFrame, column: str, calendar: pd.Index) -> pd.Series:
    """``column`` as a float series on exactly the calendar's dates; NaN where the stock has no value."""
    if frame.empty or column not in frame.columns:
        return pd.Series(np.nan, index=calendar, dtype=float)
    days = frame["date"]
    if days.isna().any():
        series = dated(frame, column)
    else:
        index = pd.Index([_day(day) for day in days.tolist()], dtype=object)
        series = pd.Series(frame[column].astype(float).to_numpy(), index=index).sort_index()
    return series[~series.index.duplicated(keep="last")].reindex(calendar)


def _nifty_close(features: pd.DataFrame, calendar: pd.Index, index_ticker: str) -> pd.Series:
    nifty_rows = features[features["ticker"] == index_ticker] if "ticker" in features.columns else features
    return on_calendar(nifty_rows, "close", calendar)


# ---- tables, loaded once per table version -------------------------------------------


def _by_ticker(frame: pd.DataFrame) -> Mapping[str, pd.DataFrame]:
    if frame.empty or "ticker" not in frame.columns:
        return MappingProxyType({})
    groups = frame.groupby("ticker", observed=True).indices
    # Partitioned histories normally have one contiguous run per ticker.
    # Slice those as views and gather only interleaved groups, in source order.
    return MappingProxyType({
        ticker: frame.iloc[pos[0]:pos[-1] + 1] if pos[-1] - pos[0] + 1 == len(pos) else frame.iloc[pos]
        for ticker, pos in groups.items()
    })


@dataclass(frozen=True, eq=False)
class Snapshot:
    """Every table read once, with dates normalised; ``as_of`` is the latest session of this same snapshot.

    Shared between requests: never mutate it or anything it holds.
    """

    versions: tuple  # of SNAPSHOT_TABLES; what memos built from this snapshot put in their token
    as_of: str | None
    calendar: pd.Index
    nifty: pd.Series
    has_nifty: bool
    nifty_ret_1d: float | None
    nifty_ret_1m: float | None
    latest_rows: Mapping[str, pd.Series]
    features: Mapping[str, pd.DataFrame]
    sentiment: Mapping[str, pd.DataFrame]
    predictions: Mapping[str, pd.DataFrame]
    fundamentals: Mapping[str, pd.DataFrame]


def _up_to(frame: pd.DataFrame, latest: str | None) -> pd.DataFrame:
    """The rows dated on or before ``latest`` (none at all when there is no session); undated frames pass through."""
    if frame.empty or "date" not in frame.columns:
        return frame
    return frame.iloc[0:0] if latest is None else frame[frame["date"] <= latest]


def load_snapshot(wh: Warehouse) -> Snapshot:
    """Build once per set of Delta versions, using a separate projection for the latest session."""
    build = partial(_build_snapshot, index_ticker=wh.market.index_ticker)
    return wh.derived(SNAPSHOT_TABLES, "snapshot", build, feature_history=True, versioned=True)


def _build_snapshot(
    feature_source: FeatureHistory, sentiment: pd.DataFrame, predictions: pd.DataFrame, fundamentals: pd.DataFrame,
    *, index_ticker: str, versions: tuple,
) -> Snapshot:
    """The snapshot of these tables; ``as_of`` comes from this same snapshot."""
    features = feature_source.rows
    # This builder owns the projection. Normalise each distinct session once,
    # avoiding a Python string and a strftime call per stock per session.
    if not features.empty and "date" in features:
        codes, unique = pd.factorize(features["date"])
        dates = iso_dates(pd.DataFrame({"date": unique}))["date"]
        lookup = np.append(dates.to_numpy(dtype=object), np.nan)  # missing code is -1
        features["date"] = lookup[codes]
    latest = _latest_session(features, index_ticker)
    calendar = _calendar(features, latest, index_ticker)
    nifty = _nifty_close(features, calendar, index_ticker)
    # Technical indicators are used only for the latest session. Keep every
    # history row, including nulls and duplicates, in its original order.
    latest_rows = {}
    if latest is not None:
        # Match all original encodings of this session, in scan order, so
        # duplicate ticker/date rows still use the last one.
        raw_dates = unique[dates.eq(latest).fillna(False).to_numpy(dtype=bool)].tolist()
        current = feature_source.current(raw_dates)
        latest_rows = {row["ticker"]: row for _, row in current.iterrows()}
    by_ticker = _by_ticker(features)
    return Snapshot(
        versions=versions,
        as_of=latest,
        calendar=calendar,
        nifty=nifty,
        has_nifty=index_ticker in by_ticker,
        nifty_ret_1d=window_return_pct(nifty, days=1),
        nifty_ret_1m=window_return_pct(nifty, months=1),
        latest_rows=MappingProxyType(latest_rows),
        features=by_ticker,
        sentiment=_by_ticker(_up_to(iso_dates(sentiment), latest)),
        predictions=_by_ticker(iso_dates(predictions, PREDICTION_DATES)),
        fundamentals=_by_ticker(fundamentals),
    )


def nifty_quote(t: Snapshot) -> tuple[float | None, float | None]:
    """The Nifty's ``(close, change)`` on the latest session, rounded; both None when it has no close there."""
    close = num(t.nifty.iloc[-1]) if len(t.nifty) else None
    if close is None:
        return None, None
    prev = prev_value(t.nifty)
    return round_price(close), round_price(None if prev is None else close - prev)


# ---- per-stock pieces ------------------------------------------------------------------


@dataclass(frozen=True)
class _Latest:
    """What a stock looks like on the latest session."""

    row: pd.Series  # that session's feature row, empty if the stock has none
    closes: pd.Series  # closes on the market calendar
    close: float | None
    prev_close: float | None
    ret_1d: float | None
    delivery_pct: float | None
    delivery_ratio: float | None  # delivery % over its 20-session average, as the warehouse has it
    delivery_avg_20: float | None
    delivery_spike: bool
    pos_52w: float | None


def _latest(t: Snapshot, ticker: str, s: Settings) -> _Latest:
    frame = t.features.get(ticker, pd.DataFrame())
    closes = on_calendar(frame, "close", t.calendar)
    row = t.latest_rows.get(ticker, _EMPTY_ROW)

    close = num(closes.iloc[-1]) if len(closes) else None
    delivery_pct = _field(row, "delivery_pct")
    ratio = _field(row, "delivery_spike")
    return _Latest(
        row=row,
        closes=closes,
        close=close,
        prev_close=prev_value(closes) if close is not None else None,
        ret_1d=window_return_pct(closes, days=1),
        delivery_pct=delivery_pct,
        delivery_ratio=ratio,
        delivery_avg_20=delivery_pct / ratio if delivery_pct is not None and ratio else None,
        delivery_spike=_is_spike(ratio, s),
        pos_52w=_field(row, "dist_52w"),
    )


def _session_date(t: Snapshot, latest: _Latest) -> str | None:
    """The session a close belongs to: the latest session, and only if the stock has a close on it."""
    return t.as_of if latest.close is not None else None


def valid_sentiment_days(frame: pd.DataFrame) -> pd.DataFrame:
    """The one rule for "a day with sentiment data": it has a date and all three counts.

    One row per date (the last wins), ascending; a row with a null count is not a day with data.
    """
    if frame.empty or any(c not in frame.columns for c in ["date", *SENTIMENT_COUNTS]):
        return frame.iloc[0:0]
    valid = frame.dropna(subset=["date", *SENTIMENT_COUNTS]).drop_duplicates("date", keep="last")
    return valid.sort_values("date")


def sentiment_day_rows(t: Snapshot, tickers: list[str]) -> pd.DataFrame:
    """Every valid sentiment day of the given tickers, with ``SENTIMENT_DAY_COLUMNS`` (empty if there are none)."""
    frames = [valid_sentiment_days(t.sentiment[ticker]) for ticker in tickers if ticker in t.sentiment]
    if not frames:
        return pd.DataFrame(columns=SENTIMENT_DAY_COLUMNS)
    return pd.concat(frames).reindex(columns=SENTIMENT_DAY_COLUMNS)


def _sentiment_days(t: Snapshot, ticker: str) -> pd.DataFrame:
    """The stock's last 7 dates that have counts, ascending."""
    frame = t.sentiment.get(ticker)
    return valid_sentiment_days(frame if frame is not None else pd.DataFrame()).tail(ROW_SENTIMENT_DAYS)


def _sentiment_7d(days: pd.DataFrame) -> Sentiment7d:
    if days.empty:
        # The schema makes the counts ints, so "no data" is 0/0/0; avg None is what marks it as no data.
        return Sentiment7d(bullish=0, bearish=0, neutral=0, avg=None)
    return Sentiment7d(
        bullish=int(days["bullish_count"].sum()),
        bearish=int(days["bearish_count"].sum()),
        neutral=int(days["neutral_count"].sum()),
        avg=round_value(days["avg_sentiment"].mean()),
    )


def _latest_prediction(t: Snapshot, ticker: str) -> pd.Series | None:
    frame = t.predictions.get(ticker)
    if frame is None:
        return None
    dated_rows = frame.dropna(subset=["as_of_date"])
    if dated_rows.empty:
        return None
    # Two model versions can hold a row for the same day: the one issued last is the current one.
    order = [c for c in ("as_of_date", "_predicted_at") if c in dated_rows.columns]
    return dated_rows.sort_values(order, na_position="first").iloc[-1]


def model_for(t: Snapshot, ticker: str) -> ModelOut | None:
    """The stock's latest prediction as a model, or None when it fails the one eligibility rule."""
    return _model(_latest_prediction(t, ticker))


def _model(prediction: pd.Series | None) -> ModelOut | None:
    """The one eligibility rule for a stock's model: None unless every mandatory contract field is present."""
    if prediction is None:
        return None
    predicted = pct(prediction.get("predicted_return"))
    baseline = pct(prediction.get("baseline_return"))
    implied = _field(prediction, "implied_close")
    beats = _flag(prediction.get("beats_baseline"))
    as_of_date = _text(prediction.get("as_of_date"))
    version = _text(prediction.get("model_version"))
    horizon = _text(prediction.get("horizon"))
    required = (predicted, baseline, implied, beats, as_of_date, version, horizon)
    if any(x is None for x in required):
        return None
    return ModelOut(
        as_of_date=as_of_date,
        predicted_return_pct=round_value(predicted),
        implied_close=round_price(implied),
        baseline_return_pct=round_value(baseline),
        beats_baseline=beats,
        test_direction_accuracy_pct=round_value(pct(prediction.get("test_direction_accuracy"))),
        baseline_direction_accuracy_pct=round_value(pct(prediction.get("baseline_direction_accuracy"))),
        test_mae_return_pct=round_value(pct(prediction.get("test_mae_return"))),
        baseline_mae_return_pct=round_value(pct(prediction.get("baseline_mae_return"))),
        model_version=version,
        horizon=horizon,
        train_end_date=_text(prediction.get("train_end_date")),
    )


def _row_model(model: ModelOut | None) -> RowModel | None:
    """The list view of a model, derived from the detail's so both views always agree."""
    if model is None:
        return None
    return RowModel(
        predicted_return_pct=model.predicted_return_pct,
        implied_close=model.implied_close,
        beats_baseline=model.beats_baseline,
    )


def _latest_fundamentals(t: Snapshot, ticker: str) -> pd.Series | None:
    frame = t.fundamentals.get(ticker)
    if frame is None or frame.empty:
        return None
    return frame.sort_values("period", na_position="first").iloc[-1]


def _fundamentals(
    t: Snapshot, ticker: str, latest: _Latest,
    profiles: Mapping[str, pd.DataFrame], results: Mapping[str, pd.DataFrame], market: Market,
) -> Fundamentals | None:
    return build_fundamentals(
        close=latest.close,
        price_as_of=_session_date(t, latest),
        yahoo_row=_latest_fundamentals(t, ticker),
        profile_row=latest_profile_row(profiles, ticker),
        results_df=results.get(ticker),
        market=market,
    )


def sector_pes(wh: Warehouse, t: Snapshot, uni: Universe, s: Settings) -> Mapping[str, float]:
    """The middle P/E of each sector's profitable tracked companies, for sectors with enough of them.

    NSE's own "sector P/E" isn't used: it differs between companies of one sector.
    """
    def build() -> Mapping[str, float]:
        profiles, results = load_profiles_map(wh), load_results_map(wh)
        by_sector: dict[str, list[float]] = {}
        for stock in uni.stocks:
            f = _fundamentals(t, stock.ticker, _latest(t, stock.ticker, s), profiles, results, wh.market)
            if f is not None and f.sector and f.pe is not None:
                by_sector.setdefault(f.sector, []).append(f.pe)
        return MappingProxyType({
            sector: float(np.median(pes)) for sector, pes in by_sector.items() if len(pes) >= MIN_SECTOR_COMPANIES
        })

    token = (t.versions, tuple(uni.stocks), wh.versions((PROFILE_SOURCE, RESULTS_SOURCE)))
    return wh.memo("sector_pes", token, build)


# ---- rows ------------------------------------------------------------------------------


@dataclass(frozen=True)
class StockView:
    """A stock row with what only the market overview needs beside it."""

    row: StockRow
    delivery_ratio: float | None  # the warehouse's unrounded ratio, for ranking spikes


def _view(
    t: Snapshot, stock: UniverseStock, s: Settings, logo_url: str | None,
    scores: ScoresSnapshot | None = None,
) -> StockView:
    latest = _latest(t, stock.ticker, s)
    row = latest.row
    fundamentals = _latest_fundamentals(t, stock.ticker)
    closes = latest.closes
    ret_1m = window_return_pct(closes, months=1)
    f_score, magic_rank, magic_ranked = (
        latest_scores_for(scores, stock.ticker, t.as_of) if scores is not None else (None, None, None)
    )
    row_out = StockRow(
        symbol=stock.symbol,
        ticker=stock.ticker,
        name=stock.name,
        logo_url=logo_url,
        date=_session_date(t, latest),
        close=round_price(latest.close),
        change=round_price(None if latest.close is None or latest.prev_close is None else latest.close - latest.prev_close),
        ret_1d_pct=round_value(latest.ret_1d),
        ret_1w_pct=round_value(window_return_pct(closes, days=7)),
        ret_1m_pct=round_value(ret_1m),
        ret_1y_pct=round_value(window_return_pct(closes, months=12)),
        excess_1d_pts=round_value(excess_pts(latest.ret_1d, t.nifty_ret_1d)),
        excess_1m_pts=round_value(excess_pts(ret_1m, t.nifty_ret_1m)),
        rsi_14=round_value(_field(row, "rsi_14")),
        delivery_pct=round_value(latest.delivery_pct),
        delivery_avg_20_pct=round_value(latest.delivery_avg_20),
        delivery_spike=latest.delivery_spike,
        sentiment_7d=_sentiment_7d(_sentiment_days(t, stock.ticker)),
        model=_row_model(model_for(t, stock.ticker)),
        pe=round_value(None if fundamentals is None else _field(fundamentals, "pe_ratio")),
        market_cap=round_price(None if fundamentals is None else _field(fundamentals, "market_cap")),
        volatility_20d_pct=round_value(pct(row.get("volatility_20d"))),
        pos_52w=round_value(latest.pos_52w),
        above_sma_200=_above_sma_200(latest.close, _field(row, "sma_200")),
        spark_30=[round_price(v) for v in spark_30(closes)],
        f_score=f_score,
        magic_rank=magic_rank,
        magic_ranked=magic_ranked,
    )
    return StockView(row=row_out, delivery_ratio=latest.delivery_ratio)


def _above_sma_200(close: float | None, sma_200: float | None) -> bool | None:
    return None if close is None or sma_200 is None else close > sma_200


def stock_views(
    t: Snapshot, uni: Universe, s: Settings, logos: Mapping[str, str],
    scores: ScoresSnapshot | None = None,
) -> tuple[StockView, ...]:
    """One view per enabled stock, sorted by symbol."""
    return tuple(_view(t, stock, s, logos.get(stock.ticker), scores) for stock in sorted(uni.stocks, key=lambda x: x.symbol))


def views_for(wh: Warehouse, t: Snapshot, uni: Universe, s: Settings) -> tuple[StockView, ...]:
    """``stock_views``, memoised per (table versions, universe, spike ratio, logos, scores). Shared: never mutate a view or its row."""
    logos = logos_for(wh)
    score_versions = wh.versions(SCORE_TABLES)
    token = (t.versions, tuple(uni.stocks), s.delivery_spike_ratio, tuple(logos.items()), score_versions)
    return wh.memo("stock_views", token, lambda: stock_views(t, uni, s, logos, load_scores_snapshot(wh)))


def rows_for(wh: Warehouse, t: Snapshot, uni: Universe, s: Settings) -> tuple[list[StockRow], list[float | None]]:
    """One row per enabled stock, sorted by symbol, plus the Nifty's last 30 sessions, from ``t``."""
    spark = wh.memo("nifty_spark", t.versions, lambda: tuple(round_price(v) for v in spark_30(t.nifty)))
    return [v.row for v in views_for(wh, t, uni, s)], list(spark)


def _build_map_returns(t: Snapshot, tickers: tuple[str, ...]) -> Mapping[str, Mapping[MapRange, float | None]]:
    out: dict[str, Mapping[MapRange, float | None]] = {}
    for ticker in tickers:
        frame = t.features.get(ticker, pd.DataFrame())
        closes = on_calendar(frame, "close", t.calendar)
        ret_1d = window_return_pct(closes, days=1)
        out[ticker] = MappingProxyType(round_returns(returns_by_range(closes, ret_1d=ret_1d)))
    return MappingProxyType(out)


def map_returns_for(
    wh: Warehouse, t: Snapshot, tickers: Sequence[str]
) -> Mapping[str, Mapping[MapRange, float | None]]:
    """Per-ticker timeframe returns for ``t``, memoised once per snapshot. Shared: never mutate."""
    key = tuple(sorted(set(tickers)))
    return wh.memo("map_returns", (t.versions, key), lambda: _build_map_returns(t, key))


def strip_row_predictions(row: StockRow) -> StockRow:
    """Return a copy of `row` with model stripped (memoised rows must never be mutated)."""
    return row if row.model is None else row.model_copy(update={"model": None})


def stock_source(include_predictions: bool) -> str:
    return STOCK_SOURCE if include_predictions else STOCK_SOURCE_NO_PREDICTIONS


def build_stocks_response(
    wh: Warehouse, uni: Universe, s: Settings, *, include_predictions: bool = True
) -> StocksResponse:
    """The ``GET /api/stocks`` body; ``as_of`` comes from the same snapshot as the rows."""
    t = load_snapshot(wh)
    rows, nifty_spark_30 = rows_for(wh, t, uni, s)
    if not include_predictions:
        rows = [strip_row_predictions(row) for row in rows]
    return StocksResponse(
        as_of=t.as_of,
        source=stock_source(include_predictions),
        nifty_spark_30=nifty_spark_30,
        stocks=rows,
    )


# ---- detail ----------------------------------------------------------------------------


def _fundamentals_out(fundamentals: pd.Series | None) -> Fundamentals | None:
    if fundamentals is None:
        return None
    return Fundamentals(
        period=_text(fundamentals.get("period")),
        pe=round_value(_field(fundamentals, "pe_ratio")),
        pb=round_value(_field(fundamentals, "pb_ratio")),
        eps=round_value(_field(fundamentals, "eps")),
        market_cap=round_price(_field(fundamentals, "market_cap")),
        dividend_yield_pct=round_value(_field(fundamentals, "dividend_yield")),
        profit_margin_pct=round_value(_field(fundamentals, "profit_margin")),
        debt_to_equity=round_value(_field(fundamentals, "debt_to_equity")),
        revenue=round_price(_field(fundamentals, "revenue")),
        net_income=round_price(_field(fundamentals, "net_income")),
    )


def build_detail(
    wh: Warehouse, uni: Universe, s: Settings, symbol: str, *, include_predictions: bool = True
) -> StockDetail | None:
    """The stock's full detail, or None when the symbol is not an enabled stock."""
    stock = find_stock(uni, symbol, wh.market)
    if stock is None:
        return None

    t = load_snapshot(wh)
    latest = _latest(t, stock.ticker, s)
    row = latest.row
    change = None if latest.close is None or latest.prev_close is None else latest.close - latest.prev_close
    sentiment_days = _sentiment_days(t, stock.ticker)
    fundamentals = _fundamentals(t, stock.ticker, latest, load_profiles_map(wh), load_results_map(wh), wh.market)
    # A fund has no earnings of its own, so its "sector" says nothing about its price.
    has_earnings = fundamentals is not None and fundamentals.sector is not None and fundamentals.eps is not None
    sector_pe = sector_pes(wh, t, uni, s).get(fundamentals.sector) if has_earnings else None
    if sector_pe is not None:
        fundamentals = fundamentals.model_copy(update={
            "sector_pe": round_value(sector_pe),
            "metric_sources": {**fundamentals.metric_sources, "sector_pe": "calculated"},
        })
    return StockDetail(
        as_of=t.as_of,
        source=stock_source(include_predictions),
        symbol=stock.symbol,
        ticker=stock.ticker,
        name=stock.name,
        quote=Quote(
            date=_session_date(t, latest),
            close=round_price(latest.close),
            change=round_price(change),
            change_pct=round_value(latest.ret_1d),
            excess_1d_pts=round_value(excess_pts(latest.ret_1d, t.nifty_ret_1d)),
            prev_close=round_price(latest.prev_close),
            open=round_price(_field(row, "open")),
            high=round_price(_field(row, "high")),
            low=round_price(_field(row, "low")),
            volume=round_price(_field(row, "volume")),
            delivery_qty=round_price(_field(row, "delivery_qty")),
            delivery_pct=round_value(latest.delivery_pct),
            delivery_avg_20_pct=round_value(latest.delivery_avg_20),
            delivery_spike=latest.delivery_spike,
            week_52_high=round_price(_field(row, "week_52_high")),
            week_52_low=round_price(_field(row, "week_52_low")),
            pos_52w=round_value(latest.pos_52w),
        ),
        technicals=Technicals(
            rsi_14=round_value(_field(row, "rsi_14")),
            macd=round_value(_field(row, "macd")),
            macd_signal=round_value(_field(row, "macd_signal")),
            macd_hist=round_value(_field(row, "macd_hist")),
            sma_20=round_price(_field(row, "sma_20")),
            sma_50=round_price(_field(row, "sma_50")),
            sma_200=round_price(_field(row, "sma_200")),
            atr_14=round_price(_field(row, "atr_14")),
            volatility_20d_pct=round_value(pct(row.get("volatility_20d"))),
        ),
        model=model_for(t, stock.ticker) if include_predictions else None,
        forecasts=forecasts_for(wh, stock.ticker) if include_predictions else None,
        fundamentals=fundamentals,
        sentiment_daily=[
            SentimentDay(
                date=str(day["date"]),
                bullish=int(day["bullish_count"]),
                bearish=int(day["bearish_count"]),
                neutral=int(day["neutral_count"]),
                avg=round_value(day["avg_sentiment"]),
            )
            for _, day in sentiment_days.iterrows()
        ],
    )


# ---- history ---------------------------------------------------------------------------


def _own_rows(t: Snapshot, ticker: str, start: date | None, end: date | None) -> pd.DataFrame:
    """The ticker's own dated rows, one per date (the last wins), oldest first, within ``start..end`` inclusive.

    No row, no bar: sessions the ticker has no row on are never filled in. Nothing after the
    snapshot's latest session (``as_of``) is returned either, so history never outruns the rows.
    """
    frame = t.features.get(ticker)
    if frame is None or "date" not in frame.columns:
        return pd.DataFrame()
    rows = frame.dropna(subset=["date"])
    rows = rows.drop_duplicates("date", keep="last").sort_values("date")
    if t.as_of is not None:
        rows = rows[rows["date"] <= t.as_of]
    if start is not None:
        rows = rows[rows["date"] >= start.isoformat()]
    if end is not None:
        rows = rows[rows["date"] <= end.isoformat()]
    return rows


def _history_bar(row: pd.Series, s: Settings) -> HistoryBar:
    return HistoryBar(
        date=str(row["date"]),
        open=round_price(_field(row, "open")),
        high=round_price(_field(row, "high")),
        low=round_price(_field(row, "low")),
        close=round_price(_field(row, "close")),
        volume=round_price(_field(row, "volume")),
        delivery_pct=round_value(_field(row, "delivery_pct")),
        delivery_spike=_is_spike(_field(row, "delivery_spike"), s),
        avg_sentiment=round_value(_field(row, "avg_sentiment")),
        news_count=_field(row, "news_count"),
    )


def build_stock_history(
    wh: Warehouse, uni: Universe, s: Settings, symbol: str, start: date | None, end: date | None
) -> StockHistory | None:
    """The stock's own daily rows (``start..end`` inclusive), or None when it is not an enabled stock.

    ``as_of`` is the latest session of the same snapshot the bars come from.
    """
    stock = find_stock(uni, symbol, wh.market)
    if stock is None:
        return None
    t = load_snapshot(wh)
    rows = _own_rows(t, stock.ticker, start, end)
    return StockHistory(
        as_of=t.as_of,
        source=HISTORY_SOURCE,
        symbol=stock.symbol,
        bars=[_history_bar(row, s) for _, row in rows.iterrows()],
    )


def build_nifty_history(wh: Warehouse, start: date | None, end: date | None) -> IndexHistory:
    """The index's own daily closes (``start..end`` inclusive); a null close stays null."""
    t = load_snapshot(wh)
    rows = _own_rows(t, wh.market.index_ticker, start, end)
    return IndexHistory(
        as_of=t.as_of,
        source=HISTORY_SOURCE,
        bars=[CloseBar(date=str(row["date"]), close=round_price(_field(row, "close"))) for _, row in rows.iterrows()],
    )
