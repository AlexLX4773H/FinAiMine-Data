"""The Markets home page: one overview built from a single warehouse snapshot.

``as_of``, the stock rows, the Nifty block and the sentiment counts all come from the same
``Snapshot``, so they describe the same latest session. Everything per-stock is reused from
``jobrunner.platform.stock_rows`` (rows, the one model rule, the one "day with sentiment data" rule).
"""

import statistics

import pandas as pd

from config import indexes
from jobrunner.config import Settings
from jobrunner.platform.calc import num, prev_value, round_price, round_value, window_return_pct
from jobrunner.platform.schemas import (
    Breadth,
    CloseBar,
    CoveredSymbol,
    DayCounts,
    IndexOverview,
    MapEntry,
    MarketOverview,
    Movers,
    NiftyOverview,
    OverviewModel,
    SentimentCounts,
    SentimentOverview,
    StockRow,
    TopEstimate,
)
from jobrunner.platform.stock_rows import (
    SENTIMENT_COUNTS,
    Snapshot,
    StockView,
    load_snapshot,
    map_returns_for,
    model_for,
    nifty_quote,
    on_calendar,
    sentiment_day_rows,
    stock_source,
    strip_row_predictions,
    views_for,
)
from jobrunner.platform.universe import Universe
from jobrunner.platform.warehouse import Warehouse

MOVERS_LIMIT = 10
TOP_ESTIMATES_LIMIT = 5
MOST_COVERED_LIMIT = 5
OVERVIEW_SENTIMENT_DAYS = 14


# ---- nifty -----------------------------------------------------------------------------


def _nifty_bars(t: Snapshot) -> list[CloseBar]:
    """The Nifty's sessions from one year before the latest one, oldest first (a null close stays null)."""
    if t.as_of is None or not t.has_nifty:
        return []
    cutoff = (pd.Timestamp(t.as_of) - pd.DateOffset(years=1)).date()
    window = t.nifty[t.nifty.index >= cutoff]
    return [CloseBar(date=day.isoformat(), close=round_price(close)) for day, close in window.items()]


def _nifty(t: Snapshot) -> NiftyOverview:
    close, change = nifty_quote(t)
    return NiftyOverview(
        close=close,
        change=change,
        change_pct=round_value(t.nifty_ret_1d),
        date=t.as_of if close is not None else None,
        bars_1y=_nifty_bars(t),
    )


def _bars_1y(series: pd.Series, as_of: str | None) -> list[CloseBar]:
    if as_of is None or series.empty:
        return []
    cutoff = (pd.Timestamp(as_of) - pd.DateOffset(years=1)).date()
    window = series[series.index >= cutoff]
    return [CloseBar(date=day.isoformat(), close=round_price(close)) for day, close in window.items()]


def _index_overviews(wh: Warehouse, t: Snapshot) -> list[IndexOverview]:
    """One entry per registry index of the country whose ticker has rows in the warehouse."""
    out: list[IndexOverview] = []
    for spec in indexes.indexes_for(wh.market.id):
        if spec.ticker not in t.features:
            continue
        if spec.ticker == wh.market.index_ticker:
            base = _nifty(t)
        else:
            series = on_calendar(t.features[spec.ticker], "close", t.calendar)
            raw_close = num(series.iloc[-1]) if len(series) else None
            if raw_close is None:
                close = change = None
            else:
                prev = prev_value(series)
                close = round_price(raw_close)
                change = round_price(None if prev is None else raw_close - prev)
            base = NiftyOverview(
                close=close,
                change=change,
                change_pct=round_value(window_return_pct(series, days=1)),
                date=t.as_of if close is not None else None,
                bars_1y=_bars_1y(series, t.as_of),
            )
        out.append(IndexOverview(id=spec.id, name=spec.label, **base.model_dump()))
    return out


# ---- movers and breadth ----------------------------------------------------------------


def _sorted_moves(rows: list[StockRow], *, up: bool) -> list[StockRow]:
    """Rows that gained (``up``) or lost on the day, biggest move first, ties by symbol; nulls never move."""
    moved = [(r.ret_1d_pct, r) for r in rows if r.ret_1d_pct is not None]
    chosen = [(x, r) for x, r in moved if (x > 0 if up else x < 0)]
    chosen.sort(key=lambda pair: (-pair[0] if up else pair[0], pair[1].symbol))
    return [r for _, r in chosen[:MOVERS_LIMIT]]


def _breadth(rows: list[StockRow]) -> Breadth:
    up = sum(1 for r in rows if r.ret_1d_pct is not None and r.ret_1d_pct > 0)
    down = sum(1 for r in rows if r.ret_1d_pct is not None and r.ret_1d_pct < 0)
    return Breadth(
        up=up,
        down=down,
        unchanged=sum(r.ret_1d_pct == 0 for r in rows),
        missing=sum(r.ret_1d_pct is None for r in rows),
        delivery_spikes=sum(1 for r in rows if r.delivery_spike),
    )


def _delivery_spikes(views: tuple[StockView, ...]) -> list[StockRow]:
    """Spiking rows, highest warehouse ratio first (not a rounded figure), ties by symbol.

    A row is only flagged when it has a ratio, so every spiking view carries one.
    """
    spiking = [v for v in views if v.row.delivery_spike]
    spiking.sort(key=lambda v: (-v.delivery_ratio, v.row.symbol))
    return [v.row for v in spiking[:MOVERS_LIMIT]]


# ---- news and sentiment ----------------------------------------------------------------


def news_counts(days: pd.DataFrame, t: Snapshot, uni: Universe) -> dict[str, int]:
    """symbol -> latest-session ``news_count`` (a valid sentiment day only); no or zero news is left out."""
    symbol_of_ticker = {st.ticker: st.symbol for st in uni.stocks}
    counts: dict[str, int] = {}
    for _, day in days[days["date"] == t.as_of].iterrows():
        count = num(day["news_count"])
        if count is not None and count > 0:
            counts[symbol_of_ticker[day["ticker"]]] = int(count)
    return counts


def ranked_by_news(counts: dict[str, int]) -> list[tuple[str, int]]:
    return sorted(counts.items(), key=lambda item: (-item[1], item[0]))


def _counts_of(row: pd.Series) -> SentimentCounts:
    return SentimentCounts(
        bullish=int(row["bullish_count"]), bearish=int(row["bearish_count"]), neutral=int(row["neutral_count"])
    )


def sentiment_overview(days: pd.DataFrame, t: Snapshot, ranked: list[tuple[str, int]]) -> SentimentOverview:
    """``days`` are the enabled stocks' valid sentiment days, none dated after ``as_of``; ``ranked`` is by news."""
    daily = days.groupby("date")[SENTIMENT_COUNTS].sum().sort_index()
    # The schema makes the counts ints, so a session with no sentiment rows is 0/0/0.
    last = _counts_of(daily.loc[t.as_of]) if t.as_of in daily.index else SentimentCounts(bullish=0, bearish=0, neutral=0)
    return SentimentOverview(
        last_session=last,
        daily_14=[
            DayCounts(date=str(day), **_counts_of(row).model_dump())
            for day, row in daily.tail(OVERVIEW_SENTIMENT_DAYS).iterrows()
        ],
        most_covered=[CoveredSymbol(symbol=symbol, count=count) for symbol, count in ranked[:MOST_COVERED_LIMIT]],
    )


# ---- the model block -------------------------------------------------------------------


def _top(estimates: list[TopEstimate], *, up: bool) -> list[TopEstimate]:
    """Positive estimates largest first, or negative ones most negative first; ties by symbol."""
    chosen = [e for e in estimates if (e.predicted_return_pct > 0 if up else e.predicted_return_pct < 0)]
    chosen.sort(key=lambda e: (-e.predicted_return_pct if up else e.predicted_return_pct, e.symbol))
    return chosen[:TOP_ESTIMATES_LIMIT]


def _median(values: list[float | None]) -> float | None:
    present = [v for v in values if v is not None]
    return round_value(statistics.median(present)) if present else None


def model_overview(t: Snapshot, uni: Universe) -> OverviewModel:
    """Every enabled stock's latest prediction that passes the one model rule (``model_for``)."""
    eligible = [(st, m) for st in uni.stocks if (m := model_for(t, st.ticker)) is not None]
    beating = [(st, m) for st, m in eligible if m.beats_baseline]
    estimates = [
        TopEstimate(
            symbol=st.symbol, name=st.name, predicted_return_pct=m.predicted_return_pct, implied_close=m.implied_close
        )
        for st, m in eligible
    ]
    return OverviewModel(
        as_of_date=max((m.as_of_date for _, m in eligible), default=None),
        rows_total=len(eligible),
        rows_beating=len(beating),
        test_direction_accuracy_pct=_median([m.test_direction_accuracy_pct for _, m in eligible]),
        baseline_direction_accuracy_pct=_median([m.baseline_direction_accuracy_pct for _, m in eligible]),
        top_up=_top(estimates, up=True),
        top_down=_top(estimates, up=False),
    )


# ---- the response ----------------------------------------------------------------------


def build_market_overview(
    wh: Warehouse, uni: Universe, s: Settings, *, include_predictions: bool = True
) -> MarketOverview:
    t = load_snapshot(wh)
    views = views_for(wh, t, uni, s)
    if not include_predictions:
        views = tuple(StockView(row=strip_row_predictions(v.row), delivery_ratio=v.delivery_ratio) for v in views)
    rows = [v.row for v in views]
    days = wh.memo(
        "overview_sentiment", (t.versions, tuple(uni.stocks)),
        lambda: sentiment_day_rows(t, [st.ticker for st in uni.stocks]),
    )
    ranked = ranked_by_news(news_counts(days, t, uni))
    by_symbol = {r.symbol: r for r in rows}
    returns_by_ticker = map_returns_for(wh, t, [r.ticker for r in rows])
    maps = wh.derived(
        ("operations_stocks",), "map_membership",
        lambda stocks: {row.ticker: list(row.indexes) for row in stocks.itertuples() if row.indexes is not None},
    )
    return MarketOverview(
        as_of=t.as_of,
        source=stock_source(include_predictions),
        nifty=_nifty(t),
        indexes=_index_overviews(wh, t),
        breadth=_breadth(rows),
        movers=Movers(
            gainers=_sorted_moves(rows, up=True),
            losers=_sorted_moves(rows, up=False),
            delivery_spikes=_delivery_spikes(views),
            most_news=[by_symbol[symbol] for symbol, _ in ranked[:MOVERS_LIMIT]],
        ),
        map=[
            MapEntry(
                maps=maps.get(r.ticker),
                symbol=r.symbol,
                name=r.name,
                market_cap=r.market_cap,
                ret_1d_pct=r.ret_1d_pct,
                returns_pct=dict(returns_by_ticker[r.ticker]),
            )
            for r in rows
        ],
        sentiment=sentiment_overview(days, t, ranked),
        model=wh.memo("overview_model", (t.versions, tuple(uni.stocks)), lambda: model_overview(t, uni))
        if include_predictions else None,
    )
