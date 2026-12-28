"""One portfolio's overview: what it is worth at the latest prices, and how it moved.

Only real closes and NAVs from the warehouse are used. Every holding is valued at its own latest price, and that date
travels with it: funds publish a day's NAV after the market data is loaded, so theirs is often a day behind. A holding
without a recent price is left out of every total and says why. The chart prices today's holdings on past days; it
is not the account's history, because an uploaded file doesn't say when anything was bought.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta

import pandas as pd

from jobrunner.platform.calc import (
    dated,
    empty_returns,
    num,
    returns_by_range,
    round_price,
    round_returns,
    round_value,
    spark_30,
)
from jobrunner.platform.funds import fund_series
from jobrunner.platform.logos import logos_for
from jobrunner.platform.market import model_overview, news_counts, ranked_by_news, sentiment_overview
from jobrunner.platform.schemas import (
    HoldingRow,
    PortfolioBreadth,
    PortfolioChart,
    PortfolioDay,
    PortfolioOverview,
    PortfolioPnl,
    PortfolioPoint,
)
from jobrunner.platform.stock_rows import Snapshot, load_snapshot, sentiment_day_rows
from jobrunner.platform.universe import Universe, UniverseStock, symbol_of
from jobrunner.platform.warehouse import Warehouse
from jobrunner.portfolio_store import Holding

MAX_PRICE_AGE_DAYS = 10  # an older price is history, not what the holding is worth
CARRY_SESSIONS = 5  # how long the chart carries a price over days it has none for (fund holidays, late NAVs)
PRICE_DP = 4


@dataclass(frozen=True)
class _Priced:
    holding: Holding
    prices: pd.Series  # known closes or NAVs by date, oldest first
    raw_prices: pd.Series  # raw closes or NAVs with NaNs kept, for 2D session lookup
    price: float | None  # the latest one, when it is recent
    price_date: date | None
    previous: float | None  # the price before it, when that is recent too
    reason: str | None  # why there is no price

    @property
    def value(self) -> float | None:
        return None if self.price is None else self.price * self.holding.quantity

    @property
    def day_change(self) -> float | None:
        return None if self.price is None or self.previous is None else (
            (self.price - self.previous) * self.holding.quantity)

    @property
    def pnl(self) -> float | None:
        return None if self.value is None or self.holding.cost is None else self.value - self.holding.cost


def _raw_prices(wh: Warehouse, t: Snapshot, holding: Holding) -> pd.Series:
    if holding.scheme_code is not None:
        return fund_series(wh, holding.scheme_code)
    frame = t.features.get(holding.ticker or "")
    if frame is None or "close" not in frame.columns:
        return pd.Series(dtype=float)
    series = dated(frame.dropna(subset=["date"]), "close")
    series = series[~series.index.duplicated(keep="last")]
    if t.as_of is not None:
        series = series[series.index <= date.fromisoformat(t.as_of)]
    return series


def _priced(holding: Holding, raw_prices: pd.Series, today: date | None, tracking: str) -> _Priced:
    prices = raw_prices[raw_prices > 0].dropna()
    if prices.empty:
        reason = "waiting" if tracking == "configured" else "not_tracked"
        return _Priced(holding, prices, raw_prices, None, None, None, reason)
    last: date = prices.index[-1]
    if today is not None and (today - last).days > MAX_PRICE_AGE_DAYS:
        return _Priced(holding, prices, raw_prices, None, last, None, "old_price")
    previous = None
    if len(prices) > 1 and (last - prices.index[-2]).days <= MAX_PRICE_AGE_DAYS:
        previous = num(prices.iloc[-2])
    return _Priced(holding, prices, raw_prices, num(prices.iloc[-1]), last, previous, None)


def _total(values: Sequence[float | None]) -> float | None:
    known = [v for v in values if v is not None]
    return sum(known) if known else None


def _share(part: float | None, whole: float | None) -> float | None:
    return None if part is None or not whole or whole <= 0 else part / whole * 100


def _chart(priced: Sequence[_Priced], t: Snapshot) -> PortfolioChart:
    """The value of today's holdings over the last year, from the first day all of them have a price."""
    empty = PortfolioChart(points=[], counted=len(priced), limited_by=None)
    if not priced:
        return empty
    days = t.calendar if len(t.calendar) else pd.Index(sorted({d for p in priced for d in p.prices.index}), dtype=object)
    end: date = days[-1]
    days = days[days >= end - timedelta(days=366)]
    total = pd.Series(0.0, index=days)
    for p in priced:
        every_day = pd.Index(sorted({*days, *p.prices.index}), dtype=object)
        carried = p.prices.reindex(every_day).ffill(limit=CARRY_SESSIONS).reindex(days)
        total = total + carried * p.holding.quantity
    known = total.dropna()
    if len(known) < 2:
        return empty
    total = total[total.index >= known.index[0]]
    youngest = max(priced, key=lambda p: p.prices.index[0])
    nifty = t.nifty.reindex(total.index) if t.has_nifty else pd.Series(index=total.index, dtype=float)
    return PortfolioChart(
        points=[PortfolioPoint(date=day.isoformat(), value=round_price(value), nifty=round_price(nifty.get(day)))
                for day, value in total.items()],
        counted=len(priced),
        limited_by=youngest.holding.name if youngest.prices.index[0] > days[0] else None,
    )


def _holding_returns(p: _Priced, t: Snapshot, day_pct: float | None) -> dict:
    if p.price is None or p.price_date is None:
        return empty_returns()
    raw = p.raw_prices[p.raw_prices.index <= p.price_date]
    if p.holding.scheme_code is None and len(t.calendar) and p.price_date in t.calendar:
        session_series = raw.reindex(t.calendar[t.calendar <= p.price_date])
    else:
        session_series = raw
    return round_returns(returns_by_range(p.prices, ret_1d=day_pct, session_series=session_series))


def _row(p: _Priced, total: float | None, tracking: str, logos: Mapping[str, str], t: Snapshot) -> HoldingRow:
    h = p.holding
    day_pct_raw = None if p.previous is None or p.price is None else (p.price / p.previous - 1) * 100
    return HoldingRow(
        key=h.key, type=h.kind, name=h.name, ticker=h.ticker,
        symbol=symbol_of(h.ticker) if h.ticker else None, scheme_code=h.scheme_code,
        logo_url=logos.get(h.ticker or ""),
        quantity=h.quantity, cost=round_price(h.cost),
        average_cost=None if h.cost is None else round(h.cost / h.quantity, PRICE_DP),
        price=None if p.price is None else round(p.price, PRICE_DP),
        price_date=None if p.price_date is None else p.price_date.isoformat(),
        value=round_price(p.value), weight_pct=round_value(_share(p.value, total)),
        day_change=round_price(p.day_change),
        day_pct=round_value(day_pct_raw),
        returns_pct=_holding_returns(p, t, day_pct_raw),
        pnl=round_price(p.pnl), pnl_pct=round_value(_share(p.pnl, h.cost)),
        spark_30=[round_price(v) for v in spark_30(p.prices)],
        tracking=tracking, reason=p.reason,
    )


def build_portfolio_overview(
    wh: Warehouse, holdings: Sequence[Holding], tracking: Mapping[str, str], *, include_predictions: bool
) -> PortfolioOverview:
    """``tracking`` maps each holding's key to its state (see ``tracking.tracking_states``)."""
    t = load_snapshot(wh)
    raw_series = {h.key: _raw_prices(wh, t, h) for h in holdings}
    ends = [clean.index[-1] for s in raw_series.values() if len(clean := s[s > 0].dropna())]
    today = date.fromisoformat(t.as_of) if t.as_of is not None else max(ends, default=None)
    everything = [_priced(h, raw_series[h.key], today, tracking[h.key]) for h in holdings]
    priced = [p for p in everything if p.price is not None]
    total = _total([p.value for p in priced])

    moved = [p for p in priced if p.day_change is not None]
    base = _total([p.previous * p.holding.quantity for p in moved if p.previous is not None])
    day_change = _total([p.day_change for p in moved])
    costed = [p for p in priced if p.pnl is not None]
    cost = _total([p.holding.cost for p in costed])
    pnl = _total([p.pnl for p in costed])
    dates = {kind: max((p.price_date for p in priced if (p.holding.scheme_code is not None) == fund), default=None)
             for kind, fund in (("stocks", False), ("funds", True))}

    stocks = [UniverseStock(h.ticker, symbol_of(h.ticker), h.name) for h in holdings if h.ticker]
    uni = Universe(stocks=sorted(stocks, key=lambda s: s.symbol), fund_codes=[])
    days = sentiment_day_rows(t, [s.ticker for s in uni.stocks])
    logos = logos_for(wh)
    rows = [_row(p, total, tracking[p.holding.key], logos, t) for p in everything]
    rows.sort(key=lambda r: (r.value is None, -(r.value or 0), r.name.casefold()))
    return PortfolioOverview(
        as_of=t.as_of,
        stock_date=dates["stocks"].isoformat() if dates["stocks"] else None,
        fund_date=dates["funds"].isoformat() if dates["funds"] else None,
        holdings_total=len(everything), holdings_priced=len(priced),
        value=round_price(total),
        day=PortfolioDay(change=round_price(day_change), pct=round_value(_share(day_change, base)), counted=len(moved)),
        pnl=PortfolioPnl(amount=round_price(pnl), pct=round_value(_share(pnl, cost)), cost=round_price(cost),
                         counted=len(costed)),
        breadth=PortfolioBreadth(
            up=sum(p.day_change > 0 for p in moved), down=sum(p.day_change < 0 for p in moved),
            unchanged=sum(p.day_change == 0 for p in moved), missing=len(everything) - len(moved)),
        chart=_chart(priced, t),
        sentiment=sentiment_overview(days, t, ranked_by_news(news_counts(days, t, uni))) if uni.stocks else None,
        model=model_overview(t, uni) if include_predictions and uni.stocks else None,
        holdings=rows,
    )
