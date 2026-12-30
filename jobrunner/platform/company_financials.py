"""Read-side builders for company fundamentals, shareholding, and financial performance.

India's rules came first; these differ for the US (``market``):
- Every source label comes from the row it describes. A row without one gets no label, never India's ``NSE``.
- A company's quarters may end on any day (Apple's end on a Saturday), so four quarters in a row are recognised by
  their lengths and by each starting where the last one ended, not by month ends.
- A quarter filed twice with two last days is one quarter.
- A period worked out from the year and its other quarters (``revision`` "derived") says so.
- Ownership is a dated pair of percentages, not a quarterly filing, and may pass 100% (lent shares count twice).
Shares are all share classes together in units of this class, so shares x close and profit / shares hold for the US
too, as does leaving debt out for banks. There is no face value and, so far, no balance sheet: those stay missing.
"""

import calendar
from collections.abc import Mapping
from datetime import date
import re
from types import MappingProxyType
from typing import Literal, Optional

import pandas as pd

from config.markets import IN, Market
from jobrunner.platform.calc import num, round_price, round_value
from jobrunner.platform.schemas import (
    FinancialPerformanceResponse,
    FinancialPeriod,
    Fundamentals,
    ShareholdingQuarter,
    ShareholdingResponse,
    ShareholdingSnapshot,
    USShareholdingResponse,
)
from jobrunner.platform.universe import Universe, symbol_of
from jobrunner.platform.warehouse import Warehouse

SHAREHOLDING_SOURCE = "silver_shareholding"
RESULTS_SOURCE = "silver_financial_results"
PROFILE_SOURCE = "silver_company_profile"
MAX_PERF_QUARTERS = 20
MAX_PERF_YEARS = 10
DERIVED = "derived"  # the revision of a period worked out from others, not filed itself
_SOURCE_LABELS = {"yahoo": "Yahoo Finance", "yfinance": "Yahoo Finance", "sec": "SEC"}


def _text(value: object) -> Optional[str]:
    if value is None or pd.isna(value):
        return None
    s = str(value).strip()
    return s if s else None


def _source_label(row: Optional[pd.Series], market: Market, india: str) -> Optional[str]:
    """Whom to credit for a figure from this row: always the same for India, the row's own source elsewhere."""
    if market == IN:
        return india
    source = _text(row.get("source")) if row is not None else None
    return None if source is None else _SOURCE_LABELS.get(source.lower(), source)


def _iso_date(value: object) -> Optional[date]:
    s = _text(value)
    if s is None:
        return None
    try:
        return date.fromisoformat(s[:10])
    except ValueError:
        return None


def _by_ticker(frame: pd.DataFrame) -> Mapping[str, pd.DataFrame]:
    if frame is None or frame.empty or "ticker" not in frame.columns:
        return MappingProxyType({})
    return MappingProxyType({str(t): g for t, g in frame.groupby("ticker", observed=True)})


def load_shareholding_map(wh: Warehouse) -> Mapping[str, pd.DataFrame]:
    return wh.derived((SHAREHOLDING_SOURCE,), "shareholding_by_ticker", _by_ticker)


def load_results_map(wh: Warehouse) -> Mapping[str, pd.DataFrame]:
    return wh.derived((RESULTS_SOURCE,), "financial_results_by_ticker", _by_ticker)


def load_profiles_map(wh: Warehouse) -> Mapping[str, pd.DataFrame]:
    return wh.derived((PROFILE_SOURCE,), "company_profiles_by_ticker", _by_ticker)


def latest_profile_row(profiles: Mapping[str, pd.DataFrame], ticker: str) -> Optional[pd.Series]:
    frame = profiles.get(ticker)
    if frame is None or frame.empty:
        return None
    sort_cols = [c for c in ("as_of_date", "_ingested_at") if c in frame.columns]
    ordered = frame.sort_values(sort_cols, na_position="first") if sort_cols else frame
    return ordered.iloc[-1]


def _latest_revisions(df: pd.DataFrame, group_cols: tuple[str, ...]) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    work = df.copy()
    if "coverage" in work.columns:
        work = work[work["coverage"].isin(["complete", "partial"])]
    if work.empty:
        return work
    sort_cols = [c for c in ("published_at", "revision", "filing_id") if c in work.columns]
    if sort_cols:
        work = work.sort_values(sort_cols, na_position="first")
    return work.drop_duplicates(subset=list(group_cols), keep="last").reset_index(drop=True)


def _change_pair(current: Optional[float], prior: Optional[float]) -> tuple[Optional[float], Optional[float]]:
    if current is None or prior is None:
        return None, None
    delta = current - prior
    pct_change = None if prior == 0 else (delta / abs(prior)) * 100.0
    return round_price(delta), round_value(pct_change)


def _select_scope(df: pd.DataFrame) -> tuple[Optional[Literal["consolidated", "standalone"]], list[Literal["consolidated", "standalone"]]]:
    if df.empty or "consolidated" not in df.columns:
        return None, []
    has_cons = bool((df["consolidated"] == True).any())  # noqa: E712
    has_stand = bool((df["consolidated"] == False).any())  # noqa: E712
    available: list[Literal["consolidated", "standalone"]] = []
    if has_cons:
        available.append("consolidated")
    if has_stand:
        available.append("standalone")
    if has_cons:
        return "consolidated", available
    if has_stand:
        return "standalone", available
    return None, []


def _scope_frame(df: pd.DataFrame, scope: Literal["consolidated", "standalone"]) -> pd.DataFrame:
    want = scope == "consolidated"
    return df[df["consolidated"] == want].copy()


_BANK_RE = re.compile(r"\bbanks?\b", re.IGNORECASE)


def _is_bank_profile(profile_row: Optional[pd.Series]) -> bool:
    if profile_row is None or profile_row.empty:
        return False
    for col in ("basic_industry", "industry", "sector"):
        val = _text(profile_row.get(col))
        if val and _BANK_RE.search(val):
            return True
    return False


def _one_row_per_quarter(df: pd.DataFrame) -> pd.DataFrame:
    """Drop an older filing of a period with the same first day but another last day."""
    if df.empty or "period_start" not in df.columns:
        return df
    # _latest_revisions left the rows oldest filing first.
    again = df.duplicated(["period_start", "period_type", "consolidated"], keep="last") & df["period_start"].notna()
    return df[~again].reset_index(drop=True)


def _results(raw: pd.DataFrame, market: Market) -> pd.DataFrame:
    latest = _latest_revisions(raw, ("period_end", "period_type", "consolidated"))
    return latest if market == IN else _one_row_per_quarter(latest)


def _is_month_end(d: date) -> bool:
    return d.day == calendar.monthrange(d.year, d.month)[1]


def _consecutive_quarters(quarters_desc: pd.DataFrame, *, month_ends: bool = True) -> Optional[pd.DataFrame]:
    """Return the newest 4 consecutive same-scope quarters (descending) without gaps or overlaps.

    ``month_ends`` also wants every quarter to end with a month, three months after the one before it.
    """
    if quarters_desc.empty or len(quarters_desc) < 4:
        return None
    top4 = quarters_desc.head(4).copy()
    if "consolidated" in top4.columns:
        if not (top4["consolidated"].isin([True]).all() or top4["consolidated"].isin([False]).all()):
            return None
    end_dates = [_iso_date(v) for v in top4["period_end"]]
    if any(d is None for d in end_dates):
        return None
    start_dates = (
        [_iso_date(v) for v in top4["period_start"]]
        if "period_start" in top4.columns
        else [None] * 4
    )
    for i in range(4):
        end_d = end_dates[i]
        start_d = start_dates[i]
        assert end_d is not None
        if month_ends and not _is_month_end(end_d):
            return None
        if start_d is not None:
            span = (end_d - start_d).days + 1
            if not (80 <= span <= 100):
                return None
    for i in range(3):
        curr_end = end_dates[i]
        prev_end = end_dates[i + 1]
        assert curr_end is not None and prev_end is not None
        months_diff = (curr_end.year - prev_end.year) * 12 + (curr_end.month - prev_end.month)
        gap = (curr_end - prev_end).days
        if (month_ends and months_diff != 3) or not (75 <= gap <= 110):
            return None
        curr_start = start_dates[i]
        if curr_start is not None:
            offset = (curr_start - prev_end).days
            if not (1 <= offset <= 4):
                return None
    return top4


def _build_period_series(
    scoped: pd.DataFrame,
    period_type: Literal["quarter", "year"],
    max_rows: int,
    market: Market,
) -> list[FinancialPeriod]:
    if scoped.empty or "period_type" not in scoped.columns or "period_end" not in scoped.columns:
        return []
    sub = scoped[scoped["period_type"] == period_type].copy()
    if sub.empty:
        return []
    sub = sub.sort_values("period_end").reset_index(drop=True)

    # Index all rows by date so the first returned row can still compare against the preceding period outside the window.
    by_end_date: list[tuple[date, pd.Series]] = []
    for _, row in sub.iterrows():
        d = _iso_date(row.get("period_end"))
        if d is not None:
            by_end_date.append((d, row))

    min_gap, max_gap = (75, 110) if period_type == "quarter" else (340, 390)

    periods: list[FinancialPeriod] = []
    for idx, (end_d, row) in enumerate(by_end_date):
        prior_row: Optional[pd.Series] = None
        prior_end: Optional[str] = None
        for back in range(idx - 1, -1, -1):
            prev_d, cand = by_end_date[back]
            gap = (end_d - prev_d).days
            if min_gap <= gap <= max_gap:
                prior_row = cand
                prior_end = prev_d.isoformat()
                break
            if gap > max_gap:
                break

        revenue = num(row.get("total_income"))
        profit = num(row.get("profit"))
        prior_rev = num(prior_row.get("total_income")) if prior_row is not None else None
        prior_prof = num(prior_row.get("profit")) if prior_row is not None else None
        rev_chg, rev_pct = _change_pair(revenue, prior_rev)
        prof_chg, prof_pct = _change_pair(profit, prior_prof)

        periods.append(
            FinancialPeriod(
                period_start=_text(row.get("period_start")),
                period_end=end_d.isoformat(),
                published_at=_text(row.get("published_at")),
                revenue=round_price(revenue),
                profit=round_price(profit),
                revenue_change=rev_chg,
                revenue_change_pct=rev_pct,
                profit_change=prof_chg,
                profit_change_pct=prof_pct,
                comparison_end=prior_end,
                source=(_text(row.get("source")) or "NSE") if market == IN else _source_label(row, market, "") or "Unknown",
                derived=True if market != IN and _text(row.get("revision")) == DERIVED else None,
            )
        )
    return periods[-max_rows:]


def build_shareholding(
    wh: Warehouse,
    uni: Universe,
    symbol: str,
    *,
    limit: int = 20,
) -> Optional[ShareholdingResponse | USShareholdingResponse]:
    wanted = symbol_of(symbol.strip().upper())
    stock = next((s for s in uni.stocks if s.symbol == wanted), None)
    if stock is None:
        return None
    sh_map = load_shareholding_map(wh)
    raw = sh_map.get(stock.ticker, pd.DataFrame())
    if wh.market != IN:
        return _snapshots(stock.symbol, raw, wh.market, limit)
    latest = _latest_revisions(raw, ("quarter_end",))
    if latest.empty:
        return ShareholdingResponse(symbol=stock.symbol, source=SHAREHOLDING_SOURCE, quarters=[])

    latest = latest.sort_values("quarter_end", ascending=False).head(max(1, min(48, limit)))
    quarters = [
        ShareholdingQuarter(
            quarter_end=str(row["quarter_end"]),
            published_at=_text(row.get("published_at")),
            promoters_pct=round_value(num(row.get("promoters_pct"))),
            dii_pct=round_value(num(row.get("dii_pct"))),
            fii_pct=round_value(num(row.get("fii_pct"))),
            public_pct=round_value(num(row.get("public_pct"))),
            mutual_funds_pct=round_value(num(row.get("mutual_funds_pct"))),
            government_pct=round_value(num(row.get("government_pct"))),
            coverage=_text(row.get("coverage")) or "partial",
            source=_text(row.get("source")) or "NSE",
        )
        for _, row in latest.iterrows()
        if _text(row.get("quarter_end")) is not None
    ]
    return ShareholdingResponse(symbol=stock.symbol, source=SHAREHOLDING_SOURCE, quarters=quarters)


def _snapshots(symbol: str, raw: pd.DataFrame, market: Market, limit: int) -> USShareholdingResponse:
    """Yahoo's ownership percentages by the day they were read, newest first, exactly as reported."""
    if raw.empty or "as_of_date" not in raw.columns:
        return USShareholdingResponse(symbol=symbol, source=SHAREHOLDING_SOURCE, snapshots=[])
    rows = raw.dropna(subset=["as_of_date"]).sort_values("as_of_date", ascending=False).drop_duplicates("as_of_date")
    rows = rows.head(limit)
    source = _source_label(rows.iloc[0], market, "") if len(rows) else None
    return USShareholdingResponse(
        symbol=symbol,
        source=source or SHAREHOLDING_SOURCE,
        snapshots=[
            ShareholdingSnapshot(
                as_of=str(row["as_of_date"])[:10],
                insiders_pct=round_value(num(row.get("insiders_pct"))),
                institutions_pct=round_value(num(row.get("institutions_pct"))),
            )
            for _, row in rows.iterrows()
        ],
    )


def build_financial_performance(
    wh: Warehouse,
    uni: Universe,
    symbol: str,
) -> Optional[FinancialPerformanceResponse]:
    wanted = symbol_of(symbol.strip().upper())
    stock = next((s for s in uni.stocks if s.symbol == wanted), None)
    if stock is None:
        return None
    res_map = load_results_map(wh)
    raw = res_map.get(stock.ticker, pd.DataFrame())
    valid = _results(raw, wh.market)
    scope, available = _select_scope(valid)
    if scope is None:
        return FinancialPerformanceResponse(
            symbol=stock.symbol,
            source=RESULTS_SOURCE,
            scope=None,
            available_scopes=available,
            quarters=[],
            years=[],
        )
    scoped = _scope_frame(valid, scope)
    filer = None if wh.market == IN else _source_label(scoped.iloc[-1], wh.market, "")
    return FinancialPerformanceResponse(
        symbol=stock.symbol,
        source=filer or RESULTS_SOURCE,
        scope=scope,
        available_scopes=available,
        quarters=_build_period_series(scoped, "quarter", MAX_PERF_QUARTERS, wh.market),
        years=_build_period_series(scoped, "year", MAX_PERF_YEARS, wh.market),
    )


def build_fundamentals(
    *,
    close: Optional[float],
    price_as_of: Optional[str],
    yahoo_row: Optional[pd.Series],
    profile_row: Optional[pd.Series],
    results_df: Optional[pd.DataFrame],
    market: Market = IN,
) -> Optional[Fundamentals]:
    """Build extended Fundamentals combining the filed profile/results with Yahoo fallbacks.

    ``metric_sources`` names whom each figure comes from. A US figure whose row names no source is left out of it.
    """
    has_yahoo = yahoo_row is not None and not yahoo_row.empty
    has_profile = profile_row is not None and not profile_row.empty
    res_valid = _results(results_df if results_df is not None else pd.DataFrame(), market)
    has_results = not res_valid.empty
    if not (has_yahoo or has_profile or has_results):
        return None

    metric_sources: dict[str, Optional[str]] = {}
    scope, _ = _select_scope(res_valid) if has_results else (None, [])
    scoped = _scope_frame(res_valid, scope) if scope is not None else pd.DataFrame()

    filed_by = _source_label(scoped.iloc[-1] if len(scoped) else None, market, "NSE")
    profile_by = _source_label(profile_row if has_profile else None, market, "NSE")
    yahoo_by = _source_label(yahoo_row if has_yahoo else None, market, "Yahoo")

    # TTM calculations from 4 consecutive quarters.
    ttm_end: Optional[str] = None
    ttm_profit: Optional[float] = None
    ttm_income: Optional[float] = None
    if not scoped.empty and "period_type" in scoped.columns:
        q_df = scoped[scoped["period_type"] == "quarter"].sort_values("period_end", ascending=False)
        top4 = _consecutive_quarters(q_df, month_ends=market == IN)
        if top4 is not None:
            profits = [num(v) for v in top4["profit"]] if "profit" in top4.columns else []
            if len(profits) == 4 and all(p is not None for p in profits):
                ttm_profit = sum(p for p in profits if p is not None)
                ttm_end = _text(top4.iloc[0].get("period_end"))
                metric_sources["net_income"] = filed_by
            incomes = [num(v) for v in top4["total_income"]] if "total_income" in top4.columns else []
            if len(incomes) == 4 and all(inc is not None for inc in incomes):
                ttm_income = sum(inc for inc in incomes if inc is not None)
                metric_sources["revenue"] = filed_by

    # Latest balance sheet row (prefer most recent row with equity or owners_equity).
    balance_as_of: Optional[str] = None
    latest_equity: Optional[float] = None
    latest_owners_equity: Optional[float] = None
    latest_debt: Optional[float] = None
    filing_face_value: Optional[float] = None
    if not scoped.empty:
        ordered = scoped.sort_values("period_end", ascending=False)
        for _, r in ordered.iterrows():
            fv = num(r.get("face_value"))
            if filing_face_value is None and fv is not None and fv > 0:
                filing_face_value = fv
            eq = num(r.get("equity"))
            oeq = num(r.get("owners_equity"))
            if balance_as_of is None and (eq is not None or oeq is not None):
                balance_as_of = _text(r.get("period_end"))
                latest_equity = eq
                latest_owners_equity = oeq
                latest_debt = num(r.get("total_debt"))

    profile_as_of = _text(profile_row.get("as_of_date")) if has_profile else None
    sector = _text(profile_row.get("sector")) if has_profile else None
    industry = (_text(profile_row.get("basic_industry")) or _text(profile_row.get("industry"))) if has_profile else None
    issued_shares = num(profile_row.get("issued_shares")) if has_profile else None
    if issued_shares is not None and issued_shares <= 0:
        issued_shares = None
    if issued_shares is not None:
        metric_sources["issued_shares"] = profile_by

    face_value = num(profile_row.get("face_value")) if has_profile else None
    if face_value is not None and face_value > 0:
        metric_sources["face_value"] = profile_by
    elif filing_face_value is not None:
        face_value = filing_face_value
        metric_sources["face_value"] = filed_by
    else:
        face_value = None

    # Market cap: close * issued_shares, then the profile's market_cap, then Yahoo market_cap.
    market_cap: Optional[float] = None
    if close is not None and close > 0 and issued_shares is not None:
        market_cap = close * issued_shares
        metric_sources["market_cap"] = "calculated"
    elif has_profile and num(profile_row.get("market_cap")) is not None:
        market_cap = num(profile_row.get("market_cap"))
        metric_sources["market_cap"] = profile_by
    elif has_yahoo and num(yahoo_row.get("market_cap")) is not None:
        market_cap = num(yahoo_row.get("market_cap"))
        metric_sources["market_cap"] = yahoo_by

    # EPS TTM: TTM profit / current issued shares, else Yahoo fallback.
    eps: Optional[float] = None
    if ttm_profit is not None and issued_shares is not None:
        eps = ttm_profit / issued_shares
        metric_sources["eps"] = filed_by
    elif has_yahoo and num(yahoo_row.get("eps")) is not None:
        eps = num(yahoo_row.get("eps"))
        metric_sources["eps"] = yahoo_by

    # P/E TTM: close / positive EPS, else positive Yahoo P/E only when EPS is unknown or positive.
    pe: Optional[float] = None
    if eps is not None and eps <= 0:
        pe = None  # Zero or negative EPS leaves P/E null (never borrow Yahoo P/E over an actual loss).
    elif close is not None and close > 0 and eps is not None:
        pe = close / eps
        metric_sources["pe"] = "calculated"
    elif has_yahoo:
        y_pe = num(yahoo_row.get("pe_ratio"))
        if y_pe is not None and y_pe > 0:
            pe = y_pe
            metric_sources["pe"] = yahoo_by

    # Book value: latest positive owners_equity (or equity) / current issued shares.
    book_value: Optional[float] = None
    bv_equity = latest_owners_equity if (latest_owners_equity is not None and latest_owners_equity > 0) else latest_equity
    if bv_equity is not None and bv_equity > 0 and issued_shares is not None:
        book_value = bv_equity / issued_shares
        metric_sources["book_value"] = filed_by

    # P/B: close / positive book_value, else Yahoo P/B.
    pb: Optional[float] = None
    if close is not None and close > 0 and book_value is not None and book_value > 0:
        pb = close / book_value
        metric_sources["pb"] = "calculated"
    elif has_yahoo and num(yahoo_row.get("pb_ratio")) is not None:
        pb = num(yahoo_row.get("pb_ratio"))
        metric_sources["pb"] = yahoo_by

    # ROE: 100 * TTM total profit / latest positive equity.
    roe_pct: Optional[float] = None
    roe_equity = latest_equity if (latest_equity is not None and latest_equity > 0) else latest_owners_equity
    if ttm_profit is not None and roe_equity is not None and roe_equity > 0:
        roe_pct = (ttm_profit / roe_equity) * 100.0
        metric_sources["roe_pct"] = filed_by

    # Debt to equity: omitted for banks (deposits are not debt); otherwise Yahoo first, then the filed total_debt.
    debt_to_equity: Optional[float] = None
    if not _is_bank_profile(profile_row):
        y_de = num(yahoo_row.get("debt_to_equity")) if has_yahoo else None
        if y_de is not None:
            debt_to_equity = y_de / 100.0
            metric_sources["debt_to_equity"] = yahoo_by
        elif latest_debt is not None and latest_equity is not None and latest_equity > 0:
            debt_to_equity = latest_debt / latest_equity
            metric_sources["debt_to_equity"] = filed_by

    # Revenue and net income.
    revenue = ttm_income if ttm_income is not None else (num(yahoo_row.get("revenue")) if has_yahoo else None)
    if revenue is not None and "revenue" not in metric_sources:
        metric_sources["revenue"] = yahoo_by
    net_income = ttm_profit if ttm_profit is not None else (num(yahoo_row.get("net_income")) if has_yahoo else None)
    if net_income is not None and "net_income" not in metric_sources:
        metric_sources["net_income"] = yahoo_by

    # Profit margin %.
    profit_margin_pct: Optional[float] = None
    if ttm_profit is not None and ttm_income is not None and ttm_income > 0:
        profit_margin_pct = (ttm_profit / ttm_income) * 100.0
        metric_sources["profit_margin_pct"] = filed_by
    elif has_yahoo and num(yahoo_row.get("profit_margin")) is not None:
        profit_margin_pct = num(yahoo_row.get("profit_margin"))
        metric_sources["profit_margin_pct"] = yahoo_by

    dividend_yield_pct = num(yahoo_row.get("dividend_yield")) if has_yahoo else None
    if dividend_yield_pct is not None:
        metric_sources["dividend_yield_pct"] = yahoo_by

    period = ttm_end or balance_as_of or (_text(yahoo_row.get("period")) if has_yahoo else None)

    return Fundamentals(
        period=period,
        pe=round_value(pe),
        pb=round_value(pb),
        eps=round_value(eps),
        market_cap=round_price(market_cap),
        dividend_yield_pct=round_value(dividend_yield_pct),
        profit_margin_pct=round_value(profit_margin_pct),
        debt_to_equity=round_value(debt_to_equity),
        revenue=round_price(revenue),
        net_income=round_price(net_income),
        scope=scope,
        price_as_of=price_as_of,
        ttm_end=ttm_end,
        balance_as_of=balance_as_of,
        profile_as_of=profile_as_of,
        industry=industry,
        sector=sector,
        roe_pct=round_value(roe_pct),
        book_value=round_value(book_value),
        face_value=round_value(face_value),
        issued_shares=round_price(issued_shares),
        metric_sources={name: by for name, by in metric_sources.items() if by is not None},
    )
