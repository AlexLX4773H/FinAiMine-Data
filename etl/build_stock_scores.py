"""Build gold_piotroski_scores and gold_magic_formula_ranks from stored annual statements.

The scoring functions (``compute_piotroski_scores`` and ``compute_magic_formula_ranks``)
are pure (frames in, frames out, inputs never mutated) and vectorised.
"""

import argparse
import datetime
import logging
import sys
from typing import Dict, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from config import settings, store
from config.market_args import require_market
from config.markets import Market
from config.spark_config import read_delta_table, write_delta_table
from etl import run_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

SCORES_SOURCE = "stock_scores"
PIOTROSKI_CHECKS: Tuple[str, ...] = (
    "profit",
    "cash_flow",
    "roa_up",
    "cash_over_profit",
    "debt_down",
    "liquidity_up",
    "no_new_shares",
    "margin_up",
    "turnover_up",
)
PIOTROSKI_COLS: Tuple[str, ...] = (
    "ticker",
    "period_end",
    "known_from",
    "known_from_estimated",
    "score",
    *PIOTROSKI_CHECKS,
    "computed_at",
    "_run_id",
)
MAGIC_COLS: Tuple[str, ...] = (
    "date",
    "ticker",
    "period_end",
    "rank",
    "ranked",
    "earnings_yield",
    "return_on_capital",
    "earnings_yield_rank",
    "return_on_capital_rank",
    "computed_at",
    "_run_id",
)

EXCLUDED_SECTORS_IN = frozenset({"financial services", "power"})
EXCLUDED_SECTORS_US = frozenset({"financial services", "utilities"})

KNOWN_FROM_LAG_DAYS_IN = 60
KNOWN_FROM_LAG_DAYS_US = 90
MIN_YEAR_GAP_DAYS = 350
MAX_YEAR_GAP_DAYS = 380
STALE_MONTHS = 18

MIN_MAGIC_STOCKS = 10
FX_WINDOW_DAYS = 365
MIN_FX_DAYS = 200
MAX_END_FX_AGE_DAYS = 7
MARKET_CAP_FACTOR = 2.0
MAX_CLOSE_AGE_DAYS = 7  # a bar that arrives late must not drop its stock from the ranking

_MONTH_DAYS = np.array([0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31], dtype=np.int64)


def excluded_sectors_for(market_id: str) -> frozenset[str]:
    """Lower-cased sector names excluded from the Magic Formula for a country."""
    return EXCLUDED_SECTORS_US if market_id == "US" else EXCLUDED_SECTORS_IN


def _empty_piotroski() -> pd.DataFrame:
    dtypes: Dict[str, str] = {
        "ticker": "string",
        "period_end": "string",
        "known_from": "string",
        "known_from_estimated": "boolean",
        "score": "Int64",
        "computed_at": "string",
        "_run_id": "string",
    }
    for col in PIOTROSKI_CHECKS:
        dtypes[col] = "boolean"
    return pd.DataFrame({col: pd.Series(dtype=dtypes[col]) for col in PIOTROSKI_COLS})


def _empty_magic() -> pd.DataFrame:
    dtypes: Dict[str, str] = {
        "date": "string",
        "ticker": "string",
        "period_end": "string",
        "rank": "int64",
        "ranked": "int64",
        "earnings_yield": "float64",
        "return_on_capital": "float64",
        "earnings_yield_rank": "int64",
        "return_on_capital_rank": "int64",
        "computed_at": "string",
        "_run_id": "string",
    }
    return pd.DataFrame({col: pd.Series(dtype=dtypes[col]) for col in MAGIC_COLS})


def _finite_array(df: pd.DataFrame, col: str) -> np.ndarray:
    if col not in df.columns:
        return np.full(len(df), np.nan, dtype=np.float64)
    arr = pd.to_numeric(df[col], errors="coerce").to_numpy(dtype=np.float64, copy=True)
    arr[~np.isfinite(arr)] = np.nan
    return arr


def _date_int_from_ts(dt_series: pd.Series) -> np.ndarray:
    return (
        dt_series.dt.year.to_numpy(dtype=np.int64) * 10000
        + dt_series.dt.month.to_numpy(dtype=np.int64) * 100
        + dt_series.dt.day.to_numpy(dtype=np.int64)
    )


def _add_months_int(dt_series: pd.Series, months: int) -> np.ndarray:
    year = dt_series.dt.year.to_numpy(dtype=np.int64)
    month = dt_series.dt.month.to_numpy(dtype=np.int64) + months
    day = dt_series.dt.day.to_numpy(dtype=np.int64)
    new_year = year + (month - 1) // 12
    new_month = (month - 1) % 12 + 1
    is_leap = ((new_year % 4 == 0) & (new_year % 100 != 0)) | (new_year % 400 == 0)
    dim = _MONTH_DAYS[new_month]
    dim = np.where((new_month == 2) & is_leap, 29, dim)
    return new_year * 10000 + new_month * 100 + np.minimum(day, dim)


def _local_iso_dates(values: pd.Series, market: Market) -> pd.Series:
    """Parse ISO dates or timestamps into ``YYYY-MM-DD`` in the market's time zone."""
    text = values.astype("string").str.strip()
    is_plain = text.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)
    out = pd.Series(pd.NA, index=values.index, dtype="string")
    if is_plain.any():
        parsed_plain = pd.to_datetime(text[is_plain], format="%Y-%m-%d", errors="coerce")
        out.loc[is_plain] = parsed_plain.dt.strftime("%Y-%m-%d").astype("string")
    ts_mask = text.notna() & ~is_plain & (text != "")
    if ts_mask.any():
        parsed_ts = pd.to_datetime(text[ts_mask], format="ISO8601", utc=True, errors="coerce")
        valid = parsed_ts.notna()
        if valid.any():
            local_dates = parsed_ts[valid].dt.tz_convert(market.tz).dt.strftime("%Y-%m-%d")
            out.loc[parsed_ts.index[valid]] = local_dates.astype("string")
    return out


def _earliest_known_from(results: Optional[pd.DataFrame], market: Market) -> pd.DataFrame:
    empty = pd.DataFrame(columns=["ticker", "period_end", "_filed_known_from"])
    if results is None or results.empty:
        return empty
    required = {"ticker", "period_type", "period_end", "published_at"}
    if not required.issubset(results.columns):
        return empty
    work = results.loc[results["period_type"] == "year"].copy()
    if "coverage" in work.columns:
        work = work.loc[work["coverage"].isin(["complete", "partial"])]
    if work.empty:
        return empty
    work["ticker"] = work["ticker"].astype("string").str.upper().str.strip()
    work["period_end"] = _local_iso_dates(work["period_end"], market)
    work["_filed_known_from"] = _local_iso_dates(work["published_at"], market)
    work = work.dropna(subset=["ticker", "period_end", "_filed_known_from"])
    if work.empty:
        return empty
    return (
        work.groupby(["ticker", "period_end"], as_index=False)["_filed_known_from"]
        .min()
    )


def _nullable_bool(values: np.ndarray, valid: np.ndarray) -> pd.Series:
    series = pd.Series(pd.NA, index=range(len(values)), dtype="boolean")
    if valid.any():
        series.iloc[np.flatnonzero(valid)] = values[valid].astype(bool)
    return series


def compute_piotroski_scores(
    statements: Optional[pd.DataFrame],
    results: Optional[pd.DataFrame],
    *,
    market: Market,
    computed_at: str,
    run_id: str,
) -> pd.DataFrame:
    """Compute Piotroski F-scores (0..9, null unless all 9 checks known) for every ticker and year."""
    if statements is None or statements.empty:
        return _empty_piotroski()
    if "ticker" not in statements.columns or "period_end" not in statements.columns:
        return _empty_piotroski()

    df = statements.copy()
    df["ticker"] = df["ticker"].astype("string").str.upper().str.strip()
    df["period_end"] = pd.to_datetime(df["period_end"], errors="coerce").dt.strftime("%Y-%m-%d").astype("string")
    df = df.dropna(subset=["ticker", "period_end"])
    if df.empty:
        return _empty_piotroski()

    df = (
        df.drop_duplicates(subset=["ticker", "period_end"], keep="last")
        .sort_values(["ticker", "period_end"])
        .reset_index(drop=True)
    )

    known = _earliest_known_from(results, market)
    if not known.empty:
        df = df.merge(known, on=["ticker", "period_end"], how="left")
    else:
        df["_filed_known_from"] = pd.Series(pd.NA, index=df.index, dtype="string")

    pe_dt = pd.to_datetime(df["period_end"], format="%Y-%m-%d")
    lag_days = KNOWN_FROM_LAG_DAYS_US if market.id == "US" else KNOWN_FROM_LAG_DAYS_IN
    est_known = (pe_dt + pd.Timedelta(days=lag_days)).dt.strftime("%Y-%m-%d").astype("string")
    filed = df["_filed_known_from"].astype("string")
    known_from_estimated = filed.isna().astype("boolean")
    known_from = filed.where(filed.notna(), est_known).astype("string")

    ni = _finite_array(df, "net_income")
    ocf = _finite_array(df, "operating_cash_flow")
    assets = _finite_array(df, "total_assets")
    ltd = _finite_array(df, "long_term_debt")
    ca = _finite_array(df, "current_assets")
    cl = _finite_array(df, "current_liabilities")
    shares = _finite_array(df, "shares")
    gp = _finite_array(df, "gross_profit")
    rev = _finite_array(df, "total_revenue")

    same_ticker = df["ticker"].eq(df["ticker"].shift(1)).to_numpy(dtype=bool, na_value=False)
    prev_pe_dt = pe_dt.shift(1)
    gap_days = (pe_dt - prev_pe_dt).dt.days.to_numpy(dtype=np.float64)
    valid_pair = same_ticker & (gap_days >= MIN_YEAR_GAP_DAYS) & (gap_days <= MAX_YEAR_GAP_DAYS)

    def _prev(arr: np.ndarray) -> np.ndarray:
        out = np.empty_like(arr)
        out[0] = np.nan
        out[1:] = arr[:-1]
        return out

    prev_ni = _prev(ni)
    prev_assets = _prev(assets)
    prev_ltd = _prev(ltd)
    prev_ca = _prev(ca)
    prev_cl = _prev(cl)
    prev_shares = _prev(shares)
    prev_gp = _prev(gp)
    prev_rev = _prev(rev)

    assets_pos = ~np.isnan(assets) & (assets > 0)
    prev_assets_pos = ~np.isnan(prev_assets) & (prev_assets > 0)
    both_assets = valid_pair & assets_pos & prev_assets_pos

    with np.errstate(divide="ignore", invalid="ignore"):
        profit_ok = ~np.isnan(ni)
        profit_val = ni > 0

        cf_ok = ~np.isnan(ocf)
        cf_val = ocf > 0

        roa_ok = both_assets & ~np.isnan(ni) & ~np.isnan(prev_ni)
        roa_val = (ni / assets) > (prev_ni / prev_assets)

        cfo_ni_ok = ~np.isnan(ocf) & ~np.isnan(ni)
        cfo_ni_val = ocf > ni

        debt_ok = both_assets & ~np.isnan(ltd) & ~np.isnan(prev_ltd)
        debt_val = ((ltd == 0.0) & (prev_ltd == 0.0)) | ((ltd / assets) < (prev_ltd / prev_assets))

        liq_ok = (
            valid_pair & ~np.isnan(ca) & ~np.isnan(prev_ca)
            & ~np.isnan(cl) & ~np.isnan(prev_cl) & (cl > 0) & (prev_cl > 0)
        )
        liq_val = (ca / cl) > (prev_ca / prev_cl)

        shares_ok = valid_pair & ~np.isnan(shares) & ~np.isnan(prev_shares) & (shares > 0) & (prev_shares > 0)
        shares_val = shares <= prev_shares

        margin_ok = (
            valid_pair & ~np.isnan(gp) & ~np.isnan(prev_gp)
            & ~np.isnan(rev) & ~np.isnan(prev_rev) & (rev > 0) & (prev_rev > 0)
        )
        margin_val = (gp / rev) > (prev_gp / prev_rev)

        turn_ok = both_assets & ~np.isnan(rev) & ~np.isnan(prev_rev)
        turn_val = (rev / assets) > (prev_rev / prev_assets)

    checks = {
        "profit": _nullable_bool(profit_val, profit_ok),
        "cash_flow": _nullable_bool(cf_val, cf_ok),
        "roa_up": _nullable_bool(roa_val, roa_ok),
        "cash_over_profit": _nullable_bool(cfo_ni_val, cfo_ni_ok),
        "debt_down": _nullable_bool(debt_val, debt_ok),
        "liquidity_up": _nullable_bool(liq_val, liq_ok),
        "no_new_shares": _nullable_bool(shares_val, shares_ok),
        "margin_up": _nullable_bool(margin_val, margin_ok),
        "turnover_up": _nullable_bool(turn_val, turn_ok),
    }

    all_ok = (
        profit_ok & cf_ok & roa_ok & cfo_ni_ok & debt_ok
        & liq_ok & shares_ok & margin_ok & turn_ok
    )
    total = (
        profit_val.astype(np.int64)
        + cf_val.astype(np.int64)
        + roa_val.astype(np.int64)
        + cfo_ni_val.astype(np.int64)
        + debt_val.astype(np.int64)
        + liq_val.astype(np.int64)
        + shares_val.astype(np.int64)
        + margin_val.astype(np.int64)
        + turn_val.astype(np.int64)
    )
    score = pd.Series(pd.NA, index=df.index, dtype="Int64")
    if all_ok.any():
        score.iloc[np.flatnonzero(all_ok)] = total[all_ok]

    out = pd.DataFrame({
        "ticker": df["ticker"].astype("string"),
        "period_end": df["period_end"].astype("string"),
        "known_from": known_from,
        "known_from_estimated": known_from_estimated,
        "score": score,
        **checks,
        "computed_at": pd.Series(computed_at, index=df.index, dtype="string"),
        "_run_id": pd.Series(run_id, index=df.index, dtype="string"),
    })
    return out.loc[:, list(PIOTROSKI_COLS)]


def _fx_lookup(
    currencies: pd.Series,
    period_ends: pd.Series,
    fx_rates: Optional[pd.DataFrame],
    market: Market,
) -> Tuple[np.ndarray, np.ndarray]:
    """Vectorised FX conversion factors ``(fx_avg, fx_end)`` into ``market.currency``."""
    n = len(period_ends)
    fx_avg = np.full(n, np.nan, dtype=np.float64)
    fx_end = np.full(n, np.nan, dtype=np.float64)
    ccy = currencies.astype("string").str.strip().str.upper()

    same = ccy.eq(market.currency).to_numpy(dtype=bool, na_value=False)
    fx_avg[same] = 1.0
    fx_end[same] = 1.0

    other_ccy = "USD" if market.currency == "INR" else ("INR" if market.currency == "USD" else None)
    if other_ccy is None or fx_rates is None or fx_rates.empty:
        return fx_avg, fx_end

    need = ccy.eq(other_ccy).to_numpy(dtype=bool, na_value=False)
    if not need.any():
        return fx_avg, fx_end

    required = {"rate_date", "base", "quote", "rate"}
    if not required.issubset(fx_rates.columns):
        return fx_avg, fx_end

    pair = fx_rates.loc[
        (fx_rates["base"].astype("string").str.upper() == "USD")
        & (fx_rates["quote"].astype("string").str.upper() == "INR"),
        ["rate_date", "rate"],
    ].copy()
    if pair.empty:
        return fx_avg, fx_end

    pair["rate_dt"] = pd.to_datetime(pair["rate_date"], errors="coerce")
    pair["rate"] = pd.to_numeric(pair["rate"], errors="coerce")
    pair = pair.dropna(subset=["rate_dt", "rate"])
    pair = pair.loc[np.isfinite(pair["rate"]) & (pair["rate"] > 0)]
    if pair.empty:
        return fx_avg, fx_end

    pair = pair.drop_duplicates(subset=["rate_dt"], keep="last").sort_values("rate_dt")
    days = pair["rate_dt"].to_numpy(dtype="datetime64[D]").astype(np.int64)
    rates = pair["rate"].to_numpy(dtype=np.float64)
    if market.currency == "USD":
        rates = 1.0 / rates

    csum = np.concatenate(([0.0], np.cumsum(rates)))
    target_days = pd.to_datetime(period_ends.iloc[np.flatnonzero(need)], format="%Y-%m-%d").to_numpy(
        dtype="datetime64[D]"
    ).astype(np.int64)
    lo = np.searchsorted(days, target_days - FX_WINDOW_DAYS, side="left")
    hi = np.searchsorted(days, target_days, side="right")
    counts = hi - lo

    avg_vals = np.full(len(target_days), np.nan, dtype=np.float64)
    enough = counts >= MIN_FX_DAYS
    if enough.any():
        avg_vals[enough] = (csum[hi[enough]] - csum[lo[enough]]) / counts[enough]

    end_vals = np.full(len(target_days), np.nan, dtype=np.float64)
    has_prior = hi > 0
    if has_prior.any():
        idx = hi[has_prior] - 1
        fresh = (target_days[has_prior] - days[idx]) <= MAX_END_FX_AGE_DAYS
        good_pos = np.flatnonzero(has_prior)[fresh]
        end_vals[good_pos] = rates[idx[fresh]]

    need_idx = np.flatnonzero(need)
    fx_avg[need_idx] = avg_vals
    fx_end[need_idx] = end_vals
    return fx_avg, fx_end


def _latest_profile_info(profiles: Optional[pd.DataFrame], fundamentals: Optional[pd.DataFrame]) -> pd.DataFrame:
    sectors: Dict[str, Optional[str]] = {}
    mcaps: Dict[str, float] = {}
    if profiles is not None and not profiles.empty and "ticker" in profiles.columns:
        p = profiles.copy()
        p["ticker"] = p["ticker"].astype("string").str.upper().str.strip()
        order = [c for c in ("as_of_date", "_ingested_at") if c in p.columns]
        if order:
            p = p.sort_values(order, na_position="first")
        p = p.drop_duplicates(subset=["ticker"], keep="last")
        for row in p.to_dict("records"):
            t = row.get("ticker")
            if not isinstance(t, str) or not t:
                continue
            sec = row.get("sector")
            sectors[t] = sec.strip() if isinstance(sec, str) and sec.strip() else None
            mc = pd.to_numeric(row.get("market_cap"), errors="coerce") if "market_cap" in row else np.nan
            if pd.notna(mc) and np.isfinite(float(mc)) and float(mc) > 0:
                mcaps[t] = float(mc)

    if fundamentals is not None and not fundamentals.empty and {"ticker", "market_cap"}.issubset(fundamentals.columns):
        f = fundamentals.copy()
        f["ticker"] = f["ticker"].astype("string").str.upper().str.strip()
        order = [c for c in ("period", "_ingested_at") if c in f.columns]
        if order:
            f = f.sort_values(order, na_position="first")
        f = f.drop_duplicates(subset=["ticker"], keep="last")
        for row in f.to_dict("records"):
            t = row.get("ticker")
            if not isinstance(t, str) or not t or t in mcaps:
                continue
            mc = pd.to_numeric(row.get("market_cap"), errors="coerce")
            if pd.notna(mc) and np.isfinite(float(mc)) and float(mc) > 0:
                mcaps[t] = float(mc)

    all_tickers = sorted(set(sectors) | set(mcaps))
    return pd.DataFrame({
        "ticker": all_tickers,
        "sector": [sectors.get(t) for t in all_tickers],
        "warehouse_mcap": [mcaps.get(t, np.nan) for t in all_tickers],
    })


def _ranking_days(prices: pd.DataFrame, index_ticker: str) -> pd.DataFrame:
    """Return a single-column frame of ISO ranking days: every month's last session + latest session."""
    if prices.empty or "date" not in prices.columns:
        return pd.DataFrame(columns=["date"])
    if "ticker" in prices.columns:
        idx_dates = prices.loc[prices["ticker"] == index_ticker, "date"].dropna()
        sessions = idx_dates if not idx_dates.empty else prices["date"].dropna()
    else:
        sessions = prices["date"].dropna()
    if sessions.empty:
        return pd.DataFrame(columns=["date"])

    unique_days = sorted({str(d)[:10] for d in sessions.astype(str)})
    day_df = pd.DataFrame({"date": unique_days})
    day_df["ym"] = day_df["date"].str[:7]
    month_ends = day_df.groupby("ym", sort=True)["date"].max().tolist()
    latest = unique_days[-1]
    if latest not in month_ends:
        month_ends.append(latest)
    return pd.DataFrame({"date": sorted(set(month_ends))})


def compute_magic_formula_ranks(
    statements: Optional[pd.DataFrame],
    known_from_df: Optional[pd.DataFrame],
    prices: Optional[pd.DataFrame],
    profiles: Optional[pd.DataFrame],
    fundamentals: Optional[pd.DataFrame],
    fx_rates: Optional[pd.DataFrame],
    stocks_table: Optional[pd.DataFrame],
    *,
    tracked_tickers: Sequence[str],
    market: Market,
    computed_at: str,
    run_id: str,
) -> pd.DataFrame:
    """Compute point-in-time Greenblatt Magic Formula ranks across monthly ranking days."""
    if (
        statements is None or statements.empty
        or known_from_df is None or known_from_df.empty
        or prices is None or prices.empty
        or not {"ticker", "period_end"}.issubset(statements.columns)
        or not {"ticker", "date", "close"}.issubset(prices.columns)
    ):
        return _empty_magic()

    tracked = sorted({t.upper().strip() for t in tracked_tickers if t and not settings.is_index_ticker(t)})
    if not tracked:
        return _empty_magic()

    etfs: set[str] = set()
    if stocks_table is not None and not stocks_table.empty and {"ticker", "kind"}.issubset(stocks_table.columns):
        is_etf = stocks_table["kind"].astype("string").str.upper().str.strip().eq("ETF")
        etfs = set(stocks_table.loc[is_etf, "ticker"].astype("string").str.upper().str.strip().dropna())

    prof = _latest_profile_info(profiles, fundamentals)
    if prof.empty:
        return _empty_magic()
    excluded = excluded_sectors_for(market.id)
    prof = prof.loc[prof["ticker"].isin(tracked) & ~prof["ticker"].isin(etfs)].copy()
    prof["sector_lc"] = prof["sector"].astype("string").str.strip().str.lower()
    prof = prof.loc[prof["sector_lc"].notna() & (prof["sector_lc"] != "") & ~prof["sector_lc"].isin(excluded)]
    if prof.empty:
        return _empty_magic()

    eligible_tickers = set(prof["ticker"].tolist())
    mcap_map = dict(zip(prof["ticker"], prof["warehouse_mcap"]))

    # Normalise statements for eligible tickers and attach known_from.
    stmts = statements.copy()
    stmts["ticker"] = stmts["ticker"].astype("string").str.upper().str.strip()
    stmts["period_end"] = pd.to_datetime(stmts["period_end"], errors="coerce").dt.strftime("%Y-%m-%d").astype("string")
    stmts = stmts.loc[stmts["ticker"].isin(eligible_tickers) & stmts["period_end"].notna()]
    if stmts.empty:
        return _empty_magic()
    stmts = stmts.drop_duplicates(subset=["ticker", "period_end"], keep="last")

    kf = known_from_df.loc[:, ["ticker", "period_end", "known_from"]].copy()
    kf["ticker"] = kf["ticker"].astype("string").str.upper().str.strip()
    kf["period_end"] = pd.to_datetime(kf["period_end"], errors="coerce").dt.strftime("%Y-%m-%d").astype("string")
    kf["known_from"] = pd.to_datetime(kf["known_from"], errors="coerce").dt.strftime("%Y-%m-%d").astype("string")
    kf = kf.dropna(subset=["ticker", "period_end", "known_from"]).drop_duplicates(
        subset=["ticker", "period_end"], keep="last"
    )
    stmts = stmts.merge(kf, on=["ticker", "period_end"], how="inner")
    if stmts.empty:
        return _empty_magic()

    # Normalise prices to eligible tickers + market index for session calendar.
    px = prices.loc[:, ["ticker", "date", "close"]].copy()
    px["ticker"] = px["ticker"].astype("string").str.upper().str.strip()
    px["date"] = pd.to_datetime(px["date"], errors="coerce").dt.strftime("%Y-%m-%d").astype("string")
    px["close"] = pd.to_numeric(px["close"], errors="coerce")
    px = px.dropna(subset=["ticker", "date"])
    rank_days = _ranking_days(px, market.index_ticker)
    if rank_days.empty:
        return _empty_magic()

    px_stocks = px.loc[px["ticker"].isin(eligible_tickers) & np.isfinite(px["close"]) & (px["close"] > 0)]
    if px_stocks.empty:
        return _empty_magic()
    px_stocks = px_stocks.drop_duplicates(subset=["ticker", "date"], keep="last")

    # Market-cap guard: where warehouse has market_cap, shares * latest close must be within 2x.
    latest_close = (
        px_stocks.sort_values("date").groupby("ticker", as_index=False)["close"].last()
        .set_index("ticker")["close"]
        .to_dict()
    )
    latest_shares_df = stmts.copy()
    latest_shares_df["_shares"] = _finite_array(latest_shares_df, "shares")
    latest_shares_df = latest_shares_df.loc[latest_shares_df["_shares"] > 0].sort_values("period_end")
    latest_shares = latest_shares_df.groupby("ticker")["_shares"].last().to_dict()

    blocked: set[str] = set()
    for ticker in sorted(eligible_tickers):
        wh_mcap = mcap_map.get(ticker, np.nan)
        sh = latest_shares.get(ticker)
        cl = latest_close.get(ticker)
        if pd.isna(wh_mcap) or wh_mcap <= 0 or sh is None or cl is None:
            continue
        implied = sh * cl
        ratio = implied / float(wh_mcap)
        if ratio < (1.0 / MARKET_CAP_FACTOR) or ratio > MARKET_CAP_FACTOR:
            logger.warning(
                "Magic Formula market-cap guard excluded %s (shares*close=%.0f vs market_cap=%.0f, ratio=%.2f).",
                ticker, implied, float(wh_mcap), ratio,
            )
            blocked.add(ticker)

    if blocked:
        eligible_tickers -= blocked
        stmts = stmts.loc[~stmts["ticker"].isin(blocked)]
        px_stocks = px_stocks.loc[~px_stocks["ticker"].isin(blocked)]
    if stmts.empty or px_stocks.empty:
        return _empty_magic()

    # Precompute converted ROC, EBIT, debt/cash/MI adjustment and share counts per statement row.
    ccy = stmts["currency"] if "currency" in stmts.columns else pd.Series(pd.NA, index=stmts.index)
    fx_avg, fx_end = _fx_lookup(ccy, stmts["period_end"], fx_rates, market)

    ebit = _finite_array(stmts, "ebit")
    net_ppe = _finite_array(stmts, "net_ppe")
    ca = _finite_array(stmts, "current_assets")
    cash = _finite_array(stmts, "cash_and_st_investments")
    cl = _finite_array(stmts, "current_liabilities")
    cdebt = _finite_array(stmts, "current_debt")
    tdebt = _finite_array(stmts, "total_debt")
    mi = _finite_array(stmts, "minority_interest")
    mi = np.where(np.isnan(mi), 0.0, mi)  # minority interest may be missing (then there is none)
    shares = _finite_array(stmts, "shares")

    all_inputs_ok = (
        ~np.isnan(fx_avg) & ~np.isnan(fx_end)
        & ~np.isnan(ebit) & ~np.isnan(net_ppe)
        & ~np.isnan(ca) & ~np.isnan(cash)
        & ~np.isnan(cl) & ~np.isnan(cdebt)
        & ~np.isnan(tdebt) & ~np.isnan(shares) & (shares > 0)
    )
    wc = np.maximum(0.0, (ca - cash) - (cl - cdebt))
    capital = (net_ppe + wc) * fx_end
    ebit_conv = ebit * fx_avg
    debt_mi_minus_cash = (tdebt + mi - cash) * fx_end

    with np.errstate(divide="ignore", invalid="ignore"):
        roc = np.where(all_inputs_ok & (capital > 0), ebit_conv / capital, np.nan)
    valid_stmt = all_inputs_ok & (capital > 0) & np.isfinite(roc)

    pe_dt = pd.to_datetime(stmts["period_end"], format="%Y-%m-%d")
    stmt_prepared = pd.DataFrame({
        "ticker": stmts["ticker"].astype(str).to_numpy(),
        "period_end": stmts["period_end"].astype(str).to_numpy(),
        "known_ns": pd.to_datetime(stmts["known_from"], format="%Y-%m-%d").to_numpy(dtype="datetime64[D]").astype(np.int64),
        "expiry_int": _add_months_int(pe_dt, STALE_MONTHS),
        "shares": np.where(valid_stmt, shares, np.nan),
        "ebit_conv": np.where(valid_stmt, ebit_conv, np.nan),
        "debt_mi_minus_cash": np.where(valid_stmt, debt_mi_minus_cash, np.nan),
        "roc": roc,
    })
    # Sort so merge_asof picks the newest period_end when two statements share known_from.
    stmt_prepared = stmt_prepared.sort_values(["known_ns", "period_end", "ticker"]).reset_index(drop=True)

    # Each stock's last close on or up to a week before every ranking day, aligned with its latest known statement.
    px_stocks = px_stocks.assign(close_dt=pd.to_datetime(px_stocks["date"], format="%Y-%m-%d")).drop(columns="date")
    grid = rank_days.merge(pd.DataFrame({"ticker": sorted(px_stocks["ticker"].unique())}), how="cross")
    grid = grid.assign(close_dt=pd.to_datetime(grid["date"], format="%Y-%m-%d"))
    grid["ticker"] = grid["ticker"].astype(px_stocks["ticker"].dtype)
    rank_px = pd.merge_asof(
        grid.sort_values("close_dt"),
        px_stocks.sort_values("close_dt"),
        on="close_dt",
        by="ticker",
        tolerance=pd.Timedelta(days=MAX_CLOSE_AGE_DAYS),
    ).dropna(subset=["close"]).reset_index(drop=True)
    if rank_px.empty:
        return _empty_magic()
    rank_dt = pd.to_datetime(rank_px["date"], format="%Y-%m-%d")
    rank_px = pd.DataFrame({
        "date": rank_px["date"].astype(str).to_numpy(),
        "date_int": _date_int_from_ts(rank_dt),
        "known_ns": rank_dt.to_numpy(dtype="datetime64[D]").astype(np.int64),
        "ticker": rank_px["ticker"].astype(str).to_numpy(),
        "close": rank_px["close"].to_numpy(dtype=np.float64),
    }).sort_values(["known_ns", "ticker"]).reset_index(drop=True)

    joined = pd.merge_asof(
        rank_px,
        stmt_prepared,
        on="known_ns",
        by="ticker",
        direction="backward",
    )
    if joined.empty:
        return _empty_magic()

    fresh = joined["expiry_int"].notna() & (joined["date_int"] <= joined["expiry_int"].fillna(-1))
    ev = joined["shares"] * joined["close"] + joined["debt_mi_minus_cash"]
    with np.errstate(divide="ignore", invalid="ignore"):
        ey = joined["ebit_conv"] / ev
    keep = fresh & (ev > 0) & np.isfinite(ey) & np.isfinite(joined["roc"])
    joined = joined.loc[keep].copy()
    if joined.empty:
        return _empty_magic()

    joined["earnings_yield"] = ey.loc[keep].to_numpy(dtype=np.float64)
    joined["return_on_capital"] = joined["roc"].to_numpy(dtype=np.float64)

    counts = joined.groupby("date")["ticker"].transform("size")
    joined = joined.loc[counts >= MIN_MAGIC_STOCKS].copy()
    if joined.empty:
        return _empty_magic()

    joined["earnings_yield_rank"] = (
        joined.groupby("date")["earnings_yield"].rank(method="min", ascending=False).astype("int64")
    )
    joined["return_on_capital_rank"] = (
        joined.groupby("date")["return_on_capital"].rank(method="min", ascending=False).astype("int64")
    )
    joined["_combined"] = joined["earnings_yield_rank"] + joined["return_on_capital_rank"]
    joined = joined.sort_values(
        ["date", "_combined", "earnings_yield", "ticker"],
        ascending=[True, True, False, True],
    ).reset_index(drop=True)
    joined["rank"] = (joined.groupby("date").cumcount() + 1).astype("int64")
    joined["ranked"] = joined.groupby("date")["ticker"].transform("size").astype("int64")
    joined["computed_at"] = computed_at
    joined["_run_id"] = run_id

    out = joined.loc[:, list(MAGIC_COLS)].copy()
    for col in ("date", "ticker", "period_end", "computed_at", "_run_id"):
        out[col] = out[col].astype("string")
    return out


def run_build_stock_scores(
    run_id: Optional[str] = None,
    *,
    now: Optional[datetime.datetime] = None,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Rebuild gold_piotroski_scores and gold_magic_formula_ranks in full."""
    ref = now if now is not None else datetime.datetime.now(datetime.timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=datetime.timezone.utc)
    computed_at = ref.astimezone(datetime.timezone.utc).isoformat(timespec="seconds")
    rid = run_id or settings.new_run_id()

    with run_state.recording(SCORES_SOURCE, rid) as rec:
        statements = read_delta_table(settings.TABLE_PATHS["bronze_annual_statements"])
        results = read_delta_table(
            settings.TABLE_PATHS["silver_financial_results"],
            columns=["ticker", "period_type", "period_end", "published_at", "coverage"],
        )
        prices = read_delta_table(
            settings.TABLE_PATHS["gold_stock_features"],
            columns=["ticker", "date", "close"],
        )
        profiles = read_delta_table(
            settings.TABLE_PATHS["silver_company_profile"],
            columns=["ticker", "as_of_date", "_ingested_at", "sector", "market_cap"],
        )
        fundamentals = read_delta_table(
            settings.TABLE_PATHS["silver_fundamentals"],
            columns=["ticker", "period", "_ingested_at", "market_cap"],
        )
        fx_rates = read_delta_table(
            settings.TABLE_PATHS["silver_fx_rates"],
            columns=["rate_date", "base", "quote", "rate"],
        )
        stocks_table = read_delta_table(
            settings.TABLE_PATHS["operations_stocks"],
            columns=["ticker", "kind"],
        )
        tracked = settings.equity_tickers(store.tracked_tickers())

        pio = compute_piotroski_scores(
            statements, results,
            market=settings.MARKET_PROFILE,
            computed_at=computed_at,
            run_id=rid,
        )
        magic = compute_magic_formula_ranks(
            statements,
            pio.loc[:, ["ticker", "period_end", "known_from"]] if not pio.empty else pd.DataFrame(),
            prices,
            profiles,
            fundamentals,
            fx_rates,
            stocks_table,
            tracked_tickers=tracked,
            market=settings.MARKET_PROFILE,
            computed_at=computed_at,
            run_id=rid,
        )

        write_delta_table(pio, settings.TABLE_PATHS["gold_piotroski_scores"], mode="overwrite", allow_empty=True)
        write_delta_table(magic, settings.TABLE_PATHS["gold_magic_formula_ranks"], mode="overwrite", allow_empty=True)
        rec.rows = len(pio) + len(magic)
        logger.info(
            "Built stock scores (%s): %d Piotroski row(s), %d Magic Formula row(s).",
            settings.MARKET, len(pio), len(magic),
        )
        return pio, magic


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Build Piotroski F-score and Magic Formula tables")
    parser.parse_args(require_market(argv))
    run_build_stock_scores()


if __name__ == "__main__":
    main(sys.argv[1:])
