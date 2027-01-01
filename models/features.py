"""Causal, calendar-aligned feature and label construction from ``adj_close``.

Every feature at date ``d`` depends only on rows with ``date <= d`` (per-ticker trailing
windows and same-day cross-stock medians). Missing values stay ``NaN`` and are never zero-filled.
Labels are forward returns computed strictly by position on the market calendar (the
country index's dates plus dates where at least 10% of then-active non-index tickers, and at least 1,
traded with ``volume > 0``; when ``volume`` is absent, the index's dates alone, falling back
to the union of all dates when the index is absent). "Nifty" in names below means that index.
"""

import numpy as np
import pandas as pd

from config import settings
from config.markets import Market
from config.settings import is_index_ticker

RETURN_LAGS: tuple[int, ...] = (1, 2, 5, 10, 21, 63, 126, 252)
MEDIAN_LAGS: tuple[int, ...] = (5, 21, 63, 252)

FEATURE_COLS: tuple[str, ...] = (
    *(f"ret_{k}" for k in RETURN_LAGS),
    "ratio_sma20",
    "ratio_sma50",
    "ratio_sma200",
    "rsi_14",
    "macd_hist_pct",
    "volatility_20d",
    "excess_return",
    "dist_52w",
    *(f"mkt_med_ret_{k}" for k in MEDIAN_LAGS),
)


def _normalise_dates(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["ticker"] = out["ticker"].astype(str).str.upper()
    out["date"] = out["date"].astype(str).str.slice(0, 10)
    return out


def market_calendar(df: pd.DataFrame, market: Market | None = None) -> list[str]:
    """Sorted unique ISO session dates from the market's index plus active trading days (``volume > 0``).

    When ``volume`` is present, adds any date on which at least 10% of then-active non-index
    tickers (first observed date <= date), and at least 1, have a row with ``volume > 0``.
    Without a ``volume`` column, falls back to the index's dates (or all dates if absent).
    """
    if df.empty or "date" not in df.columns:
        return []
    valid_date = df["date"].notna()
    if not valid_date.any():
        return []
    tickers = (
        df.loc[valid_date, "ticker"].astype(str).str.upper()
        if "ticker" in df.columns
        else pd.Series("", index=df.index[valid_date])
    )
    dates = df.loc[valid_date, "date"].astype(str).str.slice(0, 10)
    nifty_dates = dates.loc[tickers == (market or settings.MARKET_PROFILE).index_ticker]

    if "volume" not in df.columns:
        source = nifty_dates if not nifty_dates.empty else dates
        return sorted(source.unique().tolist())

    sessions: set[str] = set(nifty_dates.unique().tolist())
    unique_tickers = tickers.unique()
    index_tickers = {t for t in unique_tickers if is_index_ticker(t)}
    is_eq = ~tickers.isin(index_tickers)
    if is_eq.any():
        eq_t = tickers.loc[is_eq].to_numpy()
        eq_d = dates.loc[is_eq].to_numpy()
        eq_v = pd.to_numeric(df.loc[valid_date, "volume"].loc[is_eq], errors="coerce").to_numpy()

        first_dates = pd.Series(eq_d, index=eq_t).groupby(level=0, sort=False).min()
        starts_by_date = first_dates.value_counts().sort_index()
        start_dates = starts_by_date.index.to_numpy()
        cum_active = starts_by_date.cumsum().to_numpy()

        has_vol = eq_v > 0
        if np.any(has_vol):
            vol_pairs = pd.DataFrame({"d": eq_d[has_vol], "t": eq_t[has_vol]}).drop_duplicates()
            vol_counts = vol_pairs["d"].value_counts().sort_index()
            pos_idx = np.searchsorted(start_dates, vol_counts.index.to_numpy(), side="right") - 1
            n_active = cum_active[pos_idx]
            counts = vol_counts.to_numpy()
            qualified = vol_counts.index[(counts >= 1) & (counts * 10 >= n_active)]
            sessions.update(qualified.tolist())

    return sorted(sessions)


def _safe_ratio(num: pd.Series, den: pd.Series) -> pd.Series:
    valid_den = den.where(den != 0.0, np.nan)
    return num / valid_den


def _rsi_14(px: pd.Series) -> pd.Series:
    delta = px.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)
    avg_gain = gain.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1.0 / 14.0, min_periods=14, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    return 100.0 - (100.0 / (1.0 + rs))


def _ticker_features(group: pd.DataFrame, cal_index: pd.Index, cal_pos: dict[str, int]) -> pd.DataFrame:
    """Compute strictly backward-looking features for one non-index ticker."""
    g = group.drop_duplicates(subset=["date"], keep="last").sort_values("date").copy()
    px_own = pd.to_numeric(g["adj_close"], errors="coerce").astype(float)
    px_own = px_own.where(px_own > 0.0, np.nan)
    close_own = pd.to_numeric(g["close"], errors="coerce").astype(float) if "close" in g.columns else px_own.copy()
    close_own = close_own.where(close_own > 0.0, np.nan)

    # Calendar-aligned price series for lag returns (keeps holiday/missing-session counts exact).
    px_by_date = pd.Series(px_own.to_numpy(), index=g["date"].to_numpy(), dtype=float)
    px_cal = px_by_date.reindex(cal_index)

    out = pd.DataFrame({
        "ticker": g["ticker"].to_numpy(),
        "date": g["date"].to_numpy(),
        "cal_idx": [cal_pos.get(d, -1) for d in g["date"].to_numpy()],
        "adj_close": px_own.to_numpy(),
        "origin_close": close_own.to_numpy(),
        "history_count": px_own.notna().cumsum().to_numpy(dtype=int),
    })

    for k in RETURN_LAGS:
        shifted = px_cal.shift(k)
        ret_k = _safe_ratio(px_cal, shifted) - 1.0
        out[f"ret_{k}"] = ret_k.reindex(g["date"].to_numpy()).to_numpy(dtype=float)

    sma20 = px_own.rolling(20, min_periods=20).mean()
    sma50 = px_own.rolling(50, min_periods=50).mean()
    sma200 = px_own.rolling(200, min_periods=200).mean()
    out["ratio_sma20"] = _safe_ratio(px_own, sma20).to_numpy(dtype=float)
    out["ratio_sma50"] = _safe_ratio(px_own, sma50).to_numpy(dtype=float)
    out["ratio_sma200"] = _safe_ratio(px_own, sma200).to_numpy(dtype=float)

    out["rsi_14"] = _rsi_14(px_own).to_numpy(dtype=float)

    ema12 = px_own.ewm(span=12, adjust=False, min_periods=12).mean()
    ema26 = px_own.ewm(span=26, adjust=False, min_periods=26).mean()
    macd = ema12 - ema26
    signal = macd.ewm(span=9, adjust=False, min_periods=9).mean()
    macd_hist = macd - signal
    out["macd_hist_pct"] = _safe_ratio(macd_hist, px_own).to_numpy(dtype=float)

    ret_own_1 = px_own.pct_change(fill_method=None)
    out["volatility_20d"] = (ret_own_1.rolling(20, min_periods=20).std() * np.sqrt(252.0)).to_numpy(dtype=float)

    roll_hi = px_own.rolling(252, min_periods=20).max()
    roll_lo = px_own.rolling(252, min_periods=20).min()
    rng = (roll_hi - roll_lo).where((roll_hi - roll_lo) > 0.0, np.nan)
    out["dist_52w"] = ((px_own - roll_lo) / rng).to_numpy(dtype=float)

    return out


def build_feature_panel(
    df_features: pd.DataFrame, market: Market | None = None,
) -> tuple[pd.DataFrame, list[str], dict[str, pd.Series]]:
    """Build pooled equity feature panel from ``gold_stock_features``.

    Returns:
        ``(panel, calendar, cal_adj_close)`` where:
        - ``panel`` holds non-index stock rows with ``FEATURE_COLS``, ``ticker``, ``date``,
          ``cal_idx``, ``adj_close``, ``origin_close``, and ``history_count``.
        - ``calendar`` is the sorted list of market session dates.
        - ``cal_adj_close`` maps ticker -> ``adj_close`` Series indexed by calendar position ``0..N-1``.
    """
    if df_features.empty:
        return pd.DataFrame(), [], {}

    market = market or settings.MARKET_PROFILE
    norm = _normalise_dates(df_features)
    calendar = market_calendar(norm, market)
    if not calendar:
        return pd.DataFrame(), [], {}

    cal_index = pd.Index(calendar, dtype=object)
    cal_pos = {d: i for i, d in enumerate(calendar)}

    # Index 1-session return for excess_return (aligned to market calendar).
    nifty_rows = norm.loc[norm["ticker"] == market.index_ticker].drop_duplicates(subset=["date"], keep="last")
    if not nifty_rows.empty:
        n_px = pd.to_numeric(nifty_rows["adj_close"], errors="coerce").astype(float)
        n_px = n_px.where(n_px > 0.0, np.nan)
        n_cal = pd.Series(n_px.to_numpy(), index=nifty_rows["date"].to_numpy(), dtype=float).reindex(cal_index)
        n_ret_1 = _safe_ratio(n_cal, n_cal.shift(1)) - 1.0
        nifty_ret_map = n_ret_1.to_dict()
    else:
        nifty_ret_map = {}

    is_eq = ~norm["ticker"].map(is_index_ticker)
    # Some sources repeat the last price on a market holiday; such a row must never start a guess.
    eq_df = norm.loc[is_eq & norm["date"].isin(cal_pos)]
    if eq_df.empty:
        return pd.DataFrame(), calendar, {}

    frames: list[pd.DataFrame] = []
    cal_adj_close: dict[str, pd.Series] = {}
    pos_index = pd.RangeIndex(len(calendar))

    for ticker, grp in eq_df.groupby("ticker", sort=True):
        t_df = _ticker_features(grp, cal_index, cal_pos)
        frames.append(t_df)
        s_by_date = pd.Series(t_df["adj_close"].to_numpy(dtype=float), index=t_df["date"].to_numpy())
        cal_adj_close[ticker] = pd.Series(s_by_date.reindex(cal_index).to_numpy(dtype=float), index=pos_index)

    panel = pd.concat(frames, ignore_index=True)

    # Excess return relative to the index on the same date (NaN if its return is missing).
    nifty_ret = panel["date"].map(nifty_ret_map).astype(float)
    panel["excess_return"] = panel["ret_1"] - nifty_ret

    # Cross-stock medians of 5/21/63/252 session returns across all non-index stocks on the same date.
    for k in MEDIAN_LAGS:
        med = panel.groupby("date")[f"ret_{k}"].transform("median")
        panel[f"mkt_med_ret_{k}"] = med.astype(float)

    panel = panel.sort_values(["date", "ticker"]).reset_index(drop=True)
    return panel, calendar, cal_adj_close


def attach_horizon_label(
    panel: pd.DataFrame,
    cal_adj_close: dict[str, pd.Series],
    horizon_sessions: int,
) -> pd.Series:
    """Forward return ``adj_close[cal_idx + h] / adj_close[cal_idx] - 1`` aligned to the market calendar.

    Rows not on the market calendar, rows whose target falls past the calendar end, or rows
    missing a valid positive ``adj_close`` at either end receive ``NaN``.
    """
    if panel.empty:
        return pd.Series(dtype=float)

    h = int(horizon_sessions)
    n_cal = len(next(iter(cal_adj_close.values()))) if cal_adj_close else 0
    labels = np.full(len(panel), np.nan, dtype=float)

    cal_idx = panel["cal_idx"].to_numpy(dtype=int)
    adj = panel["adj_close"].to_numpy(dtype=float)

    for ticker, arr_idx in panel.groupby("ticker", sort=False).indices.items():
        series = cal_adj_close.get(ticker)
        if series is None or n_cal == 0:
            continue
        prices = series.to_numpy(dtype=float)
        idxs = cal_idx[arr_idx]
        target_idxs = idxs + h
        valid = (idxs >= 0) & (target_idxs < n_cal) & np.isfinite(adj[arr_idx]) & (adj[arr_idx] > 0.0)
        if not valid.any():
            continue
        valid_rows = arr_idx[valid]
        t_px = prices[target_idxs[valid]]
        o_px = adj[valid_rows]
        ok = np.isfinite(t_px) & (t_px > 0.0)
        labels[valid_rows[ok]] = (t_px[ok] / o_px[ok]) - 1.0

    return pd.Series(labels, index=panel.index, dtype=float)


def usable_feature_cols(X: np.ndarray) -> list[int]:
    """Column indices with at least two distinct finite values (guards sklearn binning on short histories)."""
    usable: list[int] = []
    for i in range(X.shape[1]):
        col = X[:, i]
        vals = col[np.isfinite(col)]
        if vals.size >= 2 and np.any(vals != vals[0]):
            usable.append(i)
    return usable
