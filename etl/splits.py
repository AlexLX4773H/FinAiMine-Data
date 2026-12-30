"""Detect and repair unadjusted share-split breaks in silver price history.

Yahoo Finance sometimes adjusts prices for a split only back to a date before or at the
listed split date, leaving a sharp scale break (or a brief wrong-scale blip) in older
rows. ``repair_splits`` fixes those breaks using the listed ``stock_splits`` ratio while
leaving unsplit moves (crashes, demergers) and already-adjusted histories untouched.
"""

from datetime import date, timedelta
import logging
import math

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

LOOKBACK_DAYS = 200
LOOKAHEAD_DAYS = 7
BLIP_MAX_SESSIONS = 10
# How far a day's move may be from the pure split ratio, in log terms: a share of the split itself. A 2:1 split
# leaves room for about 15% of real move, so a 40% crash isn't taken for one; a 10:1 split leaves room for a 31%
# crash on the same day (silver ETFs, 2 Feb 2026), as nothing but a split takes 93% off a price.
MAX_TOLERANCE = 0.5
REL_TOLERANCE = 0.2
SUSPICIOUS_DROP = -0.60
SUSPICIOUS_JUMP = 1.50
OHLC_COLS = ("open", "high", "low", "close")
SPLIT_EPS = 1e-9
WHOLE_EPS = 1e-4  # Yahoo lists 1:3 as 0.333333


def _valid_positions(dates: list[date | None], values: np.ndarray) -> list[int]:
    return [
        i for i, d in enumerate(dates)
        if d is not None and math.isfinite(values[i]) and values[i] > 0
    ]


def _find_repair(
    dates: list[date | None],
    values: np.ndarray,
    split_date: date,
    ratio: float,
) -> tuple[str, int, int | None] | None:
    """Locate a split break in ``[D-200d, D+7d]``; classify it as ``step`` or ``blip``."""
    valid_pos = _valid_positions(dates, values)
    if len(valid_pos) < 2:
        return None

    log_ratio_split = math.log(ratio)
    target = -log_ratio_split
    tol = min(MAX_TOLERANCE, REL_TOLERANCE * abs(log_ratio_split))
    window_start = split_date - timedelta(days=LOOKBACK_DAYS)
    window_end = split_date + timedelta(days=LOOKAHEAD_DAYS)

    best: tuple[tuple[bool, float, int, date], int] | None = None
    for k in range(1, len(valid_pos)):
        pos = valid_pos[k]
        d = dates[pos]
        if d is None or d < window_start or d > window_end:
            continue
        prev_val = values[valid_pos[k - 1]]
        err = abs(math.log(values[pos] / prev_val) - target)
        if err <= tol:
            score = (d != split_date, round(err, 12), abs((d - split_date).days), d)
            if best is None or score < best[0]:
                best = (score, k)

    if best is None:
        return None

    k_b = best[1]
    pos_b = valid_pos[k_b]
    upper = min(len(valid_pos), k_b + BLIP_MAX_SESSIONS + 1)
    for k_j in range(k_b + 1, upper):
        pos_j = valid_pos[k_j]
        prev_val = values[valid_pos[k_j - 1]]
        if abs(math.log(values[pos_j] / prev_val) + target) <= tol:
            return ("blip", pos_b, pos_j)
    return ("step", pos_b, None)


def _apply_scale(
    values: np.ndarray,
    mode: str,
    pos_b: int,
    pos_j: int | None,
    ratio: float,
    *,
    inverse: bool = False,
) -> None:
    """Scale prices (``inverse=False``) or volume/split_factor (``inverse=True``) in place."""
    sl = slice(0, pos_b) if mode == "step" else slice(pos_b, pos_j)
    divide = (mode == "step") != inverse
    if divide:
        values[sl] /= ratio
    else:
        values[sl] *= ratio


def _is_share_split(ratio: float) -> bool:
    """True for 2:1, 3:1, 3:2, 1:8 and so on: a whole or half number, in either direction."""
    doubled = 2.0 * max(ratio, 1.0 / ratio)
    return doubled >= 3.0 - WHOLE_EPS and abs(doubled - round(doubled)) <= WHOLE_EPS


def _listed_splits(
    dates: list[date | None], split_values: np.ndarray, odd_ratios: bool,
) -> list[tuple[date, float]]:
    seen: set[tuple[date, float]] = set()
    splits: list[tuple[date, float]] = []
    for d, raw in zip(dates, split_values):
        if d is None or not math.isfinite(raw) or raw <= 0 or abs(raw - 1.0) <= SPLIT_EPS:
            continue
        if not odd_ratios and not _is_share_split(float(raw)):
            continue
        key = (d, float(raw))
        if key not in seen:
            seen.add(key)
            splits.append(key)
    splits.sort(key=lambda pair: pair[0])
    return splits


def _warn_suspicious_moves(ticker: str, dates: list[date | None], closes: np.ndarray) -> None:
    valid_pos = _valid_positions(dates, closes)
    for k in range(1, len(valid_pos)):
        prev_pos, pos = valid_pos[k - 1], valid_pos[k]
        change = closes[pos] / closes[prev_pos] - 1.0
        if change < SUSPICIOUS_DROP or change > SUSPICIOUS_JUMP:
            day = dates[pos]
            logger.warning(
                "%s on %s: %.1f%% daily close change (possible unadjusted split)",
                ticker,
                day.isoformat() if day is not None else "unknown",
                change * 100.0,
            )


def _to_date_list(series: pd.Series) -> list[date | None]:
    parsed = pd.to_datetime(series, errors="coerce")
    return [None if pd.isna(ts) else ts.date() for ts in parsed]


def _repair_ticker(
    group: pd.DataFrame, ticker: str, ohlc_cols: list[str], has_adj: bool, has_vol: bool, odd_ratios: bool,
) -> pd.DataFrame:
    out = group.sort_values("date", kind="stable").copy()
    dates = _to_date_list(out["date"])
    closes = pd.to_numeric(out["close"], errors="coerce").to_numpy(dtype=float, copy=True)
    split_factor = pd.to_numeric(out["split_factor"], errors="coerce").fillna(1.0).to_numpy(dtype=float, copy=True)

    ohlc_arrays = {
        col: (closes if col == "close" else pd.to_numeric(out[col], errors="coerce").to_numpy(dtype=float, copy=True))
        for col in ohlc_cols
    }
    adj_array = (
        pd.to_numeric(out["adj_close"], errors="coerce").to_numpy(dtype=float, copy=True)
        if has_adj else None
    )
    vol_array = (
        pd.to_numeric(out["volume"], errors="coerce").to_numpy(dtype=float, copy=True)
        if has_vol else None
    )

    splits: list[tuple[date, float]] = []
    if "stock_splits" in out.columns:
        split_vals = pd.to_numeric(out["stock_splits"], errors="coerce").to_numpy(dtype=float, copy=False)
        splits = _listed_splits(dates, split_vals, odd_ratios)

    events: list[str] = []
    for split_date, ratio in splits:
        close_fix = _find_repair(dates, closes, split_date, ratio)
        adj_fix = _find_repair(dates, adj_array, split_date, ratio) if adj_array is not None else None

        if close_fix is not None:
            mode, pos_b, pos_j = close_fix
            for arr in ohlc_arrays.values():
                _apply_scale(arr, mode, pos_b, pos_j, ratio, inverse=False)
            if vol_array is not None:
                _apply_scale(vol_array, mode, pos_b, pos_j, ratio, inverse=True)
            _apply_scale(split_factor, mode, pos_b, pos_j, ratio, inverse=True)

        if adj_fix is not None and adj_array is not None:
            mode, pos_b, pos_j = adj_fix
            _apply_scale(adj_array, mode, pos_b, pos_j, ratio, inverse=False)

        if close_fix is not None or adj_fix is not None:
            break_pos = close_fix[1] if close_fix is not None else adj_fix[1]  # type: ignore[index]
            break_day = dates[break_pos]
            break_str = break_day.isoformat() if break_day is not None else "unknown"
            kinds = [name for name, fix in (("close", close_fix), ("adj_close", adj_fix)) if fix is not None]
            mode_tag = (close_fix or adj_fix)[0]  # type: ignore[index]
            events.append(
                f"split={split_date.isoformat()} ratio={ratio:g} break={break_str} ({mode_tag}:{'+'.join(kinds)})"
            )

    if events:
        logger.info("Repaired splits for %s: %s", ticker, "; ".join(events))

    for col, arr in ohlc_arrays.items():
        out[col] = arr
    if adj_array is not None:
        out["adj_close"] = adj_array
    if vol_array is not None:
        out["volume"] = vol_array
    out["split_factor"] = split_factor

    _warn_suspicious_moves(ticker, dates, closes)
    return out


def repair_splits(df: pd.DataFrame, *, odd_ratios: bool = True) -> pd.DataFrame:
    """Repair unadjusted split breaks per ticker and record the cumulative ``split_factor``.

    ``split_factor`` is the number by which each row's ``close`` was divided (``1.0`` when
    untouched). Each listed split is applied at most once per column, and ``close`` and
    ``adj_close`` are judged independently (OHLC and volume follow ``close``).

    Yahoo lists US spin-offs as splits with ratios such as 1.025 or 1.281 and has already adjusted for
    them. An ordinary day matches such a ratio by chance, so with ``odd_ratios=False`` they are left alone.
    """
    out = df.copy()
    if "split_factor" not in out.columns:
        out["split_factor"] = 1.0
    else:
        out["split_factor"] = pd.to_numeric(out["split_factor"], errors="coerce").fillna(1.0)

    if out.empty or not {"ticker", "date", "close"}.issubset(out.columns):
        return out

    ohlc_cols = [c for c in OHLC_COLS if c in out.columns]
    has_adj = "adj_close" in out.columns
    has_vol = "volume" in out.columns

    repaired = [
        _repair_ticker(group, str(ticker), ohlc_cols, has_adj, has_vol, odd_ratios)
        for ticker, group in out.groupby("ticker", sort=True)
    ]
    return pd.concat(repaired, ignore_index=True)
