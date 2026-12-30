"""Score matured prediction guesses against current Gold prices (insert-only).

Also performs the one-time, idempotent import of legacy ``gold_predictions`` rows as the
retired ``per-stock-gb`` model when ``gold_prediction_guesses`` is empty.

Scoring rules:
- Target session is the ``h``-th market-calendar (the country's index) session after ``as_of_date``.
  If it is not in the data yet, the guess stays pending (no row written).
- Realized return uses ``adj_close`` from the same current Gold snapshot so later splits
  and dividends adjust both ends consistently.
- Realized return of exactly 0 counts as wrong for both UP and DOWN guesses.
- Non-counted reasons (realized return and ``right`` are still stored when known):
  - ``late``: issued at or after the market's open on the first session after ``as_of_date``.
  - ``repeat``: a later on-time run for the same ``(model_id, ticker, as_of_date, horizon)``.
  - ``no_price``: missing origin or target price with 10+ sessions elapsed past target.
  - ``price_break``: a single-day move beyond -35% / +50% inside ``(as_of_date, target_date]``.
- Outcomes are insert-only: once a ``guess_id`` has a row, it is never changed.
"""

from bisect import bisect_right
from datetime import date, datetime, timezone
import logging
from typing import Callable, Optional

import numpy as np
import pandas as pd

from config import settings
from config.market_args import require_market
from config.markets import Market
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import read_delta_table, write_delta_table, upsert_delta_table
from etl import intraday_store
from models.features import market_calendar
from models.horizons import LEGACY_MODEL_ID, LEGACY_RUN_ID, add_weekdays, make_guess_id

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

NO_PRICE_WAIT_SESSIONS = 10
PRICE_BREAK_DOWN = -0.35
PRICE_BREAK_UP = 0.50

OUTCOME_COLUMNS = (
    "guess_id",
    "model_id",
    "model_version",
    "ticker",
    "as_of_date",
    "horizon",
    "target_date",
    "realized_return",
    "right",
    "always_up_right",
    "abs_error",
    "counted",
    "reason",
    "scored_at",
)

GUESS_COLUMNS = (
    "guess_id",
    "model_id",
    "model_version",
    "run_id",
    "ticker",
    "as_of_date",
    "horizon",
    "horizon_sessions",
    "issued_at",
    "origin_close",
    "predicted_return",
    "implied_close",
    "direction",
    "train_end_date",
    "target_date_est",
)

# What scoring reads; the other columns would only fill memory (12,000 US guesses a day).
GUESS_INPUTS = (
    "guess_id", "model_id", "model_version", "ticker", "as_of_date", "horizon", "horizon_sessions", "issued_at",
    "predicted_return", "direction",
)
OUTCOME_INPUTS = ("guess_id", "model_id", "ticker", "as_of_date", "horizon", "reason")
PRICE_INPUTS = ("ticker", "date", "close", "adj_close", "volume")


def _now_utc() -> datetime:
    """Single patchable UTC clock for final-session scoring checks."""
    return datetime.now(timezone.utc)


def _parse_issued_at(raw: object) -> Optional[datetime]:
    """Parse an ISO timestamp to a timezone-aware UTC datetime, or None if missing/invalid."""
    if raw is None or (isinstance(raw, float) and np.isnan(raw)):
        return None
    try:
        if pd.isna(raw):
            return None
    except (TypeError, ValueError):
        pass
    text = str(raw).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_late(issued_dt: Optional[datetime], first_session_after: str, market: Market | None = None) -> bool:
    """True if issued at or after the market's open on the first trading session after ``as_of_date``."""
    if issued_dt is None or pd.isna(issued_dt):
        return True
    market = market or settings.MARKET_PROFILE
    cutoff = datetime.combine(date.fromisoformat(first_session_after), market.open, tzinfo=market.tz)
    return issued_dt >= cutoff.astimezone(timezone.utc)


def _build_price_index(features: pd.DataFrame) -> dict[str, tuple[np.ndarray, np.ndarray, dict[str, float]]]:
    """Per-ticker sorted dates, positive ``adj_close`` values, and date->price lookup."""
    if features.empty:
        return {}
    px_col = "adj_close" if "adj_close" in features.columns else "close"
    df = features[["ticker", "date", px_col]].copy()
    df["ticker"] = df["ticker"].astype(str).str.upper()
    df["date"] = df["date"].astype(str).str.slice(0, 10)
    df["px"] = pd.to_numeric(df[px_col], errors="coerce").astype(float)
    df = df.dropna(subset=["date", "px"])
    df = df[np.isfinite(df["px"]) & (df["px"] > 0.0)]
    df = df.drop_duplicates(subset=["ticker", "date"], keep="last").sort_values(["ticker", "date"])

    out: dict[str, tuple[np.ndarray, np.ndarray, dict[str, float]]] = {}
    for ticker, grp in df.groupby("ticker", sort=False):
        dates = grp["date"].to_numpy(dtype=object)
        vals = grp["px"].to_numpy(dtype=float)
        out[str(ticker)] = (dates, vals, dict(zip(dates.tolist(), vals.tolist())))
    return out


def _window_has_price_break(
    dates: np.ndarray,
    vals: np.ndarray,
    as_of_date: str,
    target_date: str,
) -> bool:
    """True if any consecutive observed daily move in ``(as_of_date, target_date]`` is outside [-35%, +50%]."""
    start = int(np.searchsorted(dates, as_of_date, side="left"))
    end = int(np.searchsorted(dates, target_date, side="right"))
    if end - start < 2:
        return False
    window = vals[start:end]
    prev = window[:-1]
    curr = window[1:]
    valid = (prev > 0.0) & np.isfinite(prev) & np.isfinite(curr)
    if not valid.any():
        return False
    moves = (curr[valid] / prev[valid]) - 1.0
    return bool(np.any((moves < PRICE_BREAK_DOWN) | (moves > PRICE_BREAK_UP)))


def import_legacy_predictions() -> int:
    """One-time import of existing ``gold_predictions`` rows as retired ``per-stock-gb`` guesses.

    Runs only when ``gold_prediction_guesses`` is empty/absent. Idempotent on repeated calls.
    """
    existing = read_delta_table(TABLE_PATHS["gold_prediction_guesses"], columns=["guess_id"])
    if not existing.empty:
        return 0

    legacy = read_delta_table(TABLE_PATHS["gold_predictions"])
    if legacy.empty:
        return 0

    rows = []
    for _, r in legacy.iterrows():
        ticker = r.get("ticker")
        as_of_raw = r.get("as_of_date")
        if pd.isna(ticker) or pd.isna(as_of_raw):
            continue
        ticker_s = str(ticker).upper()
        as_of_s = str(as_of_raw)[:10]
        version_s = str(r.get("model_version")) if pd.notna(r.get("model_version")) else "v2.0-return-gb"
        pred_ret = float(r["predicted_return"]) if pd.notna(r.get("predicted_return")) else np.nan
        origin_close = float(r["current_close"]) if pd.notna(r.get("current_close")) else np.nan
        implied_close = float(r["implied_close"]) if pd.notna(r.get("implied_close")) else np.nan

        raw_dir = str(r.get("direction", "")).upper() if pd.notna(r.get("direction")) else ""
        if raw_dir in {"BULLISH", "UP"}:
            direction = "UP"
        elif raw_dir in {"BEARISH", "DOWN"}:
            direction = "DOWN"
        else:
            direction = "UP" if (np.isfinite(pred_ret) and pred_ret >= 0.0) else "DOWN"

        issued_at = str(r["_predicted_at"]) if ("_predicted_at" in r and pd.notna(r.get("_predicted_at"))) else None
        train_end = str(r["train_end_date"])[:10] if ("train_end_date" in r and pd.notna(r.get("train_end_date"))) else None

        rows.append({
            "guess_id": make_guess_id(LEGACY_MODEL_ID, version_s, LEGACY_RUN_ID, ticker_s, as_of_s, "1D"),
            "model_id": LEGACY_MODEL_ID,
            "model_version": version_s,
            "run_id": LEGACY_RUN_ID,
            "ticker": ticker_s,
            "as_of_date": as_of_s,
            "horizon": "1D",
            "horizon_sessions": 1,
            "issued_at": issued_at,
            "origin_close": origin_close,
            "predicted_return": pred_ret,
            "implied_close": implied_close,
            "direction": direction,
            "train_end_date": train_end,
            "target_date_est": add_weekdays(as_of_s, 1),
        })

    if not rows:
        return 0

    df = pd.DataFrame(rows, columns=GUESS_COLUMNS)
    df["horizon_sessions"] = df["horizon_sessions"].astype("int64")
    upsert_delta_table(df, TABLE_PATHS["gold_prediction_guesses"], key_cols=["guess_id"])
    logger.info("Imported %d legacy gold_predictions rows as %s.", len(df), LEGACY_MODEL_ID)
    return len(df)


def score_predictions(*, now_fn: Optional[Callable[[], datetime]] = None) -> pd.DataFrame:
    """Evaluate all pending guesses against current Gold prices and append new outcomes."""
    try:
        import_legacy_predictions()
    except Exception:
        logger.warning("Legacy prediction import failed; continuing to score existing guesses.", exc_info=True)

    guesses = read_delta_table(TABLE_PATHS["gold_prediction_guesses"], columns=GUESS_INPUTS)
    if guesses.empty:
        return pd.DataFrame(columns=OUTCOME_COLUMNS)

    if "issued_at" not in guesses.columns:
        guesses["issued_at"] = None

    now_utc = (now_fn or _now_utc)()
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        now_utc = now_utc.astimezone(timezone.utc)

    features = read_delta_table(TABLE_PATHS["gold_stock_features"], columns=PRICE_INPUTS)
    calendar = [
        d for d in market_calendar(features)
        if now_utc > intraday_store.session_final_after(d)
    ]
    if not calendar:
        logger.warning("No final market calendar sessions in gold_stock_features; skipping scoring.")
        return pd.DataFrame(columns=OUTCOME_COLUMNS)

    existing_outcomes = read_delta_table(TABLE_PATHS["gold_prediction_outcomes"], columns=OUTCOME_INPUTS)
    pending = guesses
    if not existing_outcomes.empty:
        pending = guesses[~guesses["guess_id"].astype(str).isin(existing_outcomes["guess_id"].astype(str))].copy()
    del guesses
    if pending.empty:
        return pd.DataFrame(columns=OUTCOME_COLUMNS)

    pending["_as_of"] = pending["as_of_date"].astype(str).str.slice(0, 10)
    # Most pending guesses are long ones whose target session is months away: drop them before the row loop.
    first_after = pending["_as_of"].map({d: bisect_right(calendar, d) for d in pending["_as_of"].unique()})
    pending = pending[first_after + pending["horizon_sessions"].astype(int) <= len(calendar)].copy()
    if pending.empty:
        return pd.DataFrame(columns=OUTCOME_COLUMNS)
    seen_ontime: set[tuple[str, str, str, str]] = set()
    if not existing_outcomes.empty:
        # Only slots of a day that still has pending guesses can be taken again.
        same_day = existing_outcomes["as_of_date"].astype(str).str.slice(0, 10).isin(pending["_as_of"].unique())
        ontime = existing_outcomes[same_day & (existing_outcomes["reason"].fillna("").astype(str) != "late")]
        seen_ontime = set(zip(
            ontime["model_id"].astype(str),
            ontime["ticker"].astype(str).str.upper(),
            ontime["as_of_date"].astype(str).str.slice(0, 10),
            ontime["horizon"].astype(str),
        ))
    pending["_ticker"] = pending["ticker"].astype(str).str.upper()
    parsed_dts = [_parse_issued_at(v) for v in pending["issued_at"]]
    # Keep object dtype so pandas never coerces missing datetimes into NaT when mixed with valid ones.
    pending["_issued_dt"] = pd.Series(parsed_dts, index=pending.index, dtype=object)
    # Sort so the earliest on-time run always wins the slot deterministically.
    pending["_issued_missing"] = [dt is None for dt in parsed_dts]
    pending["_issued_ts"] = [dt.timestamp() if dt is not None else float("inf") for dt in parsed_dts]
    pending = pending.sort_values(
        ["model_id", "_ticker", "_as_of", "horizon", "_issued_missing", "_issued_ts", "guess_id"]
    )

    price_index = _build_price_index(features)
    scored_at = now_utc.isoformat()
    max_cal_idx = len(calendar) - 1
    new_rows = []

    for _, g in pending.iterrows():
        as_of_s = g["_as_of"]
        ticker_s = g["_ticker"]
        model_id = str(g["model_id"])
        model_version = str(g["model_version"])
        horizon = str(g["horizon"])
        h = int(g["horizon_sessions"])
        guess_id = str(g["guess_id"])
        raw_dt = g["_issued_dt"]
        issued_dt: Optional[datetime] = None if (raw_dt is None or pd.isna(raw_dt)) else raw_dt

        after_idx = bisect_right(calendar, as_of_s)
        target_idx = after_idx + h - 1
        if target_idx > max_cal_idx:
            # Target trading session is not in the data yet.
            continue

        target_date = calendar[target_idx]
        first_after_date = calendar[after_idx]
        is_late = _is_late(issued_dt, first_after_date)
        slot = (model_id, ticker_s, as_of_s, horizon)

        if is_late:
            base_reason: Optional[str] = "late"
        elif slot in seen_ontime:
            base_reason = "repeat"
        else:
            base_reason = None
            seen_ontime.add(slot)

        t_data = price_index.get(ticker_s)
        p0 = t_data[2].get(as_of_s) if t_data is not None else None
        p1 = t_data[2].get(target_date) if t_data is not None else None
        have_prices = p0 is not None and p1 is not None and p0 > 0.0 and p1 > 0.0
        sessions_after = max_cal_idx - target_idx

        if not have_prices:
            if sessions_after < NO_PRICE_WAIT_SESSIONS:
                # Wait up to 10 sessions for a late price before finalizing as no_price/missing.
                continue
            reason = base_reason if base_reason is not None else "no_price"
            new_rows.append({
                "guess_id": guess_id,
                "model_id": model_id,
                "model_version": model_version,
                "ticker": ticker_s,
                "as_of_date": as_of_s,
                "horizon": horizon,
                "target_date": target_date,
                "realized_return": np.nan,
                "right": pd.NA,
                "always_up_right": pd.NA,
                "abs_error": np.nan,
                "counted": False,
                "reason": reason,
                "scored_at": scored_at,
            })
            continue

        realized = float(p1 / p0 - 1.0)
        direction = str(g["direction"]).upper()
        if realized == 0.0:
            is_right = False
        else:
            is_right = (direction == "UP" and realized > 0.0) or (direction == "DOWN" and realized < 0.0)
        always_up_right = bool(realized > 0.0)

        pred_ret_raw = g.get("predicted_return")
        pred_ret = float(pred_ret_raw) if pd.notna(pred_ret_raw) else np.nan
        abs_error = float(abs(realized - pred_ret)) if np.isfinite(pred_ret) else np.nan

        has_break = _window_has_price_break(t_data[0], t_data[1], as_of_s, target_date)
        reason = base_reason if base_reason is not None else ("price_break" if has_break else None)
        counted = reason is None

        new_rows.append({
            "guess_id": guess_id,
            "model_id": model_id,
            "model_version": model_version,
            "ticker": ticker_s,
            "as_of_date": as_of_s,
            "horizon": horizon,
            "target_date": target_date,
            "realized_return": realized,
            "right": bool(is_right),
            "always_up_right": always_up_right,
            "abs_error": abs_error,
            "counted": bool(counted),
            "reason": reason,
            "scored_at": scored_at,
        })

    if not new_rows:
        return pd.DataFrame(columns=OUTCOME_COLUMNS)

    out_df = pd.DataFrame(new_rows, columns=OUTCOME_COLUMNS)
    out_df["right"] = pd.array(out_df["right"], dtype="boolean")
    out_df["always_up_right"] = pd.array(out_df["always_up_right"], dtype="boolean")
    out_df["counted"] = pd.array(out_df["counted"], dtype="boolean")
    out_df["realized_return"] = out_df["realized_return"].astype(float)
    out_df["abs_error"] = out_df["abs_error"].astype(float)
    # Insert-only: every row in out_df has a guess_id not present in existing_outcomes.
    mode = "append" if not existing_outcomes.empty else "overwrite"
    write_delta_table(out_df, TABLE_PATHS["gold_prediction_outcomes"], mode=mode)
    logger.info(
        "Scored %d prediction guesses (%d counted).",
        len(out_df),
        int(out_df["counted"].sum()),
    )
    return out_df


def run_score_predictions(run_id: Optional[str] = None) -> pd.DataFrame:
    """Pipeline-safe entry point: logs and swallows errors so scoring never stops the pipeline."""
    rid = run_id or new_run_id()
    logger.info("=== Scoring past predictions (run=%s) ===", rid)
    try:
        return score_predictions()
    except Exception:
        logger.warning("Prediction scoring failed (run=%s); continuing.", rid, exc_info=True)
        return pd.DataFrame(columns=OUTCOME_COLUMNS)


if __name__ == "__main__":
    require_market()
    run_score_predictions()
