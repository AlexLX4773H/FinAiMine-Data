"""Train every registered multi-horizon forecaster, run purged walk-forward backtests, and persist guesses.

For each registered model (see ``models/registry.py``) and each horizon in ``models/horizons.py``:
1. Score any newly matured past guesses first (errors are logged and never block training), unless
   the caller already scored them (``score_first=False``).
2. Load optional shareholding and company-profile context tables and enrich the shared panel once.
   Missing optional tables never break ``pooled-gb``; ``stock-gb`` runs with ``NaN`` shareholding
   columns when ``silver_shareholding`` is absent, and ``sector-gb`` is skipped with a clear log
   message when ``silver_company_profile`` is absent.
3. Run an expanding walk-forward backtest from the middle of history in yearly (252-session)
   steps, purging training rows whose ``h``-session label window reaches into the test fold.
4. Refit on every row with a matured label and emit guesses for stocks with >= 80 sessions
   of history and a finite ``adj_close`` for the newest session.
5. Write:
   - ``gold_prediction_guesses`` (all models, all horizons, append-only)
   - ``gold_prediction_backtests`` (one summary row per model, version, run, horizon)
   - ``gold_predictions`` (default model's 1D guesses only, keeping the legacy schema with
     per-ticker walk-forward stats and the "always up" direction baseline)
"""

from dataclasses import dataclass, field
import datetime
import json
import logging
import os
from pathlib import Path
import tempfile
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

import joblib
import numpy as np
import pandas as pd

from config import settings
from config.market_args import require_market
from config.markets import IN
from config.settings import ARTIFACTS_DIR, TABLE_PATHS, is_index_ticker, new_run_id
from config.spark_config import read_delta_table, upsert_delta_table, write_delta_table
from etl import run_state
from etl.score_predictions import GUESS_COLUMNS, PRICE_INPUTS, run_score_predictions
from models.base import Forecaster
from models.context import ModelContext, enrich_model_panel, load_model_context
from models.features import attach_horizon_label, build_feature_panel
from models.horizons import HORIZONS, MIN_HISTORY_SESSIONS, add_weekdays, make_guess_id
from models.registry import DEFAULT_MODEL_ID, FORECASTERS

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

YEARLY_STEP_SESSIONS = 252
MIN_TRAIN_ROWS = 20

BACKTEST_COLUMNS = (
    "model_id",
    "model_version",
    "run_id",
    "horizon",
    "tested_from",
    "tested_to",
    "n",
    "right_pct",
    "always_up_pct",
    "up_said",
    "up_right",
    "down_said",
    "down_right",
    "mae",
    "baseline_mae",
    "periods",
    "created_at",
)

LEGACY_PRED_COLUMNS = (
    "ticker",
    "as_of_date",
    "current_close",
    "predicted_return",
    "implied_close",
    "baseline_return",
    "direction",
    "model_version",
    "horizon",
    "test_mae_return",
    "test_direction_accuracy",
    "baseline_mae_return",
    "baseline_direction_accuracy",
    "beats_baseline",
    "train_end_date",
    "_predicted_at",
)


@dataclass
class TrainingReport:
    """Structured outcome of a training run, used by the model-only pipeline."""

    run_id: str
    gold_usable: bool = False
    succeeded: List[str] = field(default_factory=list)
    skipped: List[str] = field(default_factory=list)
    failed: List[str] = field(default_factory=list)
    guesses_written: int = 0
    backtests_written: int = 0
    predictions_written: int = 0
    wall_seconds: float = 0.0
    per_model: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.gold_usable and not self.failed and bool(self.succeeded)


def training_failures(report: TrainingReport) -> List[str]:
    """Why a training run counts as failed; empty if it went well."""
    failures: List[str] = []
    if not report.gold_usable:
        failures.append("train (gold_stock_features is empty or unusable)")
    if report.failed:
        failures.append("train (failed model(s): " + ", ".join(report.failed) + ")")
    if report.gold_usable and not report.failed and not report.succeeded:
        skipped_msg = ", ".join(report.skipped) if report.skipped else "none"
        failures.append(f"train (no model produced any guesses; skipped: {skipped_msg})")
    return failures


def _atomic_dump_joblib(obj: Any, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.stem}.", suffix=".tmp", dir=str(dest.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        joblib.dump(obj, tmp_path)
        os.replace(tmp_path, dest)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _atomic_write_json(payload: Dict[str, Any], dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.stem}.", suffix=".tmp", dir=str(dest.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp_path, dest)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _direction_right(y_true: np.ndarray, y_pred: np.ndarray) -> np.ndarray:
    """Boolean array: UP matches ``y_true > 0``, DOWN matches ``y_true < 0``, 0 is wrong for both."""
    pred_up = y_pred >= 0.0
    return np.where(pred_up, y_true > 0.0, y_true < 0.0)


def _walk_forward_folds(
    active_dates: Sequence[str],
    cal_pos: Dict[str, int],
    step: int = YEARLY_STEP_SESSIONS,
) -> List[Tuple[int, int, str, str]]:
    """Expanding walk-forward folds starting at the midpoint of history, stepping by ``step`` sessions."""
    n = len(active_dates)
    if n < 2:
        return []
    mid = n // 2
    folds: List[Tuple[int, int, str, str]] = []
    for start in range(mid, n, step):
        end = min(start + step, n) - 1
        d_start = active_dates[start]
        d_end = active_dates[end]
        if d_start in cal_pos and d_end in cal_pos:
            folds.append((cal_pos[d_start], cal_pos[d_end], d_start, d_end))
    return folds


def _summarize_backtest(
    model_id: str,
    model_version: str,
    run_id: str,
    horizon_id: str,
    horizon_sessions: int,
    oos_dates: Sequence[str],
    y_true: np.ndarray,
    y_pred: np.ndarray,
    created_at: str,
) -> Optional[dict]:
    n = int(len(y_true))
    if n == 0:
        return None
    right = _direction_right(y_true, y_pred)
    always_up = y_true > 0.0
    pred_up = y_pred >= 0.0
    pred_down = ~pred_up
    unique_dates = len(set(oos_dates))
    periods = max(1, unique_dates // horizon_sessions) if unique_dates > 0 else 0

    return {
        "model_id": model_id,
        "model_version": model_version,
        "run_id": run_id,
        "horizon": horizon_id,
        "tested_from": str(min(oos_dates)),
        "tested_to": str(max(oos_dates)),
        "n": n,
        "right_pct": round(float(np.mean(right)) * 100.0, 4),
        "always_up_pct": round(float(np.mean(always_up)) * 100.0, 4),
        "up_said": int(pred_up.sum()),
        "up_right": int((pred_up & right).sum()),
        "down_said": int(pred_down.sum()),
        "down_right": int((pred_down & right).sum()),
        "mae": float(np.mean(np.abs(y_true - y_pred))),
        "baseline_mae": float(np.mean(np.abs(y_true))),
        "periods": int(periods),
        "created_at": created_at,
    }


def _per_ticker_1d_metrics(
    oos_tickers: Sequence[str],
    y_true: np.ndarray,
    y_pred: np.ndarray,
) -> Dict[str, dict]:
    """Per-ticker walk-forward 1D accuracy vs always-up and MAE vs zero-return."""
    if len(y_true) == 0:
        return {}
    df = pd.DataFrame({
        "ticker": list(oos_tickers),
        "y_true": y_true,
        "y_pred": y_pred,
    })
    out: Dict[str, dict] = {}
    for ticker, grp in df.groupby("ticker", sort=False):
        yt = grp["y_true"].to_numpy(dtype=float)
        yp = grp["y_pred"].to_numpy(dtype=float)
        if len(yt) == 0:
            continue
        test_mae = float(np.mean(np.abs(yt - yp)))
        base_mae = float(np.mean(np.abs(yt)))
        test_dir = float(np.mean(_direction_right(yt, yp)))
        base_dir = float(np.mean(yt > 0.0))
        out[str(ticker)] = {
            "test_mae_return": test_mae,
            "test_direction_accuracy": test_dir,
            "baseline_mae_return": base_mae,
            "baseline_direction_accuracy": base_dir,
            "beats_baseline": bool(test_dir > base_dir and test_mae < base_mae),
        }
    return out


def _run_one_model(
    model_cls: type[Forecaster],
    panel: pd.DataFrame,
    calendar: list[str],
    cal_adj_close: dict[str, pd.Series],
    target_set: Optional[set[str]],
    run_id: str,
    issued_at: str,
    persist_artifacts: bool,
    context: ModelContext,
) -> Tuple[List[dict], List[dict], List[dict], Dict[str, Any]]:
    probe = model_cls()
    model_id = probe.id
    model_version = probe.version
    cal_pos = {d: i for i, d in enumerate(calendar)}

    active_dates = sorted(panel.loc[panel["cal_idx"] >= 0, "date"].unique().tolist())
    folds = _walk_forward_folds(active_dates, cal_pos)

    # Latest row per eligible equity ticker for final live guesses.
    eligible_latest = (
        panel.sort_values(["ticker", "date"])
        .drop_duplicates(subset=["ticker"], keep="last")
        .copy()
    )
    eligible_latest = eligible_latest[
        (eligible_latest["history_count"] >= MIN_HISTORY_SESSIONS)
        & np.isfinite(eligible_latest["origin_close"])
        & (eligible_latest["origin_close"] > 0.0)
        & np.isfinite(eligible_latest["adj_close"])
    ]
    if target_set is not None:
        eligible_latest = eligible_latest[eligible_latest["ticker"].isin(target_set)]
    # The final fit has seen every stock's returns up to the newest session, so a guess from an
    # older price would be made with knowledge of days after it. Such a stock keeps its last guess.
    behind = eligible_latest["cal_idx"] < panel["cal_idx"].max()
    if behind.any():
        logger.warning(
            "Model %s: no new guess for %d stock(s) without a price for the newest session: %s",
            model_id, int(behind.sum()), ", ".join(sorted(eligible_latest.loc[behind, "ticker"])[:10]),
        )
        eligible_latest = eligible_latest[~behind]

    cal_idx_arr = panel["cal_idx"].to_numpy(dtype=int)
    # Past tests score only rows that would have been given a guess at the time.
    enough_history = panel["history_count"].to_numpy(dtype=int) >= MIN_HISTORY_SESSIONS
    model_guesses: List[dict] = []
    model_backtests: List[dict] = []
    model_1d_oos: Dict[str, dict] = {}
    default_1d_rows: List[Tuple[dict, str]] = []
    horizons_manifest: Dict[str, Any] = {}
    latest_train_end: Optional[str] = None

    model_art_dir = ARTIFACTS_DIR / model_id
    if persist_artifacts:
        model_art_dir.mkdir(parents=True, exist_ok=True)

    for h_spec in HORIZONS:
        h_id = h_spec.id
        h_sessions = h_spec.sessions

        labels = attach_horizon_label(panel, cal_adj_close, h_sessions)
        y_all = labels.to_numpy(dtype=float)
        finite_y = np.isfinite(y_all) & (cal_idx_arr >= 0)

        # ---- Walk-forward backtest with h-session purge
        oos_dates_parts: List[np.ndarray] = []
        oos_tickers_parts: List[np.ndarray] = []
        oos_true_parts: List[np.ndarray] = []
        oos_pred_parts: List[np.ndarray] = []

        for test_start_idx, test_end_idx, _d_start, _d_end in folds:
            # Purge any training row whose label window [idx, idx + h] enters the test period.
            train_mask = finite_y & (cal_idx_arr + h_sessions < test_start_idx)
            test_mask = finite_y & enough_history & (cal_idx_arr >= test_start_idx) & (cal_idx_arr <= test_end_idx)
            if int(train_mask.sum()) < MIN_TRAIN_ROWS or int(test_mask.sum()) == 0:
                continue

            train_df = panel.loc[train_mask].copy()
            train_df["label"] = y_all[train_mask]
            test_df = panel.loc[test_mask]

            fold_model = model_cls()
            fold_model.fit(train_df, h_sessions)
            preds = np.asarray(fold_model.predict(test_df), dtype=float)
            ok = np.isfinite(preds)
            if not ok.any():
                continue

            oos_dates_parts.append(test_df["date"].to_numpy()[ok])
            oos_tickers_parts.append(test_df["ticker"].to_numpy()[ok])
            oos_true_parts.append(y_all[test_mask][ok])
            oos_pred_parts.append(preds[ok])

        if oos_true_parts:
            all_oos_dates = np.concatenate(oos_dates_parts).tolist()
            all_oos_tickers = np.concatenate(oos_tickers_parts).tolist()
            all_oos_true = np.concatenate(oos_true_parts)
            all_oos_pred = np.concatenate(oos_pred_parts)
            bt_row = _summarize_backtest(
                model_id=model_id,
                model_version=model_version,
                run_id=run_id,
                horizon_id=h_id,
                horizon_sessions=h_sessions,
                oos_dates=all_oos_dates,
                y_true=all_oos_true,
                y_pred=all_oos_pred,
                created_at=issued_at,
            )
            if bt_row is not None:
                model_backtests.append(bt_row)
            if model_id == DEFAULT_MODEL_ID and h_id == "1D":
                model_1d_oos = _per_ticker_1d_metrics(all_oos_tickers, all_oos_true, all_oos_pred)

        # ---- Final refit on all matured labels
        if int(finite_y.sum()) < MIN_TRAIN_ROWS:
            logger.warning("Model %s horizon %s skipped: only %d matured rows.", model_id, h_id, int(finite_y.sum()))
            continue

        full_train = panel.loc[finite_y].copy()
        full_train["label"] = y_all[finite_y]
        train_end_date = str(full_train["date"].max())
        latest_train_end = train_end_date

        final_model = model_cls()
        final_model.fit(full_train, h_sessions)
        horizons_manifest[h_id] = {
            "sessions": int(h_sessions),
            "train_end_date": train_end_date,
            "features": list(getattr(final_model, "feature_cols", ())),
        }

        if persist_artifacts:
            try:
                _atomic_dump_joblib(final_model, model_art_dir / f"{h_id}.joblib")
            except Exception as exc:
                logger.info("Could not persist artifact for %s/%s: %s", model_id, h_id, exc)

        if eligible_latest.empty:
            continue

        live_preds = np.asarray(final_model.predict(eligible_latest), dtype=float)
        for (_, row), pred_val in zip(eligible_latest.iterrows(), live_preds):
            if not np.isfinite(pred_val):
                continue
            ticker_s = str(row["ticker"]).upper()
            as_of_s = str(row["date"])[:10]
            origin_close = float(row["origin_close"])
            pred_ret = float(pred_val)
            implied_close = round(origin_close * (1.0 + pred_ret), 2)
            direction = "UP" if pred_ret >= 0.0 else "DOWN"
            guess_row = {
                "guess_id": make_guess_id(model_id, model_version, run_id, ticker_s, as_of_s, h_id),
                "model_id": model_id,
                "model_version": model_version,
                "run_id": run_id,
                "ticker": ticker_s,
                "as_of_date": as_of_s,
                "horizon": h_id,
                "horizon_sessions": int(h_sessions),
                "issued_at": issued_at,
                "origin_close": origin_close,
                "predicted_return": round(pred_ret, 6),
                "implied_close": implied_close,
                "direction": direction,
                "train_end_date": train_end_date,
                "target_date_est": add_weekdays(as_of_s, h_sessions),
            }
            model_guesses.append(guess_row)
            if model_id == DEFAULT_MODEL_ID and h_id == "1D":
                default_1d_rows.append((guess_row, train_end_date))

    if persist_artifacts and horizons_manifest:
        try:
            _atomic_write_json(
                {
                    "model_id": model_id,
                    "version": model_version,
                    "run_id": run_id,
                    "trained_at": issued_at,
                    "train_end_date": latest_train_end,
                    "folds": len(folds),
                    "has_profiles": context.has_profiles,
                    "has_shareholding": context.has_shareholding,
                    "horizons": horizons_manifest,
                },
                model_art_dir / "manifest.json",
            )
        except Exception as exc:
            logger.info("Could not write manifest for %s: %s", model_id, exc)

    # Project default model's 1D guesses into legacy gold_predictions schema.
    model_legacy_1d: List[dict] = []
    for guess_row, train_end_date in default_1d_rows:
        ticker_s = guess_row["ticker"]
        m = model_1d_oos.get(ticker_s)
        model_legacy_1d.append({
            "ticker": ticker_s,
            "as_of_date": guess_row["as_of_date"],
            "current_close": guess_row["origin_close"],
            "predicted_return": guess_row["predicted_return"],
            "implied_close": guess_row["implied_close"],
            "baseline_return": 0.0,
            "direction": "BULLISH" if guess_row["direction"] == "UP" else "BEARISH",
            "model_version": guess_row["model_version"],
            "horizon": "1-session",
            "test_mae_return": m["test_mae_return"] if m else np.nan,
            "test_direction_accuracy": m["test_direction_accuracy"] if m else np.nan,
            "baseline_mae_return": m["baseline_mae_return"] if m else np.nan,
            "baseline_direction_accuracy": m["baseline_direction_accuracy"] if m else np.nan,
            "beats_baseline": bool(m["beats_baseline"]) if m else False,
            "train_end_date": train_end_date,
            "_predicted_at": issued_at,
        })

    stats = {
        "folds": len(folds),
        "guesses": len(model_guesses),
        "backtests": len(model_backtests),
        "eligible_stocks": int(len(eligible_latest)),
    }
    return model_guesses, model_backtests, model_legacy_1d, stats


def train_and_predict_all(
    tickers: Optional[List[str]] = None,
    run_id: Optional[str] = None,
    forecasters: Optional[Sequence[type[Forecaster]]] = None,
    persist_artifacts: bool = True,
    score_first: bool = True,
) -> pd.DataFrame:
    preds, _report = train_and_predict_with_report(
        tickers=tickers,
        run_id=run_id,
        forecasters=forecasters,
        persist_artifacts=persist_artifacts,
        score_first=score_first,
    )
    return preds


def train_and_predict_with_report(
    tickers: Optional[List[str]] = None,
    run_id: Optional[str] = None,
    forecasters: Optional[Sequence[type[Forecaster]]] = None,
    persist_artifacts: bool = True,
    score_first: bool = True,
) -> Tuple[pd.DataFrame, TrainingReport]:
    rid = run_id or new_run_id()
    logger.info("=== Starting multi-horizon model training (run=%s) ===", rid)
    with run_state.recording("train", rid) as rec:
        preds, report = _train_and_predict_all(
            tickers=tickers,
            run_id=rid,
            forecasters=forecasters if forecasters is not None else FORECASTERS,
            persist_artifacts=persist_artifacts,
            score_first=score_first,
        )
        rec.rows = len(preds)
    return preds, report


def _train_and_predict_all(
    *,
    tickers: Optional[List[str]],
    run_id: str,
    forecasters: Sequence[type[Forecaster]],
    persist_artifacts: bool,
    score_first: bool = True,
) -> Tuple[pd.DataFrame, TrainingReport]:
    t0 = time.perf_counter()
    report = TrainingReport(run_id=run_id)

    if score_first:
        # Score matured guesses (and import legacy gold_predictions on first run) before fitting.
        run_score_predictions(run_id=run_id)

    df_features = read_delta_table(TABLE_PATHS["gold_stock_features"], columns=PRICE_INPUTS)
    if df_features.empty:
        logger.warning("No gold_stock_features to train on.")
        report.wall_seconds = time.perf_counter() - t0
        return pd.DataFrame(), report

    panel, calendar, cal_adj_close = build_feature_panel(df_features)
    del df_features
    if panel.empty or not calendar:
        logger.warning("No equity feature rows to train on.")
        report.wall_seconds = time.perf_counter() - t0
        return pd.DataFrame(), report

    report.gold_usable = True
    context = load_model_context()
    if settings.MARKET_PROFILE == IN and not context.has_shareholding:
        logger.warning(
            "silver_shareholding is missing or empty; stock-gb will run without shareholding features."
        )
    if not context.has_profiles:
        logger.warning(
            "silver_company_profile is missing or empty; sector-gb will be skipped."
        )
    panel = enrich_model_panel(panel, context)

    target_set = (
        {str(t).upper() for t in tickers if not is_index_ticker(str(t))}
        if tickers
        else None
    )
    issued_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    if persist_artifacts:
        ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)

    all_guesses: List[dict] = []
    all_backtests: List[dict] = []
    all_legacy_1d: List[dict] = []

    for model_cls in forecasters:
        name = getattr(model_cls, "id", model_cls.__name__)
        if name == "sector-gb" and not context.has_profiles:
            logger.warning("Skipping model %s: silver_company_profile is missing or empty.", name)
            report.skipped.append(name)
            report.per_model[name] = {"status": "skipped", "reason": "missing_company_profile"}
            continue
        mt0 = time.perf_counter()
        try:
            logger.info("Training model %s...", name)
            guesses, backtests, legacy_1d, stats = _run_one_model(
                model_cls=model_cls,
                panel=panel,
                calendar=calendar,
                cal_adj_close=cal_adj_close,
                target_set=target_set,
                run_id=run_id,
                issued_at=issued_at,
                persist_artifacts=persist_artifacts,
                context=context,
            )
            all_guesses.extend(guesses)
            all_backtests.extend(backtests)
            all_legacy_1d.extend(legacy_1d)
            elapsed = time.perf_counter() - mt0
            if not guesses:
                reason = "insufficient_history" if stats.get("eligible_stocks", 0) == 0 else "no_guesses"
                report.skipped.append(name)
                report.per_model[name] = {
                    "status": "skipped",
                    "reason": reason,
                    "seconds": round(elapsed, 2),
                    **stats,
                }
                logger.warning(
                    "Model %s skipped in %.1fs: produced 0 guesses (reason=%s, eligible_stocks=%d).",
                    name,
                    elapsed,
                    reason,
                    stats.get("eligible_stocks", 0),
                )
            else:
                report.succeeded.append(name)
                report.per_model[name] = {"status": "succeeded", "seconds": round(elapsed, 2), **stats}
                logger.info(
                    "Model %s finished in %.1fs: %d guesses, %d backtest summaries.",
                    name,
                    elapsed,
                    len(guesses),
                    len(backtests),
                )
        except Exception as exc:
            elapsed = time.perf_counter() - mt0
            report.failed.append(name)
            report.per_model[name] = {"status": "failed", "seconds": round(elapsed, 2), "error": str(exc)}
            logger.error("Model %s failed; continuing with remaining models.", name, exc_info=True)

    if all_guesses:
        guesses_df = pd.DataFrame(all_guesses, columns=GUESS_COLUMNS)
        guesses_df["horizon_sessions"] = guesses_df["horizon_sessions"].astype("int64")
        guesses_df = guesses_df.drop_duplicates(subset=["guess_id"], keep="first")
        guesses_path = TABLE_PATHS["gold_prediction_guesses"]
        existing_guesses = read_delta_table(guesses_path, columns=["guess_id"])
        existing_ids = (
            set(existing_guesses["guess_id"].astype(str))
            if not existing_guesses.empty and "guess_id" in existing_guesses.columns
            else set()
        )
        new_guesses = guesses_df[~guesses_df["guess_id"].astype(str).isin(existing_ids)].copy()
        skipped = len(guesses_df) - len(new_guesses)
        if skipped:
            logger.info("Skipped %d existing guess(es) in gold_prediction_guesses (append-only).", skipped)
        if not new_guesses.empty:
            mode = "append" if not existing_guesses.empty else "overwrite"
            write_delta_table(new_guesses, guesses_path, mode=mode)
            report.guesses_written = len(new_guesses)

    if all_backtests:
        bt_df = pd.DataFrame(all_backtests, columns=BACKTEST_COLUMNS)
        for col in ("n", "up_said", "up_right", "down_said", "down_right", "periods"):
            bt_df[col] = bt_df[col].astype("int64")
        upsert_delta_table(
            bt_df,
            TABLE_PATHS["gold_prediction_backtests"],
            key_cols=["model_id", "model_version", "run_id", "horizon"],
        )
        report.backtests_written = len(bt_df)

    report.wall_seconds = time.perf_counter() - t0
    if not all_legacy_1d:
        logger.warning("No default-model 1D predictions generated.")
        return pd.DataFrame(), report

    preds_df = pd.DataFrame(all_legacy_1d, columns=LEGACY_PRED_COLUMNS)
    preds_df["beats_baseline"] = preds_df["beats_baseline"].astype(bool)
    upsert_delta_table(
        preds_df,
        TABLE_PATHS["gold_predictions"],
        key_cols=["ticker", "as_of_date", "model_version"],
    )
    report.predictions_written = len(preds_df)
    n_beat = int(preds_df["beats_baseline"].sum())
    logger.info(
        "Wrote %d gold_predictions rows (%d beat baseline), %d guesses, %d backtests in %.1fs.",
        len(preds_df),
        n_beat,
        len(all_guesses),
        len(all_backtests),
        report.wall_seconds,
    )
    return preds_df, report


def main() -> None:
    _preds, report = train_and_predict_with_report()
    failures = training_failures(report)
    if failures:
        raise RuntimeError("Training failed: " + "; ".join(failures))


if __name__ == "__main__":
    require_market()
    main()
