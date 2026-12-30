"""Minimum data-quality checks. Warns; returns issue list."""

import logging
import math
from typing import List, Optional

import numpy as np
import pandas as pd

from config import settings, store
from config.market_args import require_market
from config.markets import IN
from config.settings import TABLE_PATHS, is_index_ticker, new_run_id
from config.spark_config import read_delta_table
from etl import run_state
from models.horizons import HORIZON_IDS
from models.registry import active_models

logger = logging.getLogger(__name__)

_EXPECTED_DIRECTIONS = {"UP", "DOWN"}
PRICE_COLS = ("ticker", "date", "open", "high", "low", "close", "volume")
GUESS_COLS = ("guess_id", "model_id", "model_version", "as_of_date", "horizon", "direction", "predicted_return")
OUTCOME_COLS = ("model_id", "ticker", "as_of_date", "horizon", "counted")
MAX_NAMES = 20


def _issues_prices(df: pd.DataFrame, layer: str) -> List[str]:
    issues = []
    if df.empty:
        issues.append(f"{layer}: empty")
        return issues
    if "close" in df:
        missing = df["close"].isna()
        if missing.any():
            latest = df["date"].max()
            count = int((missing & df["date"].eq(latest)).sum())
            issues.append(f"{layer}: {missing.sum()} missing closes ({count} on latest session {latest})")
    key_dups = df.duplicated(subset=["ticker", "date"]).sum()
    if key_dups:
        issues.append(f"{layer}: {key_dups} duplicate (ticker, date)")
    if {"high", "low"}.issubset(df.columns):
        bad_hl = (df["high"] < df["low"]).sum()
        if bad_hl:
            issues.append(f"{layer}: {bad_hl} rows high < low")
    if {"close", "high", "low"}.issubset(df.columns):
        outside = ((df["close"] > df["high"]) | (df["close"] < df["low"])).sum()
        if outside:
            issues.append(f"{layer}: {outside} rows close outside [low, high]")
    if "volume" in df.columns:
        neg_vol = (df["volume"] < 0).sum()
        if neg_vol:
            issues.append(f"{layer}: {neg_vol} negative volume")
    for col in ["open", "high", "low", "close"]:
        if col in df.columns:
            zeros = (df[col] == 0).sum()
            if zeros:
                issues.append(f"{layer}: {zeros} zero {col} (possible fill)")
    return issues


def _issues_session_gaps(df: pd.DataFrame, layer: str, index_ticker: str) -> List[str]:
    """Stocks without a row on a session between their own first and last one. The loader asks for old days only
    once, so a hole in Yahoo's answer would otherwise stay unnoticed."""
    if df.empty:
        return []
    days = df.loc[df["close"].notna(), ["ticker", "date"]].astype(str)
    sessions = np.sort(days.loc[days["ticker"] == index_ticker, "date"].unique())
    on_calendar = days[(days["ticker"] != index_ticker) & days["date"].isin(sessions)]
    if on_calendar.empty:
        return []
    spans = on_calendar.groupby("ticker")["date"].agg(["min", "max", "nunique"])
    expected = np.searchsorted(sessions, spans["max"]) - np.searchsorted(sessions, spans["min"]) + 1
    gaps = (expected - spans["nunique"]).loc[lambda n: n > 0].sort_values(ascending=False, kind="stable")
    if gaps.empty:
        return []
    more = f" and {len(gaps) - MAX_NAMES} more" if len(gaps) > MAX_NAMES else ""
    return [f"{layer}: {len(gaps)} stock(s) lack sessions between their first and last day "
            f"(a backfill loads them again): " + ", ".join(f"{t} {n}" for t, n in gaps.head(MAX_NAMES).items()) + more]


def _issues_fundamentals(fundamentals: pd.DataFrame, prices: pd.DataFrame) -> List[str]:
    """Flag TTM fundamentals whose implied EPS (net_income / shares) is off from EPS by >= 30x.

    Uses EPS rather than market_cap / revenue because high-multiple stocks (e.g. JIOFIN.NS at ~35x)
    would trigger false alarms on P/S. Skips nulls, historical rows and near-zero EPS.
    """
    issues: List[str] = []
    required = {"ticker", "period", "net_income", "eps", "market_cap"}
    if fundamentals.empty or prices.empty or not required.issubset(fundamentals.columns):
        return issues
    if not {"ticker", "date", "close"}.issubset(prices.columns):
        return issues

    ttm = fundamentals[fundamentals["period"].astype(str) == "TTM"].copy()
    if ttm.empty:
        return issues
    last_close = prices.sort_values("date").groupby("ticker")["close"].last()
    ttm["_latest_close"] = ttm["ticker"].map(last_close)

    for _, row in ttm.iterrows():
        ni = row["net_income"]
        eps = row["eps"]
        mcap = row["market_cap"]
        close = row["_latest_close"]
        if any(pd.isna(v) or not math.isfinite(float(v)) for v in (ni, eps, mcap, close)):
            continue
        ni, eps, mcap, close = float(ni), float(eps), float(mcap), float(close)
        if mcap <= 0 or close <= 0 or ni == 0 or abs(eps) < 0.1:
            continue
        implied_eps = ni / (mcap / close)
        if not math.isfinite(implied_eps) or implied_eps == 0:
            continue
        ratio = abs(eps / implied_eps)
        factor = max(ratio, 1.0 / ratio)
        if factor >= 30.0:
            issues.append(
                f"silver_fundamentals: {row['ticker']} eps ({eps:.2f}) vs implied EPS "
                f"({implied_eps:.4f}) is off by {factor:.1f}x (possible currency mismatch)"
            )
    return issues


def _issues_predictions(
    guesses: pd.DataFrame,
    outcomes: pd.DataFrame,
    gold: pd.DataFrame,
    *,
    expect_predictions: bool = False,
) -> List[str]:
    """Validate prediction ledger completeness, versions, duplicates, directions, and counted slots."""
    issues: List[str] = []
    if guesses.empty:
        if expect_predictions:
            issues.append("gold_prediction_guesses: empty (expected active model predictions)")
        return issues

    required = {"model_id", "horizon", "as_of_date"}
    if not required.issubset(guesses.columns):
        return issues

    if "guess_id" in guesses.columns:
        dup_ids = int(guesses["guess_id"].astype(str).duplicated().sum())
        if dup_ids:
            issues.append(f"gold_prediction_guesses: {dup_ids} duplicate guess_id row(s)")

    if "direction" in guesses.columns and "predicted_return" in guesses.columns:
        dirs = guesses["direction"].astype(str).str.upper()
        bad_dir = int((~dirs.isin(_EXPECTED_DIRECTIONS)).sum())
        if bad_dir:
            issues.append(f"gold_prediction_guesses: {bad_dir} row(s) with invalid direction")
        rets = pd.to_numeric(guesses["predicted_return"], errors="coerce")
        non_finite = int((~np.isfinite(rets.to_numpy(dtype=float, na_value=np.nan))).sum())
        if non_finite:
            issues.append(f"gold_prediction_guesses: {non_finite} row(s) with non-finite predicted_return")
        mismatch = int((
            ((dirs == "UP") & (rets < 0.0))
            | ((dirs == "DOWN") & (rets > 0.0))  # a tiny fall is stored rounded, as 0
        ).sum())
        if mismatch:
            issues.append(f"gold_prediction_guesses: {mismatch} row(s) where direction disagrees with predicted_return")

    if not gold.empty and "date" in gold.columns:
        latest_feat = str(gold["date"].max())[:10]
        norm_g = guesses.assign(
            model_id=guesses["model_id"].astype(str),
            horizon=guesses["horizon"].astype(str),
            as_of_date=guesses["as_of_date"].astype(str).str.slice(0, 10),
        )
        max_by_mh = norm_g.groupby(["model_id", "horizon"])["as_of_date"].max().to_dict()
        ver_by_mh: dict[tuple[str, str], set[str]] = {}
        if "model_version" in norm_g.columns:
            latest_ver_df = norm_g.assign(model_version=norm_g["model_version"].astype(str))
            for (mid, hid, d_val), grp in latest_ver_df.groupby(["model_id", "horizon", "as_of_date"], sort=False):
                if d_val == max_by_mh.get((mid, hid)):
                    ver_by_mh.setdefault((mid, hid), set()).update(grp["model_version"].unique().tolist())

        has_profiles = False
        profile_path = TABLE_PATHS.get("silver_company_profile")
        if profile_path:
            try:
                has_profiles = not read_delta_table(profile_path).empty
            except Exception:
                has_profiles = False

        for m in active_models():
            if m.id == "sector-gb" and not has_profiles and not any(k[0] == "sector-gb" for k in max_by_mh):
                logger.info("QA: sector-gb skipped (silver_company_profile is missing or empty).")
                continue
            for h_id in HORIZON_IDS:
                last_g = max_by_mh.get((m.id, h_id))
                if last_g is None:
                    issues.append(f"gold_prediction_guesses: missing guesses for {m.id}/{h_id}")
                    continue
                if last_g != latest_feat:
                    issues.append(
                        f"gold_prediction_guesses: {m.id}/{h_id} latest as_of_date {last_g} != {latest_feat}"
                    )
                if m.version and ver_by_mh:
                    latest_versions = ver_by_mh.get((m.id, h_id), set())
                    if latest_versions and m.version not in latest_versions:
                        issues.append(
                            f"gold_prediction_guesses: {m.id}/{h_id} latest version {sorted(latest_versions)} "
                            f"!= active {m.version}"
                        )

    slot_cols = {"model_id", "ticker", "as_of_date", "horizon", "counted"}
    if not outcomes.empty and slot_cols.issubset(outcomes.columns):
        counted = outcomes[outcomes["counted"].fillna(False).astype(bool)].copy()
        if not counted.empty:
            counted["as_of_date"] = counted["as_of_date"].astype(str).str.slice(0, 10)
            multi = int(counted.duplicated(subset=["model_id", "ticker", "as_of_date", "horizon"]).sum())
            if multi:
                issues.append(
                    f"gold_prediction_outcomes: {multi} duplicate counted outcome(s) for the same slot"
                )
    return issues


def run_qa(run_id: Optional[str] = None, *, expect_predictions: bool = False) -> List[str]:
    logger.info("=== Data quality checks ===")
    with run_state.recording("qa", run_id or new_run_id()):
        return _run_qa(expect_predictions=expect_predictions)


def _run_qa(*, expect_predictions: bool = False) -> List[str]:
    issues: List[str] = []
    silver = read_delta_table(TABLE_PATHS["silver_prices"], columns=PRICE_COLS)
    issues.extend(_issues_prices(silver, "silver_prices"))
    if settings.MARKET_PROFILE != IN:
        issues.extend(_issues_session_gaps(silver, "silver_prices", settings.MARKET_PROFILE.index_ticker))

    fundamentals = read_delta_table(TABLE_PATHS["silver_fundamentals"])
    issues.extend(_issues_fundamentals(fundamentals, silver))

    del silver
    gold = read_delta_table(TABLE_PATHS["gold_stock_features"], columns=PRICE_COLS)
    issues.extend(_issues_prices(gold, "gold_stock_features"))

    if not gold.empty:
        latest = gold["date"].max()
        present = set(gold.loc[gold["date"] == latest, "ticker"])
        absent = sorted(set(store.tracked_tickers()) - present)
        if absent:
            shown = absent
            if settings.MARKET_PROFILE != IN:  # hundreds of stocks: the index first, as every stock needs it
                shown = sorted(absent, key=lambda t: not is_index_ticker(t))[:MAX_NAMES]
            more = f" and {len(absent) - len(shown)} more" if len(shown) < len(absent) else ""
            issues.append(f"gold_stock_features: {len(absent)} tracked tickers without a row on {latest}: "
                          + ", ".join(shown) + more)

    preds = read_delta_table(TABLE_PATHS["gold_predictions"])
    if not preds.empty and not gold.empty and "as_of_date" in preds.columns:
        # Older predictions are kept on purpose (history): compare each ticker's latest one only.
        last_feat = gold.groupby("ticker")["date"].max().astype(str)
        last_pred = preds.assign(as_of_date=preds["as_of_date"].astype(str)).groupby("ticker")["as_of_date"].max()
        stale = last_pred.to_frame().join(last_feat.rename("feat_date"), how="left")
        mismatch = int((stale["as_of_date"] != stale["feat_date"]).sum())
        if mismatch:
            issues.append(f"gold_predictions: {mismatch} tickers' latest as_of_date != last feature date")

    guesses = read_delta_table(TABLE_PATHS["gold_prediction_guesses"], columns=GUESS_COLS)
    outcomes = read_delta_table(TABLE_PATHS["gold_prediction_outcomes"], columns=OUTCOME_COLS)
    issues.extend(_issues_predictions(guesses, outcomes, gold, expect_predictions=expect_predictions))

    if issues:
        for msg in issues:
            logger.warning("QA: %s", msg)
    else:
        logger.info("QA: no issues flagged.")
    return issues


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    require_market()
    run_qa()
