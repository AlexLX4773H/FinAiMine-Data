"""Minimum data-quality checks. Warns; returns issue list."""

import logging
import math
from typing import List, Optional

import pandas as pd

from config import store
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import read_delta_table
from etl import run_state
from models.horizons import HORIZON_IDS
from models.registry import active_models

logger = logging.getLogger(__name__)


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


def run_qa(run_id: Optional[str] = None) -> List[str]:
    logger.info("=== Data quality checks ===")
    with run_state.recording("qa", run_id or new_run_id()):
        return _run_qa()


def _run_qa() -> List[str]:
    issues: List[str] = []
    silver = read_delta_table(TABLE_PATHS["silver_prices"])
    issues.extend(_issues_prices(silver, "silver_prices"))

    fundamentals = read_delta_table(TABLE_PATHS["silver_fundamentals"])
    issues.extend(_issues_fundamentals(fundamentals, silver))

    gold = read_delta_table(TABLE_PATHS["gold_stock_features"])
    issues.extend(_issues_prices(gold, "gold_stock_features"))

    if not gold.empty:
        latest = gold["date"].max()
        present = set(gold.loc[gold["date"] == latest, "ticker"])
        absent = sorted(set(store.tracked_tickers()) - present)
        if absent:
            issues.append(f"gold_stock_features: {len(absent)} tracked tickers without a row on {latest}: "
                          + ", ".join(absent))

    preds = read_delta_table(TABLE_PATHS["gold_predictions"])
    if not preds.empty and not gold.empty and "as_of_date" in preds.columns:
        # Older predictions are kept on purpose (history): compare each ticker's latest one only.
        last_feat = gold.groupby("ticker")["date"].max().astype(str)
        last_pred = preds.assign(as_of_date=preds["as_of_date"].astype(str)).groupby("ticker")["as_of_date"].max()
        stale = last_pred.to_frame().join(last_feat.rename("feat_date"), how="left")
        mismatch = int((stale["as_of_date"] != stale["feat_date"]).sum())
        if mismatch:
            issues.append(f"gold_predictions: {mismatch} tickers' latest as_of_date != last feature date")

    guesses = read_delta_table(TABLE_PATHS["gold_prediction_guesses"])
    if not guesses.empty and not gold.empty and {"model_id", "horizon", "as_of_date"}.issubset(guesses.columns):
        latest_feat = str(gold["date"].max())[:10]
        norm_g = guesses.assign(
            model_id=guesses["model_id"].astype(str),
            horizon=guesses["horizon"].astype(str),
            as_of_date=guesses["as_of_date"].astype(str).str.slice(0, 10),
        )
        max_by_mh = norm_g.groupby(["model_id", "horizon"])["as_of_date"].max().to_dict()
        for m in active_models():
            for h_id in HORIZON_IDS:
                last_g = max_by_mh.get((m.id, h_id))
                if last_g is None:
                    issues.append(f"gold_prediction_guesses: missing guesses for {m.id}/{h_id}")
                elif last_g != latest_feat:
                    issues.append(
                        f"gold_prediction_guesses: {m.id}/{h_id} latest as_of_date {last_g} != {latest_feat}"
                    )

    if issues:
        for msg in issues:
            logger.warning("QA: %s", msg)
    else:
        logger.info("QA: no issues flagged.")
    return issues


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    run_qa()
