"""Train per-ticker return models and append Gold predictions."""

import datetime
import logging
from typing import List, Optional

import joblib
import pandas as pd

from config.settings import ARTIFACTS_DIR, TABLE_PATHS, is_index_ticker, new_run_id
from config.spark_config import read_delta_table, upsert_delta_table
from etl import run_state
from models.predictor import MODEL_VERSION, StockPredictor

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def train_and_predict_all(tickers: Optional[List[str]] = None, run_id: Optional[str] = None) -> pd.DataFrame:
    logger.info("=== Starting return-model training ===")
    with run_state.recording("train", run_id or new_run_id()) as rec:
        preds = _train_and_predict_all(tickers)
        rec.rows = len(preds)
    return preds


def _train_and_predict_all(tickers: Optional[List[str]]) -> pd.DataFrame:
    df_features = read_delta_table(TABLE_PATHS["gold_stock_features"])
    if df_features.empty:
        logger.warning("No gold_stock_features to train on.")
        return pd.DataFrame()

    target_tickers = tickers or df_features["ticker"].unique().tolist()
    prediction_records = []
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)

    for ticker in target_tickers:
        if is_index_ticker(str(ticker)):
            continue
        ticker_data = df_features[df_features["ticker"] == ticker]
        if len(ticker_data) < 80:
            logger.warning("Skipping %s (%d rows).", ticker, len(ticker_data))
            continue

        logger.info("Training %s (%d rows)...", ticker, len(ticker_data))
        predictor = StockPredictor(model_type="gradient_boosting")
        result = predictor.train(ticker_data)
        if result.get("status") != "success":
            logger.warning("Train skipped for %s: %s", ticker, result)
            continue
        prediction = predictor.predict_next(ticker_data)
        if not prediction:
            continue

        try:
            safe = str(ticker).replace("^", "").replace("/", "_")
            joblib.dump(predictor, ARTIFACTS_DIR / f"{safe}.joblib")
        except Exception as e:
            logger.info("Could not persist model for %s: %s", ticker, e)

        prediction_records.append({
            "ticker": str(ticker).upper(),
            "as_of_date": prediction["as_of_date"],
            "current_close": prediction["current_close"],
            "predicted_return": prediction["predicted_return"],
            "implied_close": prediction["implied_close"],
            "baseline_return": prediction["baseline_return"],
            "direction": prediction["direction"],
            "model_version": prediction["model_version"],
            "horizon": prediction["horizon"],
            "test_mae_return": prediction["test_mae_return"],
            "test_direction_accuracy": prediction["test_direction_accuracy"],
            "baseline_mae_return": prediction["baseline_mae_return"],
            "baseline_direction_accuracy": prediction["baseline_direction_accuracy"],
            "beats_baseline": prediction["beats_baseline"],
            "train_end_date": prediction["train_end_date"],
            "_predicted_at": now_iso,
        })

    if not prediction_records:
        logger.warning("No predictions generated.")
        return pd.DataFrame()

    preds_df = pd.DataFrame(prediction_records)
    upsert_delta_table(
        preds_df,
        TABLE_PATHS["gold_predictions"],
        key_cols=["ticker", "as_of_date", "model_version"],
    )
    n_beat = int(preds_df["beats_baseline"].sum())
    logger.info("Wrote %d predictions (%d beat baseline). version=%s", len(preds_df), n_beat, MODEL_VERSION)
    return preds_df


if __name__ == "__main__":
    train_and_predict_all()
