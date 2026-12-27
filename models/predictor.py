"""
Next-session return model. Reports MAE vs naive baseline (0 return) and direction accuracy.
"""

import logging
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor, RandomForestRegressor

logger = logging.getLogger(__name__)

MODEL_VERSION = "v2.0-return-gb"

# Features that only exist for recent days (news ~7 days, NSE delivery % ~15 sessions).
# Missing means "no news / no bhavcopy that day": filled with 0, never used to drop rows,
# or the 10 years of price history would shrink to the last few days.
SPARSE_FEATURES = ("avg_sentiment", "delivery_spike", "news_present")


class StockPredictor:
    def __init__(self, model_type: str = "gradient_boosting"):
        self.model_type = model_type
        if model_type == "random_forest":
            self.model = RandomForestRegressor(n_estimators=100, max_depth=6, random_state=42)
        else:
            self.model = GradientBoostingRegressor(
                n_estimators=100, learning_rate=0.05, max_depth=4, random_state=42
            )
        self.feature_cols: List[str] = [
            "return_lag1", "return_lag2", "return_lag3", "return_lag5",
            "ratio_sma20", "ratio_sma50",
            "rsi_14", "macd_hist", "bb_pct_b", "volatility_20d",
            "excess_return", "delivery_spike", "avg_sentiment", "news_present",
        ]
        self.is_fitted = False
        self.test_mae_return = np.nan
        self.test_direction_accuracy = np.nan
        self.baseline_mae_return = np.nan
        self.baseline_direction_accuracy = np.nan
        self.beats_baseline = False
        self.train_end_date = None

    def prepare_features(self, df_ticker: pd.DataFrame) -> pd.DataFrame:
        df = df_ticker.sort_values(by="date").copy()
        px = df["adj_close"] if "adj_close" in df.columns else df["close"]
        px = px.where(px.notna(), df["close"])
        df["_px"] = px
        df["fwd_return"] = df["_px"].shift(-1) / df["_px"] - 1.0

        df["return_lag1"] = df["daily_return"]
        df["return_lag2"] = df["daily_return"].shift(1)
        df["return_lag3"] = df["daily_return"].shift(2)
        df["return_lag5"] = df["daily_return"].shift(4)

        if "sma_20" in df.columns:
            df["ratio_sma20"] = df["_px"] / df["sma_20"].replace(0, np.nan)
        else:
            df["ratio_sma20"] = np.nan
        if "sma_50" in df.columns:
            df["ratio_sma50"] = df["_px"] / df["sma_50"].replace(0, np.nan)
        else:
            df["ratio_sma50"] = np.nan

        if "bb_pct_b" not in df.columns and {"bb_upper", "bb_lower", "close"}.issubset(df.columns):
            span = (df["bb_upper"] - df["bb_lower"]).replace(0, np.nan)
            df["bb_pct_b"] = (df["close"] - df["bb_lower"]) / span

        for col in ["excess_return", "delivery_spike", "avg_sentiment", "macd_hist", "volatility_20d", "rsi_14"]:
            if col not in df.columns:
                df[col] = np.nan
        if "news_present" not in df.columns:
            df["news_present"] = df["avg_sentiment"].notna().astype(int) if "avg_sentiment" in df.columns else 0

        return df

    def _available_features(self, df: pd.DataFrame) -> List[str]:
        cols = []
        for c in self.feature_cols:
            if c in df.columns and df[c].notna().any():
                cols.append(c)
        return cols

    def _metrics(self, y_true: np.ndarray, y_pred: np.ndarray) -> Dict[str, float]:
        mae = float(np.mean(np.abs(y_true - y_pred)))
        dir_acc = float(np.mean(np.sign(y_pred) == np.sign(y_true)))
        return {"mae": mae, "direction_accuracy": dir_acc}

    def train(self, df_features: pd.DataFrame) -> Dict[str, Any]:
        prepared = self.prepare_features(df_features)
        feat_cols = self._available_features(prepared)
        if not feat_cols:
            return {"status": "no_features"}

        dense_cols = [c for c in feat_cols if c not in SPARSE_FEATURES]
        train_df = prepared.dropna(subset=dense_cols + ["fwd_return"])
        if len(train_df) < 80:
            logger.warning("Insufficient rows to train (%d).", len(train_df))
            return {"status": "insufficient_data", "rows": len(train_df)}

        X = train_df[feat_cols].fillna(0.0)
        y = train_df["fwd_return"].values
        n = len(train_df)
        # Last 20% is the walk-forward test fold.
        split_idx = int(n * 0.8)
        X_train, X_test = X.iloc[:split_idx], X.iloc[split_idx:]
        y_train, y_test = y[:split_idx], y[split_idx:]

        self.model.fit(X_train, y_train)
        self.is_fitted = True
        self.feature_cols = feat_cols
        self.train_end_date = str(train_df.iloc[split_idx - 1]["date"])

        preds = self.model.predict(X_test)
        model_m = self._metrics(y_test, preds)
        baseline_m = self._metrics(y_test, np.zeros_like(y_test))
        self.test_mae_return = model_m["mae"]
        self.test_direction_accuracy = model_m["direction_accuracy"]
        self.baseline_mae_return = baseline_m["mae"]
        self.baseline_direction_accuracy = baseline_m["direction_accuracy"]
        self.beats_baseline = (
            self.test_mae_return < self.baseline_mae_return
            and self.test_direction_accuracy > self.baseline_direction_accuracy
        )

        logger.info(
            "Return model MAE=%.5f (baseline %.5f) dir_acc=%.3f (baseline %.3f) beats=%s",
            self.test_mae_return,
            self.baseline_mae_return,
            self.test_direction_accuracy,
            self.baseline_direction_accuracy,
            self.beats_baseline,
        )
        return {
            "status": "success",
            "test_mae_return": self.test_mae_return,
            "test_direction_accuracy": self.test_direction_accuracy,
            "baseline_mae_return": self.baseline_mae_return,
            "baseline_direction_accuracy": self.baseline_direction_accuracy,
            "beats_baseline": self.beats_baseline,
            "train_samples": len(X_train),
            "test_samples": len(X_test),
            "train_end_date": self.train_end_date,
        }

    def predict_next(self, df_features: pd.DataFrame) -> Optional[Dict[str, Any]]:
        if not self.is_fitted:
            return None
        prepared = self.prepare_features(df_features)
        latest = prepared.iloc[-1:]
        current_close = float(latest["close"].values[0])
        X_latest = latest[self.feature_cols].fillna(0.0)
        pred_return = float(self.model.predict(X_latest)[0])
        implied_close = current_close * (1.0 + pred_return)
        direction = "BULLISH" if pred_return >= 0 else "BEARISH"
        as_of = str(latest["date"].values[0])[:10]
        return {
            "as_of_date": as_of,
            "current_close": current_close,
            "predicted_return": round(pred_return, 6),
            "implied_close": round(implied_close, 2),
            "baseline_return": 0.0,
            "direction": direction,
            "horizon": "1-session",
            "model_version": MODEL_VERSION,
            "test_mae_return": self.test_mae_return,
            "test_direction_accuracy": self.test_direction_accuracy,
            "baseline_mae_return": self.baseline_mae_return,
            "baseline_direction_accuracy": self.baseline_direction_accuracy,
            "beats_baseline": self.beats_baseline,
            "train_end_date": self.train_end_date,
        }
