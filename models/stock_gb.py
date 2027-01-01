"""Per-stock HistGradientBoostingRegressor with shareholding features for 3M+ horizons."""

from dataclasses import dataclass

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

from config import settings
from config.markets import IN
from models.base import Forecaster, size_weight
from models.context import SHAREHOLDING_COLS, feature_matrix
from models.features import usable_feature_cols
from models.features import FEATURE_COLS

MIN_STOCK_TRAIN_ROWS = 250
SHAREHOLDING_MIN_HORIZON_SESSIONS = 63


@dataclass
class _FittedStockModel:
    model: HistGradientBoostingRegressor | None
    active_cols: list[int]
    pred_median: float
    weight: float = 1.0


class StockGBForecaster(Forecaster):
    """One small HistGradientBoostingRegressor per ticker, centered on training median.

    Uses ``FEATURE_COLS`` (own + market) for horizons under 63 sessions and adds quarterly
    shareholding levels and 1Q/4Q changes for horizons of 63 sessions or more (3M, 6M, 1Y).
    The US has no ownership history, so its stocks use ``FEATURE_COLS`` for every horizon.
    Tickers with fewer than 250 labelled training rows receive ``NaN`` (no guess).
    """

    id = "stock-gb"
    label = "Stock-specific"
    version = "1.0"
    description = (
        "Fits one small model per stock using its own past prices and whole-market moves, "
        "plus quarterly promoter, DII and FII shareholding for 3M to 1Y. "
        "Needs at least 250 labelled past rows for a stock."
    )
    description_abroad = (
        "Fits one small model per stock using its own past prices and whole-market moves. "
        "Needs at least 250 labelled past rows for a stock."
    )

    def __init__(self, random_state: int = 42, min_train_rows: int = MIN_STOCK_TRAIN_ROWS) -> None:
        self.random_state = random_state
        self.min_train_rows = min_train_rows
        self.feature_cols: tuple[str, ...] = FEATURE_COLS
        self._models: dict[str, _FittedStockModel] = {}
        self._fitted: bool = False

    @staticmethod
    def features_for_horizon(horizon_sessions: int) -> tuple[str, ...]:
        if settings.MARKET_PROFILE == IN and int(horizon_sessions) >= SHAREHOLDING_MIN_HORIZON_SESSIONS:
            return FEATURE_COLS + SHAREHOLDING_COLS
        return FEATURE_COLS

    def fit(self, train_frame: pd.DataFrame, horizon_sessions: int) -> None:
        if train_frame.empty or "label" not in train_frame.columns or "ticker" not in train_frame.columns:
            raise ValueError("train_frame must be non-empty and contain 'ticker' and 'label' columns")

        self.feature_cols = self.features_for_horizon(horizon_sessions)
        y_all = pd.to_numeric(train_frame["label"], errors="coerce").to_numpy(dtype=float)
        tickers = train_frame["ticker"].astype(str).to_numpy()
        X_all = feature_matrix(train_frame, self.feature_cols)

        self._models = {}
        grouped = pd.Series(np.arange(len(train_frame))).groupby(tickers, sort=False).indices
        for ticker, idxs in grouped.items():
            y_t = y_all[idxs]
            valid = np.isfinite(y_t)
            if int(valid.sum()) < self.min_train_rows:
                continue
            rows = idxs[valid]
            X_t = X_all[rows]
            y_v = y_all[rows]

            lo, hi = np.quantile(y_v, [0.01, 0.99])
            y_win = np.clip(y_v, lo, hi)
            y_centered = y_win - float(np.median(y_win))

            active = usable_feature_cols(X_t)
            if not active:
                self._models[str(ticker)] = _FittedStockModel(model=None, active_cols=[], pred_median=0.0)
                continue

            X_fit = X_t[:, active]
            reg = HistGradientBoostingRegressor(
                max_iter=60,
                learning_rate=0.05,
                max_depth=2,
                min_samples_leaf=40,
                random_state=self.random_state,
            )
            reg.fit(X_fit, y_centered)
            pred_median = float(np.median(reg.predict(X_fit)))
            self._models[str(ticker)] = _FittedStockModel(
                model=reg,
                active_cols=active,
                pred_median=pred_median,
                weight=size_weight(train_frame["date"].iloc[rows], horizon_sessions),
            )

        self._fitted = True

    def predict(self, frame: pd.DataFrame) -> np.ndarray:
        if not self._fitted:
            raise RuntimeError("StockGBForecaster must be fitted before calling predict()")
        if frame.empty:
            return np.empty(0, dtype=float)
        if "ticker" not in frame.columns:
            return np.full(len(frame), np.nan, dtype=float)

        preds = np.full(len(frame), np.nan, dtype=float)
        tickers = frame["ticker"].astype(str).to_numpy()
        X_all = feature_matrix(frame, self.feature_cols)
        grouped = pd.Series(np.arange(len(frame))).groupby(tickers, sort=False).indices

        for ticker, idxs in grouped.items():
            fitted = self._models.get(str(ticker))
            if fitted is None:
                continue
            if fitted.model is None or not fitted.active_cols:
                preds[idxs] = 0.0
                continue
            preds[idxs] = fitted.weight * (fitted.model.predict(X_all[idxs][:, fitted.active_cols]) - fitted.pred_median)

        return preds
