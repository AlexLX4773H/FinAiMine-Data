"""Pooled HistGradientBoostingRegressor with drift-balanced directional guesses."""

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

from models.base import Forecaster
from models.features import FEATURE_COLS


class PooledGBForecaster(Forecaster):
    """One HistGradientBoostingRegressor per horizon, pooled across all non-index stocks.

    Because shares tend to drift upward over time, raw regression models predict UP most of
    the time. This model winsorises training labels at the 1%/99% quantiles, fits on
    ``label - train_median``, and subtracts the median of its in-training predictions at
    predict time. The resulting value is the predicted return relative to the usual drift,
    and its sign gives the direction (``>= 0`` -> UP, ``< 0`` -> DOWN). Because the model
    also uses market-wide measures shared by every stock on the same date and does not
    balance directions within each date, many stocks often get the same direction on a
    given day; adjusting for the usual drift does not guarantee a mix of UP and DOWN
    guesses in a single run. Note: on longer horizons, DOWN guesses have historically
    performed poorly in rising markets; the leaderboard shows both UP and DOWN accuracy
    openly.
    """

    id = "pooled-gb"
    label = "Market-wide"
    version = "3.0"
    description = (
        "Learns from the past prices of all stocks together, and from how the whole market has moved. "
        "Leaves out the usual upward drift, so it can say down as well as up. "
        "Many stocks often get the same answer on a given day."
    )

    def __init__(self, random_state: int = 42) -> None:
        self.random_state = random_state
        self.feature_cols: tuple[str, ...] = FEATURE_COLS
        self.active_cols: list[int] = []
        self.model: HistGradientBoostingRegressor | None = None
        self.train_label_median: float = 0.0
        self.pred_median: float = 0.0
        self._fitted: bool = False

    def _matrix(self, frame: pd.DataFrame) -> np.ndarray:
        cols = []
        for c in self.feature_cols:
            if c in frame.columns:
                cols.append(pd.to_numeric(frame[c], errors="coerce").to_numpy(dtype=float))
            else:
                cols.append(np.full(len(frame), np.nan, dtype=float))
        return np.column_stack(cols) if cols else np.empty((len(frame), 0), dtype=float)

    @staticmethod
    def _usable_cols(X: np.ndarray) -> list[int]:
        """Columns with at least two distinct finite values (guards sklearn binning on short histories)."""
        usable: list[int] = []
        for i in range(X.shape[1]):
            col = X[:, i]
            vals = col[np.isfinite(col)]
            if vals.size >= 2 and np.any(vals != vals[0]):
                usable.append(i)
        return usable

    def fit(self, train_frame: pd.DataFrame, horizon_sessions: int) -> None:
        if train_frame.empty or "label" not in train_frame.columns:
            raise ValueError("train_frame must be non-empty and contain a 'label' column")

        y_raw = pd.to_numeric(train_frame["label"], errors="coerce").to_numpy(dtype=float)
        mask = np.isfinite(y_raw)
        if int(mask.sum()) < 2:
            raise ValueError(f"insufficient valid training labels ({int(mask.sum())})")

        X = self._matrix(train_frame.loc[mask])
        y = y_raw[mask]

        lo, hi = np.quantile(y, [0.01, 0.99])
        y_win = np.clip(y, lo, hi)
        self.train_label_median = float(np.median(y_win))
        y_centered = y_win - self.train_label_median

        self.active_cols = self._usable_cols(X)
        if not self.active_cols:
            self.model = None
            self.pred_median = 0.0
            self._fitted = True
            return

        X_fit = X[:, self.active_cols]
        min_samples_leaf = min(50, max(5, len(y) // 10))
        self.model = HistGradientBoostingRegressor(
            max_iter=100,
            learning_rate=0.05,
            max_depth=4,
            min_samples_leaf=min_samples_leaf,
            random_state=self.random_state,
        )
        self.model.fit(X_fit, y_centered)
        in_train_preds = self.model.predict(X_fit)
        self.pred_median = float(np.median(in_train_preds))
        self._fitted = True

    def predict(self, frame: pd.DataFrame) -> np.ndarray:
        if not self._fitted:
            raise RuntimeError("PooledGBForecaster must be fitted before calling predict()")
        if frame.empty:
            return np.empty(0, dtype=float)
        if self.model is None or not self.active_cols:
            return np.zeros(len(frame), dtype=float)
        X = self._matrix(frame)[:, self.active_cols]
        preds = self.model.predict(X) - self.pred_median
        return np.asarray(preds, dtype=float)
