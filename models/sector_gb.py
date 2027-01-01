"""Per-sector-group HistGradientBoostingRegressor using leave-one-out peer features."""

from dataclasses import dataclass

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

from models.base import Forecaster, size_weight
from models.context import MARKET_COLS, OWN_COLS, SECTOR_COLS, feature_matrix
from models.features import usable_feature_cols

MIN_SECTOR_TRAIN_ROWS = 250
SECTOR_FEATURE_COLS: tuple[str, ...] = OWN_COLS + SECTOR_COLS + MARKET_COLS


@dataclass
class _FittedGroupModel:
    model: HistGradientBoostingRegressor | None
    active_cols: list[int]
    pred_median: float
    weight: float = 1.0


class SectorGBForecaster(Forecaster):
    """One HistGradientBoostingRegressor per sector group on own + peer + market features.

    Uses no shareholding columns. Groups are assigned by ``models.context.attach_sector_context``
    (sector if >=4 tracked stocks, else macro if >=3, else ``Other``; ETFs and unknown profiles
    share ``Funds``). Groups with fewer than 250 labelled rows receive ``NaN`` (no guess).
    """

    id = "sector-gb"
    label = "Sector peers"
    version = "1.0"
    description = (
        "Fits one model per sector group using each stock's own prices, how its sector peers "
        "moved (excluding itself), and whole-market moves. Uses no shareholding data. "
        "Today's sector classification is applied across history."
    )

    def __init__(self, random_state: int = 42, min_train_rows: int = MIN_SECTOR_TRAIN_ROWS) -> None:
        self.random_state = random_state
        self.min_train_rows = min_train_rows
        self.feature_cols: tuple[str, ...] = SECTOR_FEATURE_COLS
        self._models: dict[str, _FittedGroupModel] = {}
        self._fitted: bool = False

    def fit(self, train_frame: pd.DataFrame, horizon_sessions: int) -> None:
        if train_frame.empty or "label" not in train_frame.columns or "sector_group" not in train_frame.columns:
            raise ValueError("train_frame must be non-empty and contain 'sector_group' and 'label' columns")

        y_all = pd.to_numeric(train_frame["label"], errors="coerce").to_numpy(dtype=float)
        groups = train_frame["sector_group"].to_numpy()
        X_all = feature_matrix(train_frame, self.feature_cols)

        self._models = {}
        valid_group = pd.notna(groups)
        if not np.any(valid_group):
            self._fitted = True
            return

        group_series = pd.Series(groups[valid_group]).astype(str).to_numpy()
        pos_valid = np.flatnonzero(valid_group)
        grouped = pd.Series(pos_valid).groupby(group_series, sort=False).indices

        for grp_name, rel_idxs in grouped.items():
            idxs = pos_valid[rel_idxs]
            y_g = y_all[idxs]
            valid = np.isfinite(y_g)
            if int(valid.sum()) < self.min_train_rows:
                continue
            rows = idxs[valid]
            X_g = X_all[rows]
            y_v = y_all[rows]

            lo, hi = np.quantile(y_v, [0.01, 0.99])
            y_win = np.clip(y_v, lo, hi)
            y_centered = y_win - float(np.median(y_win))

            active = usable_feature_cols(X_g)
            if not active:
                self._models[str(grp_name)] = _FittedGroupModel(model=None, active_cols=[], pred_median=0.0)
                continue

            X_fit = X_g[:, active]
            min_samples_leaf = min(50, max(5, len(y_v) // 10))
            reg = HistGradientBoostingRegressor(
                max_iter=100,
                learning_rate=0.05,
                max_depth=4,
                min_samples_leaf=min_samples_leaf,
                random_state=self.random_state,
            )
            reg.fit(X_fit, y_centered)
            pred_median = float(np.median(reg.predict(X_fit)))
            self._models[str(grp_name)] = _FittedGroupModel(
                model=reg,
                active_cols=active,
                pred_median=pred_median,
                weight=size_weight(train_frame["date"].iloc[rows], horizon_sessions),
            )

        self._fitted = True

    def predict(self, frame: pd.DataFrame) -> np.ndarray:
        if not self._fitted:
            raise RuntimeError("SectorGBForecaster must be fitted before calling predict()")
        if frame.empty:
            return np.empty(0, dtype=float)
        if "sector_group" not in frame.columns:
            return np.full(len(frame), np.nan, dtype=float)

        preds = np.full(len(frame), np.nan, dtype=float)
        groups = frame["sector_group"].to_numpy()
        valid_group = pd.notna(groups)
        if not np.any(valid_group):
            return preds

        X_all = feature_matrix(frame, self.feature_cols)
        group_series = pd.Series(groups[valid_group]).astype(str).to_numpy()
        pos_valid = np.flatnonzero(valid_group)
        grouped = pd.Series(pos_valid).groupby(group_series, sort=False).indices

        for grp_name, rel_idxs in grouped.items():
            fitted = self._models.get(str(grp_name))
            if fitted is None:
                continue
            idxs = pos_valid[rel_idxs]
            if fitted.model is None or not fitted.active_cols:
                preds[idxs] = 0.0
                continue
            preds[idxs] = fitted.weight * (fitted.model.predict(X_all[idxs][:, fitted.active_cols]) - fitted.pred_median)

        return preds
