"""Minimal interface that every multi-horizon forecaster implements.

Adding a model means adding one subclass in ``models/`` and one entry in ``models/registry.py``.
"""

from abc import ABC, abstractmethod

import numpy as np
import pandas as pd


class Forecaster(ABC):
    """Base interface for pooled cross-stock return forecasters."""

    id: str
    label: str
    version: str
    description: str

    @abstractmethod
    def fit(self, train_frame: pd.DataFrame, horizon_sessions: int) -> None:
        """Fit on a purged training frame containing feature columns and ``label``."""

    @abstractmethod
    def predict(self, frame: pd.DataFrame) -> np.ndarray:
        """Return one predicted drift-adjusted return per row of ``frame`` (float array)."""
