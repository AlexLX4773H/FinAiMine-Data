"""Minimal interface that every multi-horizon forecaster implements.

Adding a model means adding one subclass in ``models/`` and one entry in ``models/registry.py``.
"""

from abc import ABC, abstractmethod

import numpy as np
import pandas as pd


# How many separate periods of history a guess needs before it keeps half its size. It is the
# usual noise-to-signal ratio when a model explains about 3% of price moves (0.97 / 0.03 = 32).
HALF_SIZE_PERIODS = 30.0


def size_weight(dates: pd.Series, horizon_sessions: int) -> float:
    """Share (0 to 1) of a learned move worth keeping, given how much history is behind it.

    Labels overlap: ten years of daily rows hold only about ten separate one-year moves, so a model
    fitted on one stock or sector learns long moves far too eagerly. Scaling toward zero fixes the
    size and never changes the direction.
    """
    periods = dates.nunique() / max(int(horizon_sessions), 1)
    return periods / (periods + HALF_SIZE_PERIODS)


class Forecaster(ABC):
    """Base interface for pooled cross-stock return forecasters."""

    id: str
    label: str
    version: str
    description: str
    description_abroad: str | None = None  # the same for countries without India's ownership filings

    @abstractmethod
    def fit(self, train_frame: pd.DataFrame, horizon_sessions: int) -> None:
        """Fit on a purged training frame containing feature columns and ``label``."""

    @abstractmethod
    def predict(self, frame: pd.DataFrame) -> np.ndarray:
        """Return one predicted drift-adjusted return per row of ``frame`` (float array).

        Predictions must preserve the input row order of ``frame``. Use ``NaN`` for rows
        where a prediction is unavailable (for example, insufficient history or missing group).
        """
