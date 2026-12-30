"""Ordered registry of active forecasters (first entry is the default model).

Adding a model requires only implementing ``Forecaster`` and adding the class to ``FORECASTERS``.
"""

from dataclasses import dataclass

from models.base import Forecaster
from models.horizons import RETIRED_MODELS
from models.pooled_gb import PooledGBForecaster
from models.sector_gb import SectorGBForecaster
from models.stock_gb import StockGBForecaster

FORECASTERS: tuple[type[Forecaster], ...] = (
    PooledGBForecaster,
    StockGBForecaster,
    SectorGBForecaster,
)

DEFAULT_MODEL_CLS: type[Forecaster] = FORECASTERS[0]
DEFAULT_MODEL_ID: str = DEFAULT_MODEL_CLS.id


@dataclass(frozen=True)
class ModelInfo:
    id: str
    label: str
    version: str
    description: str
    active: bool
    description_abroad: str | None = None  # for a country other than India, where the description differs


def active_models() -> list[ModelInfo]:
    """Metadata for every registered active model, in registry order."""
    return [
        ModelInfo(
            id=cls.id,
            label=cls.label,
            version=cls.version,
            description=cls.description,
            active=True,
            description_abroad=cls.description_abroad,
        )
        for cls in FORECASTERS
    ]


def known_models(extra_ids: list[str] | None = None) -> list[ModelInfo]:
    """Active models first, then retired models, then any extra IDs seen in historical tables."""
    out = active_models()
    seen = {m.id for m in out}
    for ret in RETIRED_MODELS:
        if ret.id not in seen:
            out.append(
                ModelInfo(
                    id=ret.id,
                    label=ret.label,
                    version=ret.version,
                    description=ret.description,
                    active=False,
                )
            )
            seen.add(ret.id)
    for mid in extra_ids or []:
        if mid and mid not in seen:
            out.append(
                ModelInfo(
                    id=mid,
                    label=mid,
                    version="",
                    description="Historical model stored in prediction tables.",
                    active=False,
                )
            )
            seen.add(mid)
    return out
