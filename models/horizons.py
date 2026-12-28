"""Shared horizon definitions, model catalog metadata, and guess ID helpers (stdlib only)."""

from dataclasses import dataclass
from datetime import date, timedelta
import hashlib


@dataclass(frozen=True)
class HorizonSpec:
    id: str
    sessions: int
    experimental: bool = False


@dataclass(frozen=True)
class RetiredModelSpec:
    id: str
    label: str
    version: str
    description: str


HORIZONS: tuple[HorizonSpec, ...] = (
    HorizonSpec("1D", 1, False),
    HorizonSpec("2D", 2, False),
    HorizonSpec("1W", 5, False),
    HorizonSpec("2W", 10, False),
    HorizonSpec("1M", 21, False),
    HorizonSpec("3M", 63, False),
    HorizonSpec("6M", 126, True),
    HorizonSpec("1Y", 252, True),
)

HORIZON_BY_ID: dict[str, HorizonSpec] = {h.id: h for h in HORIZONS}
HORIZON_IDS: tuple[str, ...] = tuple(h.id for h in HORIZONS)
HORIZON_SESSIONS: dict[str, int] = {h.id: h.sessions for h in HORIZONS}

MIN_HISTORY_SESSIONS = 80
LEGACY_MODEL_ID = "per-stock-gb"
LEGACY_RUN_ID = "legacy-import"

RETIRED_MODELS: tuple[RetiredModelSpec, ...] = (
    RetiredModelSpec(
        id=LEGACY_MODEL_ID,
        label="One model per stock (retired)",
        version="v2.0-return-gb",
        description=(
            "One model per stock, next day only. No longer trained; kept to compare with."
        ),
    ),
)

RETIRED_MODEL_BY_ID: dict[str, RetiredModelSpec] = {m.id: m for m in RETIRED_MODELS}


def add_weekdays(iso_date: str, sessions: int) -> str:
    """Estimate a future trading date by advancing ``sessions`` Mon-Fri weekdays from ``iso_date``."""
    d = date.fromisoformat(str(iso_date)[:10])
    remaining = max(0, int(sessions))
    while remaining > 0:
        d += timedelta(days=1)
        if d.weekday() < 5:
            remaining -= 1
    return d.isoformat()


def make_guess_id(
    model_id: str,
    model_version: str,
    run_id: str,
    ticker: str,
    as_of_date: str,
    horizon: str,
) -> str:
    """Stable deterministic identifier for one prediction guess."""
    payload = f"{model_id}|{model_version}|{run_id}|{str(ticker).upper()}|{str(as_of_date)[:10]}|{horizon}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]
