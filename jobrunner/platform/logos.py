"""Links to company logos from ``silver_company_logos``; a stock without a confirmed logo is simply absent."""

import re
from collections.abc import Mapping
from types import MappingProxyType

import pandas as pd

from jobrunner.platform.warehouse import Warehouse

_LINK = re.compile(r"^https://[a-z0-9.-]+/[!-~]*$", re.IGNORECASE)


def logos_for(wh: Warehouse) -> Mapping[str, str]:
    """Yahoo ticker -> https link. Shared between requests: never mutate."""
    return wh.derived(("silver_company_logos",), "logos", _build)


def _build(frame: pd.DataFrame) -> Mapping[str, str]:
    if frame.empty:
        return MappingProxyType({})
    known = frame.dropna(subset=["ticker", "logo_url"])
    return MappingProxyType({t: u for t, u in zip(known["ticker"], known["logo_url"]) if _LINK.match(str(u))})
