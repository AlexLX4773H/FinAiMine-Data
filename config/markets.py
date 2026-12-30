"""Country profiles shared by single-market jobs and the multi-market web app."""

from dataclasses import dataclass
from datetime import time
from types import MappingProxyType
from typing import Literal, Mapping
from zoneinfo import ZoneInfo

MarketId = Literal["IN", "US"]


@dataclass(frozen=True)
class Market:
    id: MarketId
    query: str
    label: str
    currency: str
    tz: ZoneInfo
    open: time
    close: time
    final: time
    last_bar_complete: time
    index_ticker: str
    index_name: str
    index_slug: str
    db_prefix: str
    config_subdir: str
    suffixes: tuple[str, ...]

    @property
    def news_time_column(self) -> str:
        """Where the news tables keep the publication time in this country's own time zone."""
        return "published_at_ist" if self.id == "IN" else "published_at_local"


IN = Market(
    "IN", "in", "India", "INR", ZoneInfo("Asia/Kolkata"),
    time(9, 15), time(15, 30), time(15, 45), time(15),
    "^NSEI", "Nifty 50", "nifty50", "", "", (".NS", ".BO"),
)
US = Market(
    "US", "us", "United States", "USD", ZoneInfo("America/New_York"),
    time(9, 30), time(16), time(16, 15), time(15, 30),
    "^GSPC", "S&P 500", "sp500", "us_", "us", (),
)
MARKETS: Mapping[MarketId, Market] = MappingProxyType({"IN": IN, "US": US})


def get_market(value: str) -> Market:
    try:
        return MARKETS[value.strip().upper()]
    except (KeyError, AttributeError):
        raise ValueError(f"Unknown market: {value!r}") from None


def market_from_query(value: str) -> Market:
    return get_market(value)
