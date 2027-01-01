"""Index lists used by the stock list jobs."""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Index:
    id: str
    label: str
    country: str
    source: Literal["nifty", "wikipedia"]
    url: str
    minimum: int
    maximum: int


INDEXES = (
    Index("nifty50", "Nifty 50", "IN", "nifty",
          "https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv", 50, 50),
    Index("sp500", "S&P 500", "US", "wikipedia",
          "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies", 500, 510),
)
