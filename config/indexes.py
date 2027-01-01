"""Index lists used by the stock list jobs."""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Index:
    id: str
    label: str
    country: str
    source: Literal["nifty", "bse", "wikipedia"]
    url: str
    minimum: int
    maximum: int
    ticker: str


INDEXES = (
    Index("nifty50", "Nifty 50", "IN", "nifty",
          "https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv", 50, 50, "^NSEI"),
    Index("niftybank", "Bank Nifty", "IN", "nifty",
          "https://www.niftyindices.com/IndexConstituent/ind_niftybanklist.csv", 10, 20, "^NSEBANK"),
    Index("sensex", "SENSEX", "IN", "bse",
          "https://www.bseindices.com/AsiaIndexAPI/api/Codewise_Indices/w?code=16", 30, 30, "^BSESN"),
    Index("sp500", "S&P 500", "US", "wikipedia",
          "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies", 500, 510, "^GSPC"),
)


def indexes_for(country: str) -> tuple[Index, ...]:
    """Registry indexes for ``country`` in display order."""
    return tuple(spec for spec in INDEXES if spec.country == country)
