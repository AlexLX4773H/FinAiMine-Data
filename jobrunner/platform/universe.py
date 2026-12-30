"""The set of stocks and mutual funds the platform tracks."""

import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path

from config.markets import IN, US, Market
from jobrunner.platform.warehouse import Warehouse

logger = logging.getLogger(__name__)

UNIVERSE_FILE = "universe.json"
_EXCHANGE_SUFFIX = re.compile(r"\.(NS|BO)$")
_CLASS_SHARE = re.compile(r"([A-Za-z]{1,5})\.([A-Za-z])")


@dataclass(frozen=True)
class UniverseStock:
    ticker: str
    symbol: str
    name: str


@dataclass(frozen=True)
class Universe:
    stocks: list[UniverseStock]
    fund_codes: list[str]


def symbol_of(ticker: str) -> str:
    """RELIANCE.NS -> RELIANCE."""
    return _EXCHANGE_SUFFIX.sub("", ticker)


def as_stored(text: str, market: Market) -> str:
    """``BRK.B``, as most US sites write a share class, is ``BRK-B`` here. Anything else, and India's, is unchanged."""
    return _CLASS_SHARE.sub(r"\1-\2", text) if market == US and _CLASS_SHARE.fullmatch(text) else text


def find_stock(uni: Universe, symbol: str, market: Market) -> UniverseStock | None:
    """The enabled stock a person means by ``symbol``: " reliance.ns ", or "BRK.B" in the US."""
    wanted = symbol_of(as_stored(symbol.strip().upper(), market))
    return next((stock for stock in uni.stocks if stock.symbol == wanted), None)


def _stock(ticker: str, name: str | None = None) -> UniverseStock:
    symbol = symbol_of(ticker)
    return UniverseStock(ticker=ticker, symbol=symbol, name=name or symbol)


def load_universe(config_store: Path, wh: Warehouse) -> Universe:
    """Enabled stocks and funds from universe.json, or whatever the warehouse holds if it is missing.

    Without its file the US has no stocks: listing them from its tables would read all of a very large one.
    """
    path = Path(config_store) / UNIVERSE_FILE
    if not path.is_file():
        if wh.market != IN:
            logger.warning("%s not found; no stocks of %s are listed", path, wh.market.label)
            return Universe(stocks=[], fund_codes=[])
        logger.warning("%s not found; falling back to every ticker and fund in the warehouse", path)
        return _from_warehouse(wh)

    data = json.loads(path.read_text(encoding="utf-8"))
    stocks = [
        _stock(item["ticker"], item.get("name"))
        for item in data.get("stocks", [])
        if item.get("enabled", True) and not item["ticker"].startswith("^")
    ]
    fund_codes = [
        str(item["scheme_code"]) for item in data.get("mutual_funds", []) if item.get("enabled", True)
    ]
    return Universe(stocks=sorted(stocks, key=lambda s: s.symbol), fund_codes=sorted(fund_codes))


def _from_warehouse(wh: Warehouse) -> Universe:
    features = wh.table("gold_stock_features")
    tickers = features["ticker"].dropna().unique() if "ticker" in features.columns else []
    funds = wh.table("silver_mutual_funds")
    codes = funds["scheme_code"].dropna().unique() if "scheme_code" in funds.columns else []
    stocks = [_stock(t) for t in tickers if not t.startswith("^")]
    return Universe(
        stocks=sorted(stocks, key=lambda s: s.symbol),
        fund_codes=sorted(str(c) for c in codes),
    )
