"""Matches the holdings of an uploaded file to listed stocks, ETFs and mutual funds.

The lists come from ``bronze_instruments``. An ISIN decides on its own; without one, an AMFI code, an NSE symbol or a
BSE code does. A name never decides: it only yields candidates for the person to choose from. Nothing is looked up on
the internet here, and nothing the person uploaded is stored.
"""

import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

import pandas as pd

from jobrunner.platform.warehouse import Warehouse

EQUITY, ETF, FUND = "EQUITY", "ETF", "MUTUALFUND"
FUND_SYMBOL_PREFIX = "AMFI-"
MAX_TICKER_LENGTH = 20  # what universe.json accepts
MAX_CANDIDATES = 6
COMMON_TOKEN_SHARE = 0.25  # a word in more names than this says nothing about which one is meant
MIN_NAME_SCORE = 0.5

_ISIN_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$")
_SERIES_SUFFIX = re.compile(r"-(EQ|BE|BZ|SM|ST|RR|IV)$")
_WORD = re.compile(r"[a-z0-9]+")
_NOISE_WORDS = frozenset({"the", "of", "and", "ltd", "limited", "plan", "option", "scheme", "fund", "payout"})
_SAME_WORD = {"dividend": "idcw", "div": "idcw", "gr": "growth", "dir": "direct", "reg": "regular", "co": "company"}


@dataclass(frozen=True)
class Instrument:
    """One thing a person can hold. ``key`` is EQ:<ISIN>, ETF:<ISIN> or MF:<AMFI code>."""

    key: str
    kind: str
    name: str
    ticker: str | None  # Yahoo ticker of a stock or ETF
    scheme_code: str | None  # AMFI code of a fund

    @property
    def tracking_symbol(self) -> str:
        """What a tracking request for it is filed under."""
        return self.ticker or f"{FUND_SYMBOL_PREFIX}{self.scheme_code}"

    @property
    def exchange(self) -> str:
        if self.ticker is None:
            return "AMFI"
        return "BSE" if self.ticker.endswith(".BO") else "NSE"


@dataclass(frozen=True)
class Query:
    """What a file says about one holding; empty text where it says nothing."""

    isin: str = ""
    symbol: str = ""
    exchange: str = ""
    scheme_code: str = ""
    name: str = ""


@dataclass(frozen=True)
class Match:
    """``matched`` has one candidate, ``choose`` has some for the person to pick from, ``unmatched`` has none."""

    status: str
    candidates: tuple[Instrument, ...] = ()
    reason: str | None = None
    exact: bool = False  # the first candidate has exactly the words of the name asked for, and no other does


@dataclass(frozen=True, eq=False)
class Instruments:
    by_key: Mapping[str, Instrument]
    by_isin: Mapping[str, Instrument]
    by_nse: Mapping[str, Instrument]
    by_bse_symbol: Mapping[str, Instrument]
    by_bse_code: Mapping[str, Instrument]
    names: Mapping[str, tuple[Instrument, frozenset[str]]]
    names_with_token: Mapping[str, tuple[str, ...]]
    loaded_on: str | None = None
    common_from: int = field(default=1)


def _text(value: object) -> str:
    return "" if value is None or pd.isna(value) else str(value).strip()


def _tokens(name: str) -> frozenset[str]:
    words = (_SAME_WORD.get(w, w) for w in _WORD.findall(name.casefold()))
    return frozenset(w for w in words if w not in _NOISE_WORDS)


def valid_isin(text: str) -> bool:
    """Shape and check digit (ISO 6166), so a mistyped or cut-off ISIN is never looked up."""
    if not _ISIN_RE.fullmatch(text):
        return False
    digits = "".join(str(int(ch, 36)) for ch in text)
    total = sum(sum(divmod(int(d) * (2 if i % 2 else 1), 10)) for i, d in enumerate(reversed(digits)))
    return total % 10 == 0


def load_instruments(wh: Warehouse) -> Instruments:
    """The lists indexed for lookups; built again only when the table changes. Shared: never mutate."""
    return wh.derived(("bronze_instruments",), "instrument_index", _build)


def _build(frame: pd.DataFrame) -> Instruments:
    by_isin: dict[str, Instrument] = {}
    by_nse: dict[str, Instrument] = {}
    by_bse_symbol: dict[str, Instrument] = {}
    by_bse_code: dict[str, Instrument] = {}
    by_key: dict[str, Instrument] = {}
    # Only materialise records for the exchange currently being indexed.
    source = frame.get("source", pd.Series(dtype=str))

    def records(mask):
        return frame.loc[mask].to_dict("records") if mask.any() else ()

    for row in records(source.str.startswith("nse_", na=False)):  # NSE first: a share on both exchanges is priced there
        symbol, isin, kind = _text(row["symbol"]), _text(row["isin"]), row["kind"]
        ticker = f"{symbol}.NS"
        if isin in by_isin or len(ticker) > MAX_TICKER_LENGTH:
            continue
        item = Instrument(f"{'ETF' if kind == ETF else 'EQ'}:{isin}", kind, _text(row["name"]), ticker, None)
        by_isin[isin] = by_nse[symbol] = by_key[item.key] = item
    for row in records(source == "bse"):
        symbol, isin, kind = _text(row["symbol"]), _text(row["isin"]), row["kind"]
        item = by_isin.get(isin)
        if item is None:
            ticker = f"{symbol}.BO"
            # The dashboard names a stock by its symbol without the exchange, so a BSE-only stock that shares one
            # with a different NSE company can't be shown.
            if symbol in by_nse or len(ticker) > MAX_TICKER_LENGTH or not re.fullmatch(r"[A-Z0-9&.\-]+", ticker):
                continue
            item = Instrument(f"{'ETF' if kind == ETF else 'EQ'}:{isin}", kind, _text(row["name"]), ticker, None)
            by_isin[isin] = by_key[item.key] = item
        by_bse_symbol[symbol] = by_bse_code[_text(row["code"])] = item
    for row in records(source == "amfi"):
        isins = [i for i in (_text(row["isin"]), _text(row["isin_alt"])) if i]
        if any(i in by_isin for i in isins):
            continue  # an ETF: it is held and priced as a listed security
        item = Instrument(f"MF:{_text(row['code'])}", FUND, _text(row["name"]), None, _text(row["code"]))
        by_key[item.key] = item
        for isin in isins:
            by_isin[isin] = item

    names = {key: (item, _tokens(item.name)) for key, item in by_key.items()}
    with_token: dict[str, list[str]] = defaultdict(list)
    for key, (_, tokens) in names.items():
        for token in tokens:
            with_token[token].append(key)
    loaded = (_text(value)[:10] for value in frame.get("_ingested_at", ()))
    return Instruments(
        by_key=by_key, by_isin=by_isin, by_nse=by_nse, by_bse_symbol=by_bse_symbol, by_bse_code=by_bse_code,
        names=names, names_with_token={t: tuple(keys) for t, keys in with_token.items()},
        loaded_on=min((d for d in loaded if d), default=None),
        common_from=max(200, int(len(names) * COMMON_TOKEN_SHARE)),
    )


def _by_name(index: Instruments, name: str) -> tuple[tuple[Instrument, ...], bool]:
    """Candidates sharing the rarer words of ``name``, best first (share of words the two names have in common),
    and whether only the first one has exactly the same words."""
    wanted = _tokens(name)
    shared: Counter[str] = Counter()
    for token in wanted:
        keys = index.names_with_token.get(token, ())
        if len(keys) < index.common_from:
            shared.update(keys)
    scored = []
    for key, _ in shared.most_common(400):
        item, tokens = index.names[key]
        score = len(wanted & tokens) / len(wanted | tokens)
        if score >= MIN_NAME_SCORE:
            scored.append((-score, len(item.name), item.name, item))
    scored.sort(key=lambda row: row[:3])
    perfect = sum(row[0] == -1 for row in scored)
    return tuple(item for *_, item in scored[:MAX_CANDIDATES]), perfect == 1


def _isin_reason(isin: str) -> str:
    if not valid_isin(isin):
        return "bad_isin"
    if not isin.startswith("IN"):
        return "foreign"
    if isin.startswith("IN9"):
        return "partly_paid"
    if not isin.startswith(("INE", "INF")) or (isin.startswith("INE") and isin[7:9] not in {"01", "23", "24", "25"}):
        return "bond"
    return "not_listed"


def _by_symbol(index: Instruments, query: Query) -> tuple[Instrument, ...]:
    raw = query.symbol.strip().upper().rstrip("*#")
    if not raw:
        return ()
    exchange = query.exchange.strip().upper()
    if raw.endswith((".NS", ".BO")):
        exchange = "NSE" if raw.endswith(".NS") else "BSE"
        raw = raw[:-3]
    found = []
    if raw.isdigit():
        found.append(index.by_bse_code.get(raw))
    else:
        plain = _SERIES_SUFFIX.sub("", raw)
        nse = index.by_nse.get(raw) or index.by_nse.get(plain)
        bse = index.by_bse_symbol.get(raw) or index.by_bse_symbol.get(plain)
        found.extend([bse] if exchange == "BSE" and bse else [nse] if exchange == "NSE" and nse else [nse, bse])
    unique = {item.key: item for item in found if item is not None}
    return tuple(unique.values())


def match(index: Instruments, query: Query) -> Match:
    isin = query.isin.strip().upper()
    if isin:
        item = index.by_isin.get(isin)
        if item is not None:
            return Match("matched", (item,))
        # A changed ISIN (after a split, say) can still be found by symbol, but the person has to confirm it.
        reason = _isin_reason(isin)
        others = _by_symbol(index, query) if reason in {"not_listed", "bad_isin"} else ()
        return Match("choose", others, reason) if others else Match("unmatched", (), reason)
    code = query.scheme_code.strip()
    if code:
        item = index.by_key.get(f"MF:{code}")
        return Match("matched", (item,)) if item is not None else Match("unmatched", (), "not_listed")
    found = _by_symbol(index, query)
    if len(found) == 1:
        return Match("matched", found)
    exact = False
    if not found:
        found, exact = _by_name(index, query.name or query.symbol)
    return Match("choose", found, "name_only", exact) if found else Match("unmatched", (), "not_listed")


def match_all(index: Instruments, queries: Iterable[Query]) -> list[Match]:
    return [match(index, query) for query in queries]
