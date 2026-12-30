"""
Bronze instrument lists: every stock, ETF and mutual fund the exchanges and AMFI publish, with its ISIN.

An uploaded holdings file names its holdings by ISIN, exchange symbol, BSE code or fund name; this table is what the
dashboard matches those against. One row per (source, code). Each list is loaded on its own: when one can't be
fetched, or comes back suspiciously short, its rows from the last good load are kept.
"""

import csv
import datetime
import io
import json
import logging
import math
import re
from typing import Callable, Dict, List, NamedTuple, Optional

import pandas as pd
import requests

from config import settings
from config.market_args import require_market
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import read_delta_table, write_delta_table
from etl import run_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

COLUMNS = ("source", "code", "kind", "symbol", "name", "isin", "isin_alt", "series", "_run_id", "_ingested_at")
EQUITY, ETF, FUND = "EQUITY", "ETF", "MUTUALFUND"
TIMEOUT_S = (10, 60)
MAX_LIST_BYTES = 20 * 1024 * 1024
MIN_KEPT_SHARE = 0.8  # a new list with fewer rows than this share of the last one is treated as broken
FUND_MAX_AGE_DAYS = 90  # AMFI still lists matured schemes with the NAV of the day they closed
_BROWSER = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
_NSE = "https://nsearchives.nseindia.com/"
_ISIN_RE = re.compile(r"^IN[A-Z0-9]{9}[0-9]$")
_FUND_CODE_RE = re.compile(r"^\d{3,8}$")
_BSE_CODE_RE = re.compile(r"^\d{6}$")


class InstrumentList(NamedTuple):
    source: str
    url: str
    parse: Callable[[str], List[dict]]
    min_rows: int
    headers: Dict[str, str]


def _clean(value) -> str:
    return " ".join(str(value or "").split())


def _isin(value) -> Optional[str]:
    text = _clean(value).upper()
    return text if _ISIN_RE.match(text) else None


def _rows(text: str) -> List[Dict[str, str]]:
    """CSV rows keyed by trimmed upper-case headers with spaces for underscores (the NSE files disagree on both)."""
    reader = csv.reader(io.StringIO(text))
    header = [_clean(h).upper().replace("_", " ") for h in next(reader, [])]
    return [dict(zip(header, row)) for row in reader if any(cell.strip() for cell in row)]


def _nse_rows(text: str, *, kind: str, symbol: str, name: str, isin: str) -> List[dict]:
    out = []
    for row in _rows(text):
        ticker, number = _clean(row.get(symbol)).upper(), _isin(row.get(isin))
        if ticker and number:
            out.append({"code": ticker, "kind": kind, "symbol": ticker, "name": _clean(row.get(name)) or ticker,
                        "isin": number, "isin_alt": None, "series": _clean(row.get("SERIES")).upper() or None})
    return out


def parse_nse_equity(text: str) -> List[dict]:
    """NSE's list of ordinary shares; the small-company, REIT and InvIT lists have the same columns."""
    name = "NAME OF COMPANY"
    return _nse_rows(text, kind=EQUITY, symbol="SYMBOL", name=name, isin="ISIN NUMBER")


def parse_nse_etf(text: str) -> List[dict]:
    return _nse_rows(text, kind=ETF, symbol="SYMBOL", name="SECURITYNAME", isin="ISINNUMBER")


def parse_bse(text: str) -> List[dict]:
    """BSE's active scrips. Only ordinary shares and trusts (INE…01/…2x) and ETFs (INF…) are kept."""
    out = []
    for row in json.loads(text):
        code, isin = _clean(row.get("SCRIP_CD")), _isin(row.get("ISIN_NUMBER"))
        symbol = _clean(row.get("scrip_id")).upper()
        if not (isin and symbol and _BSE_CODE_RE.match(code)):
            continue
        if isin.startswith("INE") and isin[7:9] in {"01", "23", "24", "25"}:
            kind = EQUITY
        elif isin.startswith("INF"):
            kind = ETF
        else:
            continue
        out.append({"code": code, "kind": kind, "symbol": symbol,
                    "name": _clean(row.get("Issuer_Name")) or _clean(row.get("Scrip_Name")) or symbol,
                    "isin": isin, "isin_alt": None, "series": _clean(row.get("GROUP")).upper() or None})
    return out


def _nav_day(value: str) -> Optional[datetime.date]:
    try:
        return datetime.datetime.strptime(_clean(value), "%d-%b-%Y").date()
    except ValueError:
        return None


def parse_amfi(text: str, today: Optional[datetime.date] = None) -> List[dict]:
    """AMFI's daily NAV file, read by its header: the scheme code, both ISINs, and the full name with plan and option."""
    lines = [line.split(";") for line in text.splitlines() if line.count(";") >= 5]
    if not lines:
        return []
    header = [_clean(h).casefold() for h in lines[0]]

    def column(*words: str) -> Optional[int]:
        return next((i for i, h in enumerate(header) if all(w in h for w in words)), None)

    code_at, name_at, day_at = column("scheme code"), column("scheme name"), column("date")
    growth_at, other_at = column("isin", "growth"), column("isin", "reinvestment")
    if code_at is None or name_at is None or day_at is None or growth_at is None:
        raise ValueError("AMFI's file has different columns than expected")
    extras = [i for i in (column("plan"), column("option")) if i is not None and i != name_at]
    oldest = (today or datetime.date.today()) - datetime.timedelta(days=FUND_MAX_AGE_DAYS)
    out = []
    for row in lines[1:]:
        if len(row) < len(header) or not _FUND_CODE_RE.match(row[code_at].strip()):
            continue
        day = _nav_day(row[day_at])
        if day is None or day < oldest:
            continue
        isins = [i for i in (_isin(row[growth_at]), _isin(row[other_at]) if other_at is not None else None) if i]
        name = " - ".join(part for part in (_clean(row[name_at]), *(_clean(row[i]) for i in extras)) if part)
        out.append({"code": row[code_at].strip(), "kind": FUND, "symbol": None, "name": name,
                    "isin": isins[0] if isins else None, "isin_alt": isins[1] if len(isins) > 1 else None,
                    "series": None})
    return out


_US_DOT_DROP = re.compile(r"\.(U|W|WS|R|RT)$", re.IGNORECASE)
_US_WARRANT_RE = re.compile(r"\b(?:warrants?|warrant\s+to\s+purchase)\b|\(adw\)", re.IGNORECASE)
_US_RIGHT_RE = re.compile(
    r"(?:\brights?(?:\s+to\s+acquire|\s+entitling|\s+that\s+convert|,|\s*\.?\s*$)"
    r"|contingent\s+value\s+rights?|subscription\s+rights?)",
    re.IGNORECASE,
)
_US_ADR_RE = re.compile(r"\b(?:american\s+depositary\s+shares?|adr|ads)\b", re.IGNORECASE)
_US_PREF_RE = re.compile(
    r"\b(?:preferred|preference|cumulative\s+redeemable|non-cumulative"
    r"|perpetual\s+preferred|mandatory\s+convertible\s+preferred)\b"
    r"|(?<!american\s)\bdepositary\s+shares?\b",
    re.IGNORECASE,
)
_US_UNIT_RE = re.compile(
    r"(?:\bunits?\s*,|\bunits?\s+each\b|(?:\s+-\s*|\s+)units?\s*\.?\s*$"
    r"|\bsub-units?\b|\bdeposit\s+units?\b|\bbeneficial\s+interest\s+units?\b"
    r"|\bunits?\s+of\s+limited\b|\bunits?\s+representing\b|\bcommon\s+units?\b)",
    re.IGNORECASE,
)
# Ordinary units of partnerships and trusts trade like shares (Energy Transfer, Plains, AllianceBernstein).
_US_ORDINARY_UNIT_RE = re.compile(
    r"\b(?:common|depositary|operating\s+partnership)\s+units?\b|\blimited\s+partner"
    r"|\bL\.?P\.?\s+units?\b|\breal\s+estate\s+investment\s+trust\s+units?\b",
    re.IGNORECASE,
)
# "Preferred" as part of a company's or fund's own name, not the kind of share.
_US_PREF_IN_NAME_RE = re.compile(r"^preferred\s+bank\b|^(?!.*(?:%|\bseries\b)).*\bpreferred\b.*\bfund\b", re.IGNORECASE)
_US_NOTE_RE = re.compile(
    r"(?:\b(?:senior\s+notes?|subordinated\s+notes?|junior\s+subordinated|convertible\s+notes?"
    r"|promissory\s+notes?|debentures?|exchange\s+traded\s+notes?|etn|notes?\s+due\s+\d{4}"
    r"|mortgage\s+bonds?|bonds?\s+due\b|%\s*notes?\b|%\s*senior\b|%\s*subordinated\b"
    r"|%\s*junior\b|fixed-to-floating\s+rate|floating\s+rate\s+notes?)|\bnotes?\s*\.?\s*$)",
    re.IGNORECASE,
)
_US_CLASS_COMMON_RE = re.compile(r"\bClass\s+[A-Z0-9]+\s+(?:-\s*)?Common\s+Stock\.?\s*$", re.IGNORECASE)
_US_TRAILING_COMMON_RE = re.compile(r"\s+(?:-\s*)?Common\s+Stock\.?\s*$", re.IGNORECASE)


def classify_us_instrument(symbol: str, name: str, *, is_etf: bool, is_test: bool) -> str:
    """Return 'keep_equity', 'keep_etf', or the drop category for one Nasdaq SymDir row."""
    if is_test:
        return "test"
    if not symbol or not symbol.strip():
        return "empty"
    if is_etf:
        return "keep_etf"
    if "$" in symbol:
        return "preferred"
    if _US_DOT_DROP.search(symbol):
        suf = symbol.rsplit(".", 1)[-1].upper()
        if suf in {"W", "WS"}:
            return "warrant"
        if suf in {"R", "RT"}:
            return "right"
        if suf == "U":
            return "unit"
    n = name or ""
    if _US_WARRANT_RE.search(n):
        return "warrant"
    if _US_RIGHT_RE.search(n):
        return "right"
    if _US_ADR_RE.search(n):
        return "keep_equity"
    if _US_PREF_RE.search(n) and not _US_PREF_IN_NAME_RE.search(n):
        return "preferred"
    if _US_UNIT_RE.search(n) and not _US_ORDINARY_UNIT_RE.search(n):
        return "unit"
    if _US_NOTE_RE.search(n) or re.search(r"\d%", n):  # a rate in the name means a bond-like certificate
        return "note"
    return "keep_equity"


def _clean_us_name(name: str) -> str:
    cleaned = _clean(name)
    if _US_CLASS_COMMON_RE.search(cleaned):
        return cleaned
    return _US_TRAILING_COMMON_RE.sub("", cleaned).strip() or cleaned


def _parse_nasdaq_symdir(text: str, *, symbol_col: str) -> List[dict]:
    lines = [line for line in text.splitlines() if line.strip()]
    if not lines:
        return []
    # The file ends with this line, so a download cut short is noticed even when it is long enough.
    if not lines.pop().startswith("File Creation Time:"):
        raise ValueError("the Nasdaq file is cut short")
    reader = csv.reader(io.StringIO("\n".join(lines)), delimiter="|")
    header = [_clean(h).upper() for h in next(reader, [])]
    sym_key = symbol_col.upper()
    if sym_key not in header or "SECURITY NAME" not in header:
        raise ValueError(f"Nasdaq file has different columns than expected: {header}")
    out = []
    for raw in reader:
        if len(raw) < len(header):
            continue
        row = dict(zip(header, raw))
        raw_symbol = _clean(row.get(sym_key)).upper()
        raw_name = _clean(row.get("SECURITY NAME"))
        is_etf = _clean(row.get("ETF")).upper() == "Y"
        is_test = _clean(row.get("TEST ISSUE")).upper() == "Y"
        status = classify_us_instrument(raw_symbol, raw_name, is_etf=is_etf, is_test=is_test)
        if status not in ("keep_equity", "keep_etf"):
            continue
        ticker = raw_symbol.replace(".", "-")
        out.append({
            "code": ticker,
            "kind": ETF if status == "keep_etf" else EQUITY,
            "symbol": ticker,
            "name": _clean_us_name(raw_name) or ticker,
            "isin": None,
            "isin_alt": None,
            "series": None,
        })
    return out


def parse_nasdaq_listed(text: str) -> List[dict]:
    return _parse_nasdaq_symdir(text, symbol_col="Symbol")


def parse_nasdaq_other(text: str) -> List[dict]:
    return _parse_nasdaq_symdir(text, symbol_col="ACT Symbol")


LISTS = (
    InstrumentList("nse_equity", _NSE + "content/equities/EQUITY_L.csv", parse_nse_equity, 1000, _BROWSER),
    InstrumentList("nse_sme", _NSE + "emerge/corporates/content/SME_EQUITY_L.csv", parse_nse_equity, 50, _BROWSER),
    InstrumentList("nse_reit", _NSE + "content/equities/REITS_L.csv", parse_nse_equity, 1, _BROWSER),
    InstrumentList("nse_invit", _NSE + "content/equities/INVITS_L.csv", parse_nse_equity, 1, _BROWSER),
    InstrumentList("nse_etf", _NSE + "content/equities/eq_etfseclist.csv", parse_nse_etf, 50, _BROWSER),
    InstrumentList("bse", "https://api.bseindia.com/BseIndiaAPI/api/ListofScripData/w?Group=&Scripcode=&industry="
                   "&segment=Equity&status=Active", parse_bse, 1000,
                   {**_BROWSER, "Referer": "https://www.bseindia.com/"}),
    InstrumentList("amfi", "https://www.amfiindia.com/spages/NAVAll.txt", parse_amfi, 3000, _BROWSER),
)

US_LISTS = (
    InstrumentList("nasdaq_listed", "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
                   parse_nasdaq_listed, 3000, _BROWSER),
    InstrumentList("nasdaq_other", "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt",
                   parse_nasdaq_other, 4000, _BROWSER),
)


def fetch_text(url: str, headers: Dict[str, str]) -> str:
    """The body as text, refusing an answer that is far larger than any of these lists."""
    with requests.get(url, headers=headers, timeout=TIMEOUT_S, stream=True) as resp:
        resp.raise_for_status()
        body = bytearray()
        for chunk in resp.iter_content(65536):
            body += chunk
            if len(body) > MAX_LIST_BYTES:
                raise ValueError("the answer is too large")
    return bytes(body).decode("utf-8-sig", errors="replace")


def _load(item: InstrumentList, previous_rows: int) -> List[dict]:
    """The list's rows, one per code. Raises when it is shorter than it can plausibly be."""
    rows = list({row["code"]: row for row in item.parse(fetch_text(item.url, item.headers))}.values())
    least = max(item.min_rows, math.ceil(previous_rows * MIN_KEPT_SHARE))
    if len(rows) < least:
        raise ValueError(f"only {len(rows)} rows, expected at least {least}")
    return rows


def run_ingest_instruments(run_id: Optional[str] = None) -> pd.DataFrame:
    rid = run_id or new_run_id()
    items = US_LISTS if settings.MARKET == "US" else LISTS
    with run_state.recording("instruments", rid) as rec:
        previous = read_delta_table(TABLE_PATHS["bronze_instruments"])
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        frames, fresh = [], 0
        for item in items:
            kept = previous[previous["source"] == item.source] if not previous.empty else previous
            try:
                rows = _load(item, len(kept))
            except (requests.RequestException, ValueError, KeyError, TypeError) as e:
                logger.warning("Instrument list %s failed (%s: %s); keeping its %d known rows.",
                               item.source, type(e).__name__, str(e)[:160], len(kept))
                rec.no_data.append(item.source)
                if not kept.empty:
                    frames.append(kept.reindex(columns=COLUMNS))
                continue
            fresh += 1
            frames.append(pd.DataFrame(rows).assign(source=item.source, _run_id=rid, _ingested_at=now)
                          .reindex(columns=COLUMNS))
            logger.info("Instrument list %s: %d rows.", item.source, len(rows))
        if not frames:
            raise RuntimeError("No instrument list could be loaded. Check the internet connection and run this again.")
        df = pd.concat(frames, ignore_index=True)
        if fresh:
            write_delta_table(df, TABLE_PATHS["bronze_instruments"], mode="overwrite")
        rec.rows = len(df)
    logger.info("Bronze instruments complete (%d rows, %d of %d lists fresh).", len(df), fresh, len(items))
    return df


if __name__ == "__main__":
    require_market()
    run_ingest_instruments()
