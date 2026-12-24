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
    with run_state.recording("instruments", rid) as rec:
        previous = read_delta_table(TABLE_PATHS["bronze_instruments"])
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        frames, fresh = [], 0
        for item in LISTS:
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
    logger.info("Bronze instruments complete (%d rows, %d of %d lists fresh).", len(df), fresh, len(LISTS))
    return df


if __name__ == "__main__":
    run_ingest_instruments()
