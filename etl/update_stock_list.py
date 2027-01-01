"""Rebuild the tracked stock list from local data and independently refreshed index lists."""

import argparse
import csv
import io
import json
import logging
import re
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
from lxml import html

from config import indexes, settings, store
from config.market_args import require_market
from config.spark_config import read_delta_table, write_delta_table
from etl.ingest_instruments import fetch_text
from etl.run_state import recording
from etl.table_ddl import medallion_ddls

logger = logging.getLogger(__name__)
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
BSE_HEADERS = {**HEADERS, "Referer": "https://www.bseindices.com/"}


def _symbols(spec, text):
    if spec.source == "nifty":
        values = [row["Symbol"] for row in csv.DictReader(io.StringIO(text))]
    elif spec.source == "bse":
        table = json.loads(text)["Table"]
        if not isinstance(table, list):
            raise ValueError("expected a Table list")
        values = []
        for row in table:
            code = row["SCRIP_CODE"] if isinstance(row, dict) else None
            if isinstance(code, bool) or not isinstance(code, (str, int)):
                raise ValueError("invalid SCRIP_CODE")
            values.append(str(code).strip())
    else:
        table = html.fromstring(text).get_element_by_id("constituents")
        header, *rows = table.xpath(".//tr")
        pos = [cell.text_content().strip() for cell in header.xpath("./th")].index("Symbol")
        values = [row.xpath("./td")[pos].text_content().strip().replace(".", "-") for row in rows]
    return _validate(spec, values)


def _validate(spec, values):
    if not isinstance(values, list) or not all(isinstance(s, str) for s in values):
        raise ValueError("expected a list of symbols")
    symbols = {value.strip().upper() for value in values}
    pattern = r"\d{6}" if spec.source == "bse" else r"[A-Z0-9&.-]+"
    if len(symbols) != len(values) or any(not re.fullmatch(pattern, s) for s in symbols):
        raise ValueError("duplicate or invalid symbols")
    if not spec.minimum <= len(symbols) <= spec.maximum:
        raise ValueError(f"got {len(symbols)} members, expected {spec.minimum} to {spec.maximum}")
    return sorted(symbols)


def _members(spec, now, rec):
    # Save all symbols, including those that could be added to the universe tomorrow.
    path = store.root() / "state" / "indexes" / f"{spec.id}.json"
    previous = None
    try:
        saved = json.loads(path.read_text(encoding="utf-8"))
        checked = datetime.fromisoformat(saved["checked_at"])
        members = set(_validate(spec, saved["symbols"]))
        if checked.tzinfo is None:
            raise ValueError("invalid cache")
        previous = checked, members
        if timedelta(0) <= now - checked <= timedelta(days=7):
            return previous
    except FileNotFoundError:
        pass
    except (OSError, ValueError, KeyError, TypeError) as exc:
        logger.warning("%s cached list unavailable (%s).", spec.label, exc)
    try:
        headers = BSE_HEADERS if spec.source == "bse" else HEADERS
        symbols = _symbols(spec, fetch_text(spec.url, headers))
        payload = {"checked_at": now.isoformat(), "symbols": symbols}
        store.write_atomic(path, json.dumps(payload).encode())
        logger.info("%s: read %d members.", spec.label, len(symbols))
        return now, set(symbols)
    except Exception as exc:
        rec.no_data.append(spec.id)
        logger.warning("%s list unavailable (%s). %s", spec.label, exc,
                       "Keeping the last good list." if previous else "Membership is unknown.")
        return previous


def _details():
    instruments = read_delta_table(settings.TABLE_PATHS["bronze_instruments"],
                                   columns=["source", "code", "symbol", "kind", "isin", "name"])
    by_ticker = {}
    bse_by_code = {}
    nse_by_isin = {}
    for row in instruments.to_dict("records"):
        symbol, source = row.get("symbol"), row.get("source")
        if not isinstance(source, str) or not symbol or row.get("kind") not in ("EQUITY", "ETF"):
            continue
        if settings.MARKET == "US" and source in ("nasdaq_listed", "nasdaq_other"):
            ticker = symbol
            row["exchange"] = "NASDAQ" if source == "nasdaq_listed" else None
        elif settings.MARKET == "IN" and source.startswith("nse_"):
            ticker = symbol + ".NS"
            isin = row.get("isin")
            if isinstance(isin, str) and isin.strip():
                isin_key = isin.strip().upper()
                if source == "nse_equity" or isin_key not in nse_by_isin:
                    nse_by_isin[isin_key] = symbol.strip().upper() + ".NS"
        elif settings.MARKET == "IN" and source == "bse":
            ticker = symbol + ".BO"
            code = row.get("code")
            if not isinstance(code, bool) and isinstance(code, (str, int)):
                code_key = str(code).strip()
                if code_key:
                    bse_by_code[code_key] = row
        else:
            continue
        by_ticker[ticker] = row
    profiles = read_delta_table(settings.TABLE_PATHS["silver_company_profile"],
                                columns=["ticker", "as_of_date", "published_at", "_ingested_at", "sector", "industry"])
    order = [key for key in ("as_of_date", "published_at", "_ingested_at") if key in profiles]
    if order:
        profiles = profiles.sort_values(order, na_position="first")
    return by_ticker, {row["ticker"]: row for row in profiles.to_dict("records")}, bse_by_code, nse_by_isin


def _map_bse_codes(spec, codes, bse_by_code, nse_by_isin):
    members = set()
    unmapped = []
    for code in sorted(codes):
        row = bse_by_code.get(code)
        if row is None:
            unmapped.append(code)
            continue
        isin = row.get("isin")
        isin_key = isin.strip().upper() if isinstance(isin, str) else ""
        ticker = nse_by_isin.get(isin_key) if isin_key else None
        if ticker is None:
            ticker = row["symbol"].strip().upper() + ".BO"
        members.add(ticker)
    if unmapped:
        logger.warning("%s BSE code(s) not found in bronze_instruments: %s", spec.label, ", ".join(unmapped))
    return members


def run_update_stock_list(run_id=None, *, now=None):
    rid = run_id or settings.new_run_id()
    now = now or datetime.now(timezone.utc)
    with recording("stocks", rid) as rec:
        stocks = store.load("universe").stocks
        instruments, profiles, bse_by_code, nse_by_isin = _details()
        lists = {}
        for spec in indexes.indexes_for(settings.MARKET):
            result = _members(spec, now, rec)
            if result is None:
                continue
            checked, symbols = result
            if spec.source == "nifty":
                members = {s + ".NS" for s in symbols}
            elif spec.source == "bse":
                members = _map_bse_codes(spec, symbols, bse_by_code, nse_by_isin)
            else:
                members = set(symbols)
            lists[spec.id] = checked, members
            missing = members.difference(s.ticker for s in stocks if s.enabled)
            if missing:
                logger.info("%s members not tracked: %s", spec.label, ", ".join(sorted(missing)))
        checked_at = min(date for date, _ in lists.values()).isoformat() if lists else None
        rows = []
        for stock in stocks:
            ticker = stock.ticker
            instrument = instruments.get(ticker, {})
            profile = profiles.get(ticker, {})
            symbol, exchange = ticker, instrument.get("exchange")
            if settings.MARKET == "IN" and ticker.endswith((".NS", ".BO")):
                symbol, exchange = ticker[:-3], "NSE" if ticker.endswith(".NS") else "BSE"
            rows.append(dict(
                ticker=ticker, symbol=symbol, name=stock.name or instrument.get("name"),
                kind=instrument.get("kind"), isin=instrument.get("isin"), exchange=exchange,
                sector=profile.get("sector"), industry=profile.get("industry"), enabled=stock.enabled,
                indexes=[key for key, (_, members) in lists.items() if ticker in members] if lists else None,
                indexes_checked_at=checked_at, updated_at=now.isoformat(), _run_id=rid,
            ))
        columns = medallion_ddls("operations")[0].columns
        types = {"STRING": "string", "BOOLEAN": bool, "ARRAY<STRING>": pd.ArrowDtype(pa.list_(pa.string()))}
        frame = pd.DataFrame(rows, columns=[name for name, _ in columns]).astype(
            {name: types[dtype] for name, dtype in columns})
        write_delta_table(frame, settings.TABLE_PATHS["operations_stocks"], allow_empty=True)
        rec.rows = len(frame)
        logger.info("Updated %d stocks.", rec.rows)
        return frame


def main(argv=None):
    argparse.ArgumentParser(description=__doc__).parse_args(require_market(argv))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    run_update_stock_list()


if __name__ == "__main__":
    main()
