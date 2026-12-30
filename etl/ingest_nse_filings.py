"""Ingest public NSE shareholding patterns, financial results, and company profiles."""

import argparse
import logging
import math
import re
import sys
import time
from datetime import date, datetime, timezone
from typing import Any, Mapping, Optional
from zoneinfo import ZoneInfo

import pandas as pd

from config import settings, store
from config.market_args import require_market
from config.settings import TABLE_PATHS, equity_tickers, new_run_id, ticker_to_nse_symbol
from config.spark_config import read_delta_table
from etl import run_state
from etl.nse_client import (
    NseCircuitOpen,
    NseClient,
    NseDisallowedUrl,
    NseMissingDocument,
    NseTransientError,
    validate_nse_url,
)
from etl.nse_filings_store import (
    is_quarter_end,
    known_filing_ids,
    make_filing_id,
    parse_nse_date,
    parse_nse_timestamp_utc,
    rebuild_silver_from_bronze,
    upsert_filings_batch,
    utc_now_iso,
)
from etl.nse_xbrl import XbrlParseError, parse_results_xbrl, parse_shareholding_xbrl

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

IST = ZoneInfo("Asia/Kolkata")
SPLIT_START_QUARTER = date(2022, 9, 30)
SHAREHOLDING_MIN_YEAR = 2019
MAX_SHAREHOLDING_XML_PER_TICKER = 24
MAX_RECENT_QUARTERS = 12
ANNUAL_MARCH_LOOKBACK_YEARS = 6
BATCH_SIZE = 10
LEGACY_END = "2025-01-01"  # the legacy results list stops at the Dec-2024 quarter
NORMAL_DEADLINE_S = 15 * 60
FULL_DEADLINE_S = 60 * 60


def _to_float(raw: Any) -> Optional[float]:
    if raw is None or raw == "" or raw == "-":
        return None
    try:
        val = float(str(raw).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def _past(deadline: Optional[float]) -> bool:
    return deadline is not None and time.monotonic() >= deadline


def _text(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    s = str(raw).strip()
    return s if s and s != "-" else None


def _extract_profile_row(
    ticker: str,
    payload: Mapping[str, Any],
    *,
    run_id: str,
    as_of_date: str,
    ingested_at: str,
) -> Optional[dict[str, Any]]:
    """Extract normalized profile row from NSE NextApi getSymbolData response."""
    if not isinstance(payload, dict):
        return None
    # getSymbolData wraps fields inside equityResponse[0].{metaData, tradeInfo, secInfo}.
    eq_list = payload.get("equityResponse")
    item = eq_list[0] if isinstance(eq_list, list) and eq_list and isinstance(eq_list[0], dict) else payload
    meta = item.get("metaData") if isinstance(item.get("metaData"), dict) else {}
    sec = item.get("secInfo") if isinstance(item.get("secInfo"), dict) else {}
    trade = item.get("tradeInfo") if isinstance(item.get("tradeInfo"), dict) else {}
    price_info = item.get("priceInfo") if isinstance(item.get("priceInfo"), dict) else {}

    issued_shares = _to_float(sec.get("issuedSize") or meta.get("issuedSize") or trade.get("issuedSize"))
    face_value = _to_float(sec.get("faceValue") or meta.get("faceValue") or trade.get("faceValue"))
    # NSE tradeInfo.totalMarketCap is typically reported in crore or rupees depending on endpoint.
    raw_mcap = _to_float(trade.get("totalMarketCap") or sec.get("totalMarketCap"))
    last_price = _to_float(meta.get("closePrice") or price_info.get("lastPrice") or trade.get("lastPrice"))
    market_cap = _normalise_nse_market_cap(raw_mcap, last_price, issued_shares)

    macro = _text(sec.get("macro") or meta.get("macro"))
    sector = _text(sec.get("sector") or meta.get("sector"))
    industry = _text(sec.get("industryInfo") or sec.get("industry") or meta.get("industryInfo"))
    basic_industry = _text(sec.get("basicIndustry") or meta.get("basicIndustry"))
    # secInfo.pdSectorPe is left out: it differs between companies of one sector and tracks each company's own P/E.

    if not any(v is not None for v in (issued_shares, face_value, market_cap, sector, basic_industry)):
        return None

    return {
        "ticker": ticker,
        "filing_id": make_filing_id("nse_profile", ticker, as_of_date, "profile", as_of_date, None),
        "published_at": None,
        "revision": "1",
        "source": "NSE",
        "source_url": None,
        "_run_id": run_id,
        "_ingested_at": ingested_at,
        "as_of_date": as_of_date,
        "macro": macro,
        "sector": sector,
        "industry": industry,
        "basic_industry": basic_industry,
        "issued_shares": issued_shares,
        "face_value": face_value,
        "market_cap": market_cap,
        "book_value": None,
        "roe_pct": None,
        "debt_to_equity": None,
        "dividend_yield_pct": None,
        "trailing_eps": None,
        "trailing_pe": None,
        "price_to_book": None,
    }


def _normalise_nse_market_cap(
    raw_mcap: Optional[float],
    last_price: Optional[float],
    issued_shares: Optional[float],
) -> Optional[float]:
    """Convert NSE totalMarketCap to rupees when corroborated by price * issued_shares."""
    if raw_mcap is None or raw_mcap <= 0:
        return None
    if last_price is not None and last_price > 0 and issued_shares is not None and issued_shares > 0:
        expected = last_price * issued_shares
        for factor in (1.0, 1e5, 1e7):
            candidate = raw_mcap * factor
            ratio = candidate / expected
            if 0.8 <= ratio <= 1.25:
                return candidate
        return None
    # Without a price*shares check, assume rupees only when plausibly sized (>= 1e7 INR).
    return raw_mcap if raw_mcap >= 1e7 else None


def _is_etf_profile(profile_row: Optional[Mapping[str, Any]]) -> bool:
    if not profile_row:
        return False
    basic = str(profile_row.get("basic_industry") or "").strip().lower()
    return basic == "mutual fund scheme"


def _shareholding_rows_for_ticker(
    client: NseClient,
    ticker: str,
    symbol: str,
    known_ids: set[str],
    *,
    run_id: str,
    ingested_at: str,
    rows: Optional[list[dict[str, Any]]] = None,
    deadline: Optional[float] = None,
) -> list[dict[str, Any]]:
    """Append this ticker's new quarters to ``rows`` as they arrive, so an interruption keeps them."""
    rows = [] if rows is None else rows
    master = client.fetch_shareholding_master(symbol)
    xml_fetched = 0

    # Newest first so recent quarters are prioritized.
    items: list[tuple[date, dict[str, Any]]] = []
    for rec in master:
        q_date = parse_nse_date(rec.get("date"))
        if q_date is None or not is_quarter_end(q_date):
            continue
        if q_date.year < SHAREHOLDING_MIN_YEAR:
            continue
        items.append((q_date, rec))
    items.sort(key=lambda pair: pair[0], reverse=True)

    for q_date, rec in items:
        if _past(deadline):
            break
        quarter_end = q_date.isoformat()
        pub_utc = parse_nse_timestamp_utc(rec.get("broadcastDate"))
        xbrl_url = _text(rec.get("xbrl"))
        master_prom = _to_float(rec.get("pr_and_prgrp"))
        master_pub = _to_float(rec.get("public_val"))
        rev = _text(rec.get("revisedStatus") or rec.get("re_broadcast")) or "1"
        fid = make_filing_id(
            "nse_shp", ticker, quarter_end, "shp", pub_utc, xbrl_url, _text(rec.get("recordId"))
        )
        if fid in known_ids:
            continue

        base = {
            "ticker": ticker,
            "filing_id": fid,
            "published_at": pub_utc,
            "revision": rev,
            "source": "NSE",
            "source_url": xbrl_url,
            "_run_id": run_id,
            "_ingested_at": ingested_at,
            "quarter_end": quarter_end,
            "promoters_pct": master_prom,
            "public_reported_pct": master_pub,
            "employee_trusts_pct": None,
            "dii_pct": None,
            "fii_pct": None,
            "public_pct": None,
            "mutual_funds_pct": None,
            "government_pct": None,
            "coverage": "partial",
        }

        # FII/DII split exists only from Sep-2022 onward; older quarters store master totals only.
        if q_date < SPLIT_START_QUARTER or xml_fetched >= MAX_SHAREHOLDING_XML_PER_TICKER:
            if master_prom is not None or master_pub is not None:
                rows.append(base)
                known_ids.add(fid)
            continue

        if not xbrl_url or not xbrl_url.lower().endswith(".xml"):
            base["coverage"] = "missing" if not xbrl_url else "partial"
            rows.append(base)
            known_ids.add(fid)
            continue

        try:
            validate_nse_url(xbrl_url)
            xml_bytes = client.fetch_xml(xbrl_url)
            xml_fetched += 1
            parsed = parse_shareholding_xbrl(
                xml_bytes, master_promoters=master_prom, master_public=master_pub
            )
            base.update({
                "promoters_pct": parsed.promoters_pct,
                "public_reported_pct": parsed.public_reported_pct,
                "employee_trusts_pct": parsed.employee_trusts_pct,
                "dii_pct": parsed.dii_pct,
                "fii_pct": parsed.fii_pct,
                "public_pct": parsed.public_pct,
                "mutual_funds_pct": parsed.mutual_funds_pct,
                "government_pct": parsed.government_pct,
                "coverage": parsed.coverage,
            })
            rows.append(base)
            known_ids.add(fid)
        except (NseMissingDocument, NseDisallowedUrl, XbrlParseError) as exc:
            logger.info("Shareholding %s %s unavailable (%s); recording missing.", ticker, quarter_end, exc)
            base["coverage"] = "missing"
            rows.append(base)
            known_ids.add(fid)
        except NseCircuitOpen:
            raise
        except NseTransientError as exc:
            logger.warning("Transient shareholding error for %s %s: %s", ticker, quarter_end, exc)

    return rows


def _filed_at_from_url(url: Optional[str]) -> Optional[str]:
    """Corrected filings are listed without a date, but their file name has it (…_24072026044854_WEB.xml).

    The clock in the name doesn't say AM or PM, so this returns the end of that day.
    """
    match = re.search(r"_(\d{2})(\d{2})(\d{4})\d{6}(?:_WEB)?\.xml$", url or "", re.IGNORECASE)
    if match is None:
        return None
    day, month, year = match.groups()
    return parse_nse_timestamp_utc(f"{year}-{month}-{day} 23:59:59")


def _normalise_result_meta(rec: Mapping[str, Any], *, legacy: bool) -> Optional[dict[str, Any]]:
    end_raw = rec.get("toDate") if legacy else rec.get("qe_Date")
    end_date = parse_nse_date(end_raw)
    if end_date is None:
        return None
    pub_raw = rec.get("broadCastDate") if legacy else rec.get("broadcast_Date")
    pub_utc = parse_nse_timestamp_utc(pub_raw)
    cons_raw = str(rec.get("consolidated") or "").strip().lower()
    if "non-consolidated" in cons_raw or "standalone" in cons_raw:
        consolidated = False
    elif "consolidated" in cons_raw:
        consolidated = True
    else:
        return None
    xbrl_url = _text(rec.get("xbrl"))
    pub_utc = pub_utc or _filed_at_from_url(xbrl_url)
    rev = _text(rec.get("revised") or rec.get("re_broadcast")) or "1"
    upstream_id = _text(rec.get("seqNumber") or rec.get("seq_id") or rec.get("id"))
    return {
        "end_date": end_date,
        "period_end": end_date.isoformat(),
        "published_at": pub_utc,
        "consolidated": consolidated,
        "xbrl_url": xbrl_url,
        "revision": rev,
        "upstream_id": upstream_id,
    }


def _select_result_targets(
    metas: list[dict[str, Any]],
    *,
    today: date,
) -> tuple[list[dict[str, Any]], Optional[bool]]:
    """Prefer consolidated; fall back to standalone only if no consolidated filings exist.

    Keep the newest 12 quarters plus March filings going back 6 years.
    """
    if not metas:
        return [], None
    has_cons = any(m["consolidated"] for m in metas)
    chosen_scope = True if has_cons else False
    scoped = [m for m in metas if m["consolidated"] == chosen_scope]
    scoped.sort(key=lambda m: (m["end_date"], m["published_at"] or ""), reverse=True)

    march_cutoff = date(today.year - ANNUAL_MARCH_LOOKBACK_YEARS, 3, 31)
    distinct_quarters: set[str] = set()
    selected: list[dict[str, Any]] = []
    for m in scoped:
        pe = m["period_end"]
        keep_recent = pe in distinct_quarters or len(distinct_quarters) < MAX_RECENT_QUARTERS
        keep_march = m["end_date"].month == 3 and m["end_date"] >= march_cutoff
        if keep_recent or keep_march:
            selected.append(m)
            distinct_quarters.add(pe)
    return selected, chosen_scope


def _result_rows_for_ticker(
    client: NseClient,
    ticker: str,
    symbol: str,
    known_ids: set[str],
    *,
    run_id: str,
    ingested_at: str,
    today: date,
    include_legacy: bool = True,
    rows: Optional[list[dict[str, Any]]] = None,
    deadline: Optional[float] = None,
) -> list[dict[str, Any]]:
    """Append this ticker's new results to ``rows`` as they arrive, so an interruption keeps them."""
    rows = [] if rows is None else rows
    metas: list[dict[str, Any]] = []
    for rec in client.fetch_integrated_results(symbol):
        m = _normalise_result_meta(rec, legacy=False)
        if m is not None:
            metas.append(m)
    legacy = client.fetch_legacy_results(symbol, period="Quarterly") if include_legacy else []
    for rec in legacy:
        m = _normalise_result_meta(rec, legacy=True)
        if m is not None:
            metas.append(m)

    targets, _ = _select_result_targets(metas, today=today)
    for m in targets:
        if _past(deadline):
            break
        scope_label = "consolidated" if m["consolidated"] else "standalone"
        fid = make_filing_id(
            "nse_res",
            ticker,
            m["period_end"],
            scope_label,
            m["published_at"],
            m["xbrl_url"],
            m["upstream_id"],
        )
        if fid in known_ids:
            continue

        url = m["xbrl_url"]
        if not url or not url.lower().endswith(".xml"):
            rows.append(_missing_result_row(ticker, fid, m, run_id=run_id, ingested_at=ingested_at))
            known_ids.add(fid)
            continue

        try:
            validate_nse_url(url)
            xml_bytes = client.fetch_xml(url)
            parsed_rows = parse_results_xbrl(xml_bytes, consolidated_hint=m["consolidated"])
            if not parsed_rows:
                rows.append(_missing_result_row(ticker, fid, m, run_id=run_id, ingested_at=ingested_at))
                known_ids.add(fid)
                continue
            for pr in parsed_rows:
                rows.append({
                    "ticker": ticker,
                    "filing_id": fid,
                    "published_at": m["published_at"],
                    "revision": "derived" if pr.derived_from_ytd else m["revision"],
                    "source": "NSE",
                    "source_url": url,
                    "_run_id": run_id,
                    "_ingested_at": ingested_at,
                    "period_start": pr.period_start,
                    "period_end": pr.period_end,
                    "period_type": pr.period_type,
                    "consolidated": pr.consolidated,
                    "revenue": pr.revenue,
                    "other_income": pr.other_income,
                    "total_income": pr.total_income,
                    "profit": pr.profit,
                    "owners_profit": pr.owners_profit,
                    "basic_eps": pr.basic_eps,
                    "equity": pr.equity,
                    "owners_equity": pr.owners_equity,
                    "paid_up_capital": pr.paid_up_capital,
                    "face_value": pr.face_value,
                    "current_borrowings": pr.current_borrowings,
                    "noncurrent_borrowings": pr.noncurrent_borrowings,
                    "total_debt": pr.total_debt,
                    "coverage": pr.coverage,
                })
            known_ids.add(fid)
        except (NseMissingDocument, NseDisallowedUrl, XbrlParseError) as exc:
            logger.info("Results %s %s unavailable (%s); recording missing.", ticker, m["period_end"], exc)
            rows.append(_missing_result_row(ticker, fid, m, run_id=run_id, ingested_at=ingested_at))
            known_ids.add(fid)
        except NseCircuitOpen:
            raise
        except NseTransientError as exc:
            logger.warning("Transient results error for %s %s: %s", ticker, m["period_end"], exc)

    return rows


def _missing_result_row(
    ticker: str,
    filing_id: str,
    meta: Mapping[str, Any],
    *,
    run_id: str,
    ingested_at: str,
) -> dict[str, Any]:
    return {
        "ticker": ticker,
        "filing_id": filing_id,
        "published_at": meta.get("published_at"),
        "revision": meta.get("revision") or "1",
        "source": "NSE",
        "source_url": meta.get("xbrl_url"),
        "_run_id": run_id,
        "_ingested_at": ingested_at,
        "period_start": None,
        "period_end": meta["period_end"],
        "period_type": "quarter",
        "consolidated": bool(meta["consolidated"]),
        "revenue": None,
        "other_income": None,
        "total_income": None,
        "profit": None,
        "owners_profit": None,
        "basic_eps": None,
        "equity": None,
        "owners_equity": None,
        "paid_up_capital": None,
        "face_value": None,
        "current_borrowings": None,
        "noncurrent_borrowings": None,
        "total_debt": None,
        "coverage": "missing",
    }


def run_ingest_nse_filings(
    tickers: Optional[list[str]] = None,
    run_id: Optional[str] = None,
    full: bool = False,
    *,
    client: Optional[NseClient] = None,
    table_paths: Optional[Mapping[str, str]] = None,
    deadline_s: Optional[float] = None,
) -> None:
    """Ingest NSE profiles, shareholding, and financial results for tracked NSE equities."""
    rid = run_id or new_run_id()
    cfg = store.load("ingestion")
    if tickers is None and not cfg.sources.nse_filings.enabled:
        logger.info("NSE filings source disabled in ingestion.json; skipping.")
        return

    paths = table_paths or TABLE_PATHS
    target_tickers = sorted(set(equity_tickers(tickers if tickers is not None else store.tracked_tickers())))
    nse_tickers = [t for t in target_tickers if t.upper().endswith(".NS")]
    if not nse_tickers:
        logger.info("No NSE equity tickers to ingest.")
        return

    today = datetime.now(IST).date()
    as_of_date = today.isoformat()
    ingested_at = utc_now_iso()
    limit_s = deadline_s if deadline_s is not None else (FULL_DEADLINE_S if full else NORMAL_DEADLINE_S)
    deadline = time.monotonic() + limit_s

    owns_client = client is None
    nse = client if client is not None else NseClient()

    with run_state.recording("nse_filings", rid) as rec:
        # Ensure any previously loaded Bronze rows that failed Silver conversion are recovered locally.
        rebuild_silver_from_bronze(paths)

        sh_known = known_filing_ids(read_delta_table(paths["bronze_shareholding"]))
        res_bronze = read_delta_table(paths["bronze_financial_results"])
        res_known = known_filing_ids(res_bronze)
        # The legacy list ends at Dec-2024 and no longer changes, so most runs skip it once a ticker has older
        # rows. Mondays read it again: an interrupted load or a comparative figure can leave gaps.
        legacy_loaded: set[str] = set()
        if not full and today.weekday() != 0 and not res_bronze.empty:
            legacy_loaded = set(res_bronze.loc[res_bronze["period_end"] < LEGACY_END, "ticker"])

        batch_sh: list[dict[str, Any]] = []
        batch_res: list[dict[str, Any]] = []
        batch_prof: list[dict[str, Any]] = []
        total_rows = 0
        no_data: list[str] = []
        stopped_early = False

        try:
            for idx, ticker in enumerate(nse_tickers, start=1):
                if _past(deadline):
                    logger.info("Reached NSE filings time budget (%ss); stopping after %d/%d tickers.",
                                limit_s, idx - 1, len(nse_tickers))
                    stopped_early = True
                    break

                symbol = ticker_to_nse_symbol(ticker)
                ticker_rows = 0
                prof_row: Optional[dict[str, Any]] = None
                try:
                    profile_payload = nse.fetch_profile(symbol)
                    prof_row = _extract_profile_row(
                        ticker, profile_payload, run_id=rid, as_of_date=as_of_date, ingested_at=ingested_at
                    )
                    if prof_row is not None:
                        batch_prof.append(prof_row)
                        ticker_rows += 1
                except NseCircuitOpen:
                    raise
                except Exception as exc:
                    logger.warning("Profile fetch failed for %s: %s", ticker, exc)

                if not _is_etf_profile(prof_row):
                    try:
                        before = len(batch_sh)
                        _shareholding_rows_for_ticker(
                            nse, ticker, symbol, sh_known, run_id=rid, ingested_at=ingested_at,
                            rows=batch_sh, deadline=deadline,
                        )
                        ticker_rows += len(batch_sh) - before
                    except NseCircuitOpen:
                        raise
                    except Exception as exc:
                        logger.warning("Shareholding fetch failed for %s: %s", ticker, exc)

                    try:
                        before = len(batch_res)
                        _result_rows_for_ticker(
                            nse, ticker, symbol, res_known, run_id=rid, ingested_at=ingested_at, today=today,
                            include_legacy=ticker not in legacy_loaded, rows=batch_res, deadline=deadline,
                        )
                        ticker_rows += len(batch_res) - before
                    except NseCircuitOpen:
                        raise
                    except Exception as exc:
                        logger.warning("Results fetch failed for %s: %s", ticker, exc)
                else:
                    logger.info("Skipping shareholding and results for ETF %s.", ticker)

                if ticker_rows == 0:
                    no_data.append(ticker)

                if idx % BATCH_SIZE == 0:
                    written = upsert_filings_batch(
                        shareholding_rows=batch_sh,
                        result_rows=batch_res,
                        profile_rows=batch_prof,
                        table_paths=paths,
                    )
                    total_rows += sum(written.values())
                    batch_sh.clear()
                    batch_res.clear()
                    batch_prof.clear()

        except NseCircuitOpen as exc:
            logger.warning("NSE ingestion stopped early (circuit open): %s", exc)
            stopped_early = True
        finally:
            if batch_sh or batch_res or batch_prof:
                written = upsert_filings_batch(
                    shareholding_rows=batch_sh,
                    result_rows=batch_res,
                    profile_rows=batch_prof,
                    table_paths=paths,
                )
                total_rows += sum(written.values())
            if owns_client:
                nse.close()

        rec.rows = total_rows
        rec.no_data = no_data
        logger.info(
            "NSE filings ingest finished: %d rows written, %d tickers with no new data, stopped_early=%s.",
            total_rows, len(no_data), stopped_early,
        )


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest public NSE shareholding, results, and profiles")
    parser.add_argument("--tickers", help="Comma-separated list of tickers (e.g. TCS.NS,HDFCBANK.NS)")
    parser.add_argument("--full", action="store_true", help="Allow 60-minute budget for initial load")
    args = parser.parse_args(require_market(argv))
    tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()] if args.tickers else None
    run_ingest_nse_filings(tickers=tickers, full=args.full)


if __name__ == "__main__":
    main(sys.argv[1:])
