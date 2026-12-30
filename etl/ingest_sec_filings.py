"""Ingest quarterly and yearly US financial results from public SEC EDGAR JSON files."""

import argparse
import logging
import math
import re
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping, Optional

import pandas as pd

from config import settings, store
from config.settings import TABLE_PATHS, equity_tickers, new_run_id
from config.spark_config import read_delta_table
from etl import run_state
from etl.nse_filings_store import (
    known_filing_ids,
    make_filing_id,
    results_frame,
    upsert_filings_batch,
    utc_now_iso,
)
from etl.sec_client import SecCircuitOpen, SecClient, SecError, SecNotFound

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
COMPANY_FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
COMPANY_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"

REVENUE_TAGS = (
    "Revenues",
    "RevenuesNetOfInterestExpense",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "SalesRevenueNet",
)
PROFIT_TAG = "NetIncomeLoss"
ALLOWED_FORM_RE = re.compile(r"^10-[KQ]T?(?:/A)?$")

QUARTER_DAYS = (80, 100)
NINE_MONTH_DAYS = (260, 285)
YEAR_DAYS = (350, 380)

MISSING_RETRY_DAYS = 7
BATCH_SIZE = 10


def _pad_cik(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text.isdigit() or len(text) > 10:
        return None
    return text.zfill(10)


def _parse_iso_date(raw: Any) -> Optional[date]:
    if not raw:
        return None
    try:
        return date.fromisoformat(str(raw).strip()[:10])
    except ValueError:
        return None


def _to_number(raw: Any) -> Optional[float]:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def _classify_duration(days: int) -> Optional[str]:
    if QUARTER_DAYS[0] <= days <= QUARTER_DAYS[1]:
        return "quarter"
    if NINE_MONTH_DAYS[0] <= days <= NINE_MONTH_DAYS[1]:
        return "nine_months"
    if YEAR_DAYS[0] <= days <= YEAR_DAYS[1]:
        return "year"
    return None


def _normalize_accn(accn: Optional[str]) -> str:
    return str(accn or "").strip().replace("-", "")


def _filing_folder_url(accn: Optional[str], cik: Optional[str]) -> Optional[str]:
    """The filing's folder: the company's CIK, then the accession number as filed.

    An accession number often starts with a filing agent's number, which has no folder of its own.
    """
    raw = str(accn or "").strip()
    if not raw:
        return None
    parts = raw.split("-")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        return None
    cik_dir = str(int(cik or parts[0]))
    return f"https://www.sec.gov/Archives/edgar/data/{cik_dir}/{''.join(parts)}/"


def _extract_accn_from_url(url: Any) -> Optional[str]:
    if not url or pd.isna(url):
        return None
    text = str(url).strip().rstrip("/")
    if not text:
        return None
    last = text.rsplit("/", 1)[-1].replace("-", "")
    return last if last.isdigit() else None


def _collect_tag_periods(us_gaap: Mapping[str, Any], tag: str) -> dict[tuple[str, date, date], dict[str, Any]]:
    """Aggregate valid 10-K/10-Q USD entries for one tag keyed by (kind, start, end)."""
    tag_obj = us_gaap.get(tag)
    if not isinstance(tag_obj, Mapping):
        return {}
    entries = (tag_obj.get("units") or {}).get("USD")
    if not isinstance(entries, list):
        return {}

    grouped: dict[tuple[str, date, date], list[dict[str, Any]]] = defaultdict(list)
    for item in entries:
        if not isinstance(item, Mapping):
            continue
        form = str(item.get("form") or "").strip().upper()
        if not ALLOWED_FORM_RE.match(form):
            continue
        start_d = _parse_iso_date(item.get("start"))
        end_d = _parse_iso_date(item.get("end"))
        if start_d is None or end_d is None or end_d < start_d:
            continue
        kind = _classify_duration((end_d - start_d).days)
        if kind is None:
            continue
        val = _to_number(item.get("val"))
        if val is None:
            continue
        filed = str(item.get("filed") or "").strip()[:10]
        accn = str(item.get("accn") or "").strip()
        grouped[(kind, start_d, end_d)].append({
            "val": val,
            "form": form,
            "filed": filed,
            "accn": accn,
        })

    out: dict[tuple[str, date, date], dict[str, Any]] = {}
    for key, items in grouped.items():
        items.sort(key=lambda it: (it["filed"], it["accn"]))
        latest = items[-1]
        first_filed = next((it["filed"] for it in items if it["filed"]), None)
        out[key] = {
            "val": latest["val"],
            "form": latest["form"],
            "accn": latest["accn"],
            "latest_filed": latest["filed"] or None,
            "published_at": first_filed,
            "history": items,
        }
    return out


def _as_first_reported(
    year: Optional[Mapping[str, Any]],
    nine_months: Optional[Mapping[str, Any]],
) -> Optional[tuple[float, float]]:
    """The year in its first filing and the nine months as known then.

    A company can restate one long before the other, and mixing the two gives a wrong fourth quarter.
    """
    if year is None or nine_months is None:
        return None
    first = year["history"][0]
    known = [item for item in nine_months["history"] if item["filed"] <= first["filed"]]
    return (first["val"], known[-1]["val"]) if known else None


def _make_result_row(
    *,
    ticker: str,
    period_start: date,
    period_end: date,
    period_type: str,
    revision: str,
    published_at: Optional[str],
    source_url: Optional[str],
    revenue: Optional[float],
    profit: Optional[float],
    run_id: str,
    ingested_at: str,
) -> dict[str, Any]:
    pe_str = period_end.isoformat()
    coverage = "complete" if (revenue is not None and profit is not None) else "partial"
    return {
        "ticker": ticker,
        "filing_id": make_filing_id("SEC", ticker, pe_str, period_type, None, None),
        "published_at": published_at,
        "revision": revision,
        "source": "SEC",
        "source_url": source_url,
        "_run_id": run_id,
        "_ingested_at": ingested_at,
        "period_start": period_start.isoformat(),
        "period_end": pe_str,
        "period_type": period_type,
        "consolidated": True,
        "revenue": revenue,
        "other_income": None,
        "total_income": revenue,
        "profit": profit,
        "owners_profit": profit,
        "basic_eps": None,
        "equity": None,
        "owners_equity": None,
        "paid_up_capital": None,
        "face_value": None,
        "current_borrowings": None,
        "noncurrent_borrowings": None,
        "total_debt": None,
        "coverage": coverage,
    }


def _missing_result_row(
    *,
    ticker: str,
    filing: Mapping[str, Any],
    cik: str,
    run_id: str,
    ingested_at: str,
) -> dict[str, Any]:
    accn_nodash = _normalize_accn(filing["accn"])
    return {
        "ticker": ticker,
        "filing_id": make_filing_id("SEC", ticker, accn_nodash, "missing", None, None),
        "published_at": filing.get("filing_date"),
        "revision": filing.get("form") or "10-Q",
        "source": "SEC",
        "source_url": _filing_folder_url(filing["accn"], cik),
        "_run_id": run_id,
        "_ingested_at": ingested_at,
        "period_start": None,
        "period_end": filing.get("report_date") or filing.get("filing_date"),
        "period_type": "missing",
        "consolidated": True,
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


def _combine_meta(
    rev_entry: Optional[Mapping[str, Any]],
    prof_entry: Optional[Mapping[str, Any]],
    cik: Optional[str],
) -> tuple[Optional[str], Optional[str], str]:
    entries = [e for e in (rev_entry, prof_entry) if e is not None]
    pub_dates = [e["published_at"] for e in entries if e.get("published_at")]
    published_at = min(pub_dates) if pub_dates else None
    latest = max(
        entries,
        key=lambda e: (e.get("latest_filed") or "", e.get("accn") or ""),
    )
    return published_at, _filing_folder_url(latest.get("accn"), cik), latest["form"]


def parse_results(
    facts: dict[str, Any],
    ticker: str,
    *,
    run_id: str = "",
    ingested_at: Optional[str] = None,
) -> pd.DataFrame:
    """Parse SEC ``companyfacts`` JSON into typed quarterly and yearly result rows."""
    clean_ticker = ticker.strip().upper()
    stamp = ingested_at or utc_now_iso()
    us_gaap = (facts.get("facts") or {}).get("us-gaap") if isinstance(facts, Mapping) else None
    if not isinstance(us_gaap, Mapping):
        return results_frame([])
    cik = _pad_cik(facts.get("cik"))

    rev_data = {tag: _collect_tag_periods(us_gaap, tag) for tag in REVENUE_TAGS}
    prof_data = _collect_tag_periods(us_gaap, PROFIT_TAG)

    direct_keys: set[tuple[str, date, date]] = set()
    for tag_map in rev_data.values():
        for key in tag_map:
            if key[0] in ("quarter", "year"):
                direct_keys.add(key)
    for key in prof_data:
        if key[0] in ("quarter", "year"):
            direct_keys.add(key)

    rows: list[dict[str, Any]] = []
    direct_quarter_ends: set[date] = set()
    year_periods: dict[tuple[date, date], dict[str, Any]] = {}

    for kind, start_d, end_d in sorted(direct_keys):
        rev_entry = next((rev_data[tag][(kind, start_d, end_d)] for tag in REVENUE_TAGS if (kind, start_d, end_d) in rev_data[tag]), None)
        prof_entry = prof_data.get((kind, start_d, end_d))
        published_at, source_url, form = _combine_meta(rev_entry, prof_entry, cik)
        rows.append(_make_result_row(
            ticker=clean_ticker,
            period_start=start_d,
            period_end=end_d,
            period_type=kind,
            revision=form,
            published_at=published_at,
            source_url=source_url,
            revenue=rev_entry["val"] if rev_entry is not None else None,
            profit=prof_entry["val"] if prof_entry is not None else None,
            run_id=run_id,
            ingested_at=stamp,
        ))
        if kind == "quarter":
            direct_quarter_ends.add(end_d)
        elif kind == "year":
            year_periods[(start_d, end_d)] = {
                "published_at": published_at,
                "source_url": source_url,
            }

    # Collect all candidate nine-month end dates per start date.
    nm_by_start: dict[date, set[date]] = defaultdict(set)
    for tag_map in (*rev_data.values(), prof_data):
        for kind, start_d, end_d in tag_map:
            if kind == "nine_months":
                nm_by_start[start_d].add(end_d)

    for (start_d, year_end), y_meta in sorted(year_periods.items()):
        if year_end in direct_quarter_ends:
            continue
        candidates = [
            nm_end
            for nm_end in sorted(nm_by_start.get(start_d, ()), reverse=True)
            if QUARTER_DAYS[0] <= (year_end - (nm_end + timedelta(days=1))).days <= QUARTER_DAYS[1]
        ]
        if not candidates:
            continue
        nm_end = candidates[0]
        q4_start = nm_end + timedelta(days=1)

        q4_rev: Optional[float] = None
        for tag in REVENUE_TAGS:
            pair = _as_first_reported(
                rev_data[tag].get(("year", start_d, year_end)),
                rev_data[tag].get(("nine_months", start_d, nm_end)),
            )
            if pair is not None:
                q4_rev = pair[0] - pair[1]
                break

        q4_prof: Optional[float] = None
        prof_pair = _as_first_reported(
            prof_data.get(("year", start_d, year_end)),
            prof_data.get(("nine_months", start_d, nm_end)),
        )
        if prof_pair is not None:
            q4_prof = prof_pair[0] - prof_pair[1]

        if q4_rev is None and q4_prof is None:
            continue

        rows.append(_make_result_row(
            ticker=clean_ticker,
            period_start=q4_start,
            period_end=year_end,
            period_type="quarter",
            revision="derived",
            published_at=y_meta["published_at"],
            source_url=y_meta["source_url"],
            revenue=q4_rev,
            profit=q4_prof,
            run_id=run_id,
            ingested_at=stamp,
        ))

    return results_frame(_one_row_per_period(rows))


def _one_row_per_period(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Filings sometimes give one period two start dates; keep the fuller row, then the later start."""
    best: dict[str, dict[str, Any]] = {}
    for row in rows:
        other = best.get(row["filing_id"])
        if other is None:
            best[row["filing_id"]] = row
            continue
        kept = max(other, row, key=lambda r: (r["coverage"] == "complete", r["period_start"]))
        published = [r["published_at"] for r in (other, row) if r["published_at"]]
        best[row["filing_id"]] = {**kept, "published_at": min(published) if published else None}
    return list(best.values())


def _newest_filing(subs: Mapping[str, Any]) -> Optional[dict[str, str]]:
    recent = ((subs.get("filings") or {}).get("recent")) if isinstance(subs, Mapping) else None
    if not isinstance(recent, Mapping):
        return None
    forms = recent.get("form") or []
    accns = recent.get("accessionNumber") or []
    filing_dates = recent.get("filingDate") or []
    report_dates = recent.get("reportDate") or []

    candidates: list[dict[str, str]] = []
    for idx, raw_form in enumerate(forms):
        form = str(raw_form or "").strip().upper()
        if not ALLOWED_FORM_RE.match(form):
            continue
        accn = str(accns[idx]).strip() if idx < len(accns) and accns[idx] else ""
        if not accn:
            continue
        fdate = str(filing_dates[idx]).strip()[:10] if idx < len(filing_dates) and filing_dates[idx] else ""
        rdate = str(report_dates[idx]).strip()[:10] if idx < len(report_dates) and report_dates[idx] else ""
        candidates.append({
            "form": form,
            "accn": accn,
            "filing_date": fdate,
            "report_date": rdate,
        })
    if not candidates:
        return None
    candidates.sort(key=lambda c: (c["filing_date"], c["accn"]), reverse=True)
    return candidates[0]


def _stored_accns_by_ticker(bronze_df: pd.DataFrame) -> dict[str, set[str]]:
    out: dict[str, set[str]] = defaultdict(set)
    if bronze_df is None or bronze_df.empty:
        return out
    for _, row in bronze_df.iterrows():
        if str(row.get("source") or "").upper() != "SEC":
            continue
        cov = str(row.get("coverage") or "").strip().lower()
        if cov not in ("complete", "partial"):
            continue
        ticker = str(row.get("ticker") or "").strip().upper()
        accn = _extract_accn_from_url(row.get("source_url"))
        if ticker and accn:
            out[ticker].add(accn)
    return out


def _lookup_missing_ciks(client: SecClient, missing_tickers: list[str]) -> dict[str, str]:
    payload = client.get_json(COMPANY_TICKERS_URL)
    lookup: dict[str, str] = {}
    for entry in payload.values():
        if not isinstance(entry, Mapping):
            continue
        t = str(entry.get("ticker") or "").strip().upper()
        cik = _pad_cik(entry.get("cik_str"))
        if t and cik:
            lookup[t] = cik
    return {t: lookup[t] for t in missing_tickers if t in lookup}


def run_ingest_sec_filings(
    tickers: Optional[list[str]] = None,
    run_id: Optional[str] = None,
    *,
    client: Optional[SecClient] = None,
    table_paths: Optional[Mapping[str, str]] = None,
    now: Optional[datetime] = None,
) -> pd.DataFrame:
    """Ingest US quarterly and yearly financial results from SEC EDGAR into Bronze and Silver."""
    if settings.MARKET != "US":
        raise ValueError(f"SEC filings ingestion requires MARKET=US (got {settings.MARKET!r})")

    cfg = store.load("ingestion")
    if tickers is None and not cfg.sources.sec_filings.enabled:
        logger.info("SEC filings source disabled in ingestion.json; skipping.")
        return results_frame([])

    universe = store.load("universe")
    raw_targets = tickers if tickers is not None else store.tracked_tickers(universe)
    target_tickers = sorted(set(t.strip().upper() for t in equity_tickers(raw_targets) if t.strip()))
    if not target_tickers:
        logger.info("No US equity tickers to ingest.")
        return results_frame([])

    rid = run_id or new_run_id()
    paths = table_paths or TABLE_PATHS
    ref_now = now or datetime.now(timezone.utc)
    ingested_at = ref_now.isoformat(timespec="seconds")

    cik_by_ticker: dict[str, str] = {}
    for stock in universe.stocks:
        cik = _pad_cik(getattr(stock, "cik", None))
        if cik:
            cik_by_ticker[stock.ticker.upper()] = cik

    missing_cik = [t for t in target_tickers if t not in cik_by_ticker]
    no_data: list[str] = []

    if missing_cik and not settings.SEC_CONTACT_EMAIL:
        logger.warning(
            "Skipping %d stock(s) without cik because SEC_CONTACT_EMAIL is not set: %s",
            len(missing_cik),
            ", ".join(missing_cik),
        )
        no_data.extend(missing_cik)
        missing_cik = []

    owns_client = client is None
    sec = client if client is not None else SecClient()

    with run_state.recording("sec_filings", rid) as rec:
        batch_rows: list[dict[str, Any]] = []
        all_written: list[dict[str, Any]] = []

        def _flush() -> None:
            if not batch_rows:
                return
            upsert_filings_batch(
                shareholding_rows=[],
                result_rows=batch_rows,
                profile_rows=[],
                table_paths=paths,
            )
            all_written.extend(batch_rows)
            batch_rows.clear()

        try:
            if missing_cik:
                try:
                    found = _lookup_missing_ciks(sec, missing_cik)
                    cik_by_ticker.update(found)
                    unresolved = [t for t in missing_cik if t not in found]
                    if unresolved:
                        logger.warning("No SEC CIK found in company_tickers.json for: %s", ", ".join(unresolved))
                        no_data.extend(unresolved)
                except SecCircuitOpen:
                    raise
                except SecError as exc:
                    logger.warning("SEC company_tickers.json lookup failed: %s", exc)
                    no_data.extend(missing_cik)

            by_cik: dict[str, list[str]] = defaultdict(list)
            for ticker in target_tickers:
                cik = cik_by_ticker.get(ticker)
                if cik:
                    by_cik[cik].append(ticker)

            res_bronze = read_delta_table(paths["bronze_financial_results"])
            stored_accns = _stored_accns_by_ticker(res_bronze)
            known_ids = known_filing_ids(res_bronze, now=ref_now, missing_retry_days=MISSING_RETRY_DAYS)

            for idx, (cik, group_tickers) in enumerate(sorted(by_cik.items(), key=lambda kv: kv[1][0]), start=1):
                try:
                    subs = sec.get_json(SUBMISSIONS_URL.format(cik=cik))
                except SecCircuitOpen:
                    raise
                except SecNotFound as exc:
                    logger.info("SEC submissions unavailable for CIK %s (%s); skipping %s.", cik, exc, ", ".join(group_tickers))
                    no_data.extend(group_tickers)
                    continue
                except SecError as exc:
                    logger.warning("SEC submissions failed for CIK %s (%s); skipping %s.", cik, exc, ", ".join(group_tickers))
                    no_data.extend(group_tickers)
                    continue

                sub_tickers = {str(t).strip().upper() for t in (subs.get("tickers") or [])}
                listed: list[str] = []
                for ticker in group_tickers:
                    if ticker not in sub_tickers:
                        logger.warning(
                            "SEC submissions for CIK %s do not list ticker %s; keeping stored rows.",
                            cik,
                            ticker,
                        )
                        continue
                    listed.append(ticker)

                if not listed:
                    continue

                newest = _newest_filing(subs)
                if newest is None:
                    no_data.extend(listed)
                    continue

                newest_accn = _normalize_accn(newest["accn"])
                need_fetch: list[str] = []
                for ticker in listed:
                    missing_fid = make_filing_id("SEC", ticker, newest_accn, "missing", None, None)
                    if newest_accn in stored_accns.get(ticker, ()) or missing_fid in known_ids:
                        continue
                    need_fetch.append(ticker)

                if not need_fetch:
                    continue

                try:
                    facts = sec.get_json(COMPANY_FACTS_URL.format(cik=cik))
                except SecCircuitOpen:
                    raise
                except SecNotFound as exc:
                    logger.info("SEC companyfacts unavailable for CIK %s (%s); skipping %s.", cik, exc, ", ".join(need_fetch))
                    no_data.extend(need_fetch)
                    continue
                except SecError as exc:
                    logger.warning("SEC companyfacts failed for CIK %s (%s); skipping %s.", cik, exc, ", ".join(need_fetch))
                    no_data.extend(need_fetch)
                    continue

                for ticker in need_fetch:
                    parsed = parse_results(facts, ticker, run_id=rid, ingested_at=ingested_at)
                    ticker_rows = parsed.to_dict(orient="records") if not parsed.empty else []
                    has_newest = any(
                        _extract_accn_from_url(r.get("source_url")) == newest_accn
                        for r in ticker_rows
                    )
                    if not has_newest:
                        ticker_rows.append(_missing_result_row(
                            ticker=ticker,
                            filing=newest,
                            cik=cik,
                            run_id=rid,
                            ingested_at=ingested_at,
                        ))
                    if not ticker_rows:
                        no_data.append(ticker)
                    else:
                        batch_rows.extend(ticker_rows)

                if idx % BATCH_SIZE == 0:
                    _flush()
        finally:
            _flush()
            if owns_client:
                sec.close()

        rec.rows = len(all_written)
        rec.no_data = sorted(set(no_data))
        logger.info(
            "SEC filings ingest finished: %d rows written, %d tickers with no new data.",
            len(all_written),
            len(rec.no_data),
        )
        return results_frame(all_written)


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest US quarterly and yearly results from SEC EDGAR")
    parser.add_argument("--tickers", help="Comma-separated list of tickers (e.g. AAPL,MSFT)")
    args = parser.parse_args(argv)
    tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()] if args.tickers else None
    try:
        run_ingest_sec_filings(tickers=tickers)
    except SecCircuitOpen as exc:
        # The run state already says it failed. A non-zero exit would skip the rest of the daily pipeline.
        logger.warning("SEC filings ingest stopped early: %s", exc)


if __name__ == "__main__":
    main(sys.argv[1:])
