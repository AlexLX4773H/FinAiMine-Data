"""Ingest quarterly and yearly US financial results from public SEC EDGAR JSON files."""

import argparse
import logging
import sys
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Mapping, Optional

import pandas as pd

from config import settings, store
from config.market_args import require_market
from config.settings import TABLE_PATHS, equity_tickers, new_run_id
from config.spark_config import read_delta_table, upsert_delta_table
from etl import run_state
from etl.nse_filings_store import (
    RESULTS_KEYS,
    bronze_to_silver_results,
    known_filing_ids,
    make_filing_id,
    results_frame,
    upsert_filings_batch,
    utc_now_iso,
)
from etl.sec_client import SecCircuitOpen, SecClient, SecError, SecNotFound
from etl.sec_facts import ALLOWED_FORM_RE, PeriodResult, period_results

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
COMPANY_FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
COMPANY_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"

# Companies that moved under a new holding company: the new SEC number, and the one that has the older reports.
FORMER_CIKS = {"0002115436": "0000034088"}  # ExxonMobil, July 2026
# Old numbers that lost their ticker in such a move while the new number isn't known yet.
CIKS_WITHOUT_TICKER = {"0000096021": "SYY"}  # Sysco, December 2026

MISSING_RETRY_DAYS = 7
BATCH_SIZE = 10


def _pad_cik(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text.isdigit() or len(text) > 10:
        return None
    return text.zfill(10)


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


def _result_row(result: PeriodResult, ticker: str, cik: Optional[str], run_id: str, ingested_at: str) -> dict[str, Any]:
    figures = [figure for figure in (result.revenue, result.profit) if figure is not None]
    derived = any(figure.derived for figure in figures)
    days = [figure.published_at for figure in figures if figure.published_at]
    latest = max((figure.source for figure in figures), key=lambda source: (source.filed, source.accn))
    return _make_result_row(
        ticker=ticker,
        period_start=result.start,
        period_end=result.end,
        period_type=result.kind,
        revision="derived" if derived else latest.form,
        # A calculated figure was public only once both annual figures were.
        published_at=(max if derived else min)(days) if days else None,
        source_url=_filing_folder_url(latest.accn, cik),
        revenue=result.revenue.val if result.revenue is not None else None,
        profit=result.profit.val if result.profit is not None else None,
        run_id=run_id,
        ingested_at=ingested_at,
    )


def parse_results(
    facts: Mapping[str, Any],
    ticker: str,
    *,
    run_id: str = "",
    ingested_at: Optional[str] = None,
) -> pd.DataFrame:
    """Parse SEC ``companyfacts`` JSON into typed quarterly and yearly result rows."""
    clean_ticker = ticker.strip().upper()
    stamp = ingested_at or utc_now_iso()
    fact_sets = facts.get("facts") if isinstance(facts, Mapping) else None
    us_gaap = fact_sets.get("us-gaap") if isinstance(fact_sets, Mapping) else None
    if not isinstance(us_gaap, Mapping):
        return results_frame([])
    cik = _pad_cik(facts.get("cik"))
    results = period_results(us_gaap, clean_ticker)
    return results_frame(_one_row_per_period([_result_row(result, clean_ticker, cik, run_id, stamp) for result in results]))


def _one_row_per_period(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Filings sometimes give one period two start dates; keep the fuller row, then the larger revenue, then the later start."""
    best: dict[str, dict[str, Any]] = {}
    for row in rows:
        other = best.get(row["filing_id"])
        if other is None:
            best[row["filing_id"]] = row
            continue
        kept = max(other, row, key=lambda r: (r["coverage"] == "complete", r["revenue"] or 0, r["period_start"]))
        published = [r["published_at"] for r in (other, row) if r["published_at"]]
        best[row["filing_id"]] = {**kept, "published_at": min(published) if published else None}
    return list(best.values())


def _newest_filing(subs: Mapping[str, Any]) -> Optional[dict[str, str]]:
    filings = subs.get("filings")
    recent = filings.get("recent") if isinstance(filings, Mapping) else None
    if not isinstance(recent, Mapping):
        return None
    forms, accns, filing_dates, report_dates = (
        column if isinstance(column := recent.get(name), list) else []
        for name in ("form", "accessionNumber", "filingDate", "reportDate")
    )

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


def _first_published(bronze_df: pd.DataFrame) -> dict[str, str]:
    """filing_id -> the earliest known publication date of each stored SEC result."""
    if bronze_df is None or bronze_df.empty:
        return {}
    known = bronze_df[(bronze_df["source"] == "SEC") & bronze_df["published_at"].notna()]
    return {str(fid): str(day) for fid, day in known.groupby("filing_id")["published_at"].min().items()}


def _repair_silver(bronze_df: pd.DataFrame, paths: Mapping[str, str]) -> int:
    """Copy to Silver what an interrupted run wrote to Bronze only. Those filings are not downloaded again."""
    if bronze_df is None or bronze_df.empty:
        return 0
    wanted = bronze_to_silver_results(bronze_df[bronze_df["source"] == "SEC"])
    if wanted.empty:
        return 0
    marks = [*RESULTS_KEYS, "_ingested_at"]
    silver = read_delta_table(paths["silver_financial_results"])
    have = set() if silver.empty else set(silver[marks].astype(str).itertuples(index=False, name=None))
    behind = [mark not in have for mark in wanted[marks].astype(str).itertuples(index=False, name=None)]
    if not any(behind):
        return 0
    upsert_delta_table(wanted[behind], paths["silver_financial_results"], RESULTS_KEYS)
    logger.warning("Restored %d result row(s) in Silver that an earlier run left in Bronze only.", sum(behind))
    return sum(behind)


def _is_for(payload: Mapping[str, Any], cik: str) -> bool:
    """Whether an SEC answer is about the company that was asked for."""
    return _pad_cik(payload.get("cik")) == cik


def _former_facts(client: SecClient, cik: str) -> Optional[dict[str, Any]]:
    """The older reports of a company that has a new SEC number.

    Without them the company fails for this run and is asked for again: once its rows are stored, it is only read again
    after its next report.
    """
    former = FORMER_CIKS.get(cik)
    if former is None:
        return None
    facts = client.get_json(COMPANY_FACTS_URL.format(cik=former))
    if _is_for(facts, former) and isinstance(facts.get("facts"), Mapping) and facts["facts"].get("us-gaap"):
        return facts
    raise SecError(f"companyfacts of its former CIK {former} are unusable")


def _with_older_rows(rows: list[dict[str, Any]], older: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The company's own rows, and from its former number the periods and figures they lack."""
    out = {row["filing_id"]: row for row in rows}
    for old in older:
        row = out.get(old["filing_id"])
        if row is None:
            out[old["filing_id"]] = old
            continue
        days = [day for day in (row["published_at"], old["published_at"]) if not pd.isna(day)]
        # Never one figure of each: a restated period keeps the newer report alone.
        kept = old if row["coverage"] != "complete" and old["coverage"] == "complete" else row
        out[old["filing_id"]] = {**kept, "published_at": min(days) if days else None}
    return list(out.values())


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
            _repair_silver(res_bronze, paths)
            first_published = _first_published(res_bronze)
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

                if not _is_for(subs, cik):
                    logger.warning("SEC submissions for CIK %s are about another company; skipping %s.", cik, ", ".join(group_tickers))
                    no_data.extend(group_tickers)
                    continue

                names = subs.get("tickers")
                if names == [] and cik in CIKS_WITHOUT_TICKER:
                    logger.warning("SEC CIK %s has no ticker any more; newer reports of %s may be under a new number.", cik, CIKS_WITHOUT_TICKER[cik])
                    names = [CIKS_WITHOUT_TICKER[cik]]
                sub_tickers = {str(t).strip().upper() for t in names} if isinstance(names, list) else set()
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
                    former = _former_facts(sec, cik)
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

                if not _is_for(facts, cik):
                    logger.warning("SEC companyfacts for CIK %s are about another company; skipping %s.", cik, ", ".join(need_fetch))
                    no_data.extend(need_fetch)
                    continue
                if not isinstance(facts.get("facts"), Mapping):
                    logger.warning("SEC companyfacts for CIK %s are unreadable; skipping %s.", cik, ", ".join(need_fetch))
                    no_data.extend(need_fetch)
                    continue

                for ticker in need_fetch:
                    ticker_rows, older_rows = (
                        parse_results(source or {}, ticker, run_id=rid, ingested_at=ingested_at).to_dict(orient="records")
                        for source in (facts, former)
                    )
                    if former is not None and not older_rows:
                        logger.warning("No results in the companyfacts of the former number of CIK %s; skipping %s.", cik, ticker)
                        no_data.append(ticker)
                        continue
                    ticker_rows = _with_older_rows(ticker_rows, older_rows)
                    for row in ticker_rows:
                        # A company with a new SEC number lists old quarters under a new, later filing date.
                        known_day = first_published.get(row["filing_id"])
                        if known_day and (pd.isna(row["published_at"]) or known_day < row["published_at"]):
                            row["published_at"] = known_day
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
    args = parser.parse_args(require_market(argv))
    tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()] if args.tickers else None
    try:
        run_ingest_sec_filings(tickers=tickers)
    except SecCircuitOpen as exc:
        # The run state already says it failed. A non-zero exit would skip the rest of the daily pipeline.
        logger.warning("SEC filings ingest stopped early: %s", exc)


if __name__ == "__main__":
    main(sys.argv[1:])
