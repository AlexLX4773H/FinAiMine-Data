"""Ingest quarterly and yearly US financial results from public SEC EDGAR JSON files."""

import argparse
import logging
import math
import re
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Mapping, Optional, Sequence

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

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
COMPANY_FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
COMPANY_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"

# Total revenue under its several names, then sales to customers. The second kind can be only a part of the total.
TOTAL_REVENUE_TAGS = ("Revenues", "RevenuesNetOfInterestExpense", "RegulatedAndUnregulatedOperatingRevenue")
CONTRACT_REVENUE_TAGS = (
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
)
OLD_REVENUE_TAGS = ("SalesRevenueNet",)
RENT_TAG = "OperatingLeaseLeaseIncome"
# A bank's revenue: interest earned less interest paid, plus everything else it earns.
BANK_REVENUE_TAGS = ("InterestIncomeExpenseNet", "NoninterestIncome")
# Synchrony shares much of its interest income with retailers, on a line without a standard tag, so the sum is too high.
BANK_REVENUE_TOO_HIGH = {"SYF"}
# Their total isn't the revenue they report: it counts sales between their own divisions (Hasbro, Republic Services) or
# leaves out a part (Ares). Their sales to customers are the reported revenue.
SALES_ARE_THE_REVENUE = {"ARES", "HAS", "RSG"}
PROFIT_TAG = "NetIncomeLoss"
PROFIT_WITH_MINORITIES_TAG = "ProfitLoss"
MINORITY_PROFIT_TAGS = (
    "NetIncomeLossAttributableToNoncontrollingInterest",
    "NetIncomeLossAttributableToNonredeemableNoncontrollingInterest",
    "NetIncomeLossAttributableToRedeemableNoncontrollingInterest",
)
COMMON_PROFIT_TAG = "NetIncomeLossAvailableToCommonStockholdersBasic"
# This many quarterly and nine-month figures inside a year show that a tag is also used in the quarterly reports.
QUARTERLY_FIGURES = 3
ALLOWED_FORM_RE = re.compile(r"^10-[KQ]T?(?:/A)?$")

QUARTER_DAYS = (80, 100)
NINE_MONTH_DAYS = (260, 285)
YEAR_DAYS = (350, 380)

# Companies that moved under a new holding company: the new SEC number, and the one that has the older reports.
FORMER_CIKS = {"0002115436": "0000034088"}  # ExxonMobil, July 2026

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


Period = tuple[str, date, date]
TagPeriods = dict[Period, dict[str, Any]]


def _period_entry(items: list[dict[str, Any]]) -> dict[str, Any]:
    """One period's figure: the newest filed value, and every value it has had."""
    items = sorted(items, key=lambda it: (it["filed"], it["accn"]))
    latest = items[-1]
    return {
        "val": latest["val"],
        "form": latest["form"],
        "accn": latest["accn"],
        "latest_filed": latest["filed"] or None,
        "published_at": next((it["filed"] for it in items if it["filed"]), None),
        "history": items,
    }


def _collect_tag_periods(us_gaap: Mapping[str, Any], tag: str) -> TagPeriods:
    """Aggregate valid 10-K/10-Q USD entries for one tag keyed by (kind, start, end)."""
    tag_obj = us_gaap.get(tag)
    if not isinstance(tag_obj, Mapping):
        return {}
    units = tag_obj.get("units")
    entries = units.get("USD") if isinstance(units, Mapping) else None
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

    out: TagPeriods = {}
    for key, items in grouped.items():
        if key[0] == "year":
            # A quarterly report can carry one quarter's figure under the dates of the whole year (Comfort Systems, 2026).
            items = [item for item in items if item["form"].startswith("10-K")] or items
        out[key] = _period_entry(items)
    return out


def _known_by(entry: Optional[Mapping[str, Any]], day: str) -> Optional[Mapping[str, Any]]:
    """The newest figure filed on or before ``day``."""
    known = [item for item in entry["history"] if item["filed"] <= day] if entry is not None else []
    return known[-1] if known else None


def _combine(first: TagPeriods, second: TagPeriods, add: Callable[[float, float], float]) -> TagPeriods:
    """Two tags as one figure, for the periods that have both, as known on each filing day."""
    out: TagPeriods = {}
    for key in first.keys() & second.keys():
        items = []
        for item in sorted({(i["filed"], i["accn"], i["form"]) for tag in (first, second) for i in tag[key]["history"]}):
            one, two = _known_by(first[key], item[0]), _known_by(second[key], item[0])
            if one is not None and two is not None:
                items.append({"val": add(one["val"], two["val"]), "filed": item[0], "accn": item[1], "form": item[2]})
        if items:
            out[key] = _period_entry(items)
    return out


def _figures_within(tag: TagPeriods, year: Period) -> int:
    """How many quarterly and nine-month figures a tag has inside a year."""
    return sum(kind != "year" and year[1] <= start and end <= year[2] for kind, start, end in tag)


def _this_and_later_years(year: Period) -> list[Period]:
    """A company with a new SEC number has its first quarterly reports up to two years after its oldest yearly figures."""
    later = (year[2] + timedelta(days=365 * n) for n in (0, 1))
    return [year, *(("year", end - timedelta(days=7), end + timedelta(days=372)) for end in later)]


def _is_stray(tag: TagPeriods, year: Period, others: Sequence[TagPeriods]) -> bool:
    """A yearly "total" below another tag's figure that only the other tag has in the quarterly reports.

    General Mills and BlackRock give a part of the business such a total in a note of the yearly report. A total that is
    really lower than the sales (losses on hedges) also stands in the quarterly reports.
    """
    for other in others:
        if other is tag or year not in other or other[year]["val"] <= tag[year]["val"]:
            continue
        for period in _this_and_later_years(year):
            mine, theirs = _figures_within(tag, period), _figures_within(other, period)
            if max(mine, theirs) >= QUARTERLY_FIGURES:
                if mine < QUARTERLY_FIGURES:
                    return True
                break
    return False


def _revenue_measures(us_gaap: Mapping[str, Any], ticker: str) -> list[TagPeriods]:
    """What can stand for a company's revenue, best first."""
    totals, contracts, old = (
        [_collect_tag_periods(us_gaap, tag) for tag in tags]
        for tags in (TOTAL_REVENUE_TAGS, CONTRACT_REVENUE_TAGS, OLD_REVENUE_TAGS)
    )
    tags = [*totals, *contracts, *old]
    totals = [
        {key: entry for key, entry in tag.items() if key[0] != "year" or not _is_stray(tag, key, tags)}
        for tag in totals
    ]
    bank = _combine(*(_collect_tag_periods(us_gaap, tag) for tag in BANK_REVENUE_TAGS), add=lambda net, other: net + other)
    if ticker in SALES_ARE_THE_REVENUE:
        totals = []
    if ticker in BANK_REVENUE_TOO_HIGH:
        bank = {}
    # A landlord's rents, only where the sales to customers are the smaller part (Camden's fees).
    rents = {
        key: entry for key, entry in _collect_tag_periods(us_gaap, RENT_TAG).items()
        if any(key in tag and tag[key]["val"] < entry["val"] for tag in contracts)
    }
    return [*totals, bank, rents, *contracts, *old]


def _profit_measures(us_gaap: Mapping[str, Any]) -> list[TagPeriods]:
    """What can stand for the profit that belongs to the company's owners, best first."""
    whole = _collect_tag_periods(us_gaap, PROFIT_WITH_MINORITIES_TAG)
    common = _collect_tag_periods(us_gaap, COMMON_PROFIT_TAG)
    minorities = [_collect_tag_periods(us_gaap, tag) for tag in MINORITY_PROFIT_TAGS]
    shared = {key for tag in minorities for key, entry in tag.items() if entry["val"]}
    owners = [_combine(whole, tag, add=lambda profit, minority: profit - minority) for tag in minorities]
    return [
        _collect_tag_periods(us_gaap, PROFIT_TAG),
        *owners,
        {key: entry for key, entry in whole.items() if key not in shared},
        common,
    ]


def _best(measures: Sequence[TagPeriods], key: Period) -> Optional[dict[str, Any]]:
    return next((measure[key] for measure in measures if key in measure), None)


def _fourth_quarter(
    tag_maps: Sequence[Mapping[tuple[str, date, date], Mapping[str, Any]]],
    start: date,
    nine_months_end: date,
    year_end: date,
) -> Optional[dict[str, Any]]:
    """The year less nine months, both as known on the day the year was first filed.

    A company can restate one long before the other, and mixing the two gives a wrong fourth quarter. It can also file
    the year under one revenue tag and the nine months under another (Alphabet). They are the same measure only if the
    second tag has the same amount for the year. That amount must also be the year's best figure: a tag can hold the whole
    revenue in the quarterly reports and a small part of it in the yearly one (Alliant Energy, 2024).
    """
    year_key, nine_key = ("year", start, year_end), ("nine_months", start, nine_months_end)
    first_filings = [tag_map[year_key]["history"][0]["filed"] for tag_map in tag_maps if year_key in tag_map]
    if not first_filings:
        return None
    day = min(first_filings)
    years = [_known_by(tag_map.get(year_key), day) for tag_map in tag_maps]
    nines = [_known_by(tag_map.get(nine_key), day) for tag_map in tag_maps]
    best_amounts = {item["val"] for item in _best(tag_maps, year_key)["history"]}
    for year, nine in zip(years, nines):
        if year is not None and nine is not None and year["val"] in best_amounts:
            return {"val": year["val"] - nine["val"], "filed": day, "accn": year["accn"]}
    for tag_map, nine in zip(tag_maps, nines):
        if nine is None or year_key not in tag_map:
            continue
        amounts = {item["val"] for item in tag_map[year_key]["history"]} & best_amounts
        year = next((y for y in years if y is not None and y["val"] in amounts), None)
        if year is not None:
            return {"val": year["val"] - nine["val"], "filed": day, "accn": year["accn"]}
    return None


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
    fact_sets = facts.get("facts") if isinstance(facts, Mapping) else None
    us_gaap = fact_sets.get("us-gaap") if isinstance(fact_sets, Mapping) else None
    if not isinstance(us_gaap, Mapping):
        return results_frame([])
    cik = _pad_cik(facts.get("cik"))

    revenues, profits = _revenue_measures(us_gaap, clean_ticker), _profit_measures(us_gaap)
    direct_keys = {key for measure in (*revenues, *profits) for key in measure if key[0] in ("quarter", "year")}

    rows: list[dict[str, Any]] = []
    direct_quarters: dict[date, dict[str, Any]] = {}
    year_periods: set[tuple[date, date]] = set()

    for kind, start_d, end_d in sorted(direct_keys):
        rev_entry = _best(revenues, (kind, start_d, end_d))
        prof_entry = _best(profits, (kind, start_d, end_d))
        published_at, source_url, form = _combine_meta(rev_entry, prof_entry, cik)
        row = _make_result_row(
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
        )
        rows.append(row)
        if kind == "quarter":
            other = direct_quarters.get(end_d)
            if other is None or other["coverage"] != "complete":
                direct_quarters[end_d] = row
        elif kind == "year":
            year_periods.add((start_d, end_d))

    # Collect all candidate nine-month end dates per start date.
    nm_by_start: dict[date, set[date]] = defaultdict(set)
    for tag_map in (*revenues, *profits):
        for kind, start_d, end_d in tag_map:
            if kind == "nine_months":
                nm_by_start[start_d].add(end_d)

    for start_d, year_end in sorted(year_periods):
        direct = direct_quarters.get(year_end)
        if direct is not None and direct["coverage"] == "complete":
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

        q4_rev = _fourth_quarter(revenues, start_d, nm_end, year_end)
        q4_prof = _fourth_quarter(profits, start_d, nm_end, year_end)
        # Some companies give the fourth quarter's profit themselves but not its revenue.
        given_rev, given_prof = (direct["revenue"], direct["profit"]) if direct is not None else (None, None)
        used = [part for part, given in ((q4_rev, given_rev), (q4_prof, given_prof)) if part is not None and given is None]
        if not used:
            continue
        if direct is not None:
            rows.remove(direct)
        # Both figures were public only once the later of the two annual filings was.
        last_filing = max(used, key=lambda part: part["filed"])

        rows.append(_make_result_row(
            ticker=clean_ticker,
            period_start=q4_start,
            period_end=year_end,
            period_type="quarter",
            revision="derived",
            published_at=last_filing["filed"] or None,
            source_url=_filing_folder_url(last_filing["accn"], cik),
            revenue=given_rev if given_rev is not None else q4_rev["val"] if q4_rev is not None else None,
            profit=given_prof if given_prof is not None else q4_prof["val"] if q4_prof is not None else None,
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
    """The older reports of a company that has a new SEC number. Without them the newer ones still count."""
    former = FORMER_CIKS.get(cik)
    if former is None:
        return None
    try:
        facts = client.get_json(COMPANY_FACTS_URL.format(cik=former))
    except SecCircuitOpen:
        raise
    except SecError as exc:
        logger.warning("SEC companyfacts of the former CIK %s failed (%s); older results of CIK %s are not updated.", former, exc, cik)
        return None
    return facts if _is_for(facts, former) else None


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
                if names == []:
                    # After a move to a new holding company the old number has no ticker, but it is still the same company.
                    logger.warning("SEC CIK %s has no ticker any more; newer reports of %s may be under a new number.", cik, ", ".join(group_tickers))
                    names = group_tickers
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

                former = _former_facts(sec, cik)
                for ticker in need_fetch:
                    ticker_rows = _one_row_per_period([
                        row for source in (facts, former) if source is not None
                        for row in parse_results(source, ticker, run_id=rid, ingested_at=ingested_at).to_dict(orient="records")
                    ])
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
