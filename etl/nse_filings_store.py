"""Typed schemas, deterministic IDs, merge keys, revision selection, and Bronze-to-Silver normalization for NSE filings."""

import hashlib
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable, Mapping, Optional
from zoneinfo import ZoneInfo

import pandas as pd

from config.settings import TABLE_PATHS
from config.spark_config import read_delta_table, upsert_delta_table

IST = ZoneInfo("Asia/Kolkata")
MISSING_RETRY_DAYS = 30

SHAREHOLDING_KEYS = ["ticker", "quarter_end", "filing_id"]
RESULTS_KEYS = ["ticker", "period_end", "period_type", "consolidated", "filing_id"]
PROFILE_KEYS = ["ticker", "as_of_date", "source"]

SHAREHOLDING_STRING_COLS = (
    "ticker", "filing_id", "published_at", "revision", "source", "source_url",
    "_run_id", "_ingested_at", "quarter_end", "coverage",
)
SHAREHOLDING_DOUBLE_COLS = (
    "promoters_pct", "public_reported_pct", "employee_trusts_pct", "dii_pct",
    "fii_pct", "public_pct", "mutual_funds_pct", "government_pct",
)
SHAREHOLDING_COLS = (
    "ticker", "filing_id", "published_at", "revision", "source", "source_url",
    "_run_id", "_ingested_at", "quarter_end",
    "promoters_pct", "public_reported_pct", "employee_trusts_pct", "dii_pct",
    "fii_pct", "public_pct", "mutual_funds_pct", "government_pct", "coverage",
)

RESULTS_STRING_COLS = (
    "ticker", "filing_id", "published_at", "revision", "source", "source_url",
    "_run_id", "_ingested_at", "period_start", "period_end", "period_type", "coverage",
)
RESULTS_BOOL_COLS = ("consolidated",)
RESULTS_DOUBLE_COLS = (
    "revenue", "other_income", "total_income", "profit", "owners_profit", "basic_eps",
    "equity", "owners_equity", "paid_up_capital", "face_value",
    "current_borrowings", "noncurrent_borrowings", "total_debt",
)
RESULTS_COLS = (
    "ticker", "filing_id", "published_at", "revision", "source", "source_url",
    "_run_id", "_ingested_at", "period_start", "period_end", "period_type", "consolidated",
    "revenue", "other_income", "total_income", "profit", "owners_profit", "basic_eps",
    "equity", "owners_equity", "paid_up_capital", "face_value",
    "current_borrowings", "noncurrent_borrowings", "total_debt", "coverage",
)

PROFILE_STRING_COLS = (
    "ticker", "filing_id", "published_at", "revision", "source", "source_url",
    "_run_id", "_ingested_at", "as_of_date", "macro", "sector", "industry", "basic_industry",
)
PROFILE_DOUBLE_COLS = (
    "issued_shares", "face_value", "market_cap", "book_value",
    "roe_pct", "debt_to_equity", "dividend_yield_pct", "trailing_eps", "trailing_pe", "price_to_book",
)
PROFILE_COLS = (
    "ticker", "filing_id", "published_at", "revision", "source", "source_url",
    "_run_id", "_ingested_at", "as_of_date", "macro", "sector", "industry", "basic_industry",
    "issued_shares", "face_value", "market_cap", "book_value",
    "roe_pct", "debt_to_equity", "dividend_yield_pct", "trailing_eps", "trailing_pe", "price_to_book",
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_nse_date(raw: Any) -> Optional[date]:
    """Parse NSE date strings like '30-Sep-2026', '30-SEP-2026', or '2026-09-30'."""
    if not raw:
        return None
    text = str(raw).strip()
    if not text or text == "-":
        return None
    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(text[:11] if fmt == "%d-%b-%Y" else text[:10], fmt).date()
        except ValueError:
            continue
    return None


def parse_nse_timestamp_utc(raw: Any) -> Optional[str]:
    """Convert NSE Asia/Kolkata local timestamp to UTC ISO string with offset."""
    if not raw:
        return None
    text = str(raw).strip()
    if not text or text == "-":
        return None
    for fmt in (
        "%d-%b-%Y %H:%M:%S",
        "%d-%b-%Y %H:%M",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%d-%b-%Y",
    ):
        try:
            dt = datetime.strptime(text, fmt)
            return dt.replace(tzinfo=IST).astimezone(timezone.utc).isoformat(timespec="seconds")
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=IST)
        return dt.astimezone(timezone.utc).isoformat(timespec="seconds")
    except ValueError:
        return None


def is_quarter_end(d: date) -> bool:
    return (d.month, d.day) in ((3, 31), (6, 30), (9, 30), (12, 31))


def make_filing_id(
    source: str,
    ticker: str,
    period_key: str,
    scope: str,
    published_at: Optional[str],
    url: Optional[str],
    upstream_id: Optional[str] = None,
) -> str:
    """Stable deterministic filing identifier (never random, never uses run_id)."""
    parts = [source, ticker, period_key, scope, published_at or "", url or ""]
    digest = hashlib.sha1("|".join(parts).encode("utf-8")).hexdigest()[:16]
    # NSE can reuse its own ID for a revised filing, so the ID alone doesn't identify a version.
    upstream = str(upstream_id).strip() if upstream_id else ""
    return f"{upstream or source}:{digest}"


def _coerce_float(val: Any) -> Optional[float]:
    if val is None or pd.isna(val):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _typed_frame(
    rows: list[Mapping[str, Any]],
    all_cols: tuple[str, ...],
    string_cols: tuple[str, ...],
    double_cols: tuple[str, ...],
    bool_cols: tuple[str, ...] = (),
) -> pd.DataFrame:
    """Build a DataFrame with explicit nullable STRING/DOUBLE/BOOLEAN dtypes, so an all-null column keeps its type."""
    if not rows:
        data: dict[str, pd.Series] = {}
        for col in all_cols:
            if col in double_cols:
                data[col] = pd.Series(dtype="float64")
            elif col in bool_cols:
                data[col] = pd.Series(dtype="boolean")
            else:
                data[col] = pd.Series(dtype="string")
        return pd.DataFrame(data)

    df = pd.DataFrame([{c: r.get(c) for c in all_cols} for r in rows], columns=list(all_cols))
    for col in string_cols:
        df[col] = pd.Series(
            [None if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v) for v in df[col]],
            dtype="string",  # an all-null object column would be stored without a type
        )
    for col in double_cols:
        df[col] = pd.Series([_coerce_float(v) for v in df[col]], dtype="float64")
    for col in bool_cols:
        df[col] = pd.Series(
            [pd.NA if v is None or pd.isna(v) else bool(v) for v in df[col]],
            dtype="boolean",
        )
    return df


def shareholding_frame(rows: list[Mapping[str, Any]]) -> pd.DataFrame:
    return _typed_frame(rows, SHAREHOLDING_COLS, SHAREHOLDING_STRING_COLS, SHAREHOLDING_DOUBLE_COLS)


def results_frame(rows: list[Mapping[str, Any]]) -> pd.DataFrame:
    return _typed_frame(
        rows, RESULTS_COLS, RESULTS_STRING_COLS, RESULTS_DOUBLE_COLS, RESULTS_BOOL_COLS
    )


def profile_frame(rows: list[Mapping[str, Any]]) -> pd.DataFrame:
    return _typed_frame(rows, PROFILE_COLS, PROFILE_STRING_COLS, PROFILE_DOUBLE_COLS)


def known_filing_ids(
    bronze_df: pd.DataFrame,
    *,
    now: Optional[datetime] = None,
    missing_retry_days: int = MISSING_RETRY_DAYS,
) -> set[str]:
    """Return filing_ids that should NOT be refetched right now.

    Complete/partial filings are kept permanently. Missing or unreadable ones are skipped
    until ``missing_retry_days`` have elapsed since ``_ingested_at``.
    """
    if bronze_df is None or bronze_df.empty or "filing_id" not in bronze_df.columns:
        return set()
    ref = now or datetime.now(timezone.utc)
    cutoff = ref - timedelta(days=missing_retry_days)
    skip: set[str] = set()
    for _, row in bronze_df.iterrows():
        fid = row.get("filing_id")
        if not fid or pd.isna(fid):
            continue
        cov = str(row.get("coverage") or "").strip().lower()
        if cov in ("missing", "invalid"):
            ingested = parse_nse_timestamp_utc(row.get("_ingested_at"))
            if ingested is not None:
                try:
                    dt = datetime.fromisoformat(ingested.replace("Z", "+00:00"))
                    if dt >= cutoff:
                        skip.add(str(fid))
                except ValueError:
                    pass
            continue
        if cov in ("complete", "partial"):
            skip.add(str(fid))
    return skip


def bronze_to_silver_shareholding(bronze_df: pd.DataFrame) -> pd.DataFrame:
    """Exclude invalid/missing rows while keeping complete and useful partial observations."""
    if bronze_df is None or bronze_df.empty:
        return shareholding_frame([])
    valid = bronze_df[bronze_df["coverage"].isin(["complete", "partial"])].copy()
    if valid.empty:
        return shareholding_frame([])
    valid = valid.drop_duplicates(subset=SHAREHOLDING_KEYS, keep="last")
    return shareholding_frame(valid.to_dict(orient="records"))


def bronze_to_silver_results(bronze_df: pd.DataFrame) -> pd.DataFrame:
    """Exclude invalid/missing rows while keeping complete and useful partial observations."""
    if bronze_df is None or bronze_df.empty:
        return results_frame([])
    valid = bronze_df[bronze_df["coverage"].isin(["complete", "partial"])].copy()
    if valid.empty:
        return results_frame([])
    valid = valid.drop_duplicates(subset=RESULTS_KEYS, keep="last")
    return results_frame(valid.to_dict(orient="records"))


def bronze_to_silver_profile(bronze_df: pd.DataFrame) -> pd.DataFrame:
    if bronze_df is None or bronze_df.empty:
        return profile_frame([])
    clean = bronze_df.drop_duplicates(subset=PROFILE_KEYS, keep="last")
    return profile_frame(clean.to_dict(orient="records"))


def latest_revisions(
    df: pd.DataFrame,
    group_cols: Iterable[str],
    *,
    as_of: Optional[str] = None,
) -> pd.DataFrame:
    """Select one latest valid revision per ``group_cols`` (optionally bounded by ``as_of``).

    Ordering: published_at (nulls first), revision, filing_id.
    """
    if df is None or df.empty:
        return pd.DataFrame() if df is None else df.copy()
    work = df.copy()
    if as_of is not None and "published_at" in work.columns:
        work = work[work["published_at"].notna() & (work["published_at"] <= as_of)]
    if work.empty:
        return work
    sort_cols = [c for c in ("published_at", "revision", "filing_id") if c in work.columns]
    if sort_cols:
        work = work.sort_values(sort_cols, na_position="first")
    return work.drop_duplicates(subset=list(group_cols), keep="last").reset_index(drop=True)


def upsert_filings_batch(
    *,
    shareholding_rows: list[Mapping[str, Any]],
    result_rows: list[Mapping[str, Any]],
    profile_rows: list[Mapping[str, Any]],
    table_paths: Optional[Mapping[str, str]] = None,
) -> dict[str, int]:
    """Write Bronze rows first, then convert and upsert valid rows into Silver."""
    paths = table_paths or TABLE_PATHS
    counts = {"bronze_shareholding": 0, "bronze_financial_results": 0, "bronze_company_profile": 0}

    if shareholding_rows:
        df = shareholding_frame(shareholding_rows)
        upsert_delta_table(df, paths["bronze_shareholding"], SHAREHOLDING_KEYS)
        counts["bronze_shareholding"] = len(df)
        silver_df = bronze_to_silver_shareholding(df)
        if not silver_df.empty:
            upsert_delta_table(silver_df, paths["silver_shareholding"], SHAREHOLDING_KEYS)

    if result_rows:
        df = results_frame(result_rows)
        upsert_delta_table(df, paths["bronze_financial_results"], RESULTS_KEYS)
        counts["bronze_financial_results"] = len(df)
        silver_df = bronze_to_silver_results(df)
        if not silver_df.empty:
            upsert_delta_table(silver_df, paths["silver_financial_results"], RESULTS_KEYS)

    if profile_rows:
        df = profile_frame(profile_rows)
        upsert_delta_table(df, paths["bronze_company_profile"], PROFILE_KEYS)
        counts["bronze_company_profile"] = len(df)
        silver_df = bronze_to_silver_profile(df)
        if not silver_df.empty:
            upsert_delta_table(silver_df, paths["silver_company_profile"], PROFILE_KEYS)

    return counts


def rebuild_silver_from_bronze(table_paths: Optional[Mapping[str, str]] = None) -> dict[str, int]:
    """Re-derive Silver filing tables locally from existing Bronze tables."""
    paths = table_paths or TABLE_PATHS
    rebuilt = {"silver_shareholding": 0, "silver_financial_results": 0, "silver_company_profile": 0}

    sh_bronze = read_delta_table(paths["bronze_shareholding"])
    sh_silver = bronze_to_silver_shareholding(sh_bronze)
    if not sh_silver.empty:
        upsert_delta_table(sh_silver, paths["silver_shareholding"], SHAREHOLDING_KEYS)
        rebuilt["silver_shareholding"] = len(sh_silver)

    res_bronze = read_delta_table(paths["bronze_financial_results"])
    res_silver = bronze_to_silver_results(res_bronze)
    if not res_silver.empty:
        upsert_delta_table(res_silver, paths["silver_financial_results"], RESULTS_KEYS)
        rebuilt["silver_financial_results"] = len(res_silver)

    prof_bronze = read_delta_table(paths["bronze_company_profile"])
    prof_silver = bronze_to_silver_profile(prof_bronze)
    if not prof_silver.empty:
        upsert_delta_table(prof_silver, paths["silver_company_profile"], PROFILE_KEYS)
        rebuilt["silver_company_profile"] = len(prof_silver)

    return rebuilt
