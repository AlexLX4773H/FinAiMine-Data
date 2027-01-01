"""Bronze annual financial statements from Yahoo Finance (up to 4–5 years per stock).

Stores only the lines needed by Piotroski F-score and the Magic Formula, in the currency
they were reported in (``currency``). MERGE on ``(ticker, period_end)``.

A stock is asked again when it was never asked, was last asked over 7 days ago, or had a
split on or after its last asked date. Empty or failed answers never overwrite stored figures.
"""

import argparse
import datetime
import logging
import math
import re
import sys
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import pandas as pd
import yfinance as yf

from config import settings, store
from config.market_args import require_market
from config.spark_config import read_delta_table, upsert_delta_table
from config.store import KeyRange
from etl import run_state
from etl.us_profile import DEFAULT_WORKERS, run_yf_batch

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

ANNUAL_SOURCE = "annual_statements"
ANNUAL_KEYS = ["ticker", "period_end"]
REASK_AFTER_DAYS = 7
MAX_WORKERS = DEFAULT_WORKERS  # 4

_TIMESERIES_URL = "https://query2.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{symbol}"
_TIMESERIES_ANCHORS = ("annualNetIncome", "annualTotalAssets", "annualOperatingRevenue", "annualTotalRevenue")
_TIMESERIES_START = 1483142400  # 2016-12-31T00:00:00Z
_CURRENCY_CODE_RE = re.compile(r"^[A-Z]{3}$")
_MINOR_UNIT_CODES = frozenset({"GBX", "ZAC", "ILA"})
_CONFLICT = "__CONFLICT__"

_INCOME_LINES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("net_income", ("Net Income",)),
    ("total_revenue", ("Total Revenue", "Operating Revenue")),
    ("gross_profit", ("Gross Profit",)),
    ("ebit", ("EBIT",)),
)
_BALANCE_LINES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("total_assets", ("Total Assets",)),
    ("long_term_debt", ("Long Term Debt And Capital Lease Obligation", "Long Term Debt")),
    ("total_debt", ("Total Debt",)),
    ("current_assets", ("Current Assets",)),
    ("current_liabilities", ("Current Liabilities",)),
    ("current_debt", ("Current Debt And Capital Lease Obligation", "Current Debt")),
    ("cash_and_st_investments", ("Cash Cash Equivalents And Short Term Investments", "Cash And Cash Equivalents")),
    ("net_ppe", ("Net PPE",)),
    ("minority_interest", ("Minority Interest",)),
    ("shares", ("Ordinary Shares Number",)),
)
_CASHFLOW_LINES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("operating_cash_flow", ("Operating Cash Flow", "Cash Flow From Continuing Operating Activities")),
)

ANNUAL_STRING_COLS = ("ticker", "period_end", "currency", "source", "_run_id", "_ingested_at")
ANNUAL_DOUBLE_COLS = tuple(
    name for name, _ in (*_INCOME_LINES, *_BALANCE_LINES, *_CASHFLOW_LINES)
)
ANNUAL_COLS = (
    "ticker",
    "period_end",
    "currency",
    *ANNUAL_DOUBLE_COLS,
    "source",
    "_run_id",
    "_ingested_at",
)


def _fnum(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    return n if math.isfinite(n) else None


def _parse_currency_code(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    code = value.strip()
    if not _CURRENCY_CODE_RE.match(code) or code in _MINOR_UNIT_CODES:
        return None
    return code


def _is_blank_currency(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return isinstance(value, str) and not value.strip()


def _col_period_end(col: Any) -> Optional[str]:
    try:
        ts = pd.Timestamp(col)
    except (TypeError, ValueError):
        return None
    if pd.isna(ts):
        return None
    return ts.strftime("%Y-%m-%d")


def _index_statement(df: Any) -> Dict[str, Dict[str, float]]:
    """Map period_end ISO string -> {line_name: finite float} for one yfinance statement frame."""
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return {}
    by_period: Dict[str, Dict[str, float]] = {}
    for col in df.columns:
        pe = _col_period_end(col)
        if pe is None:
            continue
        series = df[col]
        if isinstance(series, pd.DataFrame):
            series = series.iloc[:, 0]
        values = by_period.setdefault(pe, {})
        for label, raw in series.items():
            num = _fnum(raw)
            if num is not None:
                values[str(label).strip()] = num
    return by_period


def _pick(values: Mapping[str, float], candidates: Tuple[str, ...]) -> Optional[float]:
    for name in candidates:
        if name in values:
            return values[name]
    return None


def _fetch_statement_currencies(ticker_obj: Any, symbol: str) -> Dict[str, str]:
    """Return {period_end: currency_code | _CONFLICT} from Yahoo's fundamentals-timeseries API.

    Info's ``financialCurrency`` can disagree with the actual statement rows (for example, a company
    whose quote summary is in USD while Yahoo's annual statement rows are reported in INR).
    """
    data = getattr(ticker_obj, "_data", None)
    get_raw = getattr(data, "get_raw_json", None) if data is not None else None
    if get_raw is None:
        return {}

    end_ts = int(datetime.datetime.now(datetime.timezone.utc).timestamp()) + 86400
    url = _TIMESERIES_URL.format(symbol=symbol)
    params = {
        "type": ",".join(_TIMESERIES_ANCHORS),
        "period1": _TIMESERIES_START,
        "period2": end_ts,
    }
    try:
        payload = get_raw(url, params=params)
    except yf.exceptions.YFRateLimitError:
        raise
    except Exception as exc:
        logger.debug("Timeseries currency lookup unavailable for %s: %s", symbol, exc)
        return {}

    if not isinstance(payload, dict):
        return {}
    results = (payload.get("timeseries") or {}).get("result") or []
    seen: Dict[str, set[str]] = {}
    for item in results:
        if not isinstance(item, dict):
            continue
        meta_types = (item.get("meta") or {}).get("type") or []
        if not meta_types:
            continue
        metric = meta_types[0]
        for entry in item.get(metric) or []:
            if not isinstance(entry, dict):
                continue
            pe = str(entry.get("asOfDate") or "").strip()[:10]
            if len(pe) != 10:
                continue
            code = _parse_currency_code(entry.get("currencyCode"))
            if code is not None:
                seen.setdefault(pe, set()).add(code)

    resolved: Dict[str, str] = {}
    for pe, codes in seen.items():
        if len(codes) == 1:
            resolved[pe] = next(iter(codes))
        elif len(codes) > 1:
            logger.warning(
                "Conflicting statement currencies %s for %s period %s; storing null currency.",
                sorted(codes), symbol, pe,
            )
            resolved[pe] = _CONFLICT
    return resolved


def _fallback_currency(ticker_obj: Any, symbol: str, *, is_us: bool) -> Optional[str]:
    info = getattr(ticker_obj, "info", None) or {}
    if not isinstance(info, dict):
        return None
    raw_fin = info.get("financialCurrency")
    raw_quote = info.get("currency")
    if _is_blank_currency(raw_fin):
        if not is_us and isinstance(raw_quote, str) and raw_quote.strip() == settings.CURRENCY:
            return settings.CURRENCY
        return None
    code = _parse_currency_code(raw_fin)
    if code is None:
        logger.warning("Unsupported financialCurrency %r for %s; storing null currency.", raw_fin, symbol)
    return code


def extract_annual_statements(
    ticker: str,
    ticker_obj: Any,
    *,
    run_id: str,
    ingested_at: str,
    is_us: Optional[bool] = None,
) -> List[dict]:
    """Extract normalized annual statement rows from a yfinance Ticker-like object."""
    symbol = ticker.upper()
    us_market = (settings.MARKET == "US") if is_us is None else is_us

    inc_by_pe = _index_statement(ticker_obj.income_stmt)
    bal_by_pe = _index_statement(ticker_obj.balance_sheet)
    cf_by_pe = _index_statement(ticker_obj.cashflow)

    periods = sorted(set(inc_by_pe) | set(bal_by_pe) | set(cf_by_pe))
    if not periods:
        return []

    raw_rows: List[dict] = []
    for pe in periods:
        inc = inc_by_pe.get(pe, {})
        bal = bal_by_pe.get(pe, {})
        cf = cf_by_pe.get(pe, {})
        row: dict[str, Any] = {
            "ticker": symbol,
            "period_end": pe,
            "currency": None,
            "source": "yfinance",
            "_run_id": run_id,
            "_ingested_at": ingested_at,
        }
        for col, candidates in _INCOME_LINES:
            row[col] = _pick(inc, candidates)
        for col, candidates in _BALANCE_LINES:
            row[col] = _pick(bal, candidates)
        for col, candidates in _CASHFLOW_LINES:
            row[col] = _pick(cf, candidates)
        # Drop mostly-empty years that carry neither net income nor total assets.
        if row["net_income"] is None and row["total_assets"] is None:
            continue
        raw_rows.append(row)

    if not raw_rows:
        return []

    ts_ccys = _fetch_statement_currencies(ticker_obj, symbol)
    needs_fallback = any(row["period_end"] not in ts_ccys for row in raw_rows)
    fallback_ccy = _fallback_currency(ticker_obj, symbol, is_us=us_market) if needs_fallback else None
    for row in raw_rows:
        ts_code = ts_ccys.get(row["period_end"])
        if ts_code == _CONFLICT:
            row["currency"] = None
        elif ts_code is not None:
            row["currency"] = ts_code
        else:
            row["currency"] = fallback_ccy

    return raw_rows


def annual_frame(rows: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Build a DataFrame with explicit nullable STRING/DOUBLE dtypes matching the DDL."""
    if not rows:
        return pd.DataFrame({
            col: pd.Series(dtype="float64" if col in ANNUAL_DOUBLE_COLS else "string")
            for col in ANNUAL_COLS
        })

    df = pd.DataFrame(
        [{col: row.get(col) for col in ANNUAL_COLS} for row in rows],
        columns=list(ANNUAL_COLS),
    )
    for col in ANNUAL_STRING_COLS:
        df[col] = pd.Series(
            [None if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v) for v in df[col]],
            dtype="string",
        )
    for col in ANNUAL_DOUBLE_COLS:
        df[col] = pd.Series([_fnum(v) for v in df[col]], dtype="float64")
    return df


def _latest_split_dates(prices_df: Optional[pd.DataFrame]) -> Dict[str, datetime.date]:
    if prices_df is None or prices_df.empty:
        return {}
    required = {"ticker", "date", "stock_splits"}
    if not required.issubset(prices_df.columns):
        return {}
    splits = pd.to_numeric(prices_df["stock_splits"], errors="coerce")
    is_split = splits.map(lambda v: math.isfinite(v) if pd.notna(v) else False) & (splits != 0.0) & (splits != 1.0)
    if not is_split.any():
        return {}
    sub = prices_df.loc[is_split, ["ticker", "date"]].copy()
    sub["ticker"] = sub["ticker"].astype(str).str.upper().str.strip()
    sub["dt"] = pd.to_datetime(sub["date"], errors="coerce").dt.date
    sub = sub.dropna(subset=["dt"])
    if sub.empty:
        return {}
    return sub.groupby("ticker")["dt"].max().to_dict()


def tickers_due(
    tickers: Sequence[str],
    state_keys: Mapping[str, KeyRange],
    latest_splits: Mapping[str, datetime.date],
    today: datetime.date,
) -> List[str]:
    """Return equity tickers needing a refresh (never asked, over 7 days old, or split since)."""
    due: List[str] = []
    for raw in settings.equity_tickers(tickers):
        ticker = raw.upper().strip()
        if not ticker or ticker in due:
            continue
        kr = state_keys.get(ticker)
        if kr is None:
            due.append(ticker)
            continue
        if (today - kr.last_date).days > REASK_AFTER_DAYS:
            due.append(ticker)
            continue
        split_dt = latest_splits.get(ticker)
        if split_dt is not None and split_dt >= kr.last_date:
            due.append(ticker)
    return due


def run_ingest_annual_statements(
    tickers: Optional[List[str]] = None,
    run_id: Optional[str] = None,
    *,
    now: Optional[datetime.datetime] = None,
) -> pd.DataFrame:
    if not store.load("ingestion").sources.fundamentals.enabled:
        logger.info("Fundamentals are switched off in ingestion.json; skipping annual statements.")
        return annual_frame([])

    ref = now if now is not None else datetime.datetime.now(datetime.timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=datetime.timezone.utc)
    today = ref.astimezone(settings.MARKET_PROFILE.tz).date()
    ingested_at = ref.astimezone(datetime.timezone.utc).isoformat(timespec="seconds")
    rid = run_id or settings.new_run_id()

    names = settings.equity_tickers(tickers or store.tracked_tickers())
    prior_state = run_state.load_or_bootstrap(ANNUAL_SOURCE)

    with run_state.recording(ANNUAL_SOURCE, rid) as rec:
        prices = read_delta_table(
            settings.TABLE_PATHS["bronze_prices"],
            columns=["ticker", "date", "stock_splits"],
        )
        splits = _latest_split_dates(prices)
        due = tickers_due(names, prior_state.keys, splits, today)
        logger.info(
            "Annual statements ingest: %d of %d equity ticker(s) due (7-day cache / split check).",
            len(due), len(names),
        )
        if not due:
            rec.rows = 0
            rec.keys = dict(prior_state.keys)
            return annual_frame([])

        def _fetch(symbol: str) -> Optional[List[dict]]:
            rows = extract_annual_statements(
                symbol,
                yf.Ticker(symbol),
                run_id=rid,
                ingested_at=ingested_at,
                is_us=settings.MARKET == "US",
            )
            return rows or None

        loaded, failed = run_yf_batch(
            due,
            _fetch,
            max_workers=MAX_WORKERS,
            label="Yahoo annual statements",
        )

        all_rows = [row for rows in loaded.values() for row in rows]
        df = annual_frame(all_rows)
        if not df.empty:
            upsert_delta_table(df, settings.TABLE_PATHS["bronze_annual_statements"], ANNUAL_KEYS)

        new_keys = dict(prior_state.keys)
        for ticker in loaded:
            old = new_keys.get(ticker)
            covered = old.covered_from if old is not None else today
            new_keys[ticker] = KeyRange(covered_from=covered, last_date=today)

        rec.rows = len(df)
        rec.keys = new_keys
        rec.no_data = sorted(failed)
        logger.info(
            "Annual statements ingest complete: %d row(s) for %d ticker(s); %d failed/empty.",
            len(df), len(loaded), len(failed),
        )
        return df


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest annual financial statements from Yahoo Finance")
    parser.parse_args(require_market(argv))
    run_ingest_annual_statements()


if __name__ == "__main__":
    main(sys.argv[1:])
