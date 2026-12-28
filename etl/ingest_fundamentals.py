"""
Bronze fundamentals from yfinance (FMP optional). Missing metrics stay null.
MERGE on (ticker, period, source).
"""

import datetime
import logging
import math
import re
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd
import requests
import yfinance as yf

from config import store
from config.settings import FMP_KEY, TABLE_PATHS, equity_tickers, new_run_id
from config.spark_config import upsert_delta_table
from etl import run_state
from etl.meta import attach_meta

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def _fnum(value):
    if value is None:
        return None
    try:
        n = float(value)
        if not math.isfinite(n):
            return None
        return n
    except (TypeError, ValueError):
        return None


FMP_INCOME_URL = "https://financialmodelingprep.com/stable/income-statement"
TARGET_CURRENCY = "INR"
FX_WINDOW_DAYS = 365
# FX trades ~5 days/week (~260 closes/year); 200 covers ~77% of the year and rejects sparse/broken series.
MIN_FX_DAYS = 200
_CURRENCY_CODE_RE = re.compile(r"^[A-Z]{3}$")
# Uppercase minor-unit codes (e.g. GBX = British pence, ZAC = South African cents, ILA = Israeli agorot).
# Mixed-case codes like "GBp" are already rejected by _CURRENCY_CODE_RE.
_MINOR_UNIT_CODES = frozenset({"GBX", "ZAC", "ILA"})
_NUMERIC_COLS = (
    "revenue", "net_income", "eps", "pe_ratio",
    "market_cap", "debt_to_equity", "pb_ratio", "dividend_yield",
)

# One warning per run when FMP refuses the key (free plans may not cover NSE symbols).
_fmp_warned = False


def _warn_fmp_once(message: str, *args) -> None:
    global _fmp_warned
    if not _fmp_warned:
        logger.warning(message, *args)
        _fmp_warned = True


def _warn_currency_once(warned: Set[str], key: str, message: str, *args) -> None:
    if key not in warned:
        logger.warning(message, *args)
        warned.add(key)


def _is_blank_currency(value) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return isinstance(value, str) and not value.strip()


def _parse_currency_code(value) -> Optional[str]:
    """Return an uppercase 3-letter major currency code, or None for missing/odd/minor-unit values."""
    if not isinstance(value, str):
        return None
    code = value.strip()
    if not _CURRENCY_CODE_RE.match(code) or code in _MINOR_UNIT_CODES:
        return None
    return code


def _parse_period_date(value) -> Optional[datetime.date]:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if len(text) < 10:
        return None
    try:
        return datetime.date.fromisoformat(text[:10])
    except ValueError:
        return None


def fetch_fx_rate_avg(
    currency: str,
    end_date: datetime.date,
    fx_cache: Optional[Dict[Tuple[str, datetime.date], Optional[float]]] = None,
    warned_currencies: Optional[Set[str]] = None,
) -> Optional[float]:
    """Average daily close of <CURRENCY>INR=X over the 12 months ending on end_date.

    Returns None (and warns once per currency) if the pair can't be fetched, is empty,
    has non-finite or non-positive values only, or covers fewer than MIN_FX_DAYS daily closes.
    """
    if currency == TARGET_CURRENCY:
        return 1.0
    cache = fx_cache if fx_cache is not None else {}
    warned = warned_currencies if warned_currencies is not None else set()
    cache_key = (currency, end_date)
    if cache_key in cache:
        return cache[cache_key]

    pair = f"{currency}{TARGET_CURRENCY}=X"
    start_date = end_date - datetime.timedelta(days=FX_WINDOW_DAYS)
    end_exclusive = end_date + datetime.timedelta(days=1)
    rate: Optional[float] = None
    try:
        hist = yf.Ticker(pair).history(start=start_date.isoformat(), end=end_exclusive.isoformat())
        if hist is None or hist.empty or "Close" not in hist.columns:
            _warn_currency_once(
                warned,
                currency,
                "FX rate %s returned no data for %s..%s; storing null for %s fundamentals",
                pair, start_date, end_date, currency,
            )
        else:
            closes = pd.to_numeric(hist["Close"], errors="coerce").dropna()
            closes = closes[closes.map(math.isfinite) & (closes > 0)]
            if len(closes) < MIN_FX_DAYS:
                _warn_currency_once(
                    warned,
                    currency,
                    "FX rate %s has only %d valid daily closes in %s..%s (min %d); "
                    "storing null for %s fundamentals",
                    pair, len(closes), start_date, end_date, MIN_FX_DAYS, currency,
                )
            else:
                mean_rate = float(closes.mean())
                if not math.isfinite(mean_rate) or mean_rate <= 0:
                    _warn_currency_once(
                        warned,
                        currency,
                        "FX rate %s produced invalid average %r for %s..%s; "
                        "storing null for %s fundamentals",
                        pair, mean_rate, start_date, end_date, currency,
                    )
                else:
                    rate = mean_rate
                    logger.info(
                        "FX rate %s: average %.4f INR over %d daily closes (%s..%s)",
                        pair, rate, len(closes), start_date, end_date,
                    )
    except Exception as e:
        _warn_currency_once(
            warned,
            currency,
            "FX rate %s failed for %s..%s (%s); storing null for %s fundamentals",
            pair, start_date, end_date, e, currency,
        )

    cache[cache_key] = rate
    return rate


def fetch_fmp_fundamentals(
    ticker: str,
    api_key: str,
    fx_cache: Optional[Dict[Tuple[str, datetime.date], Optional[float]]] = None,
    warned_currencies: Optional[Set[str]] = None,
) -> List[dict]:
    """FMP income statements (optional; FMP_KEY in .env). Any failure -> [] and yfinance is used.

    The key goes in the request params and is never logged (not even inside an error's URL).
    """
    if not api_key:
        return []
    cache = fx_cache if fx_cache is not None else {}
    warned = warned_currencies if warned_currencies is not None else set()
    try:
        resp = requests.get(
            FMP_INCOME_URL,
            params={"symbol": ticker, "limit": 4, "apikey": api_key},
            timeout=10,
        )
        if resp.status_code != 200:
            _warn_fmp_once("FMP returned HTTP %s for %s; using yfinance instead", resp.status_code, ticker)
            return []
        payload = resp.json()
        if not isinstance(payload, list):
            _warn_fmp_once("FMP rejected the request for %s; using yfinance instead", ticker)
            return []
        results = []
        for item in payload:
            revenue = _fnum(item.get("revenue"))
            net_income = _fnum(item.get("netIncome"))
            eps = _fnum(item.get("eps"))
            raw_ccy = item.get("reportedCurrency")
            if not _is_blank_currency(raw_ccy) and (revenue is not None or net_income is not None or eps is not None):
                reported_ccy = _parse_currency_code(raw_ccy)
                if reported_ccy is None:
                    _warn_currency_once(
                        warned,
                        f"invalid:{raw_ccy!r}",
                        "Unsupported reportedCurrency for %s; storing null revenue, net_income and eps",
                        ticker,
                    )
                    revenue = net_income = eps = None
                elif reported_ccy != TARGET_CURRENCY:
                    end_date = _parse_period_date(item.get("date"))
                    if end_date is None:
                        _warn_currency_once(
                            warned,
                            f"date:{reported_ccy}:{item.get('date')!r}",
                            "Missing or invalid FMP date for %s (%s); storing null revenue, net_income and eps",
                            ticker, reported_ccy,
                        )
                        revenue = net_income = eps = None
                    else:
                        rate = fetch_fx_rate_avg(
                            reported_ccy, end_date, fx_cache=cache, warned_currencies=warned
                        )
                        if rate is None:
                            revenue = net_income = eps = None
                        else:
                            if revenue is not None:
                                revenue *= rate
                            if net_income is not None:
                                net_income *= rate
                            if eps is not None:
                                eps *= rate
            results.append({
                "ticker": ticker.upper(),
                "period": str(item.get("date", "TTM")),
                "revenue": revenue,
                "net_income": net_income,
                "eps": eps,
                "pe_ratio": _fnum(item.get("peRatio")),
                "market_cap": _fnum(item.get("marketCap")),
                "debt_to_equity": None,
                "pb_ratio": None,
                "dividend_yield": None,
            })
        return results
    except Exception as e:
        # Only the exception type: requests errors embed the full URL, including the key.
        logger.warning("FMP fundamentals failed for %s (%s); using yfinance instead", ticker, type(e).__name__)
        return []


def fetch_yfinance_fundamentals(
    ticker: str,
    fx_cache: Optional[Dict[Tuple[str, datetime.date], Optional[float]]] = None,
    warned_currencies: Optional[Set[str]] = None,
    as_of: Optional[datetime.date] = None,
) -> List[dict]:
    cache = fx_cache if fx_cache is not None else {}
    warned = warned_currencies if warned_currencies is not None else set()
    try:
        info = yf.Ticker(ticker).info or {}
        revenue = _fnum(info.get("totalRevenue"))
        net_income = _fnum(info.get("netIncomeToCommon"))
        has_accounts = revenue is not None or net_income is not None
        if has_accounts:
            raw_fin_ccy = info.get("financialCurrency")
            if _is_blank_currency(raw_fin_ccy):
                # yfinance occasionally omits financialCurrency on domestic listings whose quote
                # currency is INR. Only assume accounts are INR when info["currency"] is INR too.
                raw_quote_ccy = info.get("currency")
                if isinstance(raw_quote_ccy, str) and raw_quote_ccy.strip() == TARGET_CURRENCY:
                    accounts_ccy = TARGET_CURRENCY
                else:
                    accounts_ccy = None
                    _warn_currency_once(
                        warned,
                        f"missing:{raw_quote_ccy!r}",
                        "Missing financialCurrency for %s (currency=%r); storing null revenue and net_income",
                        ticker, raw_quote_ccy,
                    )
            else:
                accounts_ccy = _parse_currency_code(raw_fin_ccy)
                if accounts_ccy is None:
                    _warn_currency_once(
                        warned,
                        f"invalid:{raw_fin_ccy!r}",
                        "Unsupported financialCurrency %r for %s; storing null revenue and net_income",
                        raw_fin_ccy, ticker,
                    )

            if accounts_ccy is None:
                revenue = None
                net_income = None
            elif accounts_ccy != TARGET_CURRENCY:
                end_date = as_of or datetime.datetime.now(datetime.timezone.utc).date()
                rate = fetch_fx_rate_avg(
                    accounts_ccy, end_date, fx_cache=cache, warned_currencies=warned
                )
                if rate is None:
                    revenue = None
                    net_income = None
                else:
                    if revenue is not None:
                        revenue *= rate
                    if net_income is not None:
                        net_income *= rate

        others = {
            "eps": _fnum(info.get("trailingEps")),
            "pe_ratio": _fnum(info.get("trailingPE")),
            "market_cap": _fnum(info.get("marketCap")),
            "debt_to_equity": _fnum(info.get("debtToEquity")),
            "pb_ratio": _fnum(info.get("priceToBook")),
            "dividend_yield": _fnum(info.get("dividendYield")),
        }
        if not has_accounts and all(v is None for v in others.values()):
            # An empty answer is a failed lookup: storing it would wipe the figures loaded before.
            logger.warning("yfinance returned no fundamentals for %s; keeping the stored figures", ticker)
            return []
        return [{
            "ticker": ticker.upper(), "period": "TTM", "revenue": revenue, "net_income": net_income, **others,
        }]
    except Exception as e:
        logger.warning("yfinance fundamentals failed for %s: %s", ticker, e)
        return []


def run_ingest_fundamentals(tickers: Optional[List[str]] = None, run_id: Optional[str] = None):
    if not store.load("ingestion").sources.fundamentals.enabled:
        logger.info("Fundamentals are switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    names = equity_tickers(tickers or store.tracked_tickers())
    rid = run_id or new_run_id()
    logger.info("Starting bronze fundamentals ingest for %d tickers.", len(names))
    with run_state.recording("fundamentals", rid) as rec:
        df = _ingest_fundamentals(names, rid)
        rec.rows = len(df)
    return df


def _ingest_fundamentals(names: List[str], rid: str) -> pd.DataFrame:
    all_records = []
    fx_cache: Dict[Tuple[str, datetime.date], Optional[float]] = {}
    warned_currencies: Set[str] = set()
    as_of = datetime.datetime.now(datetime.timezone.utc).date()

    for ticker in names:
        records = (
            fetch_fmp_fundamentals(ticker, FMP_KEY, fx_cache=fx_cache, warned_currencies=warned_currencies)
            if FMP_KEY else []
        )
        source = "fmp" if records else "yfinance"
        if not records:
            records = fetch_yfinance_fundamentals(
                ticker, fx_cache=fx_cache, warned_currencies=warned_currencies, as_of=as_of
            )
        for r in records:
            r["_source_name"] = source
            all_records.append(r)

    if not all_records:
        logger.warning("No fundamentals data fetched.")
        return pd.DataFrame()

    df = pd.DataFrame(all_records)
    for col in _NUMERIC_COLS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    sources = df.pop("_source_name").tolist()
    df = attach_meta(df, source="yfinance", run_id=rid, ingested_at=now_iso)
    df["source"] = sources

    upsert_delta_table(df, TABLE_PATHS["bronze_fundamentals"], key_cols=["ticker", "period", "source"], partition_by=["ticker"])
    logger.info("Bronze fundamentals ingest complete (%d rows).", len(df))
    return df


if __name__ == "__main__":
    run_ingest_fundamentals()
