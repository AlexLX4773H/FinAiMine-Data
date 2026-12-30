"""US company profiles and ownership snapshots from Yahoo Finance.

Shares one ``Ticker.info`` lookup per stock with ``etl/ingest_fundamentals.py``.
Also provides ``run_yf_batch`` so Yahoo news uses the same 4-thread throttling rule:
on ``YFRateLimitError``, pause all workers for 30 seconds and retry; after the third
throttling in a run, stop remaining tickers and keep what was already loaded.
"""

import datetime
import logging
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, TypeVar

import pandas as pd
import yfinance as yf

from config import settings, store
from config.market_args import require_market
from config.settings import TABLE_PATHS, equity_tickers, new_run_id
from config.spark_config import upsert_delta_table
from etl import run_state
from etl.nse_filings_store import profile_frame

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

T = TypeVar("T")


class ProfileError(RuntimeError):
    """Fundamentals were stored, but the profiles and ownership from the same answers were not."""


DEFAULT_WORKERS = 4
THROTTLE_PAUSE_S = 30.0
MAX_THROTTLES = 3

US_SHAREHOLDING_KEYS = ["ticker", "as_of_date"]
US_SHAREHOLDING_STRING_COLS = ("ticker", "as_of_date", "source", "_run_id", "_ingested_at")
US_SHAREHOLDING_DOUBLE_COLS = ("insiders_pct", "institutions_pct")
US_SHAREHOLDING_COLS = (
    "ticker",
    "as_of_date",
    "insiders_pct",
    "institutions_pct",
    "source",
    "_run_id",
    "_ingested_at",
)
US_PROFILE_KEYS = ["ticker"]


def _fnum(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    return n if math.isfinite(n) else None


def _pos_fnum(value: Any) -> Optional[float]:
    n = _fnum(value)
    return n if n is not None and n > 0 else None


def _clean_text(value: Any) -> Optional[str]:
    if not isinstance(value, str):
        return None
    s = value.strip()
    return s or None


def run_yf_batch(
    tickers: Sequence[str],
    fetch_one: Callable[[str], Optional[T]],
    *,
    max_workers: int = DEFAULT_WORKERS,
    pause_s: float = THROTTLE_PAUSE_S,
    max_throttles: int = MAX_THROTTLES,
    label: str = "Yahoo",
) -> Tuple[Dict[str, T], List[str]]:
    """Run ``fetch_one(ticker)`` across up to ``max_workers`` threads with shared throttling.

    Returns ``(loaded, failed)`` where ``failed`` lists every ticker that raised, returned
    ``None``, or was skipped after ``max_throttles`` rate-limit events.
    """
    unique = [t.upper() for t in dict.fromkeys(tickers)]
    if not unique:
        return {}, []

    cond = threading.Condition()
    throttle_count = 0
    pause_gen = 0
    pausing = False
    stopped = False

    def _wait_if_paused() -> Tuple[bool, int]:
        with cond:
            while pausing and not stopped:
                cond.wait()
            return stopped, pause_gen

    def _handle_throttle(call_gen: int, ticker: str) -> bool:
        """Return True if the caller should retry after the pause, False to give up."""
        nonlocal throttle_count, pause_gen, pausing, stopped
        is_sleeper = False
        with cond:
            if stopped:
                return False
            if call_gen == pause_gen:
                throttle_count += 1
                if throttle_count >= max_throttles:
                    stopped = True
                    pausing = False
                    logger.warning(
                        "%s rate limit hit %d times (on %s); stopping remaining tickers.",
                        label, throttle_count, ticker,
                    )
                    cond.notify_all()
                    return False
                pause_gen += 1
                pausing = True
                is_sleeper = True
                logger.warning(
                    "%s rate limit (%d/%d, on %s); pausing all workers for %.0f s.",
                    label, throttle_count, max_throttles, ticker, pause_s,
                )
        if is_sleeper:
            try:
                time.sleep(pause_s)
            finally:
                with cond:
                    pausing = False
                    cond.notify_all()
        else:
            with cond:
                while pausing and not stopped:
                    cond.wait()
        with cond:
            return not stopped

    rate_limit_exc = yf.exceptions.YFRateLimitError

    def _worker(ticker: str) -> Tuple[str, Optional[T]]:
        while True:
            is_stopped, call_gen = _wait_if_paused()
            if is_stopped:
                return ticker, None
            try:
                return ticker, fetch_one(ticker)
            except rate_limit_exc:
                if not _handle_throttle(call_gen, ticker):
                    return ticker, None
            except Exception as e:
                logger.warning("%s lookup failed for %s: %s", label, ticker, e)
                return ticker, None

    loaded: Dict[str, T] = {}
    failed: List[str] = []
    workers = max(1, min(max_workers, len(unique)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for ticker, result in pool.map(_worker, unique):
            if result is None:
                failed.append(ticker)
            else:
                loaded[ticker] = result
    return loaded, failed


# At least one of these is in every usable answer about a stock.
US_INFO_FIELDS = (
    "sector", "industry", "marketCap", "sharesOutstanding", "impliedSharesOutstanding",
    "totalRevenue", "netIncomeToCommon", "trailingEps", "heldPercentInsiders", "heldPercentInstitutions",
)


def fetch_infos(
    tickers: Sequence[str],
    *,
    max_workers: int = DEFAULT_WORKERS,
) -> Tuple[Dict[str, dict], List[str]]:
    """Fetch Yahoo ``info`` dicts concurrently (4 threads by default).

    An empty dict, one without ``quoteType``, or a stock with nothing beside it is treated as a failed lookup:
    storing it would wipe the details loaded before.
    """

    def _get(ticker: str) -> Optional[dict]:
        info = yf.Ticker(ticker).info
        if not isinstance(info, dict) or not _clean_text(info.get("quoteType")):
            logger.warning("Yahoo returned empty info (no quoteType) for %s; keeping stored rows.", ticker)
            return None
        if info["quoteType"] == "EQUITY" and all(info.get(key) in (None, "") for key in US_INFO_FIELDS):
            logger.warning("Yahoo returned no company details for %s; keeping stored rows.", ticker)
            return None
        return info

    return run_yf_batch(tickers, _get, max_workers=max_workers, label="Yahoo info")


def _us_shareholding_frame(rows: List[Mapping[str, Any]]) -> pd.DataFrame:
    if not rows:
        data: Dict[str, pd.Series] = {}
        for col in US_SHAREHOLDING_COLS:
            data[col] = pd.Series(dtype="float64" if col in US_SHAREHOLDING_DOUBLE_COLS else "string")
        return pd.DataFrame(data)

    df = pd.DataFrame([{c: r.get(c) for c in US_SHAREHOLDING_COLS} for r in rows], columns=list(US_SHAREHOLDING_COLS))
    for col in US_SHAREHOLDING_STRING_COLS:
        df[col] = pd.Series(
            [None if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v) for v in df[col]],
            dtype="string",
        )
    for col in US_SHAREHOLDING_DOUBLE_COLS:
        df[col] = pd.Series([_fnum(v) for v in df[col]], dtype="float64")
    return df


def _build_profile_row(
    ticker: str,
    info: Mapping[str, Any],
    *,
    run_id: str,
    as_of_date: str,
    ingested_at: str,
) -> dict:
    # Prefer impliedSharesOutstanding (captures all share classes, e.g. GOOG 12.29B vs 5.58B).
    issued_shares = _pos_fnum(info.get("impliedSharesOutstanding"))
    if issued_shares is None:
        issued_shares = _pos_fnum(info.get("sharesOutstanding"))
    sector = _clean_text(info.get("sector"))
    industry = _clean_text(info.get("industry"))
    return {
        "ticker": ticker,
        "filing_id": f"yahoo_profile:{ticker}",
        "published_at": None,
        "revision": "1",
        "source": "yahoo",
        "source_url": None,
        "_run_id": run_id,
        "_ingested_at": ingested_at,
        "as_of_date": as_of_date,
        # models/context.py treats a stock without macro as a fund; ETFs intentionally stay null.
        "macro": sector,
        "sector": sector,
        "industry": industry,
        "basic_industry": None,
        "issued_shares": issued_shares,
        "face_value": None,
        "market_cap": _fnum(info.get("marketCap")),
        "book_value": None,
        "roe_pct": None,
        "debt_to_equity": None,
        "dividend_yield_pct": None,
        "trailing_eps": None,
        "trailing_pe": None,
        "price_to_book": None,
    }


def _build_shareholding_row(
    ticker: str,
    info: Mapping[str, Any],
    *,
    run_id: str,
    as_of_date: str,
    ingested_at: str,
) -> Optional[dict]:
    insiders_frac = _fnum(info.get("heldPercentInsiders"))
    institutions_frac = _fnum(info.get("heldPercentInstitutions"))
    if insiders_frac is None and institutions_frac is None:
        return None
    return {
        "ticker": ticker,
        "as_of_date": as_of_date,
        # Stored as reported percentage (e.g. NWSA 1.07844 -> 107.844); never clamp to 100.
        "insiders_pct": insiders_frac * 100.0 if insiders_frac is not None else None,
        "institutions_pct": institutions_frac * 100.0 if institutions_frac is not None else None,
        "source": "yahoo",
        "_run_id": run_id,
        "_ingested_at": ingested_at,
    }


def _require_us() -> None:
    """These tables have another shape for India, so a US run must never reach them."""
    if settings.MARKET != "US":
        raise ValueError(f"US company profiles require MARKET=US (got {settings.MARKET!r})")


def store_profiles(
    infos: Mapping[str, Mapping[str, Any]],
    run_id: str,
    *,
    now: Optional[datetime.datetime] = None,
) -> pd.DataFrame:
    """Write US ``company_profile`` and ``shareholding`` (Bronze and Silver) from fetched Yahoo infos."""
    _require_us()
    if not infos:
        return profile_frame([])

    ref = now if now is not None else datetime.datetime.now(datetime.timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=datetime.timezone.utc)
    as_of_date = ref.astimezone(settings.MARKET_PROFILE.tz).date().isoformat()
    ingested_at = ref.astimezone(datetime.timezone.utc).isoformat()

    prof_rows: List[dict] = []
    sh_rows: List[dict] = []
    for raw_ticker, info in infos.items():
        ticker = raw_ticker.upper()
        prof_rows.append(
            _build_profile_row(ticker, info, run_id=run_id, as_of_date=as_of_date, ingested_at=ingested_at)
        )
        sh_row = _build_shareholding_row(ticker, info, run_id=run_id, as_of_date=as_of_date, ingested_at=ingested_at)
        if sh_row is not None:
            sh_rows.append(sh_row)

    prof_df = profile_frame(prof_rows)
    upsert_delta_table(prof_df, TABLE_PATHS["bronze_company_profile"], key_cols=US_PROFILE_KEYS)
    upsert_delta_table(prof_df, TABLE_PATHS["silver_company_profile"], key_cols=US_PROFILE_KEYS)

    if sh_rows:
        sh_df = _us_shareholding_frame(sh_rows)
        upsert_delta_table(sh_df, TABLE_PATHS["bronze_shareholding"], key_cols=US_SHAREHOLDING_KEYS)
        upsert_delta_table(sh_df, TABLE_PATHS["silver_shareholding"], key_cols=US_SHAREHOLDING_KEYS)

    logger.info(
        "US profile ingest stored %d profile rows and %d ownership rows (as_of=%s).",
        len(prof_rows), len(sh_rows), as_of_date,
    )
    return prof_df


def run_ingest_us_profile(
    tickers: Optional[List[str]] = None,
    run_id: Optional[str] = None,
    *,
    now: Optional[datetime.datetime] = None,
) -> pd.DataFrame:
    _require_us()
    if not store.load("ingestion").sources.fundamentals.enabled:
        logger.info("Fundamentals are switched off in ingestion.json; skipping US profiles.")
        return profile_frame([])
    names = equity_tickers(tickers or store.tracked_tickers())
    rid = run_id or new_run_id()
    logger.info("Starting US profile/ownership ingest for %d tickers.", len(names))
    with run_state.recording("fundamentals", rid) as rec:
        infos, failed = fetch_infos(names)
        df = store_profiles(infos, rid, now=now)
        rec.rows = len(df)
        rec.no_data = sorted(failed)
    return df


if __name__ == "__main__":
    require_market()
    run_ingest_us_profile()
