"""
Bronze: ingest NSE/BSE OHLCV from yfinance.
MERGE on (ticker, date, source). Each ticker is fetched from its last loaded date (minus overlap_days); a ticker
with no run state yet gets backfill_years of history (ingestion.json, NEW_PLAN_06).
"""

import csv
import datetime
import io
import math
import logging
import time
from typing import Callable, Dict, List, Optional, Sequence, Tuple

import pandas as pd
import requests
import yfinance as yf

from config import settings, store
from config.market_args import require_market
from config.markets import IN, Market
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import upsert_delta_table
from etl import intraday_store, run_state
from etl.ingest_intraday import (
    EmptyDownload,
    PAUSE_SECONDS,
    RATE_LIMIT_WAITS_S,
    is_rate_limit_error,
)
from etl.meta import attach_meta

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

US_BATCH_SIZE = 50
US_PROBE_PERIOD = "5d"  # long enough to hold a session, whatever the weekend and holidays
_NUMERIC_COLS = ["open", "high", "low", "close", "adj_close", "volume", "dividends", "stock_splits"]
_OHLCV_FIELD_MAP = (
    ("open", "Open"),
    ("high", "High"),
    ("low", "Low"),
    ("close", "Close"),
    ("adj_close", "Adj Close"),
    ("volume", "Volume"),
    ("dividends", "Dividends"),
    ("stock_splits", "Stock Splits"),
)


def _now_utc() -> datetime.datetime:
    """Single patchable UTC clock for daily price finality checks."""
    return datetime.datetime.now(datetime.timezone.utc)


def _to_date_str(value) -> str:
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d")
    return str(value)[:10]


def _nifty_close(day: datetime.date) -> Optional[float]:
    """Use only the exact session and index in the official NSE end-of-day file."""
    url = f"https://archives.nseindia.com/content/indices/ind_close_all_{day:%d%m%Y}.csv"
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        for row in csv.DictReader(io.StringIO(response.content.decode("utf-8-sig"))):
            if (row["Index Name"].strip() == "Nifty 50"
                    and row["Index Date"].strip() == day.strftime("%d-%m-%Y")):
                close = float(row["Closing Index Value"])
                if math.isfinite(close) and close > 0:
                    return close
    except (requests.RequestException, KeyError, ValueError, TypeError, AttributeError, csv.Error) as exc:
        logger.warning("NSE index close unavailable for %s (%s)", day, type(exc).__name__)
    return None


def _parse_yf_prices(raw: Optional[pd.DataFrame], tickers: Sequence[str]) -> pd.DataFrame:
    """Column-wise conversion of a yfinance download frame into normalized Bronze rows."""
    if raw is None or raw.empty:
        return pd.DataFrame()

    parts: List[pd.DataFrame] = []
    multi = isinstance(raw.columns, pd.MultiIndex)

    for ticker in tickers:
        try:
            df_t = raw[ticker] if multi else raw
        except Exception:
            logger.warning("No yfinance columns for %s", ticker)
            continue
        df_t = df_t.dropna(how="all")
        if df_t.empty:
            logger.warning("No data found for %s", ticker)
            continue

        dates_raw = df_t["Date"] if "Date" in df_t.columns else df_t.index
        if isinstance(dates_raw, pd.DatetimeIndex):
            dates = dates_raw.strftime("%Y-%m-%d").to_numpy()
        elif pd.api.types.is_datetime64_any_dtype(dates_raw):
            dates = dates_raw.dt.strftime("%Y-%m-%d").to_numpy()
        else:
            dates = [_to_date_str(v) for v in dates_raw]

        cols = df_t.columns
        close_s = df_t["Close"] if "Close" in cols else None
        if "Adj Close" in cols:
            adj_s = df_t["Adj Close"]
            if close_s is not None:
                adj_vals = adj_s.where(adj_s.notna(), close_s).to_numpy()
            else:
                adj_vals = adj_s.to_numpy()
        else:
            adj_vals = close_s.to_numpy() if close_s is not None else None

        data: Dict[str, object] = {
            "ticker": ticker.upper(),
            "date": dates,
        }
        for out_col, src_col in _OHLCV_FIELD_MAP:
            if out_col == "adj_close":
                data[out_col] = adj_vals
            elif src_col in cols:
                data[out_col] = df_t[src_col].to_numpy()
            else:
                data[out_col] = None
        parts.append(pd.DataFrame(data))

    if not parts:
        return pd.DataFrame()
    df = pd.concat(parts, ignore_index=True)
    for col in _NUMERIC_COLS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df["close_source"] = "yfinance"
    df.loc[df["close"].isna(), "close_source"] = None
    return df


def fetch_yfinance_prices(
    tickers: List[str],
    period: Optional[str] = None,
    start: Optional[datetime.date] = None,
    end: Optional[datetime.date] = None,
    market: Market | None = None,
) -> pd.DataFrame:
    """Daily OHLCV for `period`, or from `start` to `end` (end exclusive, as in yfinance)."""
    if not tickers:
        return pd.DataFrame()

    if start is not None:
        span = {"start": start.isoformat(), "end": end.isoformat()}
    else:
        span = {"period": period or "10y"}
    logger.info("Downloading yfinance OHLCV for %d tickers (%s).", len(tickers),
                ", ".join(f"{k}={v}" for k, v in span.items()))
    resolved_market = market or settings.MARKET_PROFILE
    try:
        raw = yf.download(
            tickers=tickers,
            **span,
            interval="1d",
            group_by="ticker",
            auto_adjust=False,
            actions=True,
            threads=True,
            progress=False,
        )
    except Exception as e:
        if resolved_market != IN:
            raise
        logger.error("yfinance download failed: %s", e)
        return pd.DataFrame()

    df = _parse_yf_prices(raw, tickers)
    if df.empty:
        return df
    if resolved_market != IN:  # the NSE's file has only India's index
        return df
    missing = df.loc[(df["ticker"] == IN.index_ticker) & df["close"].isna()]
    # Bound requests even if a provider outage affects an entire multi-year backfill.
    for idx, row in missing.sort_values("date").tail(5).iterrows():
        close = _nifty_close(datetime.date.fromisoformat(row["date"]))
        if close is not None and row["low"] <= close <= row["high"]:
            df.at[idx, "close"] = close
            df.at[idx, "close_source"] = "nse_indices"
            logger.info("Recovered Nifty 50 close from NSE for %s", row["date"])
    return df


def _order_and_batch(
    tickers: Sequence[str],
    index_ticker: str,
    batch_size: int = US_BATCH_SIZE,
) -> List[List[str]]:
    """Deduplicate tickers (uppercased), place index_ticker first, and split into fixed-size batches."""
    seen: List[str] = []
    seen_upper: set[str] = set()
    for t in tickers:
        tu = t.upper()
        if tu not in seen_upper:
            seen_upper.add(tu)
            seen.append(tu)
    idx_upper = index_ticker.upper()
    if idx_upper in seen_upper:
        seen = [idx_upper] + [t for t in seen if t != idx_upper]
    return [seen[i:i + batch_size] for i in range(0, len(seen), batch_size)]


def _fetch_us_batch(
    batch: List[str],
    *,
    index_ticker: str,
    period: Optional[str],
    window: Optional[run_state.Window],
    sleep_fn: Callable[[float], None],
    rate_limit_waits: Sequence[int],
) -> Tuple[str, pd.DataFrame]:
    """Fetch one US batch, retrying rate-limit errors and empty multi-ticker answers.

    yfinance hides why an answer is empty. If the index has rows, Yahoo is answering and the batch has no data:
    tickers that are gone share the oldest window, so treating them as a refusal would block everyone else.
    """
    for attempt in range(len(rate_limit_waits) + 1):
        try:
            if period:
                df = fetch_yfinance_prices(batch, period=period)
            else:
                df = fetch_yfinance_prices(batch, start=window.start,
                                           end=window.end + datetime.timedelta(days=1))
            if len(batch) > 1 and df.empty and fetch_yfinance_prices([index_ticker], period=US_PROBE_PERIOD).empty:
                raise EmptyDownload("rate limit suspected: no rows for any ticker in the batch")
            return "ok", df
        except Exception as exc:
            if not is_rate_limit_error(exc):
                logger.error("Prices download failed for batch of %d ticker(s): %s", len(batch), exc)
                return "error", pd.DataFrame()
            if attempt >= len(rate_limit_waits):
                return "rate_limited", pd.DataFrame()
            wait_s = rate_limit_waits[attempt]
            logger.warning("Prices rate limited (%s); waiting %ds before retry (%d/%d).",
                           type(exc).__name__, wait_s, attempt + 1, len(rate_limit_waits))
            sleep_fn(wait_s)
    return "rate_limited", pd.DataFrame()


def _drop_unfinished_today(
    df: pd.DataFrame,
    today_is_open: bool,
    today_str: str,
    final_after: datetime.datetime,
    market: Market,
) -> Tuple[pd.DataFrame, set[str]]:
    dropped_tickers: set[str] = set()
    if today_is_open and not df.empty and "date" in df.columns:
        is_today = df["date"].astype(str).str.slice(0, 10) == today_str
        if is_today.any():
            if "ticker" in df.columns:
                dropped_tickers = set(df.loc[is_today, "ticker"].astype(str).str.upper())
            dropped_count = int(is_today.sum())
            df = df.loc[~is_today].reset_index(drop=True)
            logger.info(
                "Dropped %d unfinished row(s) for %s (session not final until after %s).",
                dropped_count,
                today_str,
                final_after.astimezone(market.tz).strftime("%H:%M %Z"),
            )
    return df, dropped_tickers


def _tickers_with_actions(df: pd.DataFrame) -> set[str]:
    """Tickers with a dividend, split or spin-off (Yahoo lists it as a split) in these rows."""
    if df.empty:
        return set()
    dividends = pd.to_numeric(df["dividends"], errors="coerce").fillna(0.0)
    splits = pd.to_numeric(df["stock_splits"], errors="coerce").fillna(0.0)
    return set(df.loc[(dividends != 0.0) | ~splits.isin([0.0, 1.0]), "ticker"].astype(str).str.upper())


def _merge_loaded_ranges(
    target: Dict[str, Tuple[datetime.date, datetime.date]],
    batch_loaded: Dict[str, Tuple[datetime.date, datetime.date]],
) -> None:
    for ticker, (first, last) in batch_loaded.items():
        if ticker in target:
            old_first, old_last = target[ticker]
            target[ticker] = (min(old_first, first), max(old_last, last))
        else:
            target[ticker] = (first, last)


def _run_us_ingest_prices(
    target_tickers: List[str],
    *,
    period: Optional[str],
    backfill: bool,
    rid: str,
    now_utc: datetime.datetime,
    market: Market,
    today: datetime.date,
    today_str: str,
    final_after: datetime.datetime,
    today_is_open: bool,
    cfg,
    state,
    rec: run_state.Recording,
    sleep_fn: Callable[[float], None],
    pause_s: float,
    rate_limit_waits: Sequence[int],
) -> pd.DataFrame:
    """Batched US price ingest: upsert each batch immediately and survive throttling.

    Yahoo rescales a stock's whole history after a dividend, split or spin-off, and a daily run fetches only the
    last days. So a stock with one of those in its window gets its full history again; otherwise the older rows
    would stay on the old scale. It repeats while the event is in the window, which also covers a refused reload.
    """
    all_targets = list(dict.fromkeys(t.upper() for t in target_tickers))
    table_path = TABLE_PATHS["bronze_prices"]
    now_iso = now_utc.isoformat()

    # Build a flat plan of (window_or_None, batch_tickers) for main pass.
    if period:
        main_plan: List[Tuple[Optional[run_state.Window], List[str]]] = [
            (None, b) for b in _order_and_batch(all_targets, market.index_ticker)
        ]
    else:
        windows = run_state.plan_windows(all_targets, state.keys, today, cfg.backfill_years,
                                         cfg.overlap_days, force_backfill=backfill)
        main_plan = []
        for w in windows:
            logger.info("Prices %s to %s for %d ticker(s).", w.start, w.end, len(w.keys))
            for b in _order_and_batch(w.keys, market.index_ticker):
                main_plan.append((w, b))

    frames: List[pd.DataFrame] = []
    loaded: Dict[str, Tuple[datetime.date, datetime.date]] = {}
    succeeded_pairs: List[Tuple[Optional[run_state.Window], str]] = []
    dropped_tickers: set[str] = set()
    rate_limited_tickers: set[str] = set()
    # Map window (or None for period=) -> tickers a batch returned no rows for, though Yahoo was answering.
    missing_by_window: Dict[Optional[run_state.Window], List[str]] = {}
    history_starts = {
        t: min(run_state.wanted_start(today, cfg.backfill_years),
               state.keys[t].covered_from if t in state.keys else today)
        for t in all_targets
    }
    rescaled_tickers: set[str] = set()
    rate_limited = False
    total_rows = 0
    call_idx = 0

    def _consume_batch(
        w: Optional[run_state.Window],
        batch: List[str],
        raw_df: pd.DataFrame,
        collect_missing: bool,
    ) -> None:
        nonlocal total_rows
        raw_present = (
            set(raw_df["ticker"].astype(str).str.upper())
            if (not raw_df.empty and "ticker" in raw_df.columns)
            else set()
        )
        if collect_missing and (raw_present or len(batch) > 1):
            missing = [t for t in batch if t.upper() not in raw_present]
            if missing:
                bucket = missing_by_window.setdefault(w, [])
                for t in missing:
                    if t not in bucket:
                        bucket.append(t)

        if w is not None:
            rescaled_tickers.update(t for t in _tickers_with_actions(raw_df) if w.start > history_starts[t])

        batch_df, batch_dropped = _drop_unfinished_today(
            raw_df, today_is_open, today_str, final_after, market
        )
        dropped_tickers.update(batch_dropped)
        if batch_df.empty:
            return

        batch_loaded = run_state.loaded_ranges(batch_df, "ticker", "date")
        _merge_loaded_ranges(loaded, batch_loaded)
        for ticker in batch_loaded:
            succeeded_pairs.append((w, ticker))

        batch_df = attach_meta(batch_df, source="yfinance", run_id=rid, ingested_at=now_iso)
        logger.info("Upserting %d price rows into %s", len(batch_df), table_path)
        upsert_delta_table(batch_df, table_path, key_cols=["ticker", "date", "source"], partition_by=["ticker"])
        frames.append(batch_df)
        total_rows += len(batch_df)

    # Main pass across all planned batches.
    for plan_idx, (w, batch) in enumerate(main_plan):
        if call_idx > 0 and pause_s > 0:
            sleep_fn(pause_s)
        call_idx += 1
        status, raw_df = _fetch_us_batch(
            batch, index_ticker=market.index_ticker, period=period, window=w,
            sleep_fn=sleep_fn, rate_limit_waits=rate_limit_waits,
        )
        if status == "rate_limited":
            rate_limited = True
            for _, rem_batch in main_plan[plan_idx:]:
                rate_limited_tickers.update(rem_batch)
            for pending in missing_by_window.values():
                rate_limited_tickers.update(pending)
            break
        if status == "ok":
            _consume_batch(w, batch, raw_df, collect_missing=True)

    # Single retry pass for the tickers that got no rows.
    if not rate_limited and missing_by_window:
        retry_plan: List[Tuple[Optional[run_state.Window], List[str]]] = []
        for w, missing in missing_by_window.items():
            for b in _order_and_batch(missing, market.index_ticker):
                retry_plan.append((w, b))
        for r_idx, (w, batch) in enumerate(retry_plan):
            if call_idx > 0 and pause_s > 0:
                sleep_fn(pause_s)
            call_idx += 1
            logger.info("Retrying %d missing ticker(s)%s.", len(batch),
                        f" for {w.start} to {w.end}" if w is not None else "")
            status, raw_df = _fetch_us_batch(
                batch, index_ticker=market.index_ticker, period=period, window=w,
                sleep_fn=sleep_fn, rate_limit_waits=rate_limit_waits,
            )
            if status == "rate_limited":
                rate_limited = True
                for _, rem_batch in retry_plan[r_idx:]:
                    rate_limited_tickers.update(rem_batch)
                break
            if status == "ok":
                _consume_batch(w, batch, raw_df, collect_missing=False)

    if not rate_limited and rescaled_tickers:
        by_start: Dict[datetime.date, List[str]] = {}
        for t in sorted(rescaled_tickers):
            by_start.setdefault(history_starts[t], []).append(t)
        reload_plan = [
            (run_state.Window(start, today, tuple(b)), b)
            for start, tickers in sorted(by_start.items())
            for b in _order_and_batch(tickers, market.index_ticker)
        ]
        for r_idx, (w, batch) in enumerate(reload_plan):
            if pause_s > 0:
                sleep_fn(pause_s)
            logger.info("Loading the full history of %d ticker(s) with a new dividend or split.", len(batch))
            status, raw_df = _fetch_us_batch(
                batch, index_ticker=market.index_ticker, period=None, window=w,
                sleep_fn=sleep_fn, rate_limit_waits=rate_limit_waits,
            )
            if status == "rate_limited":
                rate_limited = True
                for _, rem_batch in reload_plan[r_idx:]:
                    rate_limited_tickers.update(rem_batch)
                break
            if status == "ok":
                _consume_batch(w, batch, raw_df, collect_missing=False)

    if period:
        pw = run_state.period_windows([t for t in all_targets if t in loaded], loaded, today)
        rec.keys, _ = run_state.apply_results(state.keys, pw, loaded)
    else:
        succeeded_windows = [
            run_state.Window(w.start, w.end, (t,))
            for w, t in succeeded_pairs
            if w is not None
        ]
        rec.keys, _ = run_state.apply_results(state.keys, succeeded_windows, loaded)

    rec.no_data = sorted(
        t for t in all_targets
        if t not in loaded and t not in dropped_tickers and t not in rate_limited_tickers
    )
    if rec.no_data:
        logger.warning("No price rows for %d ticker(s): %s", len(rec.no_data), ", ".join(rec.no_data))
    if rate_limited:
        logger.warning(
            "Prices rate limit persisted after waits %s; stopping with %d ticker(s) left for the next run (%d rows saved).",
            list(rate_limit_waits),
            len(rate_limited_tickers),
            total_rows,
        )

    rec.rows = total_rows
    if not frames:
        if dropped_tickers:
            logger.info("Only unfinished rows for %s were returned; nothing written.", today_str)
        else:
            logger.warning("No price data ingested.")
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def run_ingest_prices(
    tickers: Optional[List[str]] = None,
    period: Optional[str] = None,
    run_id: Optional[str] = None,
    backfill: bool = False,
    now_fn: Optional[Callable[[], datetime.datetime]] = None,
    *,
    sleep_fn: Callable[[float], None] = time.sleep,
    pause_s: float = PAUSE_SECONDS,
    rate_limit_waits: Sequence[int] = RATE_LIMIT_WAITS_S,
):
    """Fetch what each ticker still needs. period (e.g. 1mo) overrides the windows; backfill ignores last dates."""
    cfg = store.load("ingestion")
    if not cfg.sources.prices.enabled:
        logger.info("Prices are switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    target_tickers = tickers or store.tracked_tickers()
    rid = run_id or new_run_id()
    now_utc = (now_fn or _now_utc)()
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=datetime.timezone.utc)
    else:
        now_utc = now_utc.astimezone(datetime.timezone.utc)
    market = settings.MARKET_PROFILE  # as the tables and the config: a job serves one country
    today = now_utc.astimezone(market.tz).date()
    today_str = today.isoformat()
    final_after = intraday_store.session_final_after(today, market)
    today_is_open = not (now_utc > final_after)
    state = run_state.load_or_bootstrap("prices")
    logger.info("Starting bronze prices ingest (%d tickers).", len(target_tickers))

    with run_state.recording("prices", rid) as rec:
        if market != IN:
            df = _run_us_ingest_prices(
                target_tickers,
                period=period,
                backfill=backfill,
                rid=rid,
                now_utc=now_utc,
                market=market,
                today=today,
                today_str=today_str,
                final_after=final_after,
                today_is_open=today_is_open,
                cfg=cfg,
                state=state,
                rec=rec,
                sleep_fn=sleep_fn,
                pause_s=pause_s,
                rate_limit_waits=rate_limit_waits,
            )
            logger.info("Bronze prices ingest complete.")
            return df

        if period:
            df = fetch_yfinance_prices(target_tickers, period=period)
        else:
            windows = run_state.plan_windows(target_tickers, state.keys, today, cfg.backfill_years,
                                             cfg.overlap_days, force_backfill=backfill)
            frames = []
            for w in windows:
                logger.info("Prices %s to %s for %d ticker(s).", w.start, w.end, len(w.keys))
                frames.append(fetch_yfinance_prices(list(w.keys), start=w.start,
                                                    end=w.end + datetime.timedelta(days=1)))
            frames = [f for f in frames if not f.empty]
            df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        df, dropped_tickers = _drop_unfinished_today(df, today_is_open, today_str, final_after, market)

        loaded = run_state.loaded_ranges(df, "ticker", "date")
        if period:
            windows = run_state.period_windows(target_tickers, loaded, today)
        rec.keys, rec.no_data = run_state.apply_results(state.keys, windows, loaded)
        if dropped_tickers:
            rec.no_data = [t for t in rec.no_data if t not in dropped_tickers]
        if rec.no_data:
            logger.warning("No price rows for %d ticker(s): %s", len(rec.no_data), ", ".join(rec.no_data))
        if df.empty:
            if dropped_tickers:
                logger.info("Only unfinished rows for %s were returned; nothing written.", today_str)
            else:
                logger.warning("No price data ingested.")
            rec.rows = 0
            return df

        now_iso = now_utc.isoformat()
        df = attach_meta(df, source="yfinance", run_id=rid, ingested_at=now_iso)
        table_path = TABLE_PATHS["bronze_prices"]
        logger.info("Upserting %d price rows into %s", len(df), table_path)
        upsert_delta_table(df, table_path, key_cols=["ticker", "date", "source"], partition_by=["ticker"])
        rec.rows = len(df)
    logger.info("Bronze prices ingest complete.")
    return df


if __name__ == "__main__":
    require_market()
    run_ingest_prices()
