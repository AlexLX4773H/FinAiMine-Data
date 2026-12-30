"""Bronze: ingest 5-minute intraday OHLCV bars from yfinance into ``bronze_prices_intraday``.

Loads only the last 60 closed sessions (the market index's dates in ``bronze_prices``) that are neither
FINAL (``_ingested_at`` after ``market.final`` that day) nor already covered by run state
(``state/intraday.json``); a covered session among the last few that has no rows is asked for again. When
nothing is missing, makes zero Yahoo API calls. yfinance hides download errors, so a ticker counts as
covered only when rows came back for it; an entirely empty answer is handled like a rate limit. Outside
India the index is asked for first: if it has rows, Yahoo is answering and those tickers have no data.

If ``bronze_prices`` shows a share split after a ticker's last stored intraday session (or within
its stored window and newer than those rows' ``_ingested_at``), refetches the ticker's full
available window. Deletes partitions older than ``sources.intraday.retention_days``.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import logging
import time
from typing import AbstractSet, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import pandas as pd
import yfinance as yf

from config import settings, store
from config.market_args import require_market
from config.markets import IN, Market
from config.settings import new_run_id
from config.store import KeyRange
from etl import intraday_store, run_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

MAX_SESSIONS = 60  # Yahoo serves 5m bars for the last 60 sessions, but only when asked by period
MAX_SESSIONS_PERIOD = "60d"
MAX_START_AGE_DAYS = 58  # an older start date is refused outright
CALENDAR_SPAN_DAYS = 110  # comfortably holds 60 sessions
MAX_BATCH_TICKERS = 25
PAUSE_SECONDS = 1.0
RECHECK_SESSIONS = 3  # a download can miss one day without an error, so recent gaps are asked for again
RATE_LIMIT_WAITS_S: Tuple[int, ...] = (30, 60, 120)


@dataclass(frozen=True)
class IntradayBatch:
    """One grouped ``yf.download`` call for tickers sharing the same ``[start, end]`` window."""

    start: date
    end: date
    tickers: Tuple[str, ...]
    missing_by_ticker: Mapping[str, frozenset[str]]
    split_refetch: frozenset[str] = frozenset()


class EmptyDownload(Exception):
    """A whole batch came back empty, which is how yfinance shows a refused or failed download."""


def is_rate_limit_error(exc: BaseException) -> bool:
    name = type(exc).__name__.lower()
    if "ratelimit" in name or "toomanyrequests" in name:
        return True
    msg = str(exc).lower()
    return any(tok in msg for tok in ("rate limit", "too many requests", "http 429", "status 429", "429"))


def wanted_sessions(
    nifty_dates: Sequence[date],
    today: date,
    now_utc: datetime,
    *,
    max_sessions: int = MAX_SESSIONS,
    market: Market | None = None,
) -> List[date]:
    """Closed sessions of the market index (``nifty_dates``) among the last ``max_sessions``, ascending."""
    closed = {
        d for d in nifty_dates
        if d <= today and now_utc > intraday_store.session_final_after(d, market)
    }
    return sorted(closed)[-max_sessions:]


def find_split_refetch_tickers(
    tickers: Sequence[str],
    splits_by_ticker: Mapping[str, Sequence[date]],
    stored_ingested: Mapping[str, Mapping[str, datetime]],
    today: date,
    market: Market | None = None,
) -> set[str]:
    """Tickers with sessions from before a split that were fetched on or before the split date.

    Rows fetched ``today`` are left alone, so several runs on the split date refetch only once. The
    next day fetches them one last time, because Yahoo may adjust old bars late.
    """
    tz = (market or settings.MARKET_PROFILE).tz
    refetch: set[str] = set()
    for raw in tickers:
        ticker = raw.upper()
        splits = splits_by_ticker.get(ticker)
        stored = stored_ingested.get(ticker)
        if not splits or not stored:
            continue
        for split_date in splits:
            if any(
                date.fromisoformat(day_iso) < split_date
                and ing_ts.astimezone(tz).date() <= split_date
                and ing_ts.astimezone(tz).date() < today
                for day_iso, ing_ts in stored.items()
            ):
                refetch.add(ticker)
                break
    return refetch


def plan_intraday(
    tickers: Sequence[str],
    wanted: Sequence[date],
    final_map: Mapping[str, AbstractSet[str]],
    state_keys: Mapping[str, KeyRange],
    split_refetch: AbstractSet[str] = frozenset(),
    *,
    incomplete_map: Optional[Mapping[str, AbstractSet[str]]] = None,
    recheck: AbstractSet[str] = frozenset(),
    max_batch: int = MAX_BATCH_TICKERS,
) -> List[IntradayBatch]:
    """Group tickers sharing the same missing window into batches of at most ``max_batch``.

    A session missing from the table is skipped when run state covers it, unless it is in ``recheck``.
    """
    if not wanted or not tickers:
        return []
    wanted_sorted = sorted(set(wanted))
    wanted_iso = [d.isoformat() for d in wanted_sorted]
    wanted_all = frozenset(wanted_iso)

    groups: Dict[Tuple[date, date], List[str]] = {}
    missing_map: Dict[str, frozenset[str]] = {}
    refetch_upper = {t.upper() for t in split_refetch}
    incomplete_src = incomplete_map or {}

    for raw in dict.fromkeys(t.upper() for t in tickers):
        if raw in refetch_upper:
            missing = wanted_all
        else:
            final_t = final_map.get(raw, frozenset())
            incomplete_t = incomplete_src.get(raw, frozenset())
            kr = state_keys.get(raw)
            missing_set = set()
            for d, iso in zip(wanted_sorted, wanted_iso):
                if iso in final_t:
                    continue
                covered = kr is not None and kr.covered_from <= d <= kr.last_date
                if covered and iso not in incomplete_t and iso not in recheck:
                    continue
                missing_set.add(iso)
            if not missing_set:
                continue
            missing = frozenset(missing_set)
        span = (date.fromisoformat(min(missing)), date.fromisoformat(max(missing)))
        groups.setdefault(span, []).append(raw)
        missing_map[raw] = missing

    batches: List[IntradayBatch] = []
    for (start, end), group_tickers in sorted(groups.items()):
        ordered = sorted(group_tickers)
        for i in range(0, len(ordered), max_batch):
            chunk = tuple(ordered[i:i + max_batch])
            batches.append(
                IntradayBatch(
                    start=start,
                    end=end,
                    tickers=chunk,
                    missing_by_ticker={t: missing_map[t] for t in chunk},
                    split_refetch=frozenset(t for t in chunk if t in refetch_upper),
                )
            )
    return batches


def fetch_yfinance_intraday(tickers: Sequence[str], start: date, end: date) -> Optional[pd.DataFrame]:
    """Download 5-minute OHLCV bars from yfinance covering ``[start, end]`` (possibly more)."""
    if (run_state.market_today() - start).days > MAX_START_AGE_DAYS:
        span = {"period": MAX_SESSIONS_PERIOD}
    else:
        span = {"start": start.isoformat(), "end": (end + timedelta(days=1)).isoformat()}
    return yf.download(
        tickers=list(tickers),
        **span,
        interval=f"{intraday_store.INTERVAL_MIN}m",
        group_by="ticker",
        auto_adjust=False,
        threads=True,
        progress=False,
    )


def _is_empty(raw: Optional[pd.DataFrame]) -> bool:
    return raw is None or raw.dropna(how="all").empty


def _merge_key_range(old: Optional[KeyRange], start: date, end: date) -> KeyRange:
    if old is None:
        return KeyRange(covered_from=start, last_date=end)
    return KeyRange(covered_from=min(old.covered_from, start), last_date=max(old.last_date, end))


def _key_after_split_refetch(
    returned: AbstractSet[str],
    stored: Mapping[str, datetime],
    split_date: date,
    old: Optional[KeyRange],
    batch: IntradayBatch,
    wanted: Sequence[date],
) -> Optional[KeyRange]:
    """Covered range after a split refetch, leaving out the sessions that are now lost.

    Lost are old-scale sessions the answer did not replace (they are deleted from the table), and
    ones an earlier refetch lost that are still missing. The next run has to ask for them again.
    """
    def is_lost(day: date) -> bool:
        if day >= split_date or day.isoformat() in returned:
            return False
        ts = stored.get(day.isoformat())
        if ts is None:
            return old is None or not (old.covered_from <= day <= old.last_date)
        return ts.astimezone(settings.MARKET_PROFILE.tz).date() <= split_date

    lost = [day for day in wanted if is_lost(day)]
    if not lost:
        return _merge_key_range(old, batch.start, batch.end)
    after = [d for d in map(date.fromisoformat, returned) if d > max(lost)]
    return KeyRange(covered_from=min(after), last_date=max(after)) if after else None


def _filter_to_missing(
    df: pd.DataFrame,
    batch: IntradayBatch,
    done_map: Optional[Mapping[str, AbstractSet[str]]] = None,
) -> pd.DataFrame:
    if df.empty:
        return df
    done = done_map or {}
    keep = [
        day in batch.missing_by_ticker.get(ticker, frozenset())
        and (ticker in batch.split_refetch or day not in done.get(ticker, frozenset()))
        for ticker, day in zip(df["ticker"], df["session_date"])
    ]
    return df.loc[keep].reset_index(drop=True)


def _index_answers(fetch: Callable[[Sequence[str], date, date], Optional[pd.DataFrame]], market: Market,
                   batch: IntradayBatch) -> bool:
    """Whether Yahoo has rows for the index now. A probe that fails is a no: what was loaded so far must be saved."""
    try:
        return not _is_empty(fetch((market.index_ticker,), batch.start, batch.end))
    except Exception as exc:
        logger.warning("The index check failed too (%s).", type(exc).__name__)
        return False


def run_ingest_intraday(
    tickers: Optional[List[str]] = None,
    run_id: Optional[str] = None,
    *,
    fetcher: Optional[Callable[[Sequence[str], date, date], Optional[pd.DataFrame]]] = None,
    now_fn: Optional[Callable[[], datetime]] = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    pause_s: float = PAUSE_SECONDS,
    rate_limit_waits: Sequence[int] = RATE_LIMIT_WAITS_S,
) -> pd.DataFrame:
    """Ingest missing closed 5-minute sessions and enforce retention."""
    cfg = store.load("ingestion")
    if not cfg.sources.intraday.enabled:
        logger.info("Intraday prices are switched off in ingestion.json; skipping.")
        return pd.DataFrame(columns=intraday_store.COLUMNS)

    now_utc = (now_fn or (lambda: datetime.now(timezone.utc)))()
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        now_utc = now_utc.astimezone(timezone.utc)
    market = settings.MARKET_PROFILE  # as the tables and the config: a job serves one country
    today = now_utc.astimezone(market.tz).date()

    target_tickers = [t.upper() for t in (tickers or store.tracked_tickers())]
    rid = run_id or new_run_id()
    fetch = fetcher or fetch_yfinance_intraday
    state = run_state.load_or_bootstrap("intraday")
    logger.info("Starting bronze intraday ingest (%d tickers).", len(target_tickers))

    with run_state.recording("intraday", rid) as rec:
        oldest = today - timedelta(days=CALENDAR_SPAN_DAYS)
        nifty_dates = intraday_store.read_daily_nifty_dates(since=oldest, until=today)
        wanted = wanted_sessions(nifty_dates, today, now_utc)
        if not wanted:
            logger.info("No closed %s sessions in the last %d days; making zero API calls.",
                        market.index_ticker, CALENDAR_SPAN_DAYS)
            deleted = intraday_store.delete_older_than(today - timedelta(days=cfg.sources.intraday.retention_days))
            if deleted:
                logger.info("Deleted %d intraday partition(s) past retention.", deleted)
            rec.rows = 0
            rec.keys = dict(state.keys)
            return pd.DataFrame(columns=intraday_store.COLUMNS)

        wanted_iso = [d.isoformat() for d in wanted]
        done_map = intraday_store.job_final_sessions(target_tickers, wanted_iso, today=today)
        stored_ingested = intraday_store.stored_session_ingested(target_tickers, wanted_iso)
        incomplete_map = {
            t: frozenset(d for d in dates if d not in done_map.get(t, frozenset()))
            for t, dates in stored_ingested.items()
        }
        splits_by_ticker = intraday_store.read_daily_splits(target_tickers, since=wanted[0])
        refetch = find_split_refetch_tickers(target_tickers, splits_by_ticker, stored_ingested, today)
        if refetch:
            logger.info("Refetching full intraday window for %d split ticker(s): %s",
                        len(refetch), ", ".join(sorted(refetch)))

        recheck = frozenset(d.isoformat() for d in wanted[-RECHECK_SESSIONS:] if d < today)
        batches = plan_intraday(
            target_tickers, wanted, done_map, state.keys, refetch,
            incomplete_map=incomplete_map, recheck=recheck,
        )
        if not batches:
            logger.info("Intraday table already covers all wanted sessions; making zero API calls.")
            deleted = intraday_store.delete_older_than(today - timedelta(days=cfg.sources.intraday.retention_days))
            if deleted:
                logger.info("Deleted %d intraday partition(s) past retention.", deleted)
            rec.rows = 0
            rec.keys = dict(state.keys)
            return pd.DataFrame(columns=intraday_store.COLUMNS)

        new_keys = dict(state.keys)
        frames: List[pd.DataFrame] = []
        no_data: set[str] = set()
        split_replace: Dict[str, date] = {}
        rate_limited = False

        for idx, batch in enumerate(batches):
            if idx > 0 and pause_s > 0:
                sleep_fn(pause_s)
            logger.info("Intraday %s to %s for %d ticker(s) (batch %d/%d).",
                        batch.start, batch.end, len(batch.tickers), idx + 1, len(batches))

            raw = None
            batch_ok = False
            for attempt in range(len(rate_limit_waits) + 1):
                try:
                    raw = fetch(batch.tickers, batch.start, batch.end)
                    if len(batch.tickers) > 1 and _is_empty(raw):
                        # Dead tickers share the oldest window, so stopping here would block everyone else.
                        # India keeps its behaviour: every empty batch counts as a refusal.
                        if market == IN or not _index_answers(fetch, market, batch):
                            raise EmptyDownload("rate limit suspected: no rows for any ticker in the batch")
                        logger.warning("No intraday rows for any of %d ticker(s), though Yahoo is answering: %s",
                                       len(batch.tickers), ", ".join(batch.tickers))
                    batch_ok = True
                    break
                except Exception as exc:
                    if not is_rate_limit_error(exc):
                        logger.error("Intraday download failed for %s to %s: %s", batch.start, batch.end, exc)
                        raise
                    if attempt >= len(rate_limit_waits):
                        logger.warning(
                            "Intraday rate limit persisted after waits %s; saving loaded data and stopping.",
                            list(rate_limit_waits),
                        )
                        rate_limited = True
                        break
                    wait_s = rate_limit_waits[attempt]
                    logger.warning("Intraday rate limited; waiting %ds before retry (%d/%d).",
                                   wait_s, attempt + 1, len(rate_limit_waits))
                    sleep_fn(wait_s)

            if not batch_ok:
                break

            ingested_at = (now_fn or (lambda: datetime.now(timezone.utc)))()
            if ingested_at.tzinfo is None:
                ingested_at = ingested_at.replace(tzinfo=timezone.utc)
            else:
                ingested_at = ingested_at.astimezone(timezone.utc)
            parsed = intraday_store.parse_yf_intraday_frame(
                raw,
                batch.tickers,
                run_id=rid,
                ingested_at=ingested_at.isoformat(),
            )
            filtered = _filter_to_missing(parsed, batch, done_map)
            present = set(filtered["ticker"].tolist()) if not filtered.empty else set()
            for ticker in batch.tickers:
                if ticker in present and ticker in batch.split_refetch:
                    split_replace[ticker] = max(splits_by_ticker[ticker])
                    key = _key_after_split_refetch(
                        set(filtered.loc[filtered["ticker"] == ticker, "session_date"]),
                        stored_ingested.get(ticker, {}), split_replace[ticker], new_keys.get(ticker), batch, wanted,
                    )
                    if key is None:
                        new_keys.pop(ticker, None)
                    else:
                        new_keys[ticker] = key
                elif ticker in present:
                    new_keys[ticker] = _merge_key_range(new_keys.get(ticker), batch.start, batch.end)
                else:
                    no_data.add(ticker)  # asked for again next run: an error looks the same as no trades
            if not filtered.empty:
                frames.append(filtered)

        combined = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=intraday_store.COLUMNS)
        written = 0
        if not combined.empty:
            written = intraday_store.upsert_bars(
                combined, split_replace=split_replace, replace_from=wanted[0]
            )
            logger.info("Upserted %d intraday rows into bronze_prices_intraday.", written)

        rec.rows = written
        rec.keys = new_keys
        rec.no_data = sorted(no_data)

        cutoff = today - timedelta(days=cfg.sources.intraday.retention_days)
        deleted = intraday_store.delete_older_than(cutoff)
        if deleted:
            logger.info("Deleted %d intraday partition(s) older than %s.", deleted, cutoff)
        if rate_limited:
            logger.warning("Intraday ingest stopped early on rate limit (%d rows saved); next run continues.", written)
        else:
            logger.info("Bronze intraday ingest complete (%d rows).", written)
        return combined


if __name__ == "__main__":
    require_market()
    run_ingest_intraday()
