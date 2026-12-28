"""AMFI scheme search, Direct/Regular sibling pairing, and cached NAV retrieval."""

from collections import defaultdict, deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import json
import logging
import math
from pathlib import Path
import re
import threading
import time
from typing import Deque, Optional

import httpx
import pandas as pd

from etl.intraday_store import format_iso_utc, parse_iso_utc
from jobrunner.platform.fund_calculator_schemas import (
    CalculatorNavItem,
    CalculatorNavPoint,
    CalculatorNavResponse,
    CalculatorScheme,
    CalculatorSearchResponse,
    NavSource,
    OptionKind,
    PlanKind,
)
from jobrunner.platform.fund_nav_store import TABLE_KEY as CACHE_TABLE_KEY, read_scheme_nav, upsert_scheme_nav
from jobrunner.platform.funds import fund_series
from jobrunner.platform.universe import Universe
from jobrunner.platform.warehouse import TABLES, Warehouse

logger = logging.getLogger(__name__)

MFAPI_URL_TEMPLATE = "https://api.mfapi.in/mf/{code}"
MAX_CODES = 2
MAX_CODE_LEN = 10
MAX_RANGE_YEARS = 40
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_ROWS_PER_SCHEME = 20_000
CONNECT_TIMEOUT_S = 3.0
READ_TIMEOUT_S = 10.0
DEADLINE_S = 15.0
MAX_RETRIES = 1
MAX_CONCURRENT_FETCHES = 2
CACHE_TTL_S = 24 * 3600.0
FAILURE_BACKOFF_S = 10 * 60.0
ACCOUNT_RATE_LIMIT = 10  # uncached upstream fetches per minute per account
ACCOUNT_RATE_WINDOW_S = 60.0
COVERAGE_SLACK_DAYS = 7

_CODE_RE = re.compile(r"^\d{1,10}$")
_WORD_RE = re.compile(r"[a-z0-9]+")
_DIRECT_RE = re.compile(r"\bdirect\b", re.IGNORECASE)
_REGULAR_RE = re.compile(r"\bregular\b", re.IGNORECASE)
_GROWTH_RE = re.compile(r"\bgrowth\b", re.IGNORECASE)
_IDCW_RE = re.compile(r"\b(?:idcw|dividend|div)\b", re.IGNORECASE)
_PLAN_WORD_RE = re.compile(r"\b(?:direct|regular|plan)\b", re.IGNORECASE)
_NOISE_TOKENS = frozenset({"plan", "direct", "regular", "option"})


class CalculatorError(Exception):
    """Base error mapped to an HTTP status by the routes module."""


class CalculatorBadRequest(CalculatorError):
    pass


class CalculatorUnknownScheme(CalculatorError):
    pass


class CalculatorRateLimited(CalculatorError):
    def __init__(self, message: str, retry_after_s: int) -> None:
        super().__init__(message)
        self.retry_after_s = max(1, int(retry_after_s))


def _text(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    return str(value).strip()


def _detect_plan(name: str) -> PlanKind:
    has_direct = bool(_DIRECT_RE.search(name))
    has_regular = bool(_REGULAR_RE.search(name))
    if has_direct and not has_regular:
        return "direct"
    if has_regular and not has_direct:
        return "regular"
    return "unknown"


def _classify_option_text(text: str) -> OptionKind:
    has_growth = bool(_GROWTH_RE.search(text))
    has_idcw = bool(_IDCW_RE.search(text))
    if has_growth and not has_idcw:
        return "growth"
    if has_idcw and not has_growth:
        return "idcw"
    return "unknown"


def _detect_option(name: str) -> OptionKind:
    has_growth = bool(_GROWTH_RE.search(name))
    has_idcw = bool(_IDCW_RE.search(name))
    if has_growth and not has_idcw:
        return "growth"
    if has_idcw and not has_growth:
        return "idcw"
    if not has_growth and not has_idcw:
        return "unknown"

    # Both kinds appear: check text after the last plan word or last " - " separator,
    # preferring the furthest-right unambiguous tail.
    candidates: list[tuple[int, str]] = []
    plan_matches = list(_PLAN_WORD_RE.finditer(name))
    if plan_matches:
        m = plan_matches[-1]
        candidates.append((m.end(), name[m.end():]))
    sep_idx = name.rfind(" - ")
    if sep_idx != -1:
        candidates.append((sep_idx + 3, name[sep_idx + 3:]))
    for _, tail in sorted(candidates, key=lambda item: item[0], reverse=True):
        opt = _classify_option_text(tail)
        if opt != "unknown":
            return opt
    return "unknown"


def _sibling_key(name: str, option: OptionKind) -> Optional[tuple[str, ...]]:
    """Normalised identity preserving index, maturity year, series, fund type, and option variants."""
    if option == "unknown":
        return None
    raw_tokens = _WORD_RE.findall(name.casefold())
    kept: list[str] = []
    for tok in raw_tokens:
        if tok in _NOISE_TOKENS:
            continue
        if tok in ("dividend", "div"):
            tok = "idcw"
        elif tok == "reinv":
            tok = "reinvestment"
        kept.append(tok)
    if not kept:
        return None
    return (option, *kept)


@dataclass(frozen=True)
class _SchemeIndex:
    by_code: dict[str, CalculatorScheme]
    ordered: tuple[CalculatorScheme, ...]
    search_tokens: dict[str, frozenset[str]]


def _build_scheme_index(frame: pd.DataFrame) -> _SchemeIndex:
    if frame.empty or "code" not in frame.columns or "name" not in frame.columns:
        return _SchemeIndex(by_code={}, ordered=(), search_tokens={})

    raw_by_code: dict[str, tuple[str, str, Optional[str], PlanKind, OptionKind]] = {}
    has_source = "source" in frame.columns
    has_kind = "kind" in frame.columns
    has_isin = "isin" in frame.columns

    for row in frame.to_dict("records"):
        if has_source and _text(row.get("source")).lower() != "amfi":
            continue
        if has_kind and _text(row.get("kind")).upper() != "MUTUALFUND":
            continue
        code = _text(row.get("code"))
        name = _text(row.get("name"))
        if not code or not _CODE_RE.fullmatch(code) or not name:
            continue
        if code in raw_by_code:
            continue
        isin_raw = _text(row.get("isin")).upper() if has_isin else ""
        isin = isin_raw or None
        plan = _detect_plan(name)
        option = _detect_option(name)
        raw_by_code[code] = (code, name, isin, plan, option)

    # Group by sibling identity and pair only unambiguous Direct/Regular matches with distinct ISINs.
    groups: dict[tuple[str, ...], dict[str, list[tuple[str, str, Optional[str]]]]] = defaultdict(
        lambda: {"direct": [], "regular": []}
    )
    key_of: dict[str, Optional[tuple[str, ...]]] = {}
    for code, (_, name, isin, plan, option) in raw_by_code.items():
        if plan in ("direct", "regular"):
            key = _sibling_key(name, option)
            key_of[code] = key
            if key is not None:
                groups[key][plan].append((code, name, isin))
        else:
            key_of[code] = None

    by_code: dict[str, CalculatorScheme] = {}
    search_tokens: dict[str, frozenset[str]] = {}
    for code, (_, name, isin, plan, option) in raw_by_code.items():
        sibling_code: Optional[str] = None
        sibling_name: Optional[str] = None
        key = key_of[code]
        if key is not None and plan in ("direct", "regular"):
            other_plan = "regular" if plan == "direct" else "direct"
            same_list = groups[key][plan]
            other_list = groups[key][other_plan]
            if len(same_list) == 1 and len(other_list) == 1:
                cand_code, cand_name, cand_isin = other_list[0]
                if not (isin and cand_isin and isin == cand_isin):
                    sibling_code = cand_code
                    sibling_name = cand_name
        scheme = CalculatorScheme(
            code=code,
            name=name,
            isin=isin,
            plan=plan,
            option=option,
            sibling_code=sibling_code,
            sibling_name=sibling_name,
        )
        by_code[code] = scheme
        search_tokens[code] = frozenset(_WORD_RE.findall(name.casefold()))

    ordered = tuple(sorted(by_code.values(), key=lambda s: (s.name.casefold(), s.code)))
    return _SchemeIndex(by_code=by_code, ordered=ordered, search_tokens=search_tokens)


def load_scheme_index(wh: Warehouse) -> _SchemeIndex:
    return wh.derived(("bronze_instruments",), "calculator_schemes", _build_scheme_index)


def search_schemes(
    wh: Warehouse,
    uni: Optional[Universe],
    q: str,
    limit: int = 20,
) -> CalculatorSearchResponse:
    query = q.strip()
    if len(query) < 2 or len(query) > 80:
        raise CalculatorBadRequest("Search query must be between 2 and 80 characters.")
    if limit < 1 or limit > 30:
        raise CalculatorBadRequest("Limit must be between 1 and 30.")

    index = load_scheme_index(wh)
    tracked = set(uni.fund_codes) if uni is not None else set()
    q_fold = query.casefold()
    q_tokens = _WORD_RE.findall(q_fold)
    if not q_tokens:
        return CalculatorSearchResponse(schemes=[])

    ranked: list[tuple[tuple[int, int, int, str, str], CalculatorScheme]] = []
    for scheme in index.ordered:
        name_fold = scheme.name.casefold()
        tokens = index.search_tokens[scheme.code]
        if scheme.code == query:
            tier = 0
        elif name_fold == q_fold:
            tier = 1
        elif scheme.code.startswith(query) or name_fold.startswith(q_fold):
            tier = 2
        elif all(
            tok in tokens or tok in name_fold or tok in scheme.code
            for tok in q_tokens
        ):
            tier = 3
        else:
            continue
        is_exact_code = 0 if scheme.code == query else 1
        is_tracked = 0 if scheme.code in tracked else 1
        # Most people look for the growth option of the direct plan, so those come first among equals.
        usual_first = (scheme.option != "growth", scheme.plan != "direct")
        ranked.append(((is_exact_code, is_tracked, tier, *usual_first, len(scheme.name), name_fold, scheme.code), scheme))

    ranked.sort(key=lambda item: item[0])
    return CalculatorSearchResponse(schemes=[scheme for _, scheme in ranked[:limit]])


def _parse_iso_date(text: str, field_name: str) -> date:
    cleaned = text.strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", cleaned):
        raise CalculatorBadRequest(f"{field_name} must be a YYYY-MM-DD date.")
    try:
        return date.fromisoformat(cleaned)
    except ValueError:
        raise CalculatorBadRequest(f"{field_name} is not a valid calendar date.") from None


def _parse_mfapi_date(raw: object) -> Optional[date]:
    if raw is None:
        return None
    text = str(raw).strip()
    if re.fullmatch(r"\d{2}-\d{2}-\d{4}", text):
        dd, mm, yyyy = text.split("-")
        try:
            return date(int(yyyy), int(mm), int(dd))
        except ValueError:
            return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        try:
            return date.fromisoformat(text)
        except ValueError:
            return None
    return None


def _parse_mfapi_payload(
    raw_bytes: bytes,
    expected_code: str,
    today: date,
) -> tuple[list[tuple[str, float]], Optional[str]]:
    if len(raw_bytes) > MAX_RESPONSE_BYTES:
        raise ValueError("Provider response exceeded size limit.")
    payload = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("Provider returned an unexpected format.")
    meta = payload.get("meta")
    if isinstance(meta, dict) and meta.get("scheme_code") is not None:
        returned_code = str(meta["scheme_code"]).strip()
        if returned_code and returned_code != expected_code:
            raise ValueError("Provider returned a different scheme code.")
    rows = payload.get("data")
    if not isinstance(rows, list):
        raise ValueError("Provider returned no NAV list.")
    if len(rows) > MAX_ROWS_PER_SCHEME:
        raise ValueError("Provider response exceeded row limit.")

    by_date: dict[str, float] = {}
    conflicted: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        day = _parse_mfapi_date(row.get("date"))
        if day is None or day > today:
            continue
        try:
            nav = float(row.get("nav"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if not math.isfinite(nav) or nav <= 0:
            continue
        iso = day.isoformat()
        if iso in conflicted:
            continue
        existing = by_date.get(iso)
        if existing is None:
            by_date[iso] = nav
        elif abs(existing - nav) > 1e-9:
            del by_date[iso]
            conflicted.add(iso)

    points = sorted(by_date.items(), key=lambda item: item[0])
    warning = None
    if conflicted:
        warning = f"Dropped {len(conflicted)} date(s) with conflicting NAV entries from the provider."
    return points, warning


class _AccountRateLimiter:
    """Sliding-window limit of uncached upstream fetches per account per minute."""

    def __init__(
        self,
        max_requests: int = ACCOUNT_RATE_LIMIT,
        window_s: float = ACCOUNT_RATE_WINDOW_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._max = max_requests
        self._window = window_s
        self._clock = clock
        self._lock = threading.Lock()
        self._hits: dict[str, Deque[float]] = {}

    def check_and_record(self, account_id: str) -> Optional[int]:
        """Consume one slot; return Retry-After seconds if rate-limited, else None."""
        now = self._clock()
        key = account_id or "anonymous"
        with self._lock:
            q = self._hits.get(key)
            if q is None:
                q = deque()
                self._hits[key] = q
            cutoff = now - self._window
            while q and q[0] <= cutoff:
                q.popleft()
            if len(q) >= self._max:
                retry_after = max(1, math.ceil(self._window - (now - q[0])))
                return retry_after
            q.append(now)
            return None


def _filter_points(
    points: list[tuple[str, float]] | tuple[tuple[str, float], ...],
    start_iso: str,
    end_iso: str,
) -> list[CalculatorNavPoint]:
    return [
        CalculatorNavPoint(date=day, nav=nav)
        for day, nav in points
        if start_iso <= day <= end_iso
    ]


def _fmt_plain_date(iso: str) -> str:
    d = date.fromisoformat(iso[:10])
    return f"{d.day} {d.strftime('%b %Y')}"


def _no_nav_in_window_message(
    start_iso: str,
    end_iso: str,
    first_nav_date: Optional[str],
    last_nav_date: Optional[str],
) -> str:
    base = f"This fund has no NAV between {_fmt_plain_date(start_iso)} and {_fmt_plain_date(end_iso)}."
    if last_nav_date is not None and last_nav_date < start_iso:
        return f"{base} Its last NAV is {_fmt_plain_date(last_nav_date)}."
    if first_nav_date is not None and first_nav_date > end_iso:
        return f"{base} Its first NAV is {_fmt_plain_date(first_nav_date)}."
    if last_nav_date is not None:
        return f"{base} Its last NAV is {_fmt_plain_date(last_nav_date)}."
    return base


def _nav_item_for_points(
    *,
    scheme: CalculatorScheme,
    first_nav_date: Optional[str],
    last_nav_date: Optional[str],
    fetched_at: Optional[str],
    source: NavSource,
    points: list[tuple[str, float]] | tuple[tuple[str, float], ...],
    start_iso: str,
    end_iso: str,
    message: Optional[str] = None,
) -> CalculatorNavItem:
    filtered = _filter_points(points, start_iso, end_iso)
    if not filtered:
        no_data_msg = _no_nav_in_window_message(start_iso, end_iso, first_nav_date, last_nav_date)
        return CalculatorNavItem(
            scheme=scheme,
            first_nav_date=first_nav_date,
            last_nav_date=last_nav_date,
            fetched_at=fetched_at,
            status="unavailable",
            source=source,
            nav=[],
            message=f"{no_data_msg} {message}" if message else no_data_msg,
        )
    return CalculatorNavItem(
        scheme=scheme,
        first_nav_date=first_nav_date,
        last_nav_date=last_nav_date,
        fetched_at=fetched_at,
        status="ok",
        source=source,
        nav=filtered,
        message=message,
    )


def _covers_range(first_iso: Optional[str], last_iso: Optional[str], start: date, end: date) -> bool:
    if first_iso is None or last_iso is None:
        return False
    first_d = date.fromisoformat(first_iso)
    last_d = date.fromisoformat(last_iso)
    return (
        first_d <= start + timedelta(days=COVERAGE_SLACK_DAYS)
        and last_d >= end - timedelta(days=COVERAGE_SLACK_DAYS)
    )


def _is_fresh(fetched_at: Optional[str], now_utc: datetime) -> bool:
    ts = parse_iso_utc(fetched_at)
    if ts is None:
        return False
    return (now_utc - ts).total_seconds() < CACHE_TTL_S


class FundCalculatorService:
    """Coordinates NAV lookup across warehouse, Delta cache, and api.mfapi.in."""

    def __init__(
        self,
        *,
        transport: Optional[httpx.BaseTransport] = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        cache_path: Optional[Path] = None,
        rate_limit: int = ACCOUNT_RATE_LIMIT,
    ) -> None:
        self._transport = transport
        self._clock = clock
        self._wall_clock = wall_clock
        self._cache_path_override = cache_path
        self._fetch_semaphore = threading.BoundedSemaphore(MAX_CONCURRENT_FETCHES)
        self._scheme_locks_guard = threading.Lock()
        self._scheme_locks: dict[str, threading.Lock] = {}
        self._failure_until: dict[str, float] = {}
        self._failure_guard = threading.Lock()
        self._rate_limiter = _AccountRateLimiter(max_requests=rate_limit, clock=clock)

    def _scheme_lock(self, code: str) -> threading.Lock:
        with self._scheme_locks_guard:
            lock = self._scheme_locks.get(code)
            if lock is None:
                lock = threading.Lock()
                self._scheme_locks[code] = lock
            return lock

    def _cache_path(self, wh: Warehouse) -> Path:
        if self._cache_path_override is not None:
            return self._cache_path_override
        return wh.root / TABLES[CACHE_TABLE_KEY]

    def _in_backoff(self, code: str) -> bool:
        now = self._clock()
        with self._failure_guard:
            until = self._failure_until.get(code)
            if until is None:
                return False
            if now >= until:
                self._failure_until.pop(code, None)
                return False
            return True

    def _mark_failed(self, code: str) -> None:
        with self._failure_guard:
            self._failure_until[code] = self._clock() + FAILURE_BACKOFF_S

    def _clear_failed(self, code: str) -> None:
        with self._failure_guard:
            self._failure_until.pop(code, None)

    def _fetch_mfapi(self, code: str, today: date) -> tuple[list[tuple[str, float]], Optional[str]]:
        if not _CODE_RE.fullmatch(code):
            raise ValueError("Invalid scheme code.")
        url = MFAPI_URL_TEMPLATE.format(code=code)
        deadline = self._clock() + DEADLINE_S
        timeout = httpx.Timeout(connect=CONNECT_TIMEOUT_S, read=READ_TIMEOUT_S, write=5.0, pool=5.0)

        last_err: Optional[Exception] = None
        for attempt in range(MAX_RETRIES + 1):
            if self._clock() >= deadline:
                raise TimeoutError("Provider request exceeded total deadline.")
            try:
                with httpx.Client(
                    timeout=timeout,
                    follow_redirects=False,
                    transport=self._transport,
                ) as client:
                    with client.stream("GET", url, headers={"Accept": "application/json"}) as resp:
                        if 300 <= resp.status_code < 400:
                            raise ValueError("Provider redirect was rejected.")
                        if resp.status_code >= 500:
                            raise httpx.HTTPStatusError(
                                f"Provider returned {resp.status_code}",
                                request=resp.request,
                                response=resp,
                            )
                        if resp.status_code != 200:
                            raise ValueError(f"Provider returned status {resp.status_code}.")
                        chunks: list[bytes] = []
                        total = 0
                        for chunk in resp.iter_bytes():
                            total += len(chunk)
                            if total > MAX_RESPONSE_BYTES:
                                raise ValueError("Provider response exceeded size limit.")
                            chunks.append(chunk)
                        raw = b"".join(chunks)
                return _parse_mfapi_payload(raw, code, today)
            except (httpx.TimeoutException, httpx.TransportError, httpx.HTTPStatusError) as exc:
                last_err = exc
                if attempt < MAX_RETRIES and self._clock() < deadline:
                    time.sleep(0.2)
                    continue
                break
        assert last_err is not None
        raise last_err

    def _warehouse_points(self, wh: Warehouse, code: str) -> list[tuple[str, float]]:
        series = fund_series(wh, code)
        if series.empty:
            return []
        points: list[tuple[str, float]] = []
        for day, raw_nav in series.items():
            if raw_nav is None or pd.isna(raw_nav):
                continue
            val = float(raw_nav)
            if math.isfinite(val) and val > 0:
                points.append((day.isoformat(), val))
        return points

    def _resolve_scheme_nav(
        self,
        wh: Warehouse,
        uni: Optional[Universe],
        scheme: CalculatorScheme,
        start: date,
        end: date,
        today: date,
        account_id: str,
    ) -> CalculatorNavItem:
        start_iso = start.isoformat()
        end_iso = end.isoformat()
        tracked = uni is not None and scheme.code in uni.fund_codes

        # 1. Tracked warehouse history when it covers the requested window.
        wh_points: list[tuple[str, float]] = []
        if tracked:
            wh_points = self._warehouse_points(wh, scheme.code)
            if wh_points:
                wh_first, wh_last = wh_points[0][0], wh_points[-1][0]
                if _covers_range(wh_first, wh_last, start, end):
                    return _nav_item_for_points(
                        scheme=scheme,
                        first_nav_date=wh_first,
                        last_nav_date=wh_last,
                        fetched_at=None,
                        source="warehouse",
                        points=wh_points,
                        start_iso=start_iso,
                        end_iso=end_iso,
                    )

        cache_path = self._cache_path(wh)
        # 2. Check cache without locking first (fast path).
        cached = read_scheme_nav(scheme.code, table_path=cache_path)
        now_utc = self._wall_clock()
        if cached.points and (
            _is_fresh(cached.fetched_at, now_utc)
            or _covers_range(cached.first_nav_date, cached.last_nav_date, start, end)
        ):
            return _nav_item_for_points(
                scheme=scheme,
                first_nav_date=cached.first_nav_date,
                last_nav_date=cached.last_nav_date,
                fetched_at=cached.fetched_at,
                source="cache",
                points=cached.points,
                start_iso=start_iso,
                end_iso=end_iso,
            )

        # 3. Acquire per-scheme lock so concurrent requests coalesce into one upstream call.
        with self._scheme_lock(scheme.code):
            cached = read_scheme_nav(scheme.code, table_path=cache_path)
            now_utc = self._wall_clock()
            if cached.points and (
                _is_fresh(cached.fetched_at, now_utc)
                or _covers_range(cached.first_nav_date, cached.last_nav_date, start, end)
            ):
                return _nav_item_for_points(
                    scheme=scheme,
                    first_nav_date=cached.first_nav_date,
                    last_nav_date=cached.last_nav_date,
                    fetched_at=cached.fetched_at,
                    source="cache",
                    points=cached.points,
                    start_iso=start_iso,
                    end_iso=end_iso,
                )

            # Respect failure backoff before hitting the provider.
            if self._in_backoff(scheme.code):
                return self._fallback_item(
                    scheme, cached, wh_points, start_iso, end_iso,
                    "NAV provider failed recently. Showing saved data where available.",
                )

            # Rate-limit actual uncached upstream fetches per account.
            retry_after = self._rate_limiter.check_and_record(account_id)
            if retry_after is not None:
                raise CalculatorRateLimited(
                    "Too many NAV lookups. Try again in a moment.",
                    retry_after,
                )

            if not self._fetch_semaphore.acquire(timeout=DEADLINE_S):
                return self._fallback_item(
                    scheme, cached, wh_points, start_iso, end_iso,
                    "NAV lookup is busy right now. Try again shortly.",
                )
            try:
                fetched_points, parse_warning = self._fetch_mfapi(scheme.code, today)
            except Exception as exc:
                self._mark_failed(scheme.code)
                logger.warning("MFAPI fetch failed for scheme %s (%s)", scheme.code, type(exc).__name__)
                return self._fallback_item(
                    scheme, cached, wh_points, start_iso, end_iso,
                    "Could not reach api.mfapi.in right now.",
                )
            finally:
                self._fetch_semaphore.release()

            self._clear_failed(scheme.code)
            fetched_iso = format_iso_utc(self._wall_clock())
            if not fetched_points:
                return self._fallback_item(
                    scheme, cached, wh_points, start_iso, end_iso,
                    "Provider returned no NAV history for this scheme.",
                )

            # Guard against replacing a larger valid history with a truncated response.
            if cached.points and len(fetched_points) < len(cached.points):
                logger.warning(
                    "MFAPI response for %s had %d rows vs %d cached; keeping existing history via merge.",
                    scheme.code, len(fetched_points), len(cached.points),
                )
            try:
                upsert_scheme_nav(
                    scheme.code,
                    fetched_points,
                    source="mfapi",
                    fetched_at=fetched_iso,
                    table_path=cache_path,
                )
            except Exception as exc:
                logger.warning("Failed writing NAV cache for scheme %s (%s)", scheme.code, type(exc).__name__)

            # Re-read merged points if cache had older dates the provider omitted.
            effective = read_scheme_nav(scheme.code, table_path=cache_path)
            pts = effective.points if effective.points and len(effective.points) >= len(fetched_points) else tuple(fetched_points)
            return _nav_item_for_points(
                scheme=scheme,
                first_nav_date=pts[0][0],
                last_nav_date=pts[-1][0],
                fetched_at=fetched_iso,
                source="mfapi",
                points=pts,
                start_iso=start_iso,
                end_iso=end_iso,
                message=parse_warning,
            )

    def _fallback_item(
        self,
        scheme: CalculatorScheme,
        cached,
        wh_points: list[tuple[str, float]],
        start_iso: str,
        end_iso: str,
        reason: str,
    ) -> CalculatorNavItem:
        cached_nav = _filter_points(cached.points, start_iso, end_iso)
        warehouse_nav = _filter_points(wh_points, start_iso, end_iso)
        if cached_nav:
            return CalculatorNavItem(
                scheme=scheme,
                first_nav_date=cached.first_nav_date,
                last_nav_date=cached.last_nav_date,
                fetched_at=cached.fetched_at,
                status="stale",
                source="cache",
                nav=cached_nav,
                message=f"{reason} Showing cached NAVs up to {cached.last_nav_date}.",
            )
        if warehouse_nav:
            return CalculatorNavItem(
                scheme=scheme,
                first_nav_date=wh_points[0][0],
                last_nav_date=wh_points[-1][0],
                fetched_at=None,
                status="stale",
                source="warehouse",
                nav=warehouse_nav,
                message=f"{reason} Showing warehouse NAVs up to {wh_points[-1][0]}.",
            )
        return CalculatorNavItem(
            scheme=scheme,
            first_nav_date=None,
            last_nav_date=None,
            fetched_at=None,
            status="unavailable",
            source=None,
            nav=[],
            message=reason,
        )

    def fetch_nav(
        self,
        wh: Warehouse,
        uni: Optional[Universe],
        *,
        codes: list[str],
        start_str: str,
        end_str: str,
        today: date,
        account_id: str,
    ) -> CalculatorNavResponse:
        if not codes or len(codes) > MAX_CODES:
            raise CalculatorBadRequest("Provide one or two scheme codes.")
        cleaned: list[str] = []
        seen: set[str] = set()
        for raw in codes:
            code = str(raw).strip()
            if not _CODE_RE.fullmatch(code):
                raise CalculatorBadRequest("Scheme codes must be 1 to 10 digits.")
            if code in seen:
                raise CalculatorBadRequest("Scheme codes must be unique.")
            seen.add(code)
            cleaned.append(code)

        start = _parse_iso_date(start_str, "start")
        end = _parse_iso_date(end_str, "end")
        if start > end:
            raise CalculatorBadRequest("start must be on or before end.")
        if end > today:
            raise CalculatorBadRequest("end cannot be in the future.")
        if (end - start).days > MAX_RANGE_YEARS * 366:
            raise CalculatorBadRequest(f"Date range cannot exceed {MAX_RANGE_YEARS} years.")

        index = load_scheme_index(wh)
        schemes: list[CalculatorScheme] = []
        for code in cleaned:
            scheme = index.by_code.get(code)
            if scheme is None:
                raise CalculatorUnknownScheme(f"Scheme code {code} is not in the AMFI list.")
            schemes.append(scheme)

        items = [
            self._resolve_scheme_nav(wh, uni, scheme, start, end, today, account_id)
            for scheme in schemes
        ]
        return CalculatorNavResponse(schemes=items)
