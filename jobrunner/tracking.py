"""Yahoo lookup and per-user tracking requests. Only configuration enables ingestion.

Each country has its own requests table and its own universe.json. Functions here take the requests table (India's is
the job database itself) and the matching config folder; the table says which country it is.
"""
import hmac
import json
import logging
import re
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, FrozenSet, List, Mapping, Optional, Set, Tuple

import yfinance as yf
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, ValidationError
from starlette.concurrency import run_in_threadpool

from config import store
from config.markets import IN, Market
from config.store import ConfigError
from jobrunner.auth import (
    STALE_ACCOUNT_MSG,
    check_expected_account,
    check_expected_user,
    origin_allowed as _auth_origin_allowed,
)
from jobrunner.country import Country, country
from jobrunner.db import Db, RequestedSymbol, StaleAccountError, TrackingRequestRow
from jobrunner.platform.universe import as_stored
from jobrunner.tracking_store import TrackingTable
from jobrunner.ui_session import platform_session_scope, session_for_scope

logger = logging.getLogger(__name__)

ALLOWED_QUOTE_TYPES = frozenset({"EQUITY", "ETF", "MUTUALFUND"})
# Yahoo's codes for the US exchanges (NASDAQ's three tiers, NYSE, NYSE American, NYSE Arca, Cboe). Over-the-counter
# shares have others. The code is used because Yahoo's display names change.
US_EXCHANGES = frozenset({"NMS", "NGM", "NCM", "NYQ", "ASE", "PCX", "BTS"})
US_QUOTE_TYPES = frozenset({"EQUITY", "ETF"})
# A fund found through AMFI's list is requested as AMFI-<scheme code>, so enabling it needs nobody to look the code up.
AMFI_SYMBOL_RE = re.compile(r"^AMFI-([0-9]{3,8})$")
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.&\-]{0,31}$")
HISTORY_STAMP_RE = re.compile(r"^universe\.(\d{8}T\d{12}Z)\.[a-z0-9._-]{1,40}\.json$")
HISTORY_STAMP_FORMAT = "%Y%m%dT%H%M%S%fZ"

CSRF_HEADER_VALUE = "FinAiMine"
SEARCH_MAX_RESULTS = 20
MAX_QUERY_LENGTH = 80
MAX_REQUEST_BODY_BYTES = 4096
MAX_BULK_SYMBOLS = 500
# store.save_text writes the .history snapshot immediately before replacing universe.json,
# so a small tolerance separates normal atomic saves from later out-of-band (e.g. SMB) edits.
SAVE_MTIME_SKEW_S = 5.0
FUTURE_MTIME_SKEW_S = 2.0
_MEMBERSHIP_LOCK = threading.Lock()


class BatchValidationError(ValueError):
    """Raised before any batch mutation when one or more selected items fail validation."""

    def __init__(self, errors: List[str]):
        self.errors = errors
        super().__init__("No changes were made. " + " ".join(errors))


class EnabledSymbolProtectedError(ValueError):
    """Raised when a reject/hold request targets a symbol currently enabled in universe.json."""

    def __init__(self, symbols: List[str], status: str):
        self.symbols = symbols
        self.status = status
        prefix = "Cannot reject enabled symbols" if status == "rejected" else "Cannot put enabled symbols on hold"
        super().__init__(
            f"{prefix}: {', '.join(symbols)}. "
            "No changes were made; enabled symbols are protected from accidental disable."
        )


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso_seconds(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def _parse_iso(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    dt = datetime.fromisoformat(value)
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _own_origin(request: Request) -> str:
    return f"{request.url.scheme}://{request.url.netloc}"


def _allowed_origins(request: Request) -> Tuple[str, ...]:
    settings = getattr(request.app.state, "settings", None)
    return tuple(getattr(settings, "return_origins", ()) or ())


# ------------------------------------------------------------------ auth and CSRF
def _require_user(request: Request) -> None:
    """Scoped session-cookie authentication only (no cross-cookie fallback, no API tokens)."""
    users = getattr(request.app.state, "users", None)
    if users is None:
        raise RuntimeError("app.state.users is not configured")
    scope = platform_session_scope(request)
    sess = session_for_scope(request, scope)
    user = users.resolve_readonly(sess, scope=scope) if scope is not None else None
    if user is None:
        raise HTTPException(status_code=401, detail="login required")
    request.state.auth = "session"
    request.state.session_scope = scope
    request.state.user = user
    check_expected_account(request, required=False)


_require_user.required_role = "viewer"  # type: ignore[attr-defined]  # read by test_web_roles.py
_require_user.allows_token = False  # type: ignore[attr-defined]


def _require_tracking_write(request: Request) -> None:
    """Refuse cross-site writes before reading the body.

    Accepts JSON with either X-Requested-With: FinAiMine (used by the platform UI) or the
    selected session scope's X-CSRF-Token (used by jobrunner pages), and validates Origin when present.
    """
    media_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if media_type != "application/json":
        raise HTTPException(status_code=415, detail="Send JSON.")

    if not _auth_origin_allowed(request):
        raise HTTPException(status_code=403, detail="Origin not allowed.")

    check_expected_user(request)

    requested_with = request.headers.get("X-Requested-With") or ""
    sent_csrf = request.headers.get("X-CSRF-Token") or ""
    scope = getattr(request.state, "session_scope", None)
    sess = session_for_scope(request, scope)
    session_csrf = sess.get("csrf") if sess is not None else ""
    has_custom_header = hmac.compare_digest(requested_with, CSRF_HEADER_VALUE)
    has_csrf_token = bool(session_csrf and sent_csrf and hmac.compare_digest(str(sent_csrf), str(session_csrf)))
    if not (has_custom_header or has_csrf_token):
        raise HTTPException(status_code=403, detail="Missing or wrong CSRF header.")


# ------------------------------------------------------------------ Yahoo lookup
class TrackingRequestIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbol: str


def _first_text(mapping: Mapping[str, Any], *keys: str) -> str:
    for key in keys:
        value = mapping.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _normalize_quote(raw: Any) -> Optional[Dict[str, str]]:
    if not isinstance(raw, Mapping):
        return None
    symbol = str(raw.get("symbol") or "").strip().upper()
    quote_type = str(raw.get("quoteType") or "").strip().upper()
    if not symbol or not SYMBOL_RE.fullmatch(symbol) or quote_type not in ALLOWED_QUOTE_TYPES:
        return None
    name = _first_text(raw, "longname", "shortname") or symbol
    exchange = _first_text(raw, "exchDisp", "exchange")
    return {
        "symbol": symbol,
        "name": name[:160],
        "exchange": exchange[:64],
        "type": quote_type,
    }


def _normalize_us_quote(raw: Any) -> Optional[Dict[str, str]]:
    item = _normalize_quote(raw)
    if item is None or item["type"] not in US_QUOTE_TYPES or raw.get("exchange") not in US_EXCHANGES:
        return None
    return None if "." in item["symbol"] else item  # a dot starts another country's suffix


def _yahoo_search(
    query: str,
    max_results: int = SEARCH_MAX_RESULTS,
    normalize: Callable[[Any], Optional[Dict[str, str]]] = _normalize_quote,
) -> List[Dict[str, str]]:
    result = yf.Search(
        query,
        max_results=max_results,
        news_count=0,
        lists_count=0,
        include_cb=False,
        include_nav_links=False,
        include_research=False,
        include_cultural_assets=False,
        enable_fuzzy_query=False,
        timeout=10,
        raise_errors=True,
    )
    raw_quotes = getattr(result, "quotes", None) or []
    seen = set()
    items: List[Dict[str, str]] = []
    for raw in raw_quotes:
        item = normalize(raw)
        if item is None or item["symbol"] in seen:
            continue
        seen.add(item["symbol"])
        items.append(item)
    return items


def _find_authoritative_quote(symbol: str) -> Optional[Dict[str, str]]:
    for item in _yahoo_search(symbol, max_results=SEARCH_MAX_RESULTS):
        if item["symbol"] == symbol:
            return item
    return None


def _search(market: Market, query: str) -> List[Dict[str, str]]:
    if market == IN:
        return _yahoo_search(query, SEARCH_MAX_RESULTS)
    return _yahoo_search(as_stored(query, market), SEARCH_MAX_RESULTS, _normalize_us_quote)


def _find_quote(market: Market, symbol: str) -> Optional[Dict[str, str]]:
    if market == IN:
        return _find_authoritative_quote(symbol)
    return next((item for item in _search(market, symbol) if item["symbol"] == symbol), None)


# ------------------------------------------------------------------ universe membership
@dataclass(frozen=True)
class _UniverseSnapshot:
    exists: bool
    valid: bool
    enabled_symbols: FrozenSet[str]
    file_mtime: Optional[float]
    # Newest first: (replaced_at_utc, enabled_symbols, valid_snapshot)
    history: Tuple[Tuple[datetime, FrozenSet[str], bool], ...]
    fund_codes_by_symbol: Tuple[Tuple[str, str], ...] = ()


def _funds(universe: store.Universe | store.USUniverse) -> List[store.Fund]:
    return getattr(universe, "mutual_funds", [])  # the US list has none


def _enabled_symbols_from(universe: store.Universe | store.USUniverse) -> FrozenSet[str]:
    tickers = [s.ticker.strip().upper() for s in universe.stocks if s.enabled]
    tickers.extend(i.ticker.strip().upper() for i in universe.indices if i.enabled)
    tickers.extend(f.yahoo_symbol for f in _funds(universe) if f.enabled and f.yahoo_symbol)
    tickers.extend(f"AMFI-{f.scheme_code}" for f in _funds(universe) if f.enabled)
    return frozenset(tickers)


def _history_stamp(version: str) -> Optional[datetime]:
    match = HISTORY_STAMP_RE.match(version or "")
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), HISTORY_STAMP_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def config_root(request: Request) -> Path:
    """India's config folder; a page that serves both countries uses ``Country.config_root``."""
    return getattr(request.app.state, "config_store_path", None) or store.root(market=IN)


def _load_universe_snapshot(
    root_path=None, *, include_history: bool = True, market: Market = IN
) -> _UniverseSnapshot:
    """Read universe.json (and optionally its kept .history snapshots) without ever writing or seeding files."""
    root = root_path if root_path is not None else store.root(market=market)
    path = root / "universe.json"
    if not path.exists():
        return _UniverseSnapshot(exists=False, valid=True, enabled_symbols=frozenset(), file_mtime=None, history=())
    try:
        file_mtime = path.stat().st_mtime
        text = path.read_bytes().decode("utf-8-sig")
        universe = store.validate_text("universe", text, market=market)
        enabled = _enabled_symbols_from(universe)
    except (OSError, UnicodeDecodeError, ConfigError) as exc:
        logger.warning("Could not read universe.json while resolving tracking status: %s", exc)
        return _UniverseSnapshot(exists=True, valid=False, enabled_symbols=frozenset(), file_mtime=None, history=())

    history: List[Tuple[datetime, FrozenSet[str], bool]] = []
    if include_history:
        history_dir = root / ".history"
        dated_files: List[Tuple[datetime, Any]] = []
        if history_dir.is_dir():
            try:
                for child in history_dir.iterdir():
                    replaced_at = _history_stamp(child.name)
                    if replaced_at is not None and child.is_file():
                        dated_files.append((replaced_at, child))
            except OSError as exc:
                logger.warning("Could not list universe.json history: %s", exc)
        dated_files.sort(key=lambda item: item[0], reverse=True)
        for replaced_at, child in dated_files:
            try:
                hist_text = child.read_bytes().decode("utf-8-sig")
                hist_universe = store.validate_text("universe", hist_text, market=market)
                history.append((replaced_at, _enabled_symbols_from(hist_universe), True))
            except (OSError, UnicodeDecodeError, ValueError, ConfigError):
                history.append((replaced_at, frozenset(), False))
                break  # cannot reconstruct transitions earlier than an unreadable snapshot

    return _UniverseSnapshot(
        exists=True,
        valid=True,
        enabled_symbols=enabled,
        file_mtime=file_mtime,
        history=tuple(history),
        fund_codes_by_symbol=tuple((fund.yahoo_symbol, fund.scheme_code)
                                   for fund in _funds(universe) if fund.yahoo_symbol),
    )


def _resolve_symbol_membership(
    symbol: str,
    prev_configured: Optional[bool],
    prev_configured_at: Optional[str],
    prev_checked_at: Optional[str],
    snapshot: _UniverseSnapshot,
    now_dt: datetime,
) -> Tuple[bool, Optional[str]]:
    """Determine (configured, configured_at) for `symbol` as accurately as available evidence allows."""
    if not snapshot.exists:
        return False, None
    if not snapshot.valid:
        return bool(prev_configured), prev_configured_at
    if symbol not in snapshot.enabled_symbols:
        return False, None

    now_ts = now_dt.timestamp()
    mtime = snapshot.file_mtime
    mtime_sane = mtime is not None and mtime <= now_ts + FUTURE_MTIME_SKEW_S
    prev_checked_dt = _parse_iso(prev_checked_at)
    prev_cfg_dt = _parse_iso(prev_configured_at)

    # Walk .history newest -> oldest: entry timestamp T is when the OLD snapshot was replaced by the new one.
    transition_dt: Optional[datetime] = None
    last_history_dt = snapshot.history[0][0] if snapshot.history else None
    for replaced_at, prev_symbols, is_valid in snapshot.history:
        if not is_valid:
            break
        if symbol not in prev_symbols:
            transition_dt = replaced_at
            break

    if transition_dt is not None:
        if last_history_dt is not None and transition_dt == last_history_dt and mtime_sane:
            assert mtime is not None
            if mtime - last_history_dt.timestamp() > SAVE_MTIME_SKEW_S:
                # universe.json was modified outside store.save_text after the latest history snapshot.
                if prev_configured is True and prev_cfg_dt is not None and prev_cfg_dt >= last_history_dt.replace(microsecond=0):
                    return True, prev_configured_at
                if prev_configured is False and prev_checked_dt is not None and mtime < int(prev_checked_dt.timestamp()):
                    return True, _iso_seconds(now_dt)
                return True, _iso_seconds(datetime.fromtimestamp(mtime, timezone.utc))
        return True, _iso_seconds(transition_dt)

    # No transition in readable history: either predates history or was added outside store.save_text.
    if prev_configured is True:
        return True, prev_configured_at
    if prev_configured is False:
        if mtime_sane and (prev_checked_dt is None or mtime >= int(prev_checked_dt.timestamp())):
            assert mtime is not None
            return True, _iso_seconds(datetime.fromtimestamp(mtime, timezone.utc))
        return True, _iso_seconds(now_dt)
    # Prior membership with no history transition and no earlier absent observation: time is genuinely unknown.
    return True, None


def _row_out(
    row: TrackingRequestRow,
    configured: Optional[bool] = None,
    configured_at: Optional[str] = None,
    *,
    use_override: bool = False,
) -> Dict[str, Any]:
    effective_configured = row.configured if not use_override else bool(configured)
    effective_configured_at = row.configured_at if not use_override else configured_at
    return {
        "symbol": row.symbol,
        "name": row.name,
        "exchange": row.exchange,
        "type": row.type,
        "requested_at": row.requested_at,
        "configured": effective_configured,
        "configured_at": effective_configured_at,
        "review_status": None if effective_configured else row.review_status,
        "reviewed_at": None if effective_configured else row.reviewed_at,
    }


def _declared_length(request: Request) -> int:
    try:
        return int(request.headers.get("content-length", "0"))
    except ValueError:
        raise HTTPException(status_code=400, detail="Bad Content-Length.") from None


def _refresh_membership(
    db: TrackingTable, symbols: List[str], snapshot: _UniverseSnapshot
) -> Dict[str, Tuple[bool, Optional[str]]]:
    now_dt = _utc_now()
    now_iso = _iso_seconds(now_dt)
    prev_states, has_review = db.get_symbol_tracking_refresh_states(symbols)
    resolved: Dict[str, Tuple[bool, Optional[str]]] = {}
    updates: List[Tuple[str, bool, Optional[str], str]] = []
    for symbol in symbols:
        prev = prev_states.get(symbol)
        prev_cfg, prev_cfg_at, prev_chk = prev if prev is not None else (None, None, None)
        cfg_now, cfg_at_now = _resolve_symbol_membership(symbol, prev_cfg, prev_cfg_at, prev_chk, snapshot, now_dt)
        resolved[symbol] = (cfg_now, cfg_at_now)
        if snapshot.valid and (
            prev is None
            or (cfg_now, cfg_at_now) != (prev_cfg, prev_cfg_at)
            or (cfg_now and symbol in has_review)
        ):
            updates.append((symbol, cfg_now, cfg_at_now, now_iso))
    db.update_tracking_membership(updates)
    return resolved


def classify_request_status(
    review_status: Optional[str],
    *,
    configured: bool,
    universe_available: bool,
) -> str:
    """Classify a requested symbol into unavailable, enabled, on_hold, rejected, or pending."""
    if not universe_available:
        return "unavailable"
    if configured:
        return "enabled"
    if review_status == "on_hold":
        return "on_hold"
    if review_status == "rejected":
        return "rejected"
    return "pending"


def pending_requested_count(db: TrackingTable, root: Path) -> int:
    """Count distinct pending requested symbols without writing to Delta or config."""
    rows = db.list_requested_symbols()
    if not rows:
        return 0
    snapshot = _load_universe_snapshot(root, include_history=False, market=db.market)
    if not (snapshot.exists and snapshot.valid):
        return 0
    return sum(
        1
        for row in rows
        if classify_request_status(
            row.review_status,
            configured=row.symbol in snapshot.enabled_symbols,
            universe_available=True,
        )
        == "pending"
    )


def workspace_requests(
    db: TrackingTable, root: Path
) -> Tuple[List[RequestedSymbol], Dict[str, Tuple[bool, Optional[str]]], Dict[str, str], bool]:
    with _MEMBERSHIP_LOCK:
        rows = db.list_requested_symbols()
        snapshot = _load_universe_snapshot(root, market=db.market)
        statuses = _refresh_membership(db, [row.symbol for row in rows], snapshot)
    codes = dict(snapshot.fund_codes_by_symbol)
    codes.update((row.symbol, match.group(1)) for row in rows if (match := AMFI_SYMBOL_RE.match(row.symbol)))
    return rows, statuses, codes, snapshot.exists and snapshot.valid


def tracking_states(
    db: Db,
    root: Path,
    username: str,
    symbols: Set[str],
    *,
    expected_account_id: Optional[str] = None,
    from_env: bool = False,
) -> Dict[str, str]:
    """Each symbol's state for one person: configured, their own request's status, or none. Writes nothing."""
    if not symbols:
        if expected_account_id is not None:
            db.require_active_account(username, expected_account_id, from_env=from_env)
        return {}
    snapshot = _load_universe_snapshot(root, include_history=False)
    if not (snapshot.exists and snapshot.valid):
        if expected_account_id is not None:
            db.require_active_account(username, expected_account_id, from_env=from_env)
        return dict.fromkeys(symbols, "unknown")
    asked = {
        row.symbol: row.review_status or "pending"
        for row in db.list_tracking_requests(
            username, expected_account_id=expected_account_id, from_env=from_env
        )
    }
    return {s: "configured" if s in snapshot.enabled_symbols else asked.get(s, "none") for s in symbols}


def record_requests(
    db: Db,
    root: Path,
    username: str,
    items: List[Dict[str, str]],
    *,
    expected_account_id: Optional[str] = None,
    from_env: bool = False,
) -> Dict[str, Tuple[str, bool]]:
    """Request many symbols from the official lists at once: symbol -> (state, whether a new request was filed).

    Symbols already enabled need no request. Raises FileNotFoundError when the universe can't be read, because then
    nobody can tell which ones are enabled, and TooManyRequests when the batch is over the allowance.
    """
    with _MEMBERSHIP_LOCK:
        snapshot = _load_universe_snapshot(root, include_history=False)
        if not (snapshot.exists and snapshot.valid):
            raise FileNotFoundError("The universe file is unavailable.")
        wanted = [item for item in items if item["symbol"] not in snapshot.enabled_symbols]
        now = _utc_now()
        created = (
            db.add_tracking_requests(
                username,
                wanted,
                requested_at=_iso_seconds(now),
                last_checked_at=_iso_seconds(now),
                since=_iso_seconds(now - timedelta(days=1)),
                expected_account_id=expected_account_id,
                from_env=from_env,
            )
            if wanted
            else set()
        )
    states = tracking_states(
        db,
        root,
        username,
        {item["symbol"] for item in items},
        expected_account_id=expected_account_id,
        from_env=from_env,
    )
    return {symbol: (state, symbol in created) for symbol, state in states.items()}


def _enable_entry(data: Dict[str, Any], universe: store.Universe | store.USUniverse, row: RequestedSymbol, code: str) -> bool:
    """Enable the selected entry while preserving the original configuration fields."""
    if row.type in {"EQUITY", "ETF"}:
        entries = data.setdefault("stocks", [])
        for index, stock in enumerate(universe.stocks):
            if stock.ticker == row.symbol:
                if stock.enabled:
                    return False
                entries[index]["enabled"] = True
                return True
        entries.append({"ticker": row.symbol, "name": row.name[:80], "enabled": True})
        return True

    if row.type != "MUTUALFUND" or isinstance(universe, store.USUniverse):
        raise ValueError("This instrument type is unsupported.")
    listed = AMFI_SYMBOL_RE.match(row.symbol)
    if listed:
        entries = data.setdefault("mutual_funds", [])
        for index, fund in enumerate(universe.mutual_funds):
            if fund.scheme_code == listed.group(1):
                if fund.enabled:
                    return False
                entries[index]["enabled"] = True
                return True
        entries.append({"scheme_code": listed.group(1), "name": row.name[:80], "enabled": True})
        return True
    mapped = next((fund for fund in universe.mutual_funds if fund.yahoo_symbol == row.symbol), None)
    if mapped:
        if code and code != mapped.scheme_code:
            raise ValueError(f"This symbol is already mapped to AMFI scheme {mapped.scheme_code}.")
        code = mapped.scheme_code
    if not re.fullmatch(r"[0-9]{3,8}", code):
        raise ValueError("Enter the 3–8 digit AMFI scheme code for this fund and share class.")

    entries = data.setdefault("mutual_funds", [])
    for index, fund in enumerate(universe.mutual_funds):
        if fund.scheme_code != code:
            continue
        if fund.yahoo_symbol and fund.yahoo_symbol != row.symbol:
            raise ValueError(f"AMFI scheme {code} is already mapped to {fund.yahoo_symbol}.")
        if fund.enabled and fund.yahoo_symbol == row.symbol:
            return False
        entries[index].update(enabled=True, yahoo_symbol=row.symbol)
        return True
    entries.append({"scheme_code": code, "name": row.name[:80], "yahoo_symbol": row.symbol, "enabled": True})
    return True


def enable_requested_symbol(db: TrackingTable, root: Path, row: RequestedSymbol, *, who: str, scheme_code: str) -> None:
    with _MEMBERSHIP_LOCK:
        text, etag = store.read_text("universe", root_path=root, market=db.market)
        universe = store.validate_text("universe", text, market=db.market)
        data = json.loads(text)
        if _enable_entry(data, universe, row, scheme_code.strip()):
            store.save_text(
                "universe", json.dumps(data, indent=2, ensure_ascii=False) + "\n",
                if_match=etag, who=who, root_path=root, market=db.market,
            )
        _refresh_membership(db, [row.symbol], _load_universe_snapshot(root, market=db.market))


def enable_requested_symbols(
    db: TrackingTable,
    root: Path,
    rows: List[RequestedSymbol],
    *,
    who: str,
    scheme_codes: Mapping[str, str],
) -> Tuple[int, int]:
    """Validate and enable a batch of requested symbols in one atomic universe.json save.

    Returns (changed_count, total_count). Raises BatchValidationError before mutating anything.
    """
    with _MEMBERSHIP_LOCK:
        text, etag = store.read_text("universe", root_path=root, market=db.market)
        current_universe = store.validate_text("universe", text, market=db.market)
        data = json.loads(text)
        errors: List[str] = []
        changed_count = 0
        for row in rows:
            candidate_data = json.loads(json.dumps(data))
            try:
                changed = _enable_entry(candidate_data, current_universe, row, scheme_codes.get(row.symbol, "").strip())
                if changed:
                    current_universe = store.validate_text("universe", json.dumps(candidate_data), market=db.market)
                    data = candidate_data
                    changed_count += 1
            except (ConfigError, ValueError) as exc:
                errors.append(f"{row.symbol}: {exc}")
        if errors:
            raise BatchValidationError(errors)
        if changed_count > 0:
            store.save_text(
                "universe", json.dumps(data, indent=2, ensure_ascii=False) + "\n",
                if_match=etag, who=who, root_path=root, market=db.market,
            )
        _refresh_membership(db, [row.symbol for row in rows], _load_universe_snapshot(root, market=db.market))
        return changed_count, len(rows)


def review_requested_symbols(
    db: TrackingTable,
    root: Path,
    rows: List[RequestedSymbol],
    *,
    status: str,
) -> Tuple[int, int]:
    """Persist rejected/on_hold status for non-enabled symbols in one atomic Delta commit.

    Never modifies universe.json. Fails closed if the universe cannot be read or any symbol is enabled.
    """
    if status not in {"rejected", "on_hold"}:
        raise ValueError("Unsupported review action.")
    with _MEMBERSHIP_LOCK:
        snapshot = _load_universe_snapshot(root, market=db.market)
        if not snapshot.exists or not snapshot.valid:
            raise FileNotFoundError("The universe file is unavailable.")
        enabled = [row.symbol for row in rows if row.symbol in snapshot.enabled_symbols]
        if enabled:
            raise EnabledSymbolProtectedError(enabled, status)
        now_iso = _iso_seconds(_utc_now())
        changed = db.set_tracking_review_status(
            [row.symbol for row in rows], status, now_iso, last_checked_at=now_iso,
        )
        return changed, len(rows)


# ------------------------------------------------------------------ routes
router = APIRouter(prefix="/api/tracking", tags=["tracking"])


@router.get("/search", dependencies=[Depends(_require_user), Depends(country)])
async def search_tracking(
    q: str = Query(..., min_length=1, max_length=MAX_QUERY_LENGTH), c: Country = Depends(country)
) -> List[Dict[str, str]]:
    cleaned = q.strip()
    if not cleaned:
        raise HTTPException(status_code=422, detail="Search query must not be empty.")
    try:
        return await run_in_threadpool(_search, c.market, cleaned)
    except Exception as exc:
        logger.warning("Yahoo Finance search failed (%s)", type(exc).__name__)
        raise HTTPException(status_code=502, detail="Yahoo Finance search failed. Try again shortly.") from None


@router.get("/requests", dependencies=[Depends(_require_user), Depends(country)])
def list_tracking_requests(request: Request, c: Country = Depends(country)) -> List[Dict[str, Any]]:
    db = c.tracking
    user = request.state.user
    with _MEMBERSHIP_LOCK:
        try:
            rows = db.list_tracking_requests(
                user.name, expected_account_id=user.account_id, from_env=user.from_env
            )
        except StaleAccountError:
            raise HTTPException(status_code=412, detail=STALE_ACCOUNT_MSG) from None
        if not rows:
            return []
        snapshot = _load_universe_snapshot(c.config_root, market=c.market)
        if not snapshot.valid:
            return [_row_out(row) for row in rows]
        resolved = _refresh_membership(db, [row.symbol for row in rows], snapshot)
    return [
        _row_out(row, resolved[row.symbol][0], resolved[row.symbol][1], use_override=True)
        for row in rows
    ]


@router.post(
    "/requests",
    dependencies=[Depends(_require_user), Depends(country), Depends(_require_tracking_write)],
)
async def create_tracking_request(request: Request, c: Country = Depends(country)) -> JSONResponse:
    if _declared_length(request) > MAX_REQUEST_BODY_BYTES:
        raise HTTPException(status_code=413, detail="Request body is too large.")
    chunks: List[bytes] = []
    received = 0
    async for chunk in request.stream():
        received += len(chunk)
        if received > MAX_REQUEST_BODY_BYTES:
            raise HTTPException(status_code=413, detail="Request body is too large.")
        chunks.append(chunk)
    try:
        payload = TrackingRequestIn.model_validate(json.loads(b"".join(chunks)), strict=True)
    except (UnicodeDecodeError, ValueError, ValidationError):
        raise HTTPException(status_code=422, detail='Send JSON {"symbol": "..."}.') from None

    symbol = payload.symbol.strip().upper()
    if not SYMBOL_RE.fullmatch(symbol):
        raise HTTPException(status_code=422, detail="Invalid symbol.")

    try:
        quote = await run_in_threadpool(_find_quote, c.market, symbol)
    except Exception as exc:
        logger.warning("Yahoo Finance validation failed for %s (%s)", symbol, type(exc).__name__)
        raise HTTPException(status_code=502, detail="Yahoo Finance lookup failed. Try again shortly.") from None

    if quote is None:
        found_as = (
            "a stock, ETF, or mutual fund on Yahoo Finance" if c.market == IN else "a stock or ETF on a US exchange"
        )
        raise HTTPException(status_code=422, detail=f"Symbol {symbol} was not found as {found_as}.")

    try:
        row, created = await run_in_threadpool(_record_request, c, quote)
    except StaleAccountError:
        raise HTTPException(status_code=412, detail=STALE_ACCOUNT_MSG) from None
    return JSONResponse(_row_out(row), status_code=201 if created else 200)


def _record_request(c: Country, quote: Dict[str, str]) -> Tuple[TrackingRequestRow, bool]:
    db = c.tracking
    canonical = quote["symbol"]
    user = c.request.state.user
    with _MEMBERSHIP_LOCK:
        c.check_access_again()  # Yahoo may have taken a while
        now_dt = _utc_now()
        now_iso = _iso_seconds(now_dt)
        snapshot = _load_universe_snapshot(c.config_root, market=c.market)
        prev = db.get_symbol_tracking_states([canonical]).get(canonical)
        prev_cfg, prev_cfg_at, prev_chk = prev if prev is not None else (None, None, None)
        configured, configured_at = _resolve_symbol_membership(canonical, prev_cfg, prev_cfg_at, prev_chk, snapshot, now_dt)
        return db.upsert_tracking_request(
            username=user.name,
            symbol=canonical,
            name=quote["name"],
            exchange=quote["exchange"],
            instrument_type=quote["type"],
            requested_at=now_iso,
            configured=configured,
            configured_at=configured_at,
            last_checked_at=now_iso if snapshot.valid else None,
            expected_account_id=user.account_id,
            from_env=user.from_env,
        )
