"""Portfolio API routes for the dashboard (/api/me/portfolios*, /api/me/holdings/*).

The browser reads the uploaded file itself and sends only rows of identifiers here, so no spreadsheet or PDF is ever
parsed (or stored, or logged) by this service. Saving a portfolio and requesting tracking are separate calls: either
can fail and be repeated on its own.
"""

import logging
import re
from typing import Dict, List

from fastapi import Depends, FastAPI, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from jobrunner.auth import (
    STALE_ACCOUNT_MSG,
    SignupRateLimiter as AttemptLimiter,
    make_ui_need,
    parse_strict_json,
    read_bounded_body,
    require_strict_account,
    require_strict_json_write,
    require_strict_ui_scope_and_user,
)
from jobrunner.db import StaleAccountError
from jobrunner.pages import Web
from jobrunner.platform.instruments import Instrument, Instruments, Match, Query, load_instruments, match_all
from jobrunner.platform.portfolio import build_portfolio_overview
from jobrunner.platform.schemas import (
    CandidateOut,
    HoldingIn,
    MatchIn,
    MatchOut,
    MatchRowOut,
    OkOut,
    PortfolioCreateIn,
    PortfolioDeleteIn,
    PortfolioItem,
    PortfolioOverview,
    PortfolioRenameIn,
    PortfolioReplaceIn,
    PortfoliosOut,
    TrackIn,
    TrackOut,
    TrackResult,
)
from jobrunner.platform.universe import symbol_of
from jobrunner.portfolio_seal import PortfolioUnreadable
from jobrunner.portfolio_store import (
    MAX_HOLDINGS,
    MAX_PORTFOLIOS,
    Holding,
    PortfolioChanged,
    PortfolioCleanupPending,
    PortfolioLimit,
    PortfolioNameTaken,
    PortfolioNotFound,
    PortfolioRow,
    PortfolioStore,
)
from jobrunner.tracking import config_root, record_requests, tracking_states
from jobrunner.tracking_store import TooManyRequests
from jobrunner.users import sees_predictions


logger = logging.getLogger(__name__)

ALL = "all"  # the id of every portfolio added up; real ids are UUIDs
MAX_BODY_BYTES = 256 * 1024
NO_LISTS_MSG = "The instrument lists aren't loaded yet. Ask the admin to run the job \"Instrument lists (NSE, BSE, AMFI)\"."
NOT_FOUND_MSG = "This portfolio doesn't exist."
CHANGED_MSG = "This portfolio changed in another tab. Reload the page and try again."
NAME_TAKEN_MSG = "You already have a portfolio with this name."
NAME_MSG = "Give the portfolio a name of up to 60 characters."
NAME_IDENTIFIER_MSG = "Leave account numbers, PAN and e-mail addresses out of the name."
MAX_QUANTITY = 1_000_000_000
QUANTITY_ID_MSG = "That quantity looks like an account number"
UNREADABLE_MSG = "Your portfolios can't be opened right now. Ask the admin to check the portfolio key."
CLEANUP_PENDING_MSG = "Your portfolios are temporarily unavailable while migration cleanup finishes. Ask the admin to restart the app."
LIMIT_MSG = f"You can keep up to {MAX_PORTFOLIOS} portfolios. Delete one first."
UNKNOWN_KEY_MSG = "Some holdings aren't in the instrument lists any more. Upload the file again."
DUPLICATE_KEY_MSG = "A holding is listed twice."
BUSY_MSG = "Too many uploads in a short time. Try again in a few minutes."
_PAN_RE = re.compile(r"(?<![A-Za-z0-9])[A-Za-z]{5}[0-9]{4}[A-Za-z](?![A-Za-z0-9])")
_EMAIL_RE = re.compile(r"[^\s@]+@[^\s@]+\.[^\s@]+")
_LONG_DIGITS_RE = re.compile(r"\d{9,}")
_SEP = r"(?:\s*[:#\-\.=]\s*|\s+)"
_LABELLED_ID_RE = re.compile(
    r"(?<![A-Za-z0-9])"
    r"(?:"
    r"client\s*(?:id|no|number|code)"
    r"|ucc(?:\s*(?:id|no|number|code))?"
    r"|dp\s*(?:id|no|number|code)"
    r"|bo\s*(?:id|no|number|code)"
    r"|demat\s*(?:id|no|number|code)"
    r"|folio\s*(?:id|no|number|code)"
    r"|account\s*(?:id|no|number|code)"
    r"|a/c(?:\s*(?:id|no|number|code))?"
    r"|aadha?ar(?:\s*(?:id|no|number|code))?"
    r"|holder(?:\s*name)?"
    r")"
    + _SEP
    + r"\S+",
    re.IGNORECASE,
)
_LABELLED_SHORT_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:demat(?:\s*account)?|folio|pan(?:\s*(?:id|no|number|code))?)" + _SEP + r"\S*[0-9]",
    re.IGNORECASE,
)


def _contains_identifier(name: str) -> bool:
    return bool(
        _PAN_RE.search(name)
        or _EMAIL_RE.search(name)
        or _LABELLED_ID_RE.search(name)
        or _LABELLED_SHORT_RE.search(name)
        or _LONG_DIGITS_RE.search(re.sub(r"[\s-]+", "", name))
    )


def _check_quantities(rows: List[HoldingIn]) -> None:
    if any(row.quantity >= MAX_QUANTITY for row in rows):
        raise HTTPException(422, QUANTITY_ID_MSG)


def _clean_name(raw: str) -> str:
    name = " ".join(raw.split())
    if not name or len(name) > 60 or not name.isprintable() or name.casefold() == "all portfolios":
        raise HTTPException(422, NAME_MSG)
    if _contains_identifier(name):
        raise HTTPException(422, NAME_IDENTIFIER_MSG)
    return name


def _item(row: PortfolioRow) -> PortfolioItem:
    return PortfolioItem(id=row.id, name=row.name, version=row.version, holdings=row.holdings, updated_at=row.updated_at)


def _known(index: Instruments, keys: List[str]) -> List[Instrument]:
    """The instruments behind ``keys``, taken from the lists: nothing a client says about one is trusted."""
    if len(set(keys)) != len(keys):
        raise HTTPException(422, DUPLICATE_KEY_MSG)
    if any(key not in index.by_key for key in keys):
        raise HTTPException(409, UNKNOWN_KEY_MSG)
    return [index.by_key[key] for key in keys]


def register(app: FastAPI, web: Web) -> None:
    store = PortfolioStore(web.db, app.state.portfolio_sealer)
    signed_in = make_ui_need(web.users)("viewer")
    read = [*signed_in, Depends(require_strict_ui_scope_and_user), Depends(require_strict_account)]
    write = [*read, Depends(require_strict_json_write)]
    matches = AttemptLimiter(max_attempts=40, window_s=600)
    requests = AttemptLimiter(max_attempts=20, window_s=600)

    def lists() -> Instruments:
        index = load_instruments(app.state.warehouse)
        if not index.by_key:
            raise HTTPException(503, NO_LISTS_MSG)
        return index

    def states(request: Request, items: Dict[str, str]) -> Dict[str, str]:
        """Holding key -> tracking state, given each key's tracking symbol."""
        user = request.state.user
        try:
            found = tracking_states(
                web.db,
                config_root(request),
                user.name,
                set(items.values()),
                expected_account_id=user.account_id,
                from_env=user.from_env,
            )
        except StaleAccountError:
            raise HTTPException(412, STALE_ACCOUNT_MSG) from None
        return {key: found[symbol] for key, symbol in items.items()}

    def to_holdings(rows: List[HoldingIn]) -> List[Holding]:
        found = _known(lists(), [row.key for row in rows])
        return [Holding(i.key, i.kind, i.name, i.ticker, i.scheme_code, row.quantity, row.cost)
                for i, row in zip(found, rows)]

    def guarded(action, *args):
        """Run one store call and turn what it refuses into an answer."""
        try:
            return action(*args)
        except PortfolioNotFound:
            raise HTTPException(404, NOT_FOUND_MSG) from None
        except PortfolioChanged:
            raise HTTPException(409, CHANGED_MSG) from None
        except PortfolioNameTaken:
            raise HTTPException(409, NAME_TAKEN_MSG) from None
        except PortfolioLimit:
            raise HTTPException(409, LIMIT_MSG) from None
        except StaleAccountError:
            raise HTTPException(412, STALE_ACCOUNT_MSG) from None
        except PortfolioCleanupPending:
            logger.error("Portfolio route refused because migration cleanup is still pending.")
            raise HTTPException(503, CLEANUP_PENDING_MSG) from None
        except PortfolioUnreadable:
            key_env = store.key_env
            hint = (
                "" if key_env == "JOBRUNNER_PORTFOLIO_KEY"
                else " (or set JOBRUNNER_PORTFOLIO_KEY to the previous secret key)"
            )
            logger.error("Could not open a sealed portfolio. Check %s%s.", key_env, hint)
            raise HTTPException(503, UNREADABLE_MSG) from None

    # ------------------------------------------------------------ reading
    @app.get("/api/me/portfolios", response_model=PortfoliosOut, dependencies=read)
    def list_portfolios(request: Request) -> PortfoliosOut:
        return PortfoliosOut(portfolios=[_item(row) for row in guarded(store.list, request.state.user)],
                             max_portfolios=MAX_PORTFOLIOS, max_holdings=MAX_HOLDINGS)

    @app.get("/api/me/portfolios/{portfolio_id}", response_model=PortfolioOverview, dependencies=read)
    def portfolio_overview(portfolio_id: str, request: Request) -> PortfolioOverview:
        user = request.state.user
        holdings = guarded(store.holdings, user, None if portfolio_id == ALL else portfolio_id)
        symbols = {h.key: Instrument(h.key, h.kind, h.name, h.ticker, h.scheme_code).tracking_symbol for h in holdings}
        return build_portfolio_overview(app.state.warehouse, holdings, states(request, symbols),
                                        include_predictions=sees_predictions(user, web.settings))

    # ------------------------------------------------------------ matching and tracking
    @app.post("/api/me/holdings/match", response_model=MatchOut, dependencies=write)
    async def match_holdings(request: Request) -> MatchOut:
        body = parse_strict_json(await read_bounded_body(request, MAX_BODY_BYTES), MatchIn)
        if not matches.allow(request.state.user.name):
            raise HTTPException(429, BUSY_MSG)
        return await run_in_threadpool(run_match, request, body)

    def run_match(request: Request, body: MatchIn) -> MatchOut:
        index = lists()
        found: List[Match] = match_all(index, [Query(isin=r.isin, symbol=r.symbol, exchange=r.exchange,
                                                     scheme_code=r.scheme_code, name=r.name) for r in body.rows])
        tracked = states(request, {i.key: i.tracking_symbol for m in found for i in m.candidates})
        return MatchOut(lists_date=index.loaded_on, rows=[
            MatchRowOut(row=sent.row, status=m.status, reason=m.reason, exact=m.exact, candidates=[
                CandidateOut(key=i.key, type=i.kind, name=i.name, symbol=symbol_of(i.ticker) if i.ticker else None,
                             scheme_code=i.scheme_code, exchange=i.exchange, tracking=tracked[i.key])
                for i in m.candidates]) for sent, m in zip(body.rows, found)])

    @app.post("/api/me/holdings/track", response_model=TrackOut, dependencies=write)
    async def track_holdings(request: Request) -> TrackOut:
        body = parse_strict_json(await read_bounded_body(request, MAX_BODY_BYTES), TrackIn)
        if not requests.allow(request.state.user.name):
            raise HTTPException(429, BUSY_MSG)
        return await run_in_threadpool(run_track, request, body)

    def run_track(request: Request, body: TrackIn) -> TrackOut:
        found = _known(lists(), body.keys)
        user = request.state.user
        try:
            results = record_requests(
                web.db,
                config_root(request),
                user.name,
                [{"symbol": i.tracking_symbol, "name": i.name[:160], "exchange": i.exchange, "type": i.kind}
                 for i in found],
                expected_account_id=user.account_id,
                from_env=user.from_env,
            )
        except StaleAccountError:
            raise HTTPException(412, STALE_ACCOUNT_MSG) from None
        except TooManyRequests as exc:
            raise HTTPException(429, str(exc)) from None
        except FileNotFoundError:
            raise HTTPException(503, "The list of tracked stocks can't be read right now. Try again later.") from None
        return TrackOut(results=[TrackResult(key=i.key, status=results[i.tracking_symbol][0],
                                             created=results[i.tracking_symbol][1]) for i in found])

    # ------------------------------------------------------------ changing portfolios
    @app.post("/api/me/portfolios", response_model=PortfolioItem, status_code=201, dependencies=write)
    async def create_portfolio(request: Request) -> PortfolioItem:
        body = parse_strict_json(await read_bounded_body(request, MAX_BODY_BYTES), PortfolioCreateIn)
        name = _clean_name(body.name)
        _check_quantities(body.holdings)
        return _item(await run_in_threadpool(
            lambda: guarded(store.create, request.state.user, name, to_holdings(body.holdings))))

    @app.post("/api/me/portfolios/{portfolio_id}/holdings", response_model=PortfolioItem, dependencies=write)
    async def replace_holdings(portfolio_id: str, request: Request) -> PortfolioItem:
        body = parse_strict_json(await read_bounded_body(request, MAX_BODY_BYTES), PortfolioReplaceIn)
        _check_quantities(body.holdings)
        return _item(await run_in_threadpool(
            lambda: guarded(store.replace, request.state.user, portfolio_id, body.version, to_holdings(body.holdings))))

    @app.post("/api/me/portfolios/{portfolio_id}/rename", response_model=OkOut, dependencies=write)
    async def rename_portfolio(portfolio_id: str, request: Request) -> OkOut:
        body = parse_strict_json(await read_bounded_body(request), PortfolioRenameIn)
        await run_in_threadpool(guarded, store.rename, request.state.user, portfolio_id, body.version,
                                _clean_name(body.name))
        return OkOut()

    @app.post("/api/me/portfolios/{portfolio_id}/delete", response_model=OkOut, dependencies=write)
    async def delete_portfolio(portfolio_id: str, request: Request) -> OkOut:
        body = parse_strict_json(await read_bounded_body(request), PortfolioDeleteIn)
        await run_in_threadpool(guarded, store.delete, request.state.user, portfolio_id, body.version)
        return OkOut()
