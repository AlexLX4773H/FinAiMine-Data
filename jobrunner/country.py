"""The one place where a request gets its country, and everything that belongs to it.

A route that serves both countries depends on ``country``; it never reads ``market`` itself. The order is always
signed in (401, by the route's own ``need``), a proper ``market`` (422), access to the US (403). Nothing of the US
is opened before that. ``UsAnswerGuard`` asks again just before the answer leaves, so a request that was waiting
(on Yahoo, or on a table being read) when the account lost its access ends without data.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from functools import cached_property, partial
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode

from fastapi import Depends, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from config import store
from config.markets import IN, MARKETS, US, Market
from jobrunner import tokens
from jobrunner.auth import bearer_token
from jobrunner.intraday_live import IntradayLiveService
from jobrunner.platform.universe import Universe, load_universe
from jobrunner.platform.warehouse import Warehouse
from jobrunner.tracking_store import TrackingTable
from jobrunner.ui_session import SCOPE_WORKSPACE, session_for_scope
from jobrunner.users import US_ACCESS_DENIED_MSG, CurrentUser, sees_us

PARAM = "market"
UNKNOWN_MARKET_MSG = "market must be in or us."
_BY_QUERY = {market.query: market for market in MARKETS.values()}
_RECHECK = "us_recheck"  # in the request's state, once it was let in to the US


def today_ist() -> date:
    """Today's date in India (a dependency so tests can pin it)."""
    return datetime.now(IN.tz).date()


def today_new_york() -> date:
    """Today's date in New York (a dependency so tests can pin it)."""
    return datetime.now(US.tz).date()


@dataclass(frozen=True)
class Country:
    """What one request may use: this country's tables, list, live prices and tracking requests, and no other's."""

    market: Market
    request: Request
    today: date

    def _own(self, name: str) -> Any:
        """India's services keep their old names on ``app.state``; the US has its own beside them."""
        return getattr(self.request.app.state, name if self.market == IN else f"us_{name}", None)

    @cached_property  # one for the whole request: jobrunner.page_data can put a newer one in its place meanwhile
    def warehouse(self) -> Warehouse:
        return self._own("warehouse")

    @property
    def live(self) -> IntradayLiveService:
        return self._own("intraday_live")

    @property
    def config_root(self) -> Path:
        return self._own("config_store_path") or store.root(market=self.market)

    @property
    def tracking(self) -> TrackingTable:
        db = getattr(self.request.app.state, "db", None)
        if db is None:
            raise RuntimeError("app.state.db is not configured")
        return db.tracking(self.market)

    @cached_property
    def universe(self) -> Universe:
        return load_universe(self.config_root, self.warehouse)

    def check_access_again(self) -> None:
        """Before a write that follows a wait: raises when the account lost its access meanwhile."""
        refusal = _refusal(self.request) if self.market == US else None
        if refusal is not None:
            raise HTTPException(*refusal)


# ------------------------------------------------------------------ dependencies
def _asked_market(request: Request) -> Market:
    asked = set(request.query_params.getlist(PARAM)) or {IN.query}
    market = _BY_QUERY.get(asked.pop()) if len(asked) == 1 else None
    if market is None:
        raise HTTPException(422, UNKNOWN_MARKET_MSG)
    return market


def require_us(request: Request) -> None:
    """Refuse an account that may not see the US, and have the answer checked once more on its way out."""
    if not sees_us(request.state.user):
        raise HTTPException(403, US_ACCESS_DENIED_MSG)
    setattr(request.state, _RECHECK, partial(_refusal, request))


def country(
    request: Request, india_today: date = Depends(today_ist), us_today: date = Depends(today_new_york)
) -> Country:
    """The country a route was asked for. Declare it after the session check."""
    market = _asked_market(request)
    if market == US:
        require_us(request)
    return Country(market, request, us_today if market == US else india_today)


def us_country(request: Request, us_today: date = Depends(today_new_york)) -> Country:
    """The US, for a route that has nothing else."""
    require_us(request)
    return Country(US, request, us_today)


async def india_only(request: Request) -> None:
    """For routes about things only India has (mutual funds): the US has no such page, whoever asks."""
    if _asked_market(request) != IN:
        raise HTTPException(404, "Not Found")
    await request.app.state.page_data_worker.wait(IN)


def market_url(path: str, market: Market, **query: Any) -> str:
    """A workspace address that stays in this country; India's are as they always were."""
    params = query if market == IN else {PARAM: market.query, **query}
    return path + ("?" + urlencode(params) if params else "")


def countries_for(request: Request, today: Any) -> list[Country]:
    markets = MARKETS.values() if sees_us(request.state.user) else [IN]
    return [Country(market, request, today) for market in markets]


# ------------------------------------------------------------------ the check on the way out
def account_now(request: Request) -> CurrentUser | None:
    """The account of this request's sign-in or token, read afresh; None when that no longer counts."""
    if getattr(request.state, "auth", None) == "token":
        raw = bearer_token(request)
        db = getattr(request.app.state, "db", None)
        return tokens.resolve(db, raw) if (raw and db is not None) else None
    scope = getattr(request.state, "session_scope", SCOPE_WORKSPACE)
    return request.app.state.users.resolve_readonly(session_for_scope(request, scope), scope=scope)


def _refusal(request: Request) -> tuple[int, str] | None:
    """Why this request's account may not have a US answer now, read afresh; None when it still may."""
    user = account_now(request)
    if user is None:
        return 401, "invalid token" if getattr(request.state, "auth", None) == "token" else "login required"
    return None if sees_us(user) else (403, US_ACCESS_DENIED_MSG)


def _asks_beyond_india(scope: Scope) -> bool:
    query = scope.get("query_string", b"").decode("latin-1")
    return any(key == PARAM and value != IN.query for key, value in parse_qsl(query, keep_blank_values=True))


class UsAnswerGuard:
    """No US answer (or refusal) in a shared cache, and none to an account that lost its access while waiting."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        state = scope.setdefault("state", {})
        asked = _asks_beyond_india(scope)
        replaced = False

        async def guarded(message: Message) -> None:
            nonlocal replaced
            if replaced:
                return
            if message["type"] != "http.response.start":
                await send(message)
                return
            recheck: Callable[[], tuple[int, str] | None] | None = state.get(_RECHECK)
            refusal = await run_in_threadpool(recheck) if recheck is not None else None
            headers = MutableHeaders(scope=message)
            if asked or recheck is not None:
                headers["Cache-Control"] = "private, no-store"
            if refusal is None:
                await send(message)
                return
            replaced = True
            status, detail = refusal
            body = json.dumps({"detail": detail}).encode()
            message["status"] = status
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(body))
            await send(message)
            await send({"type": "http.response.body", "body": body})

        await self.app(scope, receive, guarded)
