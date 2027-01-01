"""Non-chat platform API routes mounted directly on the job runner app (port 8090).

Serves /api/me, /api/me/state/{key}, /api/market/overview, /api/search, /api/stocks*,
/api/index/*/history, /api/news, /api/predictions/* and /api/funds* using jobrunner's local
session cookie (no whoami hop, no API tokens), local Delta warehouse, local config store, and
per-user SQLite state under settings.state_dir.

Market data comes from the country in ``market=in|us`` (India when left out), which ``jobrunner.country``
reads, checks and turns into that country's tables. Funds are India's alone.
"""

import json
from datetime import date
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from config import store as config_store
from config.markets import IN
from jobrunner.auth import (check_expected_account, check_expected_user, make_platform_need,
                            origin_allowed as _auth_origin_allowed)
from jobrunner.config import Settings
from jobrunner.country import Country, country, india_only, require_us, today_ist, us_country
from jobrunner.host_policy import is_dashboard_host
from jobrunner.pages import Web
from jobrunner.ui_session import SCOPE_UI, SESSION_SCOPE_HEADER
from jobrunner.platform.company_financials import build_financial_performance, build_shareholding
from jobrunner.platform.fund_calculator_routes import register_fund_calculator
from jobrunner.platform.funds import build_fund_detail, build_fund_nav, build_funds_response
from jobrunner.platform.market import build_market_overview
from jobrunner.platform.news import BadCursor, query_news
from jobrunner.platform.predictions import (
    UnknownPredictionParam,
    get_board,
    get_latest,
    get_stock_predictions,
)
from jobrunner.platform.scores import build_stock_scores_response
from jobrunner.platform.schemas import (
    FinancialPerformanceResponse,
    FundDetail,
    FundNav,
    FundsResponse,
    IndexHistory,
    MarketOverview,
    Me,
    NewsResponse,
    PredictionsBoard,
    PredictionsLatest,
    SearchResponse,
    Sentiment,
    ShareholdingResponse,
    StateOut,
    StatePutIn,
    StatePutOut,
    StockDetail,
    StockHistory,
    StockIntraday,
    StockPredictionsResponse,
    StockScoresResponse,
    StocksResponse,
    USShareholdingResponse,
)
from jobrunner.platform.search import search
from jobrunner.platform.state_store import (
    KEY_RE,
    MAX_VALUE_BYTES,
    MAX_VALUE_DEPTH,
    US_KEY_PREFIX,
    StateStore,
    VersionConflict,
    nesting_depth,
    serialise,
)
from jobrunner.platform.stock_rows import (
    build_detail,
    build_nifty_history,
    build_stock_history,
    build_stocks_response,
    load_snapshot,
    normalise_symbol,
)
from jobrunner.platform.universe import Universe, find_stock, load_universe
from jobrunner.platform.warehouse import Warehouse
from jobrunner.users import sees_predictions, sees_us

__all__ = ["PrivateNoStore", "register", "today_ist"]

PRIVATE_PATH = "/api/me"
PRIVATE_EXACT_PATHS = frozenset({
    "/api/whoami", "/api/market", "/api/stocks", "/login", "/switch-account", "/logout",
    "/users", "/partials/access-pending",
})
PRIVATE_PREFIXES = (
    "/api/me/", "/api/market/", "/api/stocks/", "/api/funds/calculator/", "/api/tracking/", "/api/predictions/",
    "/api/index/sp500/",
    "/ui/", "/account", "/users/",
)
MAX_BODY_BYTES = 512 * 1024
TOO_LARGE = "Saved state is too large."
BAD_BODY = "Send {value, version} with an integer version."
TOO_DEEP = "Saved state is nested too deeply."


class PrivateNoStore:
    """Keep user preferences, auth pages, whoami and tracking requests out of shared caches, including errors."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("path", "")
        is_private = (
            path == PRIVATE_PATH
            or path in PRIVATE_EXACT_PATHS
            or path == "/ui"
            or path.startswith(PRIVATE_PREFIXES)
        )
        if scope["type"] != "http" or not is_private:
            await self.app(scope, receive, send)
            return

        async def send_private(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["Cache-Control"] = "private, no-store"
            await send(message)

        await self.app(scope, receive, send_private)


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


async def _page_country(c: Country = Depends(country)) -> None:
    await c.request.app.state.page_data_worker.wait(c.market)


async def _page_us(c: Country = Depends(us_country)) -> None:
    await c.request.app.state.page_data_worker.wait(c.market)


async def get_warehouse(request: Request) -> Warehouse:
    await request.app.state.page_data_worker.wait(IN)
    return request.app.state.warehouse


def get_state_store(request: Request) -> StateStore:
    return request.app.state.state_store


def get_universe(request: Request, wh: Warehouse = Depends(get_warehouse)) -> Universe:
    root = request.app.state.config_store_path
    if root is None:
        root = config_store.root(market=IN)
    return load_universe(root, wh)


def own_origin(request: Request) -> str:
    """The origin this request was made to (scheme honors X-Forwarded-Proto when trusted by uvicorn)."""
    return f"{request.url.scheme}://{request.url.netloc}"


def origin_allowed(request: Request) -> bool:
    """Delegate to the shared origin check (exact own HTTPS Origin on public hosts, return_origins internally)."""
    return _auth_origin_allowed(request)


def require_json_write(request: Request) -> None:
    """Refuse cross-site writes before the endpoint touches the body.

    Other apps on the same host count as same-site, so SameSite cookies don't stop them, and a
    ``text/plain`` request skips the CORS preflight. Requiring JSON and a known Origin closes both.
    Declare it after the session check, so signing in is checked first.
    """
    media_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if media_type != "application/json":
        raise HTTPException(415, "Send JSON.")
    if not origin_allowed(request):
        raise HTTPException(403, "Origin not allowed.")
    check_expected_user(request)
    check_expected_account(request)


def _check_key(key: str, request: Request) -> None:
    if not KEY_RE.fullmatch(key):
        raise HTTPException(400, "Unknown state key.")
    if key.startswith(US_KEY_PREFIX):
        require_us(request)


def _declared_length(request: Request) -> int:
    try:
        return int(request.headers.get("content-length", "0"))
    except ValueError:
        raise HTTPException(400, "Bad Content-Length.") from None


def _not_tracked_stock(symbol: str) -> HTTPException:
    return HTTPException(404, f"FinAiMine doesn't track {normalise_symbol(symbol)}.")


def _not_tracked_fund(code: str) -> HTTPException:
    return HTTPException(404, f"FinAiMine doesn't track {code}.")


def register(app: FastAPI, web: Web) -> None:
    platform_need = make_platform_need(web.users)
    signed_in = platform_need("viewer")
    json_write = [*platform_need("viewer"), Depends(require_json_write)]
    of_country = [*platform_need("viewer"), Depends(_page_country)]
    of_us = [*platform_need("viewer"), Depends(_page_us)]
    of_india = [*platform_need("viewer"), Depends(india_only)]

    # ------------------------------------------------------------ /api/me and saved UI state
    def _workspace_url(request: Request, user, settings: Settings) -> str | None:
        if is_dashboard_host(request):
            if user.can("contributor") and settings.data_url:
                return f"{settings.data_url}/"
            return None
        if not user.can("reader"):
            return None
        scope_header = request.headers.get(SESSION_SCOPE_HEADER, "").strip().lower()
        return "/workspace/" if scope_header == SCOPE_UI else "/"

    @app.get("/api/me", response_model=Me, dependencies=signed_in)
    def me(request: Request, settings: Settings = Depends(get_settings)) -> Me:
        user = request.state.user
        return Me(
            username=user.name,
            role=user.role,
            predictions=sees_predictions(user, settings),
            workspace_url=_workspace_url(request, user, settings),
            account_id=user.account_id,
            us_access=sees_us(user),
        )

    @app.get("/api/me/state/{key:path}", responses={200: {"model": StateOut}}, dependencies=signed_in)
    def get_state(
        key: str,
        request: Request,
        store: StateStore = Depends(get_state_store),
    ) -> Response:
        check_expected_user(request)
        check_expected_account(request)
        _check_key(key, request)
        value_json, version = store.get_json(request.state.user.name, key)
        # The stored text goes out as it is: pydantic would re-serialise the value and give up on deep nesting.
        body = f'{{"key":{json.dumps(key)},"value":{value_json},"version":{version}}}'
        return Response(body, media_type="application/json")

    @app.put(
        "/api/me/state/{key:path}",
        response_model=StatePutOut,
        responses={409: {"model": StateOut}},
        dependencies=json_write,
    )
    async def put_state(
        key: str,
        request: Request,
        store: StateStore = Depends(get_state_store),
    ):
        _check_key(key, request)
        if _declared_length(request) > MAX_BODY_BYTES:
            raise HTTPException(413, TOO_LARGE)
        chunks: list[bytes] = []
        received = 0
        async for chunk in request.stream():  # no Content-Length, e.g. a chunked upload: stop at the limit
            received += len(chunk)
            if received > MAX_BODY_BYTES:
                raise HTTPException(413, TOO_LARGE)
            chunks.append(chunk)
        raw = b"".join(chunks)

        try:
            body = StatePutIn.model_validate(json.loads(raw), strict=True)
        except RecursionError:  # the JSON parser's own nesting limit
            raise HTTPException(422, TOO_DEEP) from None
        except (ValueError, ValidationError):
            raise HTTPException(422, BAD_BODY) from None
        if body.version < 0:
            raise HTTPException(422, BAD_BODY)
        if nesting_depth(body.value) > MAX_VALUE_DEPTH:
            raise HTTPException(422, TOO_DEEP)
        try:
            serialised = serialise(body.value)
        except ValueError:  # NaN or infinity
            raise HTTPException(422, BAD_BODY) from None
        if len(serialised) > MAX_VALUE_BYTES:
            raise HTTPException(413, TOO_LARGE)

        username = request.state.user.name
        try:
            version = await run_in_threadpool(store.put, username, key, body.value, body.version)
        except VersionConflict as conflict:
            return JSONResponse({"key": key, "value": conflict.value, "version": conflict.version}, status_code=409)
        return StatePutOut(key=key, version=version)

    # ------------------------------------------------------------ /api/market
    @app.get("/api/market/overview", response_model=MarketOverview, dependencies=of_country)
    def market_overview(
        request: Request,
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> MarketOverview:
        return build_market_overview(
            c.warehouse, c.universe, settings, include_predictions=sees_predictions(request.state.user, settings)
        )

    # ------------------------------------------------------------ /api/search
    @app.get("/api/search", response_model=SearchResponse, dependencies=of_country)
    def search_all(
        q: str | None = Query(None, max_length=100),
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> SearchResponse:
        return search(c.warehouse, c.universe, settings, q)

    # ------------------------------------------------------------ /api/stocks
    @app.get("/api/stocks", response_model=StocksResponse, dependencies=of_country)
    def list_stocks(
        request: Request,
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> StocksResponse:
        return build_stocks_response(
            c.warehouse, c.universe, settings, include_predictions=sees_predictions(request.state.user, settings)
        )

    @app.get("/api/stocks/{symbol}", response_model=StockDetail, dependencies=of_country)
    def stock_detail(
        symbol: str,
        request: Request,
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> StockDetail:
        detail = build_detail(
            c.warehouse, c.universe, settings, symbol, include_predictions=sees_predictions(request.state.user, settings)
        )
        if detail is None:
            raise _not_tracked_stock(symbol)
        return detail

    @app.get("/api/stocks/{symbol}/history", response_model=StockHistory, dependencies=of_country)
    def stock_history(
        symbol: str,
        start: date | None = Query(None, alias="from"),
        end: date | None = Query(None, alias="to"),
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> StockHistory:
        history = build_stock_history(c.warehouse, c.universe, settings, symbol, start, end)
        if history is None:
            raise _not_tracked_stock(symbol)
        return history

    @app.get("/api/stocks/{symbol}/intraday", response_model=StockIntraday, dependencies=of_country)
    def stock_intraday(
        symbol: str,
        sessions: int = Query(1),
        c: Country = Depends(country),
    ) -> StockIntraday:
        if sessions not in (1, 2, 5):
            raise HTTPException(422, "sessions must be 1, 2, or 5")
        stock = find_stock(c.universe, symbol, c.market)
        if stock is None:
            raise _not_tracked_stock(symbol)
        return c.live.get(stock.ticker, sessions, symbol=stock.symbol)

    @app.get(
        "/api/stocks/{symbol}/shareholding",
        response_model=ShareholdingResponse | USShareholdingResponse,
        dependencies=of_country,
    )
    def stock_shareholding(
        symbol: str,
        limit: int = Query(20, ge=1, le=48),
        c: Country = Depends(country),
    ) -> ShareholdingResponse | USShareholdingResponse:
        result = build_shareholding(c.warehouse, c.universe, symbol, limit=limit)
        if result is None:
            raise _not_tracked_stock(symbol)
        return result

    @app.get(
        "/api/stocks/{symbol}/financial-performance",
        response_model=FinancialPerformanceResponse,
        dependencies=of_country,
    )
    def stock_financial_performance(
        symbol: str,
        c: Country = Depends(country),
    ) -> FinancialPerformanceResponse:
        result = build_financial_performance(c.warehouse, c.universe, symbol)
        if result is None:
            raise _not_tracked_stock(symbol)
        return result

    @app.get(
        "/api/stocks/{symbol}/scores",
        response_model=StockScoresResponse,
        dependencies=of_country,
    )
    def stock_scores(
        symbol: str,
        c: Country = Depends(country),
    ) -> StockScoresResponse:
        as_of = load_snapshot(c.warehouse).as_of
        result = build_stock_scores_response(c.warehouse, c.universe, symbol, as_of=as_of)
        if result is None:
            raise _not_tracked_stock(symbol)
        return result

    # ------------------------------------------------------------ /api/index
    @app.get("/api/index/nifty50/history", response_model=IndexHistory, dependencies=signed_in)
    def nifty_history(
        start: date | None = Query(None, alias="from"),
        end: date | None = Query(None, alias="to"),
        wh: Warehouse = Depends(get_warehouse),
    ) -> IndexHistory:
        return build_nifty_history(wh, start, end)

    @app.get("/api/index/sp500/history", response_model=IndexHistory, dependencies=of_us)
    def sp500_history(
        start: date | None = Query(None, alias="from"),
        end: date | None = Query(None, alias="to"),
        c: Country = Depends(us_country),
    ) -> IndexHistory:
        return build_nifty_history(c.warehouse, start, end)

    # ------------------------------------------------------------ /api/news
    @app.get("/api/news", response_model=NewsResponse, dependencies=of_country)
    def news(
        symbols: str | None = None,
        sentiment: Sentiment | Literal[""] | None = None,
        source: str | None = None,
        start: date | None = Query(None, alias="from"),
        end: date | None = Query(None, alias="to"),
        cursor: str | None = None,
        limit: int = Query(30, ge=1, le=100),
        c: Country = Depends(country),
    ) -> NewsResponse:
        try:
            return query_news(
                c.warehouse, c.universe,
                symbols=(symbols or "").split(","), sentiment=sentiment, source=source,
                start=start, end=end, cursor=cursor, limit=limit, today=c.today,
            )
        except BadCursor:
            raise HTTPException(400, "Bad cursor.") from None

    # ------------------------------------------------------------ /api/funds (India only)
    @app.get("/api/funds", response_model=FundsResponse, dependencies=of_india)
    def list_funds(
        wh: Warehouse = Depends(get_warehouse),
        uni: Universe = Depends(get_universe),
    ) -> FundsResponse:
        return build_funds_response(wh, uni)

    register_fund_calculator(app, web)

    @app.get("/api/funds/{code}", response_model=FundDetail, dependencies=of_india)
    def fund_detail(
        code: str,
        wh: Warehouse = Depends(get_warehouse),
        uni: Universe = Depends(get_universe),
    ) -> FundDetail:
        detail = build_fund_detail(wh, uni, code)
        if detail is None:
            raise _not_tracked_fund(code)
        return detail

    @app.get("/api/funds/{code}/nav", response_model=FundNav, dependencies=of_india)
    def fund_nav(
        code: str,
        start: date | None = Query(None, alias="from"),
        end: date | None = Query(None, alias="to"),
        wh: Warehouse = Depends(get_warehouse),
        uni: Universe = Depends(get_universe),
    ) -> FundNav:
        nav = build_fund_nav(wh, uni, code, start, end)
        if nav is None:
            raise _not_tracked_fund(code)
        return nav

    # ------------------------------------------------------------ /api/predictions
    def _require_predictions(request: Request, settings: Settings) -> None:
        if not sees_predictions(request.state.user, settings):
            raise HTTPException(403, "Predictions are not enabled for this account.")

    @app.get("/api/predictions/board", response_model=PredictionsBoard, dependencies=of_country)
    def predictions_board(
        request: Request,
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> PredictionsBoard:
        _require_predictions(request, settings)
        return get_board(c.warehouse)

    @app.get("/api/predictions/latest", response_model=PredictionsLatest, dependencies=of_country)
    def predictions_latest(
        request: Request,
        model: str | None = None,
        horizon: str | None = None,
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> PredictionsLatest:
        _require_predictions(request, settings)
        try:
            return get_latest(c.warehouse, c.universe, model=model, horizon=horizon)
        except UnknownPredictionParam as exc:
            raise HTTPException(422, str(exc)) from None

    @app.get("/api/predictions/stocks/{symbol}", response_model=StockPredictionsResponse, dependencies=of_country)
    def predictions_stock(
        symbol: str,
        request: Request,
        model: str | None = None,
        horizon: str | None = None,
        c: Country = Depends(country),
        settings: Settings = Depends(get_settings),
    ) -> StockPredictionsResponse:
        _require_predictions(request, settings)
        try:
            result = get_stock_predictions(c.warehouse, c.universe, symbol, model=model, horizon=horizon)
        except UnknownPredictionParam as exc:
            raise HTTPException(422, str(exc)) from None
        if result is None:
            raise _not_tracked_stock(symbol)
        return result
