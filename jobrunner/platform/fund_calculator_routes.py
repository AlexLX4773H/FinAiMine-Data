"""FastAPI routes for the Funds Calculator (/api/funds/calculator/*)."""

from datetime import date, datetime
import json
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from config import store as config_store
from config.markets import IN
from jobrunner.auth import check_expected_user, make_platform_need, origin_allowed
from jobrunner.country import india_only
from jobrunner.platform.fund_calculator import (
    CalculatorBadRequest,
    CalculatorRateLimited,
    CalculatorUnknownScheme,
    FundCalculatorService,
    search_schemes,
)
from jobrunner.platform.fund_calculator_schemas import (
    CalculatorNavRequest,
    CalculatorNavResponse,
    CalculatorSearchResponse,
)
from jobrunner.platform.universe import Universe, load_universe
from jobrunner.platform.warehouse import Warehouse
from jobrunner.pages import Web

MAX_NAV_BODY_BYTES = 4 * 1024


def _get_warehouse(request: Request) -> Warehouse:
    return request.app.state.warehouse


def _get_universe(request: Request) -> Universe:
    root = request.app.state.config_store_path
    if root is None:
        root = config_store.root(market=IN)
    return load_universe(root, _get_warehouse(request))


def _today_ist() -> date:
    return datetime.now(ZoneInfo("Asia/Kolkata")).date()


def _get_service(request: Request) -> FundCalculatorService:
    return request.app.state.fund_calculator_service


def _require_json_write(request: Request) -> None:
    media_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if media_type != "application/json":
        raise HTTPException(415, "Send JSON.")
    if not origin_allowed(request):
        raise HTTPException(403, "Origin not allowed.")
    check_expected_user(request)


def _declared_length(request: Request) -> int:
    try:
        return int(request.headers.get("content-length", "0"))
    except ValueError:
        raise HTTPException(400, "Bad Content-Length.") from None


def register_fund_calculator(app: FastAPI, web: Web) -> None:
    """Register /api/funds/calculator/search and /api/funds/calculator/nav."""
    if not hasattr(app.state, "fund_calculator_service"):
        app.state.fund_calculator_service = FundCalculatorService()

    platform_need = make_platform_need(web.users)
    signed_in = [*platform_need("viewer"), Depends(india_only)]
    json_write = [*signed_in, Depends(_require_json_write)]

    @app.get(
        "/api/funds/calculator/search",
        response_model=CalculatorSearchResponse,
        dependencies=signed_in,
    )
    def calculator_search(
        q: str = Query(..., min_length=2, max_length=80),
        limit: int = Query(20, ge=1, le=30),
        wh: Warehouse = Depends(_get_warehouse),
        uni: Universe = Depends(_get_universe),
    ) -> CalculatorSearchResponse:
        try:
            return search_schemes(wh, uni, q, limit=limit)
        except CalculatorBadRequest as exc:
            raise HTTPException(422, str(exc)) from None

    @app.post(
        "/api/funds/calculator/nav",
        response_model=CalculatorNavResponse,
        dependencies=json_write,
    )
    async def calculator_nav(
        request: Request,
        wh: Warehouse = Depends(_get_warehouse),
        uni: Universe = Depends(_get_universe),
        service: FundCalculatorService = Depends(_get_service),
        today: date = Depends(_today_ist),
    ):
        if _declared_length(request) > MAX_NAV_BODY_BYTES:
            raise HTTPException(413, "Request body is too large.")
        chunks: list[bytes] = []
        received = 0
        async for chunk in request.stream():
            received += len(chunk)
            if received > MAX_NAV_BODY_BYTES:
                raise HTTPException(413, "Request body is too large.")
            chunks.append(chunk)
        raw = b"".join(chunks)

        try:
            body = CalculatorNavRequest.model_validate(json.loads(raw), strict=True)
        except (ValueError, ValidationError):
            raise HTTPException(422, "Send {codes, start, end} with 1 or 2 scheme codes and YYYY-MM-DD dates.") from None

        account_id = request.state.user.account_id
        try:
            return await run_in_threadpool(
                service.fetch_nav,
                wh,
                uni,
                codes=body.codes,
                start_str=body.start,
                end_str=body.end,
                today=today,
                account_id=account_id,
            )
        except CalculatorRateLimited as exc:
            return JSONResponse(
                {"detail": str(exc)},
                status_code=429,
                headers={"Retry-After": str(exc.retry_after_s)},
            )
        except CalculatorUnknownScheme as exc:
            raise HTTPException(404, str(exc)) from None
        except CalculatorBadRequest as exc:
            raise HTTPException(422, str(exc)) from None
