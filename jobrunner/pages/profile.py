"""Dashboard profile API routes (/api/me/*) and public viewer self-registration (/ui/signup*)."""

import hmac
import json
import secrets
from typing import Any, Optional, Type, TypeVar
from urllib.parse import parse_qs

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import BaseModel, ValidationError
from starlette.concurrency import run_in_threadpool

from jobrunner.auth import (
    CSRF_ERROR_MSG,
    INVALID_REQUEST_MSG,
    MAX_ACCOUNT_BODY_BYTES,
    ORIGIN_ERROR_MSG,
    OUTCOME_FAILURE,
    OUTCOME_NEITHER,
    OUTCOME_SUCCESS,
    client_ip_key,
    make_ui_need,
    origin_allowed,
    read_bounded_body,
    require_strict_json_write,
    require_strict_ui_scope_and_user,
    ui_csrf_token,
)
from jobrunner.db import AccessRequestRow
from jobrunner.host_policy import NOT_FOUND_MSG, is_dashboard_host, is_public_host
from jobrunner.pages import Web
from jobrunner.platform.schemas import (
    AccessRequestIn,
    AccessRequestOut,
    EmailIn,
    EmptyBodyIn,
    OkOut,
    PasswordChangeIn,
    ProfileOut,
)
from jobrunner.returnto import safe_return_url
from jobrunner.ui_session import SCOPE_UI, ui_session
from jobrunner.users import (
    ADMIN_MANAGED_MSG,
    DailySignupLimitError,
    EmailRequiredError,
    InvalidRoleRequestError,
    PASSWORD_RULES_MSG,
    PasswordBusyError,
    PendingEmailChangeError,
    PendingRequestExistsError,
    SIGNUP_FULL_MSG,
    STALE_CREDENTIAL_MSG,
    STALE_REQUEST_MSG,
    TOO_MANY_ATTEMPTS_MSG,
    EMAIL_PENDING_MSG,
    EMAIL_REQUIRED_MSG,
    HIGHER_ROLE_MSG,
    PENDING_EXISTS_MSG,
    WRONG_CURRENT_MSG,
    StaleAccountError,
    StaleRequestError,
    check_password_rules,
)

MISMATCH_MSG = "The passwords don't match."
_ModelT = TypeVar("_ModelT", bound=BaseModel)


def _reject_json_constant(_value: str) -> Any:
    raise ValueError("Invalid JSON constant")


def _parse_strict_json(raw: bytes, model: Type[_ModelT]) -> _ModelT:
    try:
        decoded = raw.decode("utf-8")
        data = json.loads(decoded, parse_constant=_reject_json_constant)
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return model.model_validate(data, strict=True)
    except (UnicodeDecodeError, ValueError, ValidationError, RecursionError):
        raise HTTPException(status_code=422, detail=INVALID_REQUEST_MSG) from None


def _request_out(row: Optional[AccessRequestRow]) -> Optional[AccessRequestOut]:
    if row is None:
        return None
    return AccessRequestOut(
        id=str(row.id),
        requested_role=row.requested_role,  # type: ignore[arg-type]
        reason=row.reason,
        status=row.status,  # type: ignore[arg-type]
        created_at=row.created_at,
    )


def _parse_request_id(raw: str) -> Optional[int]:
    if not raw or not raw.isascii() or not raw.isdigit():
        return None
    value = int(raw)
    return value if value >= 1 else None


def _dashboard_origins(request: Request, web: Web) -> tuple[str, ...]:
    if is_dashboard_host(request):
        host = request.scope.get("finaimine_host")
        return (f"https://{host}",) if host else ()
    return web.settings.return_origins


def _dashboard_default_url(request: Request, web: Web) -> Optional[str]:
    if is_dashboard_host(request):
        host = request.scope.get("finaimine_host")
        return f"https://{host}/" if host else None
    return f"{web.settings.return_origins[0]}/" if web.settings.return_origins else None


def _signed_in_redirect(request: Request, web: Web, raw_next: Optional[str]) -> RedirectResponse:
    origins = _dashboard_origins(request, web)
    target = safe_return_url(raw_next, origins) or _dashboard_default_url(request, web) or "/ui/login"
    return RedirectResponse(target, status_code=303)


def _render_signup(
    request: Request,
    web: Web,
    status_code: int = 200,
    *,
    next_url: Optional[str] = None,
    username: str = "",
    email: str = "",
    error: Optional[str] = None,
):
    return web.render(
        request,
        "signup.html",
        status_code,
        csrf=ui_csrf_token(request),
        app_label="DASHBOARD",
        next=next_url,
        username=username,
        email=email,
        error=error,
    )


def _require_db_user_write(request: Request) -> None:
    if request.state.user.from_env:
        raise HTTPException(status_code=403, detail=ADMIN_MANAGED_MSG)


def register(app: FastAPI, web: Web) -> None:
    users = web.users
    settings = web.settings
    ui_need = make_ui_need(users)
    profile_read = [*ui_need("viewer"), Depends(require_strict_ui_scope_and_user)]
    profile_write = [
        *ui_need("viewer"),
        Depends(require_strict_ui_scope_and_user),
        Depends(require_strict_json_write),
    ]

    # ------------------------------------------------------------ public signup
    @app.get("/ui/signup-enabled")
    def signup_enabled():
        return {"enabled": bool(settings.signup_enabled)}

    @app.get("/ui/signup")
    def signup_page(request: Request):
        if not settings.signup_enabled:
            return JSONResponse({"detail": NOT_FOUND_MSG}, status_code=404)
        current = users.resolve_readonly(ui_session(request), scope=SCOPE_UI)
        if current is not None:
            return _signed_in_redirect(request, web, request.query_params.get("next"))
        next_url = safe_return_url(request.query_params.get("next"), _dashboard_origins(request, web))
        return _render_signup(request, web, next_url=next_url)

    @app.post("/ui/signup")
    async def signup_submit(request: Request):
        if not settings.signup_enabled:
            return JSONResponse({"detail": NOT_FOUND_MSG}, status_code=404)
        sess = ui_session(request)
        if sess is None:
            raise RuntimeError("UI session middleware is not configured")
        if users.resolve_readonly(sess, scope=SCOPE_UI) is not None:
            return _signed_in_redirect(request, web, request.query_params.get("next"))

        media_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
        if media_type != "application/x-www-form-urlencoded":
            return _render_signup(request, web, 400, error=INVALID_REQUEST_MSG)

        try:
            raw_body = await read_bounded_body(request, MAX_ACCOUNT_BODY_BYTES)
        except HTTPException as exc:
            return _render_signup(request, web, exc.status_code, error=str(exc.detail))

        if not origin_allowed(request):
            if "application/json" in request.headers.get("accept", "").lower():
                return JSONResponse({"detail": ORIGIN_ERROR_MSG}, status_code=403)
            return _render_signup(request, web, 403, error=ORIGIN_ERROR_MSG)

        try:
            parsed = parse_qs(raw_body.decode("utf-8"), keep_blank_values=True, max_num_fields=20)
        except (UnicodeDecodeError, ValueError):
            return _render_signup(request, web, 400, error=INVALID_REQUEST_MSG)

        def field(name: str) -> str:
            values = parsed.get(name)
            return values[0] if values else ""

        expected_csrf = sess.get("csrf")
        sent_csrf = request.headers.get("X-CSRF-Token") or field("csrf_token")
        if not expected_csrf or not sent_csrf or not hmac.compare_digest(sent_csrf, str(expected_csrf)):
            if "application/json" in request.headers.get("accept", "").lower():
                return JSONResponse({"detail": CSRF_ERROR_MSG}, status_code=403)
            return _render_signup(request, web, 403, error=CSRF_ERROR_MSG)

        origins = _dashboard_origins(request, web)
        next_url = safe_return_url(field("next"), origins)
        username = field("username")
        email = field("email")
        password = field("password")
        confirm = field("confirm")

        ip = client_ip_key(request, settings.client_ip_header)
        if web.signup_limiter is not None and not web.signup_limiter.allow(ip):
            return _render_signup(
                request, web, 429, next_url=next_url, username=username, email=email, error=TOO_MANY_ATTEMPTS_MSG
            )

        if password != confirm:
            return _render_signup(
                request, web, 400, next_url=next_url, username=username, email=email, error=MISMATCH_MSG
            )

        try:
            user, epoch = await run_in_threadpool(users.signup, username, password, email)
        except DailySignupLimitError:
            return _render_signup(
                request, web, 429, next_url=next_url, username=username, email=email, error=SIGNUP_FULL_MSG
            )
        except PasswordBusyError:
            return _render_signup(
                request, web, 429, next_url=next_url, username=username, email=email, error=TOO_MANY_ATTEMPTS_MSG
            )
        except ValueError as exc:
            return _render_signup(
                request, web, 400, next_url=next_url, username=username, email=email, error=str(exc)
            )

        sess.clear()
        new_session = users.session_for(user, scope=SCOPE_UI, epoch=epoch)
        new_session["csrf"] = secrets.token_urlsafe(32)
        sess.update(new_session)
        target = next_url or _dashboard_default_url(request, web) or "/ui/login"
        return RedirectResponse(target, status_code=303)

    # ------------------------------------------------------------ /api/me profile
    @app.get("/api/me/profile", response_model=ProfileOut, dependencies=profile_read)
    def get_profile(request: Request) -> ProfileOut:
        user = request.state.user
        if user.from_env:
            return ProfileOut(username=user.name, role="admin", email=None, access_request=None)
        rec = users.get(user.name)
        if rec is None or rec.disabled:
            raise HTTPException(status_code=401, detail="login required")
        latest = users.latest_access_request(user.name)
        return ProfileOut(
            username=rec.username,
            role=rec.role,  # type: ignore[arg-type]
            email=rec.email,
            access_request=_request_out(latest),
        )

    @app.put("/api/me/email", response_model=OkOut, dependencies=profile_write)
    async def put_email(request: Request) -> OkOut:
        _require_db_user_write(request)
        raw = await read_bounded_body(request, MAX_ACCOUNT_BODY_BYTES)
        body = _parse_strict_json(raw, EmailIn)
        sess = ui_session(request)
        epoch = str(sess.get("epoch", "")) if sess is not None else ""
        try:
            await run_in_threadpool(users.set_own_email, request.state.user.name, epoch, body.email)
        except PendingEmailChangeError:
            raise HTTPException(status_code=409, detail=EMAIL_PENDING_MSG) from None
        except StaleAccountError:
            raise HTTPException(status_code=409, detail=STALE_CREDENTIAL_MSG) from None
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        return OkOut()

    @app.post("/api/me/password", response_model=OkOut, dependencies=profile_write)
    async def change_password(request: Request) -> OkOut:
        _require_db_user_write(request)
        raw = await read_bounded_body(request, MAX_ACCOUNT_BODY_BYTES)
        body = _parse_strict_json(raw, PasswordChangeIn)
        try:
            check_password_rules(body.new)
        except ValueError:
            raise HTTPException(status_code=400, detail=PASSWORD_RULES_MSG) from None
        if body.new != body.confirm:
            raise HTTPException(status_code=400, detail=MISMATCH_MSG)

        user = request.state.user
        sess = ui_session(request)
        epoch = str(sess.get("epoch", "")) if sess is not None else ""
        ip = client_ip_key(request, settings.client_ip_header)
        public = is_public_host(request)
        limiter = web.login_limiter
        if limiter is not None and not limiter.reserve(ip, user.name, public_host=public, admin_name=settings.username):
            raise HTTPException(status_code=429, detail=TOO_MANY_ATTEMPTS_MSG)
        outcome = OUTCOME_NEITHER
        try:
            new_epoch = await run_in_threadpool(
                users.verify_current_and_change_password,
                user,
                body.current,
                body.new,
                expected_epoch=epoch,
            )
            outcome = OUTCOME_SUCCESS
        except PasswordBusyError:
            raise HTTPException(status_code=429, detail=TOO_MANY_ATTEMPTS_MSG) from None
        except StaleAccountError:
            raise HTTPException(status_code=409, detail=STALE_CREDENTIAL_MSG) from None
        except ValueError as exc:
            if str(exc) == WRONG_CURRENT_MSG:
                outcome = OUTCOME_FAILURE
                raise HTTPException(status_code=400, detail=WRONG_CURRENT_MSG) from None
            raise HTTPException(status_code=400, detail=str(exc)) from None
        finally:
            if limiter is not None:
                limiter.finish(ip, user.name, outcome=outcome, public_host=public, admin_name=settings.username)

        if sess is None:
            raise RuntimeError("UI session middleware is not configured")
        sess.clear()
        new_session = users.session_for(user, scope=SCOPE_UI, epoch=new_epoch)
        new_session["csrf"] = secrets.token_urlsafe(32)
        sess.update(new_session)
        return OkOut()

    @app.post("/api/me/access-requests", response_model=OkOut, dependencies=profile_write)
    async def create_access_request(request: Request) -> OkOut:
        _require_db_user_write(request)
        raw = await read_bounded_body(request, MAX_ACCOUNT_BODY_BYTES)
        body = _parse_strict_json(raw, AccessRequestIn)
        sess = ui_session(request)
        epoch = str(sess.get("epoch", "")) if sess is not None else ""
        try:
            await run_in_threadpool(
                users.create_access_request,
                request.state.user.name,
                epoch,
                body.requested_role,
                body.reason,
            )
        except InvalidRoleRequestError:
            raise HTTPException(status_code=400, detail=HIGHER_ROLE_MSG) from None
        except EmailRequiredError:
            raise HTTPException(status_code=400, detail=EMAIL_REQUIRED_MSG) from None
        except PendingRequestExistsError:
            raise HTTPException(status_code=409, detail=PENDING_EXISTS_MSG) from None
        except StaleAccountError:
            raise HTTPException(status_code=409, detail=STALE_CREDENTIAL_MSG) from None
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        return OkOut()

    @app.post("/api/me/access-requests/{request_id}/withdraw", response_model=OkOut, dependencies=profile_write)
    async def withdraw_access_request(request: Request, request_id: str) -> OkOut:
        _require_db_user_write(request)
        raw = await read_bounded_body(request, MAX_ACCOUNT_BODY_BYTES)
        _parse_strict_json(raw, EmptyBodyIn)
        parsed_id = _parse_request_id(request_id)
        if parsed_id is None:
            raise HTTPException(status_code=409, detail=STALE_REQUEST_MSG)
        sess = ui_session(request)
        epoch = str(sess.get("epoch", "")) if sess is not None else ""
        try:
            await run_in_threadpool(
                users.withdraw_access_request,
                request.state.user.name,
                epoch,
                parsed_id,
            )
        except StaleAccountError:
            raise HTTPException(status_code=409, detail=STALE_CREDENTIAL_MSG) from None
        except StaleRequestError:
            raise HTTPException(status_code=409, detail=STALE_REQUEST_MSG) from None
        return OkOut()
