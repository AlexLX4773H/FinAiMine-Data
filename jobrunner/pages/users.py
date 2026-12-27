"""The Users page (admin: users, access requests, API tokens) and the Account page."""

import html
import secrets
from typing import Optional
from urllib.parse import quote

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response
from markupsafe import Markup
from starlette.concurrency import run_in_threadpool

from jobrunner import tokens
from jobrunner.auth import OUTCOME_FAILURE, OUTCOME_NEITHER, OUTCOME_SUCCESS, client_ip_key
from jobrunner.config import normalize_username
from jobrunner.db import StaleAccountError, StaleRequestError, TrackingDetachError, UserRecord
from jobrunner.host_policy import is_public_host
from jobrunner.pages import Web
from jobrunner.ui_session import SCOPE_WORKSPACE
from jobrunner.users import (
    DB_ROLES,
    PASSWORD_RULES_MSG,
    PasswordBusyError,
    ROLE_LABELS,
    STALE_CREDENTIAL_MSG,
    STALE_REQUEST_MSG,
    TOKEN_ROLES,
    TOO_MANY_ATTEMPTS_MSG,
    WRONG_CURRENT_MSG,
    check_password_rules,
)

ENV_ADMIN_MSG = "The admin is set in deploy/casaos/.env."
MISMATCH_MSG = "The passwords don't match."
CONTRIBUTOR_OPTION = "Contributor — can run any code; give only to people you'd trust as admin"


def _shown(message: str) -> Markup:
    """Fixed copy as element text: its quotes stay as written (the message holds no user input)."""
    return Markup(html.escape(message, quote=False))


def _parse_request_id(raw: str) -> Optional[int]:
    if not raw or not raw.isascii() or not raw.isdigit():
        return None
    value = int(raw)
    return value if value >= 1 else None


def register(app: FastAPI, web: Web) -> None:
    users, settings = web.users, web.settings
    role_options = [(role, CONTRIBUTOR_OPTION if role == "contributor" else ROLE_LABELS[role]) for role in DB_ROLES]
    token_role_options = [(role, ROLE_LABELS[role]) for role in TOKEN_ROLES]

    def users_page(request: Request, status_code: int = 200, error: Optional[str] = None,
                   new_token: Optional[tuple] = None, token_form: Optional[dict] = None, **form):
        jupyter = request.query_params.get("jupyter", "")
        pending_requests = users.list_pending_access_requests()
        response = web.render(
            request, "users.html", status_code, active="/users", rows=users.list(),
            admin_name=settings.username, role_options=role_options, jupyter=jupyter,
            error=_shown(error) if error else None, form=form, api_tokens=tokens.list_tokens(web.db),
            token_role_options=token_role_options, new_token=new_token, token_form=token_form or {},
            pending_requests=pending_requests, access_pending_count=len(pending_requests),
        )
        response.headers["Cache-Control"] = "private, no-store"
        return response

    def account_page(request: Request, status_code: int = 200, error: Optional[str] = None):
        return web.render(request, "account.html", status_code, error=_shown(error) if error else None,
                          changed=request.query_params.get("changed") == "1")

    def is_admin(username: str) -> bool:
        try:
            return normalize_username(username) == settings.username
        except ValueError:
            return False

    def db_row(username: str) -> Optional[UserRecord]:
        try:
            name = normalize_username(username)
        except ValueError:
            return None
        return next((u for u in users.list() if u.username == name), None)

    def is_shadowed(username: str) -> bool:
        """True when the .env admin's name is also a DB user's: that row can't log in, so the admin may delete it."""
        return db_row(username) is not None

    def after(request: Request, failure: Optional[str], name: str = "", cuts_off_jupyter: bool = False,
              status_code: int = 400):
        """One answer for every action: the page with the error, or back to the page (303).
        Fetches made by htmx get plain text or an HX-Redirect instead."""
        htmx = bool(request.headers.get("HX-Request"))
        if failure:
            return PlainTextResponse(failure, status_code=status_code) if htmx else users_page(request, status_code, failure)
        target = f"/users?jupyter={quote(name)}" if cuts_off_jupyter else "/users"
        return Response(status_code=204, headers={"HX-Redirect": target}) if htmx \
            else RedirectResponse(target, status_code=303)

    def was_contributor(username: str) -> bool:
        """JupyterLab trusts a contributor's open tab until it restarts: say so when that role is taken away."""
        row = db_row(username)
        return row is not None and row.role == "contributor"

    # ------------------------------------------------------------ users (admin)
    @app.get("/users", dependencies=web.need("admin"))
    def users_get(request: Request):
        return users_page(request)

    @app.get("/partials/access-pending", dependencies=web.need("admin"))
    def access_pending_partial(request: Request):
        count = users.count_pending_access_requests()
        if count <= 0:
            response = HTMLResponse("")
        else:
            response = web.render(request, "partials/access_pending.html", access_pending_count=count)
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.post("/users/access-requests/{request_id}/approve", dependencies=web.need("admin", csrf=True))
    def approve_access_request(request: Request, request_id: str):
        parsed_id = _parse_request_id(request_id)
        if parsed_id is None:
            return after(request, STALE_REQUEST_MSG, status_code=409)
        try:
            users.approve_access_request(parsed_id)
        except StaleRequestError:
            return after(request, STALE_REQUEST_MSG, status_code=409)
        return after(request, None)

    @app.post("/users/access-requests/{request_id}/reject", dependencies=web.need("admin", csrf=True))
    def reject_access_request(request: Request, request_id: str):
        parsed_id = _parse_request_id(request_id)
        if parsed_id is None:
            return after(request, STALE_REQUEST_MSG, status_code=409)
        try:
            users.reject_access_request(parsed_id)
        except StaleRequestError:
            return after(request, STALE_REQUEST_MSG, status_code=409)
        return after(request, None)

    @app.post("/users", dependencies=web.need("admin", csrf=True))
    async def add_user(request: Request, username: str = Form(""), role: str = Form(""), password: str = Form(""),
                       confirm: str = Form(""), email: str = Form("")):
        try:
            if password != confirm:
                raise ValueError(MISMATCH_MSG)
            await run_in_threadpool(users.create, username, role, password, email=email)
        except PasswordBusyError:
            return users_page(request, 429, TOO_MANY_ATTEMPTS_MSG, username=username, role=role, email=email)
        except ValueError as e:
            return users_page(request, 400, str(e), username=username, role=role, email=email)
        return RedirectResponse("/users", status_code=303)

    @app.post("/users/{username}/role", dependencies=web.need("admin", csrf=True))
    def set_role(request: Request, username: str, role: str = Form("")):
        if is_admin(username):
            return after(request, ENV_ADMIN_MSG)
        demoted = was_contributor(username) and role != "contributor"
        try:
            users.set_role(username, role)
        except ValueError as e:
            return after(request, str(e))
        return after(request, None, username, demoted)

    @app.post("/users/{username}/password", dependencies=web.need("admin", csrf=True))
    async def reset_password(request: Request, username: str, password: str = Form(""), confirm: str = Form("")):
        if is_admin(username):
            return after(request, ENV_ADMIN_MSG)
        try:
            if password != confirm:
                raise ValueError(MISMATCH_MSG)
            await run_in_threadpool(users.set_password, username, password)
        except PasswordBusyError:
            return after(request, TOO_MANY_ATTEMPTS_MSG, status_code=429)
        except ValueError as e:
            return after(request, str(e))
        return after(request, None)

    @app.post("/users/{username}/disable", dependencies=web.need("admin", csrf=True))
    def set_disabled(request: Request, username: str, disabled: str = Form("1")):
        if is_admin(username):
            return after(request, ENV_ADMIN_MSG)
        off = disabled == "1"
        cuts_off = off and was_contributor(username)
        try:
            users.set_disabled(username, off)
        except ValueError as e:
            return after(request, str(e))
        return after(request, None, username, cuts_off)

    @app.post("/users/{username}/delete", dependencies=web.need("admin", csrf=True))
    def delete_user(request: Request, username: str):
        if is_admin(username) and not is_shadowed(username):  # deleting a shadowed row never touches the .env admin
            return after(request, ENV_ADMIN_MSG)
        cuts_off = was_contributor(username)
        try:
            users.delete(username)
        except TrackingDetachError as e:
            return after(request, str(e), status_code=503)
        except ValueError as e:
            return after(request, str(e))
        return after(request, None, username, cuts_off)

    # ------------------------------------------------------------ API tokens (admin)
    @app.post("/users/tokens", dependencies=web.need("admin", csrf=True))
    def add_token(request: Request, name: str = Form(""), role: str = Form("")):
        try:
            raw = tokens.create(web.db, name, role)
        except ValueError as e:
            return users_page(request, 400, str(e), token_form={"name": name, "role": role})
        return users_page(request, new_token=(normalize_username(name), raw))

    @app.post("/users/tokens/{name}/revoke", dependencies=web.need("admin", csrf=True))
    def revoke_token(request: Request, name: str):
        try:
            tokens.revoke(web.db, name)
        except ValueError as e:
            return users_page(request, 400, str(e))
        return RedirectResponse("/users", status_code=303)

    # ------------------------------------------------------------ account (everyone)
    @app.get("/account", dependencies=web.need("reader"))
    def account_get(request: Request):
        return account_page(request)

    @app.post("/account/password", dependencies=web.need("reader", csrf=True))
    async def change_password(request: Request, current: str = Form(""), new: str = Form(""), confirm: str = Form("")):
        user = request.state.user
        if user.from_env:
            return account_page(request, 400, "Your password is set in deploy/casaos/.env.")
        if new != confirm:
            return account_page(request, 400, MISMATCH_MSG)
        try:
            check_password_rules(new)
        except ValueError:
            return account_page(request, 400, PASSWORD_RULES_MSG)

        epoch = str(request.session.get("epoch", ""))
        ip = client_ip_key(request, settings.client_ip_header)
        public = is_public_host(request)
        limiter = web.login_limiter
        if limiter is not None and not limiter.reserve(ip, user.name, public_host=public, admin_name=settings.username):
            return account_page(request, 429, TOO_MANY_ATTEMPTS_MSG)
        outcome = OUTCOME_NEITHER
        try:
            new_epoch = await run_in_threadpool(
                users.verify_current_and_change_password,
                user,
                current,
                new,
                expected_epoch=epoch,
            )
            outcome = OUTCOME_SUCCESS
        except PasswordBusyError:
            return account_page(request, 429, TOO_MANY_ATTEMPTS_MSG)
        except StaleAccountError:
            return account_page(request, 409, STALE_CREDENTIAL_MSG)
        except ValueError as e:
            if str(e) == WRONG_CURRENT_MSG:
                outcome = OUTCOME_FAILURE
                return account_page(request, 400, WRONG_CURRENT_MSG)
            return account_page(request, 400, str(e))
        finally:
            if limiter is not None:
                limiter.finish(ip, user.name, outcome=outcome, public_host=public, admin_name=settings.username)

        request.session.clear()
        new_session = users.session_for(user, scope=SCOPE_WORKSPACE, epoch=new_epoch)
        new_session["csrf"] = secrets.token_urlsafe(32)
        request.session.update(new_session)
        return RedirectResponse("/account?changed=1", status_code=303)
