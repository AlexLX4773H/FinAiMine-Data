"""The Users page (admin: add users, change roles, reset passwords, disable, delete) and the Account page."""

import html
from typing import Optional
from urllib.parse import quote

from fastapi import FastAPI, Form, Request
from fastapi.responses import PlainTextResponse, RedirectResponse, Response
from markupsafe import Markup

from jobrunner import tokens
from jobrunner.config import normalize_username
from jobrunner.db import UserRecord
from jobrunner.pages import Web
from jobrunner.ui_session import SCOPE_WORKSPACE
from jobrunner.users import DB_ROLES, ROLE_LABELS, TOKEN_ROLES

ENV_ADMIN_MSG = "The admin is set in deploy/casaos/.env."
MISMATCH_MSG = "The passwords don't match."
CONTRIBUTOR_OPTION = "Contributor — can run any code; give only to people you'd trust as admin"


def _shown(message: str) -> Markup:
    """Fixed copy as element text: its quotes stay as written (the message holds no user input)."""
    return Markup(html.escape(message, quote=False))


def register(app: FastAPI, web: Web) -> None:
    users, settings = web.users, web.settings
    role_options = [(role, CONTRIBUTOR_OPTION if role == "contributor" else ROLE_LABELS[role]) for role in DB_ROLES]
    token_role_options = [(role, ROLE_LABELS[role]) for role in TOKEN_ROLES]

    def users_page(request: Request, status_code: int = 200, error: Optional[str] = None,
                   new_token: Optional[tuple] = None, token_form: Optional[dict] = None, **form):
        jupyter = request.query_params.get("jupyter", "")
        response = web.render(request, "users.html", status_code, active="/users", rows=users.list(),
                              admin_name=settings.username, role_options=role_options, jupyter=jupyter,
                              error=_shown(error) if error else None, form=form, api_tokens=tokens.list_tokens(web.db),
                              token_role_options=token_role_options, new_token=new_token, token_form=token_form or {})
        if new_token:  # the one page that shows a token: keep it out of every cache
            response.headers["Cache-Control"] = "no-store"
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

    def after(request: Request, failure: Optional[str], name: str = "", cuts_off_jupyter: bool = False):
        """One answer for every action: the page with the error (400), or back to the page (303).
        Fetches made by htmx (the delete button) get plain text or an HX-Redirect instead."""
        htmx = bool(request.headers.get("HX-Request"))
        if failure:
            return PlainTextResponse(failure, status_code=400) if htmx else users_page(request, 400, failure)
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

    @app.post("/users", dependencies=web.need("admin", csrf=True))
    def add_user(request: Request, username: str = Form(""), role: str = Form(""), password: str = Form(""),
                 confirm: str = Form("")):
        try:
            if password != confirm:
                raise ValueError(MISMATCH_MSG)
            users.create(username, role, password)
        except ValueError as e:
            return users_page(request, 400, str(e), username=username, role=role)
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
    def reset_password(request: Request, username: str, password: str = Form(""), confirm: str = Form("")):
        if is_admin(username):
            return after(request, ENV_ADMIN_MSG)
        try:
            if password != confirm:
                raise ValueError(MISMATCH_MSG)
            users.set_password(username, password)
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
    def change_password(request: Request, current: str = Form(""), new: str = Form(""), confirm: str = Form("")):
        user = request.state.user
        try:
            if new != confirm and not user.from_env:
                raise ValueError(MISMATCH_MSG)
            users.change_own_password(user, current, new)
        except ValueError as e:
            return account_page(request, 400, str(e))
        request.session.update(users.session_for(user, scope=SCOPE_WORKSPACE))  # the change ended every session, this one included
        return RedirectResponse("/account?changed=1", status_code=303)
