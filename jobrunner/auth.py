"""Who may use a route (need()), CSRF tokens and a login rate limiter. Users and sessions: jobrunner/users.py."""

import hmac
import ipaddress
import secrets
import time
from collections import deque
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from fastapi import Depends, HTTPException, Request

from jobrunner.ui_session import (
    EXPECTED_USER_HEADER,
    SCOPE_UI,
    platform_session_scope,
    session_for_scope,
    ui_session,
)
from jobrunner.users import ROLE_LABELS, ROLES, CurrentUser, Users

WRONG_LOGIN_MSG = "Wrong username or password."
DASHBOARD_ONLY_MSG = "This account can only use the dashboard."
ROLE_TOO_LOW_MSG = "Your role ({role}) can't do this. Ask the admin for {needed} access."
ADMIN_ONLY_MSG = "Only the admin can do this."
STALE_ACCOUNT_MSG = "Account changed in another tab."
CSRF_ERROR_MSG = "Missing or wrong CSRF token"


class LoginRequired(Exception):
    """Raised by need(); main.py turns it into a redirect (pages), HX-Redirect (HTMX) or 401 (/api)."""


class InvalidToken(Exception):
    """A Bearer token that is unknown or revoked; main.py answers 401 {"detail": "invalid token"}."""


class RoleRequired(Exception):
    """Raised by need() when the user's role is below the route's; main.py answers 403 with forbidden_message()."""

    def __init__(self, role: str) -> None:
        super().__init__(role)
        self.role = role


class CsrfError(HTTPException):
    """Raised when a CSRF token is missing or stale (matches HTTP 403 contract)."""

    def __init__(self, scope: str = "workspace") -> None:
        super().__init__(status_code=403, detail=CSRF_ERROR_MSG)
        self.scope = scope


def forbidden_message(user: CurrentUser, needed: str) -> str:
    if needed == "admin":
        return ADMIN_ONLY_MSG
    return ROLE_TOO_LOW_MSG.format(role=ROLE_LABELS[user.role], needed=ROLE_LABELS[needed])


def _ip_bucket(raw: str) -> Optional[str]:
    """Parse an IP address for rate limiting; group IPv6 addresses by /64."""
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        addr = ipaddress.ip_address(cleaned)
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            return str(addr.ipv4_mapped)
        return str(ipaddress.IPv6Network((addr, 64), strict=False))
    return str(addr)


def _login_name(username: str) -> str:
    return username.strip().lower()


def client_ip_key(request: Request, header_name: str = "") -> str:
    """Limiter key from `header_name` when configured and valid IP, else the peer address."""
    if header_name:
        bucket = _ip_bucket(request.headers.get(header_name, ""))
        if bucket is not None:
            return bucket
    peer = request.client.host if request.client else "unknown"
    return _ip_bucket(peer) or peer


class LoginRateLimiter:
    """Failed logins per client address. A success forgives only the failures against the same username, so nobody
    can sign in as themselves to earn more guesses at another account."""

    def __init__(self, max_failures: int = 5, window_s: int = 300) -> None:
        self.max_failures = max_failures
        self.window_s = window_s
        self._failures: Dict[str, Deque[Tuple[float, str]]] = {}

    def _prune(self, ip: str, now: float) -> None:
        q = self._failures.get(ip)
        if q is None:
            return
        while q and now - q[0][0] > self.window_s:
            q.popleft()
        if not q:
            del self._failures[ip]

    def _prune_expired(self, now: float) -> None:
        for key in [k for k, q in self._failures.items() if not q or now - q[-1][0] > self.window_s]:
            del self._failures[key]

    def blocked(self, ip: str, now: Optional[float] = None) -> bool:
        now = time.monotonic() if now is None else now
        self._prune(ip, now)
        q = self._failures.get(ip)
        return q is not None and len(q) >= self.max_failures

    def record_failure(self, ip: str, username: str = "", now: Optional[float] = None) -> None:
        now = time.monotonic() if now is None else now
        self._prune_expired(now)
        self._prune(ip, now)
        q = self._failures.get(ip)
        if q is None:
            q = deque()
            self._failures[ip] = q
        q.append((now, _login_name(username)))

    def reset(self, ip: str, username: str) -> None:
        name = _login_name(username)
        kept = deque(entry for entry in self._failures.pop(ip, ()) if entry[1] != name)
        if kept:
            self._failures[ip] = kept


def _session_csrf_token(session: dict) -> str:
    token = session.get("csrf")
    if not token:
        token = secrets.token_urlsafe(32)
        session["csrf"] = token
    return token


def csrf_token(request: Request) -> str:
    return _session_csrf_token(request.session)


def ui_csrf_token(request: Request) -> str:
    sess = ui_session(request)
    if sess is None:
        raise RuntimeError("UI session middleware is not configured")
    return _session_csrf_token(sess)


def origin_allowed(request: Request) -> bool:
    """True when Origin is absent, matches this request's origin, or is in settings.return_origins."""
    origin = request.headers.get("origin")
    if origin is None:
        return True
    own = f"{request.url.scheme}://{request.url.netloc}"
    settings = getattr(request.app.state, "settings", None)
    return_origins = tuple(getattr(settings, "return_origins", ()) or ())
    return origin == own or origin in return_origins


def check_expected_user(request: Request) -> None:
    """Reject writes from a stale tab when ``X-FinAiMine-Expected-User`` disagrees with the active user."""
    raw = request.headers.get(EXPECTED_USER_HEADER)
    if raw is None:
        return
    user = getattr(request.state, "user", None)
    expected = raw.strip().lower()
    if user is None or not expected or expected != user.name.lower():
        raise HTTPException(status_code=412, detail=STALE_ACCOUNT_MSG)


async def _sent_csrf(request: Request) -> Optional[str]:
    sent = request.headers.get("X-CSRF-Token")
    if sent:
        return str(sent)
    content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if content_type in ("application/x-www-form-urlencoded", "multipart/form-data"):
        form = await request.form()
        val = form.get("csrf_token")
        return str(val) if val else None
    return None


async def require_csrf(request: Request) -> None:
    """Every POST carries the workspace session's token, in X-CSRF-Token (HTMX) or the csrf_token form field."""
    expected = request.session.get("csrf")
    sent = await _sent_csrf(request)
    if not expected or not sent or not hmac.compare_digest(sent, str(expected)):
        raise CsrfError("workspace")


async def require_ui_csrf(request: Request) -> None:
    """Every UI auth POST carries the UI session's own CSRF token and passes the Origin check."""
    if not origin_allowed(request):
        raise HTTPException(status_code=403, detail="Origin not allowed.")
    sess = ui_session(request)
    expected = sess.get("csrf") if sess is not None else None
    sent = await _sent_csrf(request)
    if not expected or not sent or not hmac.compare_digest(sent, str(expected)):
        raise CsrfError(SCOPE_UI)


async def require_csrf_unless_token(request: Request) -> None:
    """A request made with an API token carries no cookie for a forged page to borrow, so it needs no CSRF token."""
    if getattr(request.state, "auth", None) == "token":
        return
    await require_csrf(request)


def bearer_token(request: Request) -> Optional[str]:
    """The token of an `Authorization: Bearer <token>` header ("" if it is empty), or None without one."""
    scheme, _, value = (request.headers.get("Authorization") or "").partition(" ")
    return value.strip() if scheme.lower() == "bearer" else None


def make_need(users: Users,
              resolve_token: Optional[Callable[[str], Optional[CurrentUser]]] = None) -> Callable[..., List[Any]]:
    """need(role, csrf=False, token=False): a route's dependencies, letting in `role` and the roles above it.

    token=True also accepts an API token (Authorization: Bearer), resolved by resolve_token. Only the config and
    run-state API routes ask for it; every other route never reads the header.
    """

    def need(role: str, csrf: bool = False, token: bool = False) -> List[Any]:
        if role not in ROLES:
            raise ValueError(f"Unknown role: {role}")

        def require_role(request: Request) -> None:
            raw = bearer_token(request) if token else None
            if raw is not None:
                user = resolve_token(raw) if resolve_token else None  # afresh each time: revoking applies at once
                if user is None:
                    raise InvalidToken()
                request.state.auth = "token"
            else:
                user = users.resolve(request.session)  # afresh on every request: a role change applies at once
                if user is None:
                    raise LoginRequired()
                request.state.auth = "session"
            request.state.user = user
            if not user.can(role):
                raise RoleRequired(role)

        require_role.required_role = role  # type: ignore[attr-defined]  # read by the route-matrix test
        require_role.allows_token = token  # type: ignore[attr-defined]
        # FastAPI runs a route's dependencies in order, so the CSRF check comes after the login and role checks.
        check_csrf = require_csrf_unless_token if token else require_csrf
        return [Depends(require_role)] + ([Depends(check_csrf)] if csrf else [])

    return need


def make_ui_need(users: Users) -> Callable[..., List[Any]]:
    """Require a valid UI session cookie (`finaimine_ui_session`) only; never reads workspace session."""

    def ui_need(role: str = "reader", csrf: bool = False) -> List[Any]:
        if role not in ROLES:
            raise ValueError(f"Unknown role: {role}")

        def require_ui_role(request: Request) -> None:
            user = users.resolve_readonly(ui_session(request), scope=SCOPE_UI)
            if user is None:
                raise LoginRequired()
            request.state.auth = "session"
            request.state.session_scope = SCOPE_UI
            request.state.user = user
            if not user.can(role):
                raise RoleRequired(role)

        require_ui_role.required_role = role  # type: ignore[attr-defined]
        require_ui_role.allows_token = False  # type: ignore[attr-defined]
        return [Depends(require_ui_role)] + ([Depends(require_ui_csrf)] if csrf else [])

    return ui_need


def make_platform_need(users: Users) -> Callable[..., List[Any]]:
    """Authenticate Data platform endpoints using exactly one scoped session cookie (no fallback)."""

    def platform_need(role: str = "reader") -> List[Any]:
        if role not in ROLES:
            raise ValueError(f"Unknown role: {role}")

        def require_platform_role(request: Request) -> None:
            scope = platform_session_scope(request)
            sess = session_for_scope(request, scope)
            user = users.resolve_readonly(sess, scope=scope) if scope is not None else None
            if user is None:
                raise LoginRequired()
            request.state.auth = "session"
            request.state.session_scope = scope
            request.state.user = user
            if not user.can(role):
                raise RoleRequired(role)

        require_platform_role.required_role = role  # type: ignore[attr-defined]
        require_platform_role.allows_token = False  # type: ignore[attr-defined]
        return [Depends(require_platform_role)]

    return platform_need
