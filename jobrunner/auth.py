"""Who may use a route (need()), CSRF tokens, and locked login/signup rate limiters."""

import hmac
import ipaddress
import json
import secrets
import threading
import time
from collections import deque
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple, Type, TypeVar

from fastapi import Depends, HTTPException, Request
from pydantic import BaseModel, ValidationError

from jobrunner.host_policy import is_data_host, is_public_host
from jobrunner.ui_session import (
    EXPECTED_ACCOUNT_HEADER,
    EXPECTED_USER_HEADER,
    SCOPE_UI,
    SESSION_SCOPE_HEADER,
    platform_session_scope,
    session_for_scope,
    ui_session,
)
from jobrunner.users import ROLE_LABELS, ROLES, CurrentUser, Users

ModelT = TypeVar("ModelT", bound=BaseModel)

WRONG_LOGIN_MSG = "Wrong username or password."
DASHBOARD_ONLY_MSG = "This account can only use the dashboard."
DATA_HOST_ROLE_MSG = "Contributor or admin access is required."
ROLE_TOO_LOW_MSG = "Your role ({role}) can't do this. Ask the admin for {needed} access."
ADMIN_ONLY_MSG = "Only the admin can do this."
STALE_ACCOUNT_MSG = "Account changed in another tab."
CSRF_ERROR_MSG = "Missing or wrong CSRF token"
ORIGIN_ERROR_MSG = "Origin not allowed."
JSON_ERROR_MSG = "Send JSON."
REQUESTED_WITH_ERROR_MSG = "Missing X-Requested-With."
REQUEST_TOO_LARGE_MSG = "Request too large."
INVALID_REQUEST_MSG = "Invalid request."
CSRF_HEADER_VALUE = "FinAiMine"
MAX_ACCOUNT_BODY_BYTES = 16 * 1024
OUTCOME_SUCCESS = "success"
OUTCOME_FAILURE = "failure"
OUTCOME_NEITHER = "neither"
_VALID_OUTCOMES = frozenset({OUTCOME_SUCCESS, OUTCOME_FAILURE, OUTCOME_NEITHER})


class LoginRequired(Exception):
    """Raised by need(); main.py turns it into a redirect (pages), HX-Redirect (HTMX) or 401 (/api)."""


class InvalidToken(Exception):
    """A Bearer token that is unknown or revoked; main.py answers 401 {"detail": "invalid token"}."""


class RoleRequired(Exception):
    """Raised by need() when the user's role is below the route's."""

    def __init__(self, role: str, *, data_host_floor: bool = False) -> None:
        super().__init__(role)
        self.role = role
        self.data_host_floor = data_host_floor


class CsrfError(HTTPException):
    """Raised when a CSRF token is missing or stale (matches HTTP 403 contract)."""

    def __init__(self, scope: str = "workspace") -> None:
        super().__init__(status_code=403, detail=CSRF_ERROR_MSG)
        self.scope = scope


def forbidden_message(user: CurrentUser, needed: str, *, data_host_floor: bool = False) -> str:
    if data_host_floor and needed == "contributor":
        return DATA_HOST_ROLE_MSG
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
    """Thread-safe failed-login limiter with in-flight reservations and bounded bucket maps.

    Every client gets 5 failures / 300 s (same-name-only reset on success).
    On public (dashboard/data) hosts only, attempts targeting the configured admin name also
    share a 10-failures / 300 s cap across all IPs; internal hosts skip that limit so
    strangers can never lock out the admin on the LAN.
    """

    def __init__(
        self,
        max_failures: int = 5,
        window_s: int = 300,
        admin_max_failures: int = 10,
        max_buckets: int = 10000,
    ) -> None:
        self.max_failures = max_failures
        self.window_s = window_s
        self.admin_max_failures = admin_max_failures
        self.max_buckets = max_buckets
        self._lock = threading.Lock()
        self._failures: Dict[str, Deque[Tuple[float, str]]] = {}
        self._inflight: Dict[str, int] = {}
        self._admin_failures: Deque[float] = deque()
        self._admin_inflight: int = 0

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
        while self._admin_failures and now - self._admin_failures[0] > self.window_s:
            self._admin_failures.popleft()

    def blocked(self, ip: str, now: Optional[float] = None) -> bool:
        now = time.monotonic() if now is None else now
        with self._lock:
            self._prune(ip, now)
            q = self._failures.get(ip)
            return q is not None and (len(q) + self._inflight.get(ip, 0)) >= self.max_failures

    def reserve(
        self,
        ip: str,
        username: str = "",
        *,
        public_host: bool = False,
        admin_name: str = "",
        now: Optional[float] = None,
    ) -> bool:
        """Reserve an in-flight verification slot before hashing; returns False when throttled."""
        now = time.monotonic() if now is None else now
        target = _login_name(username)
        check_admin = bool(public_host and admin_name and target == _login_name(admin_name))
        with self._lock:
            self._prune_expired(now)
            self._prune(ip, now)
            if ip not in self._failures and ip not in self._inflight and len(self._failures) + len(self._inflight) >= self.max_buckets:
                return False
            ip_count = len(self._failures.get(ip, ())) + self._inflight.get(ip, 0)
            if ip_count >= self.max_failures:
                return False
            if check_admin and (len(self._admin_failures) + self._admin_inflight) >= self.admin_max_failures:
                return False
            self._inflight[ip] = self._inflight.get(ip, 0) + 1
            if check_admin:
                self._admin_inflight += 1
            return True

    def finish(
        self,
        ip: str,
        username: str = "",
        *,
        outcome: str,
        public_host: bool = False,
        admin_name: str = "",
        now: Optional[float] = None,
    ) -> None:
        """Release an in-flight reservation: 'success' forgives same-name failures, 'failure' records, 'neither' only releases."""
        if outcome not in _VALID_OUTCOMES:
            raise ValueError(f"Unknown limiter outcome: {outcome!r}")
        now = time.monotonic() if now is None else now
        target = _login_name(username)
        is_admin_target = bool(public_host and admin_name and target == _login_name(admin_name))
        with self._lock:
            remaining = self._inflight.get(ip, 0) - 1
            if remaining <= 0:
                self._inflight.pop(ip, None)
            else:
                self._inflight[ip] = remaining
            if is_admin_target and self._admin_inflight > 0:
                self._admin_inflight -= 1
            if outcome == OUTCOME_FAILURE:
                self._prune_expired(now)
                self._prune(ip, now)
                if ip in self._failures or len(self._failures) < self.max_buckets:
                    q = self._failures.setdefault(ip, deque())
                    q.append((now, target))
                if is_admin_target:
                    self._admin_failures.append(now)
            elif outcome == OUTCOME_SUCCESS:
                kept = deque(entry for entry in self._failures.pop(ip, ()) if entry[1] != target)
                if kept:
                    self._failures[ip] = kept

    def record_failure(self, ip: str, username: str = "", now: Optional[float] = None) -> None:
        now = time.monotonic() if now is None else now
        with self._lock:
            self._prune_expired(now)
            self._prune(ip, now)
            if ip not in self._failures and len(self._failures) >= self.max_buckets:
                return
            q = self._failures.get(ip)
            if q is None:
                q = deque()
                self._failures[ip] = q
            q.append((now, _login_name(username)))

    def reset(self, ip: str, username: str) -> None:
        name = _login_name(username)
        with self._lock:
            kept = deque(entry for entry in self._failures.pop(ip, ()) if entry[1] != name)
            if kept:
                self._failures[ip] = kept


class SignupRateLimiter:
    """Thread-safe signup attempt limiter: 10 POST attempts per hour per client IP."""

    def __init__(self, max_attempts: int = 10, window_s: int = 3600, max_buckets: int = 10000) -> None:
        self.max_attempts = max_attempts
        self.window_s = window_s
        self.max_buckets = max_buckets
        self._lock = threading.Lock()
        self._attempts: Dict[str, Deque[float]] = {}

    def _prune_expired(self, now: float) -> None:
        for key in [k for k, q in self._attempts.items() if not q or now - q[-1] > self.window_s]:
            del self._attempts[key]

    def allow(self, ip: str, now: Optional[float] = None) -> bool:
        now = time.monotonic() if now is None else now
        with self._lock:
            self._prune_expired(now)
            q = self._attempts.get(ip)
            if q is not None:
                while q and now - q[0] > self.window_s:
                    q.popleft()
                if not q:
                    del self._attempts[ip]
                    q = None
            if q is None:
                if len(self._attempts) >= self.max_buckets:
                    return False
                q = deque()
                self._attempts[ip] = q
            if len(q) >= self.max_attempts:
                return False
            q.append(now)
            return True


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
    """On public hosts require exact own HTTPS Origin; internally retain existing Origin rules."""
    origin = request.headers.get("origin")
    if is_public_host(request):
        host = request.scope.get("finaimine_host")
        if not origin or not host:
            return False
        return origin == f"https://{host}"
    if origin is None:
        return True
    own = f"{request.url.scheme}://{request.url.netloc}"
    settings = getattr(request.app.state, "settings", None)
    return_origins = tuple(getattr(settings, "return_origins", ()) or ())
    return origin == own or origin in return_origins


def declared_length(request: Request) -> int:
    try:
        return int(request.headers.get("content-length", "0"))
    except ValueError:
        raise HTTPException(400, "Bad Content-Length.") from None


def check_expected_user(request: Request) -> None:
    """Reject writes from a stale tab when ``X-FinAiMine-Expected-User`` disagrees with the active user."""
    raw = request.headers.get(EXPECTED_USER_HEADER)
    if raw is None:
        return
    user = getattr(request.state, "user", None)
    expected = raw.strip().lower()
    if user is None or not expected or expected != user.name.lower():
        raise HTTPException(status_code=412, detail=STALE_ACCOUNT_MSG)


def check_expected_account(request: Request, *, required: bool = False) -> None:
    """Reject stale-tab requests when ``X-FinAiMine-Expected-Account`` is missing (if required) or mismatches."""
    raw = request.headers.get(EXPECTED_ACCOUNT_HEADER)
    if raw is None:
        if required:
            raise HTTPException(status_code=412, detail=STALE_ACCOUNT_MSG)
        return
    user = getattr(request.state, "user", None)
    expected = raw.strip()
    if user is None or not expected or not hmac.compare_digest(expected, user.account_id):
        raise HTTPException(status_code=412, detail=STALE_ACCOUNT_MSG)


def require_strict_account(request: Request) -> None:
    """Require ``X-FinAiMine-Expected-Account`` equal to the session's permanent account_id (else 412)."""
    check_expected_account(request, required=True)


def require_strict_ui_scope_and_user(request: Request) -> None:
    """Require explicit `X-FinAiMine-Session-Scope: ui` (401) and matching `X-FinAiMine-Expected-User` (412)."""
    raw_scope = request.headers.get(SESSION_SCOPE_HEADER)
    if raw_scope is None or raw_scope.strip().lower() != SCOPE_UI:
        raise HTTPException(status_code=401, detail="login required")
    raw_expected = request.headers.get(EXPECTED_USER_HEADER)
    user = getattr(request.state, "user", None)
    expected = (raw_expected or "").strip().lower()
    if user is None or not expected or expected != user.name.lower():
        raise HTTPException(status_code=412, detail=STALE_ACCOUNT_MSG)


def require_strict_json_write(request: Request) -> None:
    """Strict browser write checks for new `/api/me/*` routes."""
    media_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if media_type != "application/json":
        raise HTTPException(status_code=415, detail=JSON_ERROR_MSG)
    requested_with = request.headers.get("X-Requested-With") or ""
    if not hmac.compare_digest(requested_with, CSRF_HEADER_VALUE):
        raise HTTPException(status_code=403, detail=REQUESTED_WITH_ERROR_MSG)
    if not origin_allowed(request):
        raise HTTPException(status_code=403, detail=ORIGIN_ERROR_MSG)


async def read_bounded_body(request: Request, max_bytes: int = MAX_ACCOUNT_BODY_BYTES) -> bytes:
    """Stream request body up to `max_bytes`, failing with 413 before buffering or parsing."""
    raw_len = request.headers.get("content-length")
    if raw_len is not None:
        try:
            declared = int(raw_len)
        except ValueError:
            raise HTTPException(status_code=422, detail=INVALID_REQUEST_MSG) from None
        if declared > max_bytes:
            raise HTTPException(status_code=413, detail=REQUEST_TOO_LARGE_MSG)
    chunks: List[bytes] = []
    received = 0
    async for chunk in request.stream():
        received += len(chunk)
        if received > max_bytes:
            raise HTTPException(status_code=413, detail=REQUEST_TOO_LARGE_MSG)
        chunks.append(chunk)
    return b"".join(chunks)


def _reject_json_constant(_value: str) -> Any:
    raise ValueError("Invalid JSON constant")


def parse_strict_json(raw: bytes, model: Type[ModelT]) -> ModelT:
    """A JSON object that fits `model` exactly, or 422 without repeating anything that was sent."""
    try:
        data = json.loads(raw.decode("utf-8"), parse_constant=_reject_json_constant)
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return model.model_validate(data, strict=True)
    except (UnicodeDecodeError, ValueError, ValidationError, RecursionError):
        raise HTTPException(status_code=422, detail=INVALID_REQUEST_MSG) from None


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
    """Every POST carries the workspace session's token; public hosts also require exact own HTTPS Origin."""
    if is_public_host(request) and not origin_allowed(request):
        raise HTTPException(status_code=403, detail=ORIGIN_ERROR_MSG)
    expected = request.session.get("csrf")
    sent = await _sent_csrf(request)
    if not expected or not sent or not hmac.compare_digest(sent, str(expected)):
        raise CsrfError("workspace")


async def require_ui_csrf(request: Request) -> None:
    """Every UI auth POST carries the UI session's own CSRF token and passes the Origin check."""
    if not origin_allowed(request):
        raise HTTPException(status_code=403, detail=ORIGIN_ERROR_MSG)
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


def _effective_role(request: Request, declared_role: str) -> Tuple[str, bool]:
    if is_data_host(request) and ROLES.index(declared_role) < ROLES.index("contributor"):
        return "contributor", True
    return declared_role, False


def make_need(
    users: Users,
    resolve_token: Optional[Callable[[str], Optional[CurrentUser]]] = None,
) -> Callable[..., List[Any]]:
    """need(role, csrf=False, token=False): a route's dependencies, letting in `role` and above."""

    def need(role: str, csrf: bool = False, token: bool = False) -> List[Any]:
        if role not in ROLES:
            raise ValueError(f"Unknown role: {role}")

        def require_role(request: Request) -> None:
            raw = bearer_token(request) if token else None
            if raw is not None:
                user = resolve_token(raw) if resolve_token else None
                if user is None:
                    raise InvalidToken()
                request.state.auth = "token"
            else:
                user = users.resolve(request.session)
                if user is None:
                    raise LoginRequired()
                request.state.auth = "session"
            request.state.user = user
            effective, data_floor = _effective_role(request, role)
            if not user.can(effective):
                raise RoleRequired(effective, data_host_floor=data_floor)

        require_role.required_role = role  # type: ignore[attr-defined]
        require_role.allows_token = token  # type: ignore[attr-defined]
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
            effective, data_floor = _effective_role(request, role)
            if not user.can(effective):
                raise RoleRequired(effective, data_host_floor=data_floor)

        require_platform_role.required_role = role  # type: ignore[attr-defined]
        require_platform_role.allows_token = False  # type: ignore[attr-defined]
        return [Depends(require_platform_role)]

    return platform_need
