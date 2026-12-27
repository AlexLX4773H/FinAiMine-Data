"""Dual session-cookie support separating Data workspace auth from Dashboard UI auth.

- ``finaimine_session`` (scope ``workspace``) authenticates Data workspace pages, workspace APIs,
  and JupyterLab (via ``GET /api/whoami``).
- ``finaimine_ui_session`` (scope ``ui``) authenticates Dashboard UI auth routes (``/ui/*``),
  UI-scoped platform API calls, and FinAiMine-AI (via ``GET /ui/whoami``).

Both cookies use Starlette's ``TimestampSigner`` + base64 JSON format and ``SameSite=Strict`` /
``HttpOnly`` / ``Path=/``, so existing ``finaimine_session`` cookies stay valid, while the UI
cookie uses an HMAC-derived signing key and an explicit ``scope="ui"`` claim so tokens can never
be replayed across scopes.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from base64 import b64decode, b64encode
from typing import Any, Literal, Mapping, MutableMapping, Optional

from itsdangerous import BadSignature, TimestampSigner
from starlette.datastructures import Headers, MutableHeaders
from starlette.requests import HTTPConnection
from starlette.types import ASGIApp, Message, Receive, Scope, Send

WORKSPACE_SESSION_COOKIE = "finaimine_session"
UI_SESSION_COOKIE = "finaimine_ui_session"
SESSION_SCOPE_HEADER = "X-FinAiMine-Session-Scope"
EXPECTED_USER_HEADER = "X-FinAiMine-Expected-User"
EXPECTED_ACCOUNT_HEADER = "X-FinAiMine-Expected-Account"

SCOPE_WORKSPACE = "workspace"
SCOPE_UI = "ui"
SESSION_COOKIE_MAX_AGE_S = 7 * 24 * 3600
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
_TOKEN_RE = re.compile(r"[A-Za-z0-9+/=._-]{1,4096}")


def derive_ui_secret_key(secret_key: str) -> str:
    """Derive a domain-separated signing key for UI session cookies from ``JOBRUNNER_SECRET_KEY``."""
    return hmac.new(secret_key.encode("utf-8"), b"finaimine-ui-session-v1", hashlib.sha256).hexdigest()


def _parse_cookie_value(raw_cookie_header: str, cookie_name: str) -> Optional[str]:
    """Return the exact value for ``cookie_name`` from a raw ``Cookie`` header, if well-formed."""
    if not raw_cookie_header:
        return None
    for part in raw_cookie_header.split(";"):
        name, sep, value = part.partition("=")
        if sep and name.strip() == cookie_name:
            cleaned = value.strip()
            return cleaned if _TOKEN_RE.fullmatch(cleaned) else None
    return None


def _encode_session(signer: TimestampSigner, data: Mapping[str, Any]) -> str:
    payload = b64encode(json.dumps(data, separators=(",", ":")).encode("utf-8"))
    return signer.sign(payload).decode("utf-8")


def _decode_session(signer: TimestampSigner, raw: Optional[str], max_age: Optional[int]) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        unsigned = signer.unsign(raw.encode("utf-8"), max_age=max_age)
        loaded = json.loads(b64decode(unsigned))
        return loaded if isinstance(loaded, dict) else {}
    except (BadSignature, ValueError, TypeError):
        return {}


def _is_https_request(scope: Scope, headers: Headers) -> bool:
    """True when the request arrived over HTTPS (scheme or raw X-Forwarded-Proto header).

    The raw header only affects the sender's own Set-Cookie Secure attribute, so it needs no proxy trust.
    """
    if scope.get("scheme") == "https":
        return True
    proto = headers.get("x-forwarded-proto", "")
    return proto.split(",", 1)[0].strip().lower() == "https"


class CookieSessionMiddleware:
    """Minimal Starlette-compatible cookie session middleware that avoids stale GET overwrites.

    Writes ``Set-Cookie`` only when the session dict actually changed during the request, and
    never emits a cookie-deletion header on safe read requests (``GET``/``HEAD``/``OPTIONS``)
    so a late response carrying a revoked cookie cannot wipe a newer login/switch from another tab.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        secret_key: str,
        session_cookie: str,
        scope_key: str = "session",
        max_age: Optional[int] = SESSION_COOKIE_MAX_AGE_S,
        path: str = "/",
        same_site: Literal["lax", "strict", "none"] = "strict",
        https_only: bool = False,
    ) -> None:
        self.app = app
        self.signer = TimestampSigner(secret_key)
        self.session_cookie = session_cookie
        self.scope_key = scope_key
        self.max_age = max_age
        self.path = path
        self.security_flags = f"httponly; samesite={same_site}"
        self.https_only = https_only

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        raw_cookie_header = "; ".join(headers.getlist("cookie"))
        raw = _parse_cookie_value(raw_cookie_header, self.session_cookie)
        data = _decode_session(self.signer, raw, max_age=self.max_age)
        initial = json.dumps(data, sort_keys=True, separators=(",", ":"))
        scope[self.scope_key] = data
        method = scope.get("method", "GET").upper()
        secure = self.https_only or _is_https_request(scope, headers)
        security_flags = f"{self.security_flags}; secure" if secure else self.security_flags

        async def send_wrapper(message: Message) -> None:
            if message["type"] == "http.response.start":
                current_data = scope.get(self.scope_key)
                if not isinstance(current_data, dict):
                    current_data = {}
                current = json.dumps(current_data, sort_keys=True, separators=(",", ":"))
                changed = current != initial
                force_write = bool(scope.get(f"{self.scope_key}_force_write", False))
                if changed or force_write:
                    resp_headers = MutableHeaders(scope=message)
                    if current_data:
                        encoded = _encode_session(self.signer, current_data)
                        max_age_part = f"; Max-Age={self.max_age}" if self.max_age is not None else ""
                        cookie_val = (
                            f"{self.session_cookie}={encoded}; path={self.path}"
                            f"{max_age_part}; {security_flags}"
                        )
                        resp_headers.append("Set-Cookie", cookie_val)
                    elif method not in _SAFE_METHODS or force_write:
                        cookie_val = (
                            f"{self.session_cookie}=null; path={self.path}"
                            f"; Max-Age=0; {security_flags}"
                        )
                        resp_headers.append("Set-Cookie", cookie_val)
            await send(message)

        await self.app(scope, receive, send_wrapper)


def ui_session(request: HTTPConnection) -> Optional[MutableMapping[str, Any]]:
    """Return the UI session dict for this request, or None if UI session middleware is absent."""
    sess = request.scope.get("ui_session")
    return sess if isinstance(sess, dict) else None


def workspace_session(request: HTTPConnection) -> Optional[MutableMapping[str, Any]]:
    """Return the workspace session dict for this request, or None if absent."""
    sess = request.scope.get("session")
    return sess if isinstance(sess, dict) else None


def platform_session_scope(request: HTTPConnection) -> Optional[str]:
    """Select the single session scope for a Data platform API request (never falls back).

    On public dashboard hosts only ``ui`` is accepted; on public data hosts only ``workspace``
    is accepted. Internally, existing header/Origin selection rules stay unchanged.
    """
    host_kind = request.scope.get("finaimine_host_kind")
    raw = request.headers.get(SESSION_SCOPE_HEADER)
    if host_kind == "dashboard":
        if raw is not None and raw.strip().lower() != SCOPE_UI:
            return None
        return SCOPE_UI
    if host_kind == "data":
        if raw is not None and raw.strip().lower() != SCOPE_WORKSPACE:
            return None
        return SCOPE_WORKSPACE

    if raw is not None:
        cleaned = raw.strip().lower()
        if cleaned in (SCOPE_UI, SCOPE_WORKSPACE):
            return cleaned
        return None

    origin = request.headers.get("origin")
    if origin is not None:
        settings = getattr(request.app.state, "settings", None)
        return_origins = tuple(getattr(settings, "return_origins", ()) or ())
        own = f"{request.url.scheme}://{request.url.netloc}"
        if origin != own and origin in return_origins:
            return SCOPE_UI
    return SCOPE_WORKSPACE


def session_for_scope(request: HTTPConnection, scope: Optional[str]) -> Optional[MutableMapping[str, Any]]:
    """Return the exact session mapping for ``scope`` without falling back between scopes."""
    if scope == SCOPE_UI:
        return ui_session(request)
    if scope == SCOPE_WORKSPACE:
        return workspace_session(request)
    return None
