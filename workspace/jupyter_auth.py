"""
JupyterLab trusts the job app's login: contributors and the admin only (NEW_PLAN_05).

Browsers send the app's session cookie (finaimine_session) to JupyterLab's port too: cookies are scoped by
host, not port, and SameSite=Strict counts another port of the same host as the same site.
AppLoginIdentityProvider forwards that one cookie to the app's GET /api/whoami and lets in a contributor
or the admin. Anything else (no cookie, logged out, a viewer, reader, reader_plus or writer, an error, a timeout, an odd answer)
means no user. Jupyter then answers 403 to API and websocket requests, and sends a page request to its
/login, which AppLoginRedirectHandler forwards to the app: its login page, or its Notebooks page with a
notice for a viewer, reader, reader_plus or writer. Jupyter's own password and token are not used.

The app's answers are cached for CACHE_S seconds, keyed by the cookie's SHA-256, never the cookie itself.
"""

import hashlib
import json
import re
from time import monotonic
from typing import Dict, Mapping, Optional, Tuple, cast

from jupyter_server.auth.decorator import allow_unauthenticated
from jupyter_server.auth.identity import IdentityProvider, User
from jupyter_server.base.handlers import JupyterHandler
from tornado.httpclient import AsyncHTTPClient, HTTPRequest
from traitlets import Unicode, default

from workspace.jupyter_config import server_settings

ALLOWED_ROLES = ("contributor", "admin")
LOWER_ROLES = ("viewer", "reader", "reader_plus", "writer")
CACHE_S = 30
MAX_CACHED = 1024
FETCH_TIMEOUT_S = 3
SESSION_COOKIE = "finaimine_session"

Verdict = Tuple[str, Optional[str]]
LOGIN: Verdict = ("login", None)
FORBID: Verdict = ("forbid", None)

# Starlette's signed session: base64 JSON, then itsdangerous' ".timestamp.signature" (URL-safe base64).
# Anything else is never sent on, so no stray character reaches the request to the app.
_SESSION_RE = re.compile(r"[A-Za-z0-9+/=._-]{1,4096}")
_LOCAL = server_settings({})  # localhost defaults; docker/jupyter_server_config.py sets the real URLs


def verdict(status: int, payload: Mapping) -> Verdict:
    """
    What a /api/whoami answer means for JupyterLab: ("allow", user) only for a 200 naming a contributor or
    the admin, ("forbid", None) for a viewer, reader, reader_plus or writer, and ("login", None) for anything else.
    """
    if status != 200 or not isinstance(payload, Mapping):
        return LOGIN
    user, role = payload.get("user"), payload.get("role")
    if not isinstance(user, str) or not user.strip() or not isinstance(role, str):
        return LOGIN
    if role in ALLOWED_ROLES:
        return ("allow", user)
    return FORBID if role in LOWER_ROLES else LOGIN


def looks_like_a_session(cookie: Optional[str]) -> bool:
    """True if the cookie has the shape of the app's signed session (it is still only checked by the app)."""
    return bool(cookie) and _SESSION_RE.fullmatch(cookie) is not None


class WhoamiCache:
    """The app's recent verdicts, CACHE_S seconds each, keyed by the cookie's SHA-256."""

    def __init__(self, max_entries: int = MAX_CACHED):
        self._max = max_entries
        # SHA-256 -> (expires at, verdict), in the order they were put: the expired and the oldest come first.
        self._entries: Dict[str, Tuple[float, Verdict]] = {}

    def __len__(self) -> int:
        return len(self._entries)

    @staticmethod
    def _key(cookie: str) -> str:
        return hashlib.sha256(cookie.encode("utf-8")).hexdigest()

    def get(self, cookie: str, now: float) -> Optional[Verdict]:
        entry = self._entries.get(self._key(cookie))
        if entry is None or entry[0] <= now:
            return None
        return entry[1]

    def put(self, cookie: str, verdict: Verdict, now: float) -> None:
        key = self._key(cookie)
        self._entries.pop(key, None)
        self._entries[key] = (now + CACHE_S, verdict)
        while self._entries:
            oldest = next(iter(self._entries))
            if self._entries[oldest][0] > now and len(self._entries) <= self._max:
                break
            del self._entries[oldest]


class AppLoginRedirectHandler(JupyterHandler):
    """
    Jupyter's /login. Jupyter sends a browser here when get_user finds no user (API and websocket requests
    get 403 instead, never a redirect). There is no form: the browser goes on to the app.
    """

    @allow_unauthenticated
    async def get(self) -> None:
        if self.current_user:  # already let in: back to JupyterLab
            self.redirect(self.base_url)
            return
        provider = cast("AppLoginIdentityProvider", self.identity_provider)
        kind, _ = await provider.verdict_for(self)  # the verdict get_user reached for this request
        self.redirect(provider.forbidden_url if kind == "forbid" else provider.login_url)

    # Jupyter's prepare() sends an unauthenticated HEAD through tornado's redirect to /login too: answer it
    # here (the same function keeps the decorator's flag) instead of redirecting to ourselves for ever.
    head = get


class AppLoginIdentityProvider(IdentityProvider):
    """Lets in whoever the job app says is a contributor or the admin; nobody else."""

    app_url = Unicode(_LOCAL["app_url"], config=True,
                      help="The job app as this server reaches it; its /api/whoami says who a cookie belongs to.")
    login_url = Unicode(_LOCAL["login_url"], config=True,
                        help="The app's login page, as the browser reaches it.")
    forbidden_url = Unicode(_LOCAL["forbidden_url"], config=True,
                            help="Where a user below Contributor is sent: the app's Notebooks page, with a notice.")

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._cache = WhoamiCache()

    @default("login_handler_class")
    def _default_login_handler_class(self):
        return AppLoginRedirectHandler

    async def get_user(self, handler) -> Optional[User]:
        kind, name = await self.verdict_for(handler)
        return User(username=name) if kind == "allow" and name else None

    async def verdict_for(self, handler) -> Verdict:
        """
        The verdict for the request's session cookie, reached once per request (kept on the handler, so
        /login reuses what get_user found even when the app is down and nothing was cached).
        """
        known = getattr(handler, "_app_login_verdict", None)
        if known is None:
            known = handler._app_login_verdict = await self._verdict(handler)
        return known

    async def _verdict(self, handler) -> Verdict:
        """The cached verdict for the session cookie, or the app's answer."""
        cookie = handler.get_cookie(SESSION_COOKIE)
        if not looks_like_a_session(cookie):
            return LOGIN
        now = monotonic()
        cached = self._cache.get(cookie, now)
        if cached is not None:
            return cached
        answer = await self._ask_app(cookie)
        if answer is None:  # no answer at all (timeout, refused): not cached, so the next request asks again
            return LOGIN
        self._cache.put(cookie, answer, now)
        return answer

    async def _ask_app(self, cookie: str) -> Optional[Verdict]:
        """GET /api/whoami with the session cookie and nothing else. None if the app could not be reached."""
        request = HTTPRequest(self.app_url.rstrip("/") + "/api/whoami",
                              headers={"Cookie": f"{SESSION_COOKIE}={cookie}"},
                              connect_timeout=FETCH_TIMEOUT_S, request_timeout=FETCH_TIMEOUT_S,
                              follow_redirects=False)
        try:
            response = await AsyncHTTPClient().fetch(request, raise_error=False)
        except Exception as e:
            self.log.warning("JupyterLab couldn't ask the job app who is signed in (%s): %s",
                             type(e).__name__, e)
            return None
        if response.code not in (200, 401):
            self.log.warning("The job app answered %s to /api/whoami", response.code)
        try:
            payload = json.loads(response.body) if response.code == 200 else {}
        except Exception:  # not JSON: never a reason to let anyone in
            payload = {}
        return verdict(response.code, payload)
