"""One-password login, signed session, CSRF tokens and a login rate limiter."""

import hmac
import secrets
import time
from collections import defaultdict, deque
from typing import Deque, Dict, Optional

from fastapi import HTTPException, Request


class LoginRequired(Exception):
    """Raised by require_login; main.py turns it into a redirect (pages) or 401 (/api)."""


class LoginRateLimiter:
    def __init__(self, max_failures: int = 5, window_s: int = 300) -> None:
        self.max_failures = max_failures
        self.window_s = window_s
        self._failures: Dict[str, Deque[float]] = defaultdict(deque)

    def _prune(self, ip: str, now: float) -> None:
        q = self._failures[ip]
        while q and now - q[0] > self.window_s:
            q.popleft()

    def blocked(self, ip: str, now: Optional[float] = None) -> bool:
        now = time.monotonic() if now is None else now
        self._prune(ip, now)
        return len(self._failures[ip]) >= self.max_failures

    def record_failure(self, ip: str, now: Optional[float] = None) -> None:
        self._failures[ip].append(time.monotonic() if now is None else now)

    def reset(self, ip: str) -> None:
        self._failures.pop(ip, None)


def check_password(given: str, expected: str) -> bool:
    return hmac.compare_digest(given.encode("utf-8"), expected.encode("utf-8"))


def csrf_token(request: Request) -> str:
    token = request.session.get("csrf")
    if not token:
        token = secrets.token_urlsafe(32)
        request.session["csrf"] = token
    return token


async def require_csrf(request: Request) -> None:
    """Every POST carries the session's token, in X-CSRF-Token (HTMX) or the csrf_token form field."""
    expected = request.session.get("csrf")
    sent = request.headers.get("X-CSRF-Token")
    if not sent:
        form = await request.form()
        sent = form.get("csrf_token")
    if not expected or not sent or not hmac.compare_digest(str(sent), str(expected)):
        raise HTTPException(status_code=403, detail="Missing or wrong CSRF token")


def require_login(request: Request) -> None:
    if request.session.get("user") != "admin":
        raise LoginRequired()
