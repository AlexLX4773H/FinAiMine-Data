"""Polite, host-restricted HTTP client for approved SEC EDGAR endpoints."""

import json
import logging
import time
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

import requests

from config import settings

logger = logging.getLogger(__name__)

APPROVED_HOSTS = frozenset({"www.sec.gov", "data.sec.gov"})
USER_AGENT_PREFIX = "FinAiMine"
MIN_INTERVAL_S = 0.2  # at most 5 requests per second (SEC limit is 10)
DEFAULT_TIMEOUT_S = 20.0
MAX_JSON_BYTES = 64 * 1024 * 1024
MAX_RETRY_AFTER_S = 30.0
REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
MISSING_CODES = frozenset({404, 410})
CIRCUIT_CODES = frozenset({403, 429})


class SecError(RuntimeError):
    """Base error for SEC client failures."""


class SecDisallowedUrl(SecError):
    """Raised when a URL uses a disallowed scheme, host, credentials, or redirects."""


class SecNotFound(SecError):
    """Raised when an SEC document returns 404 or 410."""


class SecInvalidResponse(SecError):
    """Raised when an SEC response is oversized, malformed JSON, or not a JSON object."""


class SecTransientError(SecError):
    """Raised for non-circuit HTTP, network, or timeout errors."""


class SecCircuitOpen(SecError):
    """Raised immediately on 403/429 (and on later requests in the same run)."""


def validate_sec_url(url: str) -> str:
    """Validate that ``url`` is HTTPS on ``www.sec.gov`` or ``data.sec.gov`` with no credentials."""
    raw = (url or "").strip()
    if not raw:
        raise SecDisallowedUrl("Empty SEC URL")
    parts = urlsplit(raw)
    if parts.scheme.lower() != "https":
        raise SecDisallowedUrl(f"Disallowed SEC URL scheme: {parts.scheme!r}")
    host = (parts.hostname or "").lower()
    if host not in APPROVED_HOSTS:
        raise SecDisallowedUrl(f"Disallowed SEC host: {host!r}")
    if parts.username or parts.password:
        raise SecDisallowedUrl("Credentials in SEC URL are not allowed")
    return raw


def _parse_retry_after(header_value: Optional[str]) -> Optional[float]:
    if not header_value:
        return None
    try:
        seconds = float(header_value.strip())
    except ValueError:
        return None
    if seconds < 0:
        return None
    return min(seconds, MAX_RETRY_AFTER_S)


def _clean_email(raw: Optional[str]) -> str:
    email = (settings.SEC_CONTACT_EMAIL if raw is None else raw).strip()
    if "\r" in email or "\n" in email:
        raise ValueError("Invalid SEC_CONTACT_EMAIL: control characters are not allowed")
    return email


class SecClient:
    """Throttled, redirect-refusing JSON client for ``www.sec.gov`` and ``data.sec.gov``."""

    def __init__(
        self,
        *,
        contact_email: Optional[str] = None,
        session: Any = None,
        session_factory: Callable[[], Any] = requests.Session,
        min_interval_s: float = MIN_INTERVAL_S,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        max_retries: int = 2,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._contact_email = _clean_email(contact_email)
        self._session = session if session is not None else session_factory()
        self._min_interval_s = max(MIN_INTERVAL_S, float(min_interval_s))
        self._timeout_s = float(timeout_s)
        self._max_retries = max(0, int(max_retries))
        self._sleep = sleep
        self._monotonic = monotonic
        self._last_request_at: Optional[float] = None
        self._circuit_open = False
        self.request_count = 0

    @property
    def user_agent(self) -> str:
        return f"{USER_AGENT_PREFIX} {self._contact_email}" if self._contact_email else USER_AGENT_PREFIX

    @property
    def circuit_open(self) -> bool:
        return self._circuit_open

    def _redact(self, text: str) -> str:
        if self._contact_email and self._contact_email in text:
            return text.replace(self._contact_email, "[redacted]")
        return text

    def _pace(self) -> None:
        now = self._monotonic()
        if self._last_request_at is not None:
            wait = self._min_interval_s - (now - self._last_request_at)
            if wait > 0:
                self._sleep(wait)
        self._last_request_at = self._monotonic()
        self.request_count += 1

    def get_json(self, url: str) -> dict[str, Any]:
        """Fetch and decode a JSON object from an approved SEC HTTPS endpoint."""
        target = validate_sec_url(url)
        if self._circuit_open:
            raise SecCircuitOpen("SEC circuit is open for this run")

        headers = {
            "User-Agent": self.user_agent,
            "Accept": "application/json",
        }
        last_status: Optional[int] = None

        for attempt in range(self._max_retries + 1):
            self._pace()
            try:
                resp = self._session.get(
                    target,
                    headers=headers,
                    timeout=self._timeout_s,
                    allow_redirects=False,
                )
            except SecError:
                raise
            except Exception as exc:
                msg = self._redact(f"{type(exc).__name__}: {exc}")
                raise SecTransientError(f"SEC request failed for {target}: {msg}") from None

            status = int(getattr(resp, "status_code", 0))
            if status in REDIRECT_CODES:
                raise SecDisallowedUrl(f"Refusing redirect (HTTP {status}) from {target}")
            if status in CIRCUIT_CODES:
                self._circuit_open = True
                logger.warning("SEC returned HTTP %s; stopping SEC requests for this run.", status)
                raise SecCircuitOpen(f"SEC returned HTTP {status}; stopping SEC requests for this run")
            if status in MISSING_CODES:
                raise SecNotFound(f"HTTP {status} for {target}")
            if 500 <= status <= 599:
                last_status = status
                if attempt < self._max_retries:
                    resp_headers = getattr(resp, "headers", None) or {}
                    delay = _parse_retry_after(
                        resp_headers.get("Retry-After") or resp_headers.get("retry-after")
                    )
                    if delay is None:
                        delay = float(attempt + 1)
                    self._sleep(delay)
                    continue
                raise SecTransientError(f"HTTP {status} for {target}")
            if status != 200:
                raise SecTransientError(f"Unexpected HTTP {status} for {target}")

            raw = getattr(resp, "content", b"") or b""
            if len(raw) > MAX_JSON_BYTES:
                raise SecInvalidResponse(f"SEC response exceeded {MAX_JSON_BYTES} bytes ({len(raw)})")
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception as exc:
                msg = self._redact(f"{type(exc).__name__}: {exc}")
                raise SecInvalidResponse(f"Invalid JSON from {target}: {msg}") from None
            if not isinstance(payload, dict):
                raise SecInvalidResponse(f"Expected JSON object from {target}, got {type(payload).__name__}")
            return payload

        raise SecTransientError(f"HTTP {last_status} for {target}")

    def close(self) -> None:
        close_fn = getattr(self._session, "close", None)
        if callable(close_fn):
            close_fn()
