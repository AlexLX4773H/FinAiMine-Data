"""Polite, bounded HTTP client for approved public NSE filing endpoints."""

import json
import logging
import time
from typing import Any, Callable, Optional
from urllib.parse import quote, urljoin, urlsplit

from curl_cffi import requests as cffi_requests

logger = logging.getLogger(__name__)

APPROVED_HOSTS = frozenset({
    "www.nseindia.com",
    "www.nseindia.in",
    "nsearchives.nseindia.com",
    "nsearchives.nseindia.in",
    "archives.nseindia.com",
    "archives.nseindia.in",
})
FORBIDDEN_PATH_PREFIXES = ("/api/quote-equity",)

WARMUP_URL = "https://www.nseindia.com/get-quotes/equity?symbol=TCS"
QUOTE_REFERER = "https://www.nseindia.com/get-quotes/equity?symbol="
SHAREHOLDING_REFERER = "https://www.nseindia.com/companies-listing/corporate-filings-shareholding-pattern"
RESULTS_REFERER = "https://www.nseindia.com/companies-listing/corporate-integrated-filing"

MAX_JSON_BYTES = 5 * 1024 * 1024
MAX_XML_BYTES = 5 * 1024 * 1024
MAX_REDIRECTS = 5
MAX_RETRY_AFTER_S = 30.0
REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
TRANSIENT_CODES = frozenset({408, 429, 500, 502, 503, 504})
MISSING_CODES = frozenset({404, 410})


class NseError(RuntimeError):
    """Base error for NSE client failures."""


class NseDisallowedUrl(NseError):
    """Raised when a URL uses a disallowed scheme, host, or blocked endpoint."""


class NseMissingDocument(NseError):
    """Raised for permanently missing/invalid filing links (404, 410, '-', empty)."""


class NseTransientError(NseError):
    """Raised for retryable network, timeout, throttling, or 5xx failures."""


class NseCircuitOpen(NseError):
    """Raised after too many consecutive transient failures so ingestion stops early."""


def validate_nse_url(url: str) -> str:
    """Validate that ``url`` is HTTPS on an approved NSE host and not a forbidden endpoint."""
    raw = (url or "").strip()
    if not raw or raw == "-":
        raise NseMissingDocument("Empty or '-' filing URL")
    parts = urlsplit(raw)
    if parts.scheme.lower() != "https":
        raise NseDisallowedUrl(f"Disallowed URL scheme: {parts.scheme!r}")
    host = (parts.hostname or "").lower()
    if host not in APPROVED_HOSTS:
        raise NseDisallowedUrl(f"Disallowed NSE host: {host!r}")
    if parts.username or parts.password:
        raise NseDisallowedUrl("Credentials in URL are not allowed")
    path_lower = parts.path.lower()
    for prefix in FORBIDDEN_PATH_PREFIXES:
        if path_lower.startswith(prefix):
            raise NseDisallowedUrl(f"Forbidden NSE endpoint: {parts.path}")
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


class NseClient:
    """Single-session, throttled, redirect-checked client for public NSE endpoints."""

    def __init__(
        self,
        *,
        session: Any = None,
        session_factory: Callable[[], Any] = lambda: cffi_requests.Session(impersonate="chrome"),
        min_interval_s: float = 0.4,
        timeout_s: float = 15.0,
        max_retries: int = 2,
        max_consecutive_failures: int = 5,
        max_requests: Optional[int] = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session_factory = session_factory
        self._session = session if session is not None else session_factory()
        self._min_interval_s = max(0.0, float(min_interval_s))
        self._timeout_s = float(timeout_s)
        self._max_retries = max(0, int(max_retries))
        self._max_consecutive_failures = max(1, int(max_consecutive_failures))
        self._max_requests = max_requests
        self._sleep = sleep
        self._monotonic = monotonic
        self._last_request_at: Optional[float] = None
        self._consecutive_failures = 0
        self._warmed = False
        self._origin_redirects: dict[str, str] = {}
        self.request_count = 0

    def _apply_origin_redirect(self, url: str) -> str:
        parts = urlsplit(url)
        new_host = self._origin_redirects.get((parts.hostname or "").lower())
        if not new_host:
            return url
        return parts._replace(netloc=new_host).geturl()

    def _pace(self) -> None:
        if self._max_requests is not None and self.request_count >= self._max_requests:
            raise NseCircuitOpen(f"Request budget exhausted ({self._max_requests})")
        now = self._monotonic()
        if self._last_request_at is not None and self._min_interval_s > 0:
            wait = self._min_interval_s - (now - self._last_request_at)
            if wait > 0:
                self._sleep(wait)
        self._last_request_at = self._monotonic()
        self.request_count += 1

    def _record_success(self) -> None:
        self._consecutive_failures = 0

    def _record_failure(self, exc: Exception) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self._max_consecutive_failures:
            raise NseCircuitOpen(
                f"Stopped NSE client after {self._consecutive_failures} consecutive failures: {exc}"
            ) from exc

    def warm_up(self, symbol: str = "TCS") -> None:
        """Fetch an NSE quote page to populate session cookies."""
        encoded = quote(symbol.strip().upper(), safe="")
        url = self._apply_origin_redirect(f"{QUOTE_REFERER}{encoded}")
        target = validate_nse_url(url)
        try:
            for _ in range(MAX_REDIRECTS + 1):
                target = validate_nse_url(target)
                self._pace()
                resp = self._session.get(target, timeout=self._timeout_s, allow_redirects=False)
                status = int(getattr(resp, "status_code", 0))
                if status in REDIRECT_CODES:
                    loc = resp.headers.get("Location") or resp.headers.get("location")
                    if not loc:
                        break
                    next_target = validate_nse_url(urljoin(target, loc))
                    if status in (301, 308):
                        old_p, new_p = urlsplit(target), urlsplit(next_target)
                        if (
                            old_p.hostname
                            and new_p.hostname
                            and old_p.hostname.lower() != new_p.hostname.lower()
                            and old_p.path == new_p.path
                        ):
                            self._origin_redirects[old_p.hostname.lower()] = new_p.hostname.lower()
                    target = next_target
                    continue
                if 200 <= status < 400:
                    self._warmed = True
                    return
                logger.warning("NSE warm-up returned HTTP %s", status)
                return
        except NseCircuitOpen:
            raise
        except Exception as exc:
            logger.warning("NSE warm-up failed: %s", type(exc).__name__)

    def _reconnect(self) -> None:
        """Start a new connection: NSE closes one after some hundred requests and resets the rest."""
        self.close()
        self._session = self._session_factory()
        self._warmed = False
        self.warm_up()

    def _ensure_warm(self) -> None:
        if not self._warmed:
            self.warm_up()

    def _get_bytes(
        self,
        url: str,
        *,
        headers: Optional[dict[str, str]] = None,
        max_bytes: int,
    ) -> bytes:
        current = self._apply_origin_redirect(validate_nse_url(url))
        last_exc: Optional[Exception] = None

        for attempt in range(self._max_retries + 1):
            try:
                target = current
                for _ in range(MAX_REDIRECTS + 1):
                    target = validate_nse_url(target)
                    self._pace()
                    resp = self._session.get(
                        target,
                        headers=headers,
                        timeout=self._timeout_s,
                        allow_redirects=False,
                    )
                    status = int(resp.status_code)
                    if status in REDIRECT_CODES:
                        loc = resp.headers.get("Location") or resp.headers.get("location")
                        if not loc:
                            raise NseMissingDocument(f"Redirect without Location from {target}")
                        next_target = validate_nse_url(urljoin(target, loc))
                        if status in (301, 308):
                            old_p, new_p = urlsplit(target), urlsplit(next_target)
                            if (
                                old_p.hostname
                                and new_p.hostname
                                and old_p.hostname.lower() != new_p.hostname.lower()
                                and old_p.path == new_p.path
                            ):
                                self._origin_redirects[old_p.hostname.lower()] = new_p.hostname.lower()
                        target = next_target
                        continue
                    if status in MISSING_CODES:
                        self._record_success()
                        raise NseMissingDocument(f"HTTP {status} for {target}")
                    if status in TRANSIENT_CODES or status == 403:
                        retry_after = _parse_retry_after(
                            resp.headers.get("Retry-After") or resp.headers.get("retry-after")
                        )
                        raise _RetryableStatus(status, retry_after)
                    if status != 200:
                        raise NseTransientError(f"Unexpected HTTP {status} for {target}")

                    raw = resp.content or b""
                    if len(raw) > max_bytes:
                        raise NseMissingDocument(f"Response exceeded {max_bytes} bytes ({len(raw)})")
                    self._record_success()
                    return raw
                raise NseDisallowedUrl(f"Too many redirects for {url}")
            except (NseMissingDocument, NseDisallowedUrl, NseCircuitOpen):
                raise
            except Exception as exc:
                last_exc = exc
                if attempt < self._max_retries:
                    delay = getattr(exc, "retry_after", None)
                    if delay is None:
                        delay = 1.5 * (attempt + 1)
                    self._sleep(delay)
                    if not isinstance(exc, (_RetryableStatus, NseError)):
                        self._reconnect()
                    elif getattr(exc, "status", None) == 403:
                        self._warmed = False
                        self.warm_up()
                    continue

        err = NseTransientError(str(last_exc) if last_exc else "NSE request failed")
        self._record_failure(err)
        raise err from last_exc

    def _get_json(self, url: str, *, referer: str) -> Any:
        self._ensure_warm()
        raw = self._get_bytes(url, headers={"Referer": referer}, max_bytes=MAX_JSON_BYTES)
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            err = NseTransientError(f"Invalid JSON from {url}: {exc}")
            self._record_failure(err)
            raise err from exc

    def fetch_profile(self, symbol: str) -> dict[str, Any]:
        """Fetch symbol metadata/profile from NSE NextApi getSymbolData."""
        sym = quote(symbol.strip().upper(), safe="")
        url = (
            "https://www.nseindia.com/api/NextApi/apiClient/GetQuoteApi"
            f"?functionName=getSymbolData&marketType=N&series=EQ&symbol={sym}"
        )
        data = self._get_json(url, referer=f"{QUOTE_REFERER}{sym}")
        return data if isinstance(data, dict) else {}

    def fetch_shareholding_master(self, symbol: str) -> list[dict[str, Any]]:
        """Fetch corporate shareholding filing list for an NSE symbol."""
        sym = quote(symbol.strip().upper(), safe="")
        url = f"https://www.nseindia.com/api/corporate-share-holdings-master?index=equities&symbol={sym}"
        data = self._get_json(url, referer=SHAREHOLDING_REFERER)
        if isinstance(data, list):
            return [row for row in data if isinstance(row, dict)]
        if isinstance(data, dict) and isinstance(data.get("data"), list):
            return [row for row in data["data"] if isinstance(row, dict)]
        return []

    def fetch_integrated_results(self, symbol: str, *, page: int = 1, size: int = 40) -> list[dict[str, Any]]:
        """Fetch Integrated Filing financial results (Mar-2025 onward)."""
        sym = quote(symbol.strip().upper(), safe="")
        url = (
            "https://www.nseindia.com/api/integrated-filing-results"
            f"?index=equities&symbol={sym}&type=Integrated%20Filing-%20Financials&page={page}&size={size}"
        )
        data = self._get_json(url, referer=RESULTS_REFERER)
        if isinstance(data, dict) and isinstance(data.get("data"), list):
            return [row for row in data["data"] if isinstance(row, dict)]
        if isinstance(data, list):
            return [row for row in data if isinstance(row, dict)]
        return []

    def fetch_legacy_results(self, symbol: str, *, period: str = "Quarterly") -> list[dict[str, Any]]:
        """Fetch legacy corporate financial results (through Dec-2024)."""
        sym = quote(symbol.strip().upper(), safe="")
        per = quote(period, safe="")
        url = f"https://www.nseindia.com/api/corporates-financial-results?index=equities&symbol={sym}&period={per}"
        data = self._get_json(url, referer=RESULTS_REFERER)
        if isinstance(data, list):
            return [row for row in data if isinstance(row, dict)]
        if isinstance(data, dict) and isinstance(data.get("data"), list):
            return [row for row in data["data"] if isinstance(row, dict)]
        return []

    def fetch_xml(self, url: str) -> bytes:
        """Fetch an XBRL XML document from an approved NSE archive URL."""
        cleaned = validate_nse_url(url)
        return self._get_bytes(cleaned, headers={"Referer": RESULTS_REFERER}, max_bytes=MAX_XML_BYTES)

    def close(self) -> None:
        close_fn = getattr(self._session, "close", None)
        if callable(close_fn):
            close_fn()


class _RetryableStatus(Exception):
    def __init__(self, status: int, retry_after: Optional[float] = None) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status
        self.retry_after = retry_after
