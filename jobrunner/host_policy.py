"""Host classification, strict Host/path parsing, and surface-isolation ASGI middleware."""

import ipaddress
import json
import re
from typing import Any, FrozenSet, Optional, Sequence, Tuple
from urllib.parse import urlsplit

from fastapi.middleware.cors import CORSMiddleware
from starlette.requests import HTTPConnection
from starlette.routing import Match, Mount
from starlette.types import ASGIApp, Message, Receive, Scope, Send

HOST_INTERNAL = "internal"
HOST_DASHBOARD = "dashboard"
HOST_DATA = "data"
SURFACE_SHARED = "shared"

INVALID_HOST_MSG = "Invalid host."
UNKNOWN_HOST_MSG = "Unknown host."
HTTPS_REQUIRED_MSG = "HTTPS required."
NOT_FOUND_MSG = "Not Found"
METHOD_NOT_ALLOWED_MSG = "Method Not Allowed"

_DNS_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_NUMERIC_LIKE_RE = re.compile(r"^(?:0x[0-9a-f]+|0[0-7]+|[0-9]+)$")
_PORT_RE = re.compile(r"^[1-9][0-9]{0,4}$")
_BAD_HOST_CHARS = frozenset(",@\\/?#;%*")
_INTERNAL_SUFFIXES = (".local", ".lan", ".home.arpa", ".internal")
_ENCODED_DOT_SEGMENT_RE = re.compile(r"^(?:\.|%2e){1,2}$", re.IGNORECASE)
_ENCODED_BAD_PATH_RE = re.compile(r"%(?:2f|5c|0[0-9a-f]|1[0-9a-f]|7f)", re.IGNORECASE)

_PRIVATE_V4 = (
    ipaddress.IPv4Network("127.0.0.0/8"),
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("172.16.0.0/12"),
    ipaddress.IPv4Network("192.168.0.0/16"),
    ipaddress.IPv4Network("169.254.0.0/16"),
)
_PRIVATE_V6 = (
    ipaddress.IPv6Network("::1/128"),
    ipaddress.IPv6Network("fc00::/7"),
    ipaddress.IPv6Network("fe80::/10"),
)

# Explicit surface allowlists for public hosts (dashboard.example.com and data.example.com).
SHARED_EXACT_ROUTES: FrozenSet[Tuple[str, str]] = frozenset({
    ("GET", "/api/health"),
})
SHARED_MOUNTS: FrozenSet[str] = frozenset({"/static"})

DASHBOARD_ROUTES: FrozenSet[Tuple[str, str]] = frozenset({
    ("GET", "/ui/signup-enabled"),
    ("GET", "/ui/signup"),
    ("POST", "/ui/signup"),
    ("GET", "/ui/whoami"),
    ("GET", "/ui/csrf"),
    ("GET", "/ui/login"),
    ("GET", "/ui/switch"),
    ("POST", "/ui/login"),
    ("POST", "/ui/logout"),
    ("GET", "/api/me"),
    ("GET", "/api/me/state/{key:path}"),
    ("PUT", "/api/me/state/{key:path}"),
    ("GET", "/api/me/profile"),
    ("PUT", "/api/me/email"),
    ("POST", "/api/me/password"),
    ("POST", "/api/me/access-requests"),
    ("POST", "/api/me/access-requests/{request_id}/withdraw"),
    ("GET", "/api/me/portfolios"),
    ("POST", "/api/me/portfolios"),
    ("GET", "/api/me/portfolios/{portfolio_id}"),
    ("POST", "/api/me/portfolios/{portfolio_id}/holdings"),
    ("POST", "/api/me/portfolios/{portfolio_id}/rename"),
    ("POST", "/api/me/portfolios/{portfolio_id}/delete"),
    ("POST", "/api/me/holdings/match"),
    ("POST", "/api/me/holdings/track"),
    ("GET", "/api/market/overview"),
    ("GET", "/api/search"),
    ("GET", "/api/stocks"),
    ("GET", "/api/stocks/{symbol}"),
    ("GET", "/api/stocks/{symbol}/history"),
    ("GET", "/api/stocks/{symbol}/intraday"),
    ("GET", "/api/stocks/{symbol}/shareholding"),
    ("GET", "/api/stocks/{symbol}/financial-performance"),
    ("GET", "/api/stocks/{symbol}/scores"),
    ("GET", "/api/index/nifty50/history"),
    ("GET", "/api/index/sp500/history"),
    ("GET", "/api/news"),
    ("GET", "/api/funds"),
    ("GET", "/api/funds/calculator/search"),
    ("POST", "/api/funds/calculator/nav"),
    ("GET", "/api/funds/{code}"),
    ("GET", "/api/funds/{code}/nav"),
    ("GET", "/api/tracking/search"),
    ("GET", "/api/tracking/requests"),
    ("POST", "/api/tracking/requests"),
    ("GET", "/api/predictions/board"),
    ("GET", "/api/predictions/latest"),
    ("GET", "/api/predictions/stocks/{symbol}"),
})

WORKSPACE_EXACT_ROUTES: FrozenSet[Tuple[str, str]] = frozenset({
    ("GET", "/login"),
    ("POST", "/login"),
    ("GET", "/switch-account"),
    ("POST", "/switch-account"),
    ("GET", "/api/whoami"),
    ("GET", "/api/wiki"),
})


def _has_control_or_space(text: str) -> bool:
    return any(ord(ch) <= 0x20 or ord(ch) >= 0x7F for ch in text)


def _canonical_ipv6(text: str) -> Optional[str]:
    if not (text.startswith("[") and text.endswith("]")):
        return None
    inner = text[1:-1]
    if not inner or "[" in inner or "]" in inner or "%" in inner or _has_control_or_space(inner):
        return None
    try:
        addr = ipaddress.IPv6Address(inner)
    except ValueError:
        return None
    canonical = f"[{addr.compressed}]"
    return canonical if text.lower() == canonical else None


def is_ip_host(host: str) -> bool:
    """True for a canonical IPv4 or bracketed IPv6 literal."""
    if host.startswith("["):
        return _canonical_ipv6(host) is not None
    try:
        return str(ipaddress.IPv4Address(host)) == host
    except ValueError:
        return False


def parse_host_entry(raw: str) -> str:
    """Parse one host without port (DNS name, canonical IPv4, or canonical bracketed IPv6)."""
    if not raw or _has_control_or_space(raw):
        raise ValueError("empty or contains whitespace/controls")
    if any(ch in _BAD_HOST_CHARS for ch in raw):
        raise ValueError("contains disallowed characters")
    if raw.startswith("["):
        canonical = _canonical_ipv6(raw)
        if canonical is None:
            raise ValueError("invalid IPv6 literal")
        return canonical
    if "[" in raw or "]" in raw or ":" in raw:
        raise ValueError("ports and ambiguous brackets are not allowed")
    host = raw.lower()
    if host.endswith("."):
        host = host[:-1]
    if not host or host.endswith(".") or len(host) > 253:
        raise ValueError("invalid DNS name")
    labels = host.split(".")
    if all(_NUMERIC_LIKE_RE.fullmatch(label) for label in labels):
        try:
            addr = ipaddress.IPv4Address(host)
        except ValueError:
            raise ValueError("malformed numeric address") from None
        if str(addr) != host:
            raise ValueError("non-canonical IPv4 address")
        return host
    if labels[-1].isdigit():
        raise ValueError("malformed numeric host")
    for label in labels:
        if not _DNS_LABEL_RE.fullmatch(label):
            raise ValueError("invalid DNS label")
    return host


def parse_host_list(raw: str, name: str) -> Tuple[str, ...]:
    """Parse a comma-separated host list; reject empty elements, ports, wildcards, and bad addresses."""
    if not raw or not raw.strip():
        return ()
    hosts = []
    seen = set()
    for part in raw.split(","):
        item = part.strip(" \t")
        if not item:
            raise ValueError(f"{name} contains an empty host entry")
        try:
            host = parse_host_entry(item)
        except ValueError as exc:
            raise ValueError(f"{name} has an invalid host entry ({exc})") from None
        if host not in seen:
            seen.add(host)
            hosts.append(host)
    return tuple(hosts)


def _parse_host_and_port(value: str) -> Tuple[str, Optional[int]]:
    if not value or _has_control_or_space(value) or any(ch in _BAD_HOST_CHARS for ch in value):
        raise ValueError(INVALID_HOST_MSG)
    if value.startswith("["):
        end = value.find("]")
        if end < 0:
            raise ValueError(INVALID_HOST_MSG)
        host_part = value[: end + 1]
        rest = value[end + 1 :]
        if not rest:
            port = None
        elif rest.startswith(":"):
            port = _parse_port(rest[1:])
        else:
            raise ValueError(INVALID_HOST_MSG)
        canonical = _canonical_ipv6(host_part)
        if canonical is None:
            raise ValueError(INVALID_HOST_MSG)
        return canonical, port
    if "[" in value or "]" in value:
        raise ValueError(INVALID_HOST_MSG)
    if ":" in value:
        host_part, sep, port_part = value.partition(":")
        if not sep or ":" in port_part:
            raise ValueError(INVALID_HOST_MSG)
        port = _parse_port(port_part)
    else:
        host_part, port = value, None
    return parse_host_entry(host_part), port


def _parse_port(raw_port: str) -> int:
    if not _PORT_RE.fullmatch(raw_port):
        raise ValueError(INVALID_HOST_MSG)
    port = int(raw_port)
    if not 1 <= port <= 65535:
        raise ValueError(INVALID_HOST_MSG)
    return port


def parse_raw_host_header(raw_headers: Sequence[Tuple[bytes, bytes]]) -> str:
    """Parse exactly one raw Host header into its normalized host (port removed)."""
    values = [v for k, v in raw_headers if k.lower() == b"host"]
    if len(values) != 1:
        raise ValueError(INVALID_HOST_MSG)
    try:
        text = values[0].decode("ascii")
    except UnicodeDecodeError:
        raise ValueError(INVALID_HOST_MSG) from None
    host, _ = _parse_host_and_port(text)
    return host


def parse_data_url(raw: str, data_hosts: Tuple[str, ...]) -> str:
    """Empty, or canonical https://<listed-data-dns-host> (no port override, path, query, or creds)."""
    value = (raw or "").strip()
    if not value:
        return ""
    if _has_control_or_space(value) or any(ch in value for ch in "\\?#@"):
        raise ValueError("JOBRUNNER_DATA_URL must be an HTTPS origin of a listed Data DNS host")
    parts = urlsplit(value)
    if parts.scheme.lower() != "https" or parts.path not in ("", "/") or parts.query or parts.fragment:
        raise ValueError("JOBRUNNER_DATA_URL must be an HTTPS origin of a listed Data DNS host")
    try:
        host, port = _parse_host_and_port(parts.netloc)
    except ValueError:
        raise ValueError("JOBRUNNER_DATA_URL must be an HTTPS origin of a listed Data DNS host") from None
    if port is not None and port != 443:
        raise ValueError("JOBRUNNER_DATA_URL must use the default HTTPS port")
    if is_ip_host(host) or host not in data_hosts:
        raise ValueError("JOBRUNNER_DATA_URL must match a DNS host in JOBRUNNER_DATA_HOSTS")
    return f"https://{host}"


def validate_host_settings(
    dashboard_hosts: Tuple[str, ...],
    data_hosts: Tuple[str, ...],
    internal_hosts: Tuple[str, ...],
    return_origins: Tuple[str, ...],
) -> None:
    dash, data, internal = set(dashboard_hosts), set(data_hosts), set(internal_hosts)
    if dash & data:
        raise ValueError("JOBRUNNER_DASHBOARD_HOSTS and JOBRUNNER_DATA_HOSTS must not overlap")
    if dash & internal:
        raise ValueError("JOBRUNNER_DASHBOARD_HOSTS and JOBRUNNER_INTERNAL_HOSTS must not overlap")
    if data & internal:
        raise ValueError("JOBRUNNER_DATA_HOSTS and JOBRUNNER_INTERNAL_HOSTS must not overlap")
    for host in dashboard_hosts:
        if f"https://{host}" not in return_origins:
            raise ValueError(
                "JOBRUNNER_RETURN_ORIGINS must include https://<host> for every entry in JOBRUNNER_DASHBOARD_HOSTS"
            )


def _is_private_v4(addr: ipaddress.IPv4Address) -> bool:
    return any(addr in net for net in _PRIVATE_V4)


def is_implicit_internal_host(host: str) -> bool:
    """True for loopback, RFC 1918/4193 private or link-local IPs, single-label names, and LAN suffixes."""
    if host.startswith("["):
        try:
            addr = ipaddress.IPv6Address(host[1:-1])
        except ValueError:
            return False
        if addr.ipv4_mapped is not None:
            return _is_private_v4(addr.ipv4_mapped)
        return any(addr in net for net in _PRIVATE_V6)
    try:
        v4 = ipaddress.IPv4Address(host)
    except ValueError:
        return "." not in host or host.endswith(_INTERNAL_SUFFIXES)
    return _is_private_v4(v4)


def classify_host(host: str, settings: Any) -> Optional[str]:
    """Return 'dashboard', 'data', 'internal', or None (unknown in strict mode)."""
    if host in settings.dashboard_hosts:
        return HOST_DASHBOARD
    if host in settings.data_hosts:
        return HOST_DATA
    if host in settings.internal_hosts:
        return HOST_INTERNAL
    if not (settings.dashboard_hosts or settings.data_hosts):
        return HOST_INTERNAL
    if is_implicit_internal_host(host):
        return HOST_INTERNAL
    return None


def host_kind(conn: HTTPConnection) -> str:
    """Return the middleware-classified host kind for a request (defaults to internal if absent)."""
    return str(conn.scope.get("finaimine_host_kind") or HOST_INTERNAL)


def is_public_host(conn: HTTPConnection) -> bool:
    return host_kind(conn) in (HOST_DASHBOARD, HOST_DATA)


def is_data_host(conn: HTTPConnection) -> bool:
    return host_kind(conn) == HOST_DATA


def is_dashboard_host(conn: HTTPConnection) -> bool:
    return host_kind(conn) == HOST_DASHBOARD


def _is_public_https(scope: Scope) -> bool:
    """True when scheme is https or a single raw X-Forwarded-Proto header starts with https."""
    if scope.get("scheme") == "https":
        return True
    values = [v for k, v in (scope.get("headers") or ()) if k.lower() == b"x-forwarded-proto"]
    if len(values) != 1:
        return False
    try:
        text = values[0].decode("ascii")
    except UnicodeDecodeError:
        return False
    return text.split(",", 1)[0].strip().lower() == "https"


def is_safe_public_path(scope: Scope) -> bool:
    """Reject ambiguous dot segments, encoded slashes/backslashes, controls, and repeated slashes."""
    path = scope.get("path", "")
    if not isinstance(path, str) or not path.startswith("/"):
        return False
    if "//" in path or "\\" in path or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in path):
        return False
    for segment in path.split("/"):
        if segment in (".", ".."):
            return False

    raw_path = scope.get("raw_path")
    if isinstance(raw_path, (bytes, bytearray)) and raw_path:
        try:
            raw_text = raw_path.decode("ascii")
        except UnicodeDecodeError:
            return False
        if not raw_text.startswith("/") or "//" in raw_text or "\\" in raw_text:
            return False
        if _ENCODED_BAD_PATH_RE.search(raw_text):
            return False
        for segment in raw_text.split("/"):
            if _ENCODED_DOT_SEGMENT_RE.fullmatch(segment):
                return False
    return True


def _route_surface(route: Any, method: str) -> Optional[str]:
    if isinstance(route, Mount):
        return SURFACE_SHARED if route.path in SHARED_MOUNTS else None
    path = getattr(route, "path", None)
    if not path:
        return None
    if (method, path) in SHARED_EXACT_ROUTES:
        return SURFACE_SHARED
    if (method, path) in DASHBOARD_ROUTES:
        return HOST_DASHBOARD
    if (method, path) in WORKSPACE_EXACT_ROUTES:
        return HOST_DATA
    deps = getattr(route, "dependencies", ())
    if any(getattr(getattr(d, "dependency", None), "required_role", None) is not None for d in deps):
        return HOST_DATA
    return None


def _partial_route_surfaces(route: Any) -> set[str]:
    if isinstance(route, Mount):
        return {SURFACE_SHARED} if route.path in SHARED_MOUNTS else set()
    methods = getattr(route, "methods", ()) or ()
    surfaces = set()
    for method in methods:
        surface = _route_surface(route, method)
        if surface is not None:
            surfaces.add(surface)
    return surfaces


def _iter_routes(routes: Sequence[Any]):
    for route in routes:
        inner = getattr(route, "original_router", None)
        if inner is not None:
            yield from _iter_routes(inner.routes)
        else:
            yield route


def match_public_route(routes: Sequence[Any], scope: Scope) -> Tuple[Optional[str], bool]:
    """Return (surface, exact_method_match) using Starlette's route matching order."""
    method = str(scope.get("method", "GET")).upper()
    partial_surfaces: set[str] = set()
    for route in _iter_routes(routes):
        match, _ = route.matches(scope)
        if match == Match.FULL:
            return _route_surface(route, method), True
        if match == Match.PARTIAL:
            partial_surfaces.update(_partial_route_surfaces(route))
    if not partial_surfaces:
        return None, False
    if SURFACE_SHARED in partial_surfaces:
        return SURFACE_SHARED, False
    if len(partial_surfaces) == 1:
        return next(iter(partial_surfaces)), False
    return None, False


async def _send_json_error(send: Send, status: int, detail: str) -> None:
    body = json.dumps({"detail": detail}, separators=(",", ":")).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
        (b"cache-control", b"private, no-store"),
        (b"x-content-type-options", b"nosniff"),
        (b"referrer-policy", b"same-origin"),
    ]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


async def _close_ws(send: Send, code: int = 1008) -> None:
    await send({"type": "websocket.close", "code": code})


class InternalCORSMiddleware:
    """Apply CORSMiddleware only to internal hosts; public hosts never emit CORS grants."""

    def __init__(self, app: ASGIApp, **cors_kwargs: Any) -> None:
        self._inner = app
        self._cors = CORSMiddleware(app, **cors_kwargs)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope.get("finaimine_host_kind") == HOST_INTERNAL:
            await self._cors(scope, receive, send)
            return
        await self._inner(scope, receive, send)


class HostPolicyMiddleware:
    """Outermost pure-ASGI boundary classifying Host, enforcing HTTPS, and isolating surfaces."""

    def __init__(self, app: ASGIApp, *, fastapi_app: Any, settings: Any) -> None:
        self.app = app
        self.fastapi_app = fastapi_app
        self.settings = settings

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        try:
            host = parse_raw_host_header(scope.get("headers") or ())
        except ValueError:
            if scope["type"] == "websocket":
                await _close_ws(send)
            else:
                await _send_json_error(send, 400, INVALID_HOST_MSG)
            return

        kind = classify_host(host, self.settings)
        if kind is None:
            if scope["type"] == "websocket":
                await _close_ws(send)
            else:
                await _send_json_error(send, 421, UNKNOWN_HOST_MSG)
            return

        scope["finaimine_host"] = host
        scope["finaimine_host_kind"] = kind

        if kind == HOST_INTERNAL:
            await self.app(scope, receive, send)
            return

        if scope["type"] == "websocket":
            await _close_ws(send, 1008)
            return

        if not _is_public_https(scope):
            await _send_json_error(send, 400, HTTPS_REQUIRED_MSG)
            return
        scope["scheme"] = "https"

        if not is_safe_public_path(scope):
            await _send_json_error(send, 404, NOT_FOUND_MSG)
            return

        surface, exact_method = match_public_route(self.fastapi_app.routes, scope)
        allowed = surface in (SURFACE_SHARED, kind)
        if not allowed:
            # Check if a route with another method on this host shares the path (e.g. OPTIONS preflight).
            if not exact_method:
                alt_scope = dict(scope, method="GET")
                alt_surface, _ = match_public_route(self.fastapi_app.routes, alt_scope)
                if alt_surface in (SURFACE_SHARED, kind):
                    await _send_json_error(send, 405, METHOD_NOT_ALLOWED_MSG)
                    return
                alt_scope = dict(scope, method="POST")
                alt_surface, _ = match_public_route(self.fastapi_app.routes, alt_scope)
                if alt_surface in (SURFACE_SHARED, kind):
                    await _send_json_error(send, 405, METHOD_NOT_ALLOWED_MSG)
                    return
            await _send_json_error(send, 404, NOT_FOUND_MSG)
            return

        if not exact_method or str(scope.get("method", "GET")).upper() == "OPTIONS":
            await _send_json_error(send, 405, METHOD_NOT_ALLOWED_MSG)
            return

        await self.app(scope, receive, send)
