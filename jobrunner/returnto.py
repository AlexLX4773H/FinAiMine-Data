"""Where /login may send a signed-in user next: the platform UI's origins, from JOBRUNNER_RETURN_ORIGINS."""

import re
from typing import Optional
from urllib.parse import urlsplit

MAX_RETURN_URL = 2048
_DEFAULT_PORTS = {"http": 80, "https": 443}
_HOST_RE = re.compile(r"[a-z0-9.-]+|[0-9a-f:.]+")  # a DNS name or IPv4, or the inside of a bracketed IPv6 address
# The whole netloc: urlsplit ignores text before "[" and between "]" and ":", so check its shape ourselves.
_NETLOC_RE = re.compile(r"(\[[0-9a-f:.]+\]|[a-z0-9.-]+)(:[0-9]*)?", re.IGNORECASE)


def _origin(scheme: str, host: str, port: Optional[int]) -> str:
    """scheme://host[:port], lowercase, with the scheme's default port left out."""
    host = f"[{host}]" if ":" in host else host
    port_part = "" if port is None or port == _DEFAULT_PORTS[scheme] else f":{port}"
    return f"{scheme}://{host}{port_part}"


def _origin_of(url: str) -> Optional[str]:
    """The origin of an absolute http(s) URL, or None when it has no host, has user info or has a bad port."""
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        return None
    host = parts.hostname
    if parts.scheme not in _DEFAULT_PORTS or not host or "@" in parts.netloc or not _HOST_RE.fullmatch(host):
        return None
    if not _NETLOC_RE.fullmatch(parts.netloc):
        return None
    return _origin(parts.scheme, host, port)


def _has_control_or_space(text: str) -> bool:
    return any(ord(char) <= 0x20 or ord(char) == 0x7F for char in text)


def parse_origins(raw: str) -> tuple[str, ...]:
    """Normalise a comma-separated list of origins; raise ValueError naming the first malformed entry."""
    origins = []
    for entry in (item.strip() for item in raw.split(",")):
        if not entry:
            continue
        # The origin goes into the CSP header, so nothing odd may pass; urlsplit would drop tabs and newlines.
        origin = None if _has_control_or_space(entry) else _origin_of(entry)
        if origin is None or urlsplit(entry).path not in ("", "/") or any(char in entry for char in "?#\\"):
            raise ValueError(f"JOBRUNNER_RETURN_ORIGINS: '{entry}' isn't an origin like http://casaos.local:5173")
        origins.append(origin)
    return tuple(origins)


_BLOCKED_WORKSPACE_PREFIXES = ("/login", "/logout", "/switch-account", "/ui", "/api", "/partials")


def safe_return_url(raw: Optional[str], origins: tuple[str, ...]) -> Optional[str]:
    """`raw` unchanged when it is an absolute URL on one of `origins`; otherwise None."""
    if not raw or not origins or len(raw) > MAX_RETURN_URL or raw != raw.strip():
        return None
    if "\\" in raw or _has_control_or_space(raw):
        return None
    return raw if _origin_of(raw) in origins else None


def safe_workspace_path(raw: Optional[str]) -> Optional[str]:
    """`raw` unchanged when it is a safe relative Data workspace path (never auth loops or external URLs)."""
    if not raw or len(raw) > MAX_RETURN_URL or raw != raw.strip():
        return None
    if not raw.startswith("/") or raw.startswith("//") or "\\" in raw or _has_control_or_space(raw):
        return None
    path_only = urlsplit(raw).path
    if not path_only.startswith("/"):
        return None
    for prefix in _BLOCKED_WORKSPACE_PREFIXES:
        if path_only == prefix or path_only.startswith(prefix + "/"):
            return None
    return raw
