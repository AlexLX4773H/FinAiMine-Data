"""Where /login may send a signed-in user next: the platform UI's origins, from JOBRUNNER_RETURN_ORIGINS."""

from typing import Optional
from urllib.parse import urlsplit

MAX_RETURN_URL = 2048
_DEFAULT_PORTS = {"http": 80, "https": 443}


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
    if parts.scheme not in _DEFAULT_PORTS or not parts.hostname or "@" in parts.netloc:
        return None
    return _origin(parts.scheme, parts.hostname, port)


def parse_origins(raw: str) -> tuple[str, ...]:
    """Normalise a comma-separated list of origins; raise ValueError naming the first malformed entry."""
    origins = []
    for entry in (item.strip() for item in raw.split(",")):
        if not entry:
            continue
        origin = _origin_of(entry)
        if origin is None or urlsplit(entry).path not in ("", "/") or any(char in entry for char in "?#\\"):
            raise ValueError(f"JOBRUNNER_RETURN_ORIGINS: '{entry}' isn't an origin like http://casaos.local:5173")
        origins.append(origin)
    return tuple(origins)


def safe_return_url(raw: Optional[str], origins: tuple[str, ...]) -> Optional[str]:
    """`raw` unchanged when it is an absolute URL on one of `origins`; otherwise None."""
    if not raw or not origins or len(raw) > MAX_RETURN_URL or raw != raw.strip():
        return None
    if "\\" in raw or any(ord(char) < 0x20 or ord(char) == 0x7F for char in raw):
        return None
    return raw if _origin_of(raw) in origins else None
