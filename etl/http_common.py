"""HTTP status groups and Retry-After handling shared by the source clients."""

from typing import Optional

MAX_RETRY_AFTER_S = 30.0
REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
MISSING_CODES = frozenset({404, 410})


def parse_retry_after(header_value: Optional[str]) -> Optional[float]:
    if not header_value:
        return None
    try:
        seconds = float(header_value.strip())
    except ValueError:
        return None
    if seconds < 0:
        return None
    return min(seconds, MAX_RETRY_AFTER_S)
