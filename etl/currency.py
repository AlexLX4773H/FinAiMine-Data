"""Reading the currency codes data providers report."""

import math
import re
from typing import Any, Optional

_CURRENCY_CODE_RE = re.compile(r"^[A-Z]{3}$")
# Uppercase minor-unit codes (e.g. GBX = British pence, ZAC = South African cents, ILA = Israeli agorot).
# Mixed-case codes like "GBp" are already rejected by _CURRENCY_CODE_RE.
_MINOR_UNIT_CODES = frozenset({"GBX", "ZAC", "ILA"})


def is_blank_currency(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return isinstance(value, str) and not value.strip()


def parse_currency_code(value: Any) -> Optional[str]:
    """Return an uppercase 3-letter major currency code, or None for missing/odd/minor-unit values."""
    if not isinstance(value, str):
        return None
    code = value.strip()
    if not _CURRENCY_CODE_RE.match(code) or code in _MINOR_UNIT_CODES:
        return None
    return code
