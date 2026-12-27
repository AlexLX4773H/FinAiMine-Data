"""AES-256-GCM sealing for uploaded portfolios stored in jobrunner.db.

Keys are derived with HKDF-SHA256 from JOBRUNNER_PORTFOLIO_KEY (or JOBRUNNER_SECRET_KEY when empty)
using separate domain-separated info strings for encryption and case-folded name HMACs.
Every write uses a random 12-byte nonce, and AAD binds format version, owner, and portfolio id.
Nothing here ever logs or echoes portfolio contents, names, or keys.
"""

import hmac
import json
import math
import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

FORMAT_VERSION = 1
_NONCE_LEN = 12
_TAG_LEN = 16
_HEADER_LEN = 1
_MIN_SEALED_LEN = _HEADER_LEN + _NONCE_LEN + _TAG_LEN
_HKDF_SALT = b"finaimine-portfolio-seal-v1"
_ENC_INFO = b"finaimine-portfolio-enc-v1"
_NAME_MAC_INFO = b"finaimine-portfolio-name-mac-v1"
_KEY_CHECK_AAD = b"finaimine-portfolio-key-check-v1"
_KEY_CHECK_PLAINTEXT = b"finaimine-portfolio-key-ok-v1"
_VALID_KINDS = frozenset({"EQUITY", "ETF", "MUTUALFUND"})


class PortfolioUnreadable(Exception):
    """Raised when a sealed portfolio row cannot be authenticated, decoded, or validated."""


def _lp(value: str) -> bytes:
    encoded = value.encode("utf-8")
    return len(encoded).to_bytes(4, "big") + encoded


def _aad(version: int, owner: str, portfolio_id: str) -> bytes:
    return version.to_bytes(1, "big") + _lp(owner) + _lp(portfolio_id)


def _derive_key(secret: bytes, info: bytes) -> bytes:
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=_HKDF_SALT, info=info).derive(secret)


def _valid_number(value: Any, *, positive: bool) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    number = float(value)
    if not math.isfinite(number):
        return False
    return number > 0 if positive else number >= 0


def _validate_holding(item: Any) -> Dict[str, Any]:
    if not isinstance(item, dict):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    key = item.get("key")
    kind = item.get("kind")
    name = item.get("name")
    ticker = item.get("ticker")
    scheme_code = item.get("scheme_code")
    quantity = item.get("quantity")
    cost = item.get("cost")
    if not isinstance(key, str) or not isinstance(name, str) or kind not in _VALID_KINDS:
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    if (ticker is None) == (scheme_code is None):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    if ticker is not None and not isinstance(ticker, str):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    if scheme_code is not None and not isinstance(scheme_code, str):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    if not _valid_number(quantity, positive=True):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    if cost is not None and not _valid_number(cost, positive=False):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    return {
        "key": key,
        "kind": kind,
        "name": name,
        "ticker": ticker,
        "scheme_code": scheme_code,
        "quantity": float(quantity),
        "cost": None if cost is None else float(cost),
    }


def _validate_payload(raw: Any) -> Tuple[str, List[Dict[str, Any]]]:
    if not isinstance(raw, dict):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    name = raw.get("name")
    count = raw.get("count")
    holdings = raw.get("holdings")
    if not isinstance(name, str) or isinstance(count, bool) or not isinstance(count, int):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    if not isinstance(holdings, list) or count != len(holdings):
        raise PortfolioUnreadable("Sealed portfolio payload is invalid.")
    return name, [_validate_holding(h) for h in holdings]


class PortfolioSealer:
    """Seals and opens per-owner portfolio rows without retaining the raw secret string."""

    def __init__(self, secret: str, *, key_env: str = "JOBRUNNER_SECRET_KEY") -> None:
        if not secret:
            raise ValueError("Portfolio sealing secret must not be empty.")
        raw = secret.encode("utf-8")
        self._aead = AESGCM(_derive_key(raw, _ENC_INFO))
        self._name_key = _derive_key(raw, _NAME_MAC_INFO)
        self.key_env = key_env

    def name_mac(self, owner: str, name: str) -> str:
        """Deterministic owner-scoped HMAC-SHA256 hex digest of the case-folded portfolio name."""
        message = _lp(owner) + _lp(name.casefold())
        return hmac.digest(self._name_key, message, "sha256").hex()

    def seal(
        self, owner: str, portfolio_id: str, name: str, holdings: Sequence[Dict[str, Any]]
    ) -> Tuple[str, bytes]:
        """Return (name_mac, sealed_blob) for one portfolio row."""
        ordered = sorted(holdings, key=lambda h: (h["name"], h["key"]))
        payload = {"name": name, "count": len(ordered), "holdings": ordered}
        plaintext = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
        nonce = os.urandom(_NONCE_LEN)
        ciphertext = self._aead.encrypt(nonce, plaintext, _aad(FORMAT_VERSION, owner, portfolio_id))
        return self.name_mac(owner, name), bytes([FORMAT_VERSION]) + nonce + ciphertext

    def open(
        self,
        owner: str,
        portfolio_id: str,
        sealed: bytes,
        *,
        expected_name_mac: Optional[str] = None,
    ) -> Tuple[str, List[Dict[str, Any]]]:
        """Decrypt, authenticate, and validate one sealed portfolio row."""
        if not isinstance(sealed, (bytes, bytearray, memoryview)) or len(sealed) < _MIN_SEALED_LEN:
            raise PortfolioUnreadable("Sealed portfolio could not be opened.")
        blob = bytes(sealed)
        version = blob[0]
        if version != FORMAT_VERSION:
            raise PortfolioUnreadable("Sealed portfolio could not be opened.")
        nonce = blob[_HEADER_LEN:_HEADER_LEN + _NONCE_LEN]
        ciphertext = blob[_HEADER_LEN + _NONCE_LEN:]
        try:
            plaintext = self._aead.decrypt(nonce, ciphertext, _aad(version, owner, portfolio_id))
            parsed = json.loads(plaintext.decode("utf-8"))
        except (InvalidTag, ValueError, UnicodeDecodeError, RecursionError):
            raise PortfolioUnreadable("Sealed portfolio could not be opened.") from None
        name, holdings = _validate_payload(parsed)
        if expected_name_mac is not None:
            if not isinstance(expected_name_mac, str) or not hmac.compare_digest(
                expected_name_mac, self.name_mac(owner, name)
            ):
                raise PortfolioUnreadable("Sealed portfolio could not be opened.")
        return name, holdings

    def seal_check(self) -> bytes:
        """Seal a fixed sentinel value used to detect key mismatches at startup and on writes."""
        nonce = os.urandom(_NONCE_LEN)
        ciphertext = self._aead.encrypt(nonce, _KEY_CHECK_PLAINTEXT, bytes([FORMAT_VERSION]) + _KEY_CHECK_AAD)
        return bytes([FORMAT_VERSION]) + nonce + ciphertext

    def verify_check(self, sealed: bytes) -> bool:
        """True if `sealed` is a valid key-check blob created with this sealer's key."""
        if not isinstance(sealed, (bytes, bytearray, memoryview)) or len(sealed) < _MIN_SEALED_LEN:
            return False
        blob = bytes(sealed)
        if blob[0] != FORMAT_VERSION:
            return False
        nonce = blob[_HEADER_LEN:_HEADER_LEN + _NONCE_LEN]
        ciphertext = blob[_HEADER_LEN + _NONCE_LEN:]
        try:
            plaintext = self._aead.decrypt(nonce, ciphertext, bytes([FORMAT_VERSION]) + _KEY_CHECK_AAD)
        except InvalidTag:
            return False
        return hmac.compare_digest(plaintext, _KEY_CHECK_PLAINTEXT)
