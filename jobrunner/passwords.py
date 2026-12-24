"""Password hashing (Argon2id), legacy scrypt verification, and bounded KDF concurrency."""

import base64
import hashlib
import hmac
import secrets
import threading
from typing import Callable, Optional, TypeVar

from argon2 import PasswordHasher, Type
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

_T = TypeVar("_T")

_ARGON2_MEMORY_KIB = 65536
_ARGON2_TIME_COST = 3
_ARGON2_PARALLELISM = 1
_ARGON2_SALT_LEN = 16
_ARGON2_HASH_LEN = 32

_SCRYPT_N = 16384
_SCRYPT_R = 8
_SCRYPT_P = 1
_SCRYPT_SALT_LEN = 16
_SCRYPT_DKLEN = 64  # Python hashlib.scrypt default used by earlier FinAiMine hashes

MIN_PASSWORD_LEN = 12
MAX_PASSWORD_LEN = 256
PASSWORD_RULES_MSG = "Passwords are 12 to 256 characters."
TOO_MANY_ATTEMPTS_MSG = "Too many attempts. Try again in a few minutes."

_HASHER = PasswordHasher(
    time_cost=_ARGON2_TIME_COST,
    memory_cost=_ARGON2_MEMORY_KIB,
    parallelism=_ARGON2_PARALLELISM,
    hash_len=_ARGON2_HASH_LEN,
    salt_len=_ARGON2_SALT_LEN,
    type=Type.ID,
)

# Shared bounded cap across all KDF work so concurrent logins/signups cannot exhaust RAM or CPU.
KDF_WAIT_S = 2.0
_KDF_SLOTS = threading.BoundedSemaphore(2)
_DUMMY_LOCK = threading.Lock()
_DUMMY_HASH: Optional[str] = None


class PasswordBusyError(Exception):
    """Raised when both KDF slots are currently occupied."""

    def __init__(self) -> None:
        super().__init__(TOO_MANY_ATTEMPTS_MSG)


def check_password_rules(password: str) -> None:
    if not MIN_PASSWORD_LEN <= len(password) <= MAX_PASSWORD_LEN:
        raise ValueError(PASSWORD_RULES_MSG)


def _with_kdf_slot(fn: Callable[[], _T]) -> _T:
    if not _KDF_SLOTS.acquire(timeout=KDF_WAIT_S):
        raise PasswordBusyError()
    try:
        return fn()
    finally:
        _KDF_SLOTS.release()


def dummy_hash() -> str:
    """Lazily precompute one Argon2id hash per process for constant-work misses and admin checks."""
    global _DUMMY_HASH
    if _DUMMY_HASH is None:
        with _DUMMY_LOCK:
            if _DUMMY_HASH is None:
                _DUMMY_HASH = _HASHER.hash(secrets.token_urlsafe(16))
    return _DUMMY_HASH


def hash_password(password: str) -> str:
    """Hash a password with Argon2id (m=65536 KiB, t=3, p=1, salt=16, digest=32, PHC format)."""
    return _with_kdf_slot(lambda: _HASHER.hash(password))


def _is_valid_scrypt_format(stored: str) -> Optional[tuple[bytes, bytes]]:
    parts = stored.split("$")
    if len(parts) != 6:
        return None
    scheme, n, r, p, salt, expected = parts
    if scheme != "scrypt" or n != str(_SCRYPT_N) or r != str(_SCRYPT_R) or p != str(_SCRYPT_P):
        return None
    try:
        salt_raw = base64.b64decode(salt, validate=True)
        expected_raw = base64.b64decode(expected, validate=True)
    except (ValueError, TypeError):
        return None
    if len(salt_raw) != _SCRYPT_SALT_LEN or len(expected_raw) != _SCRYPT_DKLEN:
        return None
    return salt_raw, expected_raw


def verify_password(password: str, stored: str) -> bool:
    """Verify `password` against an Argon2id PHC string or legacy fixed-cost scrypt hash."""
    if not isinstance(stored, str) or not stored:
        return False

    def _check() -> bool:
        if stored.startswith("$argon2id$"):
            try:
                return _HASHER.verify(stored, password)
            except (VerifyMismatchError, VerificationError, InvalidHashError):
                return False
        parsed = _is_valid_scrypt_format(stored)
        if parsed is None:
            return False
        salt_raw, expected_raw = parsed
        try:
            digest = hashlib.scrypt(
                password.encode(),
                salt=salt_raw,
                n=_SCRYPT_N,
                r=_SCRYPT_R,
                p=_SCRYPT_P,
                dklen=_SCRYPT_DKLEN,
            )
        except (ValueError, TypeError):
            return False
        return hmac.compare_digest(digest, expected_raw)

    return _with_kdf_slot(_check)


def needs_rehash(stored: str) -> bool:
    """True when a verified hash should be upgraded to the current Argon2id parameters."""
    if not isinstance(stored, str) or not stored:
        return False
    if stored.startswith("$argon2id$"):
        try:
            return _HASHER.check_needs_rehash(stored)
        except InvalidHashError:
            return False
    return _is_valid_scrypt_format(stored) is not None
