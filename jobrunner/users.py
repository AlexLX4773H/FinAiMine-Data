"""Users and roles: password hashing, login, and sessions that can be revoked."""

import base64
import hashlib
import hmac
import logging
import secrets
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any, Callable, Dict, List, MutableMapping, Optional

from .config import Settings, normalize_username
from .db import Db, UserRecord
from .ui_session import SCOPE_UI, SCOPE_WORKSPACE

log = logging.getLogger(__name__)

# Lowest first. The DB stores only the first four; the admin is the user set in .env.
ROLES = ("viewer", "reader", "writer", "contributor", "admin")
DB_ROLES = ("viewer", "reader", "writer", "contributor")
TOKEN_ROLES = ("reader", "writer", "contributor")
ROLE_LABELS = {
    "viewer": "Viewer", "reader": "Reader", "writer": "Writer", "contributor": "Contributor", "admin": "Admin",
}
SESSION_MAX_AGE_S = 7 * 24 * 3600
_VALID_SCOPES = (SCOPE_WORKSPACE, SCOPE_UI)

_SCRYPT_N, _SCRYPT_R, _SCRYPT_P = 16384, 8, 1
_MIN_PASSWORD, _MAX_PASSWORD = 12, 256

PASSWORD_RULES_MSG = "Passwords are 12 to 256 characters."
USERNAME_TAKEN_MSG = "That username is taken."
BAD_ROLE_MSG = "Pick viewer, reader, writer or contributor."
BAD_TOKEN_ROLE_MSG = "Pick reader, writer or contributor."
WRONG_CURRENT_MSG = "Your current password is wrong."
ENV_PASSWORD_MSG = "Your password is set in deploy/casaos/.env."
NO_SUCH_USER_MSG = "No such user."


@dataclass(frozen=True)
class CurrentUser:
    name: str
    role: str
    from_env: bool  # the admin, whose password lives in .env

    def can(self, role: str) -> bool:
        """True if this user's role is at least `role`."""
        return ROLES.index(self.role) >= ROLES.index(role)


def sees_predictions(user: CurrentUser, settings: Settings) -> bool:
    """True when `user` may receive model predictions (always true from reader upwards)."""
    return user.role != "viewer" or settings.viewer_predictions


def hash_password(password: str) -> str:
    """scrypt$n$r$p$salt$hash, with a fresh 16-byte salt and base64 for salt and hash."""
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, n=_SCRYPT_N, r=_SCRYPT_R, p=_SCRYPT_P)
    salt_b64, digest_b64 = base64.b64encode(salt).decode(), base64.b64encode(digest).decode()
    return f"scrypt${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}${salt_b64}${digest_b64}"


def verify_password(password: str, stored: str) -> bool:
    """True if `password` matches a hash_password() string; a malformed string never matches."""
    try:
        scheme, n, r, p, salt, expected = stored.split("$")
        if scheme != "scrypt":
            return False
        salt_raw, expected_raw = base64.b64decode(salt, validate=True), base64.b64decode(expected, validate=True)
        digest = hashlib.scrypt(password.encode(), salt=salt_raw, n=int(n), r=int(r), p=int(p),
                                dklen=len(expected_raw))
    except (ValueError, TypeError):  # wrong shape, bad base64 or integers, scrypt parameters out of range
        return False
    return hmac.compare_digest(digest, expected_raw)


def check_password_rules(password: str) -> None:
    if not _MIN_PASSWORD <= len(password) <= _MAX_PASSWORD:
        raise ValueError(PASSWORD_RULES_MSG)


@lru_cache(maxsize=None)
def _dummy_hash() -> str:
    """Made once per process; checked when there is no real hash, so a miss costs as much as a hit."""
    return hash_password(secrets.token_urlsafe(16))


class Users:
    """Login, session checks and user management. The admin comes from settings; everyone else from the DB."""

    def __init__(self, db: Db, settings: Settings, now: Callable[[], float] = time.time) -> None:
        self._db = db
        self._settings = settings
        self._now = now
        self._warned_shadow = False

    # ---------------------------------------------------------------- login and sessions
    def authenticate(self, username: str, password: str) -> Optional[CurrentUser]:
        """The user for a correct login, else None. Always one password check, whatever the username."""
        try:
            name = normalize_username(username)
        except ValueError:
            name = ""
        if name == self._settings.username:
            self._warn_if_shadowing(name)
            verify_password(password, _dummy_hash())  # the same cost as a DB user's check
            if hmac.compare_digest(password.encode(), self._settings.password.encode()):
                return CurrentUser(name, "admin", True)
            return None
        rec = self._db.get_user(name) if name else None
        matches = verify_password(password, rec.password_hash if rec else _dummy_hash())
        if rec is None or rec.disabled or not matches:
            return None
        self._db.update_user(name, last_login_at=self._iso())
        return CurrentUser(name, rec.role, False)

    def session_for(self, user: CurrentUser, *, scope: str = SCOPE_WORKSPACE) -> Dict[str, Any]:
        """What the web layer stores in the cookie; resolve() checks it on every request."""
        if scope not in _VALID_SCOPES:
            raise ValueError(f"Unknown session scope: {scope!r}")
        epoch = self._admin_epoch(user.name) if user.from_env else str(self._existing(user.name).session_epoch)
        return {"user": user.name, "epoch": epoch, "iat": int(self._now()), "scope": scope}

    def resolve(self, session: MutableMapping, *, scope: str = SCOPE_WORKSPACE) -> Optional[CurrentUser]:
        """The user a session still stands for, with their current role. Clears a session that names a user but is
        no good; an anonymous one is left alone, so a login form open in another tab keeps its CSRF token."""
        user = self._resolve(session, scope=scope)
        if user is None and "user" in session:
            session.clear()
        return user

    def resolve_readonly(self, session: Optional[MutableMapping], *, scope: str = SCOPE_WORKSPACE) -> Optional[CurrentUser]:
        """Same check as resolve(), without mutating or clearing the session mapping."""
        if session is None:
            return None
        return self._resolve(session, scope=scope)

    def _resolve(self, session: MutableMapping, *, scope: str = SCOPE_WORKSPACE) -> Optional[CurrentUser]:
        if scope not in _VALID_SCOPES:
            return None
        claim_scope = session.get("scope")
        # Existing Data workspace sessions created before scoped cookies lack a "scope" key; keep accepting them
        # for workspace only, while UI sessions must explicitly carry scope="ui".
        if scope == SCOPE_WORKSPACE:
            if claim_scope not in (None, SCOPE_WORKSPACE):
                return None
        elif claim_scope != SCOPE_UI:
            return None
        name, epoch, iat = session.get("user"), session.get("epoch"), session.get("iat")
        if not (isinstance(name, str) and isinstance(epoch, str) and type(iat) is int):
            return None
        if self._now() - iat > SESSION_MAX_AGE_S:
            return None
        if name == self._settings.username:
            return CurrentUser(name, "admin", True) if hmac.compare_digest(epoch, self._admin_epoch(name)) else None
        rec = self._db.get_user(name)
        if rec is None or rec.disabled or epoch != str(rec.session_epoch):
            return None
        return CurrentUser(name, rec.role, False)

    def _admin_epoch(self, name: str) -> str:
        """Changes when the .env password (or secret key) does, which ends the admin's sessions."""
        message = f"{name}\n{self._settings.password}".encode()
        return hmac.new(self._settings.secret_key.encode(), message, hashlib.sha256).hexdigest()

    def _warn_if_shadowing(self, name: str) -> None:
        if not self._warned_shadow and self._db.get_user(name) is not None:
            self._warned_shadow = True
            log.warning("A database user is named %r like the admin in .env; it can't log in. Delete it.", name)

    # ---------------------------------------------------------------- managing users
    def list(self) -> List[UserRecord]:
        return self._db.list_users()

    def create(self, username: str, role: str, password: str) -> UserRecord:
        if role not in DB_ROLES:
            raise ValueError(BAD_ROLE_MSG)
        name = normalize_username(username)
        if name == self._settings.username:
            raise ValueError(USERNAME_TAKEN_MSG)
        check_password_rules(password)
        stamp = self._iso()
        rec = UserRecord(username=name, role=role, password_hash=hash_password(password), disabled=False,
                         session_epoch=_new_epoch(), created_at=stamp, updated_at=stamp)
        try:
            self._db.insert_user(rec)
        except sqlite3.IntegrityError:
            raise ValueError(USERNAME_TAKEN_MSG) from None
        return rec

    def set_role(self, username: str, role: str) -> None:
        if role not in DB_ROLES:
            raise ValueError(BAD_ROLE_MSG)
        self._db.update_user(self._existing(username).username, role=role, updated_at=self._iso())

    def set_password(self, username: str, password: str) -> None:
        """Replace a user's password; their sessions end."""
        rec = self._existing(username)
        check_password_rules(password)
        self._db.update_user(rec.username, password_hash=hash_password(password), session_epoch=_new_epoch(),
                             updated_at=self._iso())

    def change_own_password(self, user: CurrentUser, current: str, new: str) -> None:
        """Ends all of the user's sessions, this one too: the caller re-issues it with session_for()."""
        if user.from_env:
            raise ValueError(ENV_PASSWORD_MSG)
        rec = self._db.get_user(user.name)
        if rec is None or not verify_password(current, rec.password_hash):
            raise ValueError(WRONG_CURRENT_MSG)
        self.set_password(user.name, new)

    def set_disabled(self, username: str, disabled: bool) -> None:
        """Disabling also ends the user's sessions."""
        rec = self._existing(username)
        fields: Dict[str, Any] = {"disabled": disabled, "updated_at": self._iso()}
        if disabled:
            fields["session_epoch"] = _new_epoch()
        self._db.update_user(rec.username, **fields)

    def delete(self, username: str) -> None:
        self._db.delete_user(self._existing(username).username)

    # ---------------------------------------------------------------- helpers
    def _existing(self, username: str) -> UserRecord:
        try:
            rec = self._db.get_user(normalize_username(username))
        except ValueError:
            rec = None
        if rec is None:
            raise ValueError(NO_SUCH_USER_MSG)
        return rec

    def _iso(self) -> str:
        return datetime.fromtimestamp(self._now(), timezone.utc).isoformat(timespec="seconds")


def _new_epoch() -> int:
    return secrets.randbits(63)
