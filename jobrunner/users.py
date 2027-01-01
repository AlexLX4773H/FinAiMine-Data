"""Users and roles: password hashing, login, signup, access requests, and revocable sessions."""

import hashlib
import hmac
import logging
import re
import secrets
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, MutableMapping, Optional, Tuple

from .config import Settings, normalize_username
from .db import (
    AccessRequestRow,
    DailySignupLimitError,
    Db,
    ENV_ADMIN_ACCOUNT_ID,
    EmailRequiredError,
    InvalidRoleRequestError,
    NoSuchUserError,
    PendingEmailChangeError,
    PendingRequestExistsError,
    StaleAccountError,
    StaleRequestError,
    TrackingDetachError,
    UserRecord,
    UsernameTakenError,
    new_account_id,
)
from .passwords import (
    PASSWORD_RULES_MSG,
    PasswordBusyError,
    TOO_MANY_ATTEMPTS_MSG,
    check_password_rules,
    dummy_hash,
    hash_password,
    needs_rehash,
    verify_password,
)
from .ui_session import SCOPE_UI, SCOPE_WORKSPACE

log = logging.getLogger(__name__)

# Lowest first. The DB stores all except admin; the admin is the user set in .env.
ROLES = ("viewer", "reader", "reader_plus", "writer", "contributor", "admin")
DB_ROLES = ("viewer", "reader", "reader_plus", "writer", "contributor")
TOKEN_ROLES = ("reader", "writer", "contributor")
REQUESTABLE_ROLES = DB_ROLES[1:]
ROLE_LABELS = {
    "viewer": "Viewer", "reader": "Reader", "reader_plus": "Reader+",
    "writer": "Writer", "contributor": "Contributor", "admin": "Admin",
}
# Listed one by one, not "writer and above": a role added later sees nothing of the US until it is put here.
US_ROLES = frozenset({"reader_plus", "writer", "contributor", "admin"})
SESSION_MAX_AGE_S = 7 * 24 * 3600
_VALID_SCOPES = (SCOPE_WORKSPACE, SCOPE_UI)

EMAIL_MAX_LEN = 254
REASON_MAX_LEN = 500
_EMAIL_RE = re.compile(r"[^@\s]+@[^@\s.]+(?:\.[^@\s.]+)+")

USERNAME_TAKEN_MSG = "That username is taken."
BAD_ROLE_MSG = "Pick Viewer, Reader, Reader+, Writer or Contributor."
BAD_TOKEN_ROLE_MSG = "Pick reader, writer or contributor."
WRONG_CURRENT_MSG = "Your current password is wrong."
ENV_PASSWORD_MSG = "Your password is set in deploy/casaos/.env."
ADMIN_MANAGED_MSG = "The admin account is managed outside the dashboard."
NO_SUCH_USER_MSG = "No such user."
EMAIL_INVALID_MSG = "Enter a valid email address."
EMAIL_PENDING_MSG = "Withdraw your request before changing email."
EMAIL_REQUIRED_MSG = "Add an email address first."
STALE_CREDENTIAL_MSG = "Account changed. Sign in again."
HIGHER_ROLE_MSG = "Choose a higher role."
REASON_TOO_LONG_MSG = "Use 500 characters or fewer."
PENDING_EXISTS_MSG = "You already have a pending request."
STALE_REQUEST_MSG = "This request is no longer pending."
SIGNUP_FULL_MSG = "Account creation is full for today."
US_ACCESS_DENIED_MSG = "US stocks are not available to this account."  # the dashboard compares this text

__all__ = [
    "ROLES",
    "DB_ROLES",
    "TOKEN_ROLES",
    "REQUESTABLE_ROLES",
    "ROLE_LABELS",
    "SESSION_MAX_AGE_S",
    "PASSWORD_RULES_MSG",
    "TOO_MANY_ATTEMPTS_MSG",
    "USERNAME_TAKEN_MSG",
    "BAD_ROLE_MSG",
    "BAD_TOKEN_ROLE_MSG",
    "WRONG_CURRENT_MSG",
    "ENV_PASSWORD_MSG",
    "ADMIN_MANAGED_MSG",
    "NO_SUCH_USER_MSG",
    "EMAIL_INVALID_MSG",
    "EMAIL_PENDING_MSG",
    "EMAIL_REQUIRED_MSG",
    "STALE_CREDENTIAL_MSG",
    "HIGHER_ROLE_MSG",
    "REASON_TOO_LONG_MSG",
    "PENDING_EXISTS_MSG",
    "STALE_REQUEST_MSG",
    "SIGNUP_FULL_MSG",
    "US_ACCESS_DENIED_MSG",
    "PasswordBusyError",
    "UsernameTakenError",
    "DailySignupLimitError",
    "StaleAccountError",
    "PendingEmailChangeError",
    "PendingRequestExistsError",
    "EmailRequiredError",
    "InvalidRoleRequestError",
    "StaleRequestError",
    "TrackingDetachError",
    "ENV_ADMIN_ACCOUNT_ID",
    "CurrentUser",
    "Users",
    "check_password_rules",
    "hash_password",
    "verify_password",
    "validate_email",
    "validate_reason",
    "sees_predictions",
    "sees_us",
]


@dataclass(frozen=True)
class CurrentUser:
    name: str
    role: str
    from_env: bool  # the admin, whose password lives in .env
    account_id: str  # opaque permanent id (32 hex for stored accounts, ENV_ADMIN_ACCOUNT_ID for .env admin)

    def can(self, role: str) -> bool:
        """True if this user's role is at least `role`."""
        return ROLES.index(self.role) >= ROLES.index(role)


def sees_predictions(user: CurrentUser, settings: Settings) -> bool:
    """True when `user` may receive model predictions (always true from reader upwards)."""
    return user.role != "viewer" or settings.viewer_predictions


def sees_us(user: CurrentUser) -> bool:
    """True when `user` may receive anything about US stocks. The only rule for it; there is no setting."""
    return user.role in US_ROLES


def validate_email(raw: Optional[str]) -> Optional[str]:
    """Trim email; empty clears to None. Enforce length, control check, and simple address shape."""
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if len(cleaned) > EMAIL_MAX_LEN:
        raise ValueError(EMAIL_INVALID_MSG)
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned):
        raise ValueError(EMAIL_INVALID_MSG)
    if not _EMAIL_RE.fullmatch(cleaned):
        raise ValueError(EMAIL_INVALID_MSG)
    return cleaned


def validate_reason(raw: Optional[str]) -> str:
    cleaned = (raw or "").strip()
    if len(cleaned) > REASON_MAX_LEN:
        raise ValueError(REASON_TOO_LONG_MSG)
    return cleaned


def _dummy_hash() -> str:
    return dummy_hash()


class Users:
    """Login, session checks, signup, access requests, and user management."""

    def __init__(
        self,
        db: Db,
        settings: Settings,
        now: Callable[[], float] = time.time,
        on_change: Optional[Callable[[], None]] = None,
    ) -> None:
        self._db = db
        self._settings = settings
        self._now = now
        self._on_change = on_change
        self._warned_shadow = False

    def set_on_change(self, callback: Optional[Callable[[], None]]) -> None:
        self._on_change = callback

    def _notify_change(self) -> None:
        if self._on_change is not None:
            self._on_change()

    # ---------------------------------------------------------------- login and sessions
    def _authenticate(self, username: str, password: str) -> Optional[Tuple[CurrentUser, str]]:
        """Always perform one KDF check. Returns (user, committed_epoch) or None."""
        try:
            name = normalize_username(username)
        except ValueError:
            name = ""
        if name == self._settings.username:
            self._warn_if_shadowing(name)
            verify_password(password, _dummy_hash())
            if hmac.compare_digest(password.encode(), self._settings.password.encode()):
                return CurrentUser(name, "admin", True, ENV_ADMIN_ACCOUNT_ID), self._admin_epoch(name)
            return None
        rec = self._db.get_user(name) if name else None
        matches = verify_password(password, rec.password_hash if rec else _dummy_hash())
        if rec is None or rec.disabled or not matches:
            return None
        if needs_rehash(rec.password_hash):
            try:
                new_hash = hash_password(password)
            except PasswordBusyError:
                log.debug("Skipping password hash upgrade for %r: KDF busy.", name)
            else:
                upgraded = self._db.rehash_password_cas(
                    name, rec.password_hash, rec.session_epoch, new_hash, self._iso()
                )
                if upgraded:
                    self._notify_change()
        # A plain login updates only last_login_at (never signals a Delta mirror commit).
        self._db.update_user(name, last_login_at=self._iso())
        return CurrentUser(name, rec.role, False, rec.account_id), str(rec.session_epoch)

    def authenticate(self, username: str, password: str) -> Optional[CurrentUser]:
        """The user for a correct login, else None. Always one password check, whatever the username."""
        result = self._authenticate(username, password)
        return result[0] if result is not None else None

    def authenticate_for_session(self, username: str, password: str) -> Optional[Tuple[CurrentUser, str]]:
        """Return (user, verified_epoch) so callers never reread a replacement row to mint cookies."""
        return self._authenticate(username, password)

    def session_for(
        self,
        user: CurrentUser,
        *,
        scope: str = SCOPE_WORKSPACE,
        epoch: Optional[str] = None,
    ) -> Dict[str, Any]:
        """What the web layer stores in the cookie; resolve() checks it on every request."""
        if scope not in _VALID_SCOPES:
            raise ValueError(f"Unknown session scope: {scope!r}")
        if epoch is None:
            epoch = self._admin_epoch(user.name) if user.from_env else str(self._existing(user.name).session_epoch)
        return {"user": user.name, "epoch": epoch, "iat": int(self._now()), "scope": scope}

    def resolve(self, session: MutableMapping, *, scope: str = SCOPE_WORKSPACE) -> Optional[CurrentUser]:
        """The user a session still stands for, with their current role. Clears invalid named sessions."""
        user = self._resolve(session, scope=scope)
        if user is None and "user" in session:
            session.clear()
        return user

    def resolve_readonly(
        self,
        session: Optional[MutableMapping],
        *,
        scope: str = SCOPE_WORKSPACE,
    ) -> Optional[CurrentUser]:
        """Same check as resolve(), without mutating or clearing the session mapping."""
        if session is None:
            return None
        return self._resolve(session, scope=scope)

    def _resolve(self, session: MutableMapping, *, scope: str = SCOPE_WORKSPACE) -> Optional[CurrentUser]:
        if scope not in _VALID_SCOPES:
            return None
        claim_scope = session.get("scope")
        # Legacy Data workspace sessions lack a "scope" key; keep accepting them for workspace only.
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
            return (
                CurrentUser(name, "admin", True, ENV_ADMIN_ACCOUNT_ID)
                if hmac.compare_digest(epoch, self._admin_epoch(name))
                else None
            )
        rec = self._db.get_user(name)
        if rec is None or rec.disabled or epoch != str(rec.session_epoch):
            return None
        return CurrentUser(name, rec.role, False, rec.account_id)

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

    def get(self, username: str) -> Optional[UserRecord]:
        return self._db.get_user(username)

    def create(self, username: str, role: str, password: str, *, email: Optional[str] = None) -> UserRecord:
        """Admin creation: lifts any prior reservation for this username."""
        if role not in DB_ROLES:
            raise ValueError(BAD_ROLE_MSG)
        name = normalize_username(username)
        if name == self._settings.username:
            raise ValueError(USERNAME_TAKEN_MSG)
        check_password_rules(password)
        cleaned_email = validate_email(email)
        stamp = self._iso()
        rec = UserRecord(
            username=name, role=role, password_hash=hash_password(password), disabled=False,
            session_epoch=_new_epoch(), created_at=stamp, updated_at=stamp,
            email=cleaned_email, created_via="admin", account_id=new_account_id(),
        )
        try:
            self._db.insert_user(rec, lift_reservation=True, admin_username=self._settings.username)
        except sqlite3.IntegrityError:
            raise ValueError(USERNAME_TAKEN_MSG) from None
        self._notify_change()
        return rec

    def signup(self, username: str, password: str, email: Optional[str] = None) -> Tuple[CurrentUser, str]:
        """Public self-registration: always creates a viewer; enforces reserved names and UTC daily cap."""
        name = normalize_username(username)
        if name == self._settings.username:
            raise ValueError(USERNAME_TAKEN_MSG)
        check_password_rules(password)
        cleaned_email = validate_email(email)
        utc_date = self._utc_date()
        # Prechecks before spending Argon2id work.
        if self._db.get_user(name) is not None or self._db.is_username_reserved(name):
            raise ValueError(USERNAME_TAKEN_MSG)
        if self._db.signup_count_for_date(utc_date) >= self._settings.signup_daily_limit:
            raise DailySignupLimitError(SIGNUP_FULL_MSG)
        stamp = self._iso()
        epoch = _new_epoch()
        account_id = new_account_id()
        rec = UserRecord(
            username=name, role="viewer", password_hash=hash_password(password), disabled=False,
            session_epoch=epoch, created_at=stamp, updated_at=stamp,
            email=cleaned_email, created_via="signup", account_id=account_id,
        )
        try:
            self._db.create_signup_user(rec, utc_date, self._settings.signup_daily_limit)
        except UsernameTakenError:
            raise ValueError(USERNAME_TAKEN_MSG) from None
        self._notify_change()
        return CurrentUser(name, "viewer", False, account_id), str(epoch)

    def set_role(self, username: str, role: str) -> None:
        if role not in DB_ROLES:
            raise ValueError(BAD_ROLE_MSG)
        name = self._existing(username).username
        try:
            changed = self._db.set_user_role(name, role, self._iso())
        except NoSuchUserError:
            raise ValueError(NO_SUCH_USER_MSG) from None
        if changed:
            self._notify_change()

    def set_password(self, username: str, password: str) -> None:
        """Replace a user's password; their sessions end."""
        rec = self._existing(username)
        check_password_rules(password)
        try:
            self._db.reset_user_password(rec.username, hash_password(password), _new_epoch(), self._iso())
        except NoSuchUserError:
            raise ValueError(NO_SUCH_USER_MSG) from None
        self._notify_change()

    def verify_current_and_change_password(
        self,
        user: CurrentUser,
        current: str,
        new: str,
        *,
        expected_epoch: Optional[str] = None,
    ) -> str:
        """Verify current password outside SQLite write lock, then CAS-update with a new epoch."""
        if user.from_env:
            raise ValueError(ENV_PASSWORD_MSG)
        rec = self._db.get_user(user.name)
        if rec is None or rec.disabled:
            verify_password(current, _dummy_hash())
            raise ValueError(WRONG_CURRENT_MSG)
        if expected_epoch is not None and str(rec.session_epoch) != expected_epoch:
            raise StaleAccountError(STALE_CREDENTIAL_MSG)
        if not verify_password(current, rec.password_hash):
            raise ValueError(WRONG_CURRENT_MSG)
        check_password_rules(new)
        new_hash = hash_password(new)
        new_epoch = _new_epoch()
        committed = self._db.change_own_password_cas(
            user.name, rec.session_epoch, rec.password_hash, new_hash, new_epoch, self._iso()
        )
        self._notify_change()
        return str(committed)

    def change_own_password(self, user: CurrentUser, current: str, new: str) -> None:
        """Ends all of the user's sessions, this one too: the caller re-issues it with session_for()."""
        self.verify_current_and_change_password(user, current, new)

    def set_disabled(self, username: str, disabled: bool) -> None:
        """Disabling also ends the user's sessions and cancels pending access requests."""
        rec = self._existing(username)
        try:
            changed = self._db.set_user_disabled(rec.username, disabled, _new_epoch(), self._iso())
        except NoSuchUserError:
            raise ValueError(NO_SUCH_USER_MSG) from None
        if changed:
            self._notify_change()

    def delete(self, username: str) -> None:
        name = self._existing(username).username
        self._db.delete_user(name, admin_username=self._settings.username)
        self._notify_change()

    # ---------------------------------------------------------------- profile and access requests
    def set_own_email(self, username: str, expected_epoch: str, email: Optional[str]) -> None:
        cleaned = validate_email(email)
        epoch_int = _parse_epoch_int(expected_epoch)
        changed = self._db.update_own_email(username, epoch_int, cleaned, self._iso())
        if changed:
            self._notify_change()

    def latest_access_request(self, username: str) -> Optional[AccessRequestRow]:
        return self._db.get_latest_access_request(username)

    def list_pending_access_requests(self) -> List[AccessRequestRow]:
        return self._db.list_pending_access_requests()

    def count_pending_access_requests(self) -> int:
        return self._db.count_pending_access_requests()

    def create_access_request(
        self,
        username: str,
        expected_epoch: str,
        requested_role: str,
        reason: str,
    ) -> AccessRequestRow:
        if requested_role not in REQUESTABLE_ROLES:
            raise InvalidRoleRequestError(HIGHER_ROLE_MSG)
        cleaned_reason = validate_reason(reason)
        epoch_int = _parse_epoch_int(expected_epoch)
        return self._db.create_access_request(username, epoch_int, requested_role, cleaned_reason, self._iso())

    def withdraw_access_request(self, username: str, expected_epoch: str, request_id: int) -> None:
        epoch_int = _parse_epoch_int(expected_epoch)
        self._db.withdraw_access_request(username, epoch_int, request_id)

    def approve_access_request(self, request_id: int) -> Tuple[str, str, str]:
        result = self._db.approve_access_request(request_id, self._settings.username, self._iso())
        self._notify_change()
        return result

    def reject_access_request(self, request_id: int) -> None:
        self._db.reject_access_request(request_id)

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

    def _utc_date(self) -> str:
        return datetime.fromtimestamp(self._now(), timezone.utc).strftime("%Y-%m-%d")


def _parse_epoch_int(epoch: str) -> int:
    if not isinstance(epoch, str) or not epoch.isdigit():
        raise StaleAccountError(STALE_CREDENTIAL_MSG)
    return int(epoch)


def _new_epoch() -> int:
    return secrets.randbits(63)
