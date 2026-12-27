"""
API tokens for other apps (NEW_PLAN_06 D9).

The admin makes them on the Users page. A token is "fam_" + 32 random bytes (urlsafe base64). It is shown once,
kept only as its sha256 (32 random bytes need no slow hash), and never logged. A request with
`Authorization: Bearer <token>` acts as the user "token-<name>" with the token's role, and only on the routes
that allow tokens (the /api/config and /api/state routes).
"""

import hashlib
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from jobrunner.config import normalize_username
from jobrunner.db import ApiTokenRow, Db
from jobrunner.users import BAD_TOKEN_ROLE_MSG, TOKEN_ROLES, CurrentUser

PREFIX = "fam_"
NAME_TAKEN_MSG = "That token name is taken. Revoke the old token first to reissue it."
NO_SUCH_TOKEN_MSG = "No such token."
TOUCH_EVERY = timedelta(minutes=1)  # last_used_at is written at most this often


def hash_token(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _iso(when: datetime) -> str:
    return when.astimezone(timezone.utc).isoformat(timespec="seconds")


def create(db: Db, name: str, role: str, now: Optional[datetime] = None) -> str:
    """Make a token and return it; this is the only time it exists in plain text.

    The name follows the username rule. A revoked token's name can be reissued; an active one's can't.
    """
    name = normalize_username(name)
    if role not in TOKEN_ROLES:
        raise ValueError(BAD_TOKEN_ROLE_MSG)
    raw = PREFIX + secrets.token_urlsafe(32)
    db.delete_revoked_token(name)
    try:
        db.insert_token(name, role, hash_token(raw), _iso(now or datetime.now(timezone.utc)))
    except sqlite3.IntegrityError:
        raise ValueError(NAME_TAKEN_MSG) from None
    return raw


def revoke(db: Db, name: str) -> None:
    """Refuse the token from the next request on."""
    if not db.revoke_token(name):
        raise ValueError(NO_SUCH_TOKEN_MSG)


def list_tokens(db: Db) -> List[ApiTokenRow]:
    return db.list_tokens()


def resolve(db: Db, raw: str, now: Optional[datetime] = None) -> Optional[CurrentUser]:
    """The user a token acts as, or None for anything that isn't an active token."""
    if not raw or not raw.startswith(PREFIX) or len(raw) <= len(PREFIX):
        return None
    row = db.get_token_by_hash(hash_token(raw))
    if row is None or row.revoked:
        return None
    now = now or datetime.now(timezone.utc)
    last = datetime.fromisoformat(row.last_used_at) if row.last_used_at else None
    if last is None or now - last >= TOUCH_EVERY:
        db.touch_token(row.id, _iso(now))
    return CurrentUser(name=f"token-{row.name}", role=row.role, from_env=False, account_id=f"token:{row.id}")
