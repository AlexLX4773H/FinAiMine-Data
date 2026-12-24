"""API tokens (NEW_PLAN_06 D9): made by the admin, shown once, stored only as a hash, refused once revoked."""

import hashlib
import logging
import re
import sqlite3
from datetime import datetime, timezone

import pytest

from jobrunner import tokens

TEST_TOKEN_NAME = "finaimine-ai"
_RAW_RE = re.compile(r"(fam_[A-Za-z0-9_-]{20,})")


def _post(client, url, data=None, **kw):
    return client.post(url, data=data or {}, headers={"X-CSRF-Token": client.csrf}, **kw)


def test_token_has_the_prefix_and_acts_with_its_role(db):
    raw = tokens.create(db, TEST_TOKEN_NAME, "writer")
    assert raw.startswith(tokens.PREFIX) and len(raw) > 40
    user = tokens.resolve(db, raw)
    assert (user.name, user.role, user.from_env) == ("token-finaimine-ai", "writer", False)
    assert user.can("reader") and user.can("writer") and not user.can("contributor")


def test_the_database_holds_only_the_hash(db):
    raw = tokens.create(db, TEST_TOKEN_NAME, "reader")
    with sqlite3.connect(db.path) as conn:
        rows = conn.execute("SELECT * FROM api_tokens").fetchall()
    assert len(rows) == 1
    assert raw not in [str(v) for v in rows[0]]
    assert hashlib.sha256(raw.encode("utf-8")).hexdigest() in rows[0]


@pytest.mark.parametrize("raw", ["", "fam_", "fam_nope", "not-a-token", "Bearer fam_x"])
def test_unknown_or_malformed_tokens_are_nobody(db, raw):
    tokens.create(db, TEST_TOKEN_NAME, "reader")
    assert tokens.resolve(db, raw) is None


def test_a_revoked_token_is_nobody(db):
    raw = tokens.create(db, TEST_TOKEN_NAME, "reader")
    tokens.revoke(db, TEST_TOKEN_NAME)
    assert tokens.resolve(db, raw) is None
    assert tokens.list_tokens(db)[0].revoked is True


@pytest.mark.parametrize("bad", ["ab", "Has Space", "x" * 33, "../etc"])
def test_token_name_follows_the_username_rule(db, bad):
    with pytest.raises(ValueError, match="3–32 characters"):
        tokens.create(db, bad, "reader")


@pytest.mark.parametrize("role", ["admin", "viewer"])
def test_a_token_is_never_admin_or_viewer(db, role):
    with pytest.raises(ValueError, match="reader, writer or contributor"):
        tokens.create(db, TEST_TOKEN_NAME, role)


def test_viewer_token_is_refused_on_the_users_page(client_as, db):
    r = _post(client_as("admin"), "/users/tokens", {"name": TEST_TOKEN_NAME, "role": "viewer"})
    assert r.status_code == 400 and "Pick reader, writer or contributor." in r.text
    assert tokens.list_tokens(db) == []


def test_an_active_name_is_taken_but_a_revoked_one_can_be_reissued(db):
    first = tokens.create(db, TEST_TOKEN_NAME, "reader")
    with pytest.raises(ValueError, match="taken"):
        tokens.create(db, TEST_TOKEN_NAME, "reader")
    tokens.revoke(db, TEST_TOKEN_NAME)
    second = tokens.create(db, TEST_TOKEN_NAME, "writer")
    assert tokens.resolve(db, first) is None
    assert tokens.resolve(db, second).role == "writer"


def test_last_used_is_written_at_most_once_a_minute(db):
    raw = tokens.create(db, TEST_TOKEN_NAME, "reader")
    at = lambda m, s: datetime(2026, 12, 9, 10, m, s, tzinfo=timezone.utc)  # noqa: E731
    tokens.resolve(db, raw, now=at(0, 0))
    first = tokens.list_tokens(db)[0].last_used_at
    assert first is not None
    tokens.resolve(db, raw, now=at(0, 30))
    assert tokens.list_tokens(db)[0].last_used_at == first
    tokens.resolve(db, raw, now=at(1, 1))
    assert tokens.list_tokens(db)[0].last_used_at > first


def test_revoking_an_unknown_token_says_so(db):
    with pytest.raises(ValueError, match="No such token"):
        tokens.revoke(db, TEST_TOKEN_NAME)


# ------------------------------------------------------------------ the Users page
def test_admin_creates_a_token_and_sees_it_only_once(client_as, db):
    a = client_as("admin")
    r = _post(a, "/users/tokens", {"name": TEST_TOKEN_NAME, "role": "reader"})
    assert r.status_code == 200 and r.headers["Cache-Control"] == "private, no-store"
    raw = _RAW_RE.search(r.text).group(1)
    assert r.text.count(raw) == 1
    assert tokens.resolve(db, raw).name == "token-finaimine-ai"
    later = a.get("/users").text
    assert raw not in later and TEST_TOKEN_NAME in later


def test_admin_revokes_a_token(client_as, db):
    raw = tokens.create(db, TEST_TOKEN_NAME, "reader")
    a = client_as("admin")
    r = _post(a, f"/users/tokens/{TEST_TOKEN_NAME}/revoke", follow_redirects=False)
    assert r.status_code == 303 and tokens.resolve(db, raw) is None
    assert "Revoked" in a.get("/users").text


def test_only_the_admin_manages_tokens(client_as, db):
    c = client_as("contributor")
    assert _post(c, "/users/tokens", {"name": TEST_TOKEN_NAME, "role": "reader"}).status_code == 403
    assert tokens.list_tokens(db) == []
    tokens.create(db, TEST_TOKEN_NAME, "reader")
    assert _post(c, f"/users/tokens/{TEST_TOKEN_NAME}/revoke").status_code == 403
    assert tokens.list_tokens(db)[0].revoked is False


def test_a_bad_token_name_is_refused_on_the_users_page(client_as, db):
    r = _post(client_as("admin"), "/users/tokens", {"name": "Bad Name!", "role": "reader"})
    assert r.status_code == 400 and 'role="alert">Usernames are 3–32 characters' in r.text
    assert tokens.list_tokens(db) == []


def test_a_token_is_never_logged(client_as, client, db, caplog):
    with caplog.at_level(logging.DEBUG):
        r = _post(client_as("admin"), "/users/tokens", {"name": TEST_TOKEN_NAME, "role": "reader"})
        raw = _RAW_RE.search(r.text).group(1)
        assert client.get("/api/config", headers={"Authorization": f"Bearer {raw}"}).status_code == 200
        client.get("/api/config", headers={"Authorization": f"Bearer {raw}x"})
    assert raw not in caplog.text
