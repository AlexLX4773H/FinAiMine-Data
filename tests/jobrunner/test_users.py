import dataclasses
import logging
import re

import pytest

from jobrunner.config import load_settings
from jobrunner.db import UserRecord
from jobrunner.users import (
    DB_ROLES, ENV_ADMIN_ACCOUNT_ID, ROLE_LABELS, ROLES, SESSION_MAX_AGE_S, TOKEN_ROLES, CurrentUser, Users,
    check_password_rules, hash_password, sees_predictions, verify_password,
)

TEST_PASSWORD = "test-password-123"  # as in conftest
PW = "pw-bob-1234567"


@pytest.fixture
def users(db, settings):
    return Users(db, settings)


def test_hash_round_trip_and_format():
    h = hash_password("correct horse battery")
    assert h.startswith("$argon2id$v=19$m=65536,t=3,p=1$")
    assert verify_password("correct horse battery", h) and not verify_password("correct horse batterz", h)
    assert hash_password("correct horse battery") != h  # salted


@pytest.mark.parametrize("stored", ["", "plain", "scrypt$16384$8$1$only-four", "md5$1$2$3$AAAA$AAAA",
                                    "scrypt$x$8$1$AAAA$AAAA", "scrypt$16384$8$1$!!$!!"])
def test_verify_password_is_false_for_a_malformed_hash(stored):
    assert verify_password("whatever-password", stored) is False


def test_roles_are_ordered_lowest_first():
    assert ROLES == ("viewer", "reader", "reader_plus", "writer", "contributor", "admin")
    assert DB_ROLES == ("viewer", "reader", "reader_plus", "writer", "contributor")
    assert TOKEN_ROLES == ("reader", "writer", "contributor")
    assert ROLE_LABELS == {
        "viewer": "Viewer", "reader": "Reader", "reader_plus": "Reader+", "writer": "Writer", "contributor": "Contributor", "admin": "Admin",
    }


def test_can_compares_role_rank():
    viewer = CurrentUser("v", "viewer", False, "id-v")
    assert viewer.can("viewer") and not viewer.can("reader")
    writer = CurrentUser("w", "writer", False, "id-w")
    assert writer.can("viewer") and writer.can("reader") and writer.can("writer") and not writer.can("contributor")
    assert CurrentUser("a", "admin", True, ENV_ADMIN_ACCOUNT_ID).can("admin")


def test_sees_predictions_depends_on_role_and_setting(settings):
    off = dataclasses.replace(settings, viewer_predictions=False)
    on = dataclasses.replace(settings, viewer_predictions=True)
    for role in ("reader", "reader_plus", "writer", "contributor", "admin"):
        u = CurrentUser(role, role, role == "admin", ENV_ADMIN_ACCOUNT_ID if role == "admin" else f"id-{role}")
        assert sees_predictions(u, off) is True
        assert sees_predictions(u, on) is True
    viewer = CurrentUser("v", "viewer", False, "id-v")
    assert sees_predictions(viewer, off) is False
    assert sees_predictions(viewer, on) is True


@pytest.mark.parametrize("pw, ok", [("a" * 11, False), ("a" * 12, True), ("a" * 256, True), ("a" * 257, False)])
def test_password_length_rules(pw, ok):
    if ok:
        check_password_rules(pw)
    else:
        with pytest.raises(ValueError, match="Passwords are 12 to 256 characters."):
            check_password_rules(pw)


def test_env_admin_logs_in_whatever_the_case(users):
    assert users.authenticate(" Admin ", TEST_PASSWORD) == CurrentUser("admin", "admin", True, ENV_ADMIN_ACCOUNT_ID)


def test_env_admin_wrong_password_fails(users):
    assert users.authenticate("admin", TEST_PASSWORD + "x") is None


def test_unknown_user_costs_one_hash_check(users, monkeypatch):
    calls = []
    monkeypatch.setattr("jobrunner.users.verify_password", lambda pw, h: calls.append(1) or False)
    assert users.authenticate("nobody", "whatever-password") is None
    assert calls == [1]


@pytest.mark.parametrize("name", ["", "  ", "no", "bad name!", "x" * 33])
def test_malformed_username_returns_none_and_costs_one_hash_check(users, monkeypatch, name):
    calls = []
    monkeypatch.setattr("jobrunner.users.verify_password", lambda pw, h: calls.append(1) or False)
    assert users.authenticate(name, "whatever-password") is None
    assert calls == [1]


def test_db_user_logs_in_and_last_login_is_set(users, db):
    rec = users.create("Alice", "writer", "pw-alice-123456")
    assert db.get_user("alice").last_login_at is None
    assert users.authenticate("alice", "pw-alice-123456") == CurrentUser("alice", "writer", False, rec.account_id)
    assert db.get_user("alice").last_login_at is not None


def test_wrong_password_does_not_set_last_login(users, db):
    users.create("alice", "writer", "pw-alice-123456")
    assert users.authenticate("alice", "pw-alice-wrong-1") is None
    assert db.get_user("alice").last_login_at is None


@pytest.mark.parametrize("name, role, pw, message", [
    ("bob", "admin", "pw-bob-1234567", "Pick Viewer, Reader, Reader+, Writer or Contributor."),
    ("admin", "reader", "pw-admin-123456", "That username is taken."),
    ("bo", "reader", "pw-bob-1234567", "Usernames are 3–32 characters"),
    ("bob", "reader", "short", "Passwords are 12 to 256 characters."),
])
def test_create_refuses(users, name, role, pw, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        users.create(name, role, pw)


def test_create_and_set_role_accept_viewer(users, db):
    rec = users.create("Val", "viewer", PW)
    assert rec.username == "val" and rec.role == "viewer"
    assert db.get_user("val").role == "viewer"
    users.create("bob", "reader", PW)
    users.set_role("bob", "viewer")
    assert db.get_user("bob").role == "viewer"


def test_create_returns_the_stored_record(users, db):
    rec = users.create(" Bob ", "contributor", PW)
    assert (rec.username, rec.role, rec.disabled, rec.last_login_at) == ("bob", "contributor", False, None)
    assert rec.password_hash.startswith("$argon2id$") and PW not in rec.password_hash
    assert rec.created_at == rec.updated_at
    assert db.get_user("bob") == rec


def test_duplicate_name_is_taken(users):
    users.create("bob", "reader", PW)
    with pytest.raises(ValueError, match="That username is taken."):
        users.create("BOB", "writer", PW)


def test_list_is_ordered_by_name(users):
    users.create("carol", "reader", PW)
    users.create("alice", "reader", PW)
    assert [u.username for u in users.list()] == ["alice", "carol"]


def test_disabled_user_cannot_log_in(users):
    rec = users.create("bob", "reader", PW)
    users.set_disabled("bob", True)
    assert users.authenticate("bob", PW) is None
    users.set_disabled("bob", False)
    assert users.authenticate("bob", PW) == CurrentUser("bob", "reader", False, rec.account_id)


def test_password_reset_ends_sessions(users):
    users.create("bob", "reader", PW)
    s = users.session_for(users.authenticate("bob", PW))
    users.set_password("bob", "a-brand-new-password")
    assert users.resolve(s) is None and s == {}
    assert users.authenticate("bob", PW) is None
    assert users.authenticate("bob", "a-brand-new-password") is not None


def test_set_password_checks_the_rules(users):
    users.create("bob", "reader", PW)
    with pytest.raises(ValueError, match="Passwords are 12 to 256 characters."):
        users.set_password("bob", "short")


def test_disable_and_delete_end_sessions(users):
    users.create("bob", "reader", PW)
    s = users.session_for(users.authenticate("bob", PW))
    users.set_disabled("bob", True)
    assert users.resolve(s) is None and s == {}
    users.set_disabled("bob", False)
    s = users.session_for(users.authenticate("bob", PW))
    users.delete("bob")
    assert users.resolve(s) is None and s == {}


def test_enabling_does_not_end_sessions(users):
    rec = users.create("bob", "reader", PW)
    users.set_disabled("bob", True)
    users.set_disabled("bob", False)
    s = users.session_for(users.authenticate("bob", PW))
    users.set_disabled("bob", False)
    assert users.resolve(s) == CurrentUser("bob", "reader", False, rec.account_id)


def test_recreated_name_does_not_resume_old_session(users):
    users.create("bob", "reader", PW)
    s = users.session_for(users.authenticate("bob", PW))
    users.delete("bob")
    users.create("bob", "reader", PW)
    assert users.resolve(s) is None


def test_role_change_applies_to_live_session(users):
    rec = users.create("bob", "contributor", PW)
    s = users.session_for(users.authenticate("bob", PW))
    users.set_role("bob", "reader")
    assert users.resolve(s) == CurrentUser("bob", "reader", False, rec.account_id)


def test_set_role_refuses_admin_and_unknown_users(users):
    users.create("bob", "reader", PW)
    with pytest.raises(ValueError, match=re.escape("Pick Viewer, Reader, Reader+, Writer or Contributor.")):
        users.set_role("bob", "admin")
    with pytest.raises(ValueError, match="No such user."):
        users.set_role("ghost", "reader")


def test_session_payload(db, settings):
    u = Users(db, settings, now=lambda: 1234.9)
    s = u.session_for(CurrentUser("admin", "admin", True, ENV_ADMIN_ACCOUNT_ID))
    assert set(s) == {"user", "epoch", "iat", "scope"} and s["user"] == "admin" and s["iat"] == 1234 and s["scope"] == "workspace"
    assert isinstance(s["epoch"], str)


def test_admin_session_resolves(users):
    s = users.session_for(users.authenticate("admin", TEST_PASSWORD))
    assert users.resolve(s) == CurrentUser("admin", "admin", True, ENV_ADMIN_ACCOUNT_ID)


def test_admin_session_ends_when_env_password_changes(users, db, settings):
    s = users.session_for(users.authenticate("admin", TEST_PASSWORD))
    assert Users(db, dataclasses.replace(settings, password="another-password-1")).resolve(s) is None


def test_session_expires_after_seven_days(db, settings):
    s = Users(db, settings, now=lambda: 1000.0).session_for(CurrentUser("admin", "admin", True, ENV_ADMIN_ACCOUNT_ID))
    assert Users(db, settings, now=lambda: 1000.0 + SESSION_MAX_AGE_S).resolve(dict(s)) is not None
    assert Users(db, settings, now=lambda: 1000.0 + SESSION_MAX_AGE_S + 1).resolve(s) is None


NOW = 1_000_000.0  # a fixed clock, so a session made with iat=NOW is fresh and only its other fields can fail it


@pytest.mark.parametrize("session", [
    {}, {"user": "admin"}, {"user": "admin", "epoch": 5, "iat": int(NOW)}, {"user": 7, "epoch": "x", "iat": int(NOW)},
    {"user": "admin", "epoch": "x", "iat": "yesterday"}, {"user": "admin", "epoch": "x", "iat": int(NOW)},
    {"user": "ghost", "epoch": "1", "iat": int(NOW)},
])
def test_malformed_or_unknown_session_fails_and_is_cleared(db, settings, session):
    assert Users(db, settings, now=lambda: NOW).resolve(session) is None and session == {}


def test_db_user_with_the_admins_name_is_shadowed(db, settings, caplog):
    users = Users(db, settings, now=lambda: NOW)
    db.insert_user(UserRecord("admin", "writer", hash_password("shadow-password-1"), False, 5,
                              "2026-12-07T00:00:00+00:00", "2026-12-07T00:00:00+00:00"))
    with caplog.at_level(logging.WARNING):
        assert users.authenticate("admin", "shadow-password-1") is None
        assert users.authenticate("admin", TEST_PASSWORD) == CurrentUser("admin", "admin", True, ENV_ADMIN_ACCOUNT_ID)
    assert len([r for r in caplog.records if "admin" in r.getMessage()]) == 1  # warned once
    # a fresh session carrying the shadow row's epoch must not resume as that DB user
    assert users.resolve({"user": "admin", "epoch": "5", "iat": int(NOW)}) is None
    assert users.resolve(users.session_for(CurrentUser("admin", "admin", True, ENV_ADMIN_ACCOUNT_ID))) == CurrentUser("admin", "admin", True, ENV_ADMIN_ACCOUNT_ID)


def test_change_own_password(users):
    users.create("bob", "reader", PW)
    bob = users.authenticate("bob", PW)
    with pytest.raises(ValueError, match="Your current password is wrong."):
        users.change_own_password(bob, "not-my-password", "another-new-password")
    with pytest.raises(ValueError, match="Passwords are 12 to 256 characters."):
        users.change_own_password(bob, PW, "short")
    with pytest.raises(ValueError, match=re.escape("Your password is set in deploy/casaos/.env.")):
        users.change_own_password(users.authenticate("admin", TEST_PASSWORD), TEST_PASSWORD, "another-new-password")
    old = users.session_for(bob)
    users.change_own_password(bob, PW, "another-new-password")
    assert users.resolve(old) is None  # the web layer re-issues the caller's own session
    assert users.authenticate("bob", PW) is None
    assert users.authenticate("bob", "another-new-password") is not None
    assert users.resolve(users.session_for(bob)) == bob


def test_change_own_password_for_a_deleted_user_is_wrong_current(users):
    users.create("bob", "reader", PW)
    bob = users.authenticate("bob", PW)
    users.delete("bob")
    with pytest.raises(ValueError, match="Your current password is wrong."):
        users.change_own_password(bob, PW, "another-new-password")


def test_unknown_user_operations_say_no_such_user(users):
    for call in (lambda: users.set_password("ghost", "a-brand-new-password"),
                 lambda: users.set_disabled("ghost", True), lambda: users.delete("ghost")):
        with pytest.raises(ValueError, match="No such user."):
            call()


def test_anonymous_session_is_left_alone(db, settings):
    session = {"csrf": "token-of-an-open-login-form"}
    assert Users(db, settings, now=lambda: NOW).resolve(session) is None
    assert session == {"csrf": "token-of-an-open-login-form"}
