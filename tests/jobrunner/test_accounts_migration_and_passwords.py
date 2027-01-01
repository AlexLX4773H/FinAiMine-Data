"""Tests for v6->v7 migration, Argon2id/scrypt verification, KDF concurrency cap, and limiters."""

import base64
import hashlib
import secrets
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from jobrunner import db as db_module
from jobrunner import passwords
from jobrunner.auth import LoginRateLimiter, SignupRateLimiter
from jobrunner.db import MIGRATIONS, SCHEMA, Db, UserRecord
from jobrunner.portfolio_seal import PortfolioSealer
from jobrunner.users import Users


@pytest.mark.parametrize("foreign_keys_on", [False, True])
def test_v13_preserves_accounts_requests_and_sealed_portfolios(tmp_path, monkeypatch, foreign_keys_on):
    db = Db(tmp_path / "v12.db")
    with monkeypatch.context() as patch:
        patch.setattr(db_module, "MIGRATIONS", {n: sql for n, sql in MIGRATIONS.items() if n <= 12})
        db.init()

    def snapshot(conn):
        return {table: conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                for table in ("users", "access_requests", "portfolios_sealed", "portfolio_meta", "sqlite_sequence")}

    sealer = PortfolioSealer("s" * 40)
    with sqlite3.connect(db.path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 12
        conn.execute("PRAGMA foreign_keys = ON")
        for i, role in enumerate(("viewer", "reader", "writer", "contributor"), 1):
            conn.execute("INSERT INTO users VALUES (?, ?, 'hash', ?, ?, 't1', 't2', 't3', ?, ?, ?)",
                         (role, role, role == "writer", i, f"{role}@example.com",
                          "signup" if i == 1 else "admin", f"{i:032x}"))
            owner = f"user:{i:032x}"
            mac, sealed = sealer.seal(owner, role, "Sample", [])
            conn.execute("INSERT INTO portfolios_sealed VALUES (?, ?, ?, 1, 't1', 't2', ?)",
                         (role, owner, mac, sealed))
        for status in ("approved", "rejected", "withdrawn", "cancelled", "pending"):
            conn.execute("INSERT INTO access_requests VALUES (NULL, 'reader', 'reader', 'writer', 'jobs', ?, 't')",
                         (status,))
        # Deleting the latest request must not make its id available again.
        conn.execute("UPDATE sqlite_sequence SET seq=20 WHERE name='access_requests'")
        before = snapshot(conn)
        if foreign_keys_on:
            conn.executescript("BEGIN IMMEDIATE;\n" + MIGRATIONS[13] + "PRAGMA user_version = 13; COMMIT;")

    db.init()
    with sqlite3.connect(db.path) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 13
        assert snapshot(conn) == before
        assert not conn.execute("PRAGMA foreign_key_check").fetchall()
        assert {r[1] for r in conn.execute("PRAGMA index_list(access_requests)")} == {
            "idx_access_requests_pending", "idx_access_requests_user_id"}
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO access_requests VALUES (NULL, 'reader', 'reader', 'reader_plus', '', 'pending', 't')")
        conn.execute("DELETE FROM users WHERE username='reader'")
        assert conn.execute("SELECT count(*) FROM access_requests").fetchone()[0] == 0


def _legacy_scrypt(password: str, n: int = 16384, r: int = 8, p: int = 1, dklen: int = 64) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, n=n, r=r, p=p, dklen=dklen)
    return f"scrypt${n}${r}${p}${base64.b64encode(salt).decode()}${base64.b64encode(digest).decode()}"


def test_v6_to_v7_preserves_four_scrypt_users_and_seeds_reservations(tmp_path):
    path = tmp_path / "v6.db"
    user_state = tmp_path / "user_state.db"
    users_seed = [
        ("v_user", "viewer", _legacy_scrypt("viewer-pw-1234"), 0, 101, "2026-12-01T00:00:00+00:00", "2026-12-02T00:00:00+00:00", "2026-12-03T00:00:00+00:00"),
        ("r_user", "reader", _legacy_scrypt("reader-pw-1234"), 0, 102, "2026-12-01T00:00:00+00:00", "2026-12-02T00:00:00+00:00", None),
        ("w_user", "writer", _legacy_scrypt("writer-pw-1234"), 1, 103, "2026-12-01T00:00:00+00:00", "2026-12-02T00:00:00+00:00", "2026-12-04T00:00:00+00:00"),
        ("c_user", "contributor", _legacy_scrypt("contrib-pw-1234"), 0, 104, "2026-12-01T00:00:00+00:00", "2026-12-02T00:00:00+00:00", "2026-12-05T00:00:00+00:00"),
    ]
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 7)))
        conn.execute("PRAGMA user_version = 6")
        conn.executemany(
            "INSERT INTO users (username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            users_seed,
        )
        conn.execute(
            "INSERT INTO runs (id, job_id, status, \"trigger\", queued_at, log_path, started_by) "
            "VALUES ('r1', 'qa_checks', 'SUCCEEDED', 'manual', '2026-12-01T00:00:00+00:00', '/x/r1.log', 'FormerRunUser')"
        )
        conn.execute(
            "INSERT INTO runs (id, job_id, status, \"trigger\", queued_at, log_path, started_by) "
            "VALUES ('r2', 'qa_checks', 'SUCCEEDED', 'manual', '2026-12-01T00:00:00+00:00', '/x/r2.log', 'r_user')"
        )
        conn.execute(
            "INSERT INTO query_history (sql, started_at, duration_ms, username) "
            "VALUES ('SELECT 1', '2026-12-01T00:00:00+00:00', 5, 'FormerSqlUser')"
        )
    with sqlite3.connect(user_state) as sconn:
        sconn.execute("CREATE TABLE user_state (username TEXT, key TEXT, value_json TEXT, version INT, updated_at TEXT)")
        sconn.execute("INSERT INTO user_state VALUES ('LegacyUiUser', 'watchlist', '{}', 1, 't')")
        sconn.execute("INSERT INTO user_state VALUES ('v_user', 'watchlist', '{}', 1, 't')")

    db = Db(path)
    db.init()
    db.init()  # idempotent on second run
    added = db.seed_reservations_from_user_state(user_state)
    assert added == 1

    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db_module.SCHEMA_VERSION == 13
        rows = conn.execute(
            "SELECT username, role, password_hash, disabled, session_epoch, created_at, updated_at, last_login_at, "
            "email, created_via FROM users ORDER BY username"
        ).fetchall()
    by_name = {r[0]: r for r in rows}
    for orig in users_seed:
        assert by_name[orig[0]][:8] == orig
        assert by_name[orig[0]][8] is None
        assert by_name[orig[0]][9] == "admin"

    assert set(db.list_reserved_usernames()) == {"formerrunuser", "formersqluser", "legacyuiuser"}

    # Check constraints on access_requests (FK cascade, unique pending, role escalation check).
    with db._conn() as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO access_requests (username, from_role, requested_role, reason, status, created_at) "
                "VALUES ('ghost', 'viewer', 'reader', '', 'pending', '2026-12-01T00:00:00+00:00')"
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO access_requests (username, from_role, requested_role, reason, status, created_at) "
                "VALUES ('r_user', 'reader', 'reader', '', 'pending', '2026-12-01T00:00:00+00:00')"
            )
        conn.execute(
            "INSERT INTO access_requests (username, from_role, requested_role, reason, status, created_at) "
            "VALUES ('v_user', 'viewer', 'reader', 'need data', 'pending', '2026-12-01T00:00:00+00:00')"
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO access_requests (username, from_role, requested_role, reason, status, created_at) "
                "VALUES ('v_user', 'viewer', 'writer', 'second', 'pending', '2026-12-01T00:00:00+00:00')"
            )
    db.delete_user("v_user")
    assert db.get_latest_access_request("v_user") is None  # ON DELETE CASCADE
    assert "v_user" in db.list_reserved_usernames()  # deletion reserves name


def test_migration_failure_rolls_back_and_newer_version_is_rejected(tmp_path, monkeypatch):
    path = tmp_path / "broken.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 7)))
        conn.execute("PRAGMA user_version = 6")
    broken_migrations = dict(MIGRATIONS)
    broken_migrations[7] = "ALTER TABLE users ADD COLUMN email TEXT;\nINVALID SQL HERE;"
    monkeypatch.setattr(db_module, "MIGRATIONS", broken_migrations)
    with pytest.raises(sqlite3.OperationalError):
        Db(path).init()
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 6
        cols = [r[1] for r in conn.execute("PRAGMA table_info(users)").fetchall()]
        assert "email" not in cols

    future = tmp_path / "future.db"
    with sqlite3.connect(future) as conn:
        conn.executescript(SCHEMA)
        conn.execute("PRAGMA user_version = 99")
    monkeypatch.setattr(db_module, "MIGRATIONS", MIGRATIONS)
    with pytest.raises(RuntimeError, match="newer than supported"):
        Db(future).init()


def test_argon2id_upgrade_on_login_cas_preserves_epoch_and_signals_once(db, settings):
    signals = []
    users = Users(db, settings, on_change=lambda: signals.append("changed"))
    old_hash = _legacy_scrypt("legacy-pass-123")
    db.insert_user(UserRecord("alice", "reader", old_hash, False, 77,
                              "2026-12-01T00:00:00+00:00", "2026-12-01T00:00:00+00:00"))
    # Existing session created before v7 stays valid after login upgrades the hash.
    pre_session = {"user": "alice", "epoch": "77", "iat": int(time.time()), "scope": "workspace"}
    assert users.resolve(dict(pre_session)) is not None

    user, epoch = users.authenticate_for_session("alice", "legacy-pass-123")
    assert (user.name, user.role, epoch) == ("alice", "reader", "77")
    updated = db.get_user("alice")
    assert updated.password_hash.startswith("$argon2id$v=19$m=65536,t=3,p=1$")
    assert updated.session_epoch == 77
    assert signals == ["changed"]
    assert users.resolve(dict(pre_session)) is not None

    # A second login with Argon2id already current causes NO mirror signal.
    assert users.authenticate_for_session("alice", "legacy-pass-123") is not None
    assert signals == ["changed"]


def test_rehash_cas_does_not_overwrite_concurrent_reset_or_delete(db):
    old_hash = _legacy_scrypt("legacy-pass-123")
    db.insert_user(UserRecord("bob", "reader", old_hash, False, 10, "t", "t"))
    db.reset_user_password("bob", passwords.hash_password("new-admin-reset-1"), 20, "t2")
    assert db.rehash_password_cas("bob", old_hash, 10, "$argon2id$x", "t3") is False
    assert db.get_user("bob").session_epoch == 20
    db.delete_user("bob")
    assert db.rehash_password_cas("bob", old_hash, 10, "$argon2id$x", "t4") is False


@pytest.mark.parametrize("bad_hash", [
    "", "not-a-hash", "$argon2i$v=19$m=65536,t=3,p=1$AAAA$AAAA",
    "scrypt$32768$8$1$" + base64.b64encode(b"a" * 16).decode() + "$" + base64.b64encode(b"b" * 64).decode(),
    "scrypt$16384$9$1$" + base64.b64encode(b"a" * 16).decode() + "$" + base64.b64encode(b"b" * 64).decode(),
    "scrypt$16384$8$1$" + base64.b64encode(b"short").decode() + "$" + base64.b64encode(b"b" * 64).decode(),
    "scrypt$16384$8$1$" + base64.b64encode(b"a" * 16).decode() + "$" + base64.b64encode(b"b" * 32).decode(),
])
def test_malformed_or_unexpected_cost_hashes_rejected(bad_hash):
    assert passwords.verify_password("anything-1234", bad_hash) is False
    assert passwords.needs_rehash(bad_hash) is False


def test_kdf_semaphore_waits_then_times_out_and_releases_on_error(monkeypatch):
    monkeypatch.setattr(passwords, "KDF_WAIT_S", 0.08)
    entered = threading.Event()
    release = threading.Event()

    class SlowHasher:
        def hash(self, _pw):
            entered.set()
            release.wait(timeout=5)
            raise RuntimeError("boom")

    monkeypatch.setattr(passwords, "_HASHER", SlowHasher())
    assert passwords._KDF_SLOTS.acquire(blocking=False)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(passwords.hash_password, "valid-password-1")
            assert entered.wait(timeout=2)
            # Staying busy past KDF_WAIT_S raises PasswordBusyError.
            with pytest.raises(passwords.PasswordBusyError):
                passwords.hash_password("another-password-1")
            release.set()
            with pytest.raises(RuntimeError, match="boom"):
                fut.result()
    finally:
        passwords._KDF_SLOTS.release()
    # Both slots are released after error.
    assert passwords._KDF_SLOTS.acquire(blocking=False)
    assert passwords._KDF_SLOTS.acquire(blocking=False)
    passwords._KDF_SLOTS.release()
    passwords._KDF_SLOTS.release()


def test_kdf_semaphore_waits_for_a_slot_that_frees_in_time(monkeypatch):
    monkeypatch.setattr(passwords, "KDF_WAIT_S", 1.0)
    assert passwords._KDF_SLOTS.acquire(blocking=False)
    assert passwords._KDF_SLOTS.acquire(blocking=False)

    def release_soon():
        time.sleep(0.05)
        passwords._KDF_SLOTS.release()

    releaser = threading.Thread(target=release_soon)
    releaser.start()
    try:
        hashed = passwords.hash_password("third-login-password")
        assert hashed.startswith("$argon2id$")
    finally:
        releaser.join(timeout=2)
        passwords._KDF_SLOTS.release()


def test_login_succeeds_when_rehash_hits_password_busy(db, settings, monkeypatch):
    signals = []
    users = Users(db, settings, on_change=lambda: signals.append("changed"))
    old_hash = _legacy_scrypt("legacy-pass-123")
    db.insert_user(UserRecord("alice", "reader", old_hash, False, 55, "t", "t"))

    def busy_hash(_pw):
        raise passwords.PasswordBusyError()

    monkeypatch.setattr("jobrunner.users.hash_password", busy_hash)
    user, epoch = users.authenticate_for_session("alice", "legacy-pass-123")
    assert (user.name, user.role, epoch) == ("alice", "reader", "55")
    assert db.get_user("alice").password_hash == old_hash
    assert signals == []


def test_admin_global_limit_applies_only_to_public_hosts():
    limiter = LoginRateLimiter(max_failures=5, window_s=300, admin_max_failures=10)
    # 10 failures from 10 different IPs targeting admin on public hosts trigger global cap on public host.
    for i in range(10):
        ip = f"203.0.113.{i + 1}"
        assert limiter.reserve(ip, "admin", public_host=True, admin_name="admin", now=10.0)
        limiter.finish(ip, "admin", outcome="failure", public_host=True, admin_name="admin", now=10.0)
    assert limiter.reserve("203.0.113.99", "admin", public_host=True, admin_name="admin", now=11.0) is False
    # Internal LAN host is NOT locked out by strangers on public hosts!
    assert limiter.reserve("192.168.1.10", "admin", public_host=False, admin_name="admin", now=11.0) is True
    limiter.finish("192.168.1.10", "admin", outcome="failure", public_host=False, admin_name="admin", now=11.0)

    # 10 failures on internal hosts from distinct IPs do NOT trip the public admin counter either.
    internal_limiter = LoginRateLimiter(max_failures=5, window_s=300, admin_max_failures=10)
    for i in range(12):
        ip = f"192.168.1.{i + 1}"
        assert internal_limiter.reserve(ip, "admin", public_host=False, admin_name="admin", now=10.0)
        internal_limiter.finish(ip, "admin", outcome="failure", public_host=False, admin_name="admin", now=10.0)
    assert internal_limiter.reserve("203.0.113.5", "admin", public_host=True, admin_name="admin", now=11.0) is True


def test_signup_limiter_defaults_to_ten_bounds_and_expires():
    default_limiter = SignupRateLimiter()
    assert default_limiter.max_attempts == 10
    limiter = SignupRateLimiter(max_attempts=10, window_s=3600, max_buckets=2)
    for _ in range(10):
        assert limiter.allow("203.0.113.1", now=0.0) is True
    assert limiter.allow("203.0.113.1", now=1.0) is False
    assert limiter.allow("203.0.113.2", now=2.0) is True
    assert limiter.allow("203.0.113.3", now=3.0) is False  # overflow rejected
    assert limiter.allow("203.0.113.3", now=3700.0) is True  # expired buckets pruned


def test_login_limiter_three_way_outcome_never_resets_on_neither():
    limiter = LoginRateLimiter(max_failures=5, window_s=300)
    for _ in range(4):
        assert limiter.reserve("203.0.113.7", "alice", now=10.0)
        limiter.finish("203.0.113.7", "alice", outcome="failure", now=10.0)
    assert limiter.reserve("203.0.113.7", "alice", now=11.0)
    limiter.finish("203.0.113.7", "alice", outcome="neither", now=11.0)
    assert limiter.reserve("203.0.113.7", "alice", now=12.0)
    limiter.finish("203.0.113.7", "alice", outcome="failure", now=12.0)
    assert limiter.reserve("203.0.113.7", "alice", now=13.0) is False
