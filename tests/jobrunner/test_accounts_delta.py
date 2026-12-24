"""Tests for the accounts Delta mirror (ruling 2) and reserve_names CLI (ruling 6)."""

import sqlite3
import time

from pathlib import Path

import pytest
from deltalake import DeltaTable

from config import settings as cfg
from jobrunner.accounts_delta import (
    MIRROR_COLUMNS,
    AccountsMirrorWorker,
    MirrorStateError,
    check_mirror_before_db_init,
    read_mirror_rows,
    vacuum_mirror,
)
from jobrunner.db import Db, UserRecord
from jobrunner.main import create_app
from jobrunner.reserve_names import main as reserve_main
from jobrunner.users import Users
from jobrunner.wiki import build_catalog
from workspace.catalog import workspace_paths


def test_accounts_delta_schema_and_lifecycle(tmp_path, db, settings):
    mirror_path = tmp_path / "accounts_delta"
    worker = AccountsMirrorWorker(db, mirror_path)
    users = Users(db, settings, on_change=worker.signal)

    # First reconcile on empty DB creates typed empty table.
    assert worker.reconcile_once(is_startup=True) is True
    assert read_mirror_rows(mirror_path) == []
    dt = DeltaTable(str(mirror_path))
    assert tuple(f.name for f in dt.schema().fields) == MIRROR_COLUMNS
    assert MIRROR_COLUMNS == (
        "username", "email", "role", "password_hash", "disabled", "created_via", "created_at", "updated_at"
    )
    assert dt.metadata().configuration.get("delta.enableChangeDataFeed") != "true"

    # Creating a user updates the mirror with the Argon2id hash (never plaintext password).
    pw = "super-secret-password-1"
    users.create("alice", "reader", pw, email="alice@example.com")
    assert worker.reconcile_once(is_startup=False) is True
    rows = read_mirror_rows(mirror_path)
    assert len(rows) == 1
    assert rows[0]["username"] == "alice"
    assert rows[0]["email"] == "alice@example.com"
    assert rows[0]["role"] == "reader"
    assert rows[0]["password_hash"].startswith("$argon2id$")
    assert pw not in rows[0]["password_hash"]
    assert rows[0]["disabled"] is False
    assert rows[0]["created_via"] == "admin"
    assert "session_epoch" not in rows[0] and "last_login_at" not in rows[0]

    # Plain login does NOT cause a Delta commit or new version!
    version_before = DeltaTable(str(mirror_path)).version()
    signals = []
    users.set_on_change(lambda: signals.append(1))
    assert users.authenticate("alice", pw) is not None
    assert signals == []
    assert worker.reconcile_once(is_startup=False) is True
    assert DeltaTable(str(mirror_path)).version() == version_before

    # Deleting the last user in a running worker writes a typed empty table.
    users.delete("alice")
    assert worker.reconcile_once(is_startup=False) is True
    assert read_mirror_rows(mirror_path) == []
    assert DeltaTable(str(mirror_path)).version() > version_before


def test_accounts_delta_guards_missing_sqlite_and_empty_startup_db(tmp_path, db, settings):
    mirror_path = tmp_path / "accounts_delta"
    db_path = tmp_path / "missing.db"
    worker = AccountsMirrorWorker(db, mirror_path)
    Users(db, settings).create("bob", "viewer", "bob-password-123")
    assert worker.reconcile_once(is_startup=True) is True

    # Missing SQLite while mirror exists must stop BEFORE Db.init.
    with pytest.raises(MirrorStateError, match="jobrunner.db is missing"):
        check_mirror_before_db_init(db_path, mirror_path)

    # Unreadable non-empty non-Delta dir is distinguished from absent table.
    bad_dir = tmp_path / "bad_delta"
    bad_dir.mkdir()
    (bad_dir / "garbage.txt").write_text("oops", encoding="utf-8")
    with pytest.raises(MirrorStateError, match="not a readable Delta table"):
        read_mirror_rows(bad_dir)
    with pytest.raises(MirrorStateError, match="not a readable Delta table"):
        check_mirror_before_db_init(tmp_path / "other.db", bad_dir)

    # Unexpectedly empty startup DB must NOT overwrite non-empty mirror.
    empty_db = Db(tmp_path / "empty.db")
    empty_db.init()
    empty_worker = AccountsMirrorWorker(empty_db, mirror_path)
    assert empty_worker.reconcile_once(is_startup=True) is False
    assert [r["username"] for r in read_mirror_rows(mirror_path)] == ["bob"]


def test_accounts_delta_worker_background_coalescing_and_vacuum(tmp_path, db, settings):
    mirror_path = tmp_path / "accounts_delta"
    worker = AccountsMirrorWorker(db, mirror_path, retry_interval_s=0.1, vacuum_interval_s=3600)
    users = Users(db, settings, on_change=worker.signal)
    worker.start()
    try:
        users.create("usr1", "viewer", "pass-one-12345")
        users.create("usr2", "reader", "pass-two-12345")
        deadline = time.time() + 5
        while time.time() < deadline:
            rows = read_mirror_rows(mirror_path) if (mirror_path / "_delta_log").is_dir() else None
            if rows and len(rows) == 2:
                break
            time.sleep(0.05)
        assert [r["username"] for r in read_mirror_rows(mirror_path)] == ["usr1", "usr2"]
    finally:
        worker.stop()

    # Vacuum enforces >=168h retention even if caller asks for less.
    assert vacuum_mirror(mirror_path, retention_hours=0) == []


def test_accounts_delta_excluded_from_warehouse_catalog_and_wiki(db, settings):
    assert "accounts_delta" not in str(cfg.TABLE_PATHS)
    assert not any("accounts_delta" in k or Path(v).name == "accounts_delta" for k, v in workspace_paths().items())
    entries = build_catalog(settings, db)
    assert not any("accounts_delta" in e["id"] or "accounts_delta" in e["text"] for e in entries)


def test_create_app_stops_if_sqlite_missing_and_mirror_exists(settings):
    tmp_db = Db(settings.state_dir / "seed.db")
    tmp_db.init()
    worker = AccountsMirrorWorker(tmp_db, settings.accounts_delta_path)
    Users(tmp_db, settings).create("alice", "reader", "alice-password-123")
    assert worker.reconcile_once(is_startup=True) is True
    assert not settings.db_path.exists()
    with pytest.raises(MirrorStateError, match="jobrunner.db is missing"):
        create_app(settings, start_background=False)


def test_reserve_names_cli(tmp_path):
    db_path = tmp_path / "jobrunner.db"
    db = Db(db_path)
    db.init()
    db.insert_user(UserRecord("existing", "viewer", "h", False, 1, "t", "t"))
    assert reserve_main(["--db", str(db_path), "OldChat1", "old.chat-2", "existing", "oldchat1"]) == 0
    assert set(db.list_reserved_usernames()) == {"oldchat1", "old.chat-2"}
    assert reserve_main(["--db", str(db_path), "bad name!"]) == 2
    assert reserve_main(["--db", str(tmp_path / "nope.db"), "alice"]) == 1
