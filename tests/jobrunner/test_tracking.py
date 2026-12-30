"""Dedicated tests for jobrunner.tracking and the v4 tracking_requests migration."""

import hmac
import json
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.middleware.sessions import SessionMiddleware

from config import settings as cfg
from config import store
from jobrunner import db as db_module
from jobrunner import tokens, tracking
from jobrunner.db import MIGRATIONS, SCHEMA, Db
from jobrunner.users import Users

JSON_CSRF = {"X-Requested-With": "FinAiMine"}
_CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')


def _make_universe(*stocks, indices=(), mutual_funds=()):
    return {
        "schema_version": 1,
        "stocks": list(stocks),
        "indices": list(indices),
        "mutual_funds": list(mutual_funds),
    }


def _write_universe_raw(data, *, mtime=None):
    path = store.root() / "universe.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    if mtime is not None:
        os.utime(path, (mtime, mtime))
    return path


def _save_universe(data, *, who="admin"):
    path = store.root() / "universe.json"
    if_match = store.read_text("universe")[1] if path.exists() else ""
    text = json.dumps(data, indent=2) + "\n"
    return store.save_text("universe", text, if_match=if_match, who=who)


def _write_history_snapshot(data, when_dt, who="admin"):
    folder = store.root() / ".history"
    folder.mkdir(parents=True, exist_ok=True)
    stamp = when_dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    path = folder / f"universe.{stamp}.{who}.json"
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    return path


@pytest.fixture
def tracking_app(settings, db):
    app = FastAPI()
    app.add_middleware(
        SessionMiddleware,
        secret_key=settings.secret_key,
        session_cookie="finaimine_session",
        same_site="strict",
        https_only=False,
    )
    app.state.users = Users(db, settings)
    app.state.db = db
    app.state.settings = settings

    from fastapi import Request

    @app.post("/_test/login")
    async def test_login(request: Request):
        body = await request.json()
        user = app.state.users.authenticate(body["username"], body["password"])
        assert user is not None
        request.session.clear()
        request.session.update(app.state.users.session_for(user))
        request.session["csrf"] = f"csrf-{user.name}"
        return {"user": user.name, "csrf": request.session["csrf"]}

    app.include_router(tracking.router)
    return app


@pytest.fixture
def tracking_client(tracking_app):
    return TestClient(tracking_app)


@pytest.fixture
def auth_client(tracking_app, settings):
    def make(role="reader", username=None):
        if role == "admin":
            user, pw = settings.username, settings.password
        else:
            user = username or f"{role}1"
            pw = f"{user}-password-1"
            if tracking_app.state.users._db.get_user(user) is None:
                tracking_app.state.users.create(user, role, pw)
        c = TestClient(tracking_app)
        resp = c.post("/_test/login", json={"username": user, "password": pw})
        assert resp.status_code == 200
        c.csrf = resp.json()["csrf"]
        return c

    return make


@pytest.fixture
def fake_yahoo(monkeypatch):
    calls = []
    quotes_by_query = {}

    class FakeSearch:
        def __init__(self, query, **kwargs):
            calls.append((query, kwargs))
            value = quotes_by_query.get(query, quotes_by_query.get("*", []))
            if isinstance(value, Exception):
                raise value
            self.quotes = value

    monkeypatch.setattr(tracking.yf, "Search", FakeSearch)
    return calls, quotes_by_query


# ------------------------------------------------------------------ migration & DB tests
def test_v3_database_migrates_to_v4_preserving_existing_tables(tmp_path):
    path = tmp_path / "v3.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA + MIGRATIONS[1] + MIGRATIONS[2] + MIGRATIONS[3])
        conn.execute("PRAGMA user_version = 3")
        conn.execute(
            "INSERT INTO runs (id, job_id, status, \"trigger\", queued_at, log_path, started_by) "
            "VALUES ('r1', 'qa_checks', 'SUCCEEDED', 'manual', '2026-12-01T13:30:00+00:00', '/x/r1.log', 'ann')"
        )
        conn.execute(
            "INSERT INTO api_tokens (name, role, token_hash, created_at) "
            "VALUES ('tok', 'reader', 'h1', '2026-12-09T00:00:00+00:00')"
        )
    db = Db(path)
    db.init()
    with sqlite3.connect(path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db_module.SCHEMA_VERSION == 12
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='tracking_requests'").fetchone()
    assert db.get_run("r1").started_by == "ann"
    assert [t.name for t in db.list_tokens()] == ["tok"]
    db.init()  # idempotent
    assert db.list_tracking_requests("ann") == []


def test_tracking_table_enforces_allowed_types_and_pk(db):
    with pytest.raises(ValueError):
        db.upsert_tracking_request(
            "alice", "^NSEI", "Nifty 50", "NSE", "INDEX",
            "2026-12-23T10:00:00+00:00", False, None, "2026-12-23T10:00:00+00:00",
        )
    first, created1 = db.upsert_tracking_request(
        "alice", "TCS.NS", "TCS Old", "NSE", "EQUITY",
        "2026-12-23T10:00:00+00:00", False, None, "2026-12-23T10:00:00+00:00",
    )
    second, created2 = db.upsert_tracking_request(
        "alice", "TCS.NS", "Tata Consultancy Services", "NSE", "EQUITY",
        "2026-12-23T11:00:00+00:00", True, "2026-12-23T10:30:00+00:00", "2026-12-23T11:00:00+00:00",
    )
    assert created1 is True and created2 is False
    assert first.requested_at == second.requested_at == "2026-12-23T10:00:00+00:00"
    assert (second.name, second.configured, second.configured_at) == (
        "Tata Consultancy Services", True, "2026-12-23T10:30:00+00:00",
    )
    assert len(db.list_tracking_requests("alice")) == 1


# ------------------------------------------------------------------ auth & CSRF tests
def test_routes_declare_viewer_role_and_refuse_api_tokens():
    declared = {}
    for route in tracking.router.routes:
        roles = [getattr(d.dependency, "required_role", None) for d in route.dependencies]
        token_flags = [getattr(d.dependency, "allows_token", False) for d in route.dependencies]
        for method in route.methods:
            declared[(method, route.path)] = (next((r for r in roles if r), None), any(token_flags))
    assert declared == {
        ("GET", "/api/tracking/search"): ("viewer", False),
        ("GET", "/api/tracking/requests"): ("viewer", False),
        ("POST", "/api/tracking/requests"): ("viewer", False),
    }


def test_unauthenticated_and_bearer_requests_get_401(tracking_client, db):
    raw_token = tokens.create(db, "platform", "contributor")
    bearer = {"Authorization": f"Bearer {raw_token}", **JSON_CSRF}
    for headers in ({}, bearer):
        assert tracking_client.get("/api/tracking/search?q=TCS", headers=headers).status_code == 401
        assert tracking_client.get("/api/tracking/requests", headers=headers).status_code == 401
        r = tracking_client.post("/api/tracking/requests", json={"symbol": "TCS.NS"}, headers=headers)
        assert r.status_code == 401 and r.json() == {"detail": "login required"}


def test_post_csrf_content_type_origin_and_size_checks(auth_client, fake_yahoo):
    _, quotes = fake_yahoo
    quotes["TCS.NS"] = [{"symbol": "TCS.NS", "longname": "TCS", "exchDisp": "NSE", "quoteType": "EQUITY"}]
    c = auth_client("reader")

    # Wrong Content-Type -> 415
    r = c.post(
        "/api/tracking/requests",
        content='{"symbol": "TCS.NS"}',
        headers={"Content-Type": "text/plain", **JSON_CSRF},
    )
    assert r.status_code == 415

    # Missing X-Requested-With / X-CSRF-Token -> 403
    assert c.post("/api/tracking/requests", json={"symbol": "TCS.NS"}).status_code == 403
    assert c.post("/api/tracking/requests", json={"symbol": "TCS.NS"},
                  headers={"X-Requested-With": "Other"}).status_code == 403
    assert c.post("/api/tracking/requests", json={"symbol": "TCS.NS"},
                  headers={"X-CSRF-Token": "wrong"}).status_code == 403

    # Foreign and null Origin -> 403
    for bad_origin in ("http://evil.example", "null"):
        r = c.post("/api/tracking/requests", json={"symbol": "TCS.NS"},
                   headers={**JSON_CSRF, "Origin": bad_origin})
        assert r.status_code == 403 and r.json() == {"detail": "Origin not allowed."}

    # Cross-origin UI origin without X-FinAiMine-Session-Scope fails closed when only workspace cookie is present.
    r_cross = c.post("/api/tracking/requests", json={"symbol": "TCS.NS"},
                     headers={**JSON_CSRF, "Origin": "http://casaos.local:5173"})
    assert r_cross.status_code == 401
    # Explicit workspace scope (or same origin) accepts the workspace session.
    r1 = c.post("/api/tracking/requests", json={"symbol": "TCS.NS"},
                headers={**JSON_CSRF, "Origin": "http://casaos.local:5173", "X-FinAiMine-Session-Scope": "workspace"})
    assert r1.status_code == 201
    r2 = c.post("/api/tracking/requests", json={"symbol": "TCS.NS"},
                headers={**JSON_CSRF, "Origin": "http://testserver"})
    assert r2.status_code == 200

    # Session X-CSRF-Token also accepted
    r3 = c.post("/api/tracking/requests", json={"symbol": "TCS.NS"},
                headers={"X-CSRF-Token": c.csrf})
    assert r3.status_code == 200

    # Oversized body -> 413
    r4 = c.post("/api/tracking/requests", content=json.dumps({"symbol": "A" * 5000}),
                headers={"Content-Type": "application/json", **JSON_CSRF})
    assert r4.status_code == 413


# ------------------------------------------------------------------ search tests
def test_search_filters_to_stocks_funds_etfs_and_deduplicates(auth_client, fake_yahoo):
    calls, quotes = fake_yahoo
    quotes["rel"] = [
        {"symbol": "RELIANCE.NS", "longname": "Reliance Industries Limited", "shortname": "RELIANCE",
         "exchDisp": "NSE", "quoteType": "EQUITY"},
        {"symbol": "reliance.ns", "shortname": "Duplicate", "exchange": "NSI", "quoteType": "EQUITY"},
        {"symbol": "NIFTYBEES.NS", "shortname": "Nippon India ETF Nifty BeES", "exchange": "NSI", "quoteType": "ETF"},
        {"symbol": "0P0000XV6G.BO", "longname": "Parag Parikh Flexi Cap", "exchDisp": "BSE",
         "quoteType": "MUTUALFUND"},
        {"symbol": "^NSEI", "longname": "NIFTY 50", "exchDisp": "NSE", "quoteType": "INDEX"},
        {"symbol": "BTC-USD", "longname": "Bitcoin USD", "quoteType": "CRYPTOCURRENCY"},
        {"symbol": "EURUSD=X", "longname": "EUR/USD", "quoteType": "CURRENCY"},
        {"symbol": "NO_TYPE", "longname": "Missing Type"},
        {"symbol": "BAD SYMBOL", "longname": "Invalid Symbol", "quoteType": "EQUITY"},
    ]
    c = auth_client("reader")
    r = c.get("/api/tracking/search?q=%20rel%20")
    assert r.status_code == 200
    assert r.json() == [
        {"symbol": "RELIANCE.NS", "name": "Reliance Industries Limited", "exchange": "NSE", "type": "EQUITY"},
        {"symbol": "NIFTYBEES.NS", "name": "Nippon India ETF Nifty BeES", "exchange": "NSI", "type": "ETF"},
        {"symbol": "0P0000XV6G.BO", "name": "Parag Parikh Flexi Cap", "exchange": "BSE", "type": "MUTUALFUND"},
    ]
    assert calls[0][0] == "rel"
    assert calls[0][1]["news_count"] == 0 and calls[0][1]["raise_errors"] is True


def test_search_validation_and_upstream_failure(auth_client, fake_yahoo):
    _, quotes = fake_yahoo
    quotes["boom"] = RuntimeError("yahoo down")
    c = auth_client("reader")
    assert c.get("/api/tracking/search").status_code == 422
    assert c.get("/api/tracking/search?q=%20%20").status_code == 422
    assert c.get("/api/tracking/search?q=" + "A" * 81).status_code == 422
    r = c.get("/api/tracking/search?q=boom")
    assert r.status_code == 502


# ------------------------------------------------------------------ request validation & idempotency
def test_post_validates_authoritative_yahoo_result_and_never_auto_enrolls(auth_client, fake_yahoo):
    _, quotes = fake_yahoo
    quotes["RELIANCE.NS"] = [
        {"symbol": "RELIANCE.NS", "longname": "Reliance Industries Limited", "exchDisp": "NSE", "quoteType": "EQUITY"}
    ]
    quotes["RELIANCE"] = [
        {"symbol": "RELIANCE.NS", "longname": "Reliance Industries Limited", "exchDisp": "NSE", "quoteType": "EQUITY"}
    ]
    quotes["^NSEI"] = [{"symbol": "^NSEI", "longname": "NIFTY 50", "exchDisp": "NSE", "quoteType": "INDEX"}]
    quotes["FAKE"] = []
    quotes["ERR.NS"] = RuntimeError("timeout")

    c = auth_client("reader")
    # Extra forged fields refused
    assert c.post("/api/tracking/requests", json={"symbol": "RELIANCE.NS", "name": "Spoofed"},
                  headers=JSON_CSRF).status_code == 422
    # Non-string / bad format / index / non-exact / missing symbol refused
    for bad in ({"symbol": 123}, {"symbol": "  "}, {"symbol": "^NSEI"}, {"symbol": "RELIANCE"}, {"symbol": "FAKE"}):
        assert c.post("/api/tracking/requests", json=bad, headers=JSON_CSRF).status_code == 422
    # Upstream failure -> 502
    assert c.post("/api/tracking/requests", json={"symbol": "ERR.NS"}, headers=JSON_CSRF).status_code == 502

    # Valid lowercase input canonicalized to authoritative Yahoo symbol + metadata
    r = c.post("/api/tracking/requests", json={"symbol": " reliance.ns "}, headers=JSON_CSRF)
    assert r.status_code == 201
    body = r.json()
    assert body["symbol"] == "RELIANCE.NS"
    assert body["name"] == "Reliance Industries Limited"
    assert body["exchange"] == "NSE"
    assert body["type"] == "EQUITY"
    assert body["configured"] is False
    assert body["configured_at"] is None
    assert body["requested_at"]
    # No auto-enroll and config store untouched (not even seeded)
    assert not (store.root() / "universe.json").exists()


def test_duplicate_post_is_idempotent_and_isolated_per_user(auth_client, fake_yahoo):
    _, quotes = fake_yahoo
    quotes["TCS.NS"] = [{"symbol": "TCS.NS", "longname": "TCS Ltd", "exchDisp": "NSE", "quoteType": "EQUITY"}]
    quotes["INFY.NS"] = [{"symbol": "INFY.NS", "longname": "Infosys Ltd", "exchDisp": "NSE", "quoteType": "EQUITY"}]

    alice = auth_client("reader", username="alice")
    bob = auth_client("writer", username="bob")

    first = alice.post("/api/tracking/requests", json={"symbol": "TCS.NS"}, headers=JSON_CSRF)
    assert first.status_code == 201
    dup = alice.post("/api/tracking/requests", json={"symbol": "tcs.ns"}, headers=JSON_CSRF)
    assert dup.status_code == 200
    assert dup.json() == first.json()

    bob_req = bob.post("/api/tracking/requests", json={"symbol": "INFY.NS"}, headers=JSON_CSRF)
    assert bob_req.status_code == 201
    assert [r["symbol"] for r in alice.get("/api/tracking/requests").json()] == ["TCS.NS"]
    assert [r["symbol"] for r in bob.get("/api/tracking/requests").json()] == ["INFY.NS"]


# ------------------------------------------------------------------ config membership & timestamps
def test_prior_membership_without_history_reports_unknown_configured_at(auth_client, fake_yahoo):
    _write_universe_raw(_make_universe({"ticker": "RELIANCE.NS", "enabled": True}))
    _, quotes = fake_yahoo
    quotes["RELIANCE.NS"] = [
        {"symbol": "RELIANCE.NS", "longname": "Reliance Industries", "exchDisp": "NSE", "quoteType": "EQUITY"}
    ]
    c = auth_client("reader")
    r = c.post("/api/tracking/requests", json={"symbol": "RELIANCE.NS"}, headers=JSON_CSRF)
    assert r.status_code == 201
    assert r.json()["configured"] is True
    assert r.json()["configured_at"] is None


def test_prior_membership_with_history_reports_exact_transition_timestamp(auth_client, fake_yahoo):
    old_dt = datetime(2026, 12, 20, 8, 15, 30, tzinfo=timezone.utc)
    added_dt = datetime(2026, 12, 22, 9, 30, 45, tzinfo=timezone.utc)
    _write_history_snapshot(_make_universe({"ticker": "TCS.NS", "enabled": True}), old_dt)
    _write_history_snapshot(_make_universe({"ticker": "TCS.NS", "enabled": True},
                                           {"ticker": "INFY.NS", "enabled": False}), added_dt)
    _write_universe_raw(
        _make_universe({"ticker": "TCS.NS", "enabled": True}, {"ticker": "INFY.NS", "enabled": True}),
        mtime=added_dt.timestamp() + 0.2,
    )
    _, quotes = fake_yahoo
    quotes["TCS.NS"] = [{"symbol": "TCS.NS", "longname": "TCS", "exchDisp": "NSE", "quoteType": "EQUITY"}]
    quotes["INFY.NS"] = [{"symbol": "INFY.NS", "longname": "Infosys", "exchDisp": "NSE", "quoteType": "EQUITY"}]

    c = auth_client("reader")
    tcs = c.post("/api/tracking/requests", json={"symbol": "TCS.NS"}, headers=JSON_CSRF).json()
    infy = c.post("/api/tracking/requests", json={"symbol": "INFY.NS"}, headers=JSON_CSRF).json()
    assert tcs["configured"] is True and tcs["configured_at"] is None  # predates oldest kept snapshot
    assert infy["configured"] is True and infy["configured_at"] == "2026-12-22T09:30:45+00:00"


def test_tracks_add_disable_reenable_via_store_history(auth_client, fake_yahoo):
    _save_universe(_make_universe({"ticker": "TCS.NS", "enabled": True}))
    _, quotes = fake_yahoo
    quotes["WIPRO.NS"] = [{"symbol": "WIPRO.NS", "longname": "Wipro", "exchDisp": "NSE", "quoteType": "EQUITY"}]

    c = auth_client("reader")
    created = c.post("/api/tracking/requests", json={"symbol": "WIPRO.NS"}, headers=JSON_CSRF).json()
    assert created["configured"] is False and created["configured_at"] is None

    # Add WIPRO.NS via store.save_text (creates .history entry)
    _save_universe(_make_universe({"ticker": "TCS.NS", "enabled": True}, {"ticker": "WIPRO.NS", "enabled": True}))
    first_add = c.get("/api/tracking/requests").json()[0]
    assert first_add["configured"] is True and first_add["configured_at"] is not None
    expected_first = store.list_history("universe")[0].saved_at
    assert first_add["configured_at"] == expected_first

    # Disable WIPRO.NS -> configured becomes False, configured_at None
    _save_universe(_make_universe({"ticker": "TCS.NS", "enabled": True}, {"ticker": "WIPRO.NS", "enabled": False}))
    disabled = c.get("/api/tracking/requests").json()[0]
    assert disabled["configured"] is False and disabled["configured_at"] is None

    # Re-enable WIPRO.NS -> configured becomes True with the new transition timestamp
    time.sleep(1.05)  # distinct second-level timestamp
    _save_universe(_make_universe({"ticker": "TCS.NS", "enabled": True}, {"ticker": "WIPRO.NS", "enabled": True}))
    readded = c.get("/api/tracking/requests").json()[0]
    expected_second = store.list_history("universe")[0].saved_at
    assert readded["configured"] is True and readded["configured_at"] == expected_second
    assert readded["configured_at"] != first_add["configured_at"]


def test_missed_removal_and_readd_between_reads_uses_latest_history_transition(auth_client, fake_yahoo):
    t1 = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 21, 10, 0, 0, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 22, 10, 0, 0, tzinfo=timezone.utc)
    _write_history_snapshot(_make_universe(), t1)
    _write_history_snapshot(_make_universe({"ticker": "INFY.NS", "enabled": True}), t2)
    _write_history_snapshot(_make_universe(), t3)
    _write_universe_raw(_make_universe({"ticker": "INFY.NS", "enabled": True}), mtime=t3.timestamp() + 0.1)

    _, quotes = fake_yahoo
    quotes["INFY.NS"] = [{"symbol": "INFY.NS", "longname": "Infosys", "exchDisp": "NSE", "quoteType": "EQUITY"}]
    c = auth_client("reader")
    item = c.post("/api/tracking/requests", json={"symbol": "INFY.NS"}, headers=JSON_CSRF).json()
    assert item["configured"] is True and item["configured_at"] == "2026-12-22T10:00:00+00:00"


def test_preserves_configured_at_after_history_pruning(auth_client, fake_yahoo):
    _save_universe(_make_universe())
    _, quotes = fake_yahoo
    quotes["SBIN.NS"] = [{"symbol": "SBIN.NS", "longname": "SBI", "exchDisp": "NSE", "quoteType": "EQUITY"}]

    c = auth_client("reader")
    c.post("/api/tracking/requests", json={"symbol": "SBIN.NS"}, headers=JSON_CSRF)
    _save_universe(_make_universe({"ticker": "SBIN.NS", "enabled": True}))
    initial = c.get("/api/tracking/requests").json()[0]
    assert initial["configured"] is True and initial["configured_at"] is not None

    # Push the addition snapshot out of .history/ with > HISTORY_KEEP unrelated saves
    for i in range(store.HISTORY_KEEP + 3):
        _save_universe(_make_universe(
            {"ticker": "SBIN.NS", "enabled": True},
            {"ticker": f"EXTRA{i}.NS", "enabled": True},
        ))
    after = c.get("/api/tracking/requests").json()[0]
    assert after["configured"] is True and after["configured_at"] == initial["configured_at"]


def test_tracks_direct_smb_addition_and_keeps_prior_symbol_timestamp(auth_client, fake_yahoo):
    base_dt = datetime.now(timezone.utc) - timedelta(minutes=10)
    _write_history_snapshot(_make_universe(), base_dt)
    _write_universe_raw(_make_universe({"ticker": "TCS.NS", "enabled": True}), mtime=base_dt.timestamp() + 0.1)

    _, quotes = fake_yahoo
    quotes["TCS.NS"] = [{"symbol": "TCS.NS", "longname": "TCS", "exchDisp": "NSE", "quoteType": "EQUITY"}]
    quotes["ITC.NS"] = [{"symbol": "ITC.NS", "longname": "ITC", "exchDisp": "NSE", "quoteType": "EQUITY"}]

    c = auth_client("reader")
    tcs = c.post("/api/tracking/requests", json={"symbol": "TCS.NS"}, headers=JSON_CSRF).json()
    itc = c.post("/api/tracking/requests", json={"symbol": "ITC.NS"}, headers=JSON_CSRF).json()
    assert tcs["configured"] is True and tcs["configured_at"] == base_dt.isoformat(timespec="seconds")
    assert itc["configured"] is False and itc["configured_at"] is None

    # Simulate direct out-of-band file edit adding ITC.NS after it was observed absent (no .history entry)
    time.sleep(1.05)
    smb_dt = datetime.now(timezone.utc)
    _write_universe_raw(
        _make_universe({"ticker": "TCS.NS", "enabled": True}, {"ticker": "ITC.NS", "enabled": True}),
        mtime=smb_dt.timestamp(),
    )
    rows = {r["symbol"]: r for r in c.get("/api/tracking/requests").json()}
    assert rows["TCS.NS"]["configured_at"] == base_dt.isoformat(timespec="seconds")
    assert rows["ITC.NS"]["configured"] is True
    assert rows["ITC.NS"]["configured_at"] == smb_dt.isoformat(timespec="seconds")


def test_corrupt_universe_preserves_existing_membership_state(auth_client, fake_yahoo):
    _save_universe(_make_universe({"ticker": "TCS.NS", "enabled": True}))
    _save_universe(_make_universe({"ticker": "TCS.NS", "enabled": True}, {"ticker": "INFY.NS", "enabled": True}))
    _, quotes = fake_yahoo
    quotes["INFY.NS"] = [{"symbol": "INFY.NS", "longname": "Infosys", "exchDisp": "NSE", "quoteType": "EQUITY"}]

    c = auth_client("reader")
    ok = c.post("/api/tracking/requests", json={"symbol": "INFY.NS"}, headers=JSON_CSRF).json()
    assert ok["configured"] is True and ok["configured_at"] is not None

    # Corrupt universe.json temporarily
    (store.root() / "universe.json").write_text('{"schema_version": 1,', encoding="utf-8")
    during = c.get("/api/tracking/requests").json()[0]
    assert during["configured"] is True and during["configured_at"] == ok["configured_at"]


def test_shared_symbol_membership_stays_consistent_across_users(auth_client, fake_yahoo):
    _write_universe_raw(_make_universe())
    _, quotes = fake_yahoo
    quotes["HDFCBANK.NS"] = [
        {"symbol": "HDFCBANK.NS", "longname": "HDFC Bank", "exchDisp": "NSE", "quoteType": "EQUITY"}
    ]
    alice = auth_client("reader", username="alice")
    bob = auth_client("reader", username="bob")

    alice.post("/api/tracking/requests", json={"symbol": "HDFCBANK.NS"}, headers=JSON_CSRF)
    bob.post("/api/tracking/requests", json={"symbol": "HDFCBANK.NS"}, headers=JSON_CSRF)

    smb_dt = datetime.now(timezone.utc)
    _write_universe_raw(_make_universe({"ticker": "HDFCBANK.NS", "enabled": True}), mtime=smb_dt.timestamp())
    a_row = alice.get("/api/tracking/requests").json()[0]
    b_row = bob.get("/api/tracking/requests").json()[0]
    assert a_row["configured"] is True and b_row["configured"] is True
    assert a_row["configured_at"] == b_row["configured_at"] == smb_dt.isoformat(timespec="seconds")

    # Removal observed by bob updates the symbol's state so alice also sees it removed
    _write_universe_raw(_make_universe(), mtime=smb_dt.timestamp() + 1)
    assert bob.get("/api/tracking/requests").json()[0]["configured"] is False
    assert alice.get("/api/tracking/requests").json()[0]["configured"] is False


def test_config_store_path_on_app_state_is_honored(tracking_app, auth_client, fake_yahoo, tmp_path):
    alt_store = tmp_path / "alt_config"
    added_dt = datetime(2026, 12, 22, 12, 0, 0, tzinfo=timezone.utc)
    (alt_store / ".history").mkdir(parents=True)
    stamp = added_dt.strftime("%Y%m%dT%H%M%S%fZ")
    (alt_store / ".history" / f"universe.{stamp}.admin.json").write_text(
        json.dumps(_make_universe()), encoding="utf-8"
    )
    uni_path = alt_store / "universe.json"
    uni_path.write_text(json.dumps(_make_universe({"ticker": "MARUTI.NS", "enabled": True})), encoding="utf-8")
    os.utime(uni_path, (added_dt.timestamp() + 0.1, added_dt.timestamp() + 0.1))
    tracking_app.state.config_store_path = alt_store

    _, quotes = fake_yahoo
    quotes["MARUTI.NS"] = [{"symbol": "MARUTI.NS", "longname": "Maruti Suzuki", "exchDisp": "NSE", "quoteType": "EQUITY"}]
    c = auth_client("reader")
    item = c.post("/api/tracking/requests", json={"symbol": "MARUTI.NS"}, headers=JSON_CSRF).json()
    assert item["configured"] is True and item["configured_at"] == "2026-12-22T12:00:00+00:00"
    assert not (store.root() / "universe.json").exists()


def test_full_jobrunner_app_integration_when_wired(settings, db, fake_yahoo):
    """Confirms tracking.router works inside create_app with the documented wiring."""
    from jobrunner.main import create_app
    from tests.jobrunner.conftest import FakeQueue, FakeScheduler, FakeSqlEngine

    app = create_app(
        settings, queue=FakeQueue(), scheduler=FakeScheduler(), db=db, sql_engine=FakeSqlEngine(),
        start_background=False,
    )
    _, quotes = fake_yahoo
    quotes["VOO"] = [{"symbol": "VOO", "longname": "Vanguard S&P 500 ETF", "exchDisp": "NYSEArca", "quoteType": "ETF"}]

    c = TestClient(app)
    token = _CSRF_RE.search(c.get("/login").text).group(1)
    r_login = c.post("/login", data={"username": settings.username, "password": settings.password, "csrf_token": token},
                     follow_redirects=False)
    assert r_login.status_code == 303

    search = c.get("/api/tracking/search?q=VOO")
    assert search.status_code == 200 and search.json()[0]["type"] == "ETF"
    created = c.post("/api/tracking/requests", json={"symbol": "VOO"}, headers=JSON_CSRF)
    assert created.status_code == 201 and created.json()["symbol"] == "VOO"
    assert created.headers["cache-control"] == "private, no-store"
    assert [x["symbol"] for x in c.get("/api/tracking/requests").json()] == ["VOO"]


def test_fund_request_requires_explicit_enabled_yahoo_mapping(auth_client, fake_yahoo):
    _, quotes = fake_yahoo
    symbol = "0P0000XV6G.BO"
    quotes[symbol] = [{"symbol": symbol, "quoteType": "MUTUALFUND", "longname": "Example Fund"}]
    client = auth_client()
    path = "/api/tracking/requests"
    fund = {"scheme_code": "123456", "name": "Example Fund"}
    _write_universe_raw(_make_universe(mutual_funds=[fund]))
    response = client.post(path, json={"symbol": symbol}, headers=JSON_CSRF)
    assert response.status_code == 201
    assert not response.json()["configured"]
    fund["yahoo_symbol"] = symbol.lower()
    _save_universe(_make_universe(mutual_funds=[fund]))
    row = client.get(path).json()[0]
    assert row["configured"] and row["configured_at"]
    fund["enabled"] = False
    _save_universe(_make_universe(mutual_funds=[fund]))
    assert not client.get(path).json()[0]["configured"]


def test_workspace_enables_requested_stock_for_next_prices_run(client_as, fake_yahoo, post_with_csrf, db, monkeypatch):
    from etl import ingest_prices

    _, quotes = fake_yahoo
    symbol = "SWIGGY.NS"
    quotes[symbol] = [{"symbol": symbol, "quoteType": "EQUITY", "longname": "Swiggy"}]
    reader = client_as("reader")
    contributor = client_as("contributor")
    other = client_as("writer")
    api_path = "/api/tracking/requests"
    page_path = "/tracking-requests"
    enable_path = f"{page_path}/{symbol}/enable"
    original = {"ticker": symbol, "name": "Swiggy Limited", "enabled": False}
    _write_universe_raw(_make_universe(original, {"ticker": "TCS.NS"}))

    for user in (reader, other):
        response = user.post(api_path, json={"symbol": symbol}, headers=JSON_CSRF)
        assert response.status_code == 201 and not response.json()["configured"]
    assert [row["symbol"] for row in reader.get(api_path).json()] == [symbol]
    assert contributor.get(api_path).json() == []
    page = contributor.get(page_path)
    assert page.status_code == 200 and page.text.count(f'action="{enable_path}"') == 1
    assert "Pending" in page.text and "reader1" not in page.text and "writer1" not in page.text
    assert db.list_requested_symbols()[0].request_count == 2
    assert "Enable SWIGGY.NS" not in reader.get(page_path).text
    assert post_with_csrf(reader, enable_path).status_code == 403
    assert contributor.post(enable_path).status_code == 403
    assert post_with_csrf(contributor, f"{page_path}/UNKNOWN.NS/enable").status_code == 404

    response = post_with_csrf(contributor, enable_path)
    assert response.status_code == 303
    assert f"{symbol} is enabled" in contributor.get(response.headers["location"]).text
    assert json.loads(store.read_text("universe")[0])["stocks"] == [
        {**original, "enabled": True}, {"ticker": "TCS.NS"},
    ]
    history = store.list_history("universe")
    assert len(history) == 1 and history[0].who == "contributor1"
    assert post_with_csrf(contributor, enable_path).status_code == 303
    assert store.list_history("universe") == history
    for user in (reader, other):
        row = user.get(api_path).json()[0]
        assert row["configured"] and row["configured_at"] == history[0].saved_at

    asked = []

    def fetch(tickers, **kwargs):
        asked.extend(tickers)
        return ingest_prices.pd.DataFrame()

    monkeypatch.setattr(ingest_prices, "fetch_yfinance_prices", fetch)
    store.save_state("prices", store.SourceState(source="prices"))
    ingest_prices.run_ingest_prices(run_id="next_run")
    assert set(asked) == {symbol, "TCS.NS"}


def test_workspace_enable_fund_preserves_amfi_mapping(client_as, post_with_csrf, db):
    contributor = client_as("contributor")
    symbol = "0P0000XV6G.BO"
    db.upsert_tracking_request("requester", symbol, "Example Fund", "BSE", "MUTUALFUND",
                               "2026-12-10T12:00:00+00:00", False, None, None)
    funds = [
        {"scheme_code": "123456", "name": "Existing name", "enabled": False},
        {"scheme_code": "789012", "yahoo_symbol": "OTHER.BO"},
    ]
    _write_universe_raw(_make_universe(mutual_funds=funds))
    path = f"/tracking-requests/{symbol}/enable"
    assert post_with_csrf(contributor, path).status_code == 400
    assert post_with_csrf(contributor, path, {"scheme_code": "789012"}).status_code == 400
    assert store.list_history("universe") == []
    assert post_with_csrf(contributor, path, {"scheme_code": "123456"}).status_code == 303
    updated = json.loads(store.read_text("universe")[0])["mutual_funds"]
    assert updated == [{**funds[0], "yahoo_symbol": symbol, "enabled": True}, funds[1]]
    assert store.tracked_schemes() == ["123456", "789012"]
    assert db.get_tracking_request("requester", symbol).configured


def test_workspace_enable_rejects_stale_universe_save(client_as, post_with_csrf, db, monkeypatch):
    contributor = client_as("contributor")
    symbol = "SWIGGY.NS"
    db.upsert_tracking_request("requester", symbol, "Swiggy", "NSE", "EQUITY",
                               "2026-12-10T12:00:00+00:00", False, None, None)
    _write_universe_raw(_make_universe())
    save_text = store.save_text

    def concurrent_save(name, text, **kwargs):
        edited = _make_universe({"ticker": "TCS.NS"})
        save_text(name, json.dumps(edited), if_match=kwargs["if_match"], who="other")
        return save_text(name, text, **kwargs)

    monkeypatch.setattr(store, "save_text", concurrent_save)
    response = post_with_csrf(contributor, f"/tracking-requests/{symbol}/enable")
    assert response.status_code == 409
    assert store.tracked_tickers() == ["TCS.NS"]
    assert not db.get_tracking_request("requester", symbol).configured


def test_workspace_adds_new_ticker_after_invalid_universe_is_repaired(client_as, post_with_csrf, db):
    contributor = client_as("contributor")
    symbol = "M&M.NS"
    db.upsert_tracking_request("requester", symbol, "Mahindra & Mahindra", "NSE", "EQUITY",
                               "2026-12-10T12:00:00+00:00", False, None, None)
    original = _write_universe_raw(_make_universe())
    original.write_text('{"schema_version":', encoding="utf-8")
    path = "/tracking-requests/M%26M.NS/enable"
    assert post_with_csrf(contributor, path).status_code == 400
    assert original.read_text(encoding="utf-8") == '{"schema_version":'
    assert store.list_history("universe") == []

    _write_universe_raw(_make_universe())
    response = post_with_csrf(contributor, path)
    assert response.status_code == 303
    assert "M&amp;M.NS is enabled" in contributor.get(response.headers["location"]).text
    assert store.tracked_tickers() == [symbol]


def test_delta_migration_retry_keeps_identity_and_timestamps(tmp_path, monkeypatch):

    path = tmp_path / "v4.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 5)))
        conn.execute("PRAGMA user_version = 4")
        conn.executemany("INSERT INTO tracking_requests VALUES (?,?,?,?,?,?,?,?,?)", [
            (user, "SWIGGY.NS", "Swiggy", "NSE", "EQUITY", "2026-12-23", 1, "2026-12-24", "2026-12-25")
            for user in ("alice", "bob")
        ])
    db = Db(path)
    with monkeypatch.context() as patch:
        patch.setattr(db, "_read_requests", lambda: {})
        with pytest.raises(RuntimeError, match="migration mismatch"):
            db.init()
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM tracking_requests").fetchone()[0] == 2
    db = Db(path)
    db.init()
    db.init()
    rows = DeltaTable(str(db.tracking_path)).to_pyarrow_dataset().to_table().to_pylist()
    assert len(rows) == len({r["request_id"] for r in rows}) == 2
    assert all("username" not in r for r in rows)
    assert db.list_tracking_requests("eve") == []
    assert db.list_requested_symbols()[0].request_count == 2
    row = db.get_tracking_request("alice", "SWIGGY.NS")
    assert (row.requested_at, row.configured, row.configured_at, row.last_checked_at) == (
        "2026-12-23", True, "2026-12-24", "2026-12-25")
    with sqlite3.connect(path) as conn:
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='tracking_requests'").fetchone()


def test_concurrent_delta_requests_and_no_change_refresh(db):
    from concurrent.futures import ThreadPoolExecutor

    def insert(user):
        return db.upsert_tracking_request(user, "TCS.NS", "TCS", "NSE", "EQUITY",
                                          "2026-12-23", False, None, "2026-12-23")[1]

    with ThreadPoolExecutor(4) as pool:
        assert sum(pool.map(insert, ["alice", "bob", "alice", "sam"])) == 3
    assert db.list_requested_symbols()[0].request_count == 3
    version = DeltaTable(str(db.tracking_path)).version()
    _write_universe_raw(_make_universe())
    tracking.workspace_requests(db, store.root())
    assert DeltaTable(str(db.tracking_path)).version() == version


# ------------------------------------------------------------------ bulk actions, review status & sorting
def test_bulk_enable_stocks_and_fund_atomically_and_clears_review_status(
    client_as, fake_yahoo, post_with_csrf, db,
):

    _, quotes = fake_yahoo
    quotes["SWIGGY.NS"] = [{"symbol": "SWIGGY.NS", "quoteType": "EQUITY", "longname": "Swiggy"}]
    quotes["INFY.NS"] = [{"symbol": "INFY.NS", "quoteType": "EQUITY", "longname": "Infosys"}]
    quotes["0P0000XV6G.BO"] = [{"symbol": "0P0000XV6G.BO", "quoteType": "MUTUALFUND", "longname": "Parag Parikh"}]

    reader = client_as("reader")
    writer = client_as("writer")
    contributor = client_as("contributor")
    _write_universe_raw(_make_universe(
        {"ticker": "TCS.NS", "enabled": True},
        {"ticker": "INFY.NS", "name": "Infosys Limited", "enabled": False},
    ))

    for user in (reader, writer):
        assert user.post("/api/tracking/requests", json={"symbol": "SWIGGY.NS"}, headers=JSON_CSRF).status_code == 201
    assert reader.post("/api/tracking/requests", json={"symbol": "INFY.NS"}, headers=JSON_CSRF).status_code == 201
    assert reader.post("/api/tracking/requests", json={"symbol": "0P0000XV6G.BO"}, headers=JSON_CSRF).status_code == 201

    assert post_with_csrf(
        contributor, "/tracking-requests/bulk", {"action": "hold", "symbols": ["SWIGGY.NS"]},
    ).status_code == 303
    assert post_with_csrf(
        contributor, "/tracking-requests/bulk", {"action": "reject", "symbols": ["INFY.NS"]},
    ).status_code == 303

    # Persistent review status visible to existing requesters and inherited by new requesters.
    reader_rows = {r["symbol"]: r for r in reader.get("/api/tracking/requests").json()}
    assert reader_rows["SWIGGY.NS"]["review_status"] == "on_hold"
    assert reader_rows["SWIGGY.NS"]["reviewed_at"]
    assert reader_rows["INFY.NS"]["review_status"] == "rejected"
    assert reader_rows["INFY.NS"]["reviewed_at"]
    assert reader_rows["0P0000XV6G.BO"]["review_status"] is None

    eve_req = writer.post("/api/tracking/requests", json={"symbol": "INFY.NS"}, headers=JSON_CSRF).json()
    assert eve_req["review_status"] == "rejected"
    assert eve_req["reviewed_at"] == reader_rows["INFY.NS"]["reviewed_at"]

    page = contributor.get("/tracking-requests").text
    assert 'id="tracking-bulk-form"' in page
    assert 'form="tracking-bulk-form"' in page
    assert "On hold" in page and "Rejected" in page and "Pending" in page
    assert "Enable all" in page and "Reject all" in page
    assert 'aria-label="Enable SWIGGY.NS"' in page  # held row remains individually reconsidable
    assert 'aria-label="Enable INFY.NS"' in page  # rejected row remains individually reconsidable
    main_html = page.split("<main", 1)[1]
    assert "reader1" not in page and "writer1" not in page and "contributor1" not in main_html

    # Reconsider held + rejected + pending fund together in one atomic universe.json save.
    resp = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "enable",
        "symbols": ["SWIGGY.NS", "INFY.NS", "0P0000XV6G.BO"],
        "scheme_code:0P0000XV6G.BO": "123456",
    })
    assert resp.status_code == 303
    notice_page = contributor.get(resp.headers["location"]).text
    assert "Enabled 3 symbols in the ingestion universe." in notice_page
    assert len(store.list_history("universe")) == 1

    saved = json.loads(store.read_text("universe")[0])
    assert saved["stocks"] == [
        {"ticker": "TCS.NS", "enabled": True},
        {"ticker": "INFY.NS", "name": "Infosys Limited", "enabled": True},
        {"ticker": "SWIGGY.NS", "name": "Swiggy", "enabled": True},
    ]
    assert saved["mutual_funds"] == [
        {"scheme_code": "123456", "name": "Parag Parikh", "yahoo_symbol": "0P0000XV6G.BO", "enabled": True},
    ]

    delta_rows = DeltaTable(str(db.tracking_path)).to_pyarrow_dataset().to_table().to_pylist()
    assert all("username" not in row for row in delta_rows)
    for user in (reader, writer):
        rows = {r["symbol"]: r for r in user.get("/api/tracking/requests").json()}
        assert all(r["configured"] and r["review_status"] is None and r["reviewed_at"] is None for r in rows.values())

    # Repeating bulk enable is idempotent and writes no extra history entry.
    repeat = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "enable",
        "symbols": ["SWIGGY.NS", "INFY.NS", "0P0000XV6G.BO"],
    })
    assert repeat.status_code == 303
    assert "3 symbols were already enabled" in contributor.get(repeat.headers["location"]).text
    assert len(store.list_history("universe")) == 1


def test_bulk_enable_validates_entire_batch_before_mutation(client_as, post_with_csrf, db, monkeypatch):
    contributor = client_as("contributor")
    db.upsert_tracking_request("alice", "SWIGGY.NS", "Swiggy", "NSE", "EQUITY",
                               "2026-12-20T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("alice", "0P0000AAA1.BO", "Fund One", "BSE", "MUTUALFUND",
                               "2026-12-21T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("alice", "0P0000BBB2.BO", "Fund Two", "BSE", "MUTUALFUND",
                               "2026-12-22T10:00:00+00:00", False, None, None)
    _write_universe_raw(_make_universe(mutual_funds=[{"scheme_code": "111111", "yahoo_symbol": "OTHER.BO"}]))

    # Missing AMFI code for Fund Two blocks the entire batch and preserves selection + Fund One code.
    missing_resp = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "enable",
        "symbols": ["SWIGGY.NS", "0P0000AAA1.BO", "0P0000BBB2.BO"],
        "scheme_code:0P0000AAA1.BO": "222222",
    })
    assert missing_resp.status_code == 400
    assert "No changes were made" in missing_resp.text and "0P0000BBB2.BO" in missing_resp.text
    assert 'value="222222"' in missing_resp.text
    assert 'value="SWIGGY.NS"' in missing_resp.text and "checked" in missing_resp.text
    assert store.list_history("universe") == []
    assert store.tracked_tickers() == []

    # Duplicate AMFI scheme code inside the same batch fails before writing universe.json.
    dup_resp = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "enable",
        "symbols": ["SWIGGY.NS", "0P0000AAA1.BO", "0P0000BBB2.BO"],
        "scheme_code:0P0000AAA1.BO": "222222",
        "scheme_code:0P0000BBB2.BO": "222222",
    })
    assert dup_resp.status_code == 400
    assert "already mapped to 0P0000AAA1.BO" in dup_resp.text
    assert store.list_history("universe") == []
    assert store.tracked_tickers() == []

    # Conflicting AMFI code already mapped to OTHER.BO fails atomically.
    conflict_resp = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "enable",
        "symbols": ["SWIGGY.NS", "0P0000AAA1.BO"],
        "scheme_code:0P0000AAA1.BO": "111111",
    })
    assert conflict_resp.status_code == 400
    assert "OTHER.BO" in conflict_resp.text
    assert store.list_history("universe") == []
    assert store.tracked_tickers() == []

    # Concurrent universe edit causes 409 with zero Delta update.
    save_text = store.save_text

    def concurrent_save(name, text, **kwargs):
        edited = _make_universe(
            {"ticker": "TCS.NS"},
            mutual_funds=[{"scheme_code": "111111", "yahoo_symbol": "OTHER.BO"}],
        )
        save_text(name, json.dumps(edited), if_match=kwargs["if_match"], who="other")
        return save_text(name, text, **kwargs)

    monkeypatch.setattr(store, "save_text", concurrent_save)
    stale = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "enable", "symbols": ["SWIGGY.NS"],
    })
    assert stale.status_code == 409
    assert store.tracked_tickers() == ["TCS.NS"]
    assert not db.get_tracking_request("alice", "SWIGGY.NS").configured


def test_bulk_reject_hold_persist_reconsider_and_protect_enabled(client_as, post_with_csrf, db):

    contributor = client_as("contributor")
    db.upsert_tracking_request("alice", "TCS.NS", "TCS", "NSE", "EQUITY",
                               "2026-12-20T10:00:00+00:00", True, "2026-12-20T11:00:00+00:00", None)
    db.upsert_tracking_request("alice", "INFY.NS", "Infosys", "NSE", "EQUITY",
                               "2026-12-21T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("alice", "WIPRO.NS", "Wipro", "NSE", "EQUITY",
                               "2026-12-22T10:00:00+00:00", False, None, None)
    _write_universe_raw(_make_universe({"ticker": "TCS.NS", "enabled": True}))

    # Enabled checkbox is disabled in the UI.
    page = contributor.get("/tracking-requests").text
    assert 'aria-label="TCS.NS is already enabled"' in page
    assert 'aria-label="Select INFY.NS"' in page

    # Mixed batch with an enabled symbol fails with 409 and mutates nothing.
    version_before = DeltaTable(str(db.tracking_path)).version()
    for action, label in (("reject", "Cannot reject enabled symbols"), ("hold", "Cannot put enabled symbols on hold")):
        resp = post_with_csrf(contributor, "/tracking-requests/bulk", {
            "action": action, "symbols": ["TCS.NS", "INFY.NS"],
        })
        assert resp.status_code == 409 and label in resp.text and "TCS.NS" in resp.text
    assert DeltaTable(str(db.tracking_path)).version() == version_before
    assert db.get_tracking_request("alice", "INFY.NS").review_status is None
    assert store.tracked_tickers() == ["TCS.NS"]

    # Hold two pending requests -> single Delta commit, universe untouched.
    hold = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "hold", "symbols": ["INFY.NS", "WIPRO.NS"],
    })
    assert hold.status_code == 303
    assert "Put 2 symbols on hold." in contributor.get(hold.headers["location"]).text
    assert store.list_history("universe") == []
    held_version = DeltaTable(str(db.tracking_path)).version()
    assert held_version == version_before + 1
    first_held_at = db.get_tracking_request("alice", "INFY.NS").reviewed_at
    assert first_held_at is not None

    # Repeat hold is idempotent: preserves timestamp and creates no new Delta commit.
    repeat = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "hold", "symbols": ["INFY.NS"],
    })
    assert repeat.status_code == 303
    assert "1 symbol was already on hold." in contributor.get(repeat.headers["location"]).text
    assert DeltaTable(str(db.tracking_path)).version() == held_version
    assert db.get_tracking_request("alice", "INFY.NS").reviewed_at == first_held_at

    # Corrupt universe fails closed for reject/hold while preserving persistent On hold status in page.
    (store.root() / "universe.json").write_text("{broken", encoding="utf-8")
    unavailable = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "reject", "symbols": ["INFY.NS"],
    })
    assert unavailable.status_code == 409
    assert db.get_tracking_request("alice", "INFY.NS").review_status == "on_hold"
    unavail_html = contributor.get("/tracking-requests").text
    assert "Unavailable" in unavail_html and "On hold" in unavail_html

    # Restore universe, reconsider On hold -> Rejected -> Enabled individually.
    _write_universe_raw(_make_universe({"ticker": "TCS.NS", "enabled": True}))
    rej = post_with_csrf(contributor, "/tracking-requests/bulk", {
        "action": "reject", "symbols": ["INFY.NS"],
    })
    assert rej.status_code == 303
    assert "Marked 1 symbol as rejected." in contributor.get(rej.headers["location"]).text
    assert db.get_tracking_request("alice", "INFY.NS").review_status == "rejected"

    enable = post_with_csrf(contributor, "/tracking-requests/INFY.NS/enable")
    assert enable.status_code == 303
    infy = db.get_tracking_request("alice", "INFY.NS")
    assert infy.configured is True and infy.review_status is None and infy.reviewed_at is None

    # Out-of-band enable in universe.json also clears stale review_status on refresh.
    _save_universe(_make_universe({"ticker": "TCS.NS", "enabled": True},
                                  {"ticker": "INFY.NS", "enabled": True},
                                  {"ticker": "WIPRO.NS", "enabled": True}))
    tracking.workspace_requests(db, store.root())
    wipro = db.get_tracking_request("alice", "WIPRO.NS")
    assert wipro.configured is True and wipro.review_status is None and wipro.reviewed_at is None


def test_bulk_access_controls_csrf_origin_and_validation(client_as, post_with_csrf, db):
    reader = client_as("reader")
    writer = client_as("writer")
    contributor = client_as("contributor")
    db.upsert_tracking_request("alice", "INFY.NS", "Infosys", "NSE", "EQUITY",
                               "2026-12-21T10:00:00+00:00", False, None, None)
    _write_universe_raw(_make_universe())

    reader_page = reader.get("/tracking-requests").text
    assert 'id="tracking-bulk-form"' not in reader_page
    assert 'data-sortable' in reader_page
    assert post_with_csrf(reader, "/tracking-requests/bulk", {"action": "reject", "symbols": ["INFY.NS"]}).status_code == 403
    assert post_with_csrf(writer, "/tracking-requests/bulk", {"action": "hold", "symbols": ["INFY.NS"]}).status_code == 403
    assert contributor.post("/tracking-requests/bulk", data={"action": "reject", "symbols": ["INFY.NS"]}).status_code == 403
    assert contributor.post(
        "/tracking-requests/bulk",
        data={"action": "reject", "symbols": ["INFY.NS"]},
        headers={"X-CSRF-Token": contributor.csrf, "Origin": "http://evil.example"},
    ).status_code == 403

    assert post_with_csrf(contributor, "/tracking-requests/bulk", {"action": "delete", "symbols": ["INFY.NS"]}).status_code == 400
    assert post_with_csrf(contributor, "/tracking-requests/bulk", {"action": "reject"}).status_code == 400
    assert post_with_csrf(contributor, "/tracking-requests/bulk", {"action": "reject", "symbols": ["bad sym"]}).status_code == 400
    assert post_with_csrf(contributor, "/tracking-requests/bulk", {"action": "reject", "symbols": ["UNKNOWN.NS"]}).status_code == 404
    assert db.get_tracking_request("alice", "INFY.NS").review_status is None


def test_legacy_nine_column_delta_table_evolves_cleanly(tmp_path, monkeypatch, client_as, post_with_csrf):

    legacy_path = tmp_path / "legacy_wh" / "operations" / "tracking_requests"
    monkeypatch.setattr(cfg, "TRACKING_REQUESTS_PATH", legacy_path)
    legacy_schema = pa.schema([
        ("request_id", pa.string()), ("symbol", pa.string()), ("name", pa.string()),
        ("exchange", pa.string()), ("type", pa.string()), ("requested_at", pa.string()),
        ("configured", pa.bool_()), ("configured_at", pa.string()), ("last_checked_at", pa.string()),
    ])
    db = Db(tmp_path / "legacy.db")
    with sqlite3.connect(db.path) as conn:
        conn.executescript(SCHEMA + "".join(MIGRATIONS[i] for i in range(1, 6)))
        conn.execute("PRAGMA user_version = 5")
        secret = conn.execute("SELECT secret FROM tracking_identity WHERE id=1").fetchone()[0]
        conn.execute("DROP TABLE tracking_requests")
    req_id = hmac.digest(secret, b"alice\0INFY.NS", "sha256").hex()
    write_deltalake(str(legacy_path), pa.Table.from_pylist([{
        "request_id": req_id, "symbol": "INFY.NS", "name": "Infosys", "exchange": "NSE",
        "type": "EQUITY", "requested_at": "2026-12-21T10:00:00+00:00",
        "configured": False, "configured_at": None, "last_checked_at": "2026-12-21T10:00:00+00:00",
    }], schema=legacy_schema), mode="error")

    db.init()
    _write_universe_raw(_make_universe())
    v0 = DeltaTable(str(legacy_path)).version()
    rows, _, _, avail = tracking.workspace_requests(db, store.root())
    assert avail and rows[0].review_status is None and rows[0].reviewed_at is None
    assert DeltaTable(str(legacy_path)).version() == v0

    changed, total = tracking.review_requested_symbols(db, store.root(), rows, status="on_hold")
    assert (changed, total) == (1, 1)
    assert DeltaTable(str(legacy_path)).version() == v0 + 1
    assert db.get_tracking_request("alice", "INFY.NS").review_status == "on_hold"


def test_tracking_page_sort_attributes_for_numeric_date_and_status(client_as, db):
    contributor = client_as("contributor")
    for user in ("u1", "u2", "u3", "u4", "u5", "u6", "u7", "u8", "u9", "u10"):
        db.upsert_tracking_request(user, "TEN.NS", "Ten Corp", "NSE", "EQUITY",
                                   "2026-12-23T12:00:00+05:30", False, None, None)  # 06:30:00Z
    for user in ("u1", "u2"):
        db.upsert_tracking_request(user, "TWO.NS", "Two Corp", "", "ETF",
                                   "2026-12-23T08:00:00+00:00", False, None, None)  # 08:00:00Z (later!)
    db.upsert_tracking_request("u1", "HOLD.NS", "Hold Corp", "BSE", "EQUITY",
                               "2026-12-22T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("u1", "REJ.NS", "Reject Corp", "BSE", "EQUITY",
                               "2026-12-21T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("u1", "DONE.NS", "Done Corp", "NSE", "EQUITY",
                               "2026-12-20T10:00:00+00:00", True, "2026-12-20T11:00:00+00:00", None)
    db.set_tracking_review_status(["HOLD.NS"], "on_hold", "2026-12-22T12:00:00+00:00")
    db.set_tracking_review_status(["REJ.NS"], "rejected", "2026-12-21T12:00:00+00:00")
    _write_universe_raw(_make_universe({"ticker": "DONE.NS", "enabled": True}))

    html = contributor.get("/tracking-requests").text
    assert 'id="tracking-table" class="table tracking-table" data-sortable' in html
    assert '<th scope="col" class="num" data-col-type="int">Requests</th>' in html
    assert 'data-sort="10"' in html and 'data-sort="2"' in html and 'data-sort="1"' in html
    # +05:30 normalized to UTC so 12:00+05:30 (06:30Z) sorts before 08:00Z.
    assert 'data-sort="2026-12-23T06:30:00.000000Z"' in html
    assert 'data-sort="2026-12-23T08:00:00.000000Z"' in html
    assert 'data-sort="" data-sort-null="1"' in html
    for key in ("0:Pending", "1:On hold", "2:Rejected", "3:Enabled"):
        assert f'data-sort="{key}"' in html
    assert html.count("data-nosort") == 2  # checkbox and Action columns only


# ------------------------------------------------------------------ pending badge & page counts
_NAV_COUNT_RE = re.compile(
    r'<a href="/tracking-requests" class="nav-link(?: active)?"(?: aria-current="page")?>'
    r'Tracking requests<span class="nav-count" hx-get="/partials/tracking-pending" '
    r'hx-trigger="load, every 30s" hx-swap="innerHTML">(.*?)</span></a>',
    re.DOTALL,
)
_COUNTS_LIST_RE = re.compile(
    r'<ul class="tracking-counts" aria-label="Tracking request counts by status">(.*?)</ul>',
    re.DOTALL,
)
_COUNT_ITEM_RE = re.compile(
    r'<span class="[^"]+">([^<]+) <strong class="tracking-count-num">(\d+)</strong></span>'
)


def _nav_count_html(html: str) -> str:
    match = _NAV_COUNT_RE.search(html)
    assert match is not None, "Tracking requests sidebar link with pending partial not found"
    assert "aria-live" not in match.group(0)
    return match.group(1)


def _page_status_counts(html: str):
    match = _COUNTS_LIST_RE.search(html)
    if match is None:
        return None
    return [(label, int(count)) for label, count in _COUNT_ITEM_RE.findall(match.group(1))]


def test_tracking_pending_partial_requires_login(client):
    r = client.get("/partials/tracking-pending", follow_redirects=False)
    assert (r.status_code, r.headers["location"]) == (303, "/login")
    htmx = client.get("/partials/tracking-pending", headers={"HX-Request": "true"}, follow_redirects=False)
    assert (htmx.status_code, htmx.headers["HX-Redirect"]) == (204, "/login")


def test_pending_count_and_page_counts_use_distinct_symbols_for_mixed_statuses(client_as, db):
    # 5 request rows across 2 pending symbols, plus 2 on-hold rows (1 symbol), 1 rejected, 2 enabled rows (1 symbol).
    for user in ("u1", "u2", "u3"):
        db.upsert_tracking_request(user, "AAA.NS", "Alpha", "NSE", "EQUITY",
                                   "2026-12-23T10:00:00+00:00", False, None, None)
    for user in ("u1", "u2"):
        db.upsert_tracking_request(user, "BBB.NS", "Beta", "NSE", "EQUITY",
                                   "2026-12-23T10:05:00+00:00", False, None, None)
    for user in ("u1", "u2"):
        db.upsert_tracking_request(user, "HOLD.NS", "Hold Corp", "BSE", "EQUITY",
                                   "2026-12-22T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("u1", "REJ.NS", "Reject Corp", "BSE", "EQUITY",
                               "2026-12-21T10:00:00+00:00", False, None, None)
    for user in ("u1", "u2"):
        db.upsert_tracking_request(user, "DONE.NS", "Done Corp", "NSE", "EQUITY",
                                   "2026-12-20T10:00:00+00:00", True, "2026-12-20T11:00:00+00:00", None)
    db.set_tracking_review_status(["HOLD.NS"], "on_hold", "2026-12-22T12:00:00+00:00")
    db.set_tracking_review_status(["REJ.NS"], "rejected", "2026-12-21T12:00:00+00:00")
    _write_universe_raw(_make_universe({"ticker": "DONE.NS", "enabled": True}))

    reader = client_as("reader")
    partial = reader.get("/partials/tracking-pending")
    assert partial.status_code == 200
    assert partial.headers["cache-control"] == "private, no-store"
    assert partial.text == ' <span class="nowrap">(2<span class="sr-only"> pending</span>)</span>'

    # Other workspace pages mount the HTMX span without brackets before load.
    settings_html = reader.get("/settings").text
    assert _nav_count_html(settings_html) == ""

    # Tracking requests page server-renders both the sidebar count and status pills for every role.
    for c in (reader, client_as("writer"), client_as("contributor"), client_as("admin")):
        page_html = c.get("/tracking-requests").text
        assert _nav_count_html(page_html) == ' <span class="nowrap">(2<span class="sr-only"> pending</span>)</span>'
        assert _page_status_counts(page_html) == [
            ("Pending", 2),
            ("On hold", 1),
            ("Rejected", 1),
            ("Enabled", 1),
        ]


def test_zero_pending_returns_empty_partial_and_no_brackets(client_as, db):
    _write_universe_raw(_make_universe({"ticker": "DONE.NS", "enabled": True}))
    reader = client_as("reader")

    # No requests at all.
    empty_partial = reader.get("/partials/tracking-pending")
    assert empty_partial.status_code == 200
    assert empty_partial.headers["cache-control"] == "private, no-store"
    assert empty_partial.text == ""
    empty_page = reader.get("/tracking-requests").text
    assert _nav_count_html(empty_page) == ""
    assert _page_status_counts(empty_page) is None

    # Only non-pending requests.
    db.upsert_tracking_request("u1", "HOLD.NS", "Hold Corp", "BSE", "EQUITY",
                               "2026-12-22T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("u1", "DONE.NS", "Done Corp", "NSE", "EQUITY",
                               "2026-12-20T10:00:00+00:00", True, "2026-12-20T11:00:00+00:00", None)
    db.set_tracking_review_status(["HOLD.NS"], "on_hold", "2026-12-22T12:00:00+00:00")

    non_pending_partial = reader.get("/partials/tracking-pending")
    assert non_pending_partial.status_code == 200
    assert non_pending_partial.text == ""
    page_html = reader.get("/tracking-requests").text
    assert _nav_count_html(page_html) == ""
    assert _page_status_counts(page_html) == [("On hold", 1), ("Enabled", 1)]


def test_counts_drop_after_bulk_hold_reject_and_enable_omitting_zeros(client_as, post_with_csrf, db):
    contributor = client_as("contributor")
    for sym in ("P1.NS", "P2.NS", "P3.NS"):
        db.upsert_tracking_request("u1", sym, sym, "NSE", "EQUITY",
                                   "2026-12-23T10:00:00+00:00", False, None, None)
    _write_universe_raw(_make_universe())

    initial = contributor.get("/tracking-requests").text
    assert _nav_count_html(initial) == ' <span class="nowrap">(3<span class="sr-only"> pending</span>)</span>'
    assert _page_status_counts(initial) == [("Pending", 3)]

    hold = post_with_csrf(contributor, "/tracking-requests/bulk", {"action": "hold", "symbols": ["P1.NS"]})
    assert hold.status_code == 303
    after_hold = contributor.get(hold.headers["location"]).text
    assert _nav_count_html(after_hold) == ' <span class="nowrap">(2<span class="sr-only"> pending</span>)</span>'
    assert _page_status_counts(after_hold) == [("Pending", 2), ("On hold", 1)]
    assert contributor.get("/partials/tracking-pending").text == (
        ' <span class="nowrap">(2<span class="sr-only"> pending</span>)</span>'
    )

    reject = post_with_csrf(contributor, "/tracking-requests/bulk", {"action": "reject", "symbols": ["P2.NS"]})
    assert reject.status_code == 303
    after_reject = contributor.get(reject.headers["location"]).text
    assert _nav_count_html(after_reject) == ' <span class="nowrap">(1<span class="sr-only"> pending</span>)</span>'
    assert _page_status_counts(after_reject) == [("Pending", 1), ("On hold", 1), ("Rejected", 1)]
    assert contributor.get("/partials/tracking-pending").text == (
        ' <span class="nowrap">(1<span class="sr-only"> pending</span>)</span>'
    )

    enable = post_with_csrf(contributor, "/tracking-requests/bulk", {"action": "enable", "symbols": ["P3.NS"]})
    assert enable.status_code == 303
    after_enable = contributor.get(enable.headers["location"]).text
    assert _nav_count_html(after_enable) == ""
    assert _page_status_counts(after_enable) == [("On hold", 1), ("Rejected", 1), ("Enabled", 1)]
    assert contributor.get("/partials/tracking-pending").text == ""


def test_pending_partial_makes_no_delta_commit(client_as, db):
    db.upsert_tracking_request("u1", "NEW.NS", "New Corp", "NSE", "EQUITY",
                               "2026-12-23T10:00:00+00:00", False, None, None)
    db.upsert_tracking_request("u1", "WAIT.NS", "Wait Corp", "NSE", "EQUITY",
                               "2026-12-23T10:05:00+00:00", False, None, None)
    # Enable NEW.NS out-of-band so workspace_requests would commit a membership update to Delta.
    _write_universe_raw(_make_universe({"ticker": "NEW.NS", "enabled": True}))
    version_before = DeltaTable(str(db.tracking_path)).version()

    resp = client_as("reader").get("/partials/tracking-pending")
    assert resp.status_code == 200
    assert resp.text == ' <span class="nowrap">(1<span class="sr-only"> pending</span>)</span>'
    assert DeltaTable(str(db.tracking_path)).version() == version_before
    assert db.get_tracking_request("u1", "NEW.NS").configured is False


def test_pending_partial_and_page_handle_unavailable_universe_and_read_failure(client_as, db, monkeypatch, caplog):
    db.upsert_tracking_request("u1", "WAIT.NS", "Wait Corp", "NSE", "EQUITY",
                               "2026-12-23T10:05:00+00:00", False, None, None)
    reader = client_as("reader")

    # Missing universe.json (create_app seeds defaults on startup, so remove it explicitly).
    (store.root() / "universe.json").unlink()
    missing = reader.get("/partials/tracking-pending")
    assert missing.status_code == 200 and missing.text == ""
    assert missing.headers["cache-control"] == "private, no-store"
    missing_page = reader.get("/tracking-requests").text
    assert _nav_count_html(missing_page) == ""
    assert _page_status_counts(missing_page) is None

    # Corrupt / invalid universe.json.
    (store.root() / "universe.json").write_text("{broken", encoding="utf-8")
    invalid = reader.get("/partials/tracking-pending")
    assert invalid.status_code == 200 and invalid.text == ""
    assert invalid.headers["cache-control"] == "private, no-store"
    invalid_page = reader.get("/tracking-requests").text
    assert _nav_count_html(invalid_page) == ""
    assert _page_status_counts(invalid_page) is None

    # Read failure logs warning and returns empty 200 (never an HTMX error toast).
    _write_universe_raw(_make_universe())

    def boom():
        raise RuntimeError("delta unavailable")

    monkeypatch.setattr(db, "list_requested_symbols", boom)
    with caplog.at_level(logging.WARNING, logger="jobrunner.pages.tracking"):
        failed = reader.get("/partials/tracking-pending")
    assert failed.status_code == 200 and failed.text == ""
    assert failed.headers["cache-control"] == "private, no-store"
    assert any("Could not count pending tracking requests" in rec.getMessage() for rec in caplog.records)
