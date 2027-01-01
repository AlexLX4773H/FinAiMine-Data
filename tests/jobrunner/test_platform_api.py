"""Tests for the ported non-chat platform APIs, auth/state/CORS, and proxy login behavior."""

import ast
import asyncio
import base64
import dataclasses
import hashlib
import html
import json
import random
import re
import sqlite3
import threading
from collections import Counter
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import httpx
import pandas as pd
import pyarrow as pa
import pytest
from deltalake import write_deltalake
from fastapi.testclient import TestClient
from pydantic import BaseModel
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from config.markets import IN, US
from jobrunner import page_data, tokens
from jobrunner.config import Settings, load_settings
from jobrunner.db import Db
from jobrunner.main import create_app
from jobrunner.platform import funds, news, schemas, stock_rows
from jobrunner.platform.calc import cagr_pct, dated, excess_pts, iso_dates, num, pct, snippet, spark, window_return_pct
from jobrunner.platform.routes import today_ist
from jobrunner.platform.state_store import KEY_RE, MAX_VALUE_BYTES, StateStore, VersionConflict
from jobrunner.platform.universe import Universe, UniverseStock, load_universe, symbol_of
from jobrunner.platform.warehouse import TABLES, Warehouse
from tests.jobrunner.platform_factories import (
    FUNDAMENTALS_SCHEMA,
    MUTUAL_FUNDS_SCHEMA,
    NEWS_SCHEMA,
    PREDICTIONS_SCHEMA,
    SENTIMENT_AGG_SCHEMA,
    STOCK_FEATURES_SCHEMA,
    make_config_store,
    make_warehouse,
    write_table,
)

TEST_PASSWORD = "test-password-123"
LAN_ORIGIN = "http://192.168.1.50:5173"
ALT_ORIGIN = "https://ui.example.test"
TODAY = date(2026, 12, 9)
JSON_HDR = {"Content-Type": "application/json"}
CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')
A, B, C, D = (f"https://news.example/{x}" for x in "abcd")


def _state_url(key: str) -> str:
    return f"/api/me/state/{quote(key, safe='')}"


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode()


def _string_of_serialised_size(size: int, char: str = "a") -> str:
    n = (size - 2) // len(char.encode("utf-8"))
    value = char * n
    assert len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) == size
    return value


def _login_client(app, username="admin", password=TEST_PASSWORD) -> TestClient:
    c = TestClient(app)
    page = c.get("/login")
    token = CSRF_RE.search(page.text).group(1)
    r = c.post("/login", data={"username": username, "password": password, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 303
    return c


def _login_ui_client(app, username: str, password: str) -> TestClient:
    c = TestClient(app)
    page = c.get("/ui/login")
    token = CSRF_RE.search(page.text).group(1)
    r = c.post("/ui/login", data={"username": username, "password": password, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 303
    return c


@pytest.fixture
def wh_root(tmp_path) -> Path:
    root = tmp_path / "warehouse"
    make_warehouse(root)
    return root


@pytest.fixture
def config_root(tmp_path) -> Path:
    root = tmp_path / "config_store"
    make_config_store(root)
    return root


@pytest.fixture
def platform_settings(tmp_path) -> Settings:
    return Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="192.168.1.50",
        username="admin",
        return_origins=(LAN_ORIGIN, ALT_ORIGIN),
    )


@pytest.fixture
def platform_app(platform_settings, fake_queue, fake_scheduler, fake_sql, wh_root, config_root):
    database = Db(platform_settings.db_path)
    database.init()
    return create_app(
        platform_settings,
        queue=fake_queue,
        scheduler=fake_scheduler,
        db=database,
        sql_engine=fake_sql,
        warehouse=Warehouse(wh_root),
        config_store_path=config_root,
        start_background=False,
    )


@pytest.fixture
def anon_client(platform_app) -> TestClient:
    return TestClient(platform_app)


@pytest.fixture
def api_client(platform_app) -> TestClient:
    c = _login_client(platform_app)
    c.app.dependency_overrides[today_ist] = lambda: TODAY
    return c


# ---- self-containment & schemas --------------------------------------------------------


def test_platform_modules_have_no_chat_or_sibling_imports():
    forbidden = ("langchain", "langgraph", "ollama", "routes_chat", "chat_store", "chat_wire", "FinAiMine-AI")
    platform_dir = Path(__file__).resolve().parents[2] / "jobrunner" / "platform"
    for path in list(platform_dir.glob("*.py")) + [platform_dir.parent / "main.py"]:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        docstring_node = (
            tree.body[0].value
            if tree.body and isinstance(tree.body[0], ast.Expr) and isinstance(tree.body[0].value, ast.Constant)
            else None
        )
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    for token in forbidden:
                        assert token not in alias.name, f"{path.name} imports {alias.name!r}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                for token in forbidden:
                    assert token not in node.module, f"{path.name} imports from {node.module!r}"
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node is not docstring_node:
                for token in forbidden:
                    assert token not in node.value, f"{path.name} references {token!r}"


def test_every_contract_model_forbids_extra_fields():
    models = [
        obj
        for obj in vars(schemas).values()
        if isinstance(obj, type) and issubclass(obj, BaseModel) and obj.__module__ == schemas.__name__
    ]
    assert models
    assert all(m.model_config.get("extra") == "forbid" for m in models)


def test_app_state_exposes_shared_dependencies(platform_app):
    assert isinstance(platform_app.state.db, Db)
    assert isinstance(platform_app.state.settings, Settings)
    assert platform_app.state.users is not None
    assert isinstance(platform_app.state.warehouse, Warehouse)
    assert isinstance(platform_app.state.state_store, StateStore)


def test_delivery_spike_ratio_setting_validation():
    env = {"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 40}
    assert load_settings(env).delivery_spike_ratio == 1.5
    assert load_settings({**env, "DELIVERY_SPIKE_RATIO": "2.25"}).delivery_spike_ratio == 2.25
    for bad in ("0", "-1", "nan", "inf", "abc"):
        with pytest.raises(ValueError, match="DELIVERY_SPIKE_RATIO"):
            load_settings({**env, "DELIVERY_SPIKE_RATIO": bad})


# ---- auth, session, tokens, no-store, CORS ---------------------------------------------


PLATFORM_GETS = [
    "/api/me",
    "/api/me/state/prefs",
    "/api/market/overview",
    "/api/search?q=rel",
    "/api/stocks",
    "/api/stocks/RELIANCE",
    "/api/stocks/RELIANCE/history",
    "/api/index/nifty50/history",
    "/api/news",
    "/api/funds",
    "/api/funds/120716",
    "/api/funds/120716/nav",
]


@pytest.mark.parametrize("path", PLATFORM_GETS)
def test_every_platform_get_requires_local_session(anon_client, path):
    r = anon_client.get(path)
    assert r.status_code == 401
    assert r.json() == {"detail": "login required"}
    if path.startswith(("/api/me", "/api/market", "/api/stocks")):
        assert r.headers.get("cache-control") == "private, no-store"


def test_put_state_requires_local_session_before_write_checks(anon_client):
    r = anon_client.put(
        _state_url("prefs"),
        content=b"plain",
        headers={"Content-Type": "text/plain", "Origin": "http://evil.example"},
    )
    assert r.status_code == 401
    assert r.json() == {"detail": "login required"}
    assert r.headers.get("cache-control") == "private, no-store"


def test_api_tokens_are_rejected_on_platform_routes(anon_client, platform_app):
    raw = tokens.create(platform_app.state.db, "external-bot", "reader")
    headers = {"Authorization": f"Bearer {raw}"}
    for path in ("/api/me", "/api/market/overview", "/api/stocks", "/api/funds", "/api/news", "/api/search"):
        r = anon_client.get(path, headers=headers)
        assert r.status_code == 401, path
    r = anon_client.put(_state_url("prefs"), json={"value": [1], "version": 0}, headers=headers)
    assert r.status_code == 401


def test_me_returns_local_user_and_role_with_no_store(platform_app):
    alice_rec = platform_app.state.users.create("alice", "reader", "alice-password-1")
    alice = _login_client(platform_app, "alice", "alice-password-1")
    r = alice.get("/api/me")
    assert r.status_code == 200
    assert r.json() == {"username": "alice", "role": "reader", "predictions": True, "workspace_url": "/", "account_id": alice_rec.account_id, "us_access": False}
    assert r.headers.get("cache-control") == "private, no-store"

    admin = _login_client(platform_app)
    assert admin.get("/api/me").json() == {"username": "admin", "role": "admin", "predictions": True, "workspace_url": "/", "account_id": "env-admin", "us_access": True}

    val_rec = platform_app.state.users.create("val", "viewer", "val-password-123")
    val = _login_ui_client(platform_app, "val", "val-password-123")
    ui_headers = {"X-FinAiMine-Session-Scope": "ui"}
    me_v = val.get("/api/me", headers=ui_headers)
    assert me_v.status_code == 200
    assert me_v.json() == {"username": "val", "role": "viewer", "predictions": False, "workspace_url": None, "account_id": val_rec.account_id, "us_access": False}
    assert me_v.headers.get("cache-control") == "private, no-store"
    assert val.get("/ui/whoami").json() == {"user": "val", "role": "viewer", "predictions": False, "us_access": False}


FORBIDDEN_PREDICTION_TOKENS = ("predicted_return_pct", "implied_close", "beats_baseline", "gold_predictions")


def _assert_viewer_no_predictions(client, ui_headers):
    for path in ("/api/market/overview", "/api/stocks", "/api/stocks/RELIANCE"):
        r = client.get(path, headers=ui_headers)
        assert r.status_code == 200, path
        assert r.headers.get("cache-control") == "private, no-store", path
        for token in FORBIDDEN_PREDICTION_TOKENS:
            assert token not in r.text, f"{token!r} leaked in {path}: {r.text}"
        body = r.json()
        assert "gold_predictions" not in body["source"], path
        if path == "/api/stocks":
            assert all(row["model"] is None for row in body["stocks"])
        elif path == "/api/market/overview":
            assert body["model"] is None, path
            for group in body["movers"].values():
                assert all(row["model"] is None for row in group)
        else:
            assert body["model"] is None, path


def _assert_reader_has_predictions(client):
    overview = client.get("/api/market/overview")
    assert overview.status_code == 200
    assert overview.headers.get("cache-control") == "private, no-store"
    ob = overview.json()
    assert "gold_predictions" in ob["source"] and ob["model"] is not None
    assert ob["model"]["rows_total"] == 2
    assert any(row["model"] is not None for row in ob["movers"]["gainers"])

    stocks = client.get("/api/stocks")
    assert stocks.status_code == 200
    assert stocks.headers.get("cache-control") == "private, no-store"
    sb = stocks.json()
    assert "gold_predictions" in sb["source"]
    assert next(row for row in sb["stocks"] if row["symbol"] == "RELIANCE")["model"] is not None

    detail = client.get("/api/stocks/RELIANCE")
    assert detail.status_code == 200
    assert detail.headers.get("cache-control") == "private, no-store"
    db_body = detail.json()
    assert "gold_predictions" in db_body["source"] and db_body["model"] is not None


def test_viewer_predictions_stripped_without_mutating_memoised_rows(platform_app):
    platform_app.state.users.create("val", "viewer", "val-password-123")
    platform_app.state.users.create("alice", "reader", "alice-password-1")
    viewer = _login_ui_client(platform_app, "val", "val-password-123")
    reader = _login_client(platform_app, "alice", "alice-password-1")
    ui_headers = {"X-FinAiMine-Session-Scope": "ui"}

    # Viewer first, then reader: memoised rows must remain intact for reader.
    _assert_viewer_no_predictions(viewer, ui_headers)
    _assert_reader_has_predictions(reader)
    # Reader first (now cached), then viewer again: viewer must still receive stripped copies.
    _assert_reader_has_predictions(reader)
    _assert_viewer_no_predictions(viewer, ui_headers)


def test_viewer_predictions_setting_true_allows_viewer(
    platform_settings, fake_queue, fake_scheduler, fake_sql, wh_root, config_root
):
    enabled_settings = dataclasses.replace(platform_settings, viewer_predictions=True)
    database = Db(enabled_settings.db_path)
    database.init()
    app = create_app(
        enabled_settings,
        queue=fake_queue,
        scheduler=fake_scheduler,
        db=database,
        sql_engine=fake_sql,
        warehouse=Warehouse(wh_root),
        config_store_path=config_root,
        start_background=False,
    )
    val_rec = app.state.users.create("val", "viewer", "val-password-123")
    viewer = _login_ui_client(app, "val", "val-password-123")
    ui_headers = {"X-FinAiMine-Session-Scope": "ui"}
    assert viewer.get("/ui/whoami").json() == {"user": "val", "role": "viewer", "predictions": True, "us_access": False}
    assert viewer.get("/api/me", headers=ui_headers).json() == {"username": "val", "role": "viewer", "predictions": True, "workspace_url": None, "account_id": val_rec.account_id, "us_access": False}
    overview = viewer.get("/api/market/overview", headers=ui_headers).json()
    assert "gold_predictions" in overview["source"] and overview["model"] is not None
    detail = viewer.get("/api/stocks/RELIANCE", headers=ui_headers).json()
    assert "gold_predictions" in detail["source"] and detail["model"] is not None


def test_cors_and_lan_return_origin_on_login_and_api(anon_client, api_client):
    preflight = anon_client.options(
        "/api/me/state/watchlist",
        headers={
            "Origin": LAN_ORIGIN,
            "Access-Control-Request-Method": "PUT",
            "Access-Control-Request-Headers": "content-type",
        },
    )
    assert preflight.status_code == 200
    assert preflight.headers["access-control-allow-origin"] == LAN_ORIGIN
    assert preflight.headers["access-control-allow-credentials"] == "true"

    # Tracking custom header must also pass preflight for cross-origin LAN requests.
    tracking_preflight = anon_client.options(
        "/api/tracking/requests",
        headers={
            "Origin": LAN_ORIGIN,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type, x-requested-with",
        },
    )
    assert tracking_preflight.status_code == 200
    assert "x-requested-with" in tracking_preflight.headers["access-control-allow-headers"].lower()

    unauth = anon_client.get("/api/me", headers={"Origin": LAN_ORIGIN})
    assert unauth.status_code == 401
    assert unauth.headers["access-control-allow-origin"] == LAN_ORIGIN
    assert unauth.headers["access-control-allow-credentials"] == "true"

    foreign = api_client.get("/api/me", headers={"Origin": "http://evil.example"})
    assert foreign.status_code == 200
    assert "access-control-allow-origin" not in foreign.headers

    target = f"{LAN_ORIGIN}/markets?tab=overview"
    page = anon_client.get("/login", params={"next": target})
    assert f"form-action 'self' {LAN_ORIGIN} {ALT_ORIGIN}" in page.headers["Content-Security-Policy"]
    token = CSRF_RE.search(page.text).group(1)
    hidden = html.unescape(re.search(r'name="next" value="([^"]*)"', page.text).group(1))
    assert hidden == target
    post = anon_client.post(
        "/login",
        data={"username": "admin", "password": TEST_PASSWORD, "csrf_token": token, "next": hidden},
        follow_redirects=False,
    )
    assert post.status_code == 303
    assert post.headers["location"] == target


def test_proxy_headers_preserve_scheme_and_scope_login_rate_limit(platform_app):
    proxied = ProxyHeadersMiddleware(platform_app, trusted_hosts=["127.0.0.1"])

    async def run():
        transport = httpx.ASGITransport(app=proxied, client=("127.0.0.1", 12345))
        async with httpx.AsyncClient(transport=transport, base_url="http://192.168.1.50:5173") as c:
            # Trailing-slash redirect honors X-Forwarded-Proto: https.
            redir = await c.get(
                "/api/stocks/",
                headers={"X-Forwarded-Proto": "https", "X-Forwarded-For": "192.168.1.20"},
                follow_redirects=False,
            )
            assert redir.status_code == 307
            assert redir.headers["location"] == "https://192.168.1.50:5173/api/stocks"

            # Rate limiting tracks the forwarded client IP, not the proxy loopback IP.
            # Forward the Secure cookie explicitly because httpx will not resend it over http://.
            page = await c.get("/login", headers={"X-Forwarded-Proto": "https", "X-Forwarded-For": "192.168.1.20"})
            csrf = CSRF_RE.search(page.text).group(1)
            cookie_hdr = page.headers["set-cookie"].split(";", 1)[0]
            assert "; secure" in page.headers["set-cookie"].lower()
            for _ in range(5):
                bad = await c.post(
                    "/login",
                    data={"username": "admin", "password": "wrong-password-1", "csrf_token": csrf},
                    headers={"X-Forwarded-Proto": "https", "X-Forwarded-For": "192.168.1.20", "Cookie": cookie_hdr},
                    follow_redirects=False,
                )
                assert bad.status_code == 401
            blocked = await c.post(
                "/login",
                data={"username": "admin", "password": "wrong-password-1", "csrf_token": csrf},
                headers={"X-Forwarded-Proto": "https", "X-Forwarded-For": "192.168.1.20", "Cookie": cookie_hdr},
                follow_redirects=False,
            )
            assert blocked.status_code == 429

            other = await c.post(
                "/login",
                data={"username": "admin", "password": TEST_PASSWORD, "csrf_token": csrf},
                headers={"X-Forwarded-Proto": "https", "X-Forwarded-For": "192.168.1.21", "Cookie": cookie_hdr},
                follow_redirects=False,
            )
            assert other.status_code == 303
            assert other.headers["location"] == "/"

    asyncio.run(run())


# ---- saved UI state (/api/me/state/{key}) ----------------------------------------------


def test_state_store_persists_across_app_restart(platform_settings, fake_queue, fake_scheduler, fake_sql, wh_root, config_root):
    def make():
        db = Db(platform_settings.db_path)
        db.init()
        return create_app(
            platform_settings,
            queue=fake_queue,
            scheduler=fake_scheduler,
            db=db,
            sql_engine=fake_sql,
            warehouse=Warehouse(wh_root),
            config_store_path=config_root,
            start_background=False,
        )

    c1 = _login_client(make())
    put = c1.put(
        _state_url("watchlist"),
        json={"value": ["RELIANCE"], "version": 0},
        headers={"Origin": LAN_ORIGIN, "X-FinAiMine-Session-Scope": "workspace"},
    )
    assert put.status_code == 200 and put.json() == {"key": "watchlist", "version": 1}
    assert put.headers["cache-control"] == "private, no-store"

    # Fresh app instance pointing at the same state_dir reads persisted state.
    c2 = _login_client(make())
    got = c2.get(_state_url("watchlist"))
    assert got.status_code == 200
    assert got.json() == {"key": "watchlist", "value": ["RELIANCE"], "version": 1}
    assert got.headers["cache-control"] == "private, no-store"


def test_state_concurrent_first_puts_and_conflicts(tmp_path):
    state_path = tmp_path / "nested" / "user_state.db"
    threads = 8
    stores = [StateStore(state_path) for _ in range(threads)]
    barrier = threading.Barrier(threads)
    outcomes: list[object] = [None] * threads

    def worker(i: int) -> None:
        barrier.wait()
        try:
            outcomes[i] = stores[i].put("alice", "watchlist", [f"T{i}"], 0)
        except VersionConflict as conflict:
            outcomes[i] = conflict

    workers = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    for t in workers:
        t.start()
    for t in workers:
        t.join()

    wins = [o for o in outcomes if o == 1]
    conflicts = [o for o in outcomes if isinstance(o, VersionConflict)]
    assert len(wins) == 1 and len(conflicts) == threads - 1


def test_state_contract_edge_cases(api_client, platform_app):
    assert api_client.get(_state_url("prefs")).json() == {"key": "prefs", "value": None, "version": 0}
    assert api_client.put(_state_url("prefs"), json={"value": None, "version": 0}).json() == {"key": "prefs", "version": 1}
    assert api_client.get(_state_url("prefs")).json() == {"key": "prefs", "value": None, "version": 1}

    for key in ("drawings:M&M", "drawings:BAJAJ-AUTO"):
        assert api_client.put(_state_url(key), json={"value": {"lines": [1]}, "version": 0}).status_code == 200
        assert api_client.get(_state_url(key)).json() == {"key": key, "value": {"lines": [1]}, "version": 1}

    stale = api_client.put(_state_url("prefs"), json={"value": [1], "version": 0})
    assert stale.status_code == 409
    assert stale.json() == {"key": "prefs", "value": None, "version": 1}

    # User isolation
    platform_app.state.users.create("bob", "reader", "bob-password-12")
    bob = _login_client(platform_app, "bob", "bob-password-12")
    assert bob.get(_state_url("prefs")).json() == {"key": "prefs", "value": None, "version": 0}

    # Bad keys
    for bad in ("drawings:../x", "drawings:a/b", "nope", "drawings:", "drawings:" + "A" * 21):
        assert not KEY_RE.fullmatch(bad)
        assert api_client.get(_state_url(bad)).status_code == 400
        assert api_client.put(_state_url(bad), json={"value": [], "version": 0}).status_code == 400

    # Size limit in UTF-8 bytes
    assert api_client.put(_state_url("layouts"), json={"value": _string_of_serialised_size(MAX_VALUE_BYTES, "é"), "version": 0}).status_code == 200
    over = api_client.put(_state_url("formulas"), json={"value": _string_of_serialised_size(MAX_VALUE_BYTES + 1), "version": 0})
    assert over.status_code == 413 and over.json() == {"detail": "Saved state is too large."}
    assert api_client.put(_state_url("watchlist"), content=b"{" + b" " * (512 * 1024 + 1), headers=JSON_HDR).status_code == 413

    # Content-Type & Origin guards
    for ct in ("text/plain", "application/x-www-form-urlencoded", "text/json"):
        assert api_client.put(_state_url("watchlist"), content=b'{"value":1,"version":0}', headers={"Content-Type": ct}).status_code == 415
    assert api_client.put(_state_url("watchlist"), json={"value": 1, "version": 0}, headers={"Origin": "http://evil.example"}).status_code == 403
    assert api_client.put(_state_url("watchlist"), json={"value": 1, "version": 0}, headers={"Origin": "null"}).status_code == 403
    assert api_client.put(_state_url("watchlist"), json={"value": 1, "version": 0}, headers={"Origin": "http://testserver"}).status_code == 200

    # Version validation & depth limit
    for bad_ver in (-1, "1", 1.5, True, None):
        assert api_client.put(_state_url("watchlist"), json={"value": [1], "version": bad_ver}).status_code == 422
    assert api_client.put(_state_url("watchlist"), content=b'{"value": NaN, "version": 0}', headers=JSON_HDR).status_code == 422
    assert api_client.put(_state_url("watchlist"), content=b'{"value":' + b"[" * 100_000 + b"]" * 100_000 + b',"version":0}', headers=JSON_HDR).status_code == 422

    # Stored deep row survives GET without re-serialising
    with sqlite3.connect(platform_app.state.settings.user_state_db_path) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO user_state (username, key, value_json, version, updated_at) VALUES (?, ?, ?, ?, ?)",
            ("admin", "formulas", "[" * 200 + "]" * 200, 3, "2026-12-11T00:00:00+00:00"),
        )
        conn.commit()
    deep = api_client.get(_state_url("formulas"))
    assert deep.status_code == 200 and deep.json()["version"] == 3


# ---- market overview, stocks, history, index -------------------------------------------


def test_market_membership(api_client, wh_root):
    write_deltalake(str(wh_root / TABLES["operations_stocks"]), pa.table({
        "ticker": ["RELIANCE.NS", "TCS.NS", "INFY.NS"], "indexes": [["nifty50"], [], None],
    }))
    rows = api_client.get("/api/market/overview").json()["map"]
    assert {row["symbol"]: row["maps"] for row in rows} == {
        "RELIANCE": ["nifty50"], "TCS": [], "INFY": None, "HDFCBANK": None,
    }


def test_market_overview_contract(api_client):
    body = api_client.get("/api/market/overview").json()
    assert set(body) == {"as_of", "source", "nifty", "indexes", "breadth", "movers", "map", "sentiment", "model"}
    assert body["as_of"] == "2026-12-09"
    assert body["source"] == stock_rows.STOCK_SOURCE
    assert all(row["maps"] is None for row in body["map"])
    assert body["breadth"] == {"up": 1, "down": 0, "unchanged": 1, "missing": 2, "delivery_spikes": 1}
    assert body["nifty"]["close"] == 20100.0
    assert body["nifty"]["change"] == 100.0
    assert body["nifty"]["change_pct"] == 0.5
    assert body["indexes"] == [{"id": "nifty50", "name": "Nifty 50", **body["nifty"]}]
    assert [r["symbol"] for r in body["movers"]["gainers"]] == ["RELIANCE"]
    assert body["movers"]["losers"] == []
    assert [r["symbol"] for r in body["movers"]["delivery_spikes"]] == ["RELIANCE"]
    assert [r["symbol"] for r in body["movers"]["most_news"]] == ["RELIANCE", "TCS"]
    assert len(body["sentiment"]["daily_14"]) == 14
    assert body["sentiment"]["last_session"] == {"bullish": 3, "bearish": 1, "neutral": 1}
    assert body["model"]["rows_total"] == 2 and body["model"]["rows_beating"] == 2
    assert body["model"]["top_up"][0]["symbol"] == "RELIANCE"
    assert body["model"]["top_down"][0]["symbol"] == "TCS"


def test_stocks_list_detail_and_history_contract(api_client, platform_settings, wh_root, config_root):
    listed = api_client.get("/api/stocks").json()
    assert listed["as_of"] == "2026-12-09"
    assert [s["symbol"] for s in listed["stocks"]] == ["HDFCBANK", "INFY", "RELIANCE", "TCS"]
    assert len(listed["nifty_spark_30"]) == 30

    by_sym = {s["symbol"]: s for s in listed["stocks"]}
    rel = by_sym["RELIANCE"]
    assert rel["close"] == 2936.25
    assert rel["ret_1d_pct"] == 1.25
    assert rel["ret_1m_pct"] == 46.8125
    assert rel["excess_1d_pts"] == 0.75
    assert rel["delivery_spike"] is True
    assert rel["delivery_avg_20_pct"] == 37.5
    assert rel["pe"] == 24.1 and rel["market_cap"] == 1.98e13
    assert rel["above_sma_200"] is True

    # Missing last close stays null, never previous close.
    infy = by_sym["INFY"]
    assert infy["close"] is None and infy["date"] is None and infy["spark_30"][-1] is None
    assert by_sym["HDFCBANK"]["close"] is None and by_sym["HDFCBANK"]["spark_30"] == [None] * 30

    # Detail
    detail = api_client.get("/api/stocks/reliance").json()
    assert detail["symbol"] == "RELIANCE"
    assert detail["quote"]["prev_close"] == 2900.0
    assert detail["model"]["beats_baseline"] is True
    assert detail["fundamentals"]["period"] == "FY2026"
    assert len(detail["sentiment_daily"]) == 7

    # Shareholding and financial-performance routes (empty arrays when tables absent, 404 for unknown)
    sh = api_client.get("/api/stocks/RELIANCE/shareholding")
    assert sh.status_code == 200 and sh.json()["quarters"] == []
    assert api_client.get("/api/stocks/XYZ/shareholding").status_code == 404
    fp = api_client.get("/api/stocks/RELIANCE/financial-performance")
    assert fp.status_code == 200 and fp.json()["quarters"] == [] and fp.json()["years"] == []
    assert api_client.get("/api/stocks/XYZ/financial-performance").status_code == 404

    # Calculator search route is registered before /api/funds/{code}
    calc_search = api_client.get("/api/funds/calculator/search", params={"q": "nifty"})
    assert calc_search.status_code == 200 and "schemes" in calc_search.json()

    # 404s for unknown, disabled, and Nifty index
    for sym in ("XYZ", "WIPRO", "%5ENSEI"):
        r = api_client.get(f"/api/stocks/{sym}")
        assert r.status_code == 404
        assert r.json()["detail"].startswith("FinAiMine doesn't track")

    # History
    hist = api_client.get("/api/stocks/RELIANCE/history", params={"from": "2026-12-08", "to": "2026-12-09"}).json()
    assert [b["date"] for b in hist["bars"]] == ["2026-12-08", "2026-12-09"]
    assert hist["bars"][-1]["delivery_spike"] is True
    assert api_client.get("/api/stocks/RELIANCE/history", params={"from": "bad"}).status_code == 422

    nifty = api_client.get("/api/index/nifty50/history", params={"from": "2026-12-08", "to": "2026-12-09"}).json()
    assert nifty["bars"] == [{"date": "2026-12-08", "close": 20000.0}, {"date": "2026-12-09", "close": 20100.0}]

    # delivery_spike_ratio setting overrides threshold
    wh = Warehouse(wh_root)
    uni = load_universe(config_root, wh)
    lowered = dataclasses.replace(platform_settings, delivery_spike_ratio=1.1)
    assert next(r for r in stock_rows.build_stocks_response(wh, uni, lowered).stocks if r.symbol == "TCS").delivery_spike is True


def test_funds_contract(api_client):
    body = api_client.get("/api/funds").json()
    assert body["as_of"] == "2026-12-08"
    assert body["source"] == funds.FUNDS_SOURCE
    assert [f["code"] for f in body["funds"]] == ["119551", "120716"]

    uti = next(f for f in body["funds"] if f["code"] == "120716")
    assert uti["nav"] == 133.1
    assert uti["cagr_3y_pct"] == pytest.approx(10.0, abs=1e-3)

    short = next(f for f in body["funds"] if f["code"] == "119551")
    assert short["cagr_3y_pct"] is None and short["ret_1y_pct"] is None

    detail = api_client.get("/api/funds/120716").json()
    assert detail["history_start"] == "2021-12-10"
    assert detail["returns"]["cagr_5y_pct"] is None
    assert detail["returns"]["since_start_pct"] == pytest.approx(33.1)

    nav = api_client.get("/api/funds/120716/nav", params={"from": "2023-12-07", "to": "2023-12-11"}).json()
    assert nav["points"] == [
        {"date": "2023-12-07", "nav": 100.0},
        {"date": "2023-12-08", "nav": 100.0},
        {"date": "2023-12-11", "nav": 133.1},
    ]
    assert api_client.get("/api/funds/100000").status_code == 404
    assert api_client.get("/api/funds/999999/nav").json() == {"detail": "FinAiMine doesn't track 999999."}


def test_news_contract_and_cursor_paging(api_client):
    first = api_client.get("/api/news", params={"limit": 2}).json()
    assert first["as_of"] == "2026-12-09"
    assert first["source"] == news.NEWS_SOURCE
    assert len(first["items"]) == 2 and first["next_cursor"] is not None
    assert first["items"][0]["id"] == hashlib.sha1(A.encode()).hexdigest()
    assert first["items"][0]["symbols"] == ["RELIANCE", "TCS"]
    assert "<" not in first["items"][0]["snippet"] and first["items"][0]["snippet"].endswith("…")
    assert first["summary"]["total"] == 4
    assert first["summary"]["bullish"] == 1
    assert len(first["summary"]["daily_14"]) == 14

    second = api_client.get("/api/news", params={"limit": 2, "cursor": first["next_cursor"]}).json()
    assert len(second["items"]) == 2 and second["next_cursor"] is None
    assert second["items"][1]["sentiment_label"] is None  # "Mixed"

    assert api_client.get("/api/news", params={"symbols": "TCS", "sentiment": "bullish"}).json()["summary"]["total"] == 1
    assert api_client.get("/api/news", params={"cursor": "bad!!!"}).status_code == 400
    assert api_client.get("/api/news", params={"cursor": _b64('["0001-01-01T00:00:00+05:30","id"]')}).status_code == 400
    assert api_client.get("/api/news", params={"limit": 101}).status_code == 422
    assert api_client.get("/api/news", params={"sentiment": "mixed"}).status_code == 422


def test_search_contract(api_client):
    assert api_client.get("/api/search").json() == {"results": []}
    assert api_client.get("/api/search", params={"q": "   "}).json() == {"results": []}
    assert api_client.get("/api/search", params={"q": "a" * 101}).status_code == 422
    assert api_client.get("/api/search", params={"q": "rel"}).json()["results"] == [
        {"kind": "stock", "id": "RELIANCE", "name": "Reliance Industries", "last": 2936.25, "ret_1d_pct": 1.25}
    ]
    nifty = api_client.get("/api/search", params={"q": "nifty"}).json()["results"]
    assert [(r["kind"], r["id"], r["name"]) for r in nifty] == [
        ("index", "nifty50", "NIFTY 50"),
        ("index", "niftybank", "Bank Nifty"),
        ("fund", "120716", nifty[2]["name"]),
    ]
    assert nifty[1]["last"] is None and nifty[1]["ret_1d_pct"] is None
    assert api_client.get("/api/search", params={"q": "wipro"}).json() == {"results": []}


def test_warehouse_caching_and_fallback(wh_root, tmp_path):
    class Clock:
        now = 100.0

        def __call__(self):
            return self.now

    clock = Clock()
    wh = Warehouse(wh_root, recheck_s=60.0, clock=clock)
    first = wh.table("gold_stock_features")
    rows = len(first)
    first.loc[first.index[0], "close"] = -999.0
    assert wh.table("gold_stock_features").loc[0, "close"] != -999.0

    extra = first[first["ticker"] == "RELIANCE.NS"].iloc[[-1]].copy()
    extra["date"] = "2026-12-10"
    write_deltalake(str(wh_root / TABLES["gold_stock_features"]), pa.Table.from_pandas(extra, schema=STOCK_FEATURES_SCHEMA, preserve_index=False), mode="append")
    assert len(wh.table("gold_stock_features")) == rows
    clock.now += 61.0
    assert len(wh.table("gold_stock_features")) == rows + 1

    empty_cfg = tmp_path / "empty_cfg"
    empty_cfg.mkdir()
    uni = load_universe(empty_cfg, wh)
    assert [s.symbol for s in uni.stocks] == ["INFY", "RELIANCE", "TCS", "WIPRO"]
    assert Warehouse(tmp_path / "missing").table("gold_stock_features").empty


def test_calc_and_iso_dates_on_current_pandas():
    assert num(float("nan")) is None and num(float("inf")) is None and num(pd.NA) is None
    assert pct(0.0125) == pytest.approx(1.25)
    assert excess_pts(5.5, 2.0) == pytest.approx(3.5)
    assert symbol_of("M&M.NS") == "M&M"
    assert snippet("<b>Hello</b> &amp; world") == "Hello & world"
    frame = pd.DataFrame({"date": ["2026-12-09", "2026-12-08 00:00:00", "2026-12-07T00:00:00", "garbage", None]})
    out = iso_dates(frame)["date"].tolist()
    assert out[:3] == ["2026-12-09", "2026-12-08", "2026-12-07"]
    assert pd.isna(out[3]) and pd.isna(out[4])
    s = pd.Series([100.0, 110.0, 121.0], index=[date(2023, 1, 1), date(2025, 1, 1), date(2026, 1, 1)])
    assert cagr_pct(s, 3) == pytest.approx((1.21 ** (1 / 3) - 1) * 100)
    assert window_return_pct(s, days=1) == pytest.approx(10.0)
    assert len(spark(s)) == 3
    assert list(dated(pd.DataFrame({"date": ["2026-01-02", "2026-01-01"], "v": [2.0, 1.0]}), "v").values) == [1.0, 2.0]


def test_empty_warehouse_and_symbols_with_ampersand(tmp_path, platform_settings, fake_queue, fake_scheduler, fake_sql):
    wh_empty = tmp_path / "wh_empty"
    cfg_dir = tmp_path / "cfg_special"
    cfg_dir.mkdir()
    write_table(
        wh_empty,
        "gold_stock_features",
        [
            {"ticker": "^NSEI", "date": "2026-12-08", "close": 100.0},
            {"ticker": "^NSEI", "date": "2026-12-09", "close": 101.0},
            {"ticker": "M&M.NS", "date": "2026-12-08", "close": 50.0},
            {"ticker": "M&M.NS", "date": "2026-12-09", "close": 51.0},
        ],
        STOCK_FEATURES_SCHEMA,
        ["ticker"],
    )
    (cfg_dir / "universe.json").write_text(
        json.dumps({"stocks": [{"ticker": "M&M.NS", "enabled": True, "name": "Mahindra & Mahindra"}]}),
        encoding="utf-8",
    )
    db = Db(platform_settings.db_path)
    db.init()
    app = create_app(
        platform_settings,
        queue=fake_queue,
        scheduler=fake_scheduler,
        db=db,
        sql_engine=fake_sql,
        warehouse=Warehouse(wh_empty),
        config_store_path=cfg_dir,
        start_background=False,
    )
    c = _login_client(app)
    assert c.get("/api/stocks/M%26M").json()["ticker"] == "M&M.NS"
    assert c.get("/api/market/overview").json()["breadth"] == {
        "up": 1, "down": 0, "unchanged": 0, "missing": 0, "delivery_spikes": 0
    }
    assert c.get("/api/funds").json()["funds"] == []
    assert c.get("/api/news").json()["summary"]["total"] == 0


# Eager reference from before pagination moved to the compact index.
def _reference_articles(frame: pd.DataFrame, symbol_of: dict[str, str]) -> tuple[news.Article, ...]:
    """Every tracked article, one per URL, from a copy of ``silver_news``. Built once per table version."""
    if frame.empty or any(col not in frame.columns for col in news._columns(IN)):
        return ()
    tracked = frame["ticker"].isin(symbol_of)
    has_url = frame["url"].map(lambda u: isinstance(u, str) and bool(u.strip())).fillna(False).astype(bool)
    frame = frame[tracked & has_url]
    if frame.empty:
        return ()
    parsed = pd.to_datetime(frame["published_at_ist"], utc=True, errors="coerce", format="ISO8601")
    sane = parsed.between(news._EARLIEST, news._LATEST, inclusive="left").fillna(False).astype(bool)  # NaT is not between
    frame = frame[sane].assign(when=parsed[sane].dt.tz_convert(IN.tz).dt.floor("s"))
    frame = frame.sort_values("ticker", kind="stable")

    symbols: dict[str, set[str]] = {}
    for url, ticker in zip(frame["url"], frame["ticker"]):
        symbols.setdefault(url, set()).add(symbol_of[ticker])
    first = frame.drop_duplicates("url")  # an article's fields come from its first row by ticker
    return tuple(
        news._article(r.url, r.when, r.source, r.headline, r.content, r.sentiment_label, r.sentiment_compound,
                 tuple(sorted(symbols[r.url])))
        for r in first[list(news._FIELDS)].itertuples(index=False)
    )


def _reference_key(article):
    return -article.when.value, article.id


def _reference_counts(counts):
    return {label: counts[label] for label in news.LABELS}


def _reference_daily(articles, end):
    days = [end - timedelta(days=n) for n in range(13, -1, -1)]
    return [schemas.DayCounts(date=d.isoformat(), **_reference_counts(Counter(a.label for a in articles if a.day == d)))
            for d in days]


def _reference_news(articles, *, symbols, sentiment, source, start, end, cursor, limit, today):
    sentiment, source = sentiment or None, source or None  # an empty param means no filter
    after = news.decode_cursor(cursor) if cursor else None  # an empty cursor is the first page
    newest = max((a.day for a in articles), default=None)

    to = end if end is not None else today
    frm = start if start is not None else to - timedelta(days=news.DEFAULT_WINDOW_DAYS - 1)
    wanted = {s.strip().upper() for s in symbols if s.strip()}

    # Two shared filters, then the two summary exceptions peel one filter each.
    scoped = [
        a
        for a in articles
        if (not wanted or wanted.intersection(a.symbols)) and (sentiment is None or a.label == sentiment)
    ]
    in_window = [a for a in scoped if frm <= a.day <= to]
    filtered = [a for a in in_window if source is None or a.source == source]
    filtered.sort(key=_reference_key)

    daily_basis = [a for a in scoped if source is None or a.source == source]
    covered = Counter(symbol for a in filtered for symbol in a.symbols)
    ranked = sorted(covered.items(), key=lambda kv: (-kv[1], kv[0]))[:news.MOST_COVERED_LIMIT]
    labels = Counter(a.label for a in filtered)

    remaining = filtered if after is None else [a for a in filtered if _reference_key(a) > after]
    page = remaining[:limit]

    return news.NewsResponse(
        as_of=None if newest is None else newest.isoformat(),
        source=news.NEWS_SOURCE,
        items=[news._item(a) for a in page],
        next_cursor=news.encode_cursor(page[-1]) if len(remaining) > limit else None,
        summary=news.NewsSummary(
            total=len(filtered),
            **_reference_counts(labels),
            daily_14=_reference_daily(daily_basis, to),
            most_covered=[news.CoveredSymbol(symbol=symbol, count=count) for symbol, count in ranked],
            sources=sorted({a.source for a in in_window if a.source}),
        ),
    )


def test_news_random_page_walks(tmp_path, monkeypatch):
    rng = random.Random(47)
    uni = Universe([UniverseStock(t, t, t) for t in "ABC"], [])
    rows = [dict(ticker=rng.choice("ABCD"), url=rng.choice([None, " ", *map(str, range(80))]),
                 published_at_ist=rng.choice(["2026-12-10", "2026-12-11T20:01:03.123Z", "2026-12-12",
                                              "bad", "1969-01-01", "2250-01-01", None]),
                 source=rng.choice(["one", "two", None]), sentiment_label=rng.choice([" bullish ", "neutral", None]),
                 headline=rng.choice([None, f"H &amp; {i}"]), content=rng.choice([None, str(i)]),
                 sentiment_compound=rng.choice([None, rng.random()])) for i in range(700)]
    path = str(tmp_path / TABLES["silver_news"])
    write_deltalake(path, pa.Table.from_pylist(rows), partition_by=["ticker"])  # as the ETL writes it
    wh = Warehouse(tmp_path)
    articles = _reference_articles(wh.table("silver_news"), {t: t for t in "ABC"})
    prepared = Warehouse(tmp_path)
    monkeypatch.setattr(news, "TEXT_BYTES", 250)
    index = news.load_articles(prepared, uni, prepare=True)
    assert 0 < len(index.recent) <= 250
    assert min(index.facts["offset"]) < 0 <= max(index.facts["offset"])
    reads = []
    original = Warehouse.rows

    def observe(self, key, columns, filters):
        if "content" in columns or "headline" in columns:
            reads.append(filters)
        return original(self, key, columns, filters)

    monkeypatch.setattr(Warehouse, "rows", observe)
    pages = 0
    for i in range(40):
        params = dict(symbols=rng.choice([[], [" a "], ["A", "B"]]), sentiment=rng.choice([None, "bullish"]),
                      source=rng.choice([None, "one", "two"]), start=rng.choice([None, date(2026, 12, 12)]),
                      end=None, today=date(2026, 12, 13), cursor=None, limit=rng.randint(1, 6))
        while True:
            reads.clear()
            expected = _reference_news(articles, **params)
            assert news.query_news(wh, uni, **params) == expected
            assert news.query_news(prepared, uni, **params).model_dump_json() == expected.model_dump_json()
            tickers = sorted({s for a in expected.items for s in a.symbols})  # only their folders are opened
            assert reads == ([[("ticker", "in", tickers), ("url", "in", [a.url for a in expected.items])]] if tickers else [])
            pages += 1
            if not expected.next_cursor:
                break
            params["cursor"] = expected.next_cursor
    assert pages >= 100
    print("news pages", pages)


def test_news_page_uses_the_index_version(tmp_path, monkeypatch):
    uni = Universe([UniverseStock("A", "A", "A")], [])
    path = str(tmp_path / TABLES["silver_news"])
    data = pa.table(dict(ticker=["A"], headline=["old"], source=["paper"], url=["url"],
                         published_at_ist=["2026-12-12"], content=["story"],
                         sentiment_label=["bullish"], sentiment_compound=[0.1]))
    write_deltalake(path, data)
    wh = Warehouse(tmp_path, recheck_s=0)
    original = Warehouse.rows

    def replace(self, key, columns, filters):
        write_deltalake(path, data.set_column(1, "headline", pa.array(["new"])), mode="overwrite")
        assert wh.versions((key,))[0][0] == 1
        return original(self, key, columns, filters)

    monkeypatch.setattr(Warehouse, "rows", replace)
    params = dict(symbols=[], sentiment=None, source=None, start=None, end=None,
                  cursor=None, limit=1, today=date(2026, 12, 13))
    assert news.query_news(wh, uni, **params).items[0].headline == "old"
    monkeypatch.setattr(Warehouse, "rows", original)
    assert news.query_news(wh, uni, **params).items[0].headline == "new"


def test_page_wait_is_country_specific_and_does_not_block_me(api_client, monkeypatch):
    state = api_client.app.state
    worker = state.page_data_worker
    blocked, resume = threading.Event(), threading.Event()
    original = page_data.prepare

    def prepare(wh, *args, **kwargs):
        if wh.market != IN:
            blocked.set()
            assert resume.wait(10)
        original(wh, *args, **kwargs)

    monkeypatch.setattr(page_data, "prepare", prepare)
    monkeypatch.setattr(page_data, "WAIT_S", 0.01)
    worker.start()
    try:
        assert blocked.wait(10)
        for url in ("/api/news?market=us", "/api/index/sp500/history"):
            response = api_client.get(url)
            assert response.status_code == 503
            assert response.headers["retry-after"] == "5"
            assert response.json() == {"detail": "United States data is loading.", "code": "data_loading"}
        assert not state.us_warehouse._memos
        for url in ("/api/me", "/api/news", "/api/stocks"):
            assert api_client.get(url).status_code == 200
    finally:
        resume.set()
        worker.stop()


def test_prepared_news_walk_never_reopens_delta(api_client, monkeypatch):
    state = api_client.app.state
    expected = api_client.get("/api/news?limit=1").json()
    state.warehouse = Warehouse(state.warehouse.root)
    worker = state.page_data_worker
    worker.start()
    try:
        worker.ready[IN].result(timeout=10)
        monkeypatch.setattr(Warehouse, "rows", lambda *a: pytest.fail("page read Delta"))
        assert api_client.get("/api/news?limit=1").json() == expected
        assert expected["next_cursor"]
        assert api_client.get("/api/news", params={"cursor": expected["next_cursor"]}).json()["items"]
    finally:
        worker.stop()


def test_india_only_pages_wait_after_the_market_check(api_client, monkeypatch):
    worker = api_client.app.state.page_data_worker
    blocked, resume = threading.Event(), threading.Event()

    def prepare(*args, **kwargs):
        blocked.set()
        assert resume.wait(10)

    monkeypatch.setattr(page_data, "prepare", prepare)
    monkeypatch.setattr(page_data, "WAIT_S", 0.01)
    worker.start()
    try:
        assert blocked.wait(10)
        assert api_client.get("/api/funds?market=us").status_code == 404
        for url in ("/api/funds", "/api/index/nifty50/history", "/api/funds/calculator/search?q=ab"):
            r = api_client.get(url)
            assert r.status_code == 503
            assert r.json() == {"detail": "India data is loading.", "code": "data_loading"}
    finally:
        resume.set()
        worker.stop()


def test_prepared_us_news_matches_delta_through_a_swap(tmp_path, monkeypatch):
    uni = Universe([UniverseStock(t, t, t) for t in ("A", "B")], [])
    path = tmp_path / (US.db_prefix + TABLES["silver_news"])
    data = pa.table(dict(ticker=["B", "A", "A", "B"], headline=["ignored", "first &amp; only", "second", "third"],
                         source=["other", "paper", "wire", "paper"], url=["u", "u", "v", "w"],
                         published_at_local=["2026-11-03", "2026-11-01T01:05:00-05:00",
                                             "2026-11-01T01:05:00-04:00", "2026-10-31"],
                         content=["x", "word " * 100, None, "<i>good</i>"],
                         sentiment_label=["neutral", "bullish", "bearish", None],
                         sentiment_compound=[0.1, 0.3712345, -0.7, None]))
    write_deltalake(path, data, partition_by=["ticker"])
    cold = Warehouse(tmp_path, US)
    prepared = Warehouse(tmp_path, US)
    monkeypatch.setattr(news, "TEXT_BYTES", 10)  # force the file-backed path
    old = news.load_articles(prepared, uni, prepare=True)
    for filters in ({}, {"symbols": ["B"]}, {"source": "paper"}, {"sentiment": "bearish"},
                    {"start": date(2026, 11, 1), "end": date(2026, 11, 1)}):
        params = dict(symbols=[], sentiment=None, source=None, start=None, end=None,
                      cursor=None, limit=1, today=date(2026, 11, 3))
        params.update(filters)
        while True:
            expected = news.query_news(cold, uni, **params)
            assert news.query_news(prepared, uni, **params).model_dump_json() == expected.model_dump_json()
            if not expected.next_cursor:
                break
            params["cursor"] = expected.next_cursor
    write_deltalake(path, data.slice(2), mode="overwrite", partition_by=["ticker"])
    successor = prepared.successor()
    assert len(news.load_articles(successor, uni, prepare=True).facts) == 2
    assert news.load_articles(prepared, uni) is old
    assert old.page(old.facts["time"].argsort()[:1], {})[0].headline == "first & only"


def test_overview_indexes_search_and_benchmark_with_three_indexes(
    tmp_path, platform_settings, fake_queue, fake_scheduler, fake_sql
):
    wh_dir = tmp_path / "wh_idx"
    cfg_dir = tmp_path / "cfg_idx"
    cfg_dir.mkdir()
    write_table(
        wh_dir,
        "gold_stock_features",
        [
            {"ticker": "^NSEI", "date": "2026-12-08", "close": 20000.0},
            {"ticker": "^NSEI", "date": "2026-12-09", "close": 20200.0},
            {"ticker": "^NSEBANK", "date": "2026-12-08", "close": 50000.0},
            {"ticker": "^NSEBANK", "date": "2026-12-09", "close": 50500.0},
            # A later date only on ^NSEBANK must not move as_of or the Nifty 50 calendar.
            {"ticker": "^NSEBANK", "date": "2026-12-10", "close": 52000.0},
            {"ticker": "^BSESN", "date": "2026-12-08", "close": 80000.0},
            {"ticker": "^BSESN", "date": "2026-12-09", "close": None},
            {"ticker": "HDFCBANK.NS", "date": "2026-12-08", "close": 100.0},
            {"ticker": "HDFCBANK.NS", "date": "2026-12-09", "close": 103.0},
        ],
        STOCK_FEATURES_SCHEMA,
        ["ticker"],
    )
    write_deltalake(str(wh_dir / TABLES["operations_stocks"]), pa.table({
        "ticker": ["HDFCBANK.NS"], "indexes": [["nifty50", "niftybank", "sensex"]],
    }))
    (cfg_dir / "universe.json").write_text(
        json.dumps({
            "stocks": [{"ticker": "HDFCBANK.NS", "enabled": True, "name": "HDFC Bank"}],
            "indices": [
                {"ticker": "^NSEI", "enabled": True, "name": "Nifty 50"},
                {"ticker": "^NSEBANK", "enabled": True, "name": "Bank Nifty"},
                {"ticker": "^BSESN", "enabled": True, "name": "SENSEX"},
            ],
        }),
        encoding="utf-8",
    )
    db = Db(platform_settings.db_path)
    db.init()
    app = create_app(
        platform_settings, queue=fake_queue, scheduler=fake_scheduler, db=db,
        sql_engine=fake_sql, warehouse=Warehouse(wh_dir), config_store_path=cfg_dir, start_background=False,
    )
    client = _login_client(app)

    overview = client.get("/api/market/overview").json()
    assert overview["as_of"] == "2026-12-09"
    assert overview["nifty"]["close"] == 20200.0
    assert overview["nifty"]["change"] == 200.0
    assert overview["nifty"]["change_pct"] == 1.0
    assert [(i["id"], i["name"]) for i in overview["indexes"]] == [
        ("nifty50", "Nifty 50"), ("niftybank", "Bank Nifty"), ("sensex", "SENSEX"),
    ]
    assert overview["indexes"][0] == {"id": "nifty50", "name": "Nifty 50", **overview["nifty"]}
    bank = overview["indexes"][1]
    assert (bank["close"], bank["change"], bank["change_pct"], bank["date"]) == (50500.0, 500.0, 1.0, "2026-12-09")
    assert [b["date"] for b in bank["bars_1y"]] == ["2026-12-08", "2026-12-09"]
    sensex = overview["indexes"][2]
    assert (sensex["close"], sensex["change"], sensex["change_pct"], sensex["date"]) == (None, None, None, None)
    assert sensex["bars_1y"] == [{"date": "2026-12-08", "close": 80000.0}, {"date": "2026-12-09", "close": None}]
    assert overview["map"][0]["maps"] == ["nifty50", "niftybank", "sensex"]

    # Benchmark stays Nifty 50 (+1%), and neither ^NSEBANK nor ^BSESN appears as a stock.
    stocks = client.get("/api/stocks").json()["stocks"]
    assert [s["symbol"] for s in stocks] == ["HDFCBANK"]
    assert stocks[0]["excess_1d_pts"] == 2.0

    # Search rules and exact names.
    def ids(q):
        return [(r["kind"], r["id"]) for r in client.get("/api/search", params={"q": q}).json()["results"]]

    nifty = client.get("/api/search", params={"q": "nifty"}).json()["results"]
    assert [(r["kind"], r["id"], r["name"]) for r in nifty] == [
        ("index", "nifty50", "NIFTY 50"),
        ("index", "niftybank", "Bank Nifty"),
    ]
    for q in ("bank nifty", "nifty bank", "banknifty", "NIFTY  BANK"):
        assert ids(q) == [("index", "niftybank")], q
    assert ids("nifty 50") == [("index", "nifty50")]
    assert ids("nifty50") == [("index", "nifty50")]
    assert ids("sensex") == [("index", "sensex")]
    assert ids("bse sensex") == [("index", "sensex")]
    assert ids("bank") == [("index", "niftybank"), ("stock", "HDFCBANK")]
    bn = client.get("/api/search", params={"q": "banknifty"}).json()["results"][0]
    assert (bn["last"], bn["ret_1d_pct"]) == (50500.0, 1.0)
    sx = client.get("/api/search", params={"q": "sensex"}).json()["results"][0]
    assert (sx["last"], sx["ret_1d_pct"]) == (None, None)
