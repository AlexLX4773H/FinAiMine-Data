"""Regression tests for independent Data workspace and Dashboard UI session cookies.

Covers same-hostname dual-user cookie jars, explicit /ui/* auth routes, /switch-account,
independent logout, cross-cookie replay rejection, legacy workspace session preservation,
multi-tab CSRF and X-FinAiMine-Expected-User stale-write guards, and stale GET cookie safety.
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import html
import json
import re
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
from fastapi.testclient import TestClient
from itsdangerous import TimestampSigner

from jobrunner.auth import LoginRateLimiter
from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.main import create_app
from jobrunner.platform.warehouse import Warehouse
from jobrunner.ui_session import (
    EXPECTED_ACCOUNT_HEADER,
    EXPECTED_USER_HEADER,
    SESSION_SCOPE_HEADER,
    UI_SESSION_COOKIE,
    WORKSPACE_SESSION_COOKIE,
    derive_ui_secret_key,
)
from tests.jobrunner.platform_factories import make_config_store, make_warehouse

TEST_PASSWORD = "test-password-123"
ALICE_PASSWORD = "alice-password-123"
BOB_PASSWORD = "bob-password-1234"
UI_ORIGIN = "http://localhost:5173"
LAN_ORIGIN = "http://192.168.1.50:5173"
CSRF_RE = re.compile(r'name="csrf_token" value="([^"]+)"')
NEXT_RE = re.compile(r'name="next" value="([^"]*)"')
UI_HDR = {SESSION_SCOPE_HEADER: "ui"}
WS_HDR = {SESSION_SCOPE_HEADER: "workspace"}


def _csrf(html_text: str) -> str:
    match = CSRF_RE.search(html_text)
    assert match is not None, f"missing csrf_token in: {html_text[:300]}"
    return match.group(1)


def _sign_raw_cookie(secret: str, payload: dict) -> str:
    encoded = base64.b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    return TimestampSigner(secret).sign(encoded).decode("utf-8")


@pytest.fixture
def dual_settings(tmp_path) -> Settings:
    return Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="localhost",
        username="admin",
        return_origins=(UI_ORIGIN, LAN_ORIGIN),
    )


@pytest.fixture
def dual_app(dual_settings, fake_queue, fake_scheduler, fake_sql, tmp_path):
    wh_root = tmp_path / "warehouse"
    cfg_root = tmp_path / "config_store"
    make_warehouse(wh_root)
    make_config_store(cfg_root)
    db = Db(dual_settings.db_path)
    db.init()
    app = create_app(
        dual_settings,
        queue=fake_queue,
        scheduler=fake_scheduler,
        db=db,
        sql_engine=fake_sql,
        warehouse=Warehouse(wh_root),
        config_store_path=cfg_root,
        start_background=False,
    )
    app.state.users.create("alice", "reader", ALICE_PASSWORD)
    app.state.users.create("bob", "writer", BOB_PASSWORD)
    return app


def _login_workspace(client: TestClient, username: str, password: str) -> str:
    page = client.get("/login")
    token = _csrf(page.text)
    resp = client.post(
        "/login",
        data={"username": username, "password": password, "csrf_token": token},
        follow_redirects=False,
    )
    assert resp.status_code == 303
    return resp.headers["location"]


def _login_ui(client: TestClient, username: str, password: str, *, next_url: str = f"{UI_ORIGIN}/stocks", switch: bool = False):
    params = {"next": next_url}
    if switch:
        params["switch"] = "1"
    page = client.get("/ui/login", params=params)
    assert page.status_code == 200
    assert page.headers.get("cache-control") == "private, no-store"
    data = {"username": username, "password": password, "csrf_token": _csrf(page.text)}
    hidden = NEXT_RE.search(page.text)
    if hidden:
        data["next"] = html.unescape(hidden.group(1))
    if switch:
        data["switch"] = "1"
    return page, client.post("/ui/login", data=data, follow_redirects=False)


def test_two_different_users_coexist_in_same_cookie_jar(dual_app):
    client = TestClient(dual_app)
    _login_workspace(client, "alice", ALICE_PASSWORD)
    _, ui_resp = _login_ui(client, "bob", BOB_PASSWORD, next_url=f"{UI_ORIGIN}/stocks?tab=all")
    assert ui_resp.status_code == 303
    assert ui_resp.headers["location"] == f"{UI_ORIGIN}/stocks?tab=all"

    # Both cookies exist simultaneously with HttpOnly + SameSite=Strict flags.
    assert WORKSPACE_SESSION_COOKIE in client.cookies
    assert UI_SESSION_COOKIE in client.cookies
    assert client.cookies[WORKSPACE_SESSION_COOKIE] != client.cookies[UI_SESSION_COOKIE]
    set_cookie_header = ui_resp.headers.get("set-cookie", "").lower()
    assert f"{UI_SESSION_COOKIE}=" in set_cookie_header
    assert "httponly" in set_cookie_header
    assert "samesite=strict" in set_cookie_header

    # Workspace endpoints see ONLY alice (and never emit a UI cookie).
    assert client.get("/api/whoami").json() == {"user": "alice", "role": "reader", "us_access": False}
    assert "alice · Reader" in client.get("/").text
    assert "Switch account" in client.get("/").text
    assert "Switch account" in client.get("/account").text
    assert "alice · Reader" in client.get("/account").text
    assert "bob" not in client.get("/").text
    assert "bob" not in client.get("/account").text
    assert client.get("/api/whoami").headers.get("cache-control") == "private, no-store"

    # Role checks follow the workspace cookie (alice=reader), even though UI cookie is bob=writer.
    ws_csrf = _csrf(client.get("/").text)
    assert client.post("/jobs/qa_checks/run", headers={"X-CSRF-Token": ws_csrf}).status_code == 403

    # UI endpoints and UI-scoped platform APIs see ONLY bob.
    ui_who = client.get("/ui/whoami")
    assert ui_who.status_code == 200
    assert ui_who.json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}
    assert ui_who.headers.get("cache-control") == "private, no-store"
    bob_id = dual_app.state.db.get_user("bob").account_id
    alice_id = dual_app.state.db.get_user("alice").account_id
    assert client.get("/api/me", headers=UI_HDR).json() == {"username": "bob", "role": "writer", "predictions": True, "workspace_url": "/workspace/", "account_id": bob_id, "us_access": True}
    # Cross-origin UI origin without scope header also selects UI cookie only.
    assert client.get("/api/me", headers={"Origin": UI_ORIGIN}).json() == {"username": "bob", "role": "writer", "predictions": True, "workspace_url": "/", "account_id": bob_id, "us_access": True}
    # Direct workspace scope selects alice.
    assert client.get("/api/me", headers=WS_HDR).json() == {"username": "alice", "role": "reader", "predictions": True, "workspace_url": "/", "account_id": alice_id, "us_access": False}

    # Watchlists remain completely isolated between alice (workspace) and bob (UI) in the same cookie jar.
    assert client.put(
        "/api/me/state/watchlist",
        json={"value": {"items": [{"kind": "stock", "id": "RELIANCE"}]}, "version": 0},
        headers={**UI_HDR, "Origin": UI_ORIGIN},
    ).status_code == 200
    assert client.put(
        "/api/me/state/watchlist",
        json={"value": {"items": [{"kind": "stock", "id": "TCS"}]}, "version": 0},
        headers=WS_HDR,
    ).status_code == 200

    assert client.get("/api/me/state/watchlist", headers=UI_HDR).json()["value"] == {
        "items": [{"kind": "stock", "id": "RELIANCE"}]
    }
    assert client.get("/api/me/state/watchlist", headers=WS_HDR).json()["value"] == {
        "items": [{"kind": "stock", "id": "TCS"}]
    }


def test_independent_logout_preserves_other_app_session(dual_app):
    client = TestClient(dual_app)
    _login_workspace(client, "alice", ALICE_PASSWORD)
    _login_ui(client, "bob", BOB_PASSWORD)

    ui_csrf = client.get("/ui/csrf", headers={**UI_HDR, "Origin": UI_ORIGIN}).json()["csrf_token"]
    resp = client.post(
        "/ui/logout",
        json={},
        headers={
            **UI_HDR,
            "Origin": UI_ORIGIN,
            "Accept": "application/json",
            "X-CSRF-Token": ui_csrf,
            "X-Requested-With": "FinAiMine",
            EXPECTED_USER_HEADER: "bob",
        },
    )
    assert resp.status_code == 200 and resp.json() == {"ok": True}

    # UI is logged out and MUST NOT fall back to workspace alice.
    assert client.get("/ui/whoami").status_code == 401
    assert client.get("/api/me", headers=UI_HDR).status_code == 401
    assert client.get("/api/me", headers={"Origin": UI_ORIGIN}).status_code == 401
    # Workspace alice is completely untouched.
    assert client.get("/api/whoami").json() == {"user": "alice", "role": "reader", "us_access": False}
    assert client.get("/").status_code == 200

    # Log bob back in to UI, then log alice out of workspace: bob stays signed in to UI.
    _login_ui(client, "bob", BOB_PASSWORD)
    ws_csrf = _csrf(client.get("/account").text)
    out_ws = client.post("/logout", data={"csrf_token": ws_csrf}, follow_redirects=False)
    assert out_ws.status_code == 303 and out_ws.headers["location"] == "/login"
    assert client.get("/api/whoami").status_code == 401
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}
    bob_id = dual_app.state.db.get_user("bob").account_id
    assert client.get("/api/me", headers=UI_HDR).json() == {"username": "bob", "role": "writer", "predictions": True, "workspace_url": "/workspace/", "account_id": bob_id, "us_access": True}


def test_cross_cookie_replay_tampered_scope_and_invalid_scope_header_fail_closed(dual_app, dual_settings):
    c = TestClient(dual_app)
    _login_workspace(c, "admin", TEST_PASSWORD)
    _login_ui(c, "alice", ALICE_PASSWORD)

    ws_cookie = c.cookies[WORKSPACE_SESSION_COOKIE]
    ui_cookie = c.cookies[UI_SESSION_COOKIE]

    # Swap cookies: neither cookie is accepted in the opposite slot.
    swapped = TestClient(dual_app)
    swapped.cookies.set(WORKSPACE_SESSION_COOKIE, ui_cookie)
    swapped.cookies.set(UI_SESSION_COOKIE, ws_cookie)
    assert swapped.get("/api/whoami").status_code == 401
    assert swapped.get("/ui/whoami").status_code == 401
    assert swapped.get("/api/me", headers=UI_HDR).status_code == 401
    assert swapped.get("/api/me", headers=WS_HDR).status_code == 401

    # Even if signed with the right key, wrong scope claim is rejected.
    ui_user = dual_app.state.users.session_for(dual_app.state.users.authenticate("alice", ALICE_PASSWORD), scope="ui")
    bad_ws = _sign_raw_cookie(dual_settings.secret_key, ui_user)
    ws_user = dual_app.state.users.session_for(dual_app.state.users.authenticate("admin", TEST_PASSWORD), scope="workspace")
    bad_ui = _sign_raw_cookie(derive_ui_secret_key(dual_settings.secret_key), ws_user)
    tampered = TestClient(dual_app)
    tampered.cookies.set(WORKSPACE_SESSION_COOKIE, bad_ws)
    tampered.cookies.set(UI_SESSION_COOKIE, bad_ui)
    assert tampered.get("/api/whoami").status_code == 401
    assert tampered.get("/ui/whoami").status_code == 401

    # Invalid X-FinAiMine-Session-Scope header fails closed with 401 (no fallback).
    for bad_scope in ("", "both", "admin", "ui,workspace"):
        assert c.get("/api/me", headers={SESSION_SCOPE_HEADER: bad_scope}).status_code == 401


def test_legacy_workspace_session_without_scope_is_preserved_for_workspace_only(dual_app, dual_settings):
    admin = dual_app.state.users.authenticate("admin", TEST_PASSWORD)
    legacy_payload = dual_app.state.users.session_for(admin)
    legacy_payload.pop("scope")
    legacy_cookie = _sign_raw_cookie(dual_settings.secret_key, legacy_payload)

    client = TestClient(dual_app)
    client.cookies.set(WORKSPACE_SESSION_COOKIE, legacy_cookie)
    assert client.get("/api/whoami").json() == {"user": "admin", "role": "admin", "us_access": True}
    assert client.get("/").status_code == 200
    assert client.get("/ui/whoami").status_code == 401
    assert client.get("/api/me", headers=UI_HDR).status_code == 401


def test_failed_and_throttled_switch_keeps_original_session_and_cancel_returns(dual_app):
    client = TestClient(dual_app)
    _login_workspace(client, "alice", ALICE_PASSWORD)
    _login_ui(client, "bob", BOB_PASSWORD, next_url=f"{LAN_ORIGIN}/funds")

    # UI switch page shows current user and Cancel link back to the dashboard without clearing session.
    ui_sw = client.get("/ui/switch", params={"next": f"{LAN_ORIGIN}/funds"})
    assert ui_sw.status_code == 200
    assert "bob" in ui_sw.text
    assert f'href="{LAN_ORIGIN}/funds"' in ui_sw.text
    assert "Cancel" in ui_sw.text
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}

    # Failed UI switch keeps bob signed in and does not echo password.
    bad_pw = "wrong-secret-password-99"
    _, failed_ui = _login_ui(client, "alice", bad_pw, next_url=f"{LAN_ORIGIN}/funds", switch=True)
    assert failed_ui.status_code == 401
    assert bad_pw not in failed_ui.text
    assert "bob" in failed_ui.text
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}
    assert client.get("/api/whoami").json() == {"user": "alice", "role": "reader", "us_access": False}

    # Workspace switch page rejects open redirects and keeps alice on failed switch.
    ws_sw = client.get("/switch-account", params={"next": "http://evil.example/"})
    assert ws_sw.status_code == 200
    assert "evil.example" not in ws_sw.text
    ws_csrf = _csrf(ws_sw.text)
    ws_fail = client.post(
        "/switch-account",
        data={"username": "bob", "password": bad_pw, "csrf_token": ws_csrf, "next": "/sql"},
        follow_redirects=False,
    )
    assert ws_fail.status_code == 401
    assert bad_pw not in ws_fail.text
    assert client.get("/api/whoami").json() == {"user": "alice", "role": "reader", "us_access": False}
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}

    # Shared login rate limiter throttles after 5 total failures across UI + workspace switches.
    for _ in range(3):
        client.post(
            "/ui/login",
            data={"username": "alice", "password": bad_pw, "csrf_token": _csrf(ui_sw.text), "switch": "1"},
            follow_redirects=False,
        )
    throttled = client.post(
        "/switch-account",
        data={"username": "bob", "password": BOB_PASSWORD, "csrf_token": ws_csrf, "next": "/sql"},
        follow_redirects=False,
    )
    assert throttled.status_code == 429
    # Both original sessions remain intact when throttled.
    assert client.get("/api/whoami").json() == {"user": "alice", "role": "reader", "us_access": False}
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}


def test_successful_independent_switches_and_multitab_csrf_and_expected_user_guards(dual_app):
    client = TestClient(dual_app)
    _login_workspace(client, "alice", ALICE_PASSWORD)
    _login_ui(client, "alice", ALICE_PASSWORD, next_url=f"{UI_ORIGIN}/markets")

    # Simulate two tabs holding alice's CSRF tokens before switching.
    tab_a_ui_csrf = client.get("/ui/csrf", headers={**UI_HDR, "Origin": UI_ORIGIN}).json()["csrf_token"]
    tab_a_ws_page = client.get("/switch-account", params={"next": "/runs?status=FAILED"})
    tab_a_ws_csrf = _csrf(tab_a_ws_page.text)

    # Tab B switches UI to bob; workspace remains alice.
    _, ui_switch_ok = _login_ui(client, "bob", BOB_PASSWORD, next_url=f"{UI_ORIGIN}/markets", switch=True)
    assert ui_switch_ok.status_code == 303
    assert ui_switch_ok.headers["location"] == f"{UI_ORIGIN}/markets"
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}
    assert client.get("/api/whoami").json() == {"user": "alice", "role": "reader", "us_access": False}

    # Stale Tab A UI logout/login carrying alice's old CSRF token is rejected with 403 and preserves bob.
    stale_out = client.post(
        "/ui/logout",
        json={},
        headers={**UI_HDR, "Origin": UI_ORIGIN, "Accept": "application/json", "X-CSRF-Token": tab_a_ui_csrf},
    )
    assert stale_out.status_code == 403
    stale_in = client.post(
        "/ui/login",
        data={"username": "admin", "password": TEST_PASSWORD, "csrf_token": tab_a_ui_csrf, "switch": "1"},
        headers={"Accept": "text/html"},
        follow_redirects=False,
    )
    assert stale_in.status_code == 403
    assert "bob" in stale_in.text
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}

    # Stale Tab A workspace CSRF cannot be used on UI endpoints (and vice versa).
    bob_ui_csrf = client.get("/ui/csrf", headers={**UI_HDR, "Origin": UI_ORIGIN}).json()["csrf_token"]
    assert client.post(
        "/logout", data={"csrf_token": bob_ui_csrf}, follow_redirects=False
    ).status_code == 403
    assert client.post(
        "/ui/logout",
        json={},
        headers={**UI_HDR, "Origin": UI_ORIGIN, "Accept": "application/json", "X-CSRF-Token": tab_a_ws_csrf},
    ).status_code == 403

    # Stale Tab A write with X-FinAiMine-Expected-User: alice fails with 412 and leaves bob's state untouched.
    mismatch_put = client.put(
        "/api/me/state/watchlist",
        json={"value": {"items": [{"kind": "stock", "id": "INFY"}]}, "version": 0},
        headers={**UI_HDR, "Origin": UI_ORIGIN, EXPECTED_USER_HEADER: "alice"},
    )
    assert mismatch_put.status_code == 412
    assert client.get("/api/me/state/watchlist", headers=UI_HDR).json()["value"] is None

    mismatch_logout = client.post(
        "/ui/logout",
        json={},
        headers={
            **UI_HDR,
            "Origin": UI_ORIGIN,
            "Accept": "application/json",
            "X-CSRF-Token": bob_ui_csrf,
            EXPECTED_USER_HEADER: "alice",
        },
    )
    assert mismatch_logout.status_code == 412
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}

    # Foreign Origin rejected on /ui/csrf and /ui/logout.
    assert client.get("/ui/csrf", headers={**UI_HDR, "Origin": "http://evil.example"}).status_code == 403
    assert client.post(
        "/ui/logout",
        json={},
        headers={**UI_HDR, "Origin": "http://evil.example", "X-CSRF-Token": bob_ui_csrf},
    ).status_code == 403

    # Workspace switch via /switch-account replaces only workspace cookie and returns to safe workspace path.
    ws_ok = client.post(
        "/switch-account",
        data={"username": "admin", "password": TEST_PASSWORD, "csrf_token": tab_a_ws_csrf, "next": "/runs?status=FAILED"},
        follow_redirects=False,
    )
    assert ws_ok.status_code == 303
    assert ws_ok.headers["location"] == "/runs?status=FAILED"
    assert client.get("/api/whoami").json() == {"user": "admin", "role": "admin", "us_access": True}
    assert client.get("/ui/whoami").json() == {"user": "bob", "role": "writer", "predictions": True, "us_access": True}


def test_unchanged_get_requests_never_emit_set_cookie_to_prevent_tab_clobber(dual_app):
    client = TestClient(dual_app)
    _login_workspace(client, "alice", ALICE_PASSWORD)
    _login_ui(client, "bob", BOB_PASSWORD)

    for path, headers in [
        ("/", {}),
        ("/account", {}),
        ("/api/whoami", {}),
        ("/ui/whoami", {}),
        ("/api/me", UI_HDR),
        ("/ui/csrf", {**UI_HDR, "Origin": UI_ORIGIN}),
        ("/partials/status", {}),
    ]:
        r = client.get(path, headers=headers)
        assert r.status_code == 200, path
        assert "set-cookie" not in r.headers, f"{path} unexpectedly emitted Set-Cookie"

    # Revoking bob's session causes GET /ui/whoami and GET /api/me to answer 401 without Set-Cookie deletion.
    dual_app.state.users.set_disabled("bob", True)
    for path, headers in [("/ui/whoami", {}), ("/api/me", UI_HDR)]:
        r = client.get(path, headers=headers)
        assert r.status_code == 401
        assert "set-cookie" not in r.headers
    # Disabling bob does not affect alice's workspace session.
    assert client.get("/api/whoami").json() == {"user": "alice", "role": "reader", "us_access": False}


def test_proxied_workspace_uses_workspace_home_and_keeps_direct_root_and_validated_returns(dual_app):
    # Direct Data access keeps "/" for brand, Jobs, forbidden link, login redirects, and switch/cancel.
    direct = TestClient(dual_app)
    direct_login_page = direct.get("/login")
    direct_login = direct.post(
        "/login",
        data={"username": "alice", "password": ALICE_PASSWORD, "csrf_token": _csrf(direct_login_page.text)},
        follow_redirects=False,
    )
    assert direct_login.status_code == 303
    assert direct_login.headers["location"] == "/"
    assert direct.get("/login", follow_redirects=False).headers["location"] == "/"

    direct_home = direct.get("/")
    assert direct_home.status_code == 200
    assert '<a class="brand" href="/">' in direct_home.text
    assert '<a href="/" class="nav-link active" aria-current="page">Jobs</a>' in direct_home.text
    assert 'href="/switch-account"' in direct_home.text
    assert 'href="/workspace/"' not in direct_home.text

    direct_forbidden = direct.get("/users")
    assert direct_forbidden.status_code == 403
    assert '<a href="/">Back to Jobs</a>' in direct_forbidden.text

    direct_switch = direct.get("/switch-account")
    assert direct_switch.status_code == 200
    assert 'name="next" value="/"' in direct_switch.text
    assert 'href="/">Cancel</a>' in direct_switch.text

    # Proxied workspace access (X-FinAiMine-Session-Scope: workspace) uses "/workspace/" as home everywhere.
    proxied = TestClient(dual_app)
    proxied_login_page = proxied.get("/login", headers=WS_HDR)
    proxied_login = proxied.post(
        "/login",
        data={"username": "alice", "password": ALICE_PASSWORD, "csrf_token": _csrf(proxied_login_page.text)},
        headers=WS_HDR,
        follow_redirects=False,
    )
    assert proxied_login.status_code == 303
    assert proxied_login.headers["location"] == "/workspace/"

    # Already signed in GET /login without next (or invalid next) returns /workspace/; valid UI return origin still wins.
    assert proxied.get("/login", headers=WS_HDR, follow_redirects=False).headers["location"] == "/workspace/"
    assert proxied.get(
        "/login", params={"next": "http://evil.example/"}, headers=WS_HDR, follow_redirects=False
    ).headers["location"] == "/workspace/"
    assert proxied.get(
        "/login", params={"next": f"{UI_ORIGIN}/stocks?tab=all"}, headers=WS_HDR, follow_redirects=False
    ).headers["location"] == f"{UI_ORIGIN}/stocks?tab=all"

    # Rewritten /workspace/ -> / renders brand and Jobs links pointing to /workspace/, keeping Jobs active.
    proxied_home = proxied.get("/", headers=WS_HDR)
    assert proxied_home.status_code == 200
    assert '<a class="brand" href="/workspace/">' in proxied_home.text
    assert '<a href="/workspace/" class="nav-link active" aria-current="page">Jobs</a>' in proxied_home.text
    assert 'href="/switch-account"' in proxied_home.text
    assert '<a class="brand" href="/">' not in proxied_home.text

    proxied_runs = proxied.get("/runs", headers=WS_HDR)
    assert proxied_runs.status_code == 200
    assert '<a class="brand" href="/workspace/">' in proxied_runs.text
    assert '<a href="/workspace/" class="nav-link">Jobs</a>' in proxied_runs.text
    assert 'href="/switch-account?next=%2Fruns"' in proxied_runs.text

    proxied_forbidden = proxied.get("/users", headers=WS_HDR)
    assert proxied_forbidden.status_code == 403
    assert '<a href="/workspace/">Back to Jobs</a>' in proxied_forbidden.text

    # Switch page defaults next and Cancel to /workspace/ when next is absent, "/", or invalid, and preserves query or subpath.
    for params, expected in [
        ({}, "/workspace/"),
        ({"next": "/"}, "/workspace/"),
        ({"next": "/?view=jobs"}, "/workspace/?view=jobs"),
        ({"next": "http://evil.example/"}, "/workspace/"),
        ({"next": "/runs?status=FAILED"}, "/runs?status=FAILED"),
    ]:
        sw = proxied.get("/switch-account", params=params, headers=WS_HDR)
        assert sw.status_code == 200
        escaped = html.escape(expected, quote=True)
        assert f'name="next" value="{escaped}"' in sw.text
        assert f'href="{escaped}">Cancel</a>' in sw.text

    # Failed switch and CSRF error on /switch-account retain /workspace/ cancel/next targets.
    sw_page = proxied.get("/switch-account", headers=WS_HDR)
    sw_csrf = _csrf(sw_page.text)
    sw_fail = proxied.post(
        "/switch-account",
        data={"username": "bob", "password": "wrong-password-123", "csrf_token": sw_csrf, "next": "/"},
        headers=WS_HDR,
        follow_redirects=False,
    )
    assert sw_fail.status_code == 401
    assert 'name="next" value="/workspace/"' in sw_fail.text
    assert 'href="/workspace/">Cancel</a>' in sw_fail.text

    sw_csrf_fail = proxied.post(
        "/switch-account",
        data={"username": "bob", "password": BOB_PASSWORD, "csrf_token": "stale-token"},
        headers={**WS_HDR, "Accept": "text/html"},
        follow_redirects=False,
    )
    assert sw_csrf_fail.status_code == 403
    assert 'name="next" value="/workspace/"' in sw_csrf_fail.text
    assert 'href="/workspace/">Cancel</a>' in sw_csrf_fail.text

    # Valid switch redirect uses /workspace/ when next is "/" or omitted, and preserves validated paths like /runs?status=FAILED.
    sw_ok_home = proxied.post(
        "/switch-account",
        data={"username": "bob", "password": BOB_PASSWORD, "csrf_token": sw_csrf, "next": "/"},
        headers=WS_HDR,
        follow_redirects=False,
    )
    assert sw_ok_home.status_code == 303
    assert sw_ok_home.headers["location"] == "/workspace/"

    bob_csrf = _csrf(proxied.get("/switch-account", headers=WS_HDR).text)
    sw_ok_runs = proxied.post(
        "/switch-account",
        data={"username": "alice", "password": ALICE_PASSWORD, "csrf_token": bob_csrf, "next": "/runs?status=FAILED"},
        headers=WS_HDR,
        follow_redirects=False,
    )
    assert sw_ok_runs.status_code == 303
    assert sw_ok_runs.headers["location"] == "/runs?status=FAILED"

    # Valid login POST with return_origins next still redirects to that validated UI origin even when proxied.
    fresh_proxied = TestClient(dual_app)
    lp = fresh_proxied.get("/login", params={"next": f"{LAN_ORIGIN}/funds"}, headers=WS_HDR)
    lp_ok = fresh_proxied.post(
        "/login",
        data={
            "username": "alice",
            "password": ALICE_PASSWORD,
            "csrf_token": _csrf(lp.text),
            "next": f"{LAN_ORIGIN}/funds",
        },
        headers=WS_HDR,
        follow_redirects=False,
    )
    assert lp_ok.status_code == 303
    assert lp_ok.headers["location"] == f"{LAN_ORIGIN}/funds"


def test_session_cookie_secure_flag_follows_scheme_and_raw_forwarded_proto(dual_app):
    def _cookie_lines(response, cookie_name):
        return [v for v in response.headers.get_list("set-cookie") if v.lower().startswith(f"{cookie_name}=")]

    async def run():
        transport = httpx.ASGITransport(app=dual_app, client=("192.168.1.99", 12345))
        # Plain HTTP: neither cookie gets Secure on set or clear.
        async with httpx.AsyncClient(transport=transport, base_url="http://192.168.1.50:8090") as c:
            ws_csrf = _csrf((await c.get("/login")).text)
            ws_in = await c.post("/login", data={"username": "alice", "password": ALICE_PASSWORD, "csrf_token": ws_csrf}, follow_redirects=False)
            ws_set = _cookie_lines(ws_in, WORKSPACE_SESSION_COOKIE)
            assert ws_set and all("; secure" not in v.lower() for v in ws_set)

            ui_csrf = _csrf((await c.get("/ui/login")).text)
            ui_in = await c.post("/ui/login", data={"username": "bob", "password": BOB_PASSWORD, "csrf_token": ui_csrf}, follow_redirects=False)
            ui_set = _cookie_lines(ui_in, UI_SESSION_COOKIE)
            assert ui_set and all("; secure" not in v.lower() for v in ui_set)

            ws_out = await c.post("/logout", data={"csrf_token": _csrf((await c.get("/account")).text)}, follow_redirects=False)
            assert all("; secure" not in v.lower() for v in _cookie_lines(ws_out, WORKSPACE_SESSION_COOKIE))
            ui_tok = (await c.get("/ui/csrf", headers={**UI_HDR, "Origin": UI_ORIGIN})).json()["csrf_token"]
            ui_out = await c.post("/ui/logout", headers={**UI_HDR, "Origin": UI_ORIGIN, "Accept": "application/json", "X-CSRF-Token": ui_tok})
            assert all("; secure" not in v.lower() for v in _cookie_lines(ui_out, UI_SESSION_COOKIE))

        # Raw X-Forwarded-Proto: https (even with untrusted peer IP): both cookies get Secure on set and clear.
        # Pass the captured Cookie header explicitly because httpx will not resend Secure cookies over http://.
        hdrs = {"X-Forwarded-Proto": "https"}
        async with httpx.AsyncClient(transport=transport, base_url="http://192.168.1.50:8090") as c:
            ws_page = await c.get("/login", headers=hdrs)
            ws_pair = _cookie_lines(ws_page, WORKSPACE_SESSION_COOKIE)[0].split(";", 1)[0]
            ws_in = await c.post(
                "/login",
                data={"username": "alice", "password": ALICE_PASSWORD, "csrf_token": _csrf(ws_page.text)},
                headers={**hdrs, "Cookie": ws_pair},
                follow_redirects=False,
            )
            ws_set = _cookie_lines(ws_in, WORKSPACE_SESSION_COOKIE)
            assert ws_set and all("; secure" in v.lower() for v in ws_set)
            ws_pair = ws_set[0].split(";", 1)[0]

            ui_page = await c.get("/ui/login", headers=hdrs)
            ui_pair = _cookie_lines(ui_page, UI_SESSION_COOKIE)[0].split(";", 1)[0]
            ui_in = await c.post(
                "/ui/login",
                data={"username": "bob", "password": BOB_PASSWORD, "csrf_token": _csrf(ui_page.text)},
                headers={**hdrs, "Cookie": ui_pair},
                follow_redirects=False,
            )
            ui_set = _cookie_lines(ui_in, UI_SESSION_COOKIE)
            assert ui_set and all("; secure" in v.lower() for v in ui_set)
            ui_pair = ui_set[0].split(";", 1)[0]

            ws_acct = await c.get("/account", headers={**hdrs, "Cookie": ws_pair})
            ws_out = await c.post(
                "/logout",
                data={"csrf_token": _csrf(ws_acct.text)},
                headers={**hdrs, "Cookie": ws_pair},
                follow_redirects=False,
            )
            ws_clr = _cookie_lines(ws_out, WORKSPACE_SESSION_COOKIE)
            assert ws_clr and all("; secure" in v.lower() for v in ws_clr)
            ui_tok = (await c.get("/ui/csrf", headers={**UI_HDR, "Origin": UI_ORIGIN, **hdrs, "Cookie": ui_pair})).json()["csrf_token"]
            ui_out = await c.post(
                "/ui/logout",
                headers={**UI_HDR, "Origin": UI_ORIGIN, "Accept": "application/json", "X-CSRF-Token": ui_tok, **hdrs, "Cookie": ui_pair},
            )
            ui_clr = _cookie_lines(ui_out, UI_SESSION_COOKIE)
            assert ui_clr and all("; secure" in v.lower() for v in ui_clr)

        # Comma-separated X-Forwarded-Proto starting with http stays non-secure; starting with https is secure.
        async with httpx.AsyncClient(transport=transport, base_url="http://192.168.1.50:8090") as c:
            p_http = await c.get("/login", headers={"X-Forwarded-Proto": "http, https"})
            assert all("; secure" not in v.lower() for v in _cookie_lines(p_http, WORKSPACE_SESSION_COOKIE))
            p_https = await c.get("/login", headers={"X-Forwarded-Proto": "HTTPS, http"})
            assert all("; secure" in v.lower() for v in _cookie_lines(p_https, WORKSPACE_SESSION_COOKIE))

        # Request scheme https without X-Forwarded-Proto: both cookies get Secure on set and clear.
        async with httpx.AsyncClient(transport=transport, base_url="https://dash.example.test") as c:
            ws_csrf = _csrf((await c.get("/login")).text)
            ws_in = await c.post("/login", data={"username": "alice", "password": ALICE_PASSWORD, "csrf_token": ws_csrf}, follow_redirects=False)
            assert all("; secure" in v.lower() for v in _cookie_lines(ws_in, WORKSPACE_SESSION_COOKIE))
            ui_csrf = _csrf((await c.get("/ui/login")).text)
            ui_in = await c.post("/ui/login", data={"username": "bob", "password": BOB_PASSWORD, "csrf_token": ui_csrf}, follow_redirects=False)
            assert all("; secure" in v.lower() for v in _cookie_lines(ui_in, UI_SESSION_COOKIE))
            ws_out = await c.post("/logout", data={"csrf_token": _csrf((await c.get("/account")).text)}, follow_redirects=False)
            assert all("; secure" in v.lower() for v in _cookie_lines(ws_out, WORKSPACE_SESSION_COOKIE))
            ui_tok = (await c.get("/ui/csrf", headers={**UI_HDR, "Origin": UI_ORIGIN})).json()["csrf_token"]
            ui_out = await c.post("/ui/logout", headers={**UI_HDR, "Origin": UI_ORIGIN, "Accept": "application/json", "X-CSRF-Token": ui_tok})
            assert all("; secure" in v.lower() for v in _cookie_lines(ui_out, UI_SESSION_COOKIE))

    asyncio.run(run())


def test_login_rate_limiter_drops_empty_and_expired_keys():
    limiter = LoginRateLimiter(max_failures=2, window_s=60)
    assert limiter.blocked("never-seen", now=0.0) is False
    assert limiter._failures == {}
    limiter.record_failure("old-ip", now=0.0)
    limiter.record_failure("old-ip", now=1.0)
    assert limiter.blocked("old-ip", now=2.0) is True
    # Triggering a new failure past the window prunes old-ip.
    limiter.record_failure("new-ip", now=100.0)
    assert "old-ip" not in limiter._failures and list(limiter._failures) == ["new-ip"]
    # Checking blocked() past the window drops the expired entry too.
    assert limiter.blocked("new-ip", now=200.0) is False
    assert limiter._failures == {}


def test_success_clears_only_failures_against_the_same_username():
    limiter = LoginRateLimiter(max_failures=3, window_s=60)
    limiter.record_failure("ip", "admin", now=0.0)
    limiter.record_failure("ip", "admin", now=1.0)
    limiter.record_failure("ip", " Alice ", now=2.0)
    assert limiter.blocked("ip", now=3.0) is True
    limiter.reset("ip", "alice")
    assert limiter.blocked("ip", now=3.0) is False
    limiter.record_failure("ip", "admin", now=4.0)  # the two earlier guesses at admin still count
    assert limiter.blocked("ip", now=5.0) is True
    limiter.reset("ip", "admin")
    assert limiter._failures == {}


@pytest.mark.parametrize("path", ["/login", "/switch-account", "/ui/login"])
def test_signing_in_as_yourself_does_not_buy_more_guesses_at_another_account(
    path, dual_settings, fake_queue, fake_scheduler, fake_sql, tmp_path,
):
    make_warehouse(tmp_path / "wh_guess")
    make_config_store(tmp_path / "cfg_guess")
    database = Db(tmp_path / "guess.db")
    database.init()
    app = create_app(dual_settings, queue=fake_queue, scheduler=fake_scheduler, db=database, sql_engine=fake_sql,
                     warehouse=Warehouse(tmp_path / "wh_guess"), config_store_path=tmp_path / "cfg_guess",
                     start_background=False)
    app.state.users.create("alice", "reader", ALICE_PASSWORD)
    app.state.users.create("vera", "viewer", ALICE_PASSWORD)

    def post(username, password):
        client = TestClient(app)  # a fresh browser at the same address
        token = _csrf(client.get(path).text)
        return client.post(path, data={"username": username, "password": password, "csrf_token": token},
                           follow_redirects=False).status_code

    for _ in range(4):
        assert post("alice", "wrong-password-1") == 401
    assert post("vera", ALICE_PASSWORD) == (303 if path == "/ui/login" else 403)
    assert post("alice", "wrong-password-1") == 401
    assert post("alice", "wrong-password-1") == 429


def test_client_ip_header_scopes_all_three_login_handlers(dual_settings, fake_queue, fake_scheduler, fake_sql, tmp_path):
    wh_root = tmp_path / "wh_ip"
    cfg_root = tmp_path / "cfg_ip"
    make_warehouse(wh_root)
    make_config_store(cfg_root)

    def make_app(header_name):
        s = dataclasses.replace(dual_settings, client_ip_header=header_name)
        database = Db(tmp_path / f"db_{header_name or 'off'}.db")
        database.init()
        app = create_app(s, queue=fake_queue, scheduler=fake_scheduler, db=database, sql_engine=fake_sql,
                         warehouse=Warehouse(wh_root), config_store_path=cfg_root, start_background=False)
        app.state.users.create("alice", "reader", ALICE_PASSWORD)
        return app

    # Setting off: header is ignored, so different header IPs share the peer address bucket.
    off_client = TestClient(make_app(""))
    csrf_off = _csrf(off_client.get("/login").text)
    for i in range(5):
        r = off_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": csrf_off},
                            headers={"CF-Connecting-IP": f"203.0.113.{i + 1}"}, follow_redirects=False)
        assert r.status_code == 401
    assert off_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": csrf_off},
                           headers={"CF-Connecting-IP": "203.0.113.99"}, follow_redirects=False).status_code == 429

    # Setting on: two header IPs are independent across /login, /switch-account and /ui/login.
    on_client = TestClient(make_app("CF-Connecting-IP"))
    ws_csrf = _csrf(on_client.get("/login").text)
    ui_csrf = _csrf(on_client.get("/ui/login").text)
    sw_csrf = _csrf(on_client.get("/switch-account").text)
    for i, (path, tok) in enumerate([("/login", ws_csrf), ("/login", ws_csrf), ("/switch-account", sw_csrf),
                                     ("/ui/login", ui_csrf), ("/ui/login", ui_csrf)]):
        data = {"username": "alice", "password": "wrong-password-1", "csrf_token": tok}
        r = on_client.post(path, data=data, headers={"CF-Connecting-IP": "203.0.113.10"}, follow_redirects=False)
        assert r.status_code == 401, f"{i} {path}"
    assert on_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ws_csrf},
                          headers={"CF-Connecting-IP": "203.0.113.10"}, follow_redirects=False).status_code == 429
    assert on_client.post("/switch-account", data={"username": "alice", "password": "wrong-password-1", "csrf_token": sw_csrf},
                          headers={"CF-Connecting-IP": "203.0.113.10"}, follow_redirects=False).status_code == 429
    assert on_client.post("/ui/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ui_csrf},
                          headers={"CF-Connecting-IP": "203.0.113.10"}, follow_redirects=False).status_code == 429
    # Different header IP is NOT blocked.
    assert on_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ws_csrf},
                          headers={"CF-Connecting-IP": "203.0.113.11"}, follow_redirects=False).status_code == 401

    # Invalid header falls back to peer address (independent from 203.0.113.10, shared with missing header).
    for _ in range(5):
        r = on_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ws_csrf},
                           headers={"CF-Connecting-IP": "not-an-ip"}, follow_redirects=False)
        assert r.status_code == 401
    assert on_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ws_csrf},
                          follow_redirects=False).status_code == 429

    # IPv6 addresses are grouped by /64.
    for suffix in ("1", "2", "3", "4", "5"):
        r = on_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ws_csrf},
                           headers={"CF-Connecting-IP": f"2001:db8:abcd:0012::{suffix}"}, follow_redirects=False)
        assert r.status_code == 401
    assert on_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ws_csrf},
                          headers={"CF-Connecting-IP": "2001:db8:abcd:0012:ffff::99"}, follow_redirects=False).status_code == 429
    # Different /64 is unaffected.
    assert on_client.post("/login", data={"username": "alice", "password": "wrong-password-1", "csrf_token": ws_csrf},
                          headers={"CF-Connecting-IP": "2001:db8:abcd:0013::1"}, follow_redirects=False).status_code == 401


def test_saved_state_belongs_to_the_account_the_page_was_opened_with(dual_app):
    """A name can be given to a new person; the permanent account id can't."""
    client = TestClient(dual_app)
    _login_ui(client, "bob", BOB_PASSWORD)
    bob_id = dual_app.state.db.get_user("bob").account_id
    path, write = "/api/me/state/watchlist", {**UI_HDR, "Origin": UI_ORIGIN}
    body = {"value": {"items": []}, "version": 0}
    for wrong in ({EXPECTED_ACCOUNT_HEADER: "0" * 32}, {EXPECTED_USER_HEADER: "alice", EXPECTED_ACCOUNT_HEADER: bob_id}):
        assert client.get(path, headers={**UI_HDR, **wrong}).status_code == 412
        assert client.put(path, json=body, headers={**write, **wrong}).status_code == 412
    right = {EXPECTED_USER_HEADER: "bob", EXPECTED_ACCOUNT_HEADER: bob_id}
    assert client.put(path, json=body, headers={**write, **right}).status_code == 200
    assert client.get(path, headers={**UI_HDR, **right}).json()["version"] == 1
