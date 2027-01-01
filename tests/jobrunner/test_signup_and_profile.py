"""Tests for self sign-up (/ui/signup*), profile APIs (/api/me/*), and admin access-request workflow."""

import dataclasses
import html
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from jobrunner.config import Settings, load_settings
from jobrunner.db import Db
from jobrunner.main import create_app
from jobrunner.ui_session import EXPECTED_USER_HEADER, SESSION_SCOPE_HEADER, UI_SESSION_COOKIE, WORKSPACE_SESSION_COOKIE
from jobrunner.users import PasswordBusyError

TEST_PASSWORD = "test-password-123"
UI_ORIGIN = "http://casaos.local:5173"
CSRF_RE = re.compile(r'name="csrf_token" value="([^"]+)"')
NEXT_RE = re.compile(r'name="next" value="([^"]*)"')
UI_HDR = {SESSION_SCOPE_HEADER: "ui"}
JSON_WRITE_HDR = {
    "Content-Type": "application/json",
    "X-Requested-With": "FinAiMine",
    "Origin": UI_ORIGIN,
    **UI_HDR,
}


def _csrf(text: str) -> str:
    match = CSRF_RE.search(text)
    assert match is not None, text[:300]
    return match.group(1)


def _make_app(tmp_path: Path, fake_queue, fake_scheduler, fake_sql, **over):
    base = Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="localhost",
        username="admin",
        return_origins=(UI_ORIGIN,),
    )
    settings = dataclasses.replace(base, **over)
    db = Db(settings.db_path)
    db.init()
    return create_app(
        settings, queue=fake_queue, scheduler=fake_scheduler, db=db, sql_engine=fake_sql, start_background=False
    )


def _signup(client: TestClient, username: str, password: str, *, confirm: str | None = None,
            email: str = "", next_url: str = "", extra: dict | None = None, headers: dict | None = None):
    page = client.get("/ui/signup", params={"next": next_url} if next_url else None, headers=headers)
    assert page.status_code == 200
    data = {
        "username": username,
        "password": password,
        "confirm": password if confirm is None else confirm,
        "email": email,
        "csrf_token": _csrf(page.text),
    }
    hidden = NEXT_RE.search(page.text)
    if hidden:
        data["next"] = html.unescape(hidden.group(1))
    if extra:
        data.update(extra)
    return client.post("/ui/signup", data=data, headers=headers, follow_redirects=False)


def _login_ui(client: TestClient, username: str, password: str):
    page = client.get("/ui/login")
    return client.post(
        "/ui/login",
        data={"username": username, "password": password, "csrf_token": _csrf(page.text)},
        follow_redirects=False,
    )


def _login_ws(client: TestClient, username: str, password: str):
    page = client.get("/login")
    return client.post(
        "/login",
        data={"username": username, "password": password, "csrf_token": _csrf(page.text)},
        follow_redirects=False,
    )


def test_signup_settings_validation():
    base = {"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 40}
    s = load_settings(base)
    assert s.signup_enabled is False and s.signup_daily_limit == 20
    assert load_settings({**base, "JOBRUNNER_SIGNUP_ENABLED": " TRUE "}).signup_enabled is True
    assert load_settings({**base, "JOBRUNNER_SIGNUP_ENABLED": "False"}).signup_enabled is False
    for bad in ("1", "yes", "0", "no", "maybe"):
        with pytest.raises(ValueError, match="JOBRUNNER_SIGNUP_ENABLED"):
            load_settings({**base, "JOBRUNNER_SIGNUP_ENABLED": bad})
    assert load_settings({**base, "JOBRUNNER_SIGNUP_DAILY_LIMIT": "1000"}).signup_daily_limit == 1000
    for bad in ("0", "1001", "-1", "+5", "1.5", "abc"):
        with pytest.raises(ValueError, match="JOBRUNNER_SIGNUP_DAILY_LIMIT"):
            load_settings({**base, "JOBRUNNER_SIGNUP_DAILY_LIMIT": bad})


def test_signup_disabled_returns_404_before_csrf(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql, signup_enabled=False)
    c = TestClient(app)
    r = c.get("/ui/signup-enabled")
    assert r.status_code == 200 and r.json() == {"enabled": False}
    assert r.headers["cache-control"] == "private, no-store"
    assert c.get("/ui/signup").status_code == 404
    assert c.post("/ui/signup", data={"username": "bob", "password": "valid-password-1"}).status_code == 404
    assert "Create an account" not in c.get("/ui/login").text


def test_signup_flow_validation_role_injection_and_limits(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _make_app(
        tmp_path, fake_queue, fake_scheduler, fake_sql,
        signup_enabled=True, signup_daily_limit=2, client_ip_header="CF-Connecting-IP",
    )
    app.state.db.reserve_usernames(["reserved_name"], reason="manual")
    ip1 = {"CF-Connecting-IP": "203.0.113.10"}
    ip2 = {"CF-Connecting-IP": "203.0.113.11"}
    ip3 = {"CF-Connecting-IP": "203.0.113.12"}
    c = TestClient(app)
    assert c.get("/ui/signup-enabled").json() == {"enabled": True}
    assert "/ui/signup" in c.get("/ui/login").text

    # CSRF and Origin checks.
    assert c.post("/ui/signup", data={"username": "sam", "password": "valid-password-1", "confirm": "valid-password-1"}, headers=ip1).status_code == 403
    page = c.get("/ui/signup", headers=ip1)
    tok = _csrf(page.text)
    assert c.post(
        "/ui/signup",
        data={"username": "sam", "password": "valid-password-1", "confirm": "valid-password-1", "csrf_token": tok},
        headers={**ip1, "Origin": "http://evil.example"},
    ).status_code == 403

    # Body > 16 KiB rejected before parsing.
    oversized = "username=abc&email=" + ("a" * 17000)
    assert c.post(
        "/ui/signup",
        content=oversized,
        headers={**ip1, "Content-Type": "application/x-www-form-urlencoded"},
    ).status_code == 413

    # Password mismatch and bad email keep safe fields, never echo password.
    pw = "secret-password-999"
    bad_pw = c.post(
        "/ui/signup",
        data={"username": "sam", "email": "sam@example.com", "password": pw, "confirm": "other-password-1", "csrf_token": tok},
        headers=ip1,
    )
    assert bad_pw.status_code == 400 and "The passwords don&#39;t match." in bad_pw.text
    assert 'value="sam"' in bad_pw.text and pw not in bad_pw.text

    bad_email = c.post(
        "/ui/signup",
        data={"username": "sam", "email": "not-an-email", "password": pw, "confirm": pw, "csrf_token": tok},
        headers=ip1,
    )
    assert bad_email.status_code == 400 and "Enter a valid email address." in bad_email.text and pw not in bad_email.text

    # Reserved username and admin name are refused with exact message.
    taken = c.post(
        "/ui/signup",
        data={"username": "reserved_name", "password": pw, "confirm": pw, "csrf_token": tok},
        headers=ip1,
    )
    assert taken.status_code == 400 and "That username is taken." in taken.text

    # Attempts 4..9 are extra bad attempts; 10th succeeds; 11th from ip1 hits the 10/hour cap.
    for _ in range(6):
        assert c.post(
            "/ui/signup",
            data={"username": "admin", "password": pw, "confirm": pw, "csrf_token": tok},
            headers=ip1,
        ).status_code == 400
    assert c.post(
        "/ui/signup",
        data={"username": "sam2", "password": pw, "confirm": pw, "csrf_token": tok},
        headers=ip1,
        follow_redirects=False,
    ).status_code == 303  # 10th attempt succeeds and logs sam2 in!
    assert app.state.users.get("sam2").role == "viewer"  # role injection ignored even if supplied
    assert app.state.users.get("sam2").created_via == "signup"
    assert c.get("/ui/whoami").json() == {"user": "sam2", "role": "viewer", "predictions": False, "us_access": False}
    assert "chat_allowed" not in c.get("/ui/whoami").json()

    # Signed-in GET/POST signup redirects to dashboard home without switching.
    assert c.get("/ui/signup", follow_redirects=False).status_code == 303
    assert c.post("/ui/signup", data={"username": "other"}, follow_redirects=False).status_code == 303
    assert c.get("/ui/whoami").json()["user"] == "sam2"

    # Fresh browser on ip1 is blocked by the 10/hour per-client signup cap.
    c1_fresh = TestClient(app)
    throttled = _signup(c1_fresh, "sam_x", pw, headers=ip1)
    assert throttled.status_code == 429 and "Too many attempts. Try again in a few minutes." in throttled.text

    # Second client IP hits role injection ignored + tamper next ignored, then hits daily limit (even after deletion!).
    c2 = TestClient(app)
    r2 = _signup(
        c2, "sam3", pw,
        email="sam3@example.com",
        next_url="http://evil.example/",
        extra={"role": "admin"},
        headers=ip2,
    )
    assert r2.status_code == 303 and r2.headers["location"] == f"{UI_ORIGIN}/"
    assert app.state.users.get("sam3").role == "viewer"

    # Deleting sam3 reserves its name and does NOT refund daily cap!
    app.state.users.delete("sam3")
    assert app.state.db.is_username_reserved("sam3") is True
    c3 = TestClient(app)
    full = _signup(c3, "sam4", pw, headers=ip3)
    assert full.status_code == 429 and "Account creation is full for today." in full.text

    # Admin can still recreate deleted name (lifts reservation).
    app.state.users.create("sam3", "reader", "new-password-123")
    assert app.state.db.is_username_reserved("sam3") is False


def test_duplicate_signup_race_creates_only_one_account(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql, signup_enabled=True, signup_daily_limit=10)
    results = []

    def attempt(_):
        try:
            app.state.users.signup("racer1", "valid-password-1", None)
            return "ok"
        except Exception as exc:
            return type(exc).__name__

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(attempt, range(2)))
    assert sorted(results) == ["ValueError", "ok"] or results.count("ok") == 1


def test_profile_email_password_and_guards(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("alice", "viewer", "alice-password-1")
    c_ui = TestClient(app)
    c_other = TestClient(app)
    c_ws = TestClient(app)
    assert _login_ui(c_ui, "alice", "alice-password-1").status_code == 303
    assert _login_ui(c_other, "alice", "alice-password-1").status_code == 303
    app.state.users.set_role("alice", "reader")
    assert _login_ws(c_ws, "alice", "alice-password-1").status_code == 303
    app.state.users.set_role("alice", "viewer")

    # Missing scope header -> 401; missing/wrong expected user -> 412 (even on GET profile).
    assert c_ui.get("/api/me/profile").status_code == 401
    assert c_ui.get("/api/me/profile", headers={SESSION_SCOPE_HEADER: "workspace", EXPECTED_USER_HEADER: "alice"}).status_code == 401
    assert c_ui.get("/api/me/profile", headers=UI_HDR).status_code == 412
    assert c_ui.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "bob"}).status_code == 412

    prof = c_ui.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"})
    assert prof.status_code == 200
    assert prof.headers["cache-control"] == "private, no-store"
    assert prof.json() == {"username": "alice", "role": "viewer", "email": None, "access_request": None}

    # Write guard checks: content-type (415), X-Requested-With (403), Origin (403), unknown fields (422), size (413).
    hdrs = {**JSON_WRITE_HDR, EXPECTED_USER_HEADER: "alice"}
    assert c_ui.put("/api/me/email", content="x", headers={**hdrs, "Content-Type": "text/plain"}).status_code == 415
    assert c_ui.put("/api/me/email", json={"email": "a@b.com"}, headers={k: v for k, v in hdrs.items() if k != "X-Requested-With"}).status_code == 403
    assert c_ui.put("/api/me/email", json={"email": "a@b.com"}, headers={**hdrs, "Origin": "http://evil.example"}).status_code == 403
    assert c_ui.put("/api/me/email", json={"email": "a@b.com", "extra": "x"}, headers=hdrs).status_code == 422
    assert c_ui.put("/api/me/email", json={"email": 123}, headers=hdrs).status_code == 422
    assert c_ui.put("/api/me/email", content='{"email":"' + "a" * 17000 + '"}', headers=hdrs).status_code == 413

    # Email validation and update.
    assert c_ui.put("/api/me/email", json={"email": "bad"}, headers=hdrs).status_code == 400
    assert c_ui.put("/api/me/email", json={"email": " alice@example.com "}, headers=hdrs).json() == {"ok": True}
    assert c_ui.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"}).json()["email"] == "alice@example.com"
    assert "email" not in c_ui.get("/api/me", headers=UI_HDR).json()

    # Password change rotates only calling UI cookie; other device & workspace cookie invalidated.
    assert c_ui.post("/api/me/password", json={"current": "wrong-pass-123", "new": "new-password-123", "confirm": "new-password-123"}, headers=hdrs).status_code == 400
    assert c_ui.post("/api/me/password", json={"current": "alice-password-1", "new": "short", "confirm": "short"}, headers=hdrs).status_code == 400
    assert c_ui.post("/api/me/password", json={"current": "alice-password-1", "new": "new-password-123", "confirm": "mismatch-12345"}, headers=hdrs).status_code == 400
    changed = c_ui.post(
        "/api/me/password",
        json={"current": "alice-password-1", "new": "new-password-123", "confirm": "new-password-123"},
        headers=hdrs,
    )
    assert changed.status_code == 200 and changed.json() == {"ok": True}
    assert c_ui.get("/ui/whoami").status_code == 200
    assert c_other.get("/ui/whoami").status_code == 401
    assert c_ws.get("/api/whoami").status_code == 401

    # Admin profile is read-only.
    admin_ui = TestClient(app)
    assert _login_ui(admin_ui, "admin", TEST_PASSWORD).status_code == 303
    admin_hdrs = {**JSON_WRITE_HDR, EXPECTED_USER_HEADER: "admin"}
    assert admin_ui.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "admin"}).json() == {
        "username": "admin", "role": "admin", "email": None, "access_request": None
    }
    res = admin_ui.put("/api/me/email", json={"email": "a@example.com"}, headers=admin_hdrs)
    assert res.status_code == 403 and res.json()["detail"] == "The admin account is managed outside the dashboard."


@pytest.mark.parametrize("initial, higher", [("viewer", "writer"), ("reader", "contributor")])
def test_reader_plus_request_and_promotion(tmp_path, fake_queue, fake_scheduler, fake_sql, initial, higher):
    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("sample", initial, "sample-password-1")
    client = TestClient(app)
    assert _login_ui(client, "sample", "sample-password-1").status_code == 303
    headers = {**JSON_WRITE_HDR, EXPECTED_USER_HEADER: "sample"}
    assert client.put("/api/me/email", json={"email": "sample@example.com"}, headers=headers).status_code == 200

    def request(role):
        return client.post("/api/me/access-requests", json={"requested_role": role}, headers=headers)

    assert request("reader_plus").status_code == 200
    profile = client.get("/api/me/profile", headers=headers).json()
    assert profile["access_request"]["requested_role"] == "reader_plus"
    app.state.users.approve_access_request(profile["access_request"]["id"])
    me = client.get("/api/me", headers=UI_HDR).json()
    assert (me["role"], me["predictions"], me["us_access"]) == ("reader_plus", True, True)
    assert client.get("/api/me/profile", headers=headers).json()["role"] == "reader_plus"
    assert request("reader").status_code == request("reader_plus").status_code == 400
    assert request(higher).status_code == 200


def test_access_requests_lifecycle_admin_approval_and_escaping(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("alice", "viewer", "alice-password-1")
    u = TestClient(app)
    assert _login_ui(u, "alice", "alice-password-1").status_code == 303
    hdrs = {**JSON_WRITE_HDR, EXPECTED_USER_HEADER: "alice"}

    # Admin workspace session.
    adm = TestClient(app)
    assert _login_ws(adm, "admin", TEST_PASSWORD).status_code == 303
    adm_csrf = _csrf(adm.get("/users").text)

    # Empty badge at 0.
    assert adm.get("/partials/access-pending").text == ""
    assert u.get("/partials/access-pending", follow_redirects=False).status_code == 303

    # Requires email first and strictly higher role.
    r = u.post("/api/me/access-requests", json={"requested_role": "reader", "reason": "need charts"}, headers=hdrs)
    assert r.status_code == 400 and r.json()["detail"] == "Add an email address first."
    assert u.put("/api/me/email", json={"email": "alice@example.com"}, headers=hdrs).status_code == 200
    assert u.post("/api/me/access-requests", json={"requested_role": "viewer"}, headers=hdrs).status_code == 400
    assert u.post("/api/me/access-requests", json={"requested_role": "admin"}, headers=hdrs).status_code == 400
    assert u.post("/api/me/access-requests", json={"requested_role": "reader", "reason": "x" * 501}, headers=hdrs).status_code == 400

    # Create pending request with HTML payload to verify escaping.
    assert u.post(
        "/api/me/access-requests",
        json={"requested_role": "contributor", "reason": "<script>alert(1)</script>"},
        headers=hdrs,
    ).status_code == 200
    # Second pending request refused.
    assert u.post("/api/me/access-requests", json={"requested_role": "reader"}, headers=hdrs).status_code == 409
    # Changing email while pending refused.
    e_chg = u.put("/api/me/email", json={"email": "other@example.com"}, headers=hdrs)
    assert e_chg.status_code == 409 and e_chg.json()["detail"] == "Withdraw your request before changing email."

    prof = u.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"}).json()
    req_id = prof["access_request"]["id"]
    assert isinstance(req_id, str) and req_id.isdigit()
    assert prof["access_request"]["status"] == "pending"

    # Admin sees escaped reason, unverified label, warning, and badge count.
    badge = adm.get("/partials/access-pending").text
    assert "(1" in badge
    users_html = adm.get("/users").text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in users_html
    assert "<script>alert(1)</script>" not in users_html
    assert "unverified" in users_html.lower()
    assert "verify the person" in users_html.lower()

    # Withdraw requires empty object.
    assert u.post(f"/api/me/access-requests/{req_id}/withdraw", json={"x": 1}, headers=hdrs).status_code == 422
    assert u.post(f"/api/me/access-requests/{req_id}/withdraw", json={}, headers=hdrs).status_code == 200
    assert u.post(f"/api/me/access-requests/{req_id}/withdraw", json={}, headers=hdrs).status_code == 409
    # Stale approve returns 409 Users HTML.
    stale_app = adm.post(f"/users/access-requests/{req_id}/approve", data={"csrf_token": adm_csrf}, follow_redirects=False)
    assert stale_app.status_code == 409 and "This request is no longer pending." in stale_app.text

    # New request approved by admin grants EXACT requested role without ending session.
    assert u.post("/api/me/access-requests", json={"requested_role": "writer", "reason": "jobs"}, headers=hdrs).status_code == 200
    req_id2 = u.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"}).json()["access_request"]["id"]
    ok = adm.post(f"/users/access-requests/{req_id2}/approve", data={"csrf_token": adm_csrf}, follow_redirects=False)
    assert ok.status_code == 303 and ok.headers["location"] == "/users"
    assert u.get("/ui/whoami").json()["role"] == "writer"
    assert adm.get("/partials/access-pending").text == ""

    # Manual role change cancels a pending request.
    assert u.post("/api/me/access-requests", json={"requested_role": "contributor"}, headers=hdrs).status_code == 200
    req_id3 = u.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"}).json()["access_request"]["id"]
    assert adm.post("/users/alice/role", data={"role": "reader", "csrf_token": adm_csrf}, follow_redirects=False).status_code == 303
    prof3 = u.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"}).json()
    assert prof3["access_request"]["status"] == "cancelled"
    assert adm.post(f"/users/access-requests/{req_id3}/approve", data={"csrf_token": adm_csrf}).status_code == 409

    # Reject flow.
    assert u.post("/api/me/access-requests", json={"requested_role": "writer"}, headers=hdrs).status_code == 200
    req_id4 = u.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"}).json()["access_request"]["id"]
    assert adm.post(f"/users/access-requests/{req_id4}/reject", data={"csrf_token": adm_csrf}, follow_redirects=False).status_code == 303
    assert u.get("/api/me/profile", headers={**UI_HDR, EXPECTED_USER_HEADER: "alice"}).json()["access_request"]["status"] == "rejected"


@pytest.mark.parametrize("path", ["/login", "/switch-account", "/ui/login"])
def test_busy_login_does_not_clear_prior_failures(path, tmp_path, fake_queue, fake_scheduler, fake_sql, monkeypatch):
    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("alice", "reader", "alice-password-1")
    c = TestClient(app)
    tok = _csrf(c.get(path).text)
    for _ in range(4):
        r = c.post(path, data={"username": "alice", "password": "wrong-password-1", "csrf_token": tok}, follow_redirects=False)
        assert r.status_code == 401

    def raise_busy(_u, _p):
        raise PasswordBusyError()

    orig_auth = app.state.users.authenticate_for_session
    monkeypatch.setattr(app.state.users, "authenticate_for_session", raise_busy)
    busy = c.post(path, data={"username": "alice", "password": "wrong-password-1", "csrf_token": tok}, follow_redirects=False)
    assert busy.status_code == 429

    monkeypatch.setattr(app.state.users, "authenticate_for_session", orig_auth)
    fifth = c.post(path, data={"username": "alice", "password": "wrong-password-1", "csrf_token": tok}, follow_redirects=False)
    assert fifth.status_code == 401
    sixth = c.post(path, data={"username": "alice", "password": "alice-password-1", "csrf_token": tok}, follow_redirects=False)
    assert sixth.status_code == 429


def test_busy_password_change_does_not_clear_prior_failures(tmp_path, fake_queue, fake_scheduler, fake_sql, monkeypatch):
    app = _make_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("alice", "reader", "alice-password-1")

    # /api/me/password
    c_ui = TestClient(app)
    assert _login_ui(c_ui, "alice", "alice-password-1").status_code == 303
    hdrs = {**JSON_WRITE_HDR, EXPECTED_USER_HEADER: "alice"}
    for _ in range(4):
        assert c_ui.post(
            "/api/me/password",
            json={"current": "wrong-password-1", "new": "new-password-123", "confirm": "new-password-123"},
            headers=hdrs,
        ).status_code == 400

    orig = app.state.users.verify_current_and_change_password

    def raise_busy(*args, **kwargs):
        raise PasswordBusyError()

    monkeypatch.setattr(app.state.users, "verify_current_and_change_password", raise_busy)
    assert c_ui.post(
        "/api/me/password",
        json={"current": "wrong-password-1", "new": "new-password-123", "confirm": "new-password-123"},
        headers=hdrs,
    ).status_code == 429
    monkeypatch.setattr(app.state.users, "verify_current_and_change_password", orig)
    assert c_ui.post(
        "/api/me/password",
        json={"current": "wrong-password-1", "new": "new-password-123", "confirm": "new-password-123"},
        headers=hdrs,
    ).status_code == 400
    assert c_ui.post(
        "/api/me/password",
        json={"current": "alice-password-1", "new": "new-password-123", "confirm": "new-password-123"},
        headers=hdrs,
    ).status_code == 429

    # /account/password
    app.state.login_limiter._failures.clear()
    c_ws = TestClient(app)
    assert _login_ws(c_ws, "alice", "alice-password-1").status_code == 303
    ws_csrf = _csrf(c_ws.get("/account").text)
    for _ in range(4):
        assert c_ws.post(
            "/account/password",
            data={"current": "wrong-password-1", "new": "new-password-123", "confirm": "new-password-123", "csrf_token": ws_csrf},
        ).status_code == 400
    monkeypatch.setattr(app.state.users, "verify_current_and_change_password", raise_busy)
    assert c_ws.post(
        "/account/password",
        data={"current": "wrong-password-1", "new": "new-password-123", "confirm": "new-password-123", "csrf_token": ws_csrf},
    ).status_code == 429
    monkeypatch.setattr(app.state.users, "verify_current_and_change_password", orig)
    assert c_ws.post(
        "/account/password",
        data={"current": "wrong-password-1", "new": "new-password-123", "confirm": "new-password-123", "csrf_token": ws_csrf},
    ).status_code == 400
    assert c_ws.post(
        "/account/password",
        data={"current": "alice-password-1", "new": "new-password-123", "confirm": "new-password-123", "csrf_token": ws_csrf},
    ).status_code == 429
