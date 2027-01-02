import base64
import json
import re

import pytest
from fastapi.responses import PlainTextResponse
from itsdangerous import TimestampSigner

from jobrunner.auth import make_need, require_csrf, require_csrf_unless_token, require_ui_csrf
from jobrunner.db import RunRow, StepRow
from jobrunner.platform.routes import require_json_write
from jobrunner.tracking import _require_tracking_write
from jobrunner.users import ROLES
from tests.jobrunner.web_helpers import api_routes

TEST_PASSWORD = "test-password-123"
_CSRF_RE = re.compile(r'name="csrf-token" content="([^"]+)"')  # as in conftest


def _finished_run(db, settings, run_id, log_text, status="SUCCEEDED"):
    log = settings.logs_dir / f"{run_id}.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text(log_text, encoding="utf-8")
    db.insert_run(RunRow(id=run_id, job_id="qa_checks", params={}, status=status, trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(log),
                         started_at="2026-12-02T13:30:01+00:00", finished_at="2026-12-02T13:30:09+00:00",
                         exit_code=0))


def test_csp_allows_framing_jupyter_only(logged_in):
    csp = logged_in.get("/").headers["Content-Security-Policy"]
    assert "frame-src http://localhost:8888" in csp
    assert "frame-ancestors 'none'" in csp  # the app itself still can't be framed


def test_pages_require_login(client):
    r = client.get("/", follow_redirects=False)
    assert (r.status_code, r.headers["location"]) == (303, "/login")


def test_api_status_requires_login(client):
    assert client.get("/api/status").status_code == 401


def test_health_is_public(client):
    assert client.get("/api/health").json() == {"ok": True}


def test_login_rate_limited_after_five_failures(client, login):
    for _ in range(5):
        assert login(client, password="wrong-password").status_code == 401
    assert login(client, password="wrong-password").status_code == 429


def test_post_without_csrf_is_forbidden(logged_in):
    assert logged_in.post("/jobs/qa_checks/run").status_code == 403


def test_run_enqueues_normalised_params(logged_in, fake_queue, post_with_csrf):
    r = post_with_csrf(logged_in, "/jobs/pipeline_daily/run", {"tickers": "reliance.ns, ^nsei", "skip_news": "on"})
    assert r.status_code in (200, 303)
    assert fake_queue.enqueued == [("pipeline_daily", {"tickers": "RELIANCE.NS,^NSEI", "skip_news": "on"}, "manual")]


def test_invalid_params_return_400_and_nothing_queued(logged_in, fake_queue, post_with_csrf):
    r = post_with_csrf(logged_in, "/jobs/pipeline_daily/run", {"tickers": "RELIANCE.NS;rm -rf /"})
    assert r.status_code == 400 and fake_queue.enqueued == []


def test_settings_page_hides_secret_values(logged_in, monkeypatch):
    monkeypatch.setenv("NEWSAPI_KEY", "sekret-123")
    html = logged_in.get("/settings").text
    assert "NEWSAPI_KEY" in html and "sekret-123" not in html and TEST_PASSWORD not in html


def test_run_page_escapes_log_html(logged_in, db, settings):
    _finished_run(db, settings, "r1", "<script>alert(1)</script>\n")
    html = logged_in.get("/runs/r1").text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html and "<script>alert(1)" not in html


def test_stream_sends_lines_then_done(logged_in, fake_queue, db, settings):
    _finished_run(db, settings, "r2", "a\nb\n")
    fake_queue.lines = ["a", "b"]
    body = logged_in.get("/runs/r2/stream").text
    assert body == "data: a\n\ndata: b\n\nevent: done\ndata: SUCCEEDED\n\n"


def test_main_pages_render_for_a_logged_in_user(logged_in, db, settings):
    _finished_run(db, settings, "r3", "ok\n")
    for path in ("/", "/partials/jobs", "/runs", "/runs/r3", "/schedules", "/tables", "/settings"):
        r = logged_in.get(path)
        assert r.status_code == 200, path
    assert "FINAIMINE" in logged_in.get("/").text


def test_runs_page_shows_start_and_end_times(logged_in, db, settings):
    _finished_run(db, settings, "r4", "ok\n")
    page = logged_in.get("/runs").text
    assert '<th title="IST">Started</th><th title="IST">Ended</th>' in page
    assert "02 Dec 19:00:01" in page and "02 Dec 19:00:09" in page  # 13:30 UTC in IST


def test_unknown_run_is_404(logged_in):
    assert logged_in.get("/runs/nope").status_code == 404


# --------------------------------------------------------------------------- run targets (NEW_PLAN_04)

def _target_run(db, settings, run_id, job_id, status="SUCCEEDED", **extra):
    db.insert_run(RunRow(id=run_id, job_id=job_id, params={}, status=status, trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / f"{run_id}.log"),
                         **extra))


def test_runs_page_names_pipelines_and_notebooks(logged_in, db, settings):
    pid = db.save_pipeline(None, "My mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    _target_run(db, settings, "run0000000p1", f"pipeline:{pid}")
    _target_run(db, settings, "run0000000n1", "notebook:My work/a b.ipynb", status="FAILED")
    _target_run(db, settings, "run0000000s1", "qa_checks", status="SKIPPED", parent_run_id="run0000000p1",
                step_index=0)
    page = logged_in.get("/runs").text
    assert "My mine" in page and "a b.ipynb" in page
    assert "run0000000s1" not in page  # steps show on their pipeline's run, not in the list
    assert '<optgroup label="Your pipelines">' in page


def test_runs_filter_accepts_any_target(logged_in, db, settings):
    _target_run(db, settings, "run0000000n1", "notebook:My work/a b.ipynb")
    _target_run(db, settings, "run0000000j1", "qa_checks")
    page = logged_in.get("/runs", params={"job": "notebook:My work/a b.ipynb"}).text
    assert "run0000000n1" in page and "run0000000j1" not in page
    assert logged_in.get("/runs", params={"job": "../../etc"}).status_code == 200  # ignored, not an error


def test_skipped_status_has_a_label(logged_in, db, settings):
    _target_run(db, settings, "run0000000s1", "qa_checks", status="SKIPPED")
    page = logged_in.get("/runs/run0000000s1").text
    assert "Skipped" in page


def test_status_bar_shows_the_pipeline_step(logged_in, db, settings, fake_queue):
    pid = db.save_pipeline(None, "My mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    _target_run(db, settings, "run0000000p1", f"pipeline:{pid}", status="RUNNING")
    fake_queue.current_run_id = "run0000000p1"
    fake_queue.current_step = (2, 4, "Gold")
    assert "My mine · step 2/4" in logged_in.get("/partials/status").text


# --------------------------------------------------------------------------- usernames and need() (NEW_PLAN_05)

def test_login_needs_the_username(client):
    page = client.get("/login"); token = _CSRF_RE.search(page.text).group(1)
    r = client.post("/login", data={"password": TEST_PASSWORD, "csrf_token": token}, follow_redirects=False)
    assert r.status_code == 401 and "Wrong username or password." in r.text


def test_login_username_ignores_case_and_spaces(client, login):
    assert login(client, username=" Admin ").status_code == 303


def test_wrong_username_gets_the_same_message(client, login):
    assert "Wrong username or password." in login(client, username="nobody").text


def test_login_replaces_the_session(client, login):
    before = _CSRF_RE.search(client.get("/login").text).group(1)
    login(client)
    assert _CSRF_RE.search(client.get("/").text).group(1) != before


def test_old_one_password_cookie_is_logged_out(client, settings):
    data = base64.b64encode(json.dumps({"user": "admin"}).encode())
    client.cookies.set("finaimine_session", TimestampSigner(settings.secret_key).sign(data).decode())
    assert client.get("/", follow_redirects=False).headers["location"] == "/login"


def test_whoami(client, client_as):
    assert client.get("/api/whoami").status_code == 401
    assert client_as("admin").get("/api/whoami").json() == {"user": "admin", "role": "admin", "us_access": True}
    assert client_as("writer").get("/api/whoami").json() == {"user": "writer1", "role": "writer", "us_access": True}


def test_revoked_session_htmx_poll_redirects_to_login(app, client_as):
    c = client_as("writer")
    app.state.users.set_password("writer1", "a-new-password-1")
    r = c.get("/partials/status", headers={"HX-Request": "true"})
    assert (r.status_code, r.headers["HX-Redirect"]) == (204, "/login")


def test_top_bar_shows_user_and_role(logged_in):
    assert "admin · Admin" in logged_in.get("/").text


def test_login_page_sends_a_logged_in_user_home(logged_in):
    assert logged_in.get("/login", follow_redirects=False).headers["location"] == "/"


def test_every_route_goes_through_need(app):
    public = {"/api/health", "/login", "/switch-account", "/api/whoami", "/ui/whoami", "/ui/login", "/ui/switch",
              "/ui/signup-enabled", "/ui/signup"}
    strict_profile_writes = {
        "/api/me/email",
        "/api/me/password",
        "/api/me/access-requests",
        "/api/me/access-requests/{request_id}/withdraw",
        "/api/me/portfolios",
        "/api/me/portfolios/{portfolio_id}/holdings",
        "/api/me/portfolios/{portfolio_id}/rename",
        "/api/me/portfolios/{portfolio_id}/delete",
        "/api/me/holdings/match",
        "/api/me/holdings/track",
    }
    for route in api_routes(app.routes):
        deps = [d.dependency for d in route.dependencies]
        roles = [getattr(d, "required_role", None) for d in deps]
        if route.path in public:
            assert not any(roles), route.path
        else:
            assert roles[0] in ROLES, route.path
        if route.methods & {"POST", "PUT", "PATCH", "DELETE"}:
            # Only the API routes that take tokens may skip CSRF, and only for a token request.
            # JSON platform/tracking writes enforce explicit JSON + Origin (and custom header for tracking/profile).
            if route.path == "/api/me/state/{key:path}" and "PUT" in route.methods:
                assert require_json_write in deps, route.path
            elif route.path in strict_profile_writes:
                assert any(getattr(d, "__name__", "") == "require_strict_json_write" for d in deps), route.path
            elif route.path == "/api/funds/calculator/nav":  # writes only the public NAV cache
                assert any(getattr(d, "__name__", "") == "_require_json_write" for d in deps), route.path
            elif route.path == "/api/tracking/requests" and "POST" in route.methods:
                assert _require_tracking_write in deps, route.path
            elif route.path in {"/ui/login", "/ui/logout"}:
                assert require_ui_csrf in deps, route.path
            elif route.path == "/ui/signup":
                continue
            else:
                token_route = getattr(deps[0], "allows_token", False)
                assert (require_csrf_unless_token if token_route else require_csrf) in deps, route.path


READER_NEEDS_WRITER = "Your role (Reader) can't do this. Ask the admin for Writer access."


@pytest.fixture
def guarded(app):
    """Throwaway routes above reader, so the 403 answers are tested apart from the real routes."""
    need = make_need(app.state.users)

    def ok():
        return PlainTextResponse("ok")

    app.add_api_route("/x/writer", ok, dependencies=need("writer"))
    app.add_api_route("/api/x/writer", ok, dependencies=need("writer"))
    app.add_api_route("/x/admin", ok, dependencies=need("admin"))
    app.add_api_route("/x/writer", ok, methods=["POST"], dependencies=need("writer", csrf=True))
    return app


def test_role_too_low_gets_a_page_a_toast_or_json(guarded, client_as):
    c = client_as("reader")
    page = c.get("/x/writer")
    assert page.status_code == 403 and READER_NEEDS_WRITER in page.text and "reader1 · Reader" in page.text
    htmx = c.get("/x/writer", headers={"HX-Request": "true"})
    assert htmx.status_code == 403 and json.loads(htmx.headers["HX-Trigger"]) == {"showToast": READER_NEEDS_WRITER}
    api = c.get("/api/x/writer")
    assert (api.status_code, api.json()) == (403, {"detail": READER_NEEDS_WRITER})
    assert client_as("writer").get("/x/writer").text == "ok"


def test_admin_only_routes_say_so(guarded, client_as):
    r = client_as("contributor").get("/x/admin")
    assert r.status_code == 403 and "Only the admin can do this." in r.text
    assert client_as("admin").get("/x/admin").text == "ok"


def test_need_checks_login_and_role_before_csrf(guarded, client, client_as):
    assert client.post("/x/writer", follow_redirects=False).headers["location"] == "/login"
    assert READER_NEEDS_WRITER in client_as("reader").post("/x/writer").text
    w = client_as("writer")
    assert "CSRF" in w.post("/x/writer").text
    assert w.post("/x/writer", headers={"X-CSRF-Token": w.csrf}).text == "ok"


def test_runs_page_refresh_keeps_the_filters_and_says_what_is_running(logged_in, db, settings):
    assert "Nothing is running" in logged_in.get("/runs").text
    _target_run(db, settings, "run0000000a1", "qa_checks", status="RUNNING")
    _target_run(db, settings, "run0000000a2", "qa_checks", status="QUEUED")
    page = logged_in.get("/runs", params={"job": "qa_checks", "status": "RUNNING"}).text
    assert "2 running or waiting" in page
    assert 'hx-get="/runs?job=qa_checks&amp;status=RUNNING&amp;page=1"' in page
    assert 'hx-select="#runs-list"' in page and page.count('id="runs-list"') == 1


def test_schedules_page_says_what_waits_and_why(logged_in, db, fake_scheduler):
    waiting = db.insert_schedule("Nightly", "pipeline_daily", "0 19 * * *", {})
    db.insert_schedule("Weekly", "delta_maintenance", "0 8 * * sun", {})
    page = logged_in.get("/schedules").text
    assert "Waiting" not in page
    fake_scheduler.waits = ("no internet connection", frozenset({waiting}))
    page = logged_in.get("/schedules").text
    assert "Waiting to start: no internet connection." in page
    rows = {name: page.split(f"<td>{name}", 1)[1].split("</tr>", 1)[0] for name in ("Nightly", "Weekly")}
    assert "◌</span> Waiting" in rows["Nightly"] and "Waiting" not in rows["Weekly"]
