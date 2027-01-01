import dataclasses
import json
import re

import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from jobrunner import notebooks as nbs
from jobrunner.auth import WRONG_LOGIN_MSG
from jobrunner.db import RunRow, StepRow
from jobrunner.ui_session import UI_SESSION_COOKIE
from jobrunner.users import CurrentUser, sees_us

@pytest.fixture
def settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    return dataclasses.replace(settings, notebooks_dir=nb)


PUBLIC = {
    ("GET", "/api/health"),
    ("GET", "/login"),
    ("POST", "/login"),
    ("GET", "/switch-account"),
    ("POST", "/switch-account"),
    ("GET", "/api/whoami"),
    ("GET", "/ui/whoami"),
    ("GET", "/ui/login"),
    ("GET", "/ui/switch"),
    ("POST", "/ui/login"),
    ("GET", "/ui/signup-enabled"),
    ("GET", "/ui/signup"),
    ("POST", "/ui/signup"),
}
V, R, W, C, A = "viewer", "reader", "writer", "contributor", "admin"
# Explicit allowlist: adding any new viewer route fails the test until added here.
VIEWER_ROUTES = frozenset({
    ("GET", "/ui/csrf"),
    ("POST", "/ui/logout"),
    ("POST", "/logout"),
    ("GET", "/api/me"),
    ("GET", "/api/me/state/{key:path}"),
    ("PUT", "/api/me/state/{key:path}"),
    ("GET", "/api/me/profile"),
    ("PUT", "/api/me/email"),
    ("POST", "/api/me/password"),
    ("POST", "/api/me/access-requests"),
    ("POST", "/api/me/access-requests/{request_id}/withdraw"),
    ("GET", "/api/me/portfolios"),
    ("POST", "/api/me/portfolios"),
    ("GET", "/api/me/portfolios/{portfolio_id}"),
    ("POST", "/api/me/portfolios/{portfolio_id}/holdings"),
    ("POST", "/api/me/portfolios/{portfolio_id}/rename"),
    ("POST", "/api/me/portfolios/{portfolio_id}/delete"),
    ("POST", "/api/me/holdings/match"),
    ("POST", "/api/me/holdings/track"),
    ("GET", "/api/market/overview"),
    ("GET", "/api/search"),
    ("GET", "/api/stocks"),
    ("GET", "/api/stocks/{symbol}"),
    ("GET", "/api/stocks/{symbol}/history"),
    ("GET", "/api/stocks/{symbol}/intraday"),
    ("GET", "/api/index/nifty50/history"),
    ("GET", "/api/index/sp500/history"),  # and US access (test_us_platform_api.py)
    ("GET", "/api/news"),
    ("GET", "/api/funds"),
    ("GET", "/api/funds/{code}"),
    ("GET", "/api/funds/{code}/nav"),
    ("GET", "/api/funds/calculator/search"),
    ("POST", "/api/funds/calculator/nav"),
    ("GET", "/api/stocks/{symbol}/shareholding"),
    ("GET", "/api/stocks/{symbol}/financial-performance"),
    ("GET", "/api/stocks/{symbol}/scores"),
    ("GET", "/api/tracking/search"),
    ("GET", "/api/tracking/requests"),
    ("POST", "/api/tracking/requests"),
    ("GET", "/api/predictions/board"),
    ("GET", "/api/predictions/latest"),
    ("GET", "/api/predictions/stocks/{symbol}"),
})
EXPECTED_ROLES = {
    ("GET", "/wiki"): R, ("GET", "/api/wiki"): R,
    ("GET", "/workspace-assistant"): R, ("POST", "/api/assistant/ask"): R,
    ("GET", "/tracking-requests"): R, ("GET", "/partials/tracking-pending"): R,
    ("POST", "/tracking-requests/bulk"): C,
    ("POST", "/tracking-requests/{symbol}/enable"): C,
    **{("GET", p): R for p in ["/", "/partials/jobs", "/partials/status", "/runs", "/runs/{run_id}",
        "/runs/{run_id}/partials/header", "/runs/{run_id}/stream", "/schedules", "/settings", "/api/status",
        "/tables", "/tables/{name}/preview", "/tables/{name}/schema", "/tables/{name}/history",
        "/tables/{name}/ddl", "/jobs/{job_id}/notebook", "/jobs/{job_id}/notebook.ipynb", "/notebooks",
        "/notebooks/export", "/notebooks/export.zip", "/storage/warehouse", "/storage/notebooks",
        "/runs/{run_id}/output", "/pipelines", "/pipelines/{pipeline_id}", "/pipelines/{pipeline_id}/steps", "/pipelines/builtin/{job_id}",
        "/runs/{run_id}/partials/steps",
        "/sql", "/sql/results/{qid}.csv", "/sql/results/{qid}", "/sql/history", "/partials/sql-status",
        "/account", "/config", "/config/{name}/history/{version}"]},
    ("GET", "/ui/csrf"): V,
    **{("POST", p): V for p in ["/logout", "/ui/logout"]},
    **{("POST", p): R for p in ["/sql/run", "/sql/cancel/{qid}", "/sql/history/clear", "/account/password",
        "/config/{name}/validate"]},
    **{("POST", p): W for p in ["/jobs/{job_id}/run", "/runs/{run_id}/cancel", "/notebooks/run",
        "/pipelines/{pipeline_id}/run", "/schedules/{schedule_id}/run-now", "/config/state/{source}/reset"]},
    **{("POST", p): C for p in ["/schedules", "/schedules/{schedule_id}", "/pipelines", "/pipelines/{pipeline_id}",
        "/pipelines/{pipeline_id}/delete", "/pipelines/{pipeline_id}/steps", "/notebooks/new",
        "/notebooks/folders", "/notebooks/import", "/jobs/{job_id}/notebook/copy", "/config/{name}",
        "/config/{name}/restore/{version}"]},
    ("GET", "/pipelines/new"): C, ("GET", "/notebooks/open"): C,
    ("GET", "/users"): A,
    ("GET", "/partials/access-pending"): A,
    **{("GET", p): R for p in ["/api/config", "/api/config/{name}", "/api/config/{name}/history", "/api/state",
        "/api/state/{source}"]},
    ("PUT", "/api/config/{name}"): C, ("POST", "/api/config/{name}/restore/{version}"): C,
    ("POST", "/api/state/{source}/reset"): W,
    **{("GET", p): V for p in ["/api/me", "/api/me/state/{key:path}", "/api/me/profile", "/api/market/overview", "/api/search",
        "/api/stocks", "/api/stocks/{symbol}", "/api/stocks/{symbol}/history", "/api/stocks/{symbol}/intraday", "/api/index/nifty50/history", "/api/index/sp500/history",
        "/api/stocks/{symbol}/shareholding", "/api/stocks/{symbol}/financial-performance", "/api/stocks/{symbol}/scores",
        "/api/news", "/api/funds", "/api/funds/{code}", "/api/funds/{code}/nav", "/api/funds/calculator/search",
        "/api/tracking/search", "/api/tracking/requests",
        "/api/predictions/board", "/api/predictions/latest", "/api/predictions/stocks/{symbol}"]},
    ("PUT", "/api/me/state/{key:path}"): V,
    ("PUT", "/api/me/email"): V,
    ("POST", "/api/me/password"): V,
    ("POST", "/api/me/access-requests"): V,
    ("POST", "/api/me/access-requests/{request_id}/withdraw"): V,
    ("GET", "/api/me/portfolios"): V,
    ("POST", "/api/me/portfolios"): V,
    ("GET", "/api/me/portfolios/{portfolio_id}"): V,
    ("POST", "/api/me/portfolios/{portfolio_id}/holdings"): V,
    ("POST", "/api/me/portfolios/{portfolio_id}/rename"): V,
    ("POST", "/api/me/portfolios/{portfolio_id}/delete"): V,
    ("POST", "/api/me/holdings/match"): V,
    ("POST", "/api/me/holdings/track"): V,
    ("POST", "/api/tracking/requests"): V,
    ("POST", "/api/funds/calculator/nav"): V,
    **{("POST", p): A for p in ["/users", "/users/{username}/role", "/users/{username}/password",
        "/users/{username}/disable", "/users/{username}/delete", "/users/tokens", "/users/tokens/{name}/revoke",
        "/users/access-requests/{request_id}/approve", "/users/access-requests/{request_id}/reject"]},
}


def _api_routes(routes):
    """Yield every APIRoute, recursing into FastAPI's lazy _IncludedRouter wrappers."""
    for route in routes:
        inner = getattr(route, "original_router", None)
        if inner is not None:
            yield from _api_routes(inner.routes)
        elif isinstance(route, APIRoute):
            yield route


def declared_roles(app):
    out = {}
    for route in _api_routes(app.routes):
        roles = [getattr(d.dependency, "required_role", None) for d in route.dependencies]
        for method in route.methods:
            out[(method, route.path)] = next((r for r in roles if r), None)
    return out


def test_every_route_declares_the_expected_role(app):
    declared = declared_roles(app)
    assert {k: v for k, v in declared.items() if k not in PUBLIC} == EXPECTED_ROLES
    assert {k for k, v in declared.items() if v == V} == VIEWER_ROUTES
    assert all(declared[k] is None for k in PUBLIC)


def _sample_path(path):
    values = {
        "{run_id}": "r1",
        "{job_id}": "qa_checks",
        "{schedule_id}": "1",
        "{pipeline_id}": "1",
        "{name}": "universe",
        "{version}": "1",
        "{source}": "prices",
        "{qid}": "q1",
        "{username}": "reader1",
        "{symbol}": "TCS.NS",
        "{request_id}": "1",
    }
    for key, value in values.items():
        path = path.replace(key, value)
    return path


def test_reader_plus_route_permissions(app, client_as):
    reader, plus, writer = [CurrentUser(role, role, False, role) for role in (R, "reader_plus", W)]
    client = client_as("reader_plus")
    assert client.get("/api/whoami").json() == {"user": "reader_plus1", "role": "reader_plus", "us_access": True}
    for (method, path), required in declared_roles(app).items():
        if required is None:
            assert (method, path) in PUBLIC
            continue
        assert plus.can(required) == reader.can(required), path
        if method == "GET":
            assert (plus.can(required) and sees_us(plus)) == (writer.can(required) and sees_us(writer)), path
        if not reader.can(required):
            for market in ("in", "us"):
                response = client.request(method, _sample_path(path), params={"market": market},
                                          headers={"X-CSRF-Token": client.csrf}, follow_redirects=False)
                assert response.status_code == 403, (method, path, market, response.text[:100])


def test_viewer_gets_403_on_every_non_viewer_route(app, client_as):
    demoted = client_as("reader")
    app.state.users.set_role("reader1", "viewer")
    headers = {"X-CSRF-Token": demoted.csrf}
    non_viewer = sorted(k for k in EXPECTED_ROLES if k not in VIEWER_ROUTES)
    assert non_viewer
    for method, route_path in non_viewer:
        url = _sample_path(route_path)
        r = demoted.request(method, url, headers=headers, follow_redirects=False)
        assert r.status_code == 403, f"{method} {route_path} -> {r.status_code}: {r.text[:200]}"
        assert ("Your role (Viewer) can't do this." in r.text
                or "Only the admin can do this." in r.text), f"{method} {route_path}: {r.text[:200]}"


def test_viewer_workspace_login_and_switch_are_refused_without_leaking_or_counting_as_failure(app, client_as):
    app.state.users.create("viewer1", "viewer", "viewer-password-1")

    anon = TestClient(app)
    csrf = re.search(r'name="csrf_token" value="([^"]+)"', anon.get("/login").text).group(1)
    # Wrong password returns the normal 401 message (never reveals dashboard-only status) and counts as a failure.
    for _ in range(4):
        bad = anon.post("/login", data={"username": "viewer1", "password": "wrong-password-1", "csrf_token": csrf},
                        follow_redirects=False)
        assert bad.status_code == 401 and WRONG_LOGIN_MSG in bad.text
        assert "dashboard" not in bad.text.lower()
    # Correct password is 403 with plain message, no workspace session created, and resets the limiter (not a failed attempt).
    refused = anon.post("/login", data={"username": "viewer1", "password": "viewer-password-1", "csrf_token": csrf},
                        follow_redirects=False)
    assert refused.status_code == 403 and "This account can only use the dashboard." in refused.text
    assert "set-cookie" not in refused.headers
    assert anon.get("/api/whoami").status_code == 401
    # Limiter was reset: another bad attempt is 401, not 429.
    after = anon.post("/login", data={"username": "viewer1", "password": "wrong-password-1", "csrf_token": csrf},
                      follow_redirects=False)
    assert after.status_code == 401

    # /switch-account keeps an existing reader session intact and refuses viewer with 403.
    reader = client_as("reader")
    sw_csrf = re.search(r'name="csrf_token" value="([^"]+)"', reader.get("/switch-account").text).group(1)
    sw_refused = reader.post(
        "/switch-account",
        data={"username": "viewer1", "password": "viewer-password-1", "csrf_token": sw_csrf, "next": "/sql"},
        follow_redirects=False,
    )
    assert sw_refused.status_code == 403 and "This account can only use the dashboard." in sw_refused.text
    assert reader.get("/api/whoami").json() == {"user": "reader1", "role": "reader", "us_access": False}

    # Demoted reader can still log out via workspace /logout.
    app.state.users.set_role("reader1", "viewer")
    assert reader.post("/logout", headers={"X-CSRF-Token": reader.csrf}, follow_redirects=False).status_code == 303
    assert reader.get("/api/whoami").status_code == 401

    # Viewer CAN sign in to /ui/login and use /ui/csrf and /ui/logout.
    ui_csrf_form = re.search(r'name="csrf_token" value="([^"]+)"', anon.get("/ui/login").text).group(1)
    ui_in = anon.post(
        "/ui/login",
        data={"username": "viewer1", "password": "viewer-password-1", "csrf_token": ui_csrf_form},
        follow_redirects=False,
    )
    assert ui_in.status_code in (200, 303) and UI_SESSION_COOKIE in anon.cookies
    assert anon.get("/ui/whoami").json() == {"user": "viewer1", "role": "viewer", "predictions": False, "us_access": False}
    token = anon.get("/ui/csrf").json()["csrf_token"]
    assert anon.post("/ui/logout", headers={"X-CSRF-Token": token, "Accept": "application/json"}).status_code == 200
    assert anon.get("/ui/whoami").status_code == 401


def test_api_tokens_work_only_on_the_config_and_state_api(app):
    token_routes = set()
    for route in _api_routes(app.routes):
        if any(getattr(d.dependency, "allows_token", False) for d in route.dependencies):
            token_routes.add(route.path)
    assert token_routes and all(p.startswith(("/api/config", "/api/state")) for p in token_routes)
    assert {p for (_, p) in EXPECTED_ROLES if p.startswith(("/api/config", "/api/state"))} == token_routes


def test_reader_cannot_run_a_job(client_as, fake_queue):
    c = client_as("reader")
    r = c.post("/jobs/qa_checks/run", headers={"X-CSRF-Token": c.csrf}, follow_redirects=False)
    assert r.status_code == 403
    assert "Your role (Reader) can't do this. Ask the admin for Writer access." in r.text
    assert fake_queue.enqueued == []


def test_stale_form_post_gets_a_toast(client_as):  # a writer's page still showed a form the role has lost
    c = client_as("writer")
    r = c.post("/schedules", data={"name": "x"}, headers={"X-CSRF-Token": c.csrf, "HX-Request": "true"})
    assert r.status_code == 403 and "can't do this" in json.loads(r.headers["HX-Trigger"])["showToast"]


def test_writer_runs_and_contributor_edits(client_as, fake_queue, fake_scheduler):
    w = client_as("writer")
    r = w.post("/jobs/qa_checks/run", headers={"X-CSRF-Token": w.csrf}, follow_redirects=False)
    assert r.status_code == 303 and [job for job, _, _ in fake_queue.enqueued] == ["qa_checks"]
    form = {"name": "Nightly", "job_id": "qa_checks", "cron": "0 19 * * mon-fri", "enabled": "on"}
    assert w.post("/schedules", data=form, headers={"X-CSRF-Token": w.csrf}).status_code == 403
    assert fake_scheduler.upserts == []

    c = client_as("contributor")
    r = c.post("/schedules", data=form, headers={"X-CSRF-Token": c.csrf}, follow_redirects=False)
    assert r.status_code == 303
    assert [(name, job_id) for _, name, job_id, *_ in fake_scheduler.upserts] == [("Nightly", "qa_checks")]


def test_controls_follow_the_role(client_as):
    reader, writer, contributor = client_as("reader"), client_as("writer"), client_as("contributor")
    # every job has a ▶ button; the built-in pipelines also have an options form (qa_checks takes no options)
    for url, marker in (("/", 'hx-post="/jobs/qa_checks/run'), ("/pipelines", 'action="/jobs/pipeline_daily/run"')):
        assert marker not in reader.get(url).text
        assert marker in writer.get(url).text
    assert "+ New pipeline" not in writer.get("/pipelines").text
    assert "+ New pipeline" in contributor.get("/pipelines").text
    nb_page = reader.get("/notebooks").text
    for marker in ("/notebooks/new", "/notebooks/open?path=", "/notebooks/import"):
        assert marker not in nb_page
    assert "/notebooks/export.zip" in nb_page
    contrib_nb = contributor.get("/notebooks").text
    assert "/notebooks/new" in contrib_nb and "/notebooks/import" in contrib_nb
    assert reader.get("/storage/warehouse").status_code == 200
    assert reader.get("/storage/notebooks").status_code == 200


def test_notebook_rows_follow_the_role(client_as, settings):
    (settings.notebooks_dir / "a.ipynb").write_text(json.dumps(nbs.new_notebook_json("x")), encoding="utf-8")
    page = {role: client_as(role).get("/notebooks").text for role in ("reader", "writer", "contributor")}
    assert "a.ipynb" in page["reader"]  # a reader still sees the notebook, just not its controls
    assert 'hx-post="/notebooks/run"' not in page["reader"] and 'hx-post="/notebooks/run"' in page["writer"]
    assert "/notebooks/open?path=" not in page["writer"] and "/notebooks/open?path=" in page["contributor"]
    assert "/pipelines/new?notebook=" not in page["writer"] and "/pipelines/new?notebook=" in page["contributor"]


def test_schedule_controls_follow_the_role(client_as, db):
    db.insert_schedule("Nightly", "qa_checks", "0 19 * * mon-fri", {})
    page = {role: client_as(role).get("/schedules").text for role in ("reader", "writer", "contributor")}
    assert "/run-now" not in page["reader"] and "/run-now" in page["writer"]
    assert "+ Add schedule" not in page["writer"] and "+ Add schedule" in page["contributor"]
    assert 'class="schedule-form"' not in page["writer"] and 'class="schedule-form"' in page["contributor"]


def test_pipeline_page_is_read_only_below_contributor(client_as, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    page = client_as("writer").get(f"/pipelines/{pid}").text
    assert "<fieldset disabled" in page and ">Save<" not in page and "Save pipeline" not in page
    page = client_as("contributor").get(f"/pipelines/{pid}").text
    assert "<fieldset disabled" not in page and "Save pipeline" in page


def test_pipelines_list_hides_edit_controls(client_as, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    page = {role: client_as(role).get("/pipelines").text for role in ("reader", "writer", "contributor")}
    run, edit, delete = f'hx-post="/pipelines/{pid}/run"', f'href="/pipelines/{pid}">Edit<', f"/pipelines/{pid}/delete"
    assert run not in page["reader"] and run in page["writer"]
    assert edit not in page["writer"] and edit in page["contributor"]
    assert delete not in page["writer"] and delete in page["contributor"]


def test_pipelines_list_offers_view_below_contributor(client_as, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    link = f'href="/pipelines/{pid}">'
    page = {role: client_as(role).get("/pipelines").text for role in ("reader", "writer", "contributor")}
    for role in ("reader", "writer"):
        assert f"{link}View<" in page[role] and f"{link}Edit<" not in page[role]
    assert f"{link}Edit<" in page["contributor"] and f"{link}View<" not in page["contributor"]


def test_run_cancel_button_needs_writer(client_as, db, settings):
    db.insert_run(RunRow(id="run0000000r1", job_id="qa_checks", params={}, status="RUNNING", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / "r1.log")))
    cancel = 'hx-post="/runs/run0000000r1/cancel'
    reader, writer = client_as("reader"), client_as("writer")
    for url in ("/runs/run0000000r1/partials/header", "/partials/jobs"):  # the run page's Cancel, the job table's Stop
        assert cancel not in reader.get(url).text and cancel in writer.get(url).text


def test_copy_to_workspace_needs_contributor(client_as):
    url = "/jobs/ingest_prices/notebook"
    assert "/notebook/copy" not in client_as("writer").get(url).text
    assert "/notebook/copy" in client_as("contributor").get(url).text


def test_an_open_login_form_survives_other_anonymous_requests(client):
    token = re.search(r'name="csrf-token" content="([^"]+)"', client.get("/login").text).group(1)
    assert client.get("/", follow_redirects=False).status_code == 303
    assert client.get("/api/whoami").status_code == 401
    r = client.post("/login", data={"username": "admin", "password": "test-password-123", "csrf_token": token},
                    follow_redirects=False)
    assert r.status_code == 303


def test_a_run_shows_who_started_it(client_as, fake_queue, db, settings):
    w = client_as("writer")
    assert w.post("/jobs/qa_checks/run", headers={"X-CSRF-Token": w.csrf}, follow_redirects=False).status_code == 303
    assert fake_queue.started_by == ["writer1"]
    db.insert_run(RunRow(id="run0000000w1", job_id="qa_checks", params={}, status="SUCCEEDED", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / "w1.log"),
                         started_by="writer1"))
    db.insert_run(RunRow(id="run0000000c1", job_id="qa_checks", params={}, status="SUCCEEDED", trigger="schedule",
                         queued_at="2026-12-02T13:31:00+00:00", log_path=str(settings.logs_dir / "c1.log")))
    page = w.get("/runs").text
    assert "by writer1" in page and page.count("by writer1") == 1
    assert "by writer1" in w.get("/runs/run0000000w1/partials/header").text
    assert " · by " not in w.get("/runs/run0000000c1/partials/header").text


def test_run_now_and_pipeline_runs_record_the_user(client_as, fake_queue, fake_scheduler, db):
    sid = db.insert_schedule("Nightly", "qa_checks", "0 19 * * mon-fri", {})
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    w = client_as("writer")
    headers = {"X-CSRF-Token": w.csrf}
    assert w.post(f"/schedules/{sid}/run-now", headers=headers, follow_redirects=False).status_code == 303
    assert fake_scheduler.run_now_users == ["writer1"]
    assert w.post(f"/pipelines/{pid}/run", headers=headers, follow_redirects=False).status_code == 303
    assert fake_queue.started_by == ["writer1"]


def test_a_notebook_run_records_the_user(client_as, fake_queue, settings):
    (settings.notebooks_dir / "a.ipynb").write_text(json.dumps(nbs.new_notebook_json("x")), encoding="utf-8")
    w = client_as("writer")
    r = w.post("/notebooks/run", data={"path": "a.ipynb"}, headers={"X-CSRF-Token": w.csrf}, follow_redirects=False)
    assert r.status_code == 303 and fake_queue.started_by == ["writer1"]


def test_only_the_owner_or_the_admin_cancels_a_query(client_as, app, fake_sql, login):
    owner = client_as("reader")
    r = owner.post("/sql/run", data={"sql": "SELECT 1", "limit": "10"}, headers={"X-CSRF-Token": owner.csrf})
    assert r.status_code == 200 and fake_sql.results["q1"].username == "reader1"

    app.state.users.create("reader2", "reader", "reader2-password-1")
    other = TestClient(app)
    assert login(other, password="reader2-password-1", username="reader2").status_code == 303
    other.csrf = re.search(r'name="csrf-token" content="([^"]+)"', other.get("/").text).group(1)
    r = other.post("/sql/cancel/q1", headers={"X-CSRF-Token": other.csrf})
    assert r.status_code == 403 and "only cancel your own" in r.text and fake_sql.cancelled == []
    r = other.post("/sql/cancel/q1", headers={"X-CSRF-Token": other.csrf, "HX-Request": "true"})
    assert r.status_code == 403 and "only cancel your own" in json.loads(r.headers["HX-Trigger"])["showToast"]
    assert fake_sql.cancelled == []

    assert owner.post("/sql/cancel/q1", headers={"X-CSRF-Token": owner.csrf}).status_code == 200
    admin = client_as("admin")
    assert admin.post("/sql/cancel/q1", headers={"X-CSRF-Token": admin.csrf}).status_code == 200
    assert fake_sql.cancelled == ["q1", "q1"]
    assert other.post("/sql/cancel/nope", headers={"X-CSRF-Token": other.csrf}).status_code == 404


def test_sql_history_shows_the_user(client_as, db):
    db.add_query("SELECT 1", "2026-12-06T10:00:00+00:00", 5, 1, None, username="reader1<b>", uses_us=False)
    db.add_query("SELECT 2", "2026-12-06T10:01:00+00:00", 5, 1, None, uses_us=False)
    page = client_as("reader").get("/sql/history").text
    assert "reader1&lt;b&gt;" in page and "reader1<b>" not in page
