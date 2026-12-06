import dataclasses
import json
import re

import pytest
from fastapi.routing import APIRoute

from jobrunner import notebooks as nbs
from jobrunner.db import RunRow, StepRow

@pytest.fixture
def settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    return dataclasses.replace(settings, notebooks_dir=nb)


PUBLIC = {("GET", "/api/health"), ("GET", "/login"), ("POST", "/login"), ("GET", "/api/whoami")}
R, W, C, A = "reader", "writer", "contributor", "admin"
EXPECTED_ROLES = {
    **{("GET", p): R for p in ["/", "/partials/jobs", "/partials/status", "/runs", "/runs/{run_id}",
        "/runs/{run_id}/partials/header", "/runs/{run_id}/stream", "/schedules", "/settings", "/api/status",
        "/tables", "/tables/{name}/preview", "/tables/{name}/schema", "/tables/{name}/history",
        "/tables/{name}/ddl", "/jobs/{job_id}/notebook", "/jobs/{job_id}/notebook.ipynb", "/notebooks",
        "/runs/{run_id}/output", "/pipelines", "/pipelines/{pipeline_id}", "/runs/{run_id}/partials/steps",
        "/sql", "/sql/results/{qid}.csv", "/sql/results/{qid}", "/sql/history", "/partials/sql-status",
        "/account"]},
    **{("POST", p): R for p in ["/logout", "/sql/run", "/sql/cancel/{qid}", "/account/password"]},
    **{("POST", p): W for p in ["/jobs/{job_id}/run", "/runs/{run_id}/cancel", "/notebooks/run",
        "/pipelines/{pipeline_id}/run", "/schedules/{schedule_id}/run-now"]},
    **{("POST", p): C for p in ["/schedules", "/schedules/{schedule_id}", "/pipelines", "/pipelines/{pipeline_id}",
        "/pipelines/{pipeline_id}/delete", "/pipelines/{pipeline_id}/steps", "/notebooks/new",
        "/notebooks/folders", "/jobs/{job_id}/notebook/copy"]},
    ("GET", "/pipelines/new"): C, ("GET", "/notebooks/open"): C,
    ("GET", "/users"): A,
    **{("POST", p): A for p in ["/users", "/users/{username}/role", "/users/{username}/password",
        "/users/{username}/disable", "/users/{username}/delete"]},
}


def declared_roles(app):
    out = {}
    for route in app.routes:
        if isinstance(route, APIRoute):
            roles = [getattr(d.dependency, "required_role", None) for d in route.dependencies]
            for method in route.methods:
                out[(method, route.path)] = next((r for r in roles if r), None)
    return out


def test_every_route_declares_the_expected_role(app):
    declared = declared_roles(app)
    assert {k: v for k, v in declared.items() if k not in PUBLIC} == EXPECTED_ROLES
    assert all(declared[k] is None for k in PUBLIC)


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
    for marker in ("/notebooks/new", "/notebooks/open?path="):
        assert marker not in nb_page
    assert "/notebooks/new" in contributor.get("/notebooks").text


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
