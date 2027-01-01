"""The Pipelines tab: your pipelines, built from jobs and notebooks; their runs and schedules."""

import dataclasses
import json
import re

import pytest

from config import store
from jobrunner.db import RunRow, StepRow


@pytest.fixture
def settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    (nb / "a.ipynb").write_text("{}", encoding="utf-8")
    return dataclasses.replace(settings, notebooks_dir=nb)


def text_of(html):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))


def step_form(name="Mine", *steps, action="save", description=""):
    form = {"name": name, "description": description, "action": action}
    for i, (kind, target, params, timeout) in enumerate(steps):
        form.update({f"steps-{i}-kind": kind, f"steps-{i}-target-{kind}": target,
                     f"steps-{i}-params": params, f"steps-{i}-timeout": timeout})
    return form


def test_create_run_and_delete_pipeline(logged_in, post_with_csrf, db, fake_queue):
    r = post_with_csrf(logged_in, "/pipelines", step_form("Mine", ("job", "ingest_prices", "", "30"),
                                                         ("notebook", "a.ipynb", "n=5", "15"),
                                                         ("job", "transform_silver", "", "30")))
    assert (r.status_code, r.headers["location"]) == (303, "/pipelines")
    pid = db.list_pipelines()[0].id
    assert db.get_steps(pid) == [StepRow("job", "ingest_prices", {}, 30.0), StepRow("notebook", "a.ipynb", {"n": "5"}, 15.0),
                                 StepRow("job", "transform_silver", {}, 30.0)]
    page = text_of(logged_in.get("/pipelines").text)
    assert "Mine" in page and "Prices (yfinance) → a.ipynb → Build Silver tables" in page
    r = post_with_csrf(logged_in, f"/pipelines/{pid}/run")
    assert (r.status_code, r.headers["location"]) == (303, "/runs/run000000001")
    assert fake_queue.enqueued == [(f"pipeline:{pid}", {}, "manual")]
    assert post_with_csrf(logged_in, f"/pipelines/{pid}/delete").status_code == 303
    assert db.get_pipeline(pid) is None


def test_edit_keeps_the_id(logged_in, post_with_csrf, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "ingest_prices", {}, 30.0)])
    assert 'value="Mine"' in logged_in.get(f"/pipelines/{pid}").text
    r = post_with_csrf(logged_in, f"/pipelines/{pid}", step_form("Mine 2", ("job", "qa_checks", "", "10")))
    assert r.status_code == 303
    assert (db.get_pipeline(pid).name, db.get_steps(pid)) == ("Mine 2", [StepRow("job", "qa_checks", {}, 10.0)])


def test_editor_actions_rerender_without_saving(logged_in, post_with_csrf, db):
    form = step_form("", ("job", "ingest_prices", "", "30"), ("notebook", "a.ipynb", "not a pair", "abc"),
                     action="up:1")
    r = post_with_csrf(logged_in, "/pipelines", form)
    assert r.status_code == 200 and db.list_pipelines() == []
    page = r.text
    assert page.index("not a pair") < page.index('name="steps-1-kind"')  # the notebook step moved first
    assert 'value="abc"' in page  # what was typed is kept
    r = post_with_csrf(logged_in, "/pipelines", step_form("", ("job", "ingest_prices", "", "30"), action="add"))
    assert 'name="steps-1-kind"' in r.text and db.list_pipelines() == []


def test_new_pipeline_from_a_notebook(logged_in):
    page = logged_in.get("/pipelines/new", params={"notebook": "a.ipynb"}).text
    assert re.search(r'<option value="notebook" selected>', page)
    assert re.search(r'<option value="a.ipynb" selected>', page)


def test_duplicate_name_is_400(logged_in, post_with_csrf, db):
    db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 10.0)])
    r = post_with_csrf(logged_in, "/pipelines", step_form("Mine", ("job", "qa_checks", "", "10")))
    assert r.status_code == 400 and "a pipeline called Mine already exists" in r.text
    assert len(db.list_pipelines()) == 1


def test_unknown_job_and_missing_notebook_are_400(logged_in, post_with_csrf, db):
    r = post_with_csrf(logged_in, "/pipelines", step_form("A", ("job", "nope", "", "10")))
    assert r.status_code == 400 and "unknown job: nope" in r.text
    r = post_with_csrf(logged_in, "/pipelines", step_form("B", ("notebook", "x.ipynb", "", "10")))
    assert r.status_code == 400 and "notebook not found: x.ipynb" in r.text
    assert db.list_pipelines() == []


def test_pipeline_list_marks_missing_notebook(logged_in, db, settings):
    db.save_pipeline(None, "Mine", "", [StepRow("notebook", "a.ipynb", {}, 15.0)])
    (settings.notebooks_dir / "a.ipynb").unlink()
    assert "⚠ missing" in logged_in.get("/pipelines").text


def test_cannot_delete_pipeline_used_by_schedule(logged_in, post_with_csrf, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 10.0)])
    db.insert_schedule("Nightly", f"pipeline:{pid}", "0 22 * * *", {})
    r = post_with_csrf(logged_in, f"/pipelines/{pid}/delete")
    assert r.status_code == 400 and "used by schedule Nightly" in r.text
    assert db.get_pipeline(pid) is not None


def test_run_an_empty_or_unknown_pipeline(logged_in, post_with_csrf, db, fake_queue):
    assert post_with_csrf(logged_in, "/pipelines/99/run").status_code == 404
    assert fake_queue.enqueued == []


def test_run_from_htmx_shows_a_toast(logged_in, db, fake_queue):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 10.0)])
    r = logged_in.post(f"/pipelines/{pid}/run", headers={"X-CSRF-Token": logged_in.csrf, "HX-Request": "true"})
    assert r.status_code == 204 and json.loads(r.headers["HX-Trigger"])["showToast"] == "Queued: Mine"


def test_add_notebook_to_pipeline(logged_in, post_with_csrf, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 10.0)])
    r = post_with_csrf(logged_in, f"/pipelines/{pid}/steps", {"path": "a.ipynb"})
    assert (r.status_code, r.headers["location"]) == (303, f"/pipelines/{pid}")
    assert db.get_steps(pid)[-1] == StepRow("notebook", "a.ipynb", {}, 60.0)
    assert post_with_csrf(logged_in, f"/pipelines/{pid}/steps", {"path": "../x.ipynb"}).status_code == 400
    assert len(db.get_steps(pid)) == 2


def test_notebooks_page_offers_add_to_pipeline(logged_in, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 10.0)])
    page = logged_in.get("/notebooks").text
    assert f'action="/pipelines/{pid}/steps"' in page and "+ Pipeline" in page


def test_schedule_form_offers_pipelines_and_notebooks(logged_in, db):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 10.0)])
    page = logged_in.get("/schedules").text
    assert '<optgroup label="Your pipelines">' in page and f'value="pipeline:{pid}"' in page
    assert '<optgroup label="Notebooks">' in page and 'value="notebook:a.ipynb"' in page


def _run(db, run_id, job_id, status, **extra):
    db.insert_run(RunRow(id=run_id, job_id=job_id, params={}, status=status, trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=f"/nope/{run_id}.log", **extra))


def test_pipeline_run_page_lists_steps(logged_in, db):
    spec = {"pipeline_id": 1, "name": "Mine", "steps": [
        {"kind": "job", "target": "ingest_prices", "params": {}, "timeout_min": 30, "title": "Prices (yfinance)"},
        {"kind": "job", "target": "transform_silver", "params": {}, "timeout_min": 30, "title": "Build Silver tables"}]}
    _run(db, "run0000000p1", "pipeline:1", "FAILED", spec=spec, message="step 1 (Prices (yfinance)) failed")
    _run(db, "run0000000c1", "ingest_prices", "SUCCEEDED", parent_run_id="run0000000p1", step_index=0)
    _run(db, "run0000000c2", "transform_silver", "SKIPPED", parent_run_id="run0000000p1", step_index=1)
    page = logged_in.get("/runs/run0000000p1").text
    assert "✓ Prices (yfinance) → ↷ Build Silver tables" in text_of(page)
    assert 'href="/runs/run0000000c1"' in page
    assert "<h1>Mine</h1>" in page  # the name it had when it ran, even after the pipeline is deleted
    step_page = text_of(logged_in.get("/runs/run0000000c1").text)
    assert "Step 1 of 2" in step_page and "Mine" in step_page


# --------------------------------------------------------------------------- what a pipeline runs
def _positions(page, titles):
    body = page[page.index("<tbody>"):]
    return [body.index(title) for title in titles]


def test_builtin_pipeline_page_lists_its_jobs_in_order(logged_in):
    assert 'href="/pipelines/builtin/pipeline_daily"' in logged_in.get("/pipelines").text
    daily = logged_in.get("/pipelines/builtin/pipeline_daily").text
    order = _positions(daily, ["Prices (yfinance)", "Intraday prices (5-minute)", "Bhavcopy + delivery % (NSE)", "News (RSS + yfinance)",
                               "Fundamentals (yfinance)", "Annual statements (yfinance)", "NSE filings (shareholding, results, profile)",
                               "Mutual fund NAVs (mftool)", "Instrument lists (NSE, BSE, AMFI)", "Update stock list",
                               "Company logos (Wikidata, Wikipedia, websites)", "Exchange rate USD/INR", "Build Silver tables",
                               "Build Gold tables", "Build stock scores", "Score past predictions", "Data quality checks"])
    assert order == sorted(order)
    assert "17 steps, in this order" in daily and "Train models" not in daily
    train = logged_in.get("/pipelines/builtin/pipeline_train").text
    order = _positions(train, ["Build Gold tables", "Train models + predictions", "Data quality checks"])
    assert "18 steps, in this order" in train and order == sorted(order)
    models = logged_in.get("/pipelines/builtin/pipeline_models").text
    order = _positions(models, ["Score past predictions", "Train models + predictions", "Data quality checks"])
    assert "3 steps, in this order" in models and order == sorted(order)
    assert "Prices (yfinance)" not in models


@pytest.mark.parametrize("job_id", ["nope", "ingest_prices"])
def test_builtin_page_is_404_for_anything_but_a_builtin_pipeline(logged_in, job_id):
    assert logged_in.get(f"/pipelines/builtin/{job_id}").status_code == 404


def test_own_pipeline_page_lists_its_steps_in_order(logged_in, db):
    pid = db.save_pipeline(None, "Mine", "My notes", [
        StepRow("job", "transform_gold", {}, 30.0), StepRow("notebook", "a.ipynb", {"n": "5"}, 15.0),
        StepRow("notebook", "gone.ipynb", {}, 15.0), StepRow("job", "ingest_prices", {}, 30.0)])
    assert f'href="/pipelines/{pid}/steps"' in logged_in.get("/pipelines").text
    page = logged_in.get(f"/pipelines/{pid}/steps").text
    order = _positions(page, ["Build Gold tables", "a.ipynb", "gone.ipynb", "Prices (yfinance)"])
    assert order == sorted(order)
    assert "My notes" in page and "n=5" in page and page.count("⚠ missing") == 1
    assert logged_in.get("/pipelines/99/steps").status_code == 404


def test_pipeline_page_says_when_a_source_is_switched_off(logged_in):
    assert "Switched off in Config" not in logged_in.get("/pipelines/builtin/pipeline_daily").text
    text, etag = store.read_text("ingestion")
    off = text.replace('"news": {\n      "enabled": true', '"news": {\n      "enabled": false')
    store.save_text("ingestion", off, if_match=etag, who="test")
    assert logged_in.get("/pipelines/builtin/pipeline_daily").text.count("Switched off in Config") == 1
