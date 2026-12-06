"""Your pipelines: the step editor's form handling and validation."""

import dataclasses

import pytest

from jobrunner.db import RunRow, StepRow
from jobrunner.pipelines import (DEFAULT_STEP, apply_action, form_rows, run_steps, step_state, steps_from_form,
                                 validate_pipeline)

S = [StepRow("job", "ingest_prices", {}, 30), StepRow("job", "transform_silver", {}, 30)]


@pytest.fixture
def nb_settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    (nb / "a.ipynb").write_text("{}", encoding="utf-8")
    return dataclasses.replace(settings, notebooks_dir=nb)


def test_apply_action_moves_and_removes():
    assert apply_action(S, "up:1") == [S[1], S[0]]
    assert apply_action(S, "down:0") == [S[1], S[0]]
    assert apply_action(S, "down:1") == S and apply_action(S, "up:0") == S  # past either end: nothing
    assert apply_action(S, "remove:0") == [S[1]]
    assert apply_action(S, "add")[-1] == StepRow("job", "ingest_prices", {}, 30) == DEFAULT_STEP
    assert apply_action(S, "remove:9") == S and apply_action(S, "bogus") == S and apply_action(S, "up:x") == S
    assert S == [StepRow("job", "ingest_prices", {}, 30), StepRow("job", "transform_silver", {}, 30)]  # unchanged


def test_steps_from_form_orders_by_index():
    form = {
        "steps-10-kind": "job", "steps-10-target-job": "qa_checks", "steps-10-target-notebook": "a.ipynb",
        "steps-10-params": "", "steps-10-timeout": "10",
        "steps-2-kind": "notebook", "steps-2-target-job": "ingest_prices", "steps-2-target-notebook": "My work/b.ipynb",
        "steps-2-params": "ticker=TCS.NS\n\nn = 5", "steps-2-timeout": "45",
        "name": "x",
    }
    assert steps_from_form(form) == [StepRow("notebook", "My work/b.ipynb", {"ticker": "TCS.NS", "n": "5"}, 45.0),
                                     StepRow("job", "qa_checks", {}, 10.0)]


def test_form_rows_keep_what_was_typed():
    form = {"steps-0-kind": "job", "steps-0-target-job": "qa_checks", "steps-0-params": "not a pair",
            "steps-0-timeout": "abc"}
    assert form_rows(form) == [{"kind": "job", "target": "qa_checks", "params": "not a pair", "timeout": "abc"}]


@pytest.mark.parametrize("timeout", ["0", "601", "abc", ""])
def test_bad_timeout_rejected(db, settings, timeout):
    with pytest.raises(ValueError, match="timeout"):
        validate_pipeline("P", steps_from_form({"steps-0-kind": "job", "steps-0-target-job": "qa_checks",
                                                "steps-0-timeout": timeout}), db, settings)


def test_validate_cleans_params(db, nb_settings):
    steps = validate_pipeline(" Mine ", [StepRow("job", "pipeline_daily", {"tickers": "tcs.ns , infy.ns"}, 60),
                                         StepRow("notebook", "a.ipynb", {"n": "1"}, 15)], db, nb_settings)
    assert steps == [StepRow("job", "pipeline_daily", {"tickers": "TCS.NS,INFY.NS"}, 60.0),
                     StepRow("notebook", "a.ipynb", {"n": "1"}, 15.0)]


@pytest.mark.parametrize("name, steps, message", [
    ("", S, "name"),
    ("x" * 81, S, "80"),
    ("P", [], "add at least one step"),
    ("P", [StepRow("job", "nope", {}, 30)], "unknown job: nope"),
    ("P", [StepRow("notebook", "x.ipynb", {}, 30)], "notebook not found: x.ipynb"),
    ("P", [StepRow("notebook", "../x.ipynb", {}, 30)], "invalid notebook path"),
    ("P", [StepRow("job", "qa_checks", {"tickers": "TCS.NS"}, 30)], "parameter not allowed"),
    ("P", [StepRow("notebook", "a.ipynb", {"1x": "y"}, 30)], "invalid parameter name"),
    ("P", [StepRow("script", "qa_checks", {}, 30)], "kind"),
])
def test_validate_rejects(db, nb_settings, name, steps, message):
    with pytest.raises(ValueError, match=message):
        validate_pipeline(name, steps, db, nb_settings)


def test_validate_rejects_a_taken_name_but_not_its_own(db, settings):
    pid = db.save_pipeline(None, "Mine", "", S)
    with pytest.raises(ValueError, match="a pipeline called Mine already exists"):
        validate_pipeline("Mine", S, db, settings)
    assert validate_pipeline("Mine", S, db, settings, pipeline_id=pid) == [
        StepRow("job", "ingest_prices", {}, 30.0), StepRow("job", "transform_silver", {}, 30.0)]


def test_step_state(nb_settings):
    assert step_state(StepRow("notebook", "a.ipynb", {}, 30), nb_settings) == "ok"
    assert step_state(StepRow("notebook", "gone.ipynb", {}, 30), nb_settings) == "missing"
    assert step_state(StepRow("job", "qa_checks", {}, 30), nb_settings) == "ok"
    assert step_state(StepRow("job", "gone_job", {}, 30), nb_settings) == "missing"


def test_run_steps_pairs_the_snapshot_with_step_runs():
    parent = RunRow(id="p1", job_id="pipeline:1", params={}, status="RUNNING", trigger="manual",
                    queued_at="2026-12-02T13:30:00+00:00", log_path="/x/p1.log",
                    spec={"pipeline_id": 1, "name": "P", "steps": [
                        {"kind": "job", "target": "ingest_prices", "params": {}, "timeout_min": 30, "title": "Prices"},
                        {"kind": "job", "target": "transform_silver", "params": {}, "timeout_min": 30,
                         "title": "Silver"}]})
    child = RunRow(id="c1", job_id="ingest_prices", params={}, status="RUNNING", trigger="manual",
                   queued_at="2026-12-02T13:30:01+00:00", log_path="/x/c1.log", parent_run_id="p1", step_index=0)
    rows = run_steps(parent, [child])
    assert [(r["number"], r["title"], r["run"], r["icon"]) for r in rows] == [(1, "Prices", child, "⟳"),
                                                                               (2, "Silver", None, "◌")]
