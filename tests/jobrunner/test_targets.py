"""Run targets (<job>, pipeline:<id>, notebook:<path>) and safe notebook paths. Runs on Windows too."""

import dataclasses
import os

import pytest

from jobrunner import jobs, targets
from jobrunner.db import StepRow
from jobrunner.notebooks import NotebookPathError, resolve_notebook

US_GROUPS = ["US jobs", "US built-in pipelines"]


@pytest.fixture
def nb_settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    return dataclasses.replace(settings, notebooks_dir=nb)


@pytest.mark.parametrize("target, parsed", [
    ("ingest_prices", ("job", "ingest_prices")),
    ("pipeline:3", ("pipeline", "3")),
    ("notebook:My work/a b.ipynb", ("notebook", "My work/a b.ipynb")),
])
def test_parse(target, parsed):
    assert targets.parse(target) == parsed


@pytest.mark.parametrize("bad", ["", "pipeline:", "pipeline:x", "pipeline:0", "notebook:", "other:1", "a b"])
def test_parse_rejects(bad):
    with pytest.raises(ValueError):
        targets.parse(bad)


def test_resolve_job(db, settings):
    t = targets.resolve("qa_checks", db, settings)
    assert (t.kind, t.ref, t.title, t.timeout_min) == ("job", "qa_checks", jobs.JOBS["qa_checks"].title,
                                                       jobs.JOBS["qa_checks"].timeout_min)


def test_resolve_pipeline_sums_step_timeouts(db, settings):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0),
                                             StepRow("notebook", "a.ipynb", {}, 15.0)])
    t = targets.resolve(f"pipeline:{pid}", db, settings)
    assert (t.kind, t.ref, t.title, t.timeout_min) == ("pipeline", str(pid), "Mine", 45.0)


def test_resolve_notebook(db, nb_settings):
    (nb_settings.notebooks_dir / "sub").mkdir()
    (nb_settings.notebooks_dir / "sub" / "a.ipynb").write_text("{}", encoding="utf-8")
    t = targets.resolve("notebook:sub/a.ipynb", db, nb_settings)
    assert (t.kind, t.ref, t.title, t.timeout_min) == ("notebook", "sub/a.ipynb", "a.ipynb",
                                                       targets.NOTEBOOK_TIMEOUT_MIN)


@pytest.mark.parametrize("target, message", [
    ("no_such_job", "unknown job: no_such_job"),
    ("pipeline:7", "unknown pipeline: 7"),
    ("notebook:a.ipynb", "notebook not found: a.ipynb"),
])
def test_resolve_errors(db, nb_settings, target, message):
    with pytest.raises(ValueError, match=message):
        targets.resolve(target, db, nb_settings)


@pytest.mark.parametrize("params", [
    {"1x": "a"}, {"a-b": "a"}, {"": "a"}, {"k": "x\x00"}, {"k": "x" * 501}, {"é": "a"},
    {f"k{i}": "v" for i in range(21)},
])
def test_bad_notebook_params_rejected(params):
    with pytest.raises(ValueError):
        targets.validate_notebook_params(params)


def test_good_notebook_params_pass():
    params = {"ticker": "TCS.NS", "_x": "", "k" + "v" * 40: "y" * 500}
    assert targets.validate_notebook_params(params) == params


def test_notebook_argv(db, nb_settings):
    nb = nb_settings.notebooks_dir
    (nb / "a b.ipynb").write_text("{}", encoding="utf-8")
    t = targets.resolve("notebook:a b.ipynb", db, nb_settings)
    argv = targets.child_argv(t, {"ticker": "TCS.NS"}, "run1", nb_settings)
    assert argv[:2] == ["flock", "--wait"]
    assert argv[argv.index("python"):] == [
        "python", "-m", "papermill", str(nb / "a b.ipynb"), str(nb_settings.notebook_runs_dir / "run1.ipynb"),
        "--cwd", str(nb), "--log-output", "--no-progress-bar", "-r", "ticker", "TCS.NS"]


def test_job_argv_is_the_job_command(db, settings):
    t = targets.resolve("qa_checks", db, settings)
    assert targets.child_argv(t, {}, "run1", settings) == \
        jobs.build_argv("qa_checks", {}, settings.lock_path, settings.lock_wait_s)


def test_flock_prefix_is_shared_with_jobs(settings):
    prefix = jobs.flock_prefix(settings.lock_path, 600)
    assert prefix == ["flock", "--wait", "600", "--conflict-exit-code", str(jobs.LOCK_BUSY_EXIT_CODE),
                      str(settings.lock_path)]
    assert jobs.build_argv("qa_checks", {}, settings.lock_path, 600)[:len(prefix)] == prefix


def test_pipeline_target_takes_no_params(db, settings):
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    t = targets.resolve(f"pipeline:{pid}", db, settings)
    assert targets.validate_target_params(t, {}) == {}
    with pytest.raises(ValueError, match="no parameters"):
        targets.validate_target_params(t, {"tickers": "TCS.NS"})


def test_job_params_use_the_job_rules(db, settings):
    t = targets.resolve("pipeline_daily", db, settings)
    with pytest.raises(ValueError, match="invalid tickers"):
        targets.validate_target_params(t, {"tickers": "A;B"})


def test_empty_pipeline_cannot_be_queued(db, settings):
    from jobrunner.runner import RunQueue

    pid = db.save_pipeline(None, "Empty", "", [])
    with pytest.raises(ValueError, match="pipeline has no steps"):
        RunQueue(db, settings).enqueue(f"pipeline:{pid}", {}, "manual")
    assert db.list_runs() == []


def test_enqueue_refuses_a_bad_notebook_path(db, nb_settings):
    from jobrunner.runner import RunQueue

    with pytest.raises(ValueError):
        RunQueue(db, nb_settings).enqueue("notebook:../x.ipynb", {}, "manual")
    assert db.list_runs() == []


def test_queued_notebook_run_records_its_output(db, nb_settings):
    from jobrunner.runner import RunQueue

    (nb_settings.notebooks_dir / "a.ipynb").write_text("{}", encoding="utf-8")
    run_id = RunQueue(db, nb_settings).enqueue("notebook:a.ipynb", {"n": "5"}, "manual")
    run = db.get_run(run_id)
    assert (run.job_id, run.params, run.output_path) == \
        ("notebook:a.ipynb", {"n": "5"}, str(nb_settings.notebook_runs_dir / f"{run_id}.ipynb"))


def test_queued_pipeline_snapshots_its_steps(db, settings):
    from jobrunner.runner import RunQueue

    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "pipeline_daily", {"tickers": "tcs.ns"}, 30.0),
                                             StepRow("notebook", "x/a.ipynb", {"n": "1"}, 15.0)])
    run = db.get_run(RunQueue(db, settings).enqueue(f"pipeline:{pid}", {}, "schedule"))
    assert run.job_id == f"pipeline:{pid}" and run.trigger == "schedule"
    assert run.spec == {"pipeline_id": pid, "name": "Mine", "steps": [
        {"kind": "job", "target": "pipeline_daily", "params": {"tickers": "TCS.NS"}, "timeout_min": 30.0,
         "title": jobs.JOBS["pipeline_daily"].title},
        {"kind": "notebook", "target": "x/a.ipynb", "params": {"n": "1"}, "timeout_min": 15.0, "title": "a.ipynb"},
    ]}


def test_queued_pipeline_validates_step_params(db, settings):
    from jobrunner.runner import RunQueue

    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "pipeline_daily", {"tickers": "A;B"}, 30.0)])
    with pytest.raises(ValueError, match="invalid tickers"):
        RunQueue(db, settings).enqueue(f"pipeline:{pid}", {}, "manual")


def test_parse_params_text():
    assert targets.parse_params_text("a=1\n\n  b = two words \nc=x=y\n") == {"a": "1", "b": "two words", "c": "x=y"}
    with pytest.raises(ValueError, match="line 2"):
        targets.parse_params_text("a=1\nnope")


def test_title_of_never_raises(db, settings):
    pid = db.save_pipeline(None, "Mine", "", [])
    assert targets.title_of("qa_checks", db, settings) == jobs.JOBS["qa_checks"].title
    assert targets.title_of(f"pipeline:{pid}", db, settings) == "Mine"
    assert targets.title_of("pipeline:999", db, settings) == "Pipeline 999 (deleted)"
    assert targets.title_of("notebook:x/y z.ipynb", db, settings) == "y z.ipynb"
    assert targets.title_of("gone_job", db, settings) == "gone_job"
    assert targets.title_of("other:1", db, settings) == "other:1"


def test_all_targets_groups(db, nb_settings):
    nb = nb_settings.notebooks_dir
    (nb / "sub").mkdir()
    (nb / "sub" / "b.ipynb").write_text("{}", encoding="utf-8")
    (nb / "a.ipynb").write_text("{}", encoding="utf-8")
    (nb / "notes.txt").write_text("x", encoding="utf-8")
    (nb / ".ipynb_checkpoints").mkdir()
    (nb / ".ipynb_checkpoints" / "a-checkpoint.ipynb").write_text("{}", encoding="utf-8")
    pid = db.save_pipeline(None, "Mine", "", [StepRow("job", "qa_checks", {}, 30.0)])
    groups = targets.all_targets(db, nb_settings)
    assert [name for name, _ in groups] == ["Jobs", "Built-in pipelines", *US_GROUPS, "Your pipelines", "Notebooks"]
    by_name = dict(groups)
    available = jobs.available_jobs(nb_settings.repo_dir)
    assert by_name["Jobs"] == [(j.id, j.title) for j in available if j.market == "IN" and not j.is_pipeline]
    assert by_name["Built-in pipelines"] == [(j.id, j.title) for j in available if j.market == "IN" and j.is_pipeline]
    assert by_name["Your pipelines"] == [(f"pipeline:{pid}", "Mine")]
    assert by_name["Notebooks"] == [("notebook:a.ipynb", "a.ipynb"), ("notebook:sub/b.ipynb", "sub/b.ipynb")]


def test_all_targets_leaves_out_empty_groups(db, nb_settings):
    assert [name for name, _ in targets.all_targets(db, nb_settings)] == ["Jobs", "Built-in pipelines", *US_GROUPS]


# --------------------------------------------------------------------------- safe notebook paths

@pytest.mark.parametrize("rel", ["../x.ipynb", "/etc/x.ipynb", "C:/x.ipynb", "a/../../x.ipynb", "x.py", "",
                                 "a\\..\\x.ipynb", ".ipynb_checkpoints/a.ipynb", "x\x00.ipynb", "sub"])
def test_resolve_notebook_rejects(tmp_path, rel):
    root = tmp_path / "nb"
    (root / "sub").mkdir(parents=True)
    (tmp_path / "x.ipynb").write_text("{}", encoding="utf-8")
    with pytest.raises(NotebookPathError):
        resolve_notebook(root, rel, must_exist=False)


def test_resolve_notebook_inside_the_root(tmp_path):
    root = tmp_path / "nb"
    (root / "My work").mkdir(parents=True)
    (root / "My work" / "a b.ipynb").write_text("{}", encoding="utf-8")
    assert resolve_notebook(root, "My work/a b.ipynb") == (root / "My work" / "a b.ipynb").resolve()
    assert resolve_notebook(root, "new.ipynb", must_exist=False) == (root / "new.ipynb").resolve()
    with pytest.raises(NotebookPathError, match="notebook not found: new.ipynb"):
        resolve_notebook(root, "new.ipynb")


def test_resolve_notebook_rejects_symlink_escape(tmp_path):
    root, outside = tmp_path / "nb", tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (outside / "x.ipynb").write_text("{}", encoding="utf-8")
    try:
        os.symlink(outside, root / "link", target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("this machine doesn't allow symlinks")
    with pytest.raises(NotebookPathError):
        resolve_notebook(root, "link/x.ipynb")
