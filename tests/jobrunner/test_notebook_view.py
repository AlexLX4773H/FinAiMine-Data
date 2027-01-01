"""Every job readable as a notebook (NEW_PLAN_04 W1): generated from its .py file, view-only, copy to the workspace."""

import dataclasses
import sys
from pathlib import Path
from urllib.parse import unquote

import nbformat
import pytest

from jobrunner.jobs import JOBS, JobSpec
from jobrunner.notebook_view import inspect_job, job_to_notebook, source_path, split_cells

SAMPLE = '''"""Doc line."""

import logging
logger = logging.getLogger(__name__)

LIMIT = 5

# helper comment
def helper():
    return LIMIT

class Thing:
    pass

if __name__ == "__main__":
    helper()
'''


@pytest.fixture
def settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    return dataclasses.replace(settings, notebooks_dir=nb)


def test_split_cells_order_and_kinds():
    assert split_cells(SAMPLE) == [
        ("markdown", "Doc line."),
        ("code", "import logging\nlogger = logging.getLogger(__name__)\n\nLIMIT = 5"),
        ("code", "# helper comment\ndef helper():\n    return LIMIT"),
        ("code", "class Thing:\n    pass"),
        ("markdown", "## Run"),
        ("code", "helper()"),
    ]


def test_split_cells_keeps_decorators_comments_and_puts_run_last():
    source = '''import functools
# section header

# about cached
@functools.lru_cache()
async def cached(x):
    # inside comment
    return x

if __name__ == "__main__":
    # parse args
    cached(1)
    if True:
        print("x")

AFTER = 1
'''
    assert split_cells(source) == [
        ("code", "import functools"),
        ("code", "# section header\n\n# about cached\n@functools.lru_cache()\nasync def cached(x):\n"
                 "    # inside comment\n    return x"),
        ("code", "AFTER = 1"),
        ("markdown", "## Run"),
        ("code", "# parse args\ncached(1)\nif True:\n    print(\"x\")"),
    ]


def test_source_path(settings):
    repo = settings.repo_dir
    assert source_path(JOBS["ingest_prices"], repo) == repo / "etl" / "ingest_prices.py"
    assert source_path(JOBS["pipeline_train"], repo) == repo / "run_pipeline.py"
    assert source_path(JobSpec("x", "Ingest", "X", "", ("bash", "-c", "true"), (), 1), repo) is None


def test_every_job_converts_or_says_why(settings):
    for spec in JOBS.values():
        info = inspect_job(spec, settings.repo_dir)
        assert info.convertible, (spec.id, info.reason)  # all 15 jobs have a __main__ block today
        nb = nbformat.from_dict(job_to_notebook(spec, settings.repo_dir))
        nbformat.validate(nb)
        assert nb.cells[0].cell_type == "markdown" and spec.title in nb.cells[0].source
        assert nb.cells[-2].source == "## Run"
        assert nb.metadata.kernelspec.name == "python3"


def test_header_cell_names_file_and_command(settings):
    nb = job_to_notebook(JOBS["pipeline_train"], settings.repo_dir)
    assert nb["cells"][0]["source"] == ("# Full pipeline + train models\n\n"
                                        "_Read-only view of `run_pipeline.py` — the code this job runs._\n\n"
                                        "Command: `python run_pipeline.py --train`")


def test_copied_run_cell_sees_the_jobs_arguments(tmp_path, monkeypatch, capsys):
    """In a kernel, sys.argv is the kernel's ('-f kernel.json'); the Run cell must see the job's own arguments."""
    (tmp_path / "tool.py").write_text('import sys\n\nif __name__ == "__main__":\n    print("args", sys.argv[1:])\n',
                                      encoding="utf-8")
    spec = JobSpec("t", "Checks", "T", "", ("python", "tool.py", "--train", "--period", "5y"), (), 1)
    nb = job_to_notebook(spec, tmp_path)
    monkeypatch.setattr(sys, "argv", ["ipykernel_launcher.py", "-f", "kernel.json"])
    namespace = {"__name__": "__main__"}
    for cell in nb["cells"]:
        if cell["cell_type"] == "code":
            exec(cell["source"], namespace)
    assert capsys.readouterr().out.strip() == "args ['--train', '--period', '5y']"
    assert "sys.argv =" in job_to_notebook(JOBS["pipeline_train"], Path(__file__).resolve().parents[2])["cells"][-1]["source"]
    assert "sys.argv =" not in job_to_notebook(JOBS["ingest_prices"], Path(__file__).resolve().parents[2])["cells"][-1]["source"]


def _repo_with(tmp_path, text):
    (tmp_path / "etl").mkdir(exist_ok=True)
    (tmp_path / "etl" / "x.py").write_text(text, encoding="utf-8")
    return JobSpec("x", "Ingest", "X", "", ("python", "-m", "etl.x"), (), 1)


def test_missing_main_is_script_only(tmp_path):
    spec = _repo_with(tmp_path, "def f():\n    pass\n")
    info = inspect_job(spec, tmp_path)
    assert (info.convertible, info.reason, info.source) == (False, "no __main__ block to run", tmp_path / "etl" / "x.py")
    with pytest.raises(ValueError):
        job_to_notebook(spec, tmp_path)


def test_unparsable_and_missing_sources(tmp_path):
    spec = _repo_with(tmp_path, "def f(:\n")
    assert inspect_job(spec, tmp_path).reason == "the source doesn't parse"
    (tmp_path / "etl" / "x.py").unlink()
    assert inspect_job(spec, tmp_path).reason == "source file not found"


def test_inspect_notices_a_changed_file(tmp_path):
    spec = _repo_with(tmp_path, "X = 1\n")
    assert not inspect_job(spec, tmp_path).convertible
    path = tmp_path / "etl" / "x.py"
    path.write_text('X = 1\nif __name__ == "__main__":\n    print(X)\n', encoding="utf-8")
    import os

    os.utime(path, ns=(path.stat().st_atime_ns, path.stat().st_mtime_ns + 10 ** 9))
    assert inspect_job(spec, tmp_path).convertible


def test_job_rows_show_notebook_icon(logged_in):
    page = logged_in.get("/").text
    assert 'href="/jobs/ingest_prices/notebook"' in page and 'title="Open as notebook"' in page
    assert 'src="/static/notebook.svg?v=' in page
    assert 'href="/jobs/pipeline_daily/notebook"' in logged_in.get("/pipelines").text
    assert 'href="/jobs/qa_checks/notebook"' in logged_in.get("/partials/jobs").text


def test_job_notebook_page_and_download(logged_in):
    page = logged_in.get("/jobs/ingest_prices/notebook")
    assert page.status_code == 200
    assert "def run_ingest_prices" in page.text and "Copy to workspace" in page.text
    assert 'href="/jobs/ingest_prices/notebook.ipynb"' in page.text
    r = logged_in.get("/jobs/ingest_prices/notebook.ipynb")
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/x-ipynb+json")
    assert r.headers["content-disposition"] == 'attachment; filename="ingest_prices.ipynb"'
    nbformat.validate(nbformat.reads(r.text, as_version=4))


def test_copy_to_workspace_adds_suffix(logged_in, post_with_csrf, settings):
    first = post_with_csrf(logged_in, "/jobs/ingest_prices/notebook/copy")
    assert first.status_code == 303
    assert unquote(first.headers["location"]) == "/notebooks/open?path=Jobs (copies)/ingest_prices.ipynb"
    second = post_with_csrf(logged_in, "/jobs/ingest_prices/notebook/copy")
    assert unquote(second.headers["location"]) == "/notebooks/open?path=Jobs (copies)/ingest_prices-2.ipynb"
    copied = settings.notebooks_dir / "Jobs (copies)" / "ingest_prices.ipynb"
    nbformat.validate(nbformat.read(str(copied), as_version=4))
    assert logged_in.post("/jobs/ingest_prices/notebook/copy", follow_redirects=False).status_code == 403  # no CSRF


def test_unknown_job_notebook_is_404(logged_in, post_with_csrf):
    assert logged_in.get("/jobs/nope/notebook").status_code == 404
    assert logged_in.get("/jobs/nope/notebook.ipynb").status_code == 404
    assert post_with_csrf(logged_in, "/jobs/nope/notebook/copy").status_code == 404


def test_script_only_job_shows_its_source(settings, fake_queue, fake_scheduler, db, fake_sql, login, tmp_path):
    from fastapi.testclient import TestClient

    from jobrunner.main import create_app

    repo = tmp_path / "repo"
    (repo / "etl").mkdir(parents=True)
    (repo / "etl" / "ingest_prices.py").write_text("def f():\n    return '<b>'\n", encoding="utf-8")
    app = create_app(dataclasses.replace(settings, repo_dir=repo), queue=fake_queue, scheduler=fake_scheduler,
                     db=db, sql_engine=fake_sql, start_background=False)
    client = TestClient(app)
    login(client)
    assert 'title="Script only — view source"' in client.get("/").text
    page = client.get("/jobs/ingest_prices/notebook").text
    assert "no __main__ block to run" in page and "return &#39;&lt;b&gt;&#39;" in page
    assert "Copy to workspace" not in page
    assert client.get("/jobs/ingest_prices/notebook.ipynb").status_code == 404
