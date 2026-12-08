"""The Notebooks page: tree, create, open (JupyterLab in a frame), run as a job, rendered output."""

import dataclasses
import json

import pytest

from jobrunner import notebooks as nbs
from jobrunner.db import RunRow


@pytest.fixture
def settings(settings, tmp_path):
    nb = tmp_path / "nb"
    nb.mkdir()
    return dataclasses.replace(settings, notebooks_dir=nb)


def write_nb(settings, rel, title="x"):
    path = settings.notebooks_dir / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(nbs.new_notebook_json(title)), encoding="utf-8")
    return path


def test_notebooks_page_shows_the_tree(logged_in, settings):
    write_nb(settings, "a.ipynb")
    write_nb(settings, "My work/b.ipynb")
    page = logged_in.get("/notebooks").text
    assert 'data-folder="nb:My work"' in page and "a.ipynb" in page and "b.ipynb" in page
    assert '<a href="/notebooks">Notebooks</a>' in page or 'href="/notebooks"' in page


def test_new_notebook_opens_it(logged_in, post_with_csrf, settings):
    (settings.notebooks_dir / "My work").mkdir()
    r = post_with_csrf(logged_in, "/notebooks/new", {"folder": "My work", "name": "Fresh"})
    assert r.status_code == 303
    assert r.headers["location"] == "/notebooks/open?path=My%20work/Fresh.ipynb"
    assert (settings.notebooks_dir / "My work" / "Fresh.ipynb").is_file()


def test_new_notebook_with_a_bad_name_is_400(logged_in, post_with_csrf, settings):
    r = post_with_csrf(logged_in, "/notebooks/new", {"folder": "", "name": "../evil"})
    assert r.status_code == 400 and list(settings.notebooks_dir.iterdir()) == []


def test_new_folder(logged_in, post_with_csrf, settings):
    r = post_with_csrf(logged_in, "/notebooks/folders", {"parent": "", "name": "Research"})
    assert r.status_code == 303 and (settings.notebooks_dir / "Research").is_dir()
    assert post_with_csrf(logged_in, "/notebooks/folders", {"parent": "..", "name": "x"}).status_code == 400


def test_creating_needs_csrf(logged_in, settings):
    r = logged_in.post("/notebooks/new", data={"folder": "", "name": "x"}, follow_redirects=False)
    assert r.status_code == 403 and list(settings.notebooks_dir.iterdir()) == []


@pytest.mark.parametrize("path", ["../x.ipynb", "/etc/passwd.ipynb", "x.py", "", "missing.ipynb"])
def test_run_rejects_bad_paths_and_queues_nothing(logged_in, post_with_csrf, fake_queue, path):
    r = post_with_csrf(logged_in, "/notebooks/run", {"path": path})
    assert r.status_code == 400 and fake_queue.enqueued == []


def test_run_rejects_bad_param_names(logged_in, post_with_csrf, fake_queue, settings):
    write_nb(settings, "a.ipynb")
    r = post_with_csrf(logged_in, "/notebooks/run", {"path": "a.ipynb", "params": "ticker=TCS.NS\n1bad=x"})
    assert r.status_code == 400 and "1bad" in r.text and fake_queue.enqueued == []
    r = post_with_csrf(logged_in, "/notebooks/run", {"path": "a.ipynb", "params": "no equals sign"})
    assert r.status_code == 400 and fake_queue.enqueued == []


def test_run_queues_notebook_target(logged_in, post_with_csrf, fake_queue, settings):
    write_nb(settings, "a.ipynb")
    r = post_with_csrf(logged_in, "/notebooks/run", {"path": "a.ipynb", "params": "ticker=TCS.NS\n"})
    assert (r.status_code, r.headers["location"]) == (303, "/runs/run000000001")
    assert fake_queue.enqueued == [("notebook:a.ipynb", {"ticker": "TCS.NS"}, "manual")]


def test_run_from_htmx_shows_a_toast(logged_in, fake_queue, settings):
    write_nb(settings, "a.ipynb")
    r = logged_in.post("/notebooks/run", data={"path": "a.ipynb"},
                       headers={"X-CSRF-Token": logged_in.csrf, "HX-Request": "true"})
    assert r.status_code == 204 and "Queued: a.ipynb" in json.loads(r.headers["HX-Trigger"])["showToast"]


def test_open_page_frames_jupyter(logged_in, settings):
    write_nb(settings, "a.ipynb")
    page = logged_in.get("/notebooks/open?path=a.ipynb").text
    assert 'src="http://localhost:8888/lab/tree/a.ipynb"' in page
    assert 'href="http://localhost:8888/lab/tree/a.ipynb"' in page  # open in a new tab
    assert logged_in.get("/notebooks/open?path=../x.ipynb").status_code == 404
    assert logged_in.get("/notebooks/open?path=missing.ipynb").status_code == 404


JUPYTER_FORBIDDEN = "JupyterLab is for contributors. Ask the admin for Contributor access."


@pytest.mark.parametrize("role", ["reader", "writer"])
def test_jupyterlab_sends_readers_and_writers_here_with_a_notice(client_as, role):
    client = client_as(role)
    assert JUPYTER_FORBIDDEN in client.get("/notebooks?jupyter=forbidden").text
    assert "JupyterLab is for contributors" not in client.get("/notebooks").text


def test_only_the_forbidden_value_shows_the_notice_and_the_value_is_never_shown(client_as):
    client = client_as("reader")
    page = client.get("/notebooks", params={"jupyter": "<b>forbidden</b>"}).text
    assert "JupyterLab is for contributors" not in page and "<b>forbidden</b>" not in page
    assert "&lt;b&gt;" not in page


def test_unicode_notebook_path_round_trips(logged_in, post_with_csrf, fake_queue, settings):
    rel = "My work/Ölpreis analyse.ipynb"
    write_nb(settings, rel)
    assert "Ölpreis analyse.ipynb" in logged_in.get("/notebooks").text
    page = logged_in.get("/notebooks/open", params={"path": rel}).text
    assert 'src="http://localhost:8888/lab/tree/My%20work/%C3%96lpreis%20analyse.ipynb"' in page
    post_with_csrf(logged_in, "/notebooks/run", {"path": rel})
    assert fake_queue.enqueued == [(f"notebook:{rel}", {}, "manual")]


def test_notebook_row_shows_its_last_run(logged_in, db, settings):
    write_nb(settings, "a.ipynb")
    db.insert_run(RunRow(id="run0000000n1", job_id="notebook:a.ipynb", params={}, status="FAILED", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / "n1.log")))
    page = logged_in.get("/notebooks").text
    assert "Failed" in page and "/runs?job=notebook%3Aa.ipynb" in page


def _notebook_run(db, settings, output, status="SUCCEEDED"):
    db.insert_run(RunRow(id="run0000000n1", job_id="notebook:a.ipynb", params={}, status=status, trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / "n1.log"),
                         output_path=str(output)))


def test_run_output_renders_executed_notebook(logged_in, db, settings, tmp_path):
    executed = nbs.new_notebook_json("ran")
    executed["cells"].append({"id": "ran-1", "cell_type": "code", "metadata": {}, "execution_count": 1, "source": "print(42)",
                              "outputs": [{"output_type": "stream", "name": "stdout", "text": "the answer <42>\n"}]})
    out = tmp_path / "out.ipynb"
    out.write_text(json.dumps(executed), encoding="utf-8")
    _notebook_run(db, settings, out)
    html = logged_in.get("/runs/run0000000n1/output").text
    assert "the answer &lt;42&gt;" in html and "every 3s" not in html
    page = logged_in.get("/runs/run0000000n1").text
    assert "Notebook output" in page and 'href="/runs/run0000000n1?tab=output"' in page
    assert 'hx-get="/runs/run0000000n1/output"' in logged_in.get("/runs/run0000000n1?tab=output").text


def test_run_output_polls_while_running_and_survives_a_half_written_file(logged_in, db, settings, tmp_path):
    out = tmp_path / "out.ipynb"
    out.write_text('{"cells": [', encoding="utf-8")
    _notebook_run(db, settings, out, status="RUNNING")
    r = logged_in.get("/runs/run0000000n1/output")
    assert r.status_code == 200 and "every 3s" in r.text


def test_job_runs_have_no_output_tab(logged_in, db, settings):
    db.insert_run(RunRow(id="run0000000j1", job_id="qa_checks", params={}, status="SUCCEEDED", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(settings.logs_dir / "j1.log")))
    assert "Notebook output" not in logged_in.get("/runs/run0000000j1").text
    assert logged_in.get("/runs/run0000000j1/output").status_code == 404


def test_app_start_seeds_an_empty_notebook_folder(settings, fake_queue, fake_scheduler, db):
    from fastapi.testclient import TestClient

    from jobrunner.main import create_app

    app = create_app(settings, queue=fake_queue, scheduler=fake_scheduler, db=db, start_background=False)
    with TestClient(app):
        pass
    assert (settings.notebooks_dir / nbs.EXAMPLE_NOTEBOOK.name).is_file()


def test_export_single_and_zip_notebooks(logged_in, settings):
    import io
    import zipfile

    import nbformat

    write_nb(settings, "My work/Ölpreis analyse.ipynb", "oil")
    write_nb(settings, "top.ipynb", "top")

    r = logged_in.get("/notebooks/export", params={"path": "My work/Ölpreis analyse.ipynb"})
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("application/x-ipynb+json")
    assert "UTF-8''" in r.headers["content-disposition"]
    nbformat.validate(nbformat.reads(r.text, as_version=4))

    z_all = logged_in.get("/notebooks/export.zip")
    assert z_all.status_code == 200 and z_all.headers["content-type"] == "application/zip"
    with zipfile.ZipFile(io.BytesIO(z_all.content), "r") as zf:
        assert sorted(zf.namelist()) == ["My work/Ölpreis analyse.ipynb", "top.ipynb"]

    z_sub = logged_in.get("/notebooks/export.zip", params={"folder": "My work"})
    assert z_sub.status_code == 200
    with zipfile.ZipFile(io.BytesIO(z_sub.content), "r") as zf:
        assert zf.namelist() == ["Ölpreis analyse.ipynb"]

    assert logged_in.get("/notebooks/export", params={"path": "../evil.ipynb"}).status_code == 404
    assert logged_in.get("/notebooks/export.zip", params={"folder": "../evil"}).status_code == 404


def test_import_ipynb_and_zip_notebooks(logged_in, settings):
    import io
    import zipfile

    nb_bytes = json.dumps(nbs.new_notebook_json("imported")).encode("utf-8")
    (settings.notebooks_dir / "Research").mkdir()

    # Auto-rename when overwrite is off
    r1 = logged_in.post(
        "/notebooks/import",
        data={"csrf_token": logged_in.csrf, "folder": "Research"},
        files=[("files", ("alpha.ipynb", nb_bytes, "application/json"))],
        follow_redirects=False,
    )
    assert r1.status_code == 303 and r1.headers["location"] == "/notebooks?imported=1"
    r2 = logged_in.post(
        "/notebooks/import",
        data={"csrf_token": logged_in.csrf, "folder": "Research"},
        files=[("files", ("alpha.ipynb", nb_bytes, "application/json"))],
        follow_redirects=False,
    )
    assert r2.status_code == 303
    assert (settings.notebooks_dir / "Research" / "alpha.ipynb").is_file()
    assert (settings.notebooks_dir / "Research" / "alpha-2.ipynb").is_file()

    # Overwrite when checked
    updated = json.dumps(nbs.new_notebook_json("updated-title")).encode("utf-8")
    r3 = logged_in.post(
        "/notebooks/import",
        data={"csrf_token": logged_in.csrf, "folder": "Research", "overwrite": "on"},
        files=[("files", ("alpha.ipynb", updated, "application/json"))],
        follow_redirects=False,
    )
    assert r3.status_code == 303
    assert "updated-title" in (settings.notebooks_dir / "Research" / "alpha.ipynb").read_text(encoding="utf-8")

    # Zip import
    zbuf = io.BytesIO()
    with zipfile.ZipFile(zbuf, "w") as zf:
        zf.writestr("Nested/beta.ipynb", nb_bytes)
    rz = logged_in.post(
        "/notebooks/import",
        data={"csrf_token": logged_in.csrf, "folder": ""},
        files=[("files", ("bundle.zip", zbuf.getvalue(), "application/zip"))],
        follow_redirects=False,
    )
    assert rz.status_code == 303 and (settings.notebooks_dir / "Nested" / "beta.ipynb").is_file()

    # Bad upload + CSRF + role checks
    bad = logged_in.post(
        "/notebooks/import",
        data={"csrf_token": logged_in.csrf, "folder": ""},
        files=[("files", ("evil.py", b"print(1)", "text/plain"))],
        follow_redirects=False,
    )
    assert bad.status_code == 400 and "unsupported file type" in bad.text
    assert logged_in.post(
        "/notebooks/import",
        data={"folder": ""},
        files=[("files", ("x.ipynb", nb_bytes, "application/json"))],
        follow_redirects=False,
    ).status_code == 403
    assert "Imported 2 notebooks." in logged_in.get("/notebooks?imported=2").text
    assert "Imported" not in logged_in.get("/notebooks?imported=<b>bad</b>").text
