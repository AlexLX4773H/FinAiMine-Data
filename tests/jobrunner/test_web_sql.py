"""The SQL editor page: run, poll, cancel, CSV, history and the engine pill (the engine is a fake here)."""

import re

import pandas as pd
import pytest
from deltalake import write_deltalake
from fastapi.testclient import TestClient

from jobrunner.sql_engine import QueryResult


@pytest.fixture
def one_table(monkeypatch, tmp_path):
    import config.settings as cfg

    path = tmp_path / "t"
    write_deltalake(str(path), pd.DataFrame({"ticker": ["A"], "close_px": [1.0]}))
    monkeypatch.setattr(cfg, "TABLE_PATHS", {"bronze_t": str(path), "gold_later": str(tmp_path / "nope")})
    return path


def done(qid="qx", **kw):
    fields = dict(id=qid, sql="SELECT 1", status="done", started_at="2026-12-06T10:00:00+00:00", duration_ms=2400,
                  columns=["n"], types=["bigint"], rows=[["1"]], truncated=False, error=None)
    fields.update(kw)
    return QueryResult(**fields)


def post(client, url, data=None, **headers):
    return client.post(url, data=data or {}, headers={"X-CSRF-Token": client.csrf, "HX-Request": "true", **headers},
                       follow_redirects=False)


def test_sql_page_has_tree_editor_and_history(logged_in, db, one_table):
    db.add_query("SELECT '<old>'", "2026-12-06T09:00:00+00:00", 12, 1, None, uses_us=False)
    page = logged_in.get("/sql", params={"q": "SELECT 2 <x>"}).text
    assert 'id="sql-editor"' in page and "SELECT 2 &lt;x&gt;</textarea>" in page
    assert 'data-folder="sql:bronze"' in page and 'data-insert="bronze.t"' in page
    assert 'data-insert="close_px"' in page and "DOUBLE" in page
    assert "gold.later" not in page  # not created yet: nothing to query
    assert 'name="limit"' in page and 'value="1000"' in page
    assert "SELECT &#39;&lt;old&gt;&#39;" in page
    assert 'href="/sql"' in page


def test_sql_page_needs_login(client):
    assert client.get("/sql", follow_redirects=False).status_code == 303


def test_run_needs_csrf(logged_in, fake_sql):
    r = logged_in.post("/sql/run", data={"sql": "SELECT 1"}, follow_redirects=False)
    assert r.status_code == 403 and fake_sql.submitted == []


def test_run_refuses_writes(logged_in, fake_sql):
    r = post(logged_in, "/sql/run", {"sql": "DROP TABLE bronze.prices", "limit": "10"})
    assert r.status_code == 400 and "use a notebook" in r.text
    assert fake_sql.submitted == []


def test_run_returns_a_polling_result(logged_in, fake_sql):
    r = post(logged_in, "/sql/run", {"sql": "SELECT 1", "limit": "50"})
    assert r.status_code == 200 and fake_sql.submitted == [("SELECT 1", 50)]
    assert 'hx-get="/sql/results/q1"' in r.text and 'hx-trigger="every 1s"' in r.text
    assert 'hx-swap="outerHTML"' in r.text and 'hx-post="/sql/cancel/q1"' in r.text


def test_run_limit_must_be_a_number(logged_in, fake_sql, settings):
    r = post(logged_in, "/sql/run", {"sql": "SELECT 1", "limit": "lots"})
    assert r.status_code == 400 and "Limit must be a whole number." in r.text
    assert post(logged_in, "/sql/run", {"sql": "SELECT 1", "limit": ""}).status_code == 200
    assert fake_sql.submitted == [("SELECT 1", settings.sql_max_rows)]


def test_second_query_while_busy_is_409(logged_in, fake_sql):
    fake_sql.busy = True
    r = post(logged_in, "/sql/run", {"sql": "SELECT 1", "limit": "10"})
    assert r.status_code == 409 and r.text == "A query is already running."


def test_results_escape_html(logged_in, fake_sql):
    fake_sql.results["qx"] = done(columns=["<b>"], types=["string"], rows=[["<script>alert(1)</script>"], [None]])
    r = logged_in.get("/sql/results/qx")
    assert r.status_code == 200
    assert "<script>alert" not in r.text and "&lt;script&gt;alert(1)&lt;/script&gt;" in r.text
    assert "&lt;b&gt;" in r.text and "<b>" not in r.text
    assert "every 1s" not in r.text  # finished: no more polling
    assert "2 rows" in r.text and "2.4 s" in r.text and 'href="/sql/results/qx.csv"' in r.text
    assert "sqlDone" in r.headers.get("HX-Trigger", "")


def test_truncated_and_failed_results(logged_in, fake_sql):
    fake_sql.results["qt"] = done("qt", truncated=True)
    assert "more not shown" in logged_in.get("/sql/results/qt").text
    fake_sql.results["qe"] = done("qe", status="error", columns=[], rows=[], error="AnalysisException: <nope>")
    page = logged_in.get("/sql/results/qe").text
    assert "AnalysisException: &lt;nope&gt;" in page and ".csv" not in page


def test_unknown_result_is_404(logged_in):
    r = logged_in.get("/sql/results/zzz")
    assert r.status_code == 404 and "Run the query again" in r.text
    assert logged_in.get("/sql/results/zzz.csv").status_code == 404


def test_csv_download_escapes_formulas(logged_in, fake_sql):
    fake_sql.results["qx"] = done(columns=["a", "=b"], rows=[["=1+1", "-0.5"], ["@SUM(A1)", None], ["-x", "+7"]])
    r = logged_in.get("/sql/results/qx.csv")
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/csv")
    assert 'attachment; filename="query-qx.csv"' == r.headers["content-disposition"]
    assert r.text.splitlines() == ["a,'=b", "'=1+1,-0.5", "'@SUM(A1),", "'-x,+7"]


def test_csv_waits_for_the_query(logged_in, fake_sql):
    fake_sql.results["qr"] = done("qr", status="running", rows=[])
    r = logged_in.get("/sql/results/qr.csv")
    assert r.status_code == 409 and "hasn't finished" in r.text


def test_cancel(logged_in, fake_sql):
    fake_sql.results["qr"] = done("qr", status="running", rows=[])
    r = post(logged_in, "/sql/cancel/qr")
    assert r.status_code == 200 and fake_sql.cancelled == ["qr"] and 'id="sql-result"' in r.text
    assert post(logged_in, "/sql/cancel/nope").status_code == 404


def test_history_partial(logged_in, db):
    db.add_query("SELECT * FROM gold.x", "2026-12-06T09:00:00+00:00", 1500, None, "AnalysisException: no x", uses_us=False)
    page = logged_in.get("/sql/history").text
    assert "SELECT * FROM gold.x" in page and "AnalysisException: no x" in page
    assert 'data-load-sql="SELECT * FROM gold.x"' in page


def test_status_pill_shows_engine_state(logged_in, fake_sql, monkeypatch):
    import jobrunner.main as main
    from jobrunner.spark_status import ClusterStatus

    monkeypatch.setattr(main, "fetch_cluster_status", lambda url: ClusterStatus(online=False))
    fake_sql.state = "busy"
    assert "SQL" in logged_in.get("/partials/status").text and "running" in logged_in.get("/partials/status").text
    fake_sql.state = "stopped"
    assert "stopped" in logged_in.get("/partials/status").text
    fake_sql.state = "starting"
    assert "starting" in logged_in.get("/partials/sql-status").text


def test_tables_page_links_to_the_sql_editor(logged_in, one_table):
    page = logged_in.get("/tables").text
    assert 'href="/sql?q=SELECT%20%2A%20FROM%20bronze.t%20LIMIT%20100"' in page


def test_sql_status_poller_targets_itself_not_results(logged_in):
    page = logged_in.get("/sql").text
    assert 'id="sql-form"' in page
    assert 'hx-disinherit="hx-target hx-swap"' in page
    assert 'class="sql-engine" hx-get="/partials/sql-status" hx-trigger="every 5s" hx-target="this"' in page


def test_clear_history_button_and_permissions(app, client_as, login, db):
    admin = client_as("admin")
    reader = client_as("reader")
    writer = client_as("writer")
    app.state.users.create("demoted_viewer", "reader", "viewer-password-1")
    viewer = TestClient(app)
    assert login(viewer, password="viewer-password-1", username="demoted_viewer").status_code == 303
    viewer.csrf = re.search(r'name="csrf-token" content="([^"]+)"', viewer.get("/").text).group(1)
    app.state.users.set_role("demoted_viewer", "viewer")

    # Empty history: button is present in DOM but hidden.
    empty_page = admin.get("/sql").text
    assert 'id="sql-clear-history"' in empty_page
    assert 'data-has-history="0"' in empty_page
    assert 'hidden' in empty_page[empty_page.index('id="sql-clear-history"'):empty_page.index(">Clear History</button>")]

    # Seed queries: anonymous (old), reader1, writer1, and a hidden US query by admin.
    db.add_query("SELECT 1", "2026-12-06T09:00:00+00:00", 10, 1, None, username=None, uses_us=False)
    db.add_query("SELECT 2", "2026-12-06T09:01:00+00:00", 10, 1, None, username="reader1", uses_us=False)
    db.add_query("SELECT 3", "2026-12-06T09:02:00+00:00", 10, 1, None, username="writer1", uses_us=False)
    db.add_query("SELECT * FROM us_gold.secret", "2026-12-06T09:03:00+00:00", 10, 1, None, username="admin", uses_us=True)

    # Confirm message differs between admin and others; button is visible when history has rows.
    admin_sql = admin.get("/sql").text
    assert "Clear the query history of everyone? This can't be undone." in admin_sql.replace("&#39;", "'")
    assert 'data-has-history="1"' in admin_sql
    reader_sql = reader.get("/sql").text
    assert "Clear your own queries from the history? This can't be undone." in reader_sql.replace("&#39;", "'")

    # Missing CSRF refused; viewer refused.
    assert reader.post("/sql/history/clear").status_code == 403
    assert post(viewer, "/sql/history/clear").status_code in (401, 403)

    # Reader clears only their own; anonymous, writer1 and hidden US stay; response leaks nothing of US or counts.
    res = post(reader, "/sql/history/clear")
    assert res.status_code == 200
    assert res.headers["HX-Trigger"] == '{"showToast": "History cleared"}'
    assert "SELECT 2" not in res.text
    assert "SELECT 1" in res.text and "SELECT 3" in res.text
    assert "us_gold" not in res.text and "secret" not in res.text
    assert [q.sql for q in db.list_queries(10, include_us=True)] == [
        "SELECT * FROM us_gold.secret", "SELECT 3", "SELECT 1"
    ]

    # Writer clears only their own.
    res_w = post(writer, "/sql/history/clear")
    assert res_w.status_code == 200
    assert "SELECT 3" not in res_w.text and "SELECT 1" in res_w.text

    # Admin clears everything (including old unnamed row and US row).
    res_a = post(admin, "/sql/history/clear")
    assert res_a.status_code == 200
    assert res_a.headers["HX-Trigger"] == '{"showToast": "History cleared"}'
    assert 'data-has-history="0"' in res_a.text
    assert "No queries yet." in res_a.text
    assert db.list_queries(10, include_us=True) == []
