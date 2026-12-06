from jobrunner.db import RunRow

TEST_PASSWORD = "test-password-123"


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


def test_unknown_run_is_404(logged_in):
    assert logged_in.get("/runs/nope").status_code == 404
