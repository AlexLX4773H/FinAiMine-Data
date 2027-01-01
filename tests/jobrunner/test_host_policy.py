"""Tests for strict Host policy, HTTPS ingress, surface isolation, Data host floor, and hidden links."""

import asyncio
import dataclasses
import re
from pathlib import Path

import httpx
import pytest
from starlette.testclient import TestClient

from jobrunner import tokens
from jobrunner.config import Settings, load_settings
from jobrunner.db import Db, RunRow
from jobrunner.host_policy import DASHBOARD_ROUTES, parse_data_url, parse_host_list, parse_raw_host_header
from jobrunner.platform.routes import PRIVATE_PREFIXES
from jobrunner.main import create_app
from jobrunner.ui_session import SESSION_SCOPE_HEADER, UI_SESSION_COOKIE, WORKSPACE_SESSION_COOKIE

DASH_HOST = "dashboard.example.com"
DATA_HOST = "data.example.com"
DASH_ORIGIN = f"https://{DASH_HOST}"
DATA_ORIGIN = f"https://{DATA_HOST}"
TEST_PASSWORD = "test-password-123"
CSRF_RE = re.compile(r'name="csrf_token" value="([^"]+)"')


def _csrf(text: str) -> str:
    return CSRF_RE.search(text).group(1)


def _public_app(tmp_path: Path, fake_queue, fake_scheduler, fake_sql, **over):
    nb = tmp_path / "nb"
    nb.mkdir(exist_ok=True)
    (nb / "demo.ipynb").write_text('{"cells":[],"metadata":{},"nbformat":4,"nbformat_minor":5}', encoding="utf-8")
    base = Settings(
        password=TEST_PASSWORD,
        secret_key="s" * 40,
        state_dir=tmp_path / "state",
        repo_dir=Path(__file__).resolve().parents[2],
        log_retention_days=90,
        lock_wait_s=600,
        spark_master_ui_url="http://spark-master:9080",
        server_host="192.168.1.50",
        notebooks_dir=nb,
        warehouse_files_url="http://192.168.1.50/files/wh",
        notebooks_files_url="http://192.168.1.50/files/nb",
        username="admin",
        return_origins=("http://192.168.1.50:5173", DASH_ORIGIN),
        dashboard_hosts=(DASH_HOST,),
        data_hosts=(DATA_HOST,),
        internal_hosts=(),
        data_url=DATA_ORIGIN,
        signup_enabled=True,
    )
    settings = dataclasses.replace(base, **over)
    db = Db(settings.db_path)
    db.init()
    return create_app(
        settings, queue=fake_queue, scheduler=fake_scheduler, db=db, sql_engine=fake_sql, start_background=False
    )


def test_host_settings_validation_and_defaults():
    base = {"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 40}
    defaults = load_settings(base)
    assert defaults.dashboard_hosts == ()
    assert defaults.data_hosts == ()
    assert defaults.internal_hosts == ()
    assert defaults.data_url == ""

    ok = load_settings({
        **base,
        "JOBRUNNER_DASHBOARD_HOSTS": "Dashboard.Example.com.",
        "JOBRUNNER_DATA_HOSTS": "data.example.com",
        "JOBRUNNER_RETURN_ORIGINS": "https://dashboard.example.com",
        "JOBRUNNER_DATA_URL": "https://data.example.com/",
    })
    assert ok.dashboard_hosts == ("dashboard.example.com",)
    assert ok.data_hosts == ("data.example.com",)
    assert ok.data_url == "https://data.example.com"

    # Dashboard host must appear in RETURN_ORIGINS.
    with pytest.raises(ValueError, match="JOBRUNNER_RETURN_ORIGINS"):
        load_settings({**base, "JOBRUNNER_DASHBOARD_HOSTS": "dashboard.example.com"})

    # Overlap across groups refused.
    with pytest.raises(ValueError, match="overlap"):
        load_settings({
            **base,
            "JOBRUNNER_DASHBOARD_HOSTS": "a.example.com",
            "JOBRUNNER_DATA_HOSTS": "a.example.com",
            "JOBRUNNER_RETURN_ORIGINS": "https://a.example.com",
        })
    with pytest.raises(ValueError, match="overlap"):
        load_settings({
            **base,
            "JOBRUNNER_DATA_HOSTS": "a.example.com",
            "JOBRUNNER_INTERNAL_HOSTS": "a.example.com",
        })

    # Bad entries rejected.
    for bad in ("*.example.com", "a.example.com:443", "a.example.com,,b.example.com", "a.example.com,", "999.1.1.1", "01.2.3.4", "1.2.3", "evil[::1]"):
        with pytest.raises(ValueError):
            parse_host_list(bad, "TEST_HOSTS")

    # DATA_URL must be listed DNS host over HTTPS default port.
    assert parse_data_url("https://data.example.com:443/", ("data.example.com",)) == "https://data.example.com"
    for bad in (
        "http://data.example.com",
        "https://other.example.com",
        "https://data.example.com:8443",
        "https://u@data.example.com",
        "https://data.example.com?x=1",
        "https://data.example.com#f",
        "https://203.0.113.5",
    ):
        with pytest.raises(ValueError):
            parse_data_url(bad, ("data.example.com", "203.0.113.5"))


@pytest.mark.parametrize("raw_headers", [
    [],
    [(b"host", b"a.example.com"), (b"host", b"b.example.com")],
    [(b"host", b"")],
    [(b"host", b" a.example.com")],
    [(b"host", b"a.example.com,b.example.com")],
    [(b"host", b"user@a.example.com")],
    [(b"host", b"a.example.com:0")],
    [(b"host", b"a.example.com:65536")],
    [(b"host", b"a.example.com:080")],
    [(b"host", b"evil[::1]:80")],
    [(b"host", b"[::1]x:80")],
    [(b"host", b"[0:0::1]:80")],
    [(b"host", b"a.example.com\\b")],
])
def test_raw_host_header_rejects_malformed(raw_headers):
    with pytest.raises(ValueError):
        parse_raw_host_header(raw_headers)


def test_raw_host_header_accepts_valid_forms():
    assert parse_raw_host_header([(b"host", b"Dashboard.Example.COM.:443")]) == "dashboard.example.com"
    assert parse_raw_host_header([(b"host", b"[::1]:8090")]) == "[::1]"
    assert parse_raw_host_header([(b"host", b"192.168.1.50:8090")]) == "192.168.1.50"


def test_strict_host_classification_and_https_enforcement(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _public_app(tmp_path, fake_queue, fake_scheduler, fake_sql)

    async def run():
        transport = httpx.ASGITransport(app=app, client=("192.168.1.99", 1234))
        # Implicit internal hosts keep working in strict mode (ruling 4).
        for host in ("localhost:8090", "127.0.0.1:8090", "[::1]:8090", "192.168.1.50:8090", "10.0.0.5:8090",
                     "172.16.0.5:8090", "169.254.1.5:8090", "finaimine-jobs:8090", "casaos.local:8090",
                     "box.lan:8090", "app.home.arpa:8090", "svc.internal:8090"):
            async with httpx.AsyncClient(transport=transport, base_url=f"http://{host}") as c:
                r = await c.get("/api/health")
                assert r.status_code == 200, host

        # Public IPs (incl. RFC 5737 documentation ranges) and unlisted DNS -> 421.
        for host in ("203.0.113.10", "8.8.8.8", "unknown.example.com", "evil.org"):
            async with httpx.AsyncClient(transport=transport, base_url=f"https://{host}") as c:
                r = await c.get("/api/health")
                assert r.status_code == 421 and r.json() == {"detail": "Unknown host."}, host

        # Spoofed X-Forwarded-Host never changes classification.
        async with httpx.AsyncClient(transport=transport, base_url="https://unknown.example.com") as c:
            r = await c.get("/api/health", headers={"X-Forwarded-Host": DATA_HOST})
            assert r.status_code == 421

        # Public host over HTTP without X-Forwarded-Proto -> 400 HTTPS required.
        async with httpx.AsyncClient(transport=transport, base_url=f"http://{DASH_HOST}") as c:
            r = await c.get("/api/health")
            assert r.status_code == 400 and r.json() == {"detail": "HTTPS required."}
            r_http = await c.get("/api/health", headers={"X-Forwarded-Proto": "http"})
            assert r_http.status_code == 400 and r_http.json() == {"detail": "HTTPS required."}
            r_chain = await c.get("/api/health", headers={"X-Forwarded-Proto": "http, https"})
            assert r_chain.status_code == 400 and r_chain.json() == {"detail": "HTTPS required."}

        # Duplicate raw Host header -> 400 Invalid host.
        messages = []

        async def send(msg):
            messages.append(msg)

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        await app(
            {
                "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
                "method": "GET", "scheme": "https", "path": "/api/health", "raw_path": b"/api/health",
                "query_string": b"", "headers": [(b"host", b"dashboard.example.com"), (b"host", b"data.example.com")],
                "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8090),
            },
            receive,
            send,
        )
        assert messages[0]["status"] == 400

        # Public websocket handshake -> denied 1008.
        ws_messages = []

        async def ws_send(msg):
            ws_messages.append(msg)

        await app(
            {
                "type": "websocket", "asgi": {"version": "3.0"}, "http_version": "1.1",
                "scheme": "wss", "path": "/api/health", "raw_path": b"/api/health",
                "query_string": b"", "headers": [(b"host", DATA_HOST.encode("ascii"))],
                "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8090),
            },
            receive,
            ws_send,
        )
        assert ws_messages == [{"type": "websocket.close", "code": 1008}]

    asyncio.run(run())


def test_surface_isolation_cors_paths_and_data_floor(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _public_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("reader1", "reader", "reader-password-1")
    app.state.users.create("reader_plus1", "reader_plus", "plus-password-1")
    app.state.users.create("writer1", "writer", "writer-password-1")
    app.state.users.create("contrib1", "contributor", "contrib-password-1")
    reader_tok = tokens.create(app.state.db, "bot-r", "reader")
    contrib_tok = tokens.create(app.state.db, "bot-c", "contributor")

    async def run():
        transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 1234))

        # Dashboard host: workspace routes 404, signup/ui routes work, no CORS preflight, slash redirect 404, ambiguous path 404.
        async with httpx.AsyncClient(transport=transport, base_url=DASH_ORIGIN) as dash:
            assert (await dash.get("/api/health")).status_code == 200
            assert (await dash.get("/static/logo.svg")).status_code == 200
            assert (await dash.get("/ui/signup-enabled")).status_code == 200
            for forbidden_path in ("/login", "/switch-account", "/api/whoami", "/api/wiki", "/users", "/sql", "/login/", "/ui/login/"):
                assert (await dash.get(forbidden_path)).status_code == 404, forbidden_path
            for bad_path in ("/ui/../login", "/ui/%2e%2e/login", "/ui//login", "/ui/login\\x"):
                assert (await dash.get(bad_path)).status_code == 404, bad_path

            # No CORS grants on public hosts.
            opt = await dash.options("/api/me", headers={"Origin": DASH_ORIGIN, "Access-Control-Request-Method": "GET"})
            assert opt.status_code == 405 and "access-control-allow-origin" not in opt.headers

            # Dashboard CSP hides LAN JupyterLab and keeps form-action 'self'.
            lp = await dash.get("/ui/login")
            assert "frame-src 'none'" in lp.headers["content-security-policy"]
            assert "form-action 'self';" in lp.headers["content-security-policy"]

            # Sign in as reader -> workspace_url null on dashboard!
            r_in = await dash.post(
                "/ui/login",
                data={"username": "reader1", "password": "reader-password-1", "csrf_token": _csrf(lp.text)},
                headers={"Origin": DASH_ORIGIN},
                follow_redirects=False,
            )
            assert r_in.status_code == 303 and r_in.headers["location"] == f"{DASH_ORIGIN}/"
            assert "; secure" in r_in.headers["set-cookie"].lower()
            assert (await dash.get("/api/me")).json()["workspace_url"] is None
            # Spoofed workspace scope rejected on dashboard host.
            assert (await dash.get("/api/me", headers={SESSION_SCOPE_HEADER: "workspace"})).status_code == 401

            # Missing Origin on public write -> 403 Origin not allowed.
            assert (await dash.post(
                "/ui/login",
                data={"username": "reader1", "password": "reader-password-1", "csrf_token": _csrf(lp.text)},
            )).status_code == 403

            # Contributor gets canonical https://data.example.com/ workspace_url on dashboard.
            lp2 = await dash.get("/ui/login?switch=1")
            await dash.post(
                "/ui/login",
                data={"username": "contrib1", "password": "contrib-password-1", "csrf_token": _csrf(lp2.text), "switch": "1"},
                headers={"Origin": DASH_ORIGIN},
                follow_redirects=False,
            )
            assert (await dash.get("/api/me")).json()["workspace_url"] == f"{DATA_ORIGIN}/"

        # Data host: /ui/* and /api/me* 404, contributor floor on login/switch/whoami/wiki/bearer tokens, hidden external links.
        async with httpx.AsyncClient(transport=transport, base_url=DATA_ORIGIN) as data:
            assert (await data.get("/api/health")).status_code == 200
            for forbidden_path in ("/ui/signup-enabled", "/ui/signup", "/ui/login", "/ui/whoami", "/api/me", "/api/me/profile", "/api/stocks"):
                assert (await data.get(forbidden_path)).status_code == 404, forbidden_path
            assert (await data.post("/ui/signup")).status_code == 404

            # Lower-role bearer token gets 403 Contributor or admin access is required; contributor token allowed.
            rt = await data.get("/api/config", headers={"Authorization": f"Bearer {reader_tok}"})
            assert rt.status_code == 403 and rt.json()["detail"] == "Contributor or admin access is required."
            assert (await data.get("/api/config", headers={"Authorization": f"Bearer {contrib_tok}"})).status_code == 200

            lp = await data.get("/login")
            plus = await data.post("/login", headers={"Origin": DATA_ORIGIN}, follow_redirects=False,
                                   data={"username": "reader_plus1", "password": "plus-password-1",
                                         "csrf_token": _csrf(lp.text)})
            assert plus.status_code == 403 and "Contributor or admin access is required." in plus.text
            assert (await data.get("/api/whoami")).status_code == 401

            # Lower-role login refused with 403 Contributor or admin access is required, no session issued.
            lp = await data.get("/login")
            low = await data.post(
                "/login",
                data={"username": "writer1", "password": "writer-password-1", "csrf_token": _csrf(lp.text)},
                headers={"Origin": DATA_ORIGIN},
                follow_redirects=False,
            )
            assert low.status_code == 403 and "Contributor or admin access is required." in low.text
            assert (await data.get("/api/whoami")).status_code == 401

            # Contributor login succeeds; spoofed workspace scope header ignored for home link.
            ok = await data.post(
                "/login",
                data={"username": "contrib1", "password": "contrib-password-1", "csrf_token": _csrf(lp.text)},
                headers={"Origin": DATA_ORIGIN},
                follow_redirects=False,
            )
            assert ok.status_code == 303 and ok.headers["location"] == "/"
            home = (await data.get("/", headers={SESSION_SCOPE_HEADER: "workspace"})).text
            assert '<a class="brand" href="/">' in home
            assert "192.168.1.50:9080" not in home and "192.168.1.50:9180" not in home

            # External links / Jupyter iframe hidden on Data host.
            nb_page = (await data.get("/notebooks")).text
            assert "8888/lab" not in nb_page
            nb_open = (await data.get("/notebooks/open?path=demo.ipynb")).text
            assert "<iframe" not in nb_open and "8888" not in nb_open
            st_page = (await data.get("/storage/notebooks")).text
            assert "8888" not in st_page and "Open in Files" not in st_page
            app.state.db.insert_run(RunRow(
                id="r1", job_id="qa_checks", params={}, status="SUCCEEDED", trigger="manual",
                queued_at="2026-12-01T00:00:00+00:00", log_path=str(tmp_path / "r1.log"),
            ))
            run_hdr = (await data.get("/runs/r1/partials/header")).text
            assert ":9040" not in run_hdr and ":9180" not in run_hdr

            # SSE stream stops when role is dropped below contributor on Data host.
            fake_queue.lines = ["line1", "line2"]
            # Drop role before stream poll yields line1:
            stream_resp = await data.get("/runs/r1/stream")
            assert stream_resp.status_code == 200 and "data: line1" in stream_resp.text
            app.state.users.set_role("contrib1", "reader")
            assert (await data.get("/api/whoami")).status_code == 403
            assert (await data.get("/api/wiki")).status_code == 403
            # Existing session cookie on GET /login is ignored instead of redirect looping!
            assert (await data.get("/login", follow_redirects=False)).status_code == 200

    asyncio.run(run())


def test_sse_stream_terminates_on_lost_permission(tmp_path, fake_queue, fake_scheduler, fake_sql):
    app = _public_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("reader1", "reader", "reader-password-1")
    app.state.db.insert_run(RunRow(
        id="r1", job_id="qa_checks", params={}, status="RUNNING", trigger="manual",
        queued_at="2026-12-01T00:00:00+00:00", log_path=str(tmp_path / "r1.log"),
    ))
    c = TestClient(app)
    lp = c.get("/login")
    assert c.post(
        "/login",
        data={"username": "reader1", "password": "reader-password-1", "csrf_token": _csrf(lp.text)},
        follow_redirects=False,
    ).status_code == 303

    async def dynamic_follow(run_id, poll_s=0.5, keep_going=None):
        yield "first-line"
        app.state.users.set_role("reader1", "viewer")
        if keep_going is not None and not keep_going():
            return
        yield "should-not-appear"

    fake_queue.follow_log = dynamic_follow
    body = c.get("/runs/r1/stream").text
    assert "first-line" in body and "should-not-appear" not in body


def test_public_hosts_accept_single_forwarded_proto_https_and_keep_internal_unchanged(
    tmp_path, fake_queue, fake_scheduler, fake_sql
):
    app = _public_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("contrib1", "contributor", "contrib-password-1")

    async def run():
        transport = httpx.ASGITransport(app=app, client=("172.18.0.5", 1234))

        # Dashboard host arriving over Docker HTTP with single raw X-Forwarded-Proto: https.
        async with httpx.AsyncClient(transport=transport, base_url=f"http://{DASH_HOST}") as dash:
            hdrs = {"X-Forwarded-Proto": "https, http"}
            lp = await dash.get("/ui/login", headers=hdrs)
            assert lp.status_code == 200
            ui_pair = next(
                v for v in lp.headers.get_list("set-cookie") if v.lower().startswith(f"{UI_SESSION_COOKIE}=")
            )
            assert "; secure" in ui_pair.lower()
            r_in = await dash.post(
                "/ui/login",
                data={"username": "contrib1", "password": "contrib-password-1", "csrf_token": _csrf(lp.text)},
                headers={**hdrs, "Origin": DASH_ORIGIN, "Cookie": ui_pair.split(";", 1)[0]},
                follow_redirects=False,
            )
            assert r_in.status_code == 303
            assert r_in.headers["location"] == f"{DASH_ORIGIN}/"
            assert not r_in.headers["location"].startswith("http://")
            set_cookie = next(
                v for v in r_in.headers.get_list("set-cookie") if v.lower().startswith(f"{UI_SESSION_COOKIE}=")
            )
            assert "; secure" in set_cookie.lower()

        # Data host arriving over Docker HTTP with single raw X-Forwarded-Proto: https.
        async with httpx.AsyncClient(transport=transport, base_url=f"http://{DATA_HOST}") as data:
            hdrs = {"X-Forwarded-Proto": "HTTPS"}
            lp = await data.get("/login", headers=hdrs)
            assert lp.status_code == 200
            ws_pair = next(
                v for v in lp.headers.get_list("set-cookie") if v.lower().startswith(f"{WORKSPACE_SESSION_COOKIE}=")
            )
            assert "; secure" in ws_pair.lower()
            r_in = await data.post(
                "/login",
                data={"username": "contrib1", "password": "contrib-password-1", "csrf_token": _csrf(lp.text)},
                headers={**hdrs, "Origin": DATA_ORIGIN, "Cookie": ws_pair.split(";", 1)[0]},
                follow_redirects=False,
            )
            assert r_in.status_code == 303
            assert r_in.headers["location"] == "/"
            assert not r_in.headers["location"].startswith("http://")
            set_cookie = next(
                v for v in r_in.headers.get_list("set-cookie") if v.lower().startswith(f"{WORKSPACE_SESSION_COOKIE}=")
            )
            assert "; secure" in set_cookie.lower()

        # Duplicate X-Forwarded-Proto headers on a public host are rejected with 400.
        dup_messages = []

        async def send(msg):
            dup_messages.append(msg)

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        await app(
            {
                "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
                "method": "GET", "scheme": "http", "path": "/api/health", "raw_path": b"/api/health",
                "query_string": b"",
                "headers": [
                    (b"host", DASH_HOST.encode("ascii")),
                    (b"x-forwarded-proto", b"https"),
                    (b"x-forwarded-proto", b"https"),
                ],
                "client": ("172.18.0.5", 1234), "server": ("127.0.0.1", 8090),
            },
            receive,
            send,
        )
        assert dup_messages[0]["status"] == 400

        # Internal host sending X-Forwarded-Proto: https still gets internal (not public) behavior.
        async with httpx.AsyncClient(transport=transport, base_url="http://192.168.1.50:8090") as lan:
            lp = await lan.get("/login", headers={"X-Forwarded-Proto": "https"})
            assert lp.status_code == 200
            assert "frame-src http://192.168.1.50:8888" in lp.headers["content-security-policy"]
            assert (await lan.get("/ui/login", headers={"X-Forwarded-Proto": "https"})).status_code == 200
            opt = await lan.options(
                "/api/me",
                headers={
                    "X-Forwarded-Proto": "https",
                    "Origin": DASH_ORIGIN,
                    "Access-Control-Request-Method": "GET",
                },
            )
            assert opt.status_code == 200
            assert opt.headers.get("access-control-allow-origin") == DASH_ORIGIN

    asyncio.run(run())


def test_internal_ai_and_jupyter_lookups_stay_internal_in_strict_mode(
    tmp_path, fake_queue, fake_scheduler, fake_sql
):
    app = _public_app(tmp_path, fake_queue, fake_scheduler, fake_sql)
    app.state.users.create("reader1", "reader", "reader-password-1")
    app.state.users.create("contrib1", "contributor", "contrib-password-1")

    async def run():
        transport = httpx.ASGITransport(app=app, client=("172.18.0.9", 54321))
        for internal_host in ("host.docker.internal:8090", "finaimine-jobs:8090"):
            async with httpx.AsyncClient(transport=transport, base_url=f"http://{internal_host}") as c:
                # AI container lookup against /ui/whoami over plain HTTP.
                ui_page = await c.get("/ui/login")
                assert ui_page.status_code == 200
                ui_in = await c.post(
                    "/ui/login",
                    data={"username": "reader1", "password": "reader-password-1", "csrf_token": _csrf(ui_page.text)},
                    follow_redirects=False,
                )
                assert ui_in.status_code == 303
                ui_who = await c.get("/ui/whoami")
                assert ui_who.status_code == 200
                assert ui_who.json() == {"user": "reader1", "role": "reader", "predictions": True, "us_access": False}

                # JupyterLab lookup against /api/whoami over plain HTTP (no Data-host contributor floor).
                ws_page = await c.get("/login")
                assert ws_page.status_code == 200
                ws_in = await c.post(
                    "/login",
                    data={"username": "reader1", "password": "reader-password-1", "csrf_token": _csrf(ws_page.text)},
                    follow_redirects=False,
                )
                assert ws_in.status_code == 303
                assert (await c.get("/api/whoami")).json() == {"user": "reader1", "role": "reader", "us_access": False}

                sw_page = await c.get("/switch-account")
                assert (await c.post(
                    "/switch-account",
                    data={"username": "contrib1", "password": "contrib-password-1", "csrf_token": _csrf(sw_page.text)},
                    follow_redirects=False,
                )).status_code == 303
                assert (await c.get("/api/whoami")).json() == {"user": "contrib1", "role": "contributor", "us_access": True}

    asyncio.run(run())


def test_new_filing_and_calculator_routes_in_dashboard_allowlist():
    assert ("GET", "/api/stocks/{symbol}/shareholding") in DASHBOARD_ROUTES
    assert ("GET", "/api/stocks/{symbol}/financial-performance") in DASHBOARD_ROUTES
    assert ("GET", "/api/funds/calculator/search") in DASHBOARD_ROUTES
    assert ("POST", "/api/funds/calculator/nav") in DASHBOARD_ROUTES
    assert "/api/funds/calculator/" in PRIVATE_PREFIXES
