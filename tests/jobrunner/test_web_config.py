"""The Config page (NEW_PLAN_06 D8): view and edit the config files, the run state and their history."""

import dataclasses
import html
import re
import time
from datetime import date
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from config import store
from config.markets import IN, US
from config.store import Attempt, KeyRange, RunMark, SourceState
from jobrunner import tokens
from jobrunner.country import today_ist, today_new_york
from jobrunner.pages import config as config_page
from tests.jobrunner.us_world import workspace_login, world  # noqa: F401

SAVED = "Saved. Jobs use it from their next run."
STALE = "Not saved: this file changed since you opened it."
RANGE = KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))


@pytest.fixture
def settings(settings):
    return dataclasses.replace(settings, host_config_dir="/DATA/FinAiMine/config")


def _post(client, url, data=None):
    return client.post(url, data=data or {}, headers={"X-CSRF-Token": client.csrf})


def _text(response) -> str:
    """The page as a person reads it (the editor's JSON is HTML-escaped in the markup)."""
    return html.unescape(response.text)


def _edited(name, old, new):
    text, tag = store.read_text(name)
    assert old in text
    return text.replace(old, new, 1), tag


def test_reader_sees_every_tab_but_no_save_or_reset(client_as):
    store.save_state("prices", SourceState(source="prices", keys={"TCS.NS": RANGE}))
    c = client_as("reader")
    page = c.get("/config").text
    assert 'href="/config"' in page
    for label in ("Universe", "Ingestion", "Scoring", "Run state", "History"):
        assert f">{label}</a>" in page
    for tab in ("universe", "ingestion", "scoring", "state", "history"):
        r = c.get(f"/config?tab={tab}")
        assert r.status_code == 200, tab
        assert ">Save<" not in r.text and "Reset selected" not in r.text, tab
    assert ">Validate<" in c.get("/config?tab=ingestion").text


def test_page_shows_where_the_files_are_on_the_host(client_as):
    assert "/DATA/FinAiMine/config" in client_as("reader").get("/config").text


def test_contributor_saves_a_valid_edit(client_as):
    c = client_as("contributor")
    new, tag = _edited("ingestion", '"backfill_years": 10', '"backfill_years": 15')
    assert f'name="etag" value="{tag}"' in c.get("/config?tab=ingestion").text
    r = _post(c, "/config/ingestion", {"text": new, "etag": tag})
    assert r.status_code == 200 and SAVED in r.text
    assert store.load("ingestion").backfill_years == 15
    assert store.list_history("ingestion")[0].who == "contributor1"


def test_invalid_edit_is_not_saved_and_keeps_the_posted_text(client_as):
    c = client_as("contributor")
    before = store.read_text("ingestion")
    bad, tag = _edited("ingestion", '"backfill_years": 10', '"backfill_years": 99')
    r = _post(c, "/config/ingestion", {"text": bad, "etag": tag})
    assert r.status_code == 400
    page = _text(r)
    assert "Not saved: 1 problem(s) below." in page and "backfill_years" in page
    assert '"backfill_years": 99' in page
    assert store.read_text("ingestion") == before


def test_stale_save_keeps_the_posted_text(client_as):
    c = client_as("contributor")
    theirs, old_tag = _edited("ingestion", '"overlap_days": 5', '"overlap_days": 6')
    store.save_text("ingestion", theirs, if_match=old_tag, who="someone")
    mine = theirs.replace('"overlap_days": 6', '"overlap_days": 5').replace('"backfill_years": 10', '"backfill_years": 7')
    r = _post(c, "/config/ingestion", {"text": mine, "etag": old_tag})
    assert r.status_code == 409
    page = _text(r)
    assert STALE in page and '"backfill_years": 7' in page
    assert store.load("ingestion").backfill_years == 10


def test_validate_checks_without_saving(client_as):
    c = client_as("reader")
    before = store.read_text("scoring")
    bad, tag = _edited("scoring", '"active_profile": "default"', '"active_profile": "nope"')
    r = _post(c, "/config/scoring/validate", {"text": bad, "etag": tag})
    page = _text(r)
    assert r.status_code == 200 and "1 problem(s)" in page and "nope" in page
    good, _ = store.read_text("scoring")
    assert "Valid. Nothing was saved." in _text(_post(c, "/config/scoring/validate", {"text": good, "etag": tag}))
    assert store.read_text("scoring") == before


def test_a_broken_file_still_opens_with_its_error(client_as):
    (store.root() / "universe.json").write_text('{"schema_version": 1,\n  "stocks": [', encoding="utf-8")
    r = client_as("reader").get("/config?tab=universe")
    assert r.status_code == 200
    page = _text(r)
    assert '"stocks": [' in page and "line 2 column" in page


def test_universe_tab_shows_counts_and_last_dates(client_as):
    store.save_state("prices", SourceState(source="prices", keys={"TCS.NS": RANGE}))
    page = client_as("reader").get("/config?tab=universe").text
    assert "TCS.NS" in page and "2026-12-08" in page
    assert "56 stocks" in page


def test_ingestion_and_scoring_summaries(client_as):
    c = client_as("reader")
    assert "10 years" in c.get("/config?tab=ingestion").text
    scoring = c.get("/config?tab=scoring").text
    assert "momentum" in scoring and "25%" in scoring


def test_writer_resets_selected_keys(client_as, fake_queue):
    store.save_state("prices", SourceState(source="prices", keys={"TCS.NS": RANGE, "INFY.NS": RANGE}))
    w = client_as("writer")
    assert "Reset selected" in w.get("/config?tab=state").text
    r = _post(w, "/config/state/prices/reset", {"keys": ["TCS.NS", "INFY.NS"]})
    assert r.status_code == 200 and "Queued" in r.text
    assert fake_queue.enqueued == [("reset_state", {"source": "prices", "keys": "TCS.NS,INFY.NS"}, "manual")]
    assert fake_queue.started_by == ["writer1"]


def test_reader_cannot_reset(client_as, fake_queue):
    r = _post(client_as("reader"), "/config/state/prices/reset", {"keys": ["TCS.NS"]})
    assert r.status_code == 403 and fake_queue.enqueued == []


def test_reset_needs_a_windowed_source_and_a_key(client_as, fake_queue):
    w = client_as("writer")
    assert _post(w, "/config/state/news/reset", {"keys": ["TCS.NS"]}).status_code == 404
    r = _post(w, "/config/state/prices/reset", {})
    assert r.status_code == 400 and "Pick at least one" in r.text
    assert fake_queue.enqueued == []


def test_restore_puts_an_old_version_back(client_as):
    c = client_as("contributor")
    newer, tag = _edited("ingestion", '"backfill_years": 10', '"backfill_years": 8')
    store.save_text("ingestion", newer, if_match=tag, who="someone")
    version = store.list_history("ingestion")[0].version
    view = c.get(f"/config/ingestion/history/{version}")
    assert view.status_code == 200 and '"backfill_years": 10' in _text(view)
    r = _post(c, f"/config/ingestion/restore/{version}")
    assert r.status_code == 200 and "Restored" in r.text
    assert store.load("ingestion").backfill_years == 10
    assert store.list_history("ingestion")[0].who == "restore-contributor1"


def test_history_tab_says_who_replaced_each_version(client_as):
    newer, tag = _edited("scoring", '"momentum": 0.25', '"momentum": 0.3')
    store.save_text("scoring", newer, if_match=tag, who="someone")
    page = client_as("reader").get("/config?tab=history").text
    assert "replaced by" in page and "someone" in page


def test_unknown_names_and_versions_are_404(client_as):
    c = client_as("contributor")
    assert c.get("/config/universe/history/..%2Funiverse.json").status_code == 404
    assert c.get("/config/universe/history/universe.json").status_code == 404
    assert c.get("/config/universe/history/scoring.20261209T000000000000Z.x.json").status_code == 404
    assert _post(c, "/config/universe/restore/..%2Funiverse.json").status_code == 404
    assert c.get("/config/secrets/history/x.json").status_code == 404
    assert _post(c, "/config/secrets", {"text": "{}", "etag": ""}).status_code == 404


def test_state_tab_links_the_run_and_shows_the_last_attempt(client_as):
    st = SourceState(
        source="prices",
        last_success=RunMark(run_id="r1", job_run_id="run000000042", finished_at="2026-12-09T13:00:00+00:00", rows=12),
        last_attempt=Attempt(run_id="r2", finished_at="2026-12-09T14:00:00+00:00", status="failed",
                             error="HTTPError: 503 from Yahoo", no_data=["OLD.NS"]),
        keys={"TCS.NS": RANGE},
    )
    store.save_state("prices", st)
    page = client_as("reader").get("/config?tab=state").text
    assert 'href="/runs/run000000042"' in page
    assert "HTTPError: 503 from Yahoo" in page and "OLD.NS" in page
    assert "2021-12-09" in page


@pytest.mark.parametrize("last,today,behind", [
    (date(2026, 12, 9), date(2026, 12, 9), 0),     # loaded today
    (date(2026, 12, 4), date(2026, 12, 9), 3),     # Fri -> Wed: Mon, Tue, Wed
    (date(2026, 12, 4), date(2026, 12, 6), 0),     # Fri -> Sun: only the weekend
    (date(2026, 11, 25), date(2026, 12, 9), 10),   # two whole weeks
    (date(2026, 12, 10), date(2026, 12, 9), 0),    # a date ahead of today
])
def test_weekdays_behind(last, today, behind):
    assert config_page._weekdays_behind(last, today) == behind


def test_app_start_creates_the_config_files(app):
    assert all((store.root() / f"{name}.json").exists() for name in store.CONFIG_NAMES)


def test_saved_text_keeps_lf_line_endings(client_as):
    c = client_as("contributor")
    new, tag = _edited("ingestion", '"backfill_years": 10', '"backfill_years": 6')
    assert _post(c, "/config/ingestion", {"text": new.replace("\n", "\r\n"), "etag": tag}).status_code == 200
    assert b"\r\n" not in (store.root() / "ingestion.json").read_bytes()


def test_state_tab_says_how_to_fix_a_broken_state_file(client_as):
    folder = store.root() / "state"
    folder.mkdir(parents=True, exist_ok=True)
    for source in ("prices", "news"):
        (folder / f"{source}.json").write_text("{broken", encoding="utf-8")
    page = _text(client_as("reader").get("/config?tab=state"))
    assert 'run the job "Rebuild run state from tables"' in page
    assert "The next successful run of news replaces it." in page


def _snapshot_tree(folder):
    if not folder.exists():
        return {}
    return {
        p.relative_to(folder).as_posix(): p.read_bytes()
        for p in sorted(folder.rglob("*"))
        if p.is_file()
    }


def _snapshot(market):
    files = _snapshot_tree(store.root(market=market))
    return files if market == US else {k: v for k, v in files.items() if not k.startswith("us/")}


def test_us_config_requires_writer_and_shows_country_tabs(client_as):
    r = client_as("reader")
    assert r.get("/config?market=us").status_code == 403
    assert "market=us" not in r.get("/config").text

    w = client_as("writer")
    page = w.get("/config?market=us")
    assert page.status_code == 200
    assert page.headers.get("cache-control") == "private, no-store"
    assert "/DATA/FinAiMine/config/us" in page.text
    assert 'href="/config"' in page.text and 'href="/config?market=us"' in page.text
    assert "mutual fund" not in page.text.lower() and "AMFI" not in page.text
    assert "503 stocks" in page.text

    ing = w.get("/config?market=us&tab=ingestion").text
    assert "SEC filings" in ing
    assert "Bhavcopy" not in ing and "Mutual funds" not in ing and "NSE" not in ing

    # Unknown market is 422
    assert w.get("/config?market=uk").status_code == 422


def test_us_config_save_restore_reset_leave_india_untouched(client_as, fake_queue):
    store.ensure_seeded()
    store.ensure_seeded(market=US)
    store.save_state("prices", SourceState(source="prices", keys={"TCS.NS": RANGE}))
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": RANGE}), market=US)
    in_before = _snapshot(IN)

    c = client_as("contributor")
    text, tag = store.read_text("ingestion", market=US)
    new_text = text.replace('"backfill_years": 10', '"backfill_years": 7', 1)
    r = _post(c, "/config/ingestion?market=us", {"text": new_text, "etag": tag})
    assert r.status_code == 200 and SAVED in r.text
    assert r.url.query == b"market=us&tab=ingestion&saved=1"
    assert store.load("ingestion", market=US).backfill_years == 7
    assert store.load("ingestion").backfill_years == 10

    version = store.list_history("ingestion", market=US)[0].version
    hist = c.get(f"/config/ingestion/history/{version}?market=us")
    assert hist.status_code == 200 and '"backfill_years": 10' in _text(hist)
    assert f"/config/ingestion/restore/{version}?market=us" in hist.text
    rest = _post(c, f"/config/ingestion/restore/{version}?market=us")
    assert rest.status_code == 200 and "Restored" in rest.text
    assert rest.url.query == b"market=us&tab=ingestion&restored=1"
    assert store.load("ingestion", market=US).backfill_years == 10

    # Reset US run state queues us_reset_state and refuses foreign keys
    bad = _post(c, "/config/state/prices/reset?market=us", {"keys": ["TCS.NS"]})
    assert bad.status_code == 400 and fake_queue.enqueued == []
    ok = _post(c, "/config/state/prices/reset?market=us", {"keys": ["AAPL"]})
    assert ok.status_code == 200 and "Queued" in ok.text
    assert ok.url.query == b"market=us&tab=state&queued=run000000001"
    assert fake_queue.enqueued == [("us_reset_state", {"source": "prices", "keys": "AAPL"}, "manual")]

    assert _snapshot(IN) == in_before


def test_india_config_save_restore_reset_leave_the_us_untouched(client_as, fake_queue):
    store.ensure_seeded()
    store.ensure_seeded(market=US)
    for market, key in ((IN, "TCS.NS"), (US, "AAPL")):
        store.save_state("prices", SourceState(source="prices", keys={key: RANGE}), market=market)
    before, c = _snapshot(US), client_as("contributor")
    text, tag = _edited("ingestion", '"backfill_years": 10', '"backfill_years": 7')
    assert _post(c, "/config/ingestion", {"text": text, "etag": tag}).url.query == b"tab=ingestion&saved=1"
    version = store.list_history("ingestion")[0].version
    assert _post(c, f"/config/ingestion/restore/{version}").url.query == b"tab=ingestion&restored=1"
    assert _post(c, "/config/state/prices/reset", {"keys": ["TCS.NS"]}).status_code == 200
    assert fake_queue.enqueued == [("reset_state", {"source": "prices", "keys": "TCS.NS"}, "manual")]
    assert _snapshot(US) == before


def test_every_form_and_link_of_the_us_config_page_stays_in_the_us(client_as):
    store.ensure_seeded(market=US)
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": RANGE}), market=US)
    text, tag = store.read_text("ingestion", market=US)
    store.save_text("ingestion", text.replace("10", "9", 1), if_match=tag, who="x", market=US)
    version = store.list_history("ingestion", market=US)[0].version
    c, forms = client_as("contributor"), 0
    for path in ("/config?market=us", "/config?market=us&tab=ingestion", "/config?market=us&tab=scoring",
                 "/config?market=us&tab=state", "/config?market=us&tab=history",
                 f"/config/ingestion/history/{version}?market=us"):
        page = _text(c.get(path))
        urls = re.findall(r'(?:action|formaction|href)="(/config[^"]*)"', page)
        assert [u for u in urls if "market=us" not in u and u != "/config" and not u.startswith("/config?tab=")] == []
        forms += len(re.findall(r'action="/config/[^"]*market=us', page))
        # Outside the menu and the country tabs nothing leads to India.
        assert len([u for u in urls if "market=us" not in u]) <= 2, path
    assert forms >= 6


@pytest.mark.parametrize("how", ["cookie", "token"])
def test_an_account_that_loses_the_us_while_sending_changes_nothing(world, fake_queue, how):  # noqa: F811
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": RANGE}), market=US)
    users, db = world.app.state.users, world.db
    c = workspace_login(world, "contributor1")
    text, tag = store.read_text("ingestion", market=US)
    before = _snapshot(US)

    def send(method, path, body, kind="application/json", **headers):
        name = f"token-{method.lower()}"
        if how == "token":
            c.cookies.clear()
            headers["Authorization"] = f"Bearer {tokens.create(db, name, 'contributor')}"
        else:
            headers["X-CSRF-Token"] = c.csrf

        def slowly():
            if how == "token":
                tokens.revoke(db, name)
            else:
                users.set_role("contributor1", "reader")
            yield body

        try:
            return c.request(method, path + "?market=us", content=slowly(), headers={"Content-Type": kind, **headers})
        finally:
            users.set_role("contributor1", "contributor")

    lost = 401 if how == "token" else 403
    changed = text.replace('"backfill_years": 10', '"backfill_years": 7').encode()
    assert send("PUT", "/api/config/ingestion", changed, **{"If-Match": f'"{tag}"'}).status_code == lost
    assert send("POST", "/api/state/prices/reset", b'{"keys": ["AAPL"]}').status_code == lost
    if how == "cookie":
        form = "application/x-www-form-urlencoded"
        assert send("POST", "/config/state/prices/reset", b"keys=AAPL", form).status_code == lost
    assert _snapshot(US) == before
    assert fake_queue.enqueued == []


def test_us_config_api_tokens(client, db, fake_queue):
    store.ensure_seeded(market=US)
    store.save_state("prices", SourceState(source="prices", keys={"AAPL": RANGE}), market=US)

    reader_tok = tokens.create(db, "tok-reader", "reader")
    writer_tok = tokens.create(db, "tok-writer", "writer")
    revoked_tok = tokens.create(db, "tok-revoked", "writer")
    tokens.revoke(db, "tok-revoked")

    # Reader token: 403 on US
    r = client.get("/api/config?market=us", headers={"Authorization": f"Bearer {reader_tok}"})
    assert r.status_code == 403
    assert r.headers.get("cache-control") == "private, no-store"

    # Revoked token: 401 on US
    r = client.get("/api/config?market=us", headers={"Authorization": f"Bearer {revoked_tok}"})
    assert r.status_code == 401

    # Writer token: 200 on US config & state, and reset queues us_reset_state
    auth = {"Authorization": f"Bearer {writer_tok}"}
    assert client.get("/api/config?market=us", headers=auth).status_code == 200
    st = client.get("/api/state/prices?market=us", headers=auth)
    assert st.status_code == 200 and "AAPL" in st.json()["keys"]
    bad = client.post("/api/state/prices/reset?market=us", json={"keys": ["TCS.NS"]}, headers=auth)
    assert bad.status_code == 422 and fake_queue.enqueued == []
    ok = client.post("/api/state/prices/reset?market=us", json={"keys": ["AAPL"]}, headers=auth)
    assert ok.status_code == 202

    # Restoring over the API writes the US file only
    india, (text, tag) = _snapshot(IN), store.read_text("ingestion", market=US)
    store.save_text("ingestion", text.replace('"backfill_years": 10', '"backfill_years": 7'), if_match=tag, who="x", market=US)
    version = store.list_history("ingestion", market=US)[0].version
    editor = {"Authorization": f"Bearer {tokens.create(db, 'tok-editor', 'contributor')}"}
    assert client.post(f"/api/config/ingestion/restore/{version}?market=us", headers=editor).status_code == 200
    assert store.load("ingestion", market=US).backfill_years == 10
    assert _snapshot(IN) == india
    assert fake_queue.enqueued == [("us_reset_state", {"source": "prices", "keys": "AAPL"}, "manual")]


def test_us_config_uses_new_york_date_and_handles_503_rows(app, client_as):
    # India is already on Monday 2026-12-14 while New York is still on Friday 2026-12-11.
    app.dependency_overrides[today_ist] = lambda: date(2026, 12, 14)
    app.dependency_overrides[today_new_york] = lambda: date(2026, 12, 11)
    store.ensure_seeded(market=US)
    u = store.load("universe", market=US)
    keys = {s.ticker: KeyRange(covered_from=date(2021, 12, 11), last_date=date(2026, 12, 10)) for s in u.stocks}
    assert len(keys) == 503
    store.save_state("prices", SourceState(source="prices", keys=keys), market=US)

    w = client_as("writer")
    times = []
    for _ in range(3):  # the fastest of three: another program may take the processor for a moment
        t0 = time.perf_counter()
        ing = w.get("/config?market=us&tab=ingestion").text
        st = w.get("/config?market=us&tab=state").text
        uni = w.get("/config?market=us&tab=universe").text
        times.append(time.perf_counter() - t0)
    assert min(times) < 1.0, f"US config tabs took {min(times):.3f}s"
    assert "from 2016-12-11" in ing  # New York date - 10 years, not India's 2016-12-14
    assert "2026-12-10" in st and '<td class="num">1</td>' in st  # Thu -> Fri is 1 weekday behind (not 2)
    assert "config-universe" in uni and "503 stocks" in uni


def test_jobs_page_uses_job_market_options(client_as):
    w = client_as("writer")
    page = w.get("/").text
    assert 'placeholder="AAPL,BRK-B"' in page
    assert 'placeholder="TCS.NS,INFY.NS · 119551 · NSE"' in page
    pipelines = w.get("/pipelines").text
    assert 'placeholder="AAPL,MSFT,^GSPC"' in pipelines
    assert 'placeholder="RELIANCE.NS,TCS.NS,^NSEI"' in pipelines
    # us_reset_state select must only contain prices and intraday, never bhavcopy or mutual_funds
    start = page.index('/jobs/us_reset_state/run')
    snippet = page[start:start + 900]
    assert '<option value="prices">prices</option>' in snippet
    assert '<option value="intraday">intraday</option>' in snippet
    assert 'bhavcopy' not in snippet and 'mutual_funds' not in snippet


def test_tracking_page_us_links_to_config_and_sql_only_when_table_exists(world):
    w = workspace_login(world, "writer1")
    # Table absent: no SQL link
    no_tbl = w.get("/tracking-requests?market=us").text
    assert "us_operations.tracking_requests" not in no_tbl
    # Break US universe to verify link to US Config page
    us_uni = world.config / "us" / "universe.json"
    saved = us_uni.read_bytes()
    us_uni.write_text("{broken", encoding="utf-8")
    try:
        broken = w.get("/tracking-requests?market=us").text
        assert 'href="/config?market=us&amp;tab=universe"' in broken
    finally:
        us_uni.write_bytes(saved)
    # Create US tracking table: SQL link appears
    tracking_path = Path(world.db.tracking(US).tracking_path)
    write_deltalake(str(tracking_path), pa.table({"request_id": pa.array([], type=pa.string())}), mode="overwrite")
    with_tbl = w.get("/tracking-requests?market=us").text
    assert "View us_operations.tracking_requests in SQL" in with_tbl
    assert "us_operations.tracking_requests" in with_tbl
