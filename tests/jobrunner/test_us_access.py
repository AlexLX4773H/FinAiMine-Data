"""US stocks stay out of a Reader's Data workspace: every route, list, link, log and number (``workspace`` has both)."""

import html
import json
import re
import time
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from config import settings as cfg
from config.markets import US
from jobrunner import tokens, us_access, wiki, workspace_view
from jobrunner.db import Db, StepRow
from jobrunner.jobs import JOBS
from jobrunner.pages import assistant
from jobrunner.users import US_ACCESS_DENIED_MSG
from jobrunner.wiki_roles import US_LINE
from tests.jobrunner.test_web_roles import declared_roles
from tests.jobrunner.us_world import (
    NOTEBOOKS,
    SECRET,
    notebook_json,
    words_in,
    workspace_login,
)
from tests.jobrunner.us_world import workspace, world  # noqa: F401  (fixtures)

REPO_ROOT = Path(__file__).resolve().parents[2]


# ------------------------------------------------------------------ every route a Reader may open
@dataclass(frozen=True)
class Hides:
    """``pages`` leave the US out. Each of ``items`` is (a US item, one that doesn't exist): the same 404 for both."""

    pages: tuple[str, ...] = ()
    items: tuple[tuple[str, str], ...] = ()
    allowed: tuple[str, ...] = ()  # words a Reader may still see here; see EXCEPTIONS
    allowed_text: str = ""  # one exact sentence a Reader may see here; the same words elsewhere still count


@dataclass(frozen=True)
class ByMarket:
    """Gets its country from jobrunner.country: India without ``market``, refused with ``market=us``."""

    page: str


@dataclass(frozen=True)
class Nothing:
    """Has nothing of a country."""

    why: str


NO_RUN = "runnothere00"
# Source code serves both countries and is public; the two session answers name the right itself (``us_access``).
EXCEPTIONS = {
    ("GET", "/jobs/{job_id}/notebook"): "the source code of an Indian job",
    ("GET", "/jobs/{job_id}/notebook.ipynb"): "the source code of an Indian job",
    ("GET", "/api/me"): "the field us_access, false for a Reader",
    ("GET", "/api/whoami"): "the field us_access, false for a Reader",
    ("GET", "/ui/whoami"): "the field us_access, false for a Reader",
}
US_RUNS = ("us_run", "failed_us_run", "us_notebook_run", "us_output_run", "us_params_run", "us_pipeline_run",
           "mixed_run", "mixed_us_step")


def _runs(suffix: str = "") -> tuple[tuple[str, str], ...]:
    return tuple((f"/runs/{{{name}}}{suffix}", f"/runs/{NO_RUN}{suffix}") for name in US_RUNS)


def _tables(part: str) -> Hides:
    return Hides(pages=(f"/tables/bronze_instruments/{part}",), items=(
        (f"/tables/us_gold_stock_features/{part}", f"/tables/gold_nothing/{part}"),
        (f"/tables/us_backup_bronze_prices/{part}", f"/tables/gold_nothing/{part}"),
        (f"/tables/us_operations_stocks/{part}", f"/tables/gold_nothing/{part}"),
        (f"/tables/us_backup_operations_stocks/{part}", f"/tables/gold_nothing/{part}"),
        (f"/tables/us_operations_tracking_requests/{part}", f"/tables/gold_nothing/{part}")))


def _storage(root: str, *pairs: tuple[str, str]) -> tuple[tuple[str, str], ...]:
    return tuple((f"/storage/{root}?path={us}", f"/storage/{root}?path={missing}") for us, missing in pairs)


DECISIONS: dict[tuple[str, str], Hides | ByMarket | Nothing] = {
    # Jobs, pipelines, runs, schedules
    ("GET", "/"): Hides(("/",)),
    ("GET", "/partials/jobs"): Hides(("/partials/jobs", "/partials/jobs?view=pipelines")),
    ("GET", "/partials/status"): Hides(("/partials/status",)),
    ("GET", "/api/status"): Hides(("/api/status",)),
    ("GET", "/pipelines"): Hides(("/pipelines",)),
    ("GET", "/pipelines/builtin/{job_id}"): Hides(
        ("/pipelines/builtin/pipeline_daily",), (("/pipelines/builtin/us_pipeline_daily", "/pipelines/builtin/nothing"),)),
    ("GET", "/pipelines/{pipeline_id}"): Hides(
        ("/pipelines/{indian_pipeline}",),
        (("/pipelines/{us_pipeline}", "/pipelines/999"), ("/pipelines/{mixed_pipeline}", "/pipelines/999"))),
    ("GET", "/pipelines/{pipeline_id}/steps"): Hides(
        ("/pipelines/{indian_pipeline}/steps",),
        (("/pipelines/{us_pipeline}/steps", "/pipelines/999/steps"),
         ("/pipelines/{mixed_pipeline}/steps", "/pipelines/999/steps"))),
    ("GET", "/runs"): Hides(("/runs", "/runs?status=FAILED", "/runs?page=2")),
    ("GET", "/runs/{run_id}"): Hides(
        ("/runs/{indian_run}", "/runs/{mixed_indian_step}", "/runs/{mixed_skipped_step}", "/runs/{indian_notebook_run}",
         "/runs/{indian_pipeline_run}"), _runs() + _runs("?tab=output")),
    ("GET", "/runs/{run_id}/partials/header"): Hides(
        ("/runs/{indian_run}/partials/header", "/runs/{mixed_indian_step}/partials/header",
         "/runs/{mixed_skipped_step}/partials/header"), _runs("/partials/header")),
    ("GET", "/runs/{run_id}/partials/steps"): Hides(
        ("/runs/{indian_pipeline_run}/partials/steps",),
        (("/runs/{us_pipeline_run}/partials/steps", f"/runs/{NO_RUN}/partials/steps"),
         ("/runs/{mixed_run}/partials/steps", f"/runs/{NO_RUN}/partials/steps"))),
    ("GET", "/runs/{run_id}/stream"): Hides(("/runs/{indian_run}/stream",), _runs("/stream")),
    ("GET", "/runs/{run_id}/output"): Hides(
        ("/runs/{indian_notebook_run}/output",),
        tuple((f"/runs/{{{name}}}/output", f"/runs/{NO_RUN}/output")
              for name in ("us_notebook_run", "us_output_run", "us_params_run"))),
    ("GET", "/schedules"): Hides(("/schedules",)),
    # The code of jobs
    ("GET", "/jobs/{job_id}/notebook"): Hides(
        ("/jobs/qa_checks/notebook",), (("/jobs/us_ingest_prices/notebook", "/jobs/nothing/notebook"),), ("us_",)),
    ("GET", "/jobs/{job_id}/notebook.ipynb"): Hides(
        ("/jobs/qa_checks/notebook.ipynb",), (("/jobs/us_transform_gold/notebook.ipynb", "/jobs/nothing/notebook.ipynb"),),
        ("us_",)),
    # Data
    ("GET", "/tables"): Hides(("/tables",)),
    ("GET", "/tables/{name}/preview"): _tables("preview"),
    ("GET", "/tables/{name}/schema"): _tables("schema"),
    ("GET", "/tables/{name}/history"): _tables("history"),
    ("GET", "/tables/{name}/ddl"): _tables("ddl"),
    ("GET", "/storage/warehouse"): Hides(
        ("/storage/warehouse", "/storage/warehouse?path=gold", "/storage/warehouse?path=_backup"),
        _storage("warehouse", ("us_gold", "no_gold"), ("us_gold/", "no_gold/"), ("us_gold/stock_features", "no_gold/x"),
                 ("us_gold/stock_features/_delta_log", "no_gold/x/_delta_log"), ("US_GOLD", "no_gold"),
                 ("_backup/us_bronze", "_backup/nothing"), ("gold/../us_gold", "gold/../no_gold"),
                 ("us_operations/tracking_requests", "no_gold/x"))),
    ("GET", "/storage/notebooks"): Hides(
        ("/storage/notebooks", "/storage/notebooks?path=Research"),
        _storage("notebooks", ("Wall Street", "No Street"), ("Wall Street/", "No Street/"))),
    ("GET", "/sql"): Hides(("/sql",)),
    ("GET", "/sql/history"): Hides(("/sql/history",)),
    ("POST", "/sql/history/clear"): Hides(),
    ("GET", "/sql/results/{qid}"): Hides(
        ("/sql/results/indianresult",), (("/sql/results/usresult", "/sql/results/nothing"),
                                         ("/sql/results/usrunning", "/sql/results/nothing"))),
    ("GET", "/sql/results/{qid}.csv"): Hides(
        ("/sql/results/indianresult.csv",), (("/sql/results/usresult.csv", "/sql/results/nothing.csv"),
                                             ("/sql/results/usrunning.csv", "/sql/results/nothing.csv"))),
    ("POST", "/sql/run"): Hides(),  # test_a_us_query_is_refused
    ("POST", "/sql/cancel/{qid}"): Hides(items=(("/sql/cancel/usrunning", "/sql/cancel/nothing"),)),
    # Notebooks
    ("GET", "/notebooks"): Hides(("/notebooks",)),
    ("GET", "/notebooks/export"): Hides(
        ("/notebooks/export?path=india.ipynb",),
        tuple((f"/notebooks/export?path={rel}", "/notebooks/export?path=nothing.ipynb")
              for rel, (_, is_us) in NOTEBOOKS.items() if is_us)),
    ("GET", "/notebooks/export.zip"): Hides(
        ("/notebooks/export.zip", "/notebooks/export.zip?folder=Research"),
        (("/notebooks/export.zip?folder=Wall Street", "/notebooks/export.zip?folder=No Street"),)),
    # Wiki
    ("GET", "/wiki"): Hides(("/wiki", "/wiki?country=us", "/wiki?q=prices", "/wiki?kind=table",
                             "/wiki?entry=guide:us-warehouse", "/wiki?entry=table:us_gold_stock_features&country=us")),
    ("GET", "/api/wiki"): Hides(("/api/wiki",), allowed_text=US_LINE),  # the table of roles names what Reader+ adds
    # The country comes from ?market= through jobrunner.country
    ("GET", "/config"): ByMarket("/config"),
    ("GET", "/config/{name}/history/{version}"): ByMarket("/config/universe/history/1"),
    ("POST", "/config/{name}/validate"): ByMarket("/config/universe/validate"),
    ("GET", "/tracking-requests"): ByMarket("/tracking-requests"),
    ("GET", "/partials/tracking-pending"): Nothing("a number: India's open requests (test_open_requests_count_india_only)"),
    ("GET", "/api/config"): ByMarket("/api/config"),
    ("GET", "/api/config/{name}"): ByMarket("/api/config/universe"),
    ("GET", "/api/config/{name}/history"): ByMarket("/api/config/universe/history"),
    ("GET", "/api/state"): ByMarket("/api/state"),
    ("GET", "/api/state/{source}"): ByMarket("/api/state/prices"),
    ("GET", "/api/market/overview"): ByMarket("/api/market/overview"),
    ("GET", "/api/search"): ByMarket("/api/search?q=re"),
    ("GET", "/api/stocks"): ByMarket("/api/stocks"),
    ("GET", "/api/stocks/{symbol}"): ByMarket("/api/stocks/RELIANCE.NS"),
    ("GET", "/api/stocks/{symbol}/history"): ByMarket("/api/stocks/RELIANCE.NS/history"),
    ("GET", "/api/stocks/{symbol}/intraday"): ByMarket("/api/stocks/NOTHING.NS/intraday"),
    ("GET", "/api/stocks/{symbol}/shareholding"): ByMarket("/api/stocks/RELIANCE.NS/shareholding"),
    ("GET", "/api/stocks/{symbol}/financial-performance"): ByMarket("/api/stocks/RELIANCE.NS/financial-performance"),
    ("GET", "/api/stocks/{symbol}/scores"): ByMarket("/api/stocks/RELIANCE.NS/scores"),
    ("GET", "/api/index/nifty50/history"): Nothing("the Nifty 50, India's index, whatever is asked"),
    ("GET", "/api/index/sp500/history"): Hides(),  # 403 for a Reader: test_the_us_index_is_refused
    ("GET", "/api/news"): ByMarket("/api/news"),
    ("GET", "/api/predictions/board"): ByMarket("/api/predictions/board"),
    ("GET", "/api/predictions/latest"): ByMarket("/api/predictions/latest"),
    ("GET", "/api/predictions/stocks/{symbol}"): ByMarket("/api/predictions/stocks/RELIANCE.NS"),
    ("GET", "/api/tracking/search"): ByMarket("/api/tracking/search?q="),
    ("GET", "/api/tracking/requests"): ByMarket("/api/tracking/requests"),
    ("POST", "/api/tracking/requests"): ByMarket("/api/tracking/requests"),
    # Only India has funds; the US has no such page for anybody (404)
    ("GET", "/api/funds"): Nothing("Indian mutual funds"),
    ("GET", "/api/funds/{code}"): Nothing("an Indian mutual fund"),
    ("GET", "/api/funds/{code}/nav"): Nothing("an Indian mutual fund"),
    ("GET", "/api/funds/calculator/search"): Nothing("Indian mutual funds"),
    ("POST", "/api/funds/calculator/nav"): Nothing("Indian mutual funds"),
    # The account itself
    ("GET", "/settings"): Nothing("the machine, the versions and India's numbers"),
    ("GET", "/partials/sql-status"): Nothing("only whether the SQL engine is stopped, starting, ready or busy"),
    ("GET", "/workspace-assistant"): Nothing("an empty question form"),
    ("POST", "/api/assistant/ask"): Nothing("passed to FinAiMine-AI with the Reader's own session, which decides there"),
    ("GET", "/account"): Nothing("the reader's own account"),
    ("POST", "/account/password"): Nothing("the reader's own account"),
    ("GET", "/api/me"): Nothing("the reader's own account, and whether they may see the US"),
    ("GET", "/api/me/profile"): Nothing("the reader's own account"),
    ("PUT", "/api/me/email"): Nothing("the reader's own account"),
    ("POST", "/api/me/password"): Nothing("the reader's own account"),
    ("POST", "/api/me/access-requests"): Nothing("the reader's own account"),
    ("POST", "/api/me/access-requests/{request_id}/withdraw"): Nothing("the reader's own account"),
    ("GET", "/api/me/state/{key:path}"): Nothing("the reader's own settings; US keys need access (test_us_platform_api)"),
    ("PUT", "/api/me/state/{key:path}"): Nothing("the reader's own settings; US keys need access (test_us_platform_api)"),
    **{(method, f"/api/me/{path}"): Nothing("the account's own Indian holdings") for method, path in (
        ("GET", "portfolios"), ("POST", "portfolios"), ("GET", "portfolios/{portfolio_id}"),
        ("POST", "portfolios/{portfolio_id}/holdings"), ("POST", "portfolios/{portfolio_id}/rename"),
        ("POST", "portfolios/{portfolio_id}/delete"), ("POST", "holdings/match"), ("POST", "holdings/track"))},
    # Signing in and out
    ("GET", "/api/health"): Nothing("only that the app answers"),
    ("GET", "/api/whoami"): Nothing("who is signed in, and whether they may see the US"),
    ("GET", "/ui/whoami"): Nothing("who is signed in, and whether they may see the US"),
    **{(method, path): Nothing("signing in or out") for method, path in (
        ("GET", "/login"), ("POST", "/login"), ("POST", "/logout"), ("GET", "/switch-account"),
        ("POST", "/switch-account"), ("GET", "/ui/login"), ("POST", "/ui/login"), ("POST", "/ui/logout"),
        ("GET", "/ui/switch"), ("GET", "/ui/csrf"), ("GET", "/ui/signup-enabled"), ("GET", "/ui/signup"),
        ("POST", "/ui/signup"))},
}


def test_every_route_a_reader_may_open_has_a_decision(app):
    open_to_readers = {key for key, role in declared_roles(app).items() if role in (None, "viewer", "reader")}
    assert open_to_readers == set(DECISIONS)
    assert set(EXCEPTIONS) <= open_to_readers
    assert {key for key, d in DECISIONS.items() if isinstance(d, Hides) and d.allowed} <= set(EXCEPTIONS)


def fill(world, url: str) -> str:
    return re.sub(r"\{(\w+)\}", lambda m: str(getattr(world.ids, m[1])), url)


def ask(client, method: str, url: str, **headers):
    if method == "POST":
        headers["X-CSRF-Token"] = client.csrf
    return client.request(method, url, headers=headers, follow_redirects=False)


@pytest.fixture
def busy(workspace):
    """A US job is running, a second one waits."""
    workspace.ids.running = workspace.run("us_ingest_prices", status="RUNNING", log=SECRET)
    workspace.ids.waiting = workspace.run("us_ingest_news", status="QUEUED", log="")
    workspace.queue.current_run_id = workspace.ids.running
    workspace.queue.current_step = (2, 3, "US prices (yfinance)")
    workspace.queue.queue_length = 1
    return workspace


@pytest.mark.parametrize("us_user", ["reader_plus1", "writer1"])
def test_every_reader_route_hides_us(busy, us_user):
    """Every list a Reader gets, plain and as an HTMX answer. Reader+ and Writer must find US data."""
    reader, allowed = workspace_login(busy, "reader1"), workspace_login(busy, us_user)
    us_runs = {getattr(busy.ids, name) for name in (*US_RUNS, "running", "waiting")}

    def found_in(answer, url) -> set[str]:
        return {word.lower() for word in words_in(answer, typed=url)} | {run for run in us_runs if run in answer.text}

    problems = []
    for (method, path), decision in DECISIONS.items():
        if not isinstance(decision, Hides) or not decision.pages:
            continue
        found_by_allowed = set()
        for url in (fill(busy, url) for url in decision.pages):
            for headers in ({}, {"HX-Request": "true"}):
                answer = ask(reader, method, url, **headers)
                if decision.allowed_text:
                    answer = SimpleNamespace(text=answer.text.replace(decision.allowed_text, ""),
                                             headers=answer.headers, status_code=answer.status_code)
                found = found_in(answer, url) - set(decision.allowed)
                if answer.status_code != 200 or found:
                    problems.append((url, answer.status_code, sorted(found)))
            found_by_allowed |= found_in(ask(allowed, method, url), url)
        for url, _ in decision.items:
            answer = ask(allowed, method, fill(busy, url))
            found_by_allowed |= found_in(answer, fill(busy, url)) | ({"it opens"} if answer.status_code == 200 else set())
        if not found_by_allowed:
            problems.append((path, f"{us_user} sees nothing of the US here either, so this proves nothing"))
    assert not problems, "\n".join(map(str, problems))


@pytest.mark.parametrize("us_user", ["reader_plus1", "writer1"])
def test_a_link_to_a_us_item_answers_like_one_to_nothing(busy, us_user):
    reader, allowed = workspace_login(busy, "reader1"), workspace_login(busy, us_user)
    busy.ids.usrunning = "usrunning"
    # Linux tells US_GOLD from us_gold, so there it is nobody's folder.
    nobodys = () if (busy.root / "US_GOLD").exists() else ("/storage/warehouse?path=US_GOLD",)
    problems = []
    for (method, path), decision in DECISIONS.items():
        for us_url, missing_url in decision.items if isinstance(decision, Hides) else ():
            for headers in ({}, {"HX-Request": "true"}):
                us_url = fill(busy, us_url)
                got, nothing = ask(reader, method, us_url, **headers), ask(reader, method, missing_url, **headers)
                typed, other = (re.sub(r"^.*?[=]", "", u).strip("/") for u in (us_url, missing_url))
                same = got.text.replace(typed, "…") == nothing.text.replace(other, "…")
                kept = [{k: v for k, v in r.headers.items() if k not in ("content-length", "set-cookie")}
                        for r in (got, nothing)]
                if got.status_code != 404 or nothing.status_code != 404 or not same or kept[0] != kept[1]:
                    problems.append((us_url, got.status_code, got.text[:120], nothing.status_code, nothing.text[:120]))
            if "/../" not in us_url and "/sql/cancel" not in us_url and "/usrunning" not in us_url and us_url not in nobodys:
                answer = ask(allowed, method, us_url)
                if answer.status_code not in (200, 404) or (answer.status_code == 404 and "can't be read" not in answer.text):
                    problems.append((us_url, us_user, answer.status_code, answer.text[:120]))
    assert not problems, "\n".join(map(str, problems))


def test_a_route_with_a_country_refuses_a_reader_the_us(workspace):
    reader = workspace_login(workspace, "reader1")
    for key, decision in DECISIONS.items():
        if not isinstance(decision, ByMarket):
            continue
        url = decision.page
        indian = ask(reader, key[0], url, **{"X-FinAiMine-Session-Scope": "workspace"})
        assert indian.status_code != 403 and not words_in(indian), key
        refused = ask(reader, key[0], url + ("&" if "?" in url else "?") + "market=us",
                      **{"X-FinAiMine-Session-Scope": "workspace"})
        assert (refused.status_code, refused.json()) == (403, {"detail": US_ACCESS_DENIED_MSG}), key


def test_reader_plus_country_gets_match_reader_in_india_and_writer_in_us(workspace):
    plus = workspace_login(workspace, "reader_plus1")
    headers = {"X-FinAiMine-Session-Scope": "workspace"}
    for market, username in (("in", "reader1"), ("us", "writer1")):
        reference = workspace_login(workspace, username)
        for (method, path), decision in DECISIONS.items():
            if method != "GET" or not isinstance(decision, ByMarket):
                continue
            url = decision.page + ("&" if "?" in decision.page else "?") + "market=" + market
            expected = ask(reference, method, url, **headers)
            actual = ask(plus, method, url, **headers)
            assert actual.status_code == expected.status_code != 403, (market, path)
            if path == "/api/tracking/requests":
                # Requests belong to each account. Writer's AAPL request must stay private.
                assert actual.json() == []
            elif path.startswith("/api/") and expected.status_code == 200:
                assert actual.json() == expected.json(), (market, path)


def test_open_requests_count_india_only(workspace):
    workspace.db.tracking(US).upsert_tracking_request(
        "writer1", "ZZTOP", "Yankee Top", "NMS", "EQUITY", "2026-12-08T10:00:00+00:00", False, None, None)

    def open_requests(name):
        page = workspace_login(workspace, name).get("/partials/tracking-pending").text
        return int(re.search(r"\d+", re.sub(r"<[^>]*>", "", page))[0])

    assert (open_requests("reader1"), open_requests("writer1")) == (1, 2)


def test_the_us_index_is_refused(workspace):
    answer = workspace.client("reader").get("/api/index/sp500/history")
    assert (answer.status_code, answer.json()) == (403, {"detail": US_ACCESS_DENIED_MSG})


def test_routes_without_a_country_say_nothing_of_the_us(workspace, monkeypatch):
    (workspace.config / "us" / "universe.json").write_text("{ broken", encoding="utf-8")
    monkeypatch.setattr(cfg, "CONFIG_STORE_PATH", workspace.config)
    reader = workspace_login(workspace, "reader1")
    for (method, path), decision in DECISIONS.items():
        if method == "GET" and isinstance(decision, Nothing) and "{" not in path:
            found = {word.lower() for word in words_in(reader.get(path, follow_redirects=False))}
            assert found <= ({"us_"} if (method, path) in EXCEPTIONS else set()), (path, found)
    assert all(reader.get(path).json()["us_access"] is False for path in ("/api/me", "/api/whoami"))


def test_the_assistant_is_asked_with_the_readers_own_session(workspace, monkeypatch):
    sent = {}

    class Upstream:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return None

        async def post(self, url, *, json, headers):
            sent.update(headers)
            return httpx.Response(200, json={"answer": "ok", "sources": []}, request=httpx.Request("POST", url))

    monkeypatch.setattr(assistant.httpx, "AsyncClient", Upstream)
    reader = workspace_login(workspace, "reader1")
    answer = reader.post("/api/assistant/ask", json={"question": "Which tables hold US prices?"},
                         headers={"X-CSRF-Token": reader.csrf})
    assert answer.status_code == 200 and sent["X-FinAiMine-Expected-User"] == "reader1"


# ------------------------------------------------------------------ lists that must not give away what they left out
@pytest.mark.parametrize("username", ["reader1", "reader_plus1"])
def test_a_reader_finds_every_indian_item(workspace, username):
    reader, writer = workspace_login(workspace, username), workspace_login(workspace, "writer1")
    jobs = html.unescape(reader.get("/").text)
    assert all(spec.title in jobs for spec in JOBS.values() if spec.market == "IN" and not spec.is_pipeline)
    runs = reader.get("/runs").text
    ids = workspace.ids
    assert all(run in runs for run in (ids.indian_run, ids.indian_notebook_run, ids.indian_pipeline_run))
    assert ids.mixed_indian_step not in runs  # a step isn't a run of its own, for nobody
    assert "Morning" in reader.get("/pipelines").text and "Morning run" in reader.get("/schedules").text
    notebooks = reader.get("/notebooks").text
    assert all(Path(rel).name in notebooks for rel, (_, is_us) in NOTEBOOKS.items() if not is_us)
    assert "gold.stock_features" in reader.get("/sql").text and "Yankee mix" in writer.get("/schedules").text


def test_a_waiting_us_schedule_is_not_mentioned_to_a_reader(workspace, fake_scheduler):
    us = [s.id for s in workspace.db.list_schedules() if s.job_id.startswith("us_")]
    assert us
    fake_scheduler.waits = ("no internet connection", frozenset(us))
    assert "Waiting to start" not in workspace_login(workspace, "reader1").get("/schedules").text
    assert "Waiting to start" in workspace_login(workspace, "writer1").get("/schedules").text


def test_a_filter_on_a_us_job_is_a_filter_on_an_unknown_one(workspace):
    reader = workspace_login(workspace, "reader1")
    for us, unknown in (("us_ingest_prices", "xx_ingest_prices"), ("notebook:Yankee.ipynb", "notebook:Nobody.ipynb"),
                        (f"pipeline:{workspace.ids.us_pipeline}", "pipeline:999")):
        got, nothing = (re.sub(r"updated .*? IST|/switch-account[^\"]*", "", reader.get("/runs", params={"job": job}).text)
                        .replace('content="' + reader.csrf, "") for job in (us, unknown))
        plain = got.replace(us.replace(":", "%3A"), "J").replace(us, "J").replace("Yankee.ipynb", "N") \
            .replace(f"Pipeline {workspace.ids.us_pipeline} (", "P (")
        other = nothing.replace(unknown.replace(":", "%3A"), "J").replace(unknown, "J").replace("Nobody.ipynb", "N") \
            .replace("Pipeline 999 (", "P (")
        assert plain == other
        assert "No runs yet." in got


def test_an_indian_step_of_a_mixed_pipeline_has_no_trace_of_it(workspace):
    reader, writer = workspace_login(workspace, "reader1"), workspace_login(workspace, "writer1")
    ids = workspace.ids
    for step, number in ((ids.mixed_indian_step, 1), (ids.mixed_skipped_step, 3)):
        for url in (f"/runs/{step}", f"/runs/{step}/partials/header"):
            seen = html.unescape(reader.get(url).text)
            assert ids.mixed_run not in seen and "Step " not in seen and "earlier step" not in seen
            assert f"Step {number} of 3" in writer.get(url).text
    assert "earlier step didn't succeed" in html.unescape(writer.get(f"/runs/{ids.mixed_skipped_step}").text)
    # The step of an Indian pipeline keeps its link.
    step = workspace.run("ingest_prices", parent_run_id=ids.indian_pipeline_run, step_index=0)
    assert "Step 1 of 2" in reader.get(f"/runs/{step}").text


def test_reader_sees_nothing_of_us_via_step_or_search(workspace):
    reader, writer = workspace_login(workspace, "reader1"), workspace_login(workspace, "writer1")
    us_builtin = workspace.run("us_pipeline_daily", started_by="writer1")
    assert writer.get(f"/runs/{us_builtin}?step=us_ingest_prices").status_code == 200
    for url in (
        f"/runs/{us_builtin}?step=us_ingest_prices",
        f"/runs/{us_builtin}/partials/header?step=us_ingest_prices",
        f"/runs/{us_builtin}/stream?step=us_ingest_prices",
    ):
        assert reader.get(url).status_code == 404, url
    for query in ("us_pipeline_daily", "US full", us_builtin, "Yankee", "writer1"):
        res = reader.get("/runs", params={"q": query})
        assert res.status_code == 200
        table = res.text[res.text.index('id="runs-table"'):]
        assert f'href="/runs/{us_builtin}"' not in table
        assert f'href="/runs/{workspace.ids.us_run}"' not in table


def test_pages_of_runs_stay_full(workspace):
    for number in range(130):
        workspace.run("ingest_news" if number % 2 else "us_ingest_news")
        if number % 10 == 0:
            workspace.run("notebook:Yankee.ipynb", output=NOTEBOOKS["Yankee.ipynb"][0])
    reader = workspace_login(workspace, "reader1")
    seen, page = [], 1
    while True:
        text = reader.get("/runs", params={"page": page}).text
        rows = re.findall(r'<td><a href="/runs/(\w+)"', text)
        seen += rows
        if "Older →" not in text:
            break
        assert len(rows) == 50
        page += 1
    assert page == 2 and len(seen) == len(set(seen)) == 65 + 3
    assert seen == [r.id for r in workspace.db.list_runs(limit=1000) if r.id in set(seen)]


def test_active_runs_count_only_visible_ones(busy):
    assert "Nothing is running" in workspace_login(busy, "reader1").get("/runs").text
    assert "2 running or waiting" in workspace_login(busy, "writer1").get("/runs").text
    busy.run("ingest_news", status="QUEUED")
    assert "1 running or waiting" in workspace_login(busy, "reader1").get("/runs").text


def test_while_something_us_runs_a_reader_only_hears_that_something_does(busy):
    reader, writer = workspace_login(busy, "reader1"), workspace_login(busy, "writer1")
    status = reader.get("/partials/status").text
    assert "Another job is running" in status and "/runs/" not in status and "step" not in status
    assert "Queue 1" in status
    assert reader.get("/api/status").json() == {
        "running": "Another job is running", "queue": 1, "spark": writer.get("/api/status").json()["spark"]}
    assert writer.get("/api/status").json()["running"] == busy.ids.running
    assert f'href="/runs/{busy.ids.running}">⟳ US prices (yfinance) · step 2/3</a>' in writer.get("/partials/status").text
    busy.queue.current_run_id, busy.queue.current_step = busy.ids.mixed_run, (1, 3, "News")
    assert "Another job is running" in reader.get("/partials/status").text
    busy.queue.current_run_id, busy.queue.current_step = busy.ids.indian_run, None
    assert f'href="/runs/{busy.ids.indian_run}"' in reader.get("/partials/status").text
    assert reader.get("/api/status").json()["running"] == busy.ids.indian_run


def test_totals_leave_the_us_out(workspace):
    reader = workspace_login(workspace, "reader1")

    def page_of(url):  # without the token, and the times of the folders this test changes
        return re.sub(r'content="[^"]+"|(<time[^>]*>|\d{4}-\d\d-\d\dT)[^<"]*', "", reader.get(url).text)

    before = {url: page_of(url)
              for url in ("/tables", "/storage/warehouse", "/storage/warehouse?path=_backup", "/notebooks",
                          "/storage/notebooks", "/storage/notebooks?path=Research", "/sql")}
    for rel, (_, is_us) in NOTEBOOKS.items():
        if is_us:
            (workspace.notebooks / rel).unlink()
    (workspace.notebooks / "Wall Street").rmdir()
    for folder in ("us_gold", "us_silver", "us_operations", "us_bronze", "_backup/us_bronze"):
        path = workspace.root / folder
        if path.exists():
            path.rename(workspace.root.parent / folder.replace("/", "-"))
    for url, page in before.items():
        assert page_of(url) == page, url


def test_the_wiki_of_a_reader_has_nothing_of_the_us(workspace):
    reader, writer = workspace_login(workspace, "reader1"), workspace_login(workspace, "writer1")
    entries = reader.get("/api/wiki").json()["entries"]
    everything = writer.get("/api/wiki").json()["entries"]
    assert {e["market"] for e in entries} == {"in", "both"}
    assert entries == [e for e in everything if e["market"] != "us"]
    ids = {e["id"] for e in entries}
    assert all(link["id"] in ids for e in entries for links in e["links"].values() for link in links)
    page = reader.get("/wiki", params={"country": "us"}).text
    assert "0 results" in page and "United States" not in page and "No entries found" in page
    assert "United States" in writer.get("/wiki").text


def test_wiki_and_pages_agree_on_what_is_us(workspace):
    """The wiki marks each item with a country; the pages hide exactly the ones it marks as US."""
    entries = {e["id"]: e["market"] for e in wiki.build_catalog(workspace.settings, workspace.db)}
    rules = us_access.UsRules(workspace.db, workspace.settings)
    for rel, (_, is_us) in NOTEBOOKS.items():
        assert (entries[f"notebook:{rel}"] == "us") == is_us == (rules.notebook(rel) == "us"), rel
    for pipeline in workspace.db.list_pipelines():
        assert entries[f"pipeline:{pipeline.id}"] == rules.target(f"pipeline:{pipeline.id}")
    for schedule in workspace.db.list_schedules():
        assert entries[f"schedule:{schedule.id}"] == rules.only(schedule.job_id, schedule.params)
    for job in JOBS.values():
        assert entries[f"{'pipeline' if job.is_pipeline else 'job'}:{job.id}"] == rules.target(job.id), job.id


def test_the_country_tabs_of_config_and_tracking(workspace):
    reader, writer = workspace_login(workspace, "reader1"), workspace_login(workspace, "writer1")
    for url in ("/config", "/tracking-requests"):
        assert "market=us" not in reader.get(url).text and "market=us" in writer.get(url).text
        assert "AAPL" not in reader.get(url).text


# ------------------------------------------------------------------ what counts as US
@pytest.fixture
def folder_of_notebooks(tmp_path):
    """Only what the rules need, without an app."""
    settings = SimpleNamespace(notebooks_dir=tmp_path / "notebooks")
    settings.notebooks_dir.mkdir()
    return Db(tmp_path / "jobrunner.db"), settings


@pytest.mark.parametrize("source, is_us", [
    ("%run other.ipynb", True), ('%run "other.ipynb"', True), ("%run -i ./other.ipynb", True),
    ("%run gone.ipynb", True), ("%run indian.ipynb", False), ("%run helper.py", False), ("%run $name", True),
    ("get_ipython().run_line_magic('run', 'other.ipynb')", True),
    ("get_ipython().run_line_magic('run', 'indian.ipynb')", False),
    ("import papermill as pm\npm.execute_notebook('other.ipynb', 'out.ipynb')", True),
    ("pm.execute_notebook(\n    input_path='indian.ipynb', output_path='out.ipynb')", False),
    ("pm.execute_notebook(name, 'out.ipynb')", True), ("pm.execute_notebook(f'{x}.ipynb', 'o.ipynb')", True),
    ("nbformat.read('other.ipynb', as_version=4)", True), ("nbformat.read('gone.ipynb', 4)", True),
    ("nbformat.read(path, 4)", True), ("nbformat.read(open('indian.ipynb'), 4)", False),
    ("nbformat.read(open('other.ipynb'), 4)", True),
    ("!papermill other.ipynb out.ipynb", True), ("!papermill indian.ipynb out.ipynb", False),
    ("!papermill $f out.ipynb", True), ("!jupyter nbconvert --execute other.ipynb", True),
    ("!pip install papermill", False), ("import papermill", False), ("json.load(open('other.ipynb'))", True),
    ("print('see indian.ipynb')", False), ("print('saved report.ipynb')", False), ("%run loop.ipynb", False),
    ("%run chain.ipynb", True), ("%run 'My folder/deep.ipynb'", True), ("%run ../outside.ipynb", True),
    ("open('/config/us/universe.json')", True), ("root / 'us' / 'universe.json'", True),
    ("open('/data/config/universe.json')", False), ("requests.get(url, params={'market': 'us'})", True),
    ("bonus_rate = previous_us = 1", False),
])
def test_what_makes_a_notebook_us(folder_of_notebooks, source, is_us):
    db, settings = folder_of_notebooks
    folder = settings.notebooks_dir / "check"
    (folder / "My folder").mkdir(parents=True)
    for name, text in {"other": "spark.table('us_gold.x')", "indian": "spark.table('gold.stock_features')",
                       "loop": "%run loop.ipynb", "chain": "%run indian.ipynb\n%run other.ipynb",
                       "My folder/deep": "%run other.ipynb"}.items():
        (folder / f"{name}.ipynb").write_text(notebook_json(text), encoding="utf-8")
    (folder / "asked.ipynb").write_text(notebook_json(source), encoding="utf-8")
    verdict = us_access.UsRules(db, settings).notebook("check/asked.ipynb")
    assert (verdict == "us") == is_us, verdict


def test_text_split_over_lines_and_metadata_count_too(workspace):
    path = workspace.notebooks / "x.ipynb"
    for text in (notebook_json("1", output=None, papermill={"parameters": {"market": "US"}}),
                 json.dumps({"cells": [{"cell_type": "code", "source": "1", "outputs": [{"text": ["u", "s_gold.x"]}]}]}),
                 json.dumps({"cells": [{"cell_type": "raw", "source": ["us_", "gold"]}]})):
        path.write_text(text, encoding="utf-8")
        assert us_access.UsRules(workspace.db, workspace.settings).notebook("x.ipynb") == "us"


def test_a_name_alone_can_make_an_item_us(workspace):
    for rel in ("us_report.ipynb", "us_notes/plain.ipynb"):
        path = workspace.notebooks / rel
        path.parent.mkdir(exist_ok=True)
        path.write_text(notebook_json("1"), encoding="utf-8")
    (workspace.notebooks / "us_export.csv").write_text("a", encoding="utf-8")
    (workspace.notebooks / "us_empty").mkdir()
    (workspace.notebooks / "Empty").mkdir()
    reader = workspace_login(workspace, "reader1")
    for url in ("/notebooks", "/storage/notebooks"):
        page = reader.get(url).text
        assert "us_" not in page and "Empty" in page
    for url in ("/notebooks/export?path=us_report.ipynb", "/storage/notebooks?path=us_empty"):
        assert reader.get(url).status_code == 404


def test_targets_that_are_gone(workspace):
    rules = us_access.UsRules(workspace.db, workspace.settings)
    db = workspace.db
    only = {"us_old_job": "us", "old_job": "us", "pipeline:99": "us", "notebook:gone.ipynb": "us", "?": "us"}
    assert {target: rules.only(target, {}) for target in only} == only
    indian = db.save_pipeline(None, "Still here", "", [StepRow("job", "ingest_prices", {}, 5),
                                                       StepRow("notebook", "gone.ipynb", {}, 5)])
    named = db.save_pipeline(None, "Named", "", [StepRow("job", "ingest_prices", {}, 5),
                                                 StepRow("notebook", "us_gone.ipynb", {}, 5)])
    params = db.save_pipeline(None, "Params", "", [StepRow("notebook", "plain.ipynb", {"market": "US"}, 5)])
    assert [rules.target(f"pipeline:{p}") for p in (indian, named, params)] == ["in", "us", "us"]
    reader = workspace_login(workspace, "reader1")
    page = reader.get("/pipelines").text
    assert "Still here" in page and "Named" not in page and "Params" not in page
    old, old_us = workspace.run("old_job"), workspace.run("us_old_job")
    assert reader.get(f"/runs/{old}").status_code == 200 and reader.get(f"/runs/{old_us}").status_code == 404


def test_a_run_is_judged_by_what_it_ran_then(workspace):
    db, ids, reader = workspace.db, workspace.ids, workspace_login(workspace, "reader1")
    # The Indian pipeline becomes a US one: its old run stays, under a name that says nothing.
    db.save_pipeline(ids.indian_pipeline, "Wall Street now", "", [StepRow("job", "us_ingest_prices", {}, 5)])
    assert reader.get(f"/runs/{ids.indian_pipeline_run}").status_code == 200
    page = reader.get("/runs").text
    assert ids.indian_pipeline_run in page and "Wall Street" not in page
    assert f"Pipeline {ids.indian_pipeline} (deleted)" in page
    # And the US pipeline an Indian one: its old run stays hidden, also once the pipeline is deleted.
    db.save_pipeline(ids.us_pipeline, "Home", "", [StepRow("job", "ingest_prices", {}, 5)])
    assert reader.get(f"/runs/{ids.us_pipeline_run}").status_code == 404
    db.delete_pipeline(ids.us_pipeline)
    assert reader.get(f"/runs/{ids.us_pipeline_run}").status_code == 404
    # A pipeline run without readable steps can't be placed.
    for spec in (None, {}, {"steps": "x"}, {"steps": [1]}, {"steps": []}):
        assert reader.get(f"/runs/{workspace.run('pipeline:50', spec=spec)}").status_code == 404
    # A step's executed notebook shows US data, though the notebook doesn't any more.
    parent = workspace.run("pipeline:50", spec=workspace.spec("Quiet", ("notebook", "plain.ipynb")))
    assert reader.get(f"/runs/{parent}").status_code == 200
    child = workspace.run("notebook:plain.ipynb", parent_run_id=parent, step_index=0, output=notebook_json("1", output=SECRET))
    assert [reader.get(f"/runs/{r}").status_code for r in (child, parent)] == [404, 404]


def test_a_notebook_run_counts_by_whatever_can_still_be_read(workspace):
    reader = workspace_login(workspace, "reader1")
    indian = NOTEBOOKS["india.ipynb"][0]
    cases = {
        "gone, output Indian": (workspace.run("notebook:gone.ipynb", output=indian), 200),
        "gone, output US": (workspace.run("notebook:gone.ipynb", output=notebook_json("x", output=SECRET)), 404),
        "gone, no output": (workspace.run("notebook:gone.ipynb"), 404),
        "there, no output yet": (workspace.run("notebook:india.ipynb"), 200),
        "there, output half written": (workspace.run("notebook:india.ipynb", output='{"cells": ['), 200),
        "gone, output half written": (workspace.run("notebook:gone.ipynb", output='{"cells": ['), 404),
        "now US": (workspace.run("notebook:Yankee.ipynb", output=indian), 404),
    }
    assert {name: reader.get(f"/runs/{run}").status_code for name, (run, _) in cases.items()} \
        == {name: status for name, (_, status) in cases.items()}


def test_a_notebook_that_turns_us_is_hidden_from_the_next_request_on(workspace):
    reader = workspace_login(workspace, "reader1")
    assert "india.ipynb" in reader.get("/notebooks").text
    path = workspace.notebooks / "india.ipynb"
    path.write_text(notebook_json("spark.table('us_gold.x')"), encoding="utf-8")
    assert "india.ipynb" not in reader.get("/notebooks").text
    assert reader.get("/notebooks/export", params={"path": "india.ipynb"}).status_code == 404
    assert reader.get(f"/runs/{workspace.ids.indian_notebook_run}").status_code == 404
    assert "Morning<" not in reader.get("/pipelines").text


# ------------------------------------------------------------------ losing access
def test_a_missing_account_counts_as_a_reader(workspace):
    view = workspace_view.WorkspaceView(None, workspace.db, workspace.settings, workspace.queue, workspace.sql)
    assert not view.sees_us
    assert not [key for key in view.tables() if key.startswith("us_")]
    assert view.run(workspace.ids.us_run) is None


def test_a_log_stops_when_its_reader_may_no_longer_see_it(workspace):
    lines = ["one", "two", "three"]

    async def follow(run_id, poll_s=0.5, keep_going=None):
        for line in lines:
            if keep_going is not None and not keep_going():
                return
            yield line
            if line == "two":
                workspace.app.state.users.set_role("writer1", "reader")

    workspace.queue.follow_log = follow
    writer = workspace_login(workspace, "writer1")
    assert writer.get(f"/runs/{workspace.ids.us_run}/stream").text == "data: one\n\ndata: two\n\n"
    workspace.app.state.users.set_role("writer1", "writer")
    writer = workspace_login(workspace, "writer1")
    indian = writer.get(f"/runs/{workspace.ids.indian_run}/stream").text  # India's log goes on
    assert "data: three" in indian and "event: done\ndata: SUCCEEDED" in indian


def test_a_log_ends_without_its_status_when_access_is_lost_at_the_end(workspace):
    async def follow(run_id, poll_s=0.5, keep_going=None):
        yield "one"
        workspace.app.state.users.set_role("writer1", "reader")

    writer = workspace_login(workspace, "writer1")
    workspace.queue.follow_log = follow
    assert "event: done" not in writer.get(f"/runs/{workspace.ids.us_run}/stream").text


def test_a_us_result_is_gone_once_its_owner_lost_access(workspace):
    writer = workspace_login(workspace, "writer1")
    assert "AAPL" in writer.get("/sql/results/usresult").text
    workspace.app.state.users.set_role("writer1", "reader")
    assert writer.get("/sql/results/usresult").status_code == 404
    assert "us_gold" not in writer.get("/sql/history").text  # also what they ran themselves


SLOW_WRITES = [  # what a Writer or Contributor may start, with a US item: the same answer as for one that doesn't exist
    ("/jobs/us_ingest_prices/run", {}, 404, "No such job"),
    ("/runs/{us_run}/cancel", {}, 404, "No such run"),
    ("/pipelines/{us_pipeline}/run", {}, 404, "No such pipeline"),
    ("/schedules/{us_schedule}/run-now", {}, 404, "No such schedule"),
    ("/notebooks/run", {"path": "Yankee.ipynb"}, 400, "notebook not found: Yankee.ipynb"),
    ("/schedules/{us_schedule}", {"name": "x", "job_id": "ingest_prices", "cron": "0 7 * * *"}, 404, "No such schedule"),
    ("/schedules", {"name": "x", "job_id": "us_ingest_prices", "cron": "0 7 * * *"}, 400, "unknown job: us_ingest_prices"),
    ("/pipelines/{us_pipeline}", {"name": "x"}, 404, "No such pipeline"),
    ("/pipelines/{us_pipeline}/delete", {}, 404, "No such pipeline"),
    ("/pipelines/{indian_pipeline}/steps", {"path": "Yankee.ipynb"}, 400, "notebook not found: Yankee.ipynb"),
    ("/pipelines", {"name": "x", "steps-0-kind": "job", "steps-0-target-job": "us_ingest_prices", "steps-0-timeout": "5"},
     400, "step 1: unknown job: us_ingest_prices"),
    ("/jobs/us_ingest_prices/notebook/copy", {}, 404, "No such job"),
]


@pytest.mark.parametrize("url, form, status, text", SLOW_WRITES, ids=[w[0] for w in SLOW_WRITES])
def test_a_write_that_waited_for_its_form_checks_the_account_again(workspace, monkeypatch, url, form, status, text):
    contributor = workspace_login(workspace, "contributor1")
    users = workspace.app.state.users
    real = users.resolve

    def then_demoted(session):  # let in as a contributor, and made a Reader while the form still arrives
        user = real(session)
        users.set_role("contributor1", "reader")
        return user

    before = (workspace.db.list_schedules(), [p.id for p in workspace.db.list_pipelines()])
    monkeypatch.setattr(users, "resolve", then_demoted)
    answer = contributor.post(fill(workspace, url), data={**form, "csrf_token": contributor.csrf}, follow_redirects=False)
    assert answer.status_code == status and text in html.unescape(answer.text)
    assert not workspace.queue.enqueued and not workspace.queue.cancelled
    assert (workspace.db.list_schedules(), [p.id for p in workspace.db.list_pipelines()]) == before


# ------------------------------------------------------------------ SQL, in the web process
@pytest.mark.parametrize("sql", [
    "SELECT * FROM us_operations.stocks", "SELECT * FROM us_backup.operations_stocks",
    "SELECT * FROM us_gold.prices", "select * from `us_gold`.`prices`", "SELECT * FROM US_GOLD.prices",
    "SHOW TABLES IN us_gold", "DESCRIBE HISTORY us_gold.prices", r"SELECT '\u0075s_gold'", r"SELECT '\165s_gold'",
])
def test_a_us_query_is_refused(workspace, sql):
    reader, writer = workspace_login(workspace, "reader1"), workspace_login(workspace, "writer1")
    refused = reader.post("/sql/run", data={"sql": sql, "csrf_token": reader.csrf, "allow_us": "true"})
    assert (refused.status_code, refused.text) == (400, US_ACCESS_DENIED_MSG)
    assert not workspace.sql.submitted
    assert writer.post("/sql/run", data={"sql": sql, "csrf_token": writer.csrf}).status_code == 200
    assert workspace.sql.allowed == [True]


def test_an_indian_query_runs_for_a_reader(workspace):
    reader = workspace_login(workspace, "reader1")
    answer = reader.post("/sql/run", data={"sql": "SELECT * FROM gold.prices -- not us_gold", "csrf_token": reader.csrf})
    assert answer.status_code == 200 and workspace.sql.allowed == [False]


def test_the_history_shows_as_many_queries_as_there_are_to_show(workspace):
    for number in range(60):
        workspace.db.add_query(f"SELECT {number}", "2026-12-09T10:00:00+00:00", 1, 1, None, "writer1", uses_us=False)
        workspace.db.add_query(f"SELECT {number} FROM us_gold.x", "2026-12-09T10:00:00+00:00", 1, 1, None, uses_us=True)
    page = workspace_login(workspace, "reader1").get("/sql/history").text
    assert page.count("sql-history-row") == 50 and "us_" not in page


# ------------------------------------------------------------------ API tokens
def test_a_readers_token_gets_nothing_of_the_us(workspace):
    raw, client = tokens.create(workspace.db, "reader-token", "reader"), TestClient(workspace.app)
    for path in ("/api/config", "/api/config/universe", "/api/config/universe/history", "/api/state", "/api/state/prices"):
        headers = {"Authorization": f"Bearer {raw}"}
        assert client.get(path, headers=headers).status_code == 200, path
        refused = client.get(path, params={"market": "us"}, headers=headers)
        assert (refused.status_code, refused.json()) == (403, {"detail": US_ACCESS_DENIED_MSG}), path


# ------------------------------------------------------------------ a page can't forget
RAW_LISTS = re.compile(
    r"\.(?:list_runs|get_run|last_run_per_job|list_steps|list_schedules|get_schedule|list_pipelines|get_pipeline|"
    r"get_steps|list_queries)\(|\b(?:workspace_paths|available_jobs|list_notebooks|all_targets|title_of|build_catalog|"
    r"list_directory|export_zip_bytes|resolve_notebook|groups_for_view)\(|nbs\.tree\(|engine\.get\(")


def test_pages_get_their_lists_from_the_view_only():
    """A page that reads a list itself could forget what a Reader may not see. WorkspaceView is the one place for it."""
    files = [REPO_ROOT / "jobrunner" / "main.py", *(REPO_ROOT / "jobrunner" / "pages").glob("*.py")]
    found = [f"{file.name}:{number}: {line.strip()}" for file in files
             for number, line in enumerate(file.read_text(encoding="utf-8").splitlines(), 1) if RAW_LISTS.search(line)]
    assert not found, "\n".join(found)


# ------------------------------------------------------------------ speed
def fastest(call, times=3) -> float:
    taken = []
    for _ in range(times):
        started = time.perf_counter()
        call()
        taken.append(time.perf_counter() - started)
    return min(taken)


def test_200_notebooks_are_quick(workspace):
    for number in range(200):
        cells = [f"spark.table('gold.stock_features')\n# cell {i}\n" + "x = 1\n" * 40 for i in range(20)]
        (workspace.notebooks / f"n{number}.ipynb").write_text(notebook_json(*cells), encoding="utf-8")
    reader = workspace_login(workspace, "reader1")
    assert reader.get("/notebooks").status_code == 200

    def cold_page():
        us_access._FACTS.clear()
        reader.get("/notebooks")

    cold = fastest(cold_page)
    warm = fastest(lambda: reader.get("/notebooks"))
    print(f"/notebooks with 200 notebooks: {cold:.3f}s cold, {warm:.3f}s warm")
    assert cold < 1 and warm < 0.2


def test_100_000_runs_are_quick(workspace):
    def rows():
        for number in range(100_000):
            when = f"2026-{number // 8400 + 1:02d}-{number % 8400 // 300 + 1:02d}T{number % 24:02d}:00:00+00:00"
            job = ("us_ingest_prices", "ingest_prices", "ingest_news", "us_pipeline_daily")[number % 4]
            yield f"x{number:011d}", job, "{}", "SUCCEEDED", "schedule", when, "nowhere.log"

    with workspace.db._conn() as conn:
        conn.executemany('INSERT INTO runs (id, job_id, params_json, status, "trigger", queued_at, log_path) '
                         "VALUES (?, ?, ?, ?, ?, ?, ?)", rows())
    reader = workspace_login(workspace, "reader1")
    taken = {url: fastest(lambda: reader.get(url)) for url in
             ("/runs", "/runs?page=900", "/runs?job=ingest_news", "/runs?status=FAILED", "/", "/pipelines", "/notebooks")}
    print({url: f"{t:.3f}s" for url, t in taken.items()})
    assert max(taken.values()) < 0.5, taken


def test_the_verdicts_kept_are_bounded(workspace, monkeypatch):
    monkeypatch.setattr(us_access, "FACTS_KEPT", 5)
    for number in range(12):
        (workspace.notebooks / f"k{number}.ipynb").write_text(notebook_json("1"), encoding="utf-8")
    us_access.UsRules(workspace.db, workspace.settings).notebook("k1.ipynb")
    for number in range(12):
        us_access.UsRules(workspace.db, workspace.settings).notebook(f"k{number}.ipynb")
    assert len(us_access._FACTS) <= 5
