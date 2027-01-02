"""US jobs, pipelines and schedules beside India's, which must stay as they were (US stocks plan, Task 10)."""

import logging
import os
import re
import runpy
import sqlite3
import subprocess
import sys
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import anyio
import pandas as pd
import pyspark.sql
import pytest

import run_pipeline
from config import market_args, settings as cfg, spark_config, store
from config.markets import IN, US
from etl import ingest_fundamentals, ingest_logos, run_state, us_profile
from jobrunner import jobs, pipelines, targets
from jobrunner import db as db_module
from jobrunner.db import Db, StepRow
from jobrunner.jobs import JOBS, JobSpec, build_argv, available_jobs, group_jobs, pipeline_steps, validate_params
from jobrunner.notebook_view import job_to_notebook
from jobrunner.runner import RunQueue, child_environment
from jobrunner.scheduler import DEFAULT_SCHEDULES, US_SCHEDULES, JobScheduler
from scripts import check_sources, delta_maintenance

REPO_ROOT = Path(__file__).resolve().parents[2]
_BOTH = ("backup_before", "restore_after")

# India's jobs as they were before the US ones: id, group, title, command, parameters, minutes.
INDIA = [
    ("pipeline_daily", "Pipelines", "Full pipeline (incremental)", "python run_pipeline.py", ("tickers", "skip_news", "period"), 120),
    ("pipeline_train", "Pipelines", "Full pipeline + train models", "python run_pipeline.py --train", ("tickers", "skip_news"), 180),
    ("pipeline_models", "Pipelines", "Train models and predict", "python run_pipeline.py --models-only", (), 240),
    ("backfill_5y", "Pipelines", "Backfill (configured years)", "python run_pipeline.py --backfill", ("tickers", "skip_news"), 240),
    ("ingest_prices", "Ingest", "Prices (yfinance)", "python -m etl.ingest_prices", (), 30),
    ("ingest_intraday", "Ingest", "Intraday prices (5-minute)", "python -m etl.ingest_intraday", (), 30),
    ("ingest_bhavcopy", "Ingest", "Bhavcopy + delivery % (NSE)", "python -m etl.ingest_bhavcopy", (), 30),
    ("ingest_news", "Ingest", "News (RSS + yfinance)", "python -m etl.ingest_news", (), 30),
    ("ingest_fundamentals", "Ingest", "Fundamentals (yfinance)", "python -m etl.ingest_fundamentals", (), 30),
    ("ingest_annual_statements", "Ingest", "Annual statements (yfinance)", "python -m etl.ingest_annual_statements", (), 30),
    ("ingest_nse_filings", "Ingest", "NSE filings (shareholding, results, profile)", "python -m etl.ingest_nse_filings", (), 30),
    ("ingest_mutual_funds", "Ingest", "Mutual fund NAVs (mftool)", "python -m etl.ingest_mutual_funds", (), 15),
    ("ingest_instruments", "Ingest", "Instrument lists (NSE, BSE, AMFI)", "python -m etl.ingest_instruments", (), 15),
    ("update_stock_list", "Ingest", "Update stock list", "python -m etl.update_stock_list", (), 5),
    ("ingest_logos", "Ingest", "Company logos (Wikidata, Wikipedia, websites)", "python -m etl.ingest_logos", (), 15),
    ("transform_silver", "Transform", "Build Silver tables", "python -m etl.transform_silver", (), 30),
    ("transform_gold", "Transform", "Build Gold tables", "python -m etl.transform_gold", (), 30),
    ("build_stock_scores", "Transform", "Build stock scores", "python -m etl.build_stock_scores", (), 15),
    ("score_predictions", "Model", "Score past predictions", "python -m etl.score_predictions", (), 15),
    ("train_models", "Model", "Train models + predictions", "python -m models.train", (), 120),
    ("qa_checks", "Checks", "Data quality checks", "python -m etl.qa", (), 10),
    ("check_sources", "Checks", "Check data sources", "python -m scripts.check_sources", (), 10),
    ("spark_smoke_test", "Checks", "Spark smoke test", "python -m scripts.spark_smoke_test", (), 10),
    ("delta_maintenance", "Maintenance", "Delta maintenance (OPTIMIZE + VACUUM)", "python -m scripts.delta_maintenance", (), 60),
    ("reset_state", "Maintenance", "Reset last loaded dates", "python -m scripts.run_state reset", ("source", "keys"), 5),
    ("rebuild_state", "Maintenance", "Rebuild run state from tables", "python -m scripts.run_state rebuild", ("source",), 30),
    ("create_bronze_tables", "Schema", "Create Bronze tables (Spark SQL)", "python -m etl.create_bronze_tables", _BOTH, 15),
    ("create_silver_tables", "Schema", "Create Silver tables (Spark SQL)", "python -m etl.create_silver_tables", _BOTH, 15),
    ("create_gold_tables", "Schema", "Create Gold tables (Spark SQL)", "python -m etl.create_gold_tables", _BOTH, 15),
    ("backup_bronze_tables", "Backup", "Backup Bronze tables", "python -m etl.backup_tables --layer bronze", (), 30),
    ("backup_silver_tables", "Backup", "Backup Silver tables", "python -m etl.backup_tables --layer silver", (), 30),
    ("backup_gold_tables", "Backup", "Backup Gold tables", "python -m etl.backup_tables --layer gold", (), 30),
    ("backup_operations_tables", "Backup", "Back up stock list", "python -m etl.backup_tables --layer operations", (), 30),
    ("restore_bronze_tables", "Backup", "Restore Bronze tables", "python -m etl.restore_tables --layer bronze", (), 30),
    ("restore_silver_tables", "Backup", "Restore Silver tables", "python -m etl.restore_tables --layer silver", (), 30),
    ("restore_gold_tables", "Backup", "Restore Gold tables", "python -m etl.restore_tables --layer gold", (), 30),
    ("restore_operations_tables", "Backup", "Restore stock list", "python -m etl.restore_tables --layer operations", (), 30),
]
INDIA_DOWNLOADS = ["ingest_prices", "ingest_intraday", "ingest_bhavcopy", "ingest_news", "ingest_fundamentals",
                   "ingest_annual_statements", "ingest_nse_filings", "ingest_mutual_funds", "ingest_instruments",
                   "update_stock_list", "ingest_logos"]
US_JOBS = [spec for spec in JOBS.values() if spec.market == "US"]


# ------------------------------------------------------------------ India stays as it was
def test_indias_jobs_are_unchanged_and_come_first():
    rows = [(s.id, s.group, s.title, " ".join(s.argv), s.params, s.timeout_min)
            for s in JOBS.values() if s.market == "IN" and s.id != "ingest_fx_rates"]
    assert rows == INDIA
    markets = [s.market for s in JOBS.values()]
    assert markets == sorted(markets)  # every Indian job, then every US one


def test_india_gains_only_the_exchange_rates():
    spec = JOBS["ingest_fx_rates"]
    assert (spec.group, spec.argv, spec.market) == ("Ingest", ("python", "-m", "etl.ingest_fx_rates"), "IN")
    after = ["transform_silver", "transform_gold", "build_stock_scores", "score_predictions"]
    for job_id, train in (("pipeline_daily", []), ("backfill_5y", []), ("pipeline_train", ["train_models"])):
        assert [s.id for s in pipeline_steps(job_id)] == [
            *INDIA_DOWNLOADS, "ingest_fx_rates", *after, *train, "qa_checks"]
    assert [s.id for s in pipeline_steps("pipeline_models")] == ["score_predictions", "train_models", "qa_checks"]


# ------------------------------------------------------------------ the US catalog
def test_every_indian_job_has_a_us_twin_except_the_listed_ones():
    no_twin = {"ingest_bhavcopy", "ingest_nse_filings", "ingest_mutual_funds", "spark_smoke_test", "backfill_5y"}
    india = {s.id for s in JOBS.values() if s.market == "IN"}
    assert {s.id for s in US_JOBS} == {f"us_{i}" for i in india - no_twin} | {
        "us_backfill", "us_ingest_profile", "us_ingest_sec_filings"}


def test_us_twins_run_the_same_script_for_the_us():
    for spec in US_JOBS:
        assert spec.argv[-2:] == ("--market", "US"), spec.id
        twin = JOBS.get({"us_backfill": "backfill_5y"}.get(spec.id, spec.id.removeprefix("us_")))
        if twin is not None:
            assert (spec.argv[:-2], spec.params, spec.needs_module) == (twin.argv, twin.params, twin.needs_module)
            assert spec.group == f"US {twin.group}"


def test_us_jobs_can_be_told_apart_and_dont_describe_india():
    titles = [s.title for s in JOBS.values()]
    assert len(set(titles)) == len(titles)
    for spec in US_JOBS:
        assert spec.title.startswith("US "), spec.id
        text = f"{spec.title} {spec.description}".lower()
        for word in ("nse", "bse", "amfi", "fund", "funds", "delivery", "moneycontrol", "economic times", "nifty", "scheme"):
            assert not re.search(rf"\b{word}\b", text), (spec.id, word)


def test_us_time_limits():
    assert {i: JOBS[i].timeout_min for i in ("us_pipeline_daily", "us_pipeline_train", "us_train_models", "us_backfill")} == {
        "us_pipeline_daily": 180, "us_pipeline_train": 240, "us_train_models": 240, "us_backfill": 480}


def test_us_command_keeps_its_parameters(tmp_path):
    argv = build_argv("us_pipeline_daily", {"tickers": "aapl, brk-b", "skip_news": "on"}, tmp_path / "w.lock", 600)
    assert argv[6:] == ["python", "run_pipeline.py", "--market", "US", "--tickers", "AAPL,BRK-B", "--skip-news"]
    argv = build_argv("us_reset_state", {"source": "prices", "keys": "AAPL"}, tmp_path / "w.lock", 600)
    assert argv[6:] == ["python", "-m", "scripts.run_state", "reset", "--market", "US", "--source", "prices", "--keys", "AAPL"]


def test_run_state_sources_are_those_of_the_jobs_country():
    assert validate_params("us_rebuild_state", {"source": "intraday"}) == {"source": "intraday"}
    for source in ("bhavcopy", "mutual_funds"):
        assert validate_params("rebuild_state", {"source": source}) == {"source": source}
        with pytest.raises(ValueError, match="invalid source"):
            validate_params("us_rebuild_state", {"source": source})
    with pytest.raises(ValueError, match="us_reset_state needs"):
        validate_params("us_reset_state", {"source": "prices"})


def test_us_groups_on_the_pages(db, settings):
    pages = {view: group_jobs([s for s in available_jobs(REPO_ROOT) if s.is_pipeline == (view == "pipelines")], {})
             for view in ("jobs", "pipelines")}
    assert [g.name for g in pages["pipelines"]] == ["Pipelines", "US Pipelines"]
    names = ["Ingest", "Transform", "Model", "Checks", "Maintenance", "Schema", "Backup"]
    assert [g.name for g in pages["jobs"]] == names + [f"US {n}" for n in names]
    assert [g.slug for g in group_jobs(list(JOBS.values()), {})][:8] == ["pipelines", *(n.lower() for n in names)]
    slugs = [g.slug for groups in pages.values() for g in groups]
    assert len(set(slugs)) == len(slugs) and all(" " not in s for s in slugs)

    groups = dict(targets.all_targets(db, settings))
    assert list(groups) == ["Jobs", "Built-in pipelines", "US jobs", "US built-in pipelines"]
    for name, ids in groups.items():
        assert {JOBS[i].market for i, _ in ids} == {"US" if name.startswith("US ") else "IN"}
        assert all(JOBS[i].is_pipeline == name.lower().endswith("built-in pipelines") for i, _ in ids)


def test_us_pipeline_pages(logged_in):
    page = logged_in.get("/pipelines/builtin/us_pipeline_daily")
    assert page.status_code == 200 and "US quarterly and yearly results (SEC)" in page.text
    assert 'data-folder="jobs:us-ingest"' in logged_in.get("/").text
    assert 'href="/pipelines"' in logged_in.get("/jobs/us_pipeline_daily/notebook").text
    assert '<option value="us_ingest_prices"' in logged_in.get("/pipelines/new").text
    entries = {e["id"]: e for e in logged_in.get("/api/wiki").json()["entries"]}
    assert "pipeline:us_pipeline_daily" in entries and "job:us_ingest_prices" in entries


def test_a_switched_off_us_source_is_shown_on_us_steps_only():
    text, tag = store.read_text("ingestion", market=US) if store.ensure_seeded(market=US) else ("", "")
    data = store.validate_text("ingestion", text, market=US)
    data.sources.fundamentals.enabled = False
    store.save_text("ingestion", data.model_dump_json(), if_match=tag, who="test", market=US)
    off = {i: pipelines.job_step(JOBS[i])["off"] for i in (
        "us_ingest_fundamentals", "us_ingest_profile", "us_ingest_prices", "ingest_fundamentals")}
    assert off == {"us_ingest_fundamentals": True, "us_ingest_profile": True, "us_ingest_prices": False,
                   "ingest_fundamentals": False}


def test_a_us_job_opened_as_a_notebook_never_runs_for_india(monkeypatch):
    """Notebooks work for India, so the Run cell carries --market US and stops."""
    monkeypatch.setattr(cfg, "MARKET", "IN")
    run_cell = job_to_notebook(JOBS["us_ingest_prices"], REPO_ROOT)["cells"][-1]["source"]
    monkeypatch.setattr(sys, "argv", ["ipykernel_launcher.py", "-f", "kernel.json"])
    ran = []
    with pytest.raises(SystemExit):
        exec(run_cell, {"require_market": market_args.require_market, "run_ingest_prices": lambda: ran.append(1)})
    assert ran == []


# ------------------------------------------------------------------ which country a process works for
@pytest.mark.parametrize("inherited", [None, "", "IN", "US"])
def test_every_job_gets_its_own_country(monkeypatch, inherited):
    if inherited is None:
        monkeypatch.delenv("MARKET", raising=False)
    else:
        monkeypatch.setenv("MARKET", inherited)
    monkeypatch.setenv("SEC_CONTACT_EMAIL", "contact@example.com")
    for extra in ({}, {"MARKET": "US"}, {"MARKET": "IN"}):
        for spec in JOBS.values():
            env = child_environment(spec.id, "r1", extra)
            assert env["MARKET"] == spec.market, spec.id
            assert env.get("SEC_CONTACT_EMAIL") == ("contact@example.com" if spec.market == "US" else None)
        notebook = child_environment("notebook:a.ipynb", "r1", extra)
        assert notebook["MARKET"] == "IN" and "SEC_CONTACT_EMAIL" not in notebook
    assert os.environ.get("MARKET") == inherited  # the app itself works for both countries


@pytest.mark.anyio
async def test_a_pipeline_of_your_own_can_mix_both_countries(db, settings, monkeypatch):
    show = (sys.executable, "-c", "import os; print('market=' + os.environ['MARKET'], flush=True)")
    monkeypatch.setattr(jobs, "JOBS", {"in_job": JobSpec("in_job", "Test", "IN", "", show, (), 1),
                                       "us_job": JobSpec("us_job", "US Test", "US", "", show, (), 1, market="US")})
    monkeypatch.setenv("MARKET", "US")
    monkeypatch.setenv("SEC_CONTACT_EMAIL", "contact@example.com")
    if os.name == "nt":
        async def kill(self, proc):
            with suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()

        monkeypatch.setattr(jobs, "flock_prefix", lambda lock_path, wait_s: [])
        monkeypatch.setattr(RunQueue, "_terminate", kill)
    queue = RunQueue(db, settings, env={"MARKET": "US"}, grace_s=2)
    await queue.start()
    try:
        pid = db.save_pipeline(None, "Both", "", [StepRow("job", i, {}, 1.0) for i in ("in_job", "us_job", "in_job")])
        run = queue.enqueue(f"pipeline:{pid}", {}, "manual")
        with anyio.fail_after(60):
            while db.get_run(run).status in ("QUEUED", "RUNNING"):
                await anyio.sleep(0.1)
    finally:
        await queue.stop()
    logs = [Path(s.log_path).read_text(encoding="utf-8") for s in db.list_steps(run)]
    assert [next(line for line in log.splitlines() if line.startswith("market=")) for log in logs] == [
        "market=IN", "market=US", "market=IN"]
    assert "contact@example.com" not in "".join(logs)


def test_require_market(monkeypatch, capsys):
    monkeypatch.setattr(cfg, "MARKET", "US")
    argv = ["reset", "--market", "US", "--source", "prices", "--keys", "^GSPC"]
    assert market_args.require_market(argv) == ["reset", "--source", "prices", "--keys", "^GSPC"]
    assert market_args.require_market(["--market=us"]) == []
    for bad in (["--market", "IN"], ["--market", "USA"], ["--market", ""], ["--market"], ["--market", "IN", "--market", "US"]):
        with pytest.raises(SystemExit) as stopped:
            market_args.require_market(bad)
        assert stopped.value.code == 2
    assert "MARKET" in capsys.readouterr().err


def test_what_india_accepts_without_a_market_is_unchanged(monkeypatch):
    monkeypatch.setattr(cfg, "MARKET", "IN")
    for argv in ([], ["--m"], ["-f", "kernel.json"], ["-h"], ["anything", "--mark", "US"]):
        assert market_args.require_market(argv) == argv
    monkeypatch.setattr(sys, "argv", ["x.py", "--market", "IN", "--train"])
    assert market_args.require_market() == ["--train"]


def _entry_points():
    seen = {}
    for spec in US_JOBS:
        seen.setdefault(spec.argv[2] if spec.argv[1] == "-m" else spec.argv[1], spec)
    return [pytest.param(spec, id=name) for name, spec in seen.items()]


@pytest.mark.filterwarnings("ignore:.*found in sys.modules.*:RuntimeWarning")
@pytest.mark.parametrize("spec", _entry_points())
def test_every_us_command_stops_in_a_process_for_india(spec, load_settings, tmp_path, monkeypatch):
    load_settings({"MARKET": "", "DELTA_WAREHOUSE_PATH": str(tmp_path / "wh"),
                   "BACKUP_WAREHOUSE_PATH": str(tmp_path / "backup"), "ARTIFACTS_DIR": str(tmp_path / "models")})
    check = market_args.require_market

    def check_only(argv=None):  # if the check ever lets this through, fail here instead of starting real downloads
        check(argv)
        pytest.fail("a US command went on in a process for India")

    monkeypatch.setattr(market_args, "require_market", check_only)
    before = sorted(p for p in tmp_path.rglob("*") if p.is_file())
    module = spec.argv[1] == "-m"
    monkeypatch.setattr(sys, "argv", ["job", *spec.argv[3 if module else 2:]])
    with pytest.raises(SystemExit) as stopped:
        if module:
            runpy.run_module(spec.argv[2], run_name="__main__")
        else:
            runpy.run_path(str(REPO_ROOT / spec.argv[1]), run_name="__main__")
    assert stopped.value.code == 2
    assert sorted(p for p in tmp_path.rglob("*") if p.is_file()) == before


@pytest.mark.parametrize("market, error", [("", "--market"), ("IN", "--market"), ("USA", "Unknown market")])
def test_a_us_pipeline_with_the_wrong_market_writes_nothing(tmp_path, market, error):
    env = {**os.environ, "MARKET": market, "DELTA_ENGINE": "deltalake", "DELTA_WAREHOUSE_PATH": str(tmp_path / "wh"),
           "BACKUP_WAREHOUSE_PATH": str(tmp_path / "backup"), "ARTIFACTS_DIR": str(tmp_path / "models"),
           "CONFIG_STORE_PATH": str(tmp_path / "config")}
    done = subprocess.run([sys.executable, "run_pipeline.py", "--market", "US", "--tickers", "AAPL"], cwd=REPO_ROOT,
                          env=env, capture_output=True, text=True, timeout=120)
    assert done.returncode != 0 and error in done.stderr
    assert [p for p in tmp_path.rglob("*") if p.is_file()] == []


# ------------------------------------------------------------------ run_pipeline.py
US_FUNCTIONS = {
    "run_ingest_prices": "us_ingest_prices", "run_ingest_intraday": "us_ingest_intraday",
    "run_ingest_news": "us_ingest_news", "run_ingest_fundamentals": "us_ingest_fundamentals",
    "run_ingest_annual_statements": "us_ingest_annual_statements",
    "run_ingest_sec_filings": "us_ingest_sec_filings", "run_ingest_instruments": "us_ingest_instruments",
    "run_update_stock_list": "us_update_stock_list", "run_ingest_logos": "us_ingest_logos", "run_ingest_fx_rates": "us_ingest_fx_rates",
    "run_silver_pipeline": "us_transform_silver", "run_gold_pipeline": "us_transform_gold",
    "run_build_stock_scores": "us_build_stock_scores",
    "run_score_predictions": "us_score_predictions", "train_and_predict_with_report": "us_train_models", "run_qa": "us_qa_checks",
}
INDIA_ONLY = ("run_ingest_bhavcopy", "run_ingest_nse_filings", "run_ingest_mutual_funds")


@pytest.fixture
def ran(monkeypatch, load_settings):
    """run_pipeline.py in US mode with every step replaced by a note of its call."""
    load_settings({"MARKET": "US"})
    calls = []
    for name, job_id in US_FUNCTIONS.items():
        monkeypatch.setattr(run_pipeline, name, lambda job_id=job_id, **kw: calls.append((job_id, kw)))
    trained = run_pipeline.TrainingReport(run_id="r", gold_usable=True, succeeded=["pooled-gb"])
    monkeypatch.setattr(run_pipeline, "train_and_predict_with_report",
                        lambda **kw: (calls.append(("us_train_models", kw)), (pd.DataFrame(), trained))[1])
    for name in INDIA_ONLY:
        monkeypatch.setattr(run_pipeline, name, lambda **kw: pytest.fail("an Indian source in a US run"))
    return calls


def _fails(error):
    def step(**kw):
        raise error
    return step


@pytest.mark.parametrize("pipeline", ["us_pipeline_daily", "us_pipeline_train", "us_backfill"])
def test_the_us_pipeline_pages_list_what_run_pipeline_really_does(ran, caplog, pipeline):
    expected = [spec.id for spec in pipeline_steps(pipeline)]
    with caplog.at_level(logging.INFO, logger="FinAiMine-Data"):
        run_pipeline.main(list(JOBS[pipeline].argv[2:]))
    assert [job_id for job_id, _ in ran] == expected
    markers = [r.getMessage() for r in caplog.records if r.getMessage().startswith((">>> JOB ", "<<< JOB "))]
    assert markers == [m for jid in expected for m in (f">>> JOB {jid}", f"<<< JOB {jid} done")]
    kwargs = dict(ran)
    assert kwargs["us_ingest_prices"]["backfill"] is (pipeline == "us_backfill")
    # Not named: these then follow their own switch and list on the Config page.
    assert kwargs["us_ingest_sec_filings"]["tickers"] is None and kwargs["us_ingest_logos"]["tickers"] is None


def test_the_us_model_pipeline_page_matches_too(ran, monkeypatch, caplog):
    report = run_pipeline.TrainingReport(run_id="r", gold_usable=True, succeeded=["pooled-gb"])
    monkeypatch.setattr(run_pipeline, "train_and_predict_with_report",
                        lambda **kw: (ran.append(("us_train_models", kw)), (pd.DataFrame(), report))[1])
    expected = [spec.id for spec in pipeline_steps("us_pipeline_models")]
    with caplog.at_level(logging.INFO, logger="FinAiMine-Data"):
        run_pipeline.main(list(JOBS["us_pipeline_models"].argv[2:]))
    assert [job_id for job_id, _ in ran] == expected
    markers = [r.getMessage() for r in caplog.records if r.getMessage().startswith((">>> JOB ", "<<< JOB "))]
    assert markers == [m for jid in expected for m in (f">>> JOB {jid}", f"<<< JOB {jid} done")]

    bad = run_pipeline.TrainingReport(run_id="r", gold_usable=True, failed=["pooled-gb"])
    monkeypatch.setattr(run_pipeline, "train_and_predict_with_report", lambda **kw: (pd.DataFrame(), bad))
    caplog.clear()
    with caplog.at_level(logging.INFO, logger="FinAiMine-Data"):
        with pytest.raises(RuntimeError, match="Model pipeline failed"):
            run_pipeline.main(list(JOBS["us_pipeline_models"].argv[2:]))
    assert "<<< JOB us_train_models failed" in caplog.text


def test_named_tickers_and_skip_news_reach_the_us_steps(ran, caplog):
    with caplog.at_level(logging.INFO, logger="FinAiMine-Data"):
        run_pipeline.main(["--market", "US", "--tickers", "aapl,brk-b", "--skip-news"])
    kwargs = dict(ran)
    assert "us_ingest_news" not in kwargs
    assert ">>> JOB us_ingest_news" not in caplog.text and "<<< JOB us_ingest_news" not in caplog.text
    for step in ("prices", "intraday", "fundamentals", "sec_filings", "logos"):
        assert kwargs[f"us_ingest_{step}"]["tickers"] == ["AAPL", "BRK-B"], step


@pytest.mark.parametrize("name", ["run_ingest_intraday", "run_ingest_annual_statements", "run_ingest_sec_filings",
                                  "run_ingest_instruments", "run_ingest_logos", "run_ingest_fx_rates",
                                  "run_build_stock_scores"])
def test_an_optional_us_source_never_stops_the_run(ran, monkeypatch, caplog, name):
    monkeypatch.setattr(run_pipeline, name, _fails(RuntimeError("down")))
    with caplog.at_level(logging.INFO, logger="FinAiMine-Data"):
        run_pipeline.main(["--market", "US", "--train"])
    assert [i for i, _ in ran] == [s.id for s in pipeline_steps("us_pipeline_train") if s.id != US_FUNCTIONS[name]]
    job_id = US_FUNCTIONS[name]
    msgs = [r.getMessage() for r in caplog.records]
    assert msgs.index(f">>> JOB {job_id}") < next(i for i, m in enumerate(msgs) if "failed; continuing" in m) < msgs.index(f"<<< JOB {job_id} failed")


def test_unsaved_profiles_dont_stop_the_run_but_unsaved_fundamentals_do(ran, monkeypatch, caplog):
    monkeypatch.setattr(run_pipeline, "run_ingest_fundamentals", _fails(us_profile.ProfileError("no profiles")))
    with caplog.at_level(logging.INFO, logger="FinAiMine-Data"):
        run_pipeline.main(["--market", "US"])
    assert ran[-1][0] == "us_qa_checks"
    msgs = [r.getMessage() for r in caplog.records]
    assert msgs.index(">>> JOB us_ingest_fundamentals") < next(i for i, m in enumerate(msgs) if "Company profiles failed" in m) < msgs.index("<<< JOB us_ingest_fundamentals failed")
    ran.clear()
    monkeypatch.setattr(run_pipeline, "run_ingest_fundamentals", _fails(RuntimeError("disk full")))
    with pytest.raises(RuntimeError, match="disk full"):
        run_pipeline.main(["--market", "US"])
    assert "us_transform_silver" not in dict(ran)


@pytest.mark.parametrize("name", ["run_ingest_prices", "run_ingest_news", "run_silver_pipeline", "run_gold_pipeline"])
def test_a_needed_us_step_stops_the_run_as_in_india(ran, monkeypatch, name):
    monkeypatch.setattr(run_pipeline, name, _fails(RuntimeError("down")))
    with pytest.raises(RuntimeError, match="down"):
        run_pipeline.main(["--market", "US"])
    assert "us_qa_checks" not in dict(ran)


def test_failed_us_scoring_still_checks_then_fails(ran, monkeypatch):
    monkeypatch.setattr(run_pipeline, "run_score_predictions", _fails(OSError("no table")))
    with pytest.raises(RuntimeError, match="score_predictions"):
        run_pipeline.main(["--market", "US", "--train"])
    assert [i for i, _ in ran][-2:] == ["us_train_models", "us_qa_checks"]


def test_failed_exchange_rates_dont_stop_or_fail_india(load_settings, monkeypatch):
    load_settings({"MARKET": "IN"})
    names = [n for n in US_FUNCTIONS if n != "run_ingest_sec_filings"] + list(INDIA_ONLY)
    calls = []
    for name in names:
        monkeypatch.setattr(run_pipeline, name, lambda name=name, **kw: calls.append(name))
    monkeypatch.setattr(run_pipeline, "run_ingest_sec_filings", lambda **kw: pytest.fail("a US source in an Indian run"))
    monkeypatch.setattr(run_pipeline, "run_ingest_fx_rates", _fails(RuntimeError("no rates")))
    run_pipeline.main(["--tickers", "TCS.NS"])
    assert calls[-5:] == ["run_silver_pipeline", "run_gold_pipeline", "run_build_stock_scores", "run_score_predictions", "run_qa"]


def test_one_yahoo_lookup_serves_fundamentals_and_profiles(load_settings, monkeypatch):
    load_settings({"MARKET": "US"})
    asked = []
    monkeypatch.setattr(us_profile, "fetch_infos", lambda names: (asked.append(list(names)) or {"AAPL": {}}, []))
    monkeypatch.setattr(ingest_fundamentals, "_fundamentals_from_info", lambda *a, **kw: ([], False))
    monkeypatch.setattr(us_profile, "store_profiles", _fails_any(OSError("disk full")))
    with pytest.raises(us_profile.ProfileError, match="disk full"):
        ingest_fundamentals.run_ingest_fundamentals(["AAPL"], "r1")
    assert asked == [["AAPL"]]
    state = store.load_state("fundamentals", market=US).last_attempt
    assert state.status == "failed" and "disk full" in state.error


def _fails_any(error):
    def step(*args, **kw):
        raise error
    return step


def test_logos_can_be_limited_to_named_stocks(load_settings, monkeypatch):
    load_settings({"MARKET": "US"})
    looked_up = []
    monkeypatch.setattr(ingest_logos, "read_delta_table", lambda path: pd.DataFrame())
    monkeypatch.setattr(ingest_logos, "upsert_delta_table", lambda *a, **kw: None)
    monkeypatch.setattr(ingest_logos, "find_logos", lambda stocks: looked_up.append(sorted(stocks)) or {})
    ingest_logos.run_ingest_logos(run_id="r1", tickers=["AAPL", "BRK-B", "^GSPC"])
    ingest_logos.run_ingest_logos(run_id="r2")
    assert looked_up[0] == ["AAPL", "BRK-B"] and len(looked_up[1]) > 500


# ------------------------------------------------------------------ scripts on the US tables
@pytest.mark.parametrize("market", ["IN", "US"])
def test_maintenance_covers_exactly_its_countrys_tables(load_settings, tmp_path, monkeypatch, market):
    s = load_settings({"MARKET": market})
    everything = {*s.table_paths_for(IN).values(), *s.table_paths_for(US).values(),
                  str(s.tracking_requests_path(IN)), str(s.tracking_requests_path(US))}
    for path in everything:
        (Path(path) / "_delta_log").mkdir(parents=True)
    done = []

    class Table:
        @classmethod
        def forPath(cls, spark, path):
            done.append(path)
            return SimpleNamespace(optimize=lambda: SimpleNamespace(executeCompaction=lambda: None),
                                   vacuum=lambda hours: done.append(hours))

    monkeypatch.setattr(delta_maintenance, "DeltaTable", Table)
    monkeypatch.setattr(delta_maintenance, "get_spark", lambda required: object())
    assert delta_maintenance.main() == 0
    assert set(done[1::2]) == {168}
    if market == "IN":
        assert sorted(done[::2]) == sorted(s.table_paths_for(IN).values())  # as before
    else:
        assert sorted(done[::2]) == sorted(p for p in everything if Path(p).parent.name.startswith("us_"))


def test_us_source_checks(load_settings, monkeypatch, capsys):
    load_settings({"MARKET": "US"})
    names = [name for name, _, _ in check_sources.US_CHECKS]
    assert {"yfinance", "SEC EDGAR", "Nasdaq lists", "USD/INR rate"} <= set(names)
    assert not {"nselib bhavcopy", "mftool", "Moneycontrol RSS"} & set(names)
    monkeypatch.setattr(check_sources, "CHECKS", [("India only", True, lambda: pytest.fail("an Indian source"))])
    monkeypatch.setattr(check_sources, "US_CHECKS", [("yfinance", True, lambda: "fine")])
    assert check_sources.main() == 0
    out = capsys.readouterr().out
    assert "yfinance" in out and "India only" not in out


def test_rebuilding_run_state_reads_only_the_key_and_the_date(load_settings, monkeypatch):
    """A year of US 5-minute bars is about ten million rows."""
    load_settings({"MARKET": "US"})
    read = []

    def table(path, columns=None):
        read.append((Path(path).parent.name, tuple(columns)))
        return pd.DataFrame({"ticker": ["AAPL", "AAPL"], "session_date": ["2026-12-28", "2026-12-29"]})

    monkeypatch.setattr(run_state, "read_delta_table", table)
    assert str(run_state.bootstrap("intraday").keys["AAPL"].last_date) == "2026-12-29"
    assert read == [("us_bronze", ("ticker", "session_date"))]


# ------------------------------------------------------------------ Spark's limit per read
class _Builder:
    def __init__(self):
        self.conf = {}

    def appName(self, name):
        return self

    def master(self, url):
        return self

    def config(self, key, value):
        self.conf[key] = value
        return self

    def getOrCreate(self):
        return SimpleNamespace(conf=self.conf)


def _session(monkeypatch, market, driver):
    monkeypatch.setattr(pyspark.sql, "SparkSession", SimpleNamespace(builder=_Builder()))
    for name, value in (("_spark_session", None), ("DELTA_JARS_BAKED", True), ("MARKET", market),
                        ("SPARK_DRIVER_MEMORY", driver)):
        monkeypatch.setattr(spark_config, name, value)
    return spark_config.get_spark(required=True).conf


@pytest.mark.parametrize("driver, limit", [("1536m", "1g"), ("3g", "2g"), ("4g", "2730m")])
def test_only_us_jobs_may_read_more_than_a_gigabyte(monkeypatch, driver, limit):
    india, us = _session(monkeypatch, "IN", driver), _session(monkeypatch, "US", driver)
    assert us.pop("spark.driver.maxResultSize") == limit
    assert us == india and "spark.driver.maxResultSize" not in india


# ------------------------------------------------------------------ schedules
INDIA_ROWS = [(name, job, cron, True) for name, job, cron in DEFAULT_SCHEDULES]
US_ROWS = [("US daily refresh", "us_pipeline_daily", "0 6 * * tue-sat", False),
           ("US daily retrain", "us_train_models", "30 6 * * tue-sat", False),
           ("US weekly maintenance", "us_delta_maintenance", "30 8 * * sun", False)]


def _rows(db):
    return [(s.name, s.job_id, s.cron, s.enabled) for s in db.list_schedules()]


def _restart(db, queue, settings):
    scheduler = JobScheduler(db, queue, settings)
    scheduler.start()
    scheduler.shutdown()


def _delete(db, *ids):
    with sqlite3.connect(db.path) as conn:
        conn.executemany("DELETE FROM schedules WHERE id = ?", [(i,) for i in ids])
    conn.close()


@pytest.fixture
def old_db(tmp_path, monkeypatch):
    """A database made by the version before the US schedules."""
    with monkeypatch.context() as m:
        m.setattr(db_module, "MIGRATIONS", {n: sql for n, sql in db_module.MIGRATIONS.items() if n <= 10})
        m.setattr(db_module, "SCHEMA_VERSION", 10)
        Db(tmp_path / "old.db").init()

    def upgraded():
        database = Db(tmp_path / "old.db")
        database.init()
        return database

    return SimpleNamespace(path=tmp_path / "old.db", upgraded=upgraded, before=Db(tmp_path / "old.db"))


@pytest.mark.anyio
async def test_a_new_database_gets_both_countries(db, fake_queue, settings):
    for _ in range(3):
        _restart(db, fake_queue, settings)
        assert _rows(db) == INDIA_ROWS + US_ROWS
    assert [(n, j, c, False) for n, j, c in US_SCHEDULES] == US_ROWS


@pytest.mark.anyio
async def test_an_existing_database_keeps_the_owners_schedules(old_db, fake_queue, settings):
    # One default deleted, one changed, one switched off, and a name that is also ours.
    old_db.before.insert_schedule("Daily refresh", "pipeline_daily", "15 20 * * mon-fri", {"skip_news": "on"})
    old_db.before.insert_schedule("Weekly maintenance", "delta_maintenance", "0 8 * * sun", {}, False)
    old_db.before.insert_schedule("US daily refresh", "qa_checks", "0 7 * * *", {})
    mine = _rows(old_db.before)
    db = old_db.upgraded()
    for _ in range(2):
        _restart(db, fake_queue, settings)
        assert _rows(db) == mine + US_ROWS
    assert db.list_schedules()[0].params == {"skip_news": "on"}


@pytest.mark.anyio
async def test_deleted_us_schedules_stay_deleted(db, fake_queue, settings):
    _restart(db, fake_queue, settings)
    _delete(db, *(s.id for s in db.list_schedules() if s.job_id.startswith("us_")))
    _restart(db, fake_queue, settings)
    assert _rows(db) == INDIA_ROWS


@pytest.mark.anyio
@pytest.mark.parametrize("keep_us", [False, True])
async def test_indias_defaults_come_back_as_before_when_none_are_left(db, fake_queue, settings, keep_us):
    _restart(db, fake_queue, settings)
    _delete(db, *(s.id for s in db.list_schedules() if not (keep_us and s.job_id.startswith("us_"))))
    _restart(db, fake_queue, settings)
    assert sorted(_rows(db)) == sorted(INDIA_ROWS + (US_ROWS if keep_us else []))


@pytest.mark.anyio
async def test_switching_a_us_schedule_on_doesnt_start_what_it_missed(db, fake_queue, settings):
    scheduler = JobScheduler(db, fake_queue, settings)
    scheduler.start()
    try:
        long_ago = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
        for s in db.list_schedules():
            if s.job_id.startswith("us_"):
                db.update_schedule(s.id, last_due_at=long_ago)
        await scheduler._catch_up()
        for s in db.list_schedules():
            if s.job_id.startswith("us_"):
                assert scheduler.next_run(s.id) is None
                scheduler.upsert(s.id, s.name, s.job_id, s.cron, s.params, True)
                assert scheduler.next_run(s.id) is not None
        await scheduler._catch_up()
        assert fake_queue.enqueued == []
    finally:
        scheduler.shutdown()
