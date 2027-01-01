import pytest

from jobrunner.jobs import JOBS, available_jobs, build_argv, pipeline_steps, validate_params


def test_build_argv_pipeline_with_params(tmp_path):
    lock = tmp_path / "w.lock"
    argv = build_argv("pipeline_daily", {"tickers": " reliance.ns, ^nsei ", "skip_news": "on", "period": "1mo"}, lock, 600)
    assert argv == ["flock", "--wait", "600", "--conflict-exit-code", "75", str(lock),
                    "python", "run_pipeline.py", "--tickers", "RELIANCE.NS,^NSEI", "--skip-news", "--period", "1mo"]


@pytest.mark.parametrize("bad", ["RELIANCE.NS;rm -rf /", "A B", "$(id)", "TCS.NS|ls", "X" * 21])
def test_bad_tickers_rejected(bad):
    with pytest.raises(ValueError, match="invalid tickers"):
        validate_params("pipeline_daily", {"tickers": bad})


def test_param_not_allowed_for_job():
    with pytest.raises(ValueError, match="parameter not allowed"):
        validate_params("ingest_prices", {"tickers": "TCS.NS"})


def test_unknown_job():
    with pytest.raises(ValueError, match="unknown job"):
        validate_params("rm_everything", {})


@pytest.mark.parametrize("period,ok", [("5y", True), ("10d", True), ("1mo", True), ("max", True),
                                       ("5 y", False), ("100y", False), ("1w", False)])
def test_period_validation(period, ok):
    if ok:
        assert validate_params("pipeline_daily", {"period": period}) == {"period": period}
    else:
        with pytest.raises(ValueError, match="invalid period"):
            validate_params("pipeline_daily", {"period": period})


def test_empty_values_are_dropped():
    assert validate_params("pipeline_daily", {"tickers": "  ", "skip_news": "", "period": ""}) == {}


def test_available_jobs_hides_missing_modules(tmp_path):
    ids = [j.id for j in available_jobs(tmp_path)]
    assert "pipeline_daily" in ids
    assert not {"check_sources", "spark_smoke_test", "delta_maintenance"} & set(ids)


def test_catalog_matches_plan_order():
    assert [i for i, spec in JOBS.items() if spec.market == "IN"] == [
        "pipeline_daily", "pipeline_train", "pipeline_models", "backfill_5y", "ingest_prices", "ingest_intraday",
        "ingest_bhavcopy", "ingest_news", "ingest_fundamentals", "ingest_annual_statements", "ingest_nse_filings", "ingest_mutual_funds",
        "ingest_instruments", "update_stock_list", "ingest_logos", "ingest_fx_rates", "transform_silver",
        "transform_gold", "build_stock_scores", "score_predictions", "train_models", "qa_checks", "check_sources", "spark_smoke_test",
        "delta_maintenance", "reset_state", "rebuild_state", "create_bronze_tables", "create_silver_tables", "create_gold_tables",
        "backup_bronze_tables", "backup_silver_tables", "backup_gold_tables", "backup_operations_tables",
        "restore_bronze_tables", "restore_silver_tables", "restore_gold_tables", "restore_operations_tables",
    ]


def test_pipeline_models_spec_and_steps(tmp_path):
    spec = JOBS["pipeline_models"]
    assert spec.title == "Train models and predict"
    assert spec.timeout_min == 240
    assert spec.params == ()
    assert build_argv("pipeline_models", {}, tmp_path / "w.lock", 600)[LOCK_PREFIX_LEN:] == [
        "python", "run_pipeline.py", "--models-only",
    ]
    assert [s.id for s in pipeline_steps("pipeline_models")] == [
        "score_predictions", "train_models", "qa_checks",
    ]


def test_build_argv_schema_and_backup_jobs(tmp_path):
    lock = tmp_path / "w.lock"
    argv = build_argv("create_bronze_tables", {"backup_before": "on", "restore_after": "on"}, lock, 600)
    assert argv == [
        "flock", "--wait", "600", "--conflict-exit-code", "75", str(lock),
        "python", "-m", "etl.create_bronze_tables", "--backup-before", "--restore-after",
    ]
    bak_argv = build_argv("backup_silver_tables", {}, lock, 600)
    assert bak_argv == [
        "flock", "--wait", "600", "--conflict-exit-code", "75", str(lock),
        "python", "-m", "etl.backup_tables", "--layer", "silver",
    ]
    rst_argv = build_argv("restore_gold_tables", {}, lock, 600)
    assert rst_argv == [
        "flock", "--wait", "600", "--conflict-exit-code", "75", str(lock),
        "python", "-m", "etl.restore_tables", "--layer", "gold",
    ]


LOCK_PREFIX_LEN = 6  # flock --wait N --conflict-exit-code 75 <lock>


def test_reset_state_argv(tmp_path):
    argv = build_argv("reset_state", {"source": "prices", "keys": "tcs.ns, INFY.NS"}, tmp_path / "w.lock", 600)
    assert argv[LOCK_PREFIX_LEN:] == ["python", "-m", "scripts.run_state", "reset",
                                      "--source", "prices", "--keys", "TCS.NS,INFY.NS"]


def test_rebuild_state_takes_an_optional_source(tmp_path):
    lock = tmp_path / "w.lock"
    assert build_argv("rebuild_state", {}, lock, 600)[LOCK_PREFIX_LEN:] == ["python", "-m", "scripts.run_state", "rebuild"]
    assert build_argv("rebuild_state", {"source": "bhavcopy"}, lock, 600)[-2:] == ["--source", "bhavcopy"]


@pytest.mark.parametrize("bad", ["news", "PRICES", "prices;ls", "../prices"])
def test_unknown_source_refused(bad):
    with pytest.raises(ValueError, match="invalid source"):
        validate_params("reset_state", {"source": bad, "keys": "TCS.NS"})


@pytest.mark.parametrize("bad", ["TCS.NS INFY.NS", "a/b", "../x", "X" * 21])
def test_bad_keys_refused(bad):
    with pytest.raises(ValueError, match="invalid keys"):
        validate_params("reset_state", {"source": "prices", "keys": bad})


def test_scheme_codes_and_the_market_key_are_valid_keys():
    assert validate_params("reset_state", {"source": "mutual_funds", "keys": "119551,120503"})["keys"] == "119551,120503"
    assert validate_params("reset_state", {"source": "bhavcopy", "keys": "nse"})["keys"] == "NSE"


def test_backfill_job_uses_the_configured_years(tmp_path):
    argv = build_argv("backfill_5y", {"skip_news": "on"}, tmp_path / "w.lock", 600)
    assert "--backfill" in argv and "--period" not in argv
    assert JOBS["backfill_5y"].title == "Backfill (configured years)"
    assert "backfill_years" in JOBS["backfill_5y"].description


def test_daily_pipeline_description_says_prices_continue():
    assert "last loaded date" in JOBS["pipeline_daily"].description


@pytest.mark.parametrize("params", [{}, {"source": "prices"}, {"keys": "TCS.NS"}])
def test_reset_state_needs_a_source_and_keys(params):
    with pytest.raises(ValueError, match="reset_state needs"):
        validate_params("reset_state", params)
