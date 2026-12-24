import pytest


def test_delta_engine_defaults_to_deltalake(load_settings):
    assert load_settings({}).DELTA_ENGINE == "deltalake"


def test_delta_engine_rejects_unknown_value(load_settings):
    with pytest.raises(ValueError, match="DELTA_ENGINE must be 'deltalake' or 'spark'"):
        load_settings({"DELTA_ENGINE": "duckdb"})


def test_spark_defaults(load_settings):
    s = load_settings({})
    assert (s.SPARK_DRIVER_HOST, s.SPARK_DRIVER_BIND_ADDRESS, s.SPARK_UI_PORT) == ("127.0.0.1", "127.0.0.1", 4040)
    assert (s.SPARK_EXECUTOR_MEMORY, s.SPARK_CORES_MAX, s.SPARK_SHUFFLE_PARTITIONS, s.SPARK_EVENT_LOG_DIR) == ("2g", "", 8, "")
    assert s.DELTA_JARS_BAKED is False


def test_env_bool_accepts_true_spellings(load_settings):
    assert load_settings({"DELTA_JARS_BAKED": "TRUE"}).DELTA_JARS_BAKED is True
    assert load_settings({"DELTA_JARS_BAKED": "yes"}).DELTA_JARS_BAKED is True
    assert load_settings({"DELTA_JARS_BAKED": "0"}).DELTA_JARS_BAKED is False


def test_artifacts_dir_override(load_settings, tmp_path):
    assert load_settings({"ARTIFACTS_DIR": str(tmp_path / "models")}).ARTIFACTS_DIR == tmp_path / "models"


def test_interactive_role_runs_spark_locally(load_settings):
    s = load_settings({"FINAIMINE_SPARK_ROLE": "interactive", "INTERACTIVE_SPARK_CORES": "3",
                       "INTERACTIVE_SPARK_MEMORY": "2g", "SPARK_MASTER": "spark://x:7077",
                       "SPARK_DRIVER_MEMORY": "9g"})
    assert (s.SPARK_MASTER, s.SPARK_DRIVER_MEMORY, s.SPARK_UI_PORT) == ("local[3]", "2g", 4041)
    assert s.SPARK_SQL_WAREHOUSE_DIR.endswith("finaimine-spark-warehouse")


def test_job_role_keeps_the_cluster(load_settings):
    s = load_settings({"SPARK_MASTER": "spark://x:7077"})
    assert s.FINAIMINE_SPARK_ROLE == "job" and s.SPARK_MASTER == "spark://x:7077"
    assert s.SPARK_SQL_WAREHOUSE_DIR == str(s.DELTA_WAREHOUSE_PATH)


def test_unknown_role_is_rejected(load_settings):
    with pytest.raises(ValueError, match="FINAIMINE_SPARK_ROLE"):
        load_settings({"FINAIMINE_SPARK_ROLE": "driver"})


def test_tracked_lists_moved_to_the_config_store(load_settings):
    s = load_settings({})
    for gone in ("TRACKED_TICKERS", "TRACKED_MF_SCHEMES", "NIFTY_50_TICKERS", "GOOGLE_NEWS_RSS_ENABLED"):
        assert not hasattr(s, gone), gone
    assert s.equity_tickers(["TCS.NS", "^NSEI"]) == ["TCS.NS"]


def test_blank_shuffle_partitions_falls_back_to_the_default(load_settings):
    # Compose passes "" when unset, and docker exec commands skip the entrypoint that fills it in.
    assert load_settings({"SPARK_SHUFFLE_PARTITIONS": ""}).SPARK_SHUFFLE_PARTITIONS == 8
