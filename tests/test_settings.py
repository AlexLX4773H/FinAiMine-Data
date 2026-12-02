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
