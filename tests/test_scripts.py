from datetime import date

import pandas as pd
import pytest

from config import spark_config, store
from config.store import KeyRange, SourceState
from scripts import run_state as run_state_cli
from scripts import spark_smoke_test

RANGE = KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))


@pytest.fixture
def cfg(load_settings, tmp_path, monkeypatch):
    # tmp_path is local to this process, so a Spark cluster (DELTA_ENGINE=spark in the image) can't use it.
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    return load_settings({"CONFIG_STORE_PATH": str(tmp_path / "cfg")})


def _bronze_prices(settings_module, tickers=("TCS.NS",)):
    rows = [(t, d) for t in tickers for d in ("2021-12-10", "2026-12-08")]
    df = pd.DataFrame({"ticker": [t for t, _ in rows], "date": [d for _, d in rows], "close": 1.0})
    spark_config.write_delta_table(df, settings_module.TABLE_PATHS["bronze_prices"])


def test_smoke_reports_no_workers(monkeypatch, capsys):
    monkeypatch.setattr(spark_smoke_test, "SPARK_MASTER", "spark://spark-master:7077")
    monkeypatch.setattr(spark_smoke_test, "alive_workers", lambda url, timeout_s=3.0: 0)
    assert spark_smoke_test.main() == 2
    assert "No ALIVE Spark workers" in capsys.readouterr().out


def test_reset_removes_only_the_listed_keys(cfg):
    keys = {"TCS.NS": RANGE, "INFY.NS": RANGE, "RELIANCE.NS": RANGE}
    store.save_state("prices", SourceState(source="prices", keys=keys))
    assert run_state_cli.main(["reset", "--source", "prices", "--keys", "TCS.NS,INFY.NS"]) == 0
    assert set(store.load_state("prices").keys) == {"RELIANCE.NS"}


def test_reset_without_a_state_file_bootstraps_first(cfg):
    # Otherwise the reset would write a near-empty file and every other stock would refetch the full backfill.
    _bronze_prices(cfg, ("TCS.NS", "INFY.NS"))
    assert run_state_cli.main(["reset", "--source", "prices", "--keys", "TCS.NS"]) == 0
    assert set(store.load_state("prices").keys) == {"INFY.NS"}


def test_reset_needs_keys(cfg):
    with pytest.raises(SystemExit):
        run_state_cli.main(["reset", "--source", "prices"])


def test_rebuild_rewrites_the_state_from_the_table(cfg):
    store.save_state("prices", SourceState(source="prices", keys={"OLD.NS": RANGE}))
    _bronze_prices(cfg)
    assert run_state_cli.main(["rebuild", "--source", "prices"]) == 0
    assert store.load_state("prices").keys == {
        "TCS.NS": KeyRange(covered_from=date(2021, 12, 10), last_date=date(2026, 12, 8))}


def test_rebuild_with_no_source_does_every_windowed_source(cfg):
    assert run_state_cli.main(["rebuild"]) == 0
    assert all(store.has_state(source) for source in store.windowed_sources())
