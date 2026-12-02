from scripts import spark_smoke_test


def test_smoke_reports_no_workers(monkeypatch, capsys):
    monkeypatch.setattr(spark_smoke_test, "SPARK_MASTER", "spark://spark-master:7077")
    monkeypatch.setattr(spark_smoke_test, "alive_workers", lambda url, timeout_s=3.0: 0)
    assert spark_smoke_test.main() == 2
    assert "No ALIVE Spark workers" in capsys.readouterr().out
