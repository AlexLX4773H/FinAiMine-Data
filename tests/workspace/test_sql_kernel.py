"""What runs inside the SQL editor's kernel: Spark results become a small JSON payload of strings (no Spark here)."""

import datetime
import json
from decimal import Decimal
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from workspace import sql_kernel


def test_to_payload_stringifies_and_truncates():
    pdf = pd.DataFrame({
        "d": [datetime.date(2026, 12, 6), None, datetime.date(2026, 12, 8)],
        "b": [b"\x01\xff", None, b""],
        "nested": [{"a": 1, "l": [1, 2]}, None, [1, 2]],
        "n": [1.0, np.nan, 3.0],
        "ts": pd.to_datetime(["2026-12-06 10:00:00", None, "2026-12-06 11:00:00"]),
        "dec": [Decimal("1.50"), None, Decimal("2")],
    })
    out = sql_kernel.to_payload(pdf, ["date", "binary", "map<string,string>", "bigint", "timestamp", "decimal(10,2)"], 2)
    assert out["columns"] == ["d", "b", "nested", "n", "ts", "dec"]
    assert out["types"] == ["date", "binary", "map<string,string>", "bigint", "timestamp", "decimal(10,2)"]
    assert out["truncated"] is True and len(out["rows"]) == 2
    first, second = out["rows"]
    assert first == ["2026-12-06", "01ff", json.dumps({"a": 1, "l": [1, 2]}), "1", "2026-12-06T10:00:00", "1.50"]
    assert second == [None] * 6  # None, NaN and NaT all stay None
    json.dumps(out)  # the payload goes over the kernel protocol as JSON


def test_to_payload_keeps_floats_and_whole_result():
    out = sql_kernel.to_payload(pd.DataFrame({"x": [1.5, 2.0]}), ["double"], 2)
    assert out["rows"] == [["1.5"], ["2.0"]] and out["truncated"] is False


class FakeFrame:
    def __init__(self, columns, pdf=None):
        self.columns = columns
        self.schema = SimpleNamespace(fields=[SimpleNamespace(dataType=SimpleNamespace(simpleString=lambda: "bigint"))
                                              for _ in columns])
        self.pdf = pdf
        self.limits = []

    def limit(self, n):
        self.limits.append(n)
        return self

    def toPandas(self):
        return self.pdf

    def collect(self):
        return [] if self.pdf is None else list(self.pdf.itertuples(index=False))


class FakeSpark:
    def __init__(self, frames=None, error=None):
        self.frames = frames or {}
        self.error = error
        self.statements = []
        self.calls = []
        self.groups = []
        self.cancelled = []
        self.conf = SimpleNamespace(set=lambda key, value: None)
        self.sparkContext = SimpleNamespace(
            setJobGroup=lambda g, d, interrupt: self.groups.append((g, d, interrupt)),
            cancelJobGroup=self.cancelled.append)

    def sql(self, statement):
        self.statements.append(statement)
        self.calls.append(("sql", statement))
        if self.error is not None:
            raise self.error
        return self.frames[statement]


@pytest.fixture
def fake_session(monkeypatch):
    def use(spark):
        from workspace import notebook_helpers

        monkeypatch.setattr(notebook_helpers, "session", lambda: spark)
        monkeypatch.setattr(sql_kernel, "harden_session", lambda s: spark.calls.append(("harden",)))
        monkeypatch.setattr(sql_kernel, "check_statement", lambda s, statement, allow_us: False)
        monkeypatch.setattr(sql_kernel, "check_plan", lambda f: spark.calls.append(("check", f)))
        return spark

    return use


def test_run_payload_runs_each_statement_and_returns_the_last_with_rows(fake_session):
    last = FakeFrame(["n"], pd.DataFrame({"n": [1, 2, 3]}))
    spark = fake_session(FakeSpark({"SHOW TABLES": FakeFrame(["t"]), "SELECT n FROM t": last}))
    out = sql_kernel.run_payload("SHOW TABLES;\n-- c\nSELECT n FROM t", 2, "q1", True)
    assert spark.statements == ["SHOW TABLES", "SELECT n FROM t"]
    assert spark.groups == [("q1", "FinAiMine SQL", True)]
    assert last.limits == [3]
    assert out == {"columns": ["n"], "types": ["bigint"], "rows": [["1"], ["2"]], "truncated": True,
                   "uses_us": False}


def test_run_payload_hardens_the_session_then_checks_each_plan(fake_session):
    first, last = FakeFrame(["t"]), FakeFrame(["n"], pd.DataFrame({"n": [1]}))
    spark = fake_session(FakeSpark({"SHOW TABLES": first, "SELECT n FROM t": last}))
    sql_kernel.run_payload("SHOW TABLES; SELECT n FROM t", 5, "q1", True)
    assert spark.calls == [("harden",), ("sql", "SHOW TABLES"), ("check", first),
                           ("sql", "SELECT n FROM t"), ("check", last)]


def test_a_refused_plan_stops_the_query(fake_session, monkeypatch):
    frame = FakeFrame(["x"], pd.DataFrame({"x": [1]}))
    spark = fake_session(FakeSpark({"SELECT 1": frame, "SELECT 2": frame}))

    def refuse(frame):
        raise PermissionError(sql_kernel.BLOCKED_MESSAGE)

    monkeypatch.setattr(sql_kernel, "check_plan", refuse)
    with pytest.raises(PermissionError, match="isn't allowed in the SQL editor"):
        sql_kernel.run_payload("SELECT 1; SELECT 2", 5, "q1", True)
    assert spark.statements == ["SELECT 1"]  # the next statement never ran
    assert frame.limits == []  # and nothing was collected


def test_run_cancels_the_job_group_when_interrupted(fake_session, monkeypatch):
    spark = fake_session(FakeSpark(error=KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        sql_kernel.run("SELECT 1", 10, "q9", True)
    assert spark.cancelled == ["q9"]


def test_run_displays_the_payload_as_its_own_mime_type(fake_session, monkeypatch):
    import IPython.display

    shown = []
    monkeypatch.setattr(IPython.display, "display", lambda obj, raw=False: shown.append((obj, raw)))
    fake_session(FakeSpark({"SELECT 1": FakeFrame(["x"], pd.DataFrame({"x": [1]}))}))
    sql_kernel.run("SELECT 1", 10, "q2", True)
    assert shown == [({sql_kernel.RESULT_MIME: {"columns": ["x"], "types": ["bigint"], "rows": [["1"]],
                                                "truncated": False, "uses_us": False}}, True)]


def test_warm_up_starts_spark(fake_session):
    spark = fake_session(FakeSpark({"SELECT 1": FakeFrame(["1"], pd.DataFrame({"1": [1]}))}))
    sql_kernel.warm_up()
    assert spark.calls == [("harden",), ("sql", "SELECT 1")]  # hardened before anything runs


@pytest.mark.parametrize("query", [
    "SELECT * FROM table_changes_by_path('/data/state/accounts_delta', 0)",
    "DESCRIBE DETAIL '/data/state/accounts_delta'",
    "DESCRIBE HISTORY '/data/state/accounts_delta'",
])
def test_run_payload_blocks_by_path_queries_in_depth(fake_session, query):
    assert "table_changes_by_path" in sql_kernel.BLOCKED_FUNCTIONS
    spark = fake_session(FakeSpark())
    with pytest.raises(PermissionError, match="isn't allowed in the SQL editor"):
        sql_kernel.run_payload(query, 10, "q-block", True)
    assert spark.statements == []


@pytest.mark.parametrize("query", ["SELECT * FROM us_gold.x", "SELECT 1; SHOW TABLES IN `us_gold`"])
def test_run_payload_checks_the_text_again(fake_session, query):
    spark = fake_session(FakeSpark({"SELECT 1": FakeFrame(["x"])}))
    with pytest.raises(PermissionError, match="US stocks are not available to this account."):
        sql_kernel.run_payload(query, 10, "q", False)
    assert not [statement for statement in spark.statements if "us_" in statement]


def test_the_right_has_no_default():
    with pytest.raises(TypeError):
        sql_kernel.run_payload("SELECT 1", 10, "q")
    with pytest.raises(TypeError):
        sql_kernel.run("SELECT 1", 10, "q")


def test_show_leaves_out_rows_that_name_a_us_database(fake_session):
    names = pd.DataFrame({"namespace": ["bronze", "us_bronze", "gold", "us_gold", "silver"]})
    spark = fake_session(FakeSpark({"SHOW DATABASES": FakeFrame(["namespace"], names)}))
    out = sql_kernel.run_payload("SHOW DATABASES", 3, "q", False)
    assert out["rows"] == [["bronze"], ["gold"], ["silver"]]
    assert out["truncated"] is False and out["uses_us"] is False  # nothing says that more was there
    assert sql_kernel.run_payload("SHOW DATABASES", 2, "q", False)["truncated"] is True
    everything = sql_kernel.run_payload("SHOW DATABASES", 10, "q", True)
    assert len(everything["rows"]) == 5 and everything["uses_us"] is True
