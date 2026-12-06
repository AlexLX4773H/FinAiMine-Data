"""The notebook session helpers, with a fake Spark session (no JVM)."""

import pytest

from workspace import notebook_helpers as nh


class FakeDf:
    def __init__(self, query):
        self.query = query
        self.limited = None

    def limit(self, n):
        self.limited = n
        return self

    def toPandas(self):
        return ("pandas", self.query, self.limited)


class FakeSession:
    master = "local[4]"

    def __init__(self):
        self.queries = []

    def sql(self, query):
        self.queries.append(query)
        return FakeDf(query)


class FakeIPython:
    def __init__(self):
        self.pushed = {}
        self.magics = []

    def push(self, names):
        self.pushed.update(names)

    def register_magic_function(self, func, magic_kind="line", magic_name=None):
        self.magics.append((magic_kind, magic_name or func.__name__, func))


@pytest.fixture
def fake_start(monkeypatch):
    calls, registered = [], []
    session = FakeSession()

    def start():
        calls.append(1)
        return session

    monkeypatch.setattr(nh, "_start", start)
    monkeypatch.setattr(nh, "_SESSION", None)
    monkeypatch.setattr(nh, "register_tables", lambda spark: registered.append(spark) or [])
    return calls, session, registered


def test_load_registers_spark_and_sql_magic(fake_start):
    calls, _, _ = fake_start
    ip = FakeIPython()
    nh.load_ipython_extension(ip)
    assert isinstance(ip.pushed["spark"], nh.LazySpark)
    assert [(kind, name) for kind, name, _ in ip.magics] == [("cell", "sql")]
    assert calls == []  # loading the extension never starts Spark


def test_lazy_spark_starts_once(fake_start):
    calls, session, _ = fake_start
    spark = nh.LazySpark()
    assert spark.master == "local[4]"
    spark.sql("SELECT 1")
    assert calls == [1]
    assert session.queries == ["SELECT 1"]


def test_showing_lazy_spark_does_not_start_it(fake_start):
    calls, _, _ = fake_start
    spark = nh.LazySpark()
    # What IPython's display and completion probe for: none of it may start a JVM.
    for probe in ("_repr_html_", "_ipython_display_", "_ipython_canary_method_should_not_exist_", "__wrapped__"):
        assert getattr(spark, probe, None) is None, probe
    assert "starts when a cell first uses" in repr(spark)
    assert calls == []


def test_sql_magic_limits_rows(fake_start):
    _, session, _ = fake_start
    assert nh.sql_magic("5", "SELECT * FROM bronze.prices") == ("pandas", "SELECT * FROM bronze.prices", 5)
    assert nh.sql_magic("", "SELECT 2") == ("pandas", "SELECT 2", 1000)


def test_session_registers_the_tables(fake_start):
    calls, session, registered = fake_start
    assert nh.session() is session
    assert nh.session() is session
    assert calls == [1]
    assert registered == [session, session]  # tables created since are picked up on each use
