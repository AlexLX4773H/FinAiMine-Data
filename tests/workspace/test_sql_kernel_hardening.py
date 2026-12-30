"""The SQL editor's own Spark session refuses reflection, file queries, script transforms and, without the right to
see US stocks, every table that isn't India's (needs a JVM)."""

import re

import pandas as pd
import pytest
from deltalake import write_deltalake

pyspark_sql = pytest.importorskip("pyspark.sql")

from pyspark.sql.utils import AnalysisException  # noqa: E402

from config import settings as cfg  # noqa: E402
from config import spark_config  # noqa: E402
from config.markets import US  # noqa: E402
from jobrunner.users import US_ACCESS_DENIED_MSG  # noqa: E402
from workspace import catalog, notebook_helpers, sql_kernel  # noqa: E402
from workspace.sql_kernel import BLOCKED_FUNCTIONS, check_plan, harden_session  # noqa: E402

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    """The session the app itself builds, in local mode, with folders of its own."""
    with pytest.MonkeyPatch.context() as patch:
        for name, value in {
            "SPARK_MASTER": "local[2]", "SPARK_DRIVER_HOST": "127.0.0.1", "SPARK_DRIVER_BIND_ADDRESS": "127.0.0.1",
            "SPARK_DRIVER_MEMORY": "1g", "SPARK_EXECUTOR_MEMORY": "1g", "SPARK_CORES_MAX": "", "SPARK_UI_PORT": 4055,
            "SPARK_EVENT_LOG_DIR": "", "SPARK_SHUFFLE_PARTITIONS": 2, "_spark_session": None,
            "SPARK_SQL_WAREHOUSE_DIR": str(tmp_path_factory.mktemp("sql_warehouse")),
        }.items():
            patch.setattr(spark_config, name, value)
        session = spark_config.get_spark(required=True)
        harden_session(session)
        yield session
        session.stop()


@pytest.mark.parametrize("query", [
    "SELECT java_method('java.lang.System', 'getProperty', 'user.name')",
    "SELECT reflect('java.lang.System', 'getProperty', 'user.name')",
    "SELECT IDENTIFIER('java_' || 'method')('java.lang.System', 'getProperty', 'user.name')",
    "SELECT xpath('<a><b>1</b></a>', 'a/b/text()')",
    "SELECT call_function('java_method', 'java.lang.System', 'getProperty', 'user.name')",
    "SELECT * FROM text.`README.md`",
    "SELECT * FROM text.`/etc/passwd`",
    "SELECT * FROM json.`/etc/passwd`",
    "SELECT * FROM table_changes_by_path('/etc/passwd', 0)",
])
def test_the_session_refuses_at_analysis(spark, query):
    with pytest.raises(AnalysisException):
        spark.sql(query)  # refused while the query is analysed, before anything is read


def test_table_changes_by_path_is_in_blocked_functions():
    assert "table_changes_by_path" in BLOCKED_FUNCTIONS


def test_every_blocked_function_is_gone(spark):
    registry = spark._jsparkSession.sessionState().functionRegistry()
    identifier = spark._jvm.org.apache.spark.sql.catalyst.FunctionIdentifier
    assert not [name for name in BLOCKED_FUNCTIONS if registry.functionExists(identifier(name))]


def test_a_script_transform_is_refused_by_its_plan(spark):
    with pytest.raises(PermissionError, match="isn't allowed in the SQL editor"):
        check_plan(spark.sql("SELECT TRANSFORM(1) USING 'cat'"))


def test_ordinary_queries_still_run(spark):
    frame = spark.sql("SELECT 1 AS x")
    check_plan(frame)
    assert frame.collect()[0].x == 1
    assert spark.sql("SELECT upper('a') AS u").collect()[0].u == "A"


def test_hardening_twice_is_fine(spark):
    harden_session(spark)
    harden_session(spark)
    assert spark.sql("SELECT 2 AS x").collect()[0].x == 2


# ------------------------------------------------------------------ US stocks, on real Delta tables of both countries
@pytest.fixture(scope="module")
def tables(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("wh")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cfg, "DELTA_WAREHOUSE_PATH", root)
        patch.setattr(cfg, "BACKUP_WAREHOUSE_PATH", root / "_backup")
        patch.setattr(cfg, "TABLE_PATHS", cfg.table_paths_for(cfg.MARKET_PROFILE))
        patch.setattr(cfg, "BACKUP_TABLE_PATHS", cfg.backup_table_paths_for(cfg.MARKET_PROFILE))
        patch.setattr(catalog, "_REGISTERED", {})
        patch.setattr(catalog, "_LOG_V0_STAMPS", {})
        patch.setattr(notebook_helpers, "_SESSION", spark)
        for folder, ticker in (("gold/stock_features", "TCS.NS"), ("gold/predictions", "TCS.NS"),
                               ("us_gold/stock_features", "AAPL"), ("us_gold/predictions", "AAPL"),
                               ("_backup/us_gold/predictions", "AAPL"), ("elsewhere", "AAPL")):
            for number in range(2):
                write_deltalake(str(root / folder), pd.DataFrame({"ticker": [ticker], "n": [number]}), mode="append",
                                configuration={"delta.enableChangeDataFeed": "true"})
        notebook_helpers.session()
        spark.sql(f"CREATE TABLE gold.stray USING DELTA LOCATION '{(root / 'us_gold/stock_features').as_posix()}'")
        spark.sql(f"CREATE TABLE gold.unknown USING DELTA LOCATION '{(root / 'elsewhere').as_posix()}'")
        yield root


def run(sql, allow_us=False, limit=50):
    return sql_kernel.run_payload(sql, limit, "group", allow_us)


US_QUERIES = [
    "SELECT * FROM us_gold.stock_features",
    "SELECT * FROM US_GOLD.Stock_Features",
    "SELECT * FROM `us_gold`.`stock_features`",
    "SELECT * FROM us_gold /* c */ . /* c */ stock_features",
    "SELECT * FROM spark_catalog.us_gold.stock_features",
    "SELECT * FROM us_backup.gold_predictions",
    "WITH a AS (SELECT * FROM us_gold.stock_features) SELECT * FROM a",
    "WITH a AS (SELECT * FROM us_gold.stock_features) SELECT 1",
    "WITH a AS (SELECT * FROM us_gold.stock_features), b AS (SELECT * FROM a) SELECT * FROM b x JOIN b y ON x.n = y.n",
    "SELECT * FROM (SELECT * FROM us_gold.stock_features) x",
    "SELECT g.ticker FROM gold.stock_features g JOIN us_gold.stock_features u ON g.n = u.n",
    "SELECT ticker FROM gold.stock_features UNION ALL SELECT ticker FROM us_gold.stock_features",
    "SELECT * FROM gold.stock_features WHERE EXISTS (SELECT 1 FROM us_gold.stock_features u WHERE u.ticker = 'AAPL')",
    "SELECT * FROM gold.stock_features WHERE n IN (SELECT n FROM us_gold.stock_features)",
    "SELECT (SELECT max(ticker) FROM us_gold.stock_features) AS t",
    "SELECT * FROM gold.stock_features ORDER BY (SELECT max(n) FROM us_gold.stock_features)",
    "SELECT n FROM gold.stock_features GROUP BY n HAVING n < (SELECT max(n) FROM us_gold.stock_features)",
    "SELECT * FROM gold.stock_features g, LATERAL (SELECT ticker AS t FROM us_gold.stock_features u WHERE u.n = g.n)",
    "SELECT CASE WHEN (SELECT count(*) FROM (SELECT * FROM us_gold.stock_features)) > 0 THEN 1 END AS x",
    "SELECT * FROM us_gold.stock_features VERSION AS OF 0",
    "SELECT * FROM us_gold.stock_features@v0",
    "SELECT * FROM table_changes('us_gold.stock_features', 0)",
    r"SELECT * FROM table_changes('\u0075s_gold.stock_features', 0)",
    r"SELECT * FROM table_changes('\165s_gold.stock_features', 0)",
    "SELECT * FROM table_changes('u' 's_gold.stock_features', 0)",
    "SELECT * FROM IDENTIFIER('us' || '_gold.stock_features')",
    "SELECT * FROM IDENTIFIER(concat('u', 's_gold', '.stock_features')) LIMIT 1",
    "EXPLAIN SELECT * FROM us_gold.stock_features",
    "EXPLAIN EXTENDED SELECT * FROM IDENTIFIER('us' || '_gold.stock_features')",
    "EXPLAIN SELECT * FROM gold.stock_features WHERE EXISTS (SELECT 1 FROM us_gold.stock_features)",
    "DESCRIBE us_gold.stock_features",
    "DESCRIBE EXTENDED us_gold.stock_features",
    "DESCRIBE IDENTIFIER('us' || '_gold.stock_features')",
    "DESCRIBE HISTORY us_gold.stock_features",
    "DESCRIBE DETAIL us_gold.stock_features",
    "DESCRIBE QUERY SELECT * FROM us_gold.stock_features",
    "SHOW COLUMNS IN us_gold.stock_features",
    "SHOW TBLPROPERTIES us_gold.stock_features",
]


@pytest.mark.parametrize("query", US_QUERIES)
def test_without_the_right_a_us_query_is_refused(tables, query):
    with pytest.raises(PermissionError) as refused:
        run(query)
    assert str(refused.value) in (US_ACCESS_DENIED_MSG, sql_kernel.BLOCKED_MESSAGE)


@pytest.mark.parametrize("query", US_QUERIES)
def test_the_plan_alone_refuses_it_too(tables, monkeypatch, query):
    """The second layer on its own: the checks of the text are switched off."""
    collected = []
    monkeypatch.setattr(sql_kernel, "check_query", lambda sql, allow_us: [sql])
    monkeypatch.setattr(sql_kernel, "to_payload", lambda *args: collected.append(args))
    try:
        run(query)
    except PermissionError as e:
        assert str(e) == US_ACCESS_DENIED_MSG
    except AnalysisException as e:
        assert "@v0" in query, e  # Delta's own way to write a version isn't SQL of Spark's
    else:
        raise AssertionError("not refused")
    assert not collected


@pytest.mark.parametrize("query", ["SELECT * FROM gold.stray", "SELECT * FROM gold.unknown", "EXPLAIN SELECT * FROM gold.unknown",
                                   "SELECT 1 WHERE EXISTS (SELECT 1 FROM gold.unknown)", "DESCRIBE HISTORY gold.stray",
                                   "DESCRIBE DETAIL gold.unknown", "DESCRIBE gold.stray"])
def test_only_known_indian_tables_can_be_read(tables, query):
    with pytest.raises(PermissionError, match=US_ACCESS_DENIED_MSG):
        run(query)
    assert run(query, allow_us=True)["uses_us"] is True


@pytest.mark.parametrize("query, rows", [
    ("SELECT ticker, n FROM gold.stock_features ORDER BY n", [["TCS.NS", "0"], ["TCS.NS", "1"]]),
    ("SELECT ticker, n FROM gold.stock_features VERSION AS OF 0", [["TCS.NS", "0"]]),
    ("SELECT count(*) AS c FROM table_changes('gold.stock_features', 0)", [["2"]]),
    ("WITH a AS (SELECT * FROM gold.predictions) SELECT max(x.n) AS m FROM a x JOIN a y ON x.n = y.n", [["1"]]),
    ("SELECT n FROM gold.predictions WHERE n = (SELECT max(n) FROM gold.stock_features) -- us_gold", [["1"]]),
    ("SELECT 1 AS x", [["1"]]), ("VALUES (1), (2)", [["1"], ["2"]]), ("SELECT * FROM range(2)", [["0"], ["1"]]),
    ("SELECT explode(array(1, 2)) AS e", [["1"], ["2"]]), ("SELECT 1 AS x; SELECT 2 AS x", [["2"]]),
    ("SELECT x FROM (VALUES (1), (2)) t(x) WHERE x IN (SELECT id FROM range(2))", [["1"]]),
])
def test_indian_queries_answer_the_same_with_and_without_the_right(tables, query, rows):
    without, with_right = run(query), run(query, allow_us=True)
    assert without["rows"] == rows and without["uses_us"] is False
    assert with_right == without


@pytest.mark.parametrize("query", [
    "SHOW TABLES IN gold", "SHOW COLUMNS IN gold.stock_features", "SHOW TBLPROPERTIES gold.stock_features",
    "DESCRIBE gold.stock_features", "DESCRIBE EXTENDED gold.stock_features", "DESCRIBE DETAIL gold.stock_features",
    "DESCRIBE HISTORY gold.stock_features", "DESCRIBE DATABASE gold", "DESCRIBE QUERY SELECT * FROM gold.stock_features",
    "DESCRIBE FUNCTION upper", "SHOW FUNCTIONS LIKE 'upper'", "EXPLAIN SELECT * FROM gold.stock_features", "EXPLAIN SELECT 1",
    "EXPLAIN EXTENDED SELECT * FROM gold.stock_features WHERE n IN (SELECT n FROM gold.predictions)",
    "SHOW TABLE EXTENDED IN gold LIKE 'pred*'", "SHOW CURRENT NAMESPACE", "SHOW CATALOGS", "SHOW VIEWS IN gold",
])
def test_show_describe_and_explain_of_india_keep_working(tables, query):
    without, with_right = run(query), run(query, allow_us=True)
    if query.startswith("EXPLAIN"):  # each run numbers its columns anew
        assert "Physical Plan" in without["rows"][0][0]
    else:
        assert without["rows"] == with_right["rows"] and (without["rows"] or "VIEWS" in query)
    assert without["uses_us"] is with_right["uses_us"] is False


@pytest.mark.parametrize("query", ["SHOW DATABASES", "SHOW DATABASES LIKE 'u*'", "SHOW SCHEMAS", "SHOW TABLES IN gold",
                                   "SHOW TABLE EXTENDED IN gold LIKE '*'"])
def test_show_names_no_us_database(tables, query):
    out = run(query)
    assert "us_" not in str(out["rows"]) and out["uses_us"] is False
    if query == "SHOW DATABASES":
        assert {"bronze", "silver", "gold"} <= {row[0] for row in out["rows"]}
        everything = run(query, allow_us=True)
        assert ["us_gold"] in everything["rows"] and everything["uses_us"] is True


def test_show_tables_in_the_us_gives_no_row_even_without_the_text_check(tables, monkeypatch):
    monkeypatch.setattr(sql_kernel, "check_query", lambda sql, allow_us: [sql])
    assert run("SHOW TABLES IN IDENTIFIER('us' || '_gold')")["rows"] == []


@pytest.mark.parametrize("query, uses_us", [
    ("SELECT * FROM us_gold.stock_features", True), ("SELECT count(*) FROM us_gold.stock_features", True),
    ("EXPLAIN SELECT * FROM us_gold.stock_features", True), ("DESCRIBE HISTORY us_gold.stock_features", True),
    ("SHOW TABLES IN us_gold", True), ("SELECT * FROM us_gold.stock_features; SELECT 1", True),
    ("SELECT * FROM gold.stock_features", False),
])
def test_with_the_right_everything_runs_and_is_marked(tables, query, uses_us):
    out = run(query, allow_us=True)
    assert out["uses_us"] is uses_us and out["rows"]


def test_with_the_right_the_plan_marks_a_name_the_text_hides(tables, monkeypatch):
    monkeypatch.setattr(sql_kernel, "check_query", lambda sql, allow_us: [sql])
    out = run("SELECT DISTINCT ticker FROM IDENTIFIER('u' || 's_gold.stock_features')", allow_us=True)
    assert out["rows"] == [["AAPL"]] and out["uses_us"] is True


@pytest.mark.parametrize("query", ["SELECT * FROM gold.nothing", "SELECT nothing FROM gold.stock_features", "SELECT 1 +"])
def test_an_error_reads_the_same_with_and_without_the_right(tables, query):
    texts = []
    for allow_us in (True, False):
        with pytest.raises(Exception) as failed:
            run(query, allow_us)
        texts.append((type(failed.value).__name__, re.sub(r"#\d+L?", "#", str(failed.value))))  # columns are numbered anew
    assert texts[0] == texts[1] and "us_" not in texts[1][1]


def test_nothing_is_left_behind_for_the_next_query(tables):
    run("SELECT * FROM us_gold.stock_features", allow_us=True)
    for query in ("CREATE TEMPORARY VIEW v AS SELECT * FROM us_gold.stock_features", "CACHE TABLE us_gold.stock_features",
                  "USE us_gold", "SET x = us_gold.stock_features", "DECLARE VARIABLE v STRING DEFAULT 'a'"):
        with pytest.raises(PermissionError):
            run(query, allow_us=True)
    with pytest.raises(AnalysisException):
        run("SELECT * FROM stock_features")  # no database was chosen either
    assert run("SELECT 1 AS x")["rows"] == [["1"]]


def test_a_variable_cannot_name_a_us_table(tables, spark):
    spark.conf.set("some.name", "us_gold.stock_features")
    try:
        with pytest.raises(Exception) as failed:
            run("SELECT * FROM ${some.name}")
        assert "AAPL" not in str(failed.value)
        assert spark.conf.get("spark.sql.variable.substitute") == "false"
        assert run("SELECT DISTINCT ticker FROM ${some.name}", allow_us=True)["rows"] == [["AAPL"]]
    finally:
        spark.conf.unset("some.name")
