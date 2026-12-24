"""The SQL editor's own Spark session refuses reflection, file queries and script transforms (needs a JVM)."""

import pytest

pyspark_sql = pytest.importorskip("pyspark.sql")

from pyspark.sql.utils import AnalysisException  # noqa: E402

from workspace.sql_kernel import BLOCKED_FUNCTIONS, check_plan, harden_session  # noqa: E402

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (pyspark_sql.SparkSession.builder.master("local[1]").appName("sql-hardening-test")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .getOrCreate())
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
