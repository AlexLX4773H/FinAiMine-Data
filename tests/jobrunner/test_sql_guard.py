"""The SQL editor's read-only guard (NEW_PLAN_04 W2): only queries that read data run."""

import re

import pytest

from jobrunner.sql_engine import (BLOCKED_MESSAGE, READ_ONLY_MESSAGE, BlockedFeatureError, ReadOnlyError, UsNotAllowed,
                                  check_query, check_read_only, split_statements)
from jobrunner.users import US_ACCESS_DENIED_MSG


@pytest.mark.parametrize("sql, n", [
    ("SELECT 1", 1), ("  select * from bronze.prices;", 1), ("WITH a AS (SELECT 1) SELECT * FROM a", 1),
    ("SHOW TABLES IN gold", 1), ("SHOW CREATE TABLE bronze.prices", 1), ("DESCRIBE TABLE silver.news", 1),
    ("EXPLAIN SELECT 1", 1), ("VALUES (1)", 1), ("SELECT 'a;b' AS x", 1), ("-- c\nSELECT 1", 1),
    ("SELECT 'insert' AS x", 1), ("SELECT `delete` FROM t", 1), ("SELECT 1; SELECT 2", 2),
    ("DESC silver.news", 1), ("(SELECT 1) UNION (SELECT 2)", 1), ("SELECT insert_date FROM t", 1),
    ("SELECT 'it\\'s; DROP TABLE x' AS s", 1), ('SELECT "a; drop" AS s', 1)])
def test_allowed(sql, n):
    assert len(check_read_only(sql)) == n


@pytest.mark.parametrize("sql", [
    "DROP TABLE bronze.prices", "INSERT INTO x VALUES (1)", "with x as (select 1) insert into y select * from x",
    "/* SELECT */ DELETE FROM x", "SELECT 1; DROP TABLE x", "MERGE INTO t USING s ON 1=1 WHEN MATCHED THEN DELETE",
    "CREATE TABLE x AS SELECT 1", "SET spark.sql.x=1", "CACHE TABLE x", "REFRESH TABLE x",
    "FROM t INSERT INTO y SELECT *", "SELECT 1 -- ;\n; TRUNCATE TABLE x",
    # A raw string has no escapes: the backslash doesn't hide the closing quote, so INSERT is outside it.
    "WITH a AS (SELECT r'\\') INSERT INTO t SELECT 1 --'"])
def test_refused(sql):
    with pytest.raises(ReadOnlyError, match="use a notebook"):
        check_read_only(sql)


@pytest.mark.parametrize("sql", ["", "   ;  ", "-- only a comment", "/* nothing */ ;"])
def test_nothing_to_run(sql):
    with pytest.raises(ValueError, match="Nothing to run."):
        check_read_only(sql)


def test_at_most_twenty_statements():
    assert len(check_read_only("SELECT 1;" * 20)) == 20
    with pytest.raises(ValueError, match="At most 20 statements at a time."):
        check_read_only("SELECT 1;" * 21)


def test_message_is_the_w2_sentence():
    assert READ_ONLY_MESSAGE == ("Only queries that read data run here (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN, "
                                 "VALUES). To change data, use a notebook.")


def test_split_strips_comments_and_keeps_strings():
    assert split_statements("SELECT 1 /* x; y */ AS a; -- tail\nSELECT ';' -- c\n;;") == ["SELECT 1   AS a", "SELECT ';'"]
    assert split_statements("SELECT `a;b` FROM t") == ["SELECT `a;b` FROM t"]
    assert split_statements("SELECT '-- not a comment'") == ["SELECT '-- not a comment'"]


@pytest.mark.parametrize("sql", [
    "SELECT TRANSFORM(a) USING 'cat' FROM t",
    'select transform(a) using "sh -c env" from t',
    "FROM t SELECT TRANSFORM(a) ROW FORMAT DELIMITED USING 'cat'",
    "SELECT java_method('java.lang.System', 'getenv')",
    "SELECT REFLECT ('a', 'b')",
    "SELECT `reflect`('a', 'b')",
    "SELECT try_reflect('a', 'b')",
    "SELECT xpath('<a/>', 'a')",
    "SELECT xpath_string('<a/>', 'a')",
    "SELECT IDENTIFIER('java_' || 'method')('a', 'b')",
    "SELECT 1; SELECT java_method('a', 'b')",
    "SELECT /* hi */ java_method('a', 'b')",
    # Spellings around quotes and comments that must not hide a call.
    "SELECT 'it''s' AS s, java_method('a', 'b')",
    'SELECT "say ""hi""" AS s, java_method(\'a\', \'b\')',
    "SELECT java_method /* c */ ('a', 'b')",
    "SELECT TRANSFORM(a) USING 'it''s' FROM t",
    "SELECT TRANSFORM(a) USING \"it\\\"s\" FROM t",
    "SELECT TRANSFORM(a) USING r'cat' FROM t",
    'SELECT TRANSFORM(a) USING R"cat" FROM t',
    "SELECT call_function('java_method', 'a', 'b')",
    # MAP and the system.builtin namespace, and comments inside the keyword gaps.
    "FROM t MAP a USING 'cat'",
    "SELECT system.builtin.java_method('a','b')",
    "SELECT IDENTIFIER /* c */ ('java_method')('a','b')",
    "SELECT TRANSFORM(a) USING/**/r'cat' FROM t",
    # By-path Delta / file reads (ruling 3).
    "SELECT * FROM table_changes_by_path('/data/state/accounts_delta', 0)",
    "SELECT * FROM TABLE_CHANGES_BY_PATH /* c */ ('/tmp/t', 0)",
    "SELECT * FROM `table_changes_by_path`('/tmp/t', 0)",
    "SELECT * FROM system.builtin.table_changes_by_path('/tmp/t', 0)",
    "DESCRIBE DETAIL '/data/state/accounts_delta'",
    'DESCRIBE DETAIL "/data/state/accounts_delta"',
    "desc /* c */ detail /* c */ r'/tmp/t'",
    "DESCRIBE HISTORY '/data/state/accounts_delta'",
    "DESC HISTORY '/tmp/t'",
    "DESCRIBE /* c */ HISTORY /* c */ '/tmp/t'",
    "DESCRIBE DETAIL delta.`/data/state/accounts_delta`",
    "DESCRIBE HISTORY `delta`.`/data/state/accounts_delta`",
    "DESCRIBE DETAIL delta.'/tmp/t'",
    "DESCRIBE HISTORY `/tmp/t`",
    "SELECT * FROM delta.`/data/state/accounts_delta`",
    "SELECT * FROM delta.'/tmp/t'",
    "SELECT * FROM parquet.`/tmp/file.parquet`",
    "SELECT * FROM text.`/etc/passwd`",
    "TABLE delta.`/tmp/t`",
    "DESCRIBE delta.`/tmp/t`",
])
def test_blocked_features_are_refused(sql):
    with pytest.raises(BlockedFeatureError, match=re.escape(BLOCKED_MESSAGE)):
        check_read_only(sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM a JOIN b USING (id)",
    "SELECT transform(array(1, 2), x -> x + 1)",
    "SELECT 'java_method(' AS s",
    "SELECT 'USING ''x''' AS s",
    "SELECT reflected, row_format FROM t",
    "SELECT `my reflect col` FROM t",
    'SELECT "reflect(" AS s',
    "SELECT 1 -- java_method('a', 'b')",
    "SELECT * FROM a JOIN b USING (id) WHERE r = ''",
    # Catalog-name table_changes and DESCRIBE HISTORY/DETAIL keep working (ruling 3).
    "SELECT * FROM table_changes('bronze.prices', 0)",
    "DESCRIBE HISTORY bronze.prices",
    "DESCRIBE DETAIL gold.stock_features",
    "DESCRIBE HISTORY `bronze`.`prices`",
    "DESC DETAIL `gold`.`stock_features`",
])
def test_ordinary_queries_still_pass(sql):
    assert check_read_only(sql)


def test_blocked_message_is_the_w2_sentence_and_a_read_only_error():
    assert BLOCKED_MESSAGE == "This SQL feature isn't allowed in the SQL editor. Use a notebook."
    assert issubclass(BlockedFeatureError, ReadOnlyError)


# ------------------------------------------------------------------ US stocks need their own right
@pytest.mark.parametrize("sql", [
    "SELECT * FROM us_gold.prices",
    "SELECT * FROM US_Gold.prices",
    "SELECT * FROM `us_gold`.`prices`",
    "SELECT * FROM `us_gold`/* c */./* c */`prices`",
    "SELECT * FROM us_gold /* the US */ . prices",
    "SELECT * FROM us_gold--\n.prices",
    "SELECT * FROM spark_catalog.us_gold.prices",
    "WITH a AS (SELECT * FROM us_gold.prices) SELECT 1",
    "SELECT * FROM gold.prices WHERE EXISTS (SELECT 1 FROM us_gold.prices)",
    "SELECT * FROM gold.prices g JOIN us_gold.prices u ON g.date = u.date",
    "SELECT * FROM table_changes('us_gold.prices', 0)",
    'SELECT * FROM table_changes("us_gold.prices", 0)',
    r"SELECT * FROM table_changes('\u0075s_gold.prices', 0)",
    r"SELECT * FROM table_changes('\U00000075s_gold.prices', 0)",
    r"SELECT * FROM table_changes('\165s_gold.prices', 0)",
    r"SELECT * FROM table_changes('\us_gold.prices', 0)",
    r"SELECT * FROM table_changes('\u\s_gold.prices', 0)",
    r"SELECT * FROM table_changes('\nus_gold.prices', 0)",
    "SELECT * FROM table_changes('u' 's_gold.prices', 0)",
    "SELECT * FROM table_changes('us' /* c */ \"_gold.prices\", 0)",
    "SELECT * FROM table_changes('us' r'_gold.prices', 0)",
    "SELECT * FROM table_changes(R'us_gold.prices', 0)",
    "DESCRIBE HISTORY us_gold.prices",
    "DESCRIBE DATABASE us_gold",
    "EXPLAIN SELECT * FROM us_gold.prices",
    "SHOW TABLES IN us_gold",
    "SHOW DATABASES LIKE 'us_*'",
    "SELECT 1 AS us_x",
    "SELECT 1; SELECT * FROM us_backup.bronze_prices",
])
def test_a_us_name_is_refused_without_the_right(sql):
    with pytest.raises(UsNotAllowed, match=re.escape(US_ACCESS_DENIED_MSG)):
        check_query(sql, allow_us=False)
    assert check_query(sql, allow_us=True) == check_read_only(sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM gold.prices",
    "SELECT previous_close, status_us FROM gold.prices",
    "SELECT * FROM gold.prices -- not us_gold.prices",
    "SELECT /* us_gold.prices */ 1",
    r"SELECT r'\u0075s_gold'",  # a raw string keeps its backslash
    r"SELECT '\\u0075s_gold'",
    "SELECT 'us', '_gold'",
    "SELECT * FROM table_changes('gold.prices', 0)",
    "SHOW DATABASES LIKE 'u*'",
    "SELECT * FROM gold.prices VERSION AS OF 0",
])
def test_an_indian_query_passes_without_the_right(sql):
    assert check_query(sql, allow_us=False) == check_read_only(sql)


def test_a_comment_inside_a_name_does_not_hide_it():
    with pytest.raises(UsNotAllowed):  # two words for Spark, but the first one still starts with us_
        check_query("SELECT * FROM us_/**/gold.prices", allow_us=False)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM IDENTIFIER('us' || '_gold.prices')",
    "DESCRIBE IDENTIFIER('us' || '_gold.prices')",
    "SHOW TABLES IN IDENTIFIER('us' || '_gold')",
    "DESCRIBE HISTORY IDENTIFIER('us' || '_gold.prices')",
])
@pytest.mark.parametrize("allow_us", [True, False])
def test_names_built_while_running_stay_refused_for_everyone(sql, allow_us):
    with pytest.raises(BlockedFeatureError):
        check_query(sql, allow_us=allow_us)
