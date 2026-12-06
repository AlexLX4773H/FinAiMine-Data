"""The SQL editor's read-only guard (NEW_PLAN_04 W2): only queries that read data run."""

import pytest

from jobrunner.sql_engine import READ_ONLY_MESSAGE, ReadOnlyError, check_read_only, split_statements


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
