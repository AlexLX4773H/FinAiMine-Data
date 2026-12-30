"""
Runs inside the SQL editor's kernel (an IPython kernel the job app starts: jobrunner/sql_engine.py).

The app sends `run(sql, limit, group, allow_us)`. The result goes back as display data of its own MIME type: a small JSON
payload of strings, so the web process never needs pyspark or pandas types.
"""

import json
import math
import os
from collections.abc import Callable, Iterator
from typing import Any, List, Optional
from urllib.parse import unquote, urlparse

from config.markets import IN
from jobrunner.sql_engine import (BLOCKED_MESSAGE, QUERY_KEYWORDS, ReadOnlyError, UsNotAllowed, check_query,
                                  split_statements)
from jobrunner.users import US_ACCESS_DENIED_MSG
from workspace import catalog, notebook_helpers

RESULT_MIME = "application/vnd.finaimine.result+json"
INTEGER_TYPES = {"tinyint", "smallint", "int", "bigint"}
# Functions that reach the JVM or the file system; dropped from this session's function registry.
BLOCKED_FUNCTIONS = ("reflect", "java_method", "try_reflect", "xpath", "xpath_boolean", "xpath_double", "xpath_float",
                     "xpath_int", "xpath_long", "xpath_number", "xpath_short", "xpath_string", "call_function",
                     "table_changes_by_path")
# Ends of an analysed plan that hold no stored table. Any other end counts as a table that can't be placed.
_NO_TABLE = {"OneRowRelation", "LocalRelation", "Range", "CTERelationRef", "ResolvedNamespace", "ResolvedIdentifier",
             "ResolvedNonPersistentFunc", "ResolvedPersistentFunc", "DescribeFunctionCommand", "DescribeDatabaseCommand",
             "UnresolvedNamespace"}


def _is_missing(value: Any) -> bool:
    import pandas as pd

    if value is None or value is pd.NaT or value is pd.NA:
        return True
    if isinstance(value, float):
        return math.isnan(value)
    try:
        import numpy as np

        if isinstance(value, np.floating):
            return bool(np.isnan(value))
        if isinstance(value, (np.datetime64, np.timedelta64)):
            return bool(np.isnat(value))
    except ImportError:  # pragma: no cover - numpy comes with pandas
        pass
    return False


def _plain(value: Any) -> Any:
    """Nested Spark values (Row, dict, list, numpy arrays) as plain JSON-able Python."""
    if hasattr(value, "asDict"):  # pyspark Row
        return {str(k): _plain(v) for k, v in value.asDict().items()}
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)) or type(value).__name__ == "ndarray":
        return [_plain(v) for v in value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if _is_missing(value):
        return None
    if hasattr(value, "item") and type(value).__module__ == "numpy":
        return value.item()
    return value


def _cell(value: Any, spark_type: str) -> Optional[str]:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, (dict, list, tuple)) or hasattr(value, "asDict") or type(value).__name__ == "ndarray":
        return json.dumps(_plain(value), default=str)
    if _is_missing(value):
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if spark_type in INTEGER_TYPES and isinstance(value, float) and value.is_integer():
        return str(int(value))  # pandas turns an integer column with nulls into floats
    return str(value)


def to_payload(pdf, types: List[str], limit: int) -> dict:
    """The first `limit` rows of a pandas frame as strings (None for null); truncated if there were more."""
    columns = [str(c) for c in pdf.columns]
    kinds = list(types) + [""] * (len(columns) - len(types))
    rows = [[_cell(v, kinds[i]) for i, v in enumerate(row)]
            for row in pdf.head(limit).itertuples(index=False, name=None)]
    return {"columns": columns, "types": list(types), "rows": rows, "truncated": len(pdf) > limit}


def harden_session(spark) -> None:
    """No `format.`path`` queries and no reflection in this session; safe to call again."""
    spark.conf.set("spark.sql.runSQLOnFiles", "false")
    registry = spark._jsparkSession.sessionState().functionRegistry()
    identifier = spark._jvm.org.apache.spark.sql.catalyst.FunctionIdentifier
    for name in BLOCKED_FUNCTIONS:
        registry.dropFunction(identifier(name))


def check_plan(frame) -> None:
    """Refuse a query whose analysed plan runs a script (TRANSFORM ... USING), however it was spelled."""
    if "ScriptTransformation" in frame._jdf.queryExecution().analyzed().treeString():
        raise PermissionError(BLOCKED_MESSAGE)


# ------------------------------------------------------------------ whose tables does a query read?
def _folder(location: str) -> str:
    """A storage location (file:/data/…, a path) as the real folder it is."""
    return os.path.realpath(unquote(urlparse(location).path) if location.startswith("file:") else location)


def indian_folders() -> set[str]:
    return {_folder(str(path)) for key, path in catalog.workspace_paths().items() if catalog.market_of(key) == IN}


def analysed(spark, statement: str) -> Any:
    """The statement's analysed plan. Nothing runs, also not a SHOW or DESCRIBE, which spark.sql() runs at once."""
    state = spark._jsparkSession.sessionState()
    return _analysed_plan(spark, state.sqlParser().parsePlan(statement))


def _analysed_plan(spark, plan: Any) -> Any:
    skip = getattr(spark._jvm.org.apache.spark.sql.execution, "CommandExecutionMode").SKIP()
    return spark._jsparkSession.sessionState().executePlan(plan, skip).analyzed()


def _items(seq: Any) -> List[Any]:
    return [seq.apply(i) for i in range(seq.size())]


def stored_tables(plan: Any, analyse: Callable[[Any], Any]) -> Iterator[Optional[str]]:
    """The folder of every table in an analysed plan, also in subqueries, CTEs and the query of an EXPLAIN.

    None stands for something that may read a table but can't be placed.
    """
    waiting = [plan]
    while waiting:
        node = waiting.pop()
        kind = node.getClass().getSimpleName().rstrip("$")
        inside = [*_items(node.children()), *_items(node.subqueries())]
        waiting.extend(inside)
        if kind == "LogicalRelation":
            table = node.catalogTable()
            yield _folder(table.get().location().toString()) if table.isDefined() else None
        elif kind == "ResolvedTable":
            yield _folder(node.table().path().toString())
        elif kind == "DescribeDeltaHistoryCommand":
            yield _folder(node.table().path().toString())
        elif kind == "ExplainCommand":
            waiting.append(analyse(node.logicalPlan()))
        elif kind == "DescribeQueryCommand":
            waiting.append(analyse(node.plan()))
        elif not inside and kind not in _NO_TABLE and not kind.startswith("Show"):
            yield None


def check_tables(spark, plan: Any, allow_us: bool) -> bool:
    """Does an analysed plan read a table that isn't a known Indian one? PermissionError if the account may not."""
    known = indian_folders()
    uses_us = any(folder is None or folder not in known
                  for folder in stored_tables(plan, lambda inner: _analysed_plan(spark, inner)))
    if uses_us and not allow_us:
        raise PermissionError(US_ACCESS_DENIED_MSG)
    return uses_us


def check_statement(spark, statement: str, allow_us: bool) -> bool:
    """check_tables for a statement that hasn't run yet."""
    if not allow_us:
        return check_tables(spark, analysed(spark, statement), allow_us)
    try:
        return check_tables(spark, analysed(spark, statement), allow_us)
    except Exception:  # nothing is refused here: a wrong statement fails by itself, any other counts as the US
        return True


def _is_query(statement: str) -> bool:
    return statement.lstrip("( \t\r\n").split(None, 1)[0].upper().startswith(tuple(QUERY_KEYWORDS))


def _names_us(cells: Any) -> bool:
    return any(isinstance(cell, str) and catalog.US_NAME.search(cell) for cell in cells)


def _payload(frame: Any, limit: int, is_query: bool, allow_us: bool) -> dict:
    """The rows of the last statement. Those of SHOW and the like name tables, so they are checked themselves."""
    if frame is None:
        return {"columns": [], "types": [], "rows": [], "truncated": False, "uses_us": False}
    types = [f.dataType.simpleString() for f in frame.schema.fields]
    if is_query:
        return {**to_payload(frame.limit(limit + 1).toPandas(), types, limit), "uses_us": False}
    pdf = frame.toPandas()
    names_us = [_names_us(row) for row in pdf.itertuples(index=False, name=None)]
    if not allow_us:
        pdf = pdf.iloc[[row for row, named in enumerate(names_us) if not named]]
    return {**to_payload(pdf, types, limit), "uses_us": allow_us and any(names_us)}


def run_payload(sql: str, limit: int, group: str, allow_us: bool) -> dict:
    """Run each statement in order; the result is the last one that returns rows. `uses_us`: any named or read the US."""
    spark = notebook_helpers.session()  # registers any table created since the last query
    harden_session(spark)
    spark.conf.set("spark.sql.variable.substitute", "true" if allow_us else "false")  # ${…} could name a US table
    spark.sparkContext.setJobGroup(group, "FinAiMine SQL", True)
    last, last_is_query, uses_us = None, True, False
    for statement in split_statements(sql):
        try:
            check_query(statement, allow_us)
        except ReadOnlyError:
            raise PermissionError(BLOCKED_MESSAGE) from None
        except UsNotAllowed:
            raise PermissionError(US_ACCESS_DENIED_MSG) from None
        uses_us = check_statement(spark, statement, allow_us) or uses_us
        frame = spark.sql(statement)
        check_plan(frame)
        if frame.columns:
            last, last_is_query = frame, _is_query(statement)
    payload = _payload(last, limit, last_is_query, allow_us)
    return {**payload, "uses_us": payload["uses_us"] or uses_us}


def run(sql: str, limit: int, group: str, allow_us: bool) -> None:
    """The cell the app sends. On Cancel (an interrupt) the query's Spark jobs are cancelled too."""
    from IPython import display as ipy_display

    try:
        payload = run_payload(sql, limit, group, allow_us)
    except KeyboardInterrupt:
        try:
            notebook_helpers.session().sparkContext.cancelJobGroup(group)
        except Exception:
            pass
        raise
    ipy_display.display({RESULT_MIME: payload}, raw=True)


def warm_up() -> None:
    """Start Spark now, so the first query doesn't pay for it."""
    spark = notebook_helpers.session()
    harden_session(spark)
    spark.sql("SELECT 1").collect()
