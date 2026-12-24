"""
Runs inside the SQL editor's kernel (an IPython kernel the job app starts: jobrunner/sql_engine.py).

The app sends `run(sql, limit, group)`. The result goes back as display data of its own MIME type: a small JSON
payload of strings, so the web process never needs pyspark or pandas types.
"""

import json
import math
from typing import Any, List, Optional

from jobrunner.sql_engine import BLOCKED_MESSAGE, ReadOnlyError, check_read_only, split_statements
from workspace import notebook_helpers

RESULT_MIME = "application/vnd.finaimine.result+json"
INTEGER_TYPES = {"tinyint", "smallint", "int", "bigint"}
# Functions that reach the JVM or the file system; dropped from this session's function registry.
BLOCKED_FUNCTIONS = ("reflect", "java_method", "try_reflect", "xpath", "xpath_boolean", "xpath_double", "xpath_float",
                     "xpath_int", "xpath_long", "xpath_number", "xpath_short", "xpath_string", "call_function",
                     "table_changes_by_path")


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


def run_payload(sql: str, limit: int, group: str) -> dict:
    """Run each statement in order; the result is the last one that returns rows."""
    spark = notebook_helpers.session()  # registers any table created since the last query
    harden_session(spark)
    spark.sparkContext.setJobGroup(group, "FinAiMine SQL", True)
    last = None
    for statement in split_statements(sql):
        try:
            check_read_only(statement)
        except ReadOnlyError:
            raise PermissionError(BLOCKED_MESSAGE) from None
        frame = spark.sql(statement)
        check_plan(frame)
        if frame.columns:
            last = frame
    if last is None:
        return {"columns": [], "types": [], "rows": [], "truncated": False}
    types = [f.dataType.simpleString() for f in last.schema.fields]
    return to_payload(last.limit(limit + 1).toPandas(), types, limit)


def run(sql: str, limit: int, group: str) -> None:
    """The cell the app sends. On Cancel (an interrupt) the query's Spark jobs are cancelled too."""
    from IPython import display as ipy_display

    try:
        payload = run_payload(sql, limit, group)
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
