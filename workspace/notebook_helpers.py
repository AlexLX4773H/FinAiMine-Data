"""
What every FinAiMine notebook gets, in JupyterLab and in notebook runs (papermill):

- `spark`: the Spark session, started the first time a cell uses it (not when the kernel starts), with
  bronze.*, silver.* and gold.* registered as tables.
- `%%sql [limit]`: runs the cell as Spark SQL and shows up to `limit` rows (1000 by default) as a table.

docker/ipython_startup.py loads this into every IPython kernel in the image.
"""

from typing import Any, Optional

from workspace.catalog import register_tables

DEFAULT_SQL_ROWS = 1000

_SESSION: Optional[Any] = None


def _start():
    """Start Spark. Which Spark (local or the cluster) depends on FINAIMINE_SPARK_ROLE in the environment."""
    from config.spark_config import get_spark

    return get_spark(required=True)


def session():
    """The notebook's Spark session, with every table that exists right now registered."""
    global _SESSION
    if _SESSION is None:
        _SESSION = _start()
    register_tables(_SESSION)
    return _SESSION


class LazySpark:
    """Stands in for the Spark session until a cell first uses it."""

    def __getattr__(self, name):
        # IPython's display and completion probe for these; answering must not start a JVM.
        if name.startswith(("__", "_repr_", "_ipython")):
            raise AttributeError(name)
        return getattr(session(), name)

    def __repr__(self) -> str:
        if _SESSION is None:
            return "<Spark: starts when a cell first uses `spark`>"
        return repr(_SESSION)


def sql_magic(line: str, cell: str):
    """%%sql [limit] — the cell's query as a pandas table (shown by Jupyter)."""
    limit = int(line) if line.strip() else DEFAULT_SQL_ROWS
    return session().sql(cell).limit(limit).toPandas()


def load_ipython_extension(ip) -> None:
    ip.push({"spark": LazySpark()})
    ip.register_magic_function(sql_magic, magic_kind="cell", magic_name="sql")
