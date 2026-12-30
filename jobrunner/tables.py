"""Delta table freshness and previews, read with deltalake only (no Spark in the web process)."""

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Mapping, Optional, Union

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable

from workspace import catalog


@dataclass
class TableInfo:
    name: str
    path: str
    exists: bool
    version: Optional[int] = None
    last_commit_utc: Optional[str] = None
    last_operation: Optional[str] = None
    row_count: Optional[int] = None
    size_mb: Optional[float] = None
    layer: str = ""
    sql_name: str = ""

    def __post_init__(self) -> None:
        if not self.layer:
            try:
                self.layer, self.sql_name = catalog.layer_of(self.name), catalog.sql_name(self.name)
            except ValueError:
                pass


@dataclass
class LayerGroup:
    name: str
    tables: List[TableInfo]
    newest_commit_utc: Optional[str]
    size_mb: Optional[float] = None  # None when no table in the layer has a known size


def fmt_size(size_mb: Optional[float]) -> str:
    """A size in MB as text: KB under 1 MB, GB from 1,024 MB up. An unknown size is a dash, never 0."""
    if size_mb is None:
        return "—"
    if size_mb >= 1024:
        return f"{size_mb / 1024:,.2f} GB"
    if 0 < size_mb < 1:
        return f"{max(1, round(size_mb * 1024)):,} KB"
    return f"{size_mb:,.2f} MB"


def total_size_mb(infos: List[TableInfo]) -> Optional[float]:
    sizes = [t.size_mb for t in infos if t.size_mb is not None]
    return sum(sizes) if sizes else None


def tables_by_layer(infos: List[TableInfo]) -> List[LayerGroup]:
    """bronze, silver, gold (and backup when present), each with its tables in the given order."""
    layers = list(catalog.LAYERS)
    if any(t.layer == catalog.BACKUP_LAYER for t in infos):
        layers.append(catalog.BACKUP_LAYER)
    groups = []
    if any(t.layer == "operations" for t in infos):
        layers.append("operations")
    layers.extend(dict.fromkeys(t.layer for t in infos if t.layer.startswith("us_")))
    for layer in layers:
        tables = [t for t in infos if t.layer == layer]
        stamps = [t.last_commit_utc for t in tables if t.last_commit_utc]
        groups.append(LayerGroup(layer, tables, max(stamps) if stamps else None, total_size_mb(tables)))
    return groups


def _info(name: str, path: str) -> TableInfo:
    if not (Path(path) / "_delta_log").is_dir():
        return TableInfo(name, path, exists=False)
    try:
        dt = DeltaTable(path)
        actions = pa.table(dt.get_add_actions(flatten=True))
        rows = sum(v or 0 for v in actions.column("num_records").to_pylist())
        size = sum(v or 0 for v in actions.column("size_bytes").to_pylist())
        last = next(iter(dt.history(1)), {})  # deltalake 1.7: history() is a generator
        stamp = last.get("timestamp")
        committed = (datetime.fromtimestamp(stamp / 1000, tz=timezone.utc).isoformat(timespec="seconds")
                     if stamp else None)
        return TableInfo(name, path, exists=True, version=dt.version(), last_commit_utc=committed,
                         last_operation=last.get("operation"), row_count=int(rows),
                         size_mb=round(size / 1_048_576, 4))
    except Exception:
        return TableInfo(name, path, exists=False)


def table_infos(table_paths: Mapping[str, str]) -> List[TableInfo]:
    """One TableInfo per table, in the given order. Never raises."""
    return [_info(name, path) for name, path in table_paths.items()]


def preview(path: str, limit: int = 50) -> pd.DataFrame:
    return DeltaTable(path).to_pandas().head(limit)


# --------------------------------------------------------------------------- schema, history, CREATE

@dataclass
class Column:
    name: str
    type: str
    nullable: bool
    partition: bool


@dataclass
class HistoryEntry:
    version: int
    timestamp_utc: str
    operation: str
    parameters: str


_SPARK_TYPES = {
    "string": "STRING", "long": "BIGINT", "integer": "INT", "short": "SMALLINT", "byte": "TINYINT",
    "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP",
    "timestamp_ntz": "TIMESTAMP_NTZ", "binary": "BINARY",
}
_PLAIN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def spark_type(delta_type: Union[str, dict]) -> str:
    """A Delta schema type (string or nested dict, as in the Delta log) as Spark SQL DDL."""
    if isinstance(delta_type, dict):
        kind = delta_type.get("type")
        if kind == "array":
            return f"ARRAY<{spark_type(delta_type['elementType'])}>"
        if kind == "map":
            return f"MAP<{spark_type(delta_type['keyType'])}, {spark_type(delta_type['valueType'])}>"
        if kind == "struct":
            fields = ", ".join(f"{_column_name(f['name'])}: {spark_type(f['type'])}" for f in delta_type["fields"])
            return f"STRUCT<{fields}>"
        return str(kind).upper()
    text = str(delta_type)
    if text.startswith("decimal"):
        return text.upper().replace(" ", "")
    return _SPARK_TYPES.get(text, text.upper())


def _column_name(name: str) -> str:
    return name if _PLAIN_NAME.match(name) else "`" + name.replace("`", "``") + "`"


def _sql_string(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _delta(path: str):
    return DeltaTable(path)


def table_schema(path: str) -> List[Column]:
    dt = _delta(path)
    partitions = set(dt.metadata().partition_columns)
    fields = json.loads(dt.schema().to_json())["fields"]
    return [Column(f["name"], spark_type(f["type"]), bool(f.get("nullable", True)), f["name"] in partitions)
            for f in fields]


def table_history(path: str, limit: int = 20) -> List[HistoryEntry]:
    """Newest first."""
    entries = []
    for item in _delta(path).history(limit):
        stamp = item.get("timestamp")
        when = datetime.fromtimestamp(stamp / 1000, tz=timezone.utc).isoformat(timespec="seconds") if stamp else ""
        params = item.get("operationParameters") or {}
        text = ", ".join(f"{k}={v}" for k, v in params.items())
        entries.append(HistoryEntry(int(item.get("version", -1)), when, str(item.get("operation", "")), text))
    return sorted(entries, key=lambda e: e.version, reverse=True)


def create_statement(key: str, path: str) -> str:
    """CREATE TABLE IF NOT EXISTS <layer>.<name> (...) USING DELTA ... for a TABLE_PATHS entry."""
    dt = _delta(path)
    meta = dt.metadata()
    columns = table_schema(path)
    lines = [f"CREATE TABLE IF NOT EXISTS {catalog.sql_name(key)} ("]
    for i, col in enumerate(columns):
        not_null = "" if col.nullable else " NOT NULL"
        comma = "," if i < len(columns) - 1 else ""
        lines.append(f"  {_column_name(col.name)} {col.type}{not_null}{comma}")
    lines += [")", "USING DELTA"]
    if meta.partition_columns:
        lines.append(f"PARTITIONED BY ({', '.join(_column_name(c) for c in meta.partition_columns)})")
    lines.append(f"LOCATION {_sql_string(path)}")
    if meta.description:
        lines.append(f"COMMENT {_sql_string(meta.description)}")
    if meta.configuration:
        props = [f"  {_sql_string(k)} = {_sql_string(v)}" for k, v in sorted(meta.configuration.items())]
        lines += ["TBLPROPERTIES (", ",\n".join(props), ")"]
    return "\n".join(lines) + ";"
