"""Delta table freshness and previews, read with deltalake only (no Spark in the web process)."""

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Mapping, Optional

import pandas as pd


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


def _info(name: str, path: str) -> TableInfo:
    if not (Path(path) / "_delta_log").is_dir():
        return TableInfo(name, path, exists=False)
    try:
        import pyarrow as pa
        from deltalake import DeltaTable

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
                         size_mb=round(size / 1_048_576, 2))
    except Exception:
        return TableInfo(name, path, exists=False)


def table_infos(table_paths: Mapping[str, str]) -> List[TableInfo]:
    """One TableInfo per table, in the given order. Never raises."""
    return [_info(name, path) for name, path in table_paths.items()]


def preview(path: str, limit: int = 50) -> pd.DataFrame:
    from deltalake import DeltaTable

    return DeltaTable(path).to_pandas().head(limit)
