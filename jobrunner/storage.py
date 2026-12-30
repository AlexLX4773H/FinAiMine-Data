"""
Read-only storage browser helpers for the shared Delta warehouse and notebooks folders.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Callable, List, Mapping, Optional

from workspace import catalog


class StorageError(ValueError):
    """A storage path that is malformed, outside the shared root, or missing."""


@dataclass(frozen=True)
class Breadcrumb:
    rel: str
    label: str


@dataclass(frozen=True)
class StorageEntry:
    rel: str
    name: str
    is_dir: bool
    kind: str
    size: int
    size_text: str
    modified_utc: str
    sql_name: Optional[str] = None


@dataclass(frozen=True)
class DirectoryListing:
    rel: str
    breadcrumbs: List[Breadcrumb]
    entries: List[StorageEntry]
    folder_count: int
    file_count: int
    total_bytes: int


def format_size(size: int) -> str:
    if size < 1024:
        return f"{size} B"
    if size < 1024 * 1024:
        return f"{size / 1024:.1f} KB"
    if size < 1024 * 1024 * 1024:
        return f"{size / (1024 * 1024):.2f} MB"
    return f"{size / (1024 * 1024 * 1024):.2f} GB"


def resolve_storage_path(root: Path, rel: str = "") -> Path:
    """Resolve `rel` safely inside `root`, rejecting symlinks, `..`, dotfiles, and escapes."""
    clean = (rel or "").strip("/")
    root_real = Path(root).resolve()
    if not root_real.is_dir():
        raise StorageError("Storage folder does not exist yet.")
    if not clean:
        return root_real
    if "\x00" in clean or "\\" in clean or ":" in clean:
        raise StorageError(f"invalid path: {rel!r}")
    pure = PurePosixPath(clean)
    if pure.is_absolute() or any(part in ("..", ".") or part.startswith(".") for part in pure.parts):
        raise StorageError(f"invalid path: {rel!r}")
    cur = root_real
    for part in pure.parts:
        cur = cur / part
        if cur.is_symlink():
            raise StorageError(f"invalid path: {rel!r}")
    resolved = cur.resolve()
    if resolved == root_real or not resolved.is_relative_to(root_real):
        raise StorageError(f"invalid path: {rel!r}")
    if not resolved.is_dir():
        raise StorageError(f"folder not found: {clean}")
    return resolved


def _entry_kind(path: Path) -> str:
    if path.is_dir():
        if path.name == "_delta_log":
            return "Delta log"
        if path.name == "_backup":
            return "Backup"
        return "Folder"
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        return "Parquet"
    if suffix == ".ipynb":
        return "Notebook"
    if suffix == ".json":
        return "Delta commit" if path.parent.name == "_delta_log" else "JSON"
    if suffix == ".crc":
        return "Checksum"
    return suffix.lstrip(".").upper() or "File"


def _sql_map(table_paths: Mapping[str, str]) -> dict:
    out = {}
    for key, path in table_paths.items():
        try:
            name = catalog.sql_name(key)
        except ValueError:
            continue
        out[Path(path).resolve()] = name
    return out


def list_directory(
    root: Path,
    rel: str = "",
    *,
    root_label: str = "root",
    table_paths: Optional[Mapping[str, str]] = None,
    hidden: Optional[Callable[[Path, str], bool]] = None,
) -> DirectoryListing:
    """List folders and files under `root / rel` (folders first, then files).

    `hidden` gets a path and its name below root. What it hides isn't listed or counted, and can't be opened.
    """
    target = resolve_storage_path(root, rel)
    root_real = Path(root).resolve()
    clean_rel = "" if target == root_real else target.relative_to(root_real).as_posix()
    if hidden is not None and clean_rel and hidden(target, clean_rel):
        raise StorageError(f"folder not found: {rel.strip('/')}")

    breadcrumbs = [Breadcrumb("", root_label)]
    if clean_rel:
        acc = []
        for part in clean_rel.split("/"):
            acc.append(part)
            breadcrumbs.append(Breadcrumb("/".join(acc), part))

    sql_by_path = _sql_map(table_paths or {})
    folders: List[StorageEntry] = []
    files: List[StorageEntry] = []
    total_bytes = 0

    try:
        children = sorted(target.iterdir(), key=lambda p: p.name.lower())
    except OSError:
        children = []

    for child in children:
        if child.name.startswith(".") or child.is_symlink():
            continue
        child_rel = f"{clean_rel}/{child.name}" if clean_rel else child.name
        if hidden is not None and hidden(child, child_rel):
            continue
        try:
            stat = child.stat()
        except OSError:
            continue
        modified = datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(timespec="seconds")
        is_dir = child.is_dir()
        if is_dir:
            folders.append(StorageEntry(
                rel=child_rel,
                name=child.name,
                is_dir=True,
                kind=_entry_kind(child),
                size=0,
                size_text="—",
                modified_utc=modified,
                sql_name=sql_by_path.get(child.resolve()),
            ))
        elif child.is_file():
            total_bytes += stat.st_size
            files.append(StorageEntry(
                rel=child_rel,
                name=child.name,
                is_dir=False,
                kind=_entry_kind(child),
                size=stat.st_size,
                size_text=format_size(stat.st_size),
                modified_utc=modified,
            ))

    return DirectoryListing(
        rel=clean_rel,
        breadcrumbs=breadcrumbs,
        entries=[*folders, *files],
        folder_count=len(folders),
        file_count=len(files),
        total_bytes=total_bytes,
    )
