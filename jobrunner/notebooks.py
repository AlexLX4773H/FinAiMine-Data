"""
The shared notebook folder: every notebook path that comes from a form, a URL or a pipeline step is
resolved here, and only paths that stay inside the folder are accepted. Also the folder tree, new
notebooks and folders, copies, and seeding the example notebook into an empty folder.
"""

import io
import re
import shutil
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Dict, List, Optional, Tuple

import nbformat

EXAMPLE_NOTEBOOK = Path(__file__).resolve().parents[1] / "workspace" / "examples" / "Getting started.ipynb"
_NAME_RE = re.compile(r"^[\w][\w .()\-]{0,80}$")
MAX_NOTEBOOK_BYTES = 25 * 1024 * 1024
MAX_ZIP_FILES = 200
MAX_ZIP_TOTAL_BYTES = 50 * 1024 * 1024


@dataclass
class NotebookEntry:
    rel: str
    name: str
    modified_utc: str
    size: int


@dataclass
class Folder:
    rel: str  # "" for the notebook folder itself
    name: str
    folders: List["Folder"] = field(default_factory=list)
    notebooks: List[NotebookEntry] = field(default_factory=list)


class NotebookPathError(ValueError):
    """A notebook path that is malformed, outside the notebook folder, or (when it must exist) missing."""


def resolve_notebook(root: Path, rel: str, must_exist: bool = True) -> Path:
    """
    The real path of `rel` (forward slashes, relative to root). It must end in .ipynb, have no "..",
    drive, hidden or absolute part, and its resolved path (symlinks followed) must stay inside root.
    """
    return notebook_below(Path(root).resolve(), rel, must_exist)


def notebook_below(root_real: Path, rel: str, must_exist: bool = True) -> Path:
    """resolve_notebook for a root that is already resolved: faster for many notebooks."""
    rel = rel or ""
    if not rel or "\x00" in rel or "\\" in rel or ":" in rel:
        raise NotebookPathError(f"invalid notebook path: {rel!r}")
    pure = PurePosixPath(rel)
    if pure.is_absolute() or any(part in ("..", ".") or part.startswith(".") for part in pure.parts):
        raise NotebookPathError(f"invalid notebook path: {rel!r}")
    if pure.suffix != ".ipynb":
        raise NotebookPathError(f"not a notebook (.ipynb): {rel!r}")
    path = root_real.joinpath(*pure.parts).resolve()
    if path == root_real or not path.is_relative_to(root_real):
        raise NotebookPathError(f"invalid notebook path: {rel!r}")
    if must_exist and not path.is_file():
        raise NotebookPathError(f"notebook not found: {rel}")
    return path


def resolve_folder(root: Path, rel: str, must_exist: bool = True) -> Path:
    """Like resolve_notebook, for a folder ("" is the notebook folder itself)."""
    rel = (rel or "").strip("/")
    root_real = Path(root).resolve()
    if not rel:
        path = root_real
    else:
        if "\x00" in rel or "\\" in rel or ":" in rel:
            raise NotebookPathError(f"invalid folder: {rel!r}")
        pure = PurePosixPath(rel)
        if pure.is_absolute() or any(part in ("..", ".") or part.startswith(".") for part in pure.parts):
            raise NotebookPathError(f"invalid folder: {rel!r}")
        path = root_real.joinpath(*pure.parts).resolve()
        if path == root_real or not path.is_relative_to(root_real):
            raise NotebookPathError(f"invalid folder: {rel!r}")
    if must_exist and not path.is_dir():
        raise NotebookPathError(f"folder not found: {rel or '/'}")
    return path


def _rel(root: Path, path: Path) -> str:
    return path.relative_to(Path(root).resolve()).as_posix()


def _valid_name(name: str, what: str) -> str:
    name = (name or "").strip()
    if not _NAME_RE.match(name):
        raise ValueError(f"invalid {what} name: use letters, digits, spaces and . ( ) - _ (up to 81 characters)")
    return name


def list_notebooks(root: Path) -> List[str]:
    """Every notebook under root, as sorted relative paths; hidden folders (checkpoints) are left out."""
    root = Path(root)
    if not root.is_dir():
        return []
    found = []
    for path in root.rglob("*.ipynb"):
        rel = path.relative_to(root)
        if not path.is_file() or any(part.startswith(".") for part in rel.parts):
            continue
        found.append(rel.as_posix())
    return sorted(found, key=str.lower)


def _visible(path: Path) -> bool:
    # Symlinks are left out: one pointing up the tree would make the walk endless.
    return not path.name.startswith(".") and not path.is_symlink()


def tree(root: Path) -> Folder:
    """The notebook folder as nested folders; hidden folders (checkpoints) are left out."""
    root = Path(root)

    def walk(directory: Path, rel: str) -> Folder:
        folder = Folder(rel=rel, name=directory.name if rel else "")
        try:
            children = sorted(directory.iterdir(), key=lambda p: p.name.lower())
        except OSError:
            return folder
        for child in children:
            if not _visible(child):
                continue
            child_rel = f"{rel}/{child.name}" if rel else child.name
            if child.is_dir():
                folder.folders.append(walk(child, child_rel))
            elif child.suffix == ".ipynb" and child.is_file():
                stat = child.stat()
                folder.notebooks.append(NotebookEntry(
                    rel=child_rel, name=child.name, size=stat.st_size,
                    modified_utc=datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(timespec="seconds")))
        return folder

    return walk(root, "") if root.is_dir() else Folder(rel="", name="")


def folder_names(top: Folder) -> List[str]:
    """"" and every folder below it, in tree order."""
    out: List[str] = []

    def walk(folder: Folder) -> None:
        out.append(folder.rel)
        for child in folder.folders:
            walk(child)

    walk(top)
    return out


def new_notebook_json(title: str) -> Dict[str, Any]:
    """An empty notebook (nbformat 4, Python 3 kernel) that shows how to use `spark` and %%sql."""
    nb = nbformat.v4.new_notebook()
    nb.metadata = {"kernelspec": {"name": "python3", "display_name": "Python 3 (ipykernel)", "language": "python"},
                   "language_info": {"name": "python"}}
    nb.cells = [
        nbformat.v4.new_markdown_cell(f"# {title}"),
        nbformat.v4.new_code_cell("# `spark` starts on first use; bronze.*, silver.* and gold.* are registered tables.\n"
                                  "spark.table(\"gold.stock_features\").limit(5).toPandas()"),
        nbformat.v4.new_code_cell("%%sql\nSHOW TABLES IN gold"),
    ]
    return nb


def _write_new(path: Path, nb: Dict[str, Any]) -> None:
    """Write a notebook to a file that must not exist yet."""
    text = nbformat.writes(nbformat.from_dict(nb))
    with open(path, "x", encoding="utf-8") as f:
        f.write(text)


def create_notebook(root: Path, folder_rel: str, name: str) -> str:
    """A new notebook named `name` (".ipynb" optional) in an existing folder. Returns its relative path."""
    name = (name or "").strip()
    if name.lower().endswith(".ipynb"):
        name = name[: -len(".ipynb")]
    name = _valid_name(name, "notebook")
    folder = resolve_folder(root, folder_rel)
    path = folder / f"{name}.ipynb"
    if path.exists():
        raise ValueError(f"{name}.ipynb already exists")
    try:
        _write_new(path, new_notebook_json(name))
    except FileExistsError:
        raise ValueError(f"{name}.ipynb already exists") from None
    return _rel(root, path)


def create_folder(root: Path, parent_rel: str, name: str) -> str:
    parent = resolve_folder(root, parent_rel)
    path = parent / _valid_name(name, "folder")
    try:
        path.mkdir()
    except FileExistsError:
        raise ValueError(f"{path.name} already exists") from None
    return _rel(root, path)


def copy_into(root: Path, folder_rel: str, filename: str, nb: Dict[str, Any]) -> str:
    """Save nb as folder/filename (the folder is created); name-2, name-3 … when the name is taken."""
    stem = filename[: -len(".ipynb")] if filename.endswith(".ipynb") else filename
    stem = _valid_name(stem, "notebook")
    folder = resolve_folder(root, folder_rel, must_exist=False)
    folder.mkdir(parents=True, exist_ok=True)
    for number in range(1, 1000):
        path = folder / (f"{stem}.ipynb" if number == 1 else f"{stem}-{number}.ipynb")
        try:
            _write_new(path, nb)
        except FileExistsError:
            continue
        return _rel(root, path)
    raise ValueError(f"too many copies of {stem}.ipynb")


def seed(root: Path, example: Path) -> bool:
    """Copy the example notebook into the folder if it exists and holds no notebook yet."""
    root = Path(root)
    if not root.is_dir() or list_notebooks(root) or not Path(example).is_file():
        return False
    shutil.copyfile(example, root / Path(example).name)
    return True


def _clean_notebook_stem(filename: str) -> str:
    base = PurePosixPath((filename or "").replace("\\", "/")).name.strip()
    if not base.lower().endswith(".ipynb"):
        raise ValueError(f"not a notebook (.ipynb): {filename!r}")
    return _valid_name(base[: -len(".ipynb")], "notebook")


def validate_notebook_bytes(data: bytes, filename: str) -> Dict[str, Any]:
    """Validate uploaded .ipynb bytes (size limit, UTF-8, nbformat v4 schema) and return notebook dict."""
    if len(data) > MAX_NOTEBOOK_BYTES:
        raise ValueError(f"{filename} exceeds the {MAX_NOTEBOOK_BYTES // (1024 * 1024)} MB limit")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError(f"{filename} must be UTF-8 encoded") from None
    try:
        nb = nbformat.reads(text, as_version=4)
        nbformat.validate(nb)
    except Exception as e:
        raise ValueError(f"{filename} is not a valid Jupyter notebook: {e}") from None
    return nb


def save_imported_notebook(
    root: Path,
    folder_rel: str,
    filename: str,
    nb: Dict[str, Any],
    *,
    overwrite: bool = False,
) -> str:
    """Save a validated notebook dict into folder_rel, auto-renaming unless overwrite=True."""
    stem = _clean_notebook_stem(filename)
    if not overwrite:
        return copy_into(root, folder_rel, f"{stem}.ipynb", nb)
    folder = resolve_folder(root, folder_rel, must_exist=False)
    folder.mkdir(parents=True, exist_ok=True)
    clean_folder = "" if folder.resolve() == Path(root).resolve() else _rel(root, folder)
    rel = f"{clean_folder}/{stem}.ipynb" if clean_folder else f"{stem}.ipynb"
    path = resolve_notebook(root, rel, must_exist=False)
    text = nbformat.writes(nbformat.from_dict(nb))
    path.write_text(text, encoding="utf-8")
    return rel


def export_zip_bytes(root: Path, folder_rel: str = "", keep: Optional[Callable[[Path], bool]] = None) -> bytes:
    """Create an in-memory .zip containing every visible .ipynb under folder_rel that `keep` (if given) accepts."""
    folder = resolve_folder(root, folder_rel)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for rel in list_notebooks(folder):
            src = (folder / rel).resolve()
            if src.is_symlink() or not src.is_relative_to(folder):
                continue
            if keep is not None and not keep(src):
                continue
            zf.write(src, arcname=rel)
    return buf.getvalue()


def import_zip_bytes(
    root: Path,
    folder_rel: str,
    data: bytes,
    *,
    overwrite: bool = False,
) -> List[str]:
    """Validate and import .ipynb entries from a .zip archive into folder_rel."""
    if len(data) > MAX_ZIP_TOTAL_BYTES:
        raise ValueError(f"zip archive exceeds the {MAX_ZIP_TOTAL_BYTES // (1024 * 1024)} MB limit")
    base_folder = (folder_rel or "").strip("/")
    if base_folder:
        resolve_folder(root, base_folder, must_exist=False)

    staged: List[Tuple[str, str, Dict[str, Any]]] = []
    total_bytes = 0
    try:
        with zipfile.ZipFile(io.BytesIO(data), "r") as zf:
            for info in zf.infolist():
                if info.is_dir():
                    continue
                member = info.filename.replace("\\", "/")
                if not member or "\x00" in member or ":" in member or member.startswith("/"):
                    raise ValueError(f"invalid zip entry path: {info.filename!r}")
                pure = PurePosixPath(member)
                if any(part in ("..", ".") for part in pure.parts):
                    raise ValueError(f"invalid zip entry path: {info.filename!r}")
                if pure.parts[0] == "__MACOSX" or any(part.startswith(".") for part in pure.parts):
                    continue
                if pure.suffix.lower() != ".ipynb":
                    continue
                if len(staged) >= MAX_ZIP_FILES:
                    raise ValueError(f"zip archive has more than {MAX_ZIP_FILES} notebooks")
                raw = zf.read(info)
                total_bytes += len(raw)
                if total_bytes > MAX_ZIP_TOTAL_BYTES:
                    raise ValueError(f"uncompressed zip contents exceed {MAX_ZIP_TOTAL_BYTES // (1024 * 1024)} MB")
                sub_parts = [_valid_name(part, "folder") for part in pure.parts[:-1]]
                target_folder = "/".join(([base_folder] if base_folder else []) + sub_parts)
                nb = validate_notebook_bytes(raw, pure.name)
                staged.append((target_folder, pure.name, nb))
    except zipfile.BadZipFile:
        raise ValueError("invalid zip archive") from None

    if not staged:
        raise ValueError("zip archive contains no .ipynb notebooks")

    return [
        save_imported_notebook(root, target_folder, filename, nb, overwrite=overwrite)
        for target_folder, filename, nb in staged
    ]
