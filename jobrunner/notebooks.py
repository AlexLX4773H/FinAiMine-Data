"""
The shared notebook folder: every notebook path that comes from a form, a URL or a pipeline step is
resolved here, and only paths that stay inside the folder are accepted. Also the folder tree, new
notebooks and folders, copies, and seeding the example notebook into an empty folder.
"""

import re
import shutil
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List

EXAMPLE_NOTEBOOK = Path(__file__).resolve().parents[1] / "workspace" / "examples" / "Getting started.ipynb"
_NAME_RE = re.compile(r"^[\w][\w .()\-]{0,80}$")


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
    rel = rel or ""
    if not rel or "\x00" in rel or "\\" in rel or ":" in rel:
        raise NotebookPathError(f"invalid notebook path: {rel!r}")
    pure = PurePosixPath(rel)
    if pure.is_absolute() or any(part in ("..", ".") or part.startswith(".") for part in pure.parts):
        raise NotebookPathError(f"invalid notebook path: {rel!r}")
    if pure.suffix != ".ipynb":
        raise NotebookPathError(f"not a notebook (.ipynb): {rel!r}")
    root_real = Path(root).resolve()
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


def all_folders(root: Path) -> List[str]:
    """"" and every visible folder below it, in tree order."""
    out: List[str] = []

    def walk(folder: Folder) -> None:
        out.append(folder.rel)
        for child in folder.folders:
            walk(child)

    walk(tree(root))
    return out


def new_notebook_json(title: str) -> Dict[str, Any]:
    """An empty notebook (nbformat 4, Python 3 kernel) that shows how to use `spark` and %%sql."""
    import nbformat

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
    import nbformat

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
