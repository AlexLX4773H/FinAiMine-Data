"""
The shared notebook folder: every notebook path that comes from a form, a URL or a pipeline step is
resolved here, and only paths that stay inside the folder are accepted.
"""

from pathlib import Path, PurePosixPath
from typing import List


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
