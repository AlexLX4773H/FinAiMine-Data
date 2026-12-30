"""
Jobs readable as notebooks (NEW_PLAN_04 W1): a job's .py file shown as notebook cells, generated each time
from the code (so it always matches what runs). Jobs keep running the .py file; "Copy to workspace" saves an
editable .ipynb in the shared notebook folder.
"""

import ast
import textwrap
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import List, Optional, Tuple

import nbformat

from jobrunner.jobs import JobSpec

Cell = Tuple[str, str]  # ("markdown" | "code", text)
_STANDALONE = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


@dataclass(frozen=True)
class JobNotebook:
    convertible: bool
    source: Optional[Path]
    reason: str  # "" when convertible


def source_path(spec: JobSpec, repo_dir: Path) -> Optional[Path]:
    """`python -m a.b` → repo/a/b.py; `python x.py …` → repo/x.py; anything else → None."""
    argv = list(spec.argv)
    if len(argv) >= 3 and argv[0] == "python" and argv[1] == "-m":
        rel = Path(*argv[2].split(".")).with_suffix(".py")
    elif len(argv) >= 2 and argv[0] == "python" and argv[1].endswith(".py"):
        rel = Path(argv[1])
    else:
        return None
    if rel.is_absolute() or ".." in rel.parts:
        return None
    return Path(repo_dir) / rel


def _is_main_block(node: ast.stmt) -> bool:
    if not isinstance(node, ast.If) or node.orelse or not isinstance(node.test, ast.Compare):
        return False
    test = node.test
    if len(test.ops) != 1 or not isinstance(test.ops[0], ast.Eq):
        return False
    sides = [test.left, test.comparators[0]]
    names = [s for s in sides if isinstance(s, ast.Name) and s.id == "__name__"]
    consts = [s for s in sides if isinstance(s, ast.Constant) and s.value == "__main__"]
    return len(names) == 1 and len(consts) == 1


def _tidy(lines: List[str]) -> str:
    while lines and not lines[0].strip():
        lines = lines[1:]
    while lines and not lines[-1].strip():
        lines = lines[:-1]
    return "\n".join(line.rstrip() for line in lines)


def split_cells(source: str) -> List[Cell]:
    """
    The module docstring as markdown; each top-level def/class as its own code cell (with its decorators and the
    comments above it); each run of other top-level statements as one cell; the __main__ block last, as "## Run"
    and its body dedented. Raises SyntaxError for code that doesn't parse.
    """
    tree = ast.parse(source)
    lines = source.splitlines()
    body = list(tree.body)
    cells: List[Cell] = []
    docstring = ast.get_docstring(tree)
    previous_end = 0  # the last source line already placed in a cell (1-based)
    if docstring is not None:
        cells.append(("markdown", docstring))
        previous_end = body[0].end_lineno
        body = body[1:]

    main = next((n for n in reversed(body) if _is_main_block(n)), None)

    def flush(run: List[ast.stmt]) -> None:
        # A cell runs from just after the previous one, so its decorators and the comments above it come along.
        nonlocal previous_end
        if run:
            cells.append(("code", _tidy(lines[previous_end:run[-1].end_lineno])))
            previous_end = run[-1].end_lineno

    run: List[ast.stmt] = []
    for node in body:
        if node is main:
            flush(run)
            run = []
            previous_end = main.end_lineno  # its cells go last
        elif isinstance(node, _STANDALONE):
            flush(run)
            run = []
            flush([node])
        else:
            run.append(node)
    flush(run)

    if main is not None:
        block = lines[main.lineno:main.end_lineno]  # the lines after `if __name__ == "__main__":`
        cells.append(("markdown", "## Run"))
        cells.append(("code", _tidy(textwrap.dedent("\n".join(block)).splitlines())))
    return cells


@lru_cache(maxsize=64)
def _inspect_file(path: str, mtime_ns: int) -> Tuple[bool, str]:
    try:
        tree = ast.parse(Path(path).read_text(encoding="utf-8"))
    except (SyntaxError, ValueError, UnicodeDecodeError):
        return False, "the source doesn't parse"
    if not any(_is_main_block(node) for node in tree.body):
        return False, "no __main__ block to run"
    return True, ""


def inspect_job(spec: JobSpec, repo_dir: Path) -> JobNotebook:
    path = source_path(spec, repo_dir)
    try:
        mtime_ns = path.stat().st_mtime_ns if path is not None and path.is_file() else None
    except OSError:
        mtime_ns = None
    if mtime_ns is None:
        return JobNotebook(False, path, "source file not found")
    convertible, reason = _inspect_file(str(path), mtime_ns)
    return JobNotebook(convertible, path, reason)


def _job_argv(spec: JobSpec, rel: str) -> List[str]:
    """sys.argv as the job sees it: `python -m a.b x` → ['a/b.py', 'x']; `python s.py x` → ['s.py', 'x']."""
    argv = list(spec.argv)
    return [rel] + (argv[3:] if argv[1] == "-m" else argv[2:])


def job_to_notebook(spec: JobSpec, repo_dir: Path) -> dict:
    """The job as an nbformat v4 notebook. ValueError when the job is script only."""
    info = inspect_job(spec, repo_dir)
    if not info.convertible:
        raise ValueError(f"{spec.title} can't be shown as a notebook: {info.reason}")
    rel = info.source.relative_to(repo_dir).as_posix()
    header = (f"# {spec.title}\n\n_Read-only view of `{rel}` — the code this job runs._\n\n"
              f"Command: `{' '.join(spec.argv)}`")
    nb = nbformat.v4.new_notebook()
    nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
    nb.metadata["language_info"] = {"name": "python"}
    source = info.source.read_text(encoding="utf-8")
    cells = [("markdown", header)] + split_cells(source)
    if "argv" in source or "argparse" in source or spec.market != "IN":
        # A notebook works on India's tables: with its --market argument, another country's job stops there.
        # In a kernel, sys.argv is the kernel's own ("-f kernel.json"): give the Run cell the job's arguments.
        kind, run_code = cells[-1]
        cells[-1] = (kind, f"import sys\nsys.argv = {_job_argv(spec, rel)!r}  # as when the job runs\n{run_code}")
    for i, (kind, text) in enumerate(cells):
        make = nbformat.v4.new_markdown_cell if kind == "markdown" else nbformat.v4.new_code_cell
        nb.cells.append(make(text, id=f"{spec.id[:50]}-{i}"))
    return nb
