"""What of the Data workspace is about US stocks, and who may see it.

Every decision is made here; pages get lists that are already filtered from jobrunner.workspace_view. The wiki uses
the same rules to mark its entries, so the two can't disagree. What can't be placed counts as the US.
"""

import json
import re
from collections import OrderedDict
from collections.abc import Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from threading import Lock
from typing import Literal, Optional

from config.markets import IN, US
from jobrunner import targets
from jobrunner.config import Settings
from jobrunner.db import Db, RunRow
from jobrunner.jobs import JOBS
from jobrunner.notebooks import NotebookPathError, notebook_below
from jobrunner.users import CurrentUser, sees_us
from workspace.catalog import US_NAME, market_of, workspace_paths

Side = Literal["in", "us", "both"]
BOTH_JOBS = frozenset({"spark_smoke_test"})  # work for no country

# Anything of the US by name, in code, text or output, however it is read: us_gold, us_ingest_prices, market=us,
# us/universe.json.
NAMES_US = re.compile(
    US_NAME.pattern + r"""|\bmarket\b[^\w;.!?]{0,5}[=:'"][^\w;.!?]{0,5}us\b|(?:--|%env\s+)market\s+us\b"""
    r"""|\bus(?:['"]\s*[/\\,]|[/\\]+)\s*['"]?\.?(?:universe|ingestion|scoring|state|history)\b""", re.IGNORECASE)

_BETWEEN = "\0" * 8  # keeps two texts apart: no pattern above reaches across it

NOTEBOOK_SCAN_LIMIT = 2 * 1024 * 1024
FACTS_KEPT = 2000

# Match recognized operations and configured table names only. Never serialize code, prose or outputs.
_SQL_TABLE = re.compile(
    r"\b(?P<verb>from|join|(?:insert\s+(?:into|overwrite)|merge\s+into|update|"
    r"delete\s+from|(?:create|replace|drop|alter|truncate)\s+table)(?:\s+if\s+(?:not\s+)?exists)?)"
    r"\s+`?(?P<layer>(?:us_)?(?:bronze|silver|gold|backup|operations))`?\s*\.\s*`?(?P<table>[a-z_][a-z0-9_]*)`?",
    re.IGNORECASE,
)
_PY_TABLE = re.compile(
    r"""\b(?:(?P<reader>spark\.table|read_delta_table)|(?P<writer>upsert_delta_table|write_delta_table|saveAsTable))"""
    r"""\s*\([^\n]*?(?:TABLE_PATHS\s*\[\s*)?[fF]?['"](?P<table>(?:us_)?(?:bronze|silver|gold|backup|operations)[._][a-z_][a-z0-9_]*)['"]""",
    re.IGNORECASE,
)
# A notebook that runs or reads another one shows what that one shows.
_RUN_LINE = re.compile(r"""^[ \t]*%run[ \t]+(?P<args>.+)$|\brun_line_magic\(\s*['"]run['"]\s*,\s*(?P<call>[^\n)]*)"""
                       r"""|\.magic\(\s*['"]%?run[ \t]+(?P<magic>[^\n)]*)""", re.MULTILINE)
_READ_CALL = re.compile(r"\b(?:execute_notebook|nbformat\.read)\s*\(\s*(?:\w+\s*=\s*)?(?P<argument>[^,)\n]*)")
_SHELL_LINE = re.compile(r"^(?!\s*(?:import|from)\b).*\b(?:papermill|nbconvert)\b(?!\.)(?P<args>.*)$", re.MULTILINE)
_QUOTED_PATH = re.compile(r"""(?P<quote>['"])(?P<path>[^'"\n]*?\.ipynb)(?P=quote)""")
_MAY_NAME_ONE = re.compile(r"\.ipynb|run|execute_notebook|nbformat|papermill|nbconvert")  # quick look before those above
_PLAIN_PATH = re.compile(r"""[^\s'"()=,]+\.ipynb""")


def allowed(user: Optional[CurrentUser]) -> bool:
    """May this account see US stocks? Without an account: no."""
    return user is not None and sees_us(user)


# ------------------------------------------------------------------ one notebook
@dataclass(frozen=True)
class NotebookFacts:
    """What the text of one notebook file says. Kept until the file changes."""

    readable: bool = False
    note: str = "Static inspection unavailable for this notebook."
    names_us: bool = False
    reads: frozenset[str] = frozenset()
    writes: frozenset[str] = frozenset()
    needs: tuple[Optional[str], ...] = ()  # notebooks it runs or reads; None: which one can't be told from the text
    mentions: tuple[str, ...] = ()  # any other notebook its code names


_FACTS: "OrderedDict[tuple, NotebookFacts]" = OrderedDict()
_FACTS_LOCK = Lock()


def _strings(value: object) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _strings(item)
            if isinstance(item, str):
                yield f"{key}={item}"  # a parameter: market=us
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)
        if len(value) > 1 and all(isinstance(item, str) for item in value):
            yield "".join(value)  # Jupyter keeps a text as its lines


def _paths_in(text: str) -> list[str]:
    quoted = [match["path"] for match in _QUOTED_PATH.finditer(text)]
    return quoted + _PLAIN_PATH.findall(_QUOTED_PATH.sub(" ", text))


def _references(source: str) -> tuple[list[Optional[str]], list[str]]:
    """The notebooks a cell runs or reads, and the others it names."""
    needs: list[Optional[str]] = []
    if not _MAY_NAME_ONE.search(source):
        return needs, []

    def need(argument: str, notebook_expected: bool) -> None:
        paths = _paths_in(argument)
        if re.search(r"[${]", argument):
            needs.append(None)
        elif paths:
            needs.append(paths[0])
        elif notebook_expected:
            needs.append(None)

    for match in _RUN_LINE.finditer(source):
        need(match["args"] or match["call"] or match["magic"] or "", False)  # %run helper.py isn't a notebook
    for match in _READ_CALL.finditer(source):
        need(match["argument"], True)
    for match in _SHELL_LINE.finditer(source):
        need(match["args"], False)
    return needs, _paths_in(source)


def _read_facts(path: Path) -> NotebookFacts:
    try:
        with path.open("rb") as stream:
            raw = stream.read(NOTEBOOK_SCAN_LIMIT + 1)
        if len(raw) > NOTEBOOK_SCAN_LIMIT:
            return NotebookFacts(note="Static inspection unavailable for large notebooks.")
        notebook = json.loads(raw)
        cells = notebook["cells"]
        if not isinstance(cells, list):
            raise ValueError("invalid cells")
        names_us = NAMES_US.search(_BETWEEN.join(_strings(notebook))) is not None
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return NotebookFacts()
    reads: set[str] = set()
    writes: set[str] = set()
    needs: list[Optional[str]] = []
    mentions: list[str] = []
    for cell in cells:
        if not isinstance(cell, dict) or cell.get("cell_type") != "code":
            continue
        source = cell.get("source", "")
        if isinstance(source, list):
            source = "".join(line for line in source if isinstance(line, str))
        if not isinstance(source, str):
            continue
        for match in _SQL_TABLE.finditer(source):
            key = f"{match['layer']}_{match['table']}".lower()
            (reads if match["verb"].lower() in {"from", "join"} else writes).add(key)
        for match in _PY_TABLE.finditer(source):
            (reads if match["reader"] else writes).add(match["table"].lower().replace(".", "_", 1))
        cell_needs, cell_mentions = _references(source)
        needs += cell_needs
        mentions += cell_mentions
    return NotebookFacts(
        readable=True, note="Inferred from explicit table references. Dynamic reads and writes may be absent.",
        names_us=names_us, reads=frozenset(reads), writes=frozenset(writes),
        needs=tuple(dict.fromkeys(needs)), mentions=tuple(dict.fromkeys(mentions)))


def notebook_facts(path: Path) -> NotebookFacts:
    """The facts of a notebook file, read again only when the file changed."""
    try:
        stat = path.stat()
    except OSError:
        return NotebookFacts()
    key = (str(path), stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
    with _FACTS_LOCK:
        facts = _FACTS.get(key)
        if facts is not None:
            _FACTS.move_to_end(key)
            return facts
    facts = _read_facts(path)
    with _FACTS_LOCK:
        _FACTS[key] = facts
        while len(_FACTS) > FACTS_KEPT:
            _FACTS.popitem(last=False)
    return facts


# ------------------------------------------------------------------ tables, jobs and everything made of them
def table_is_us(key: str) -> bool:
    return market_of(key) == US


def job_side(job_id: str) -> Optional[Side]:
    """A job's country; None for a job that is gone and whose name doesn't say."""
    if job_id in BOTH_JOBS:
        return "both"
    spec = JOBS.get(job_id)
    if spec is not None:
        return "in" if spec.market == IN.id else "us"
    return "us" if NAMES_US.search(job_id) else None


def _names_us(values: Iterable[object]) -> bool:
    return any(NAMES_US.search(str(value)) for value in values)


def combined(sides: Collection[Optional[Side]]) -> Side:
    """The country of what is made of these parts. One US part is enough; None (gone) is decided by the others."""
    known = [side for side in sides if side is not None]
    if "us" in known or not known:
        return "us"
    return "in" if "in" in known else "both"


class UsRules:
    """The country of notebooks, pipelines and runs. Make one per request: it remembers what it worked out."""

    def __init__(self, db: Db, settings: Settings) -> None:
        self._db = db
        self._real_root = Path(settings.notebooks_dir).resolve()
        self._keys = frozenset(workspace_paths())
        self._pipelines: dict[int, Optional[Side]] = {}
        self._notebooks: dict[str, Optional[Side]] = {}

    # -------------------------------------------------------------- notebooks
    def inspect(self, path: Path) -> tuple[set[str], set[str], str, Side]:
        """Configured tables a notebook reads, those it writes, a note about that, and its country."""
        facts = notebook_facts(path)
        return set(facts.reads & self._keys), set(facts.writes & self._keys), facts.note, self.notebook_at(path)

    def notebook(self, rel: str) -> Optional[Side]:
        """The country of a notebook in the shared folder; None when it is gone and its name doesn't say."""
        if rel not in self._notebooks:
            self._notebooks[rel] = self._notebook(rel)
        return self._notebooks[rel]

    def _notebook(self, rel: str) -> Optional[Side]:
        if NAMES_US.search(rel):
            return "us"
        try:
            path = notebook_below(self._real_root, rel)
        except (NotebookPathError, OSError):
            return None
        return self.notebook_at(path)

    def notebook_at(self, path: Path, folder: Optional[Path] = None) -> Side:
        """The country of a notebook file. `folder`: where it runs, when that isn't where it is stored."""
        return self._verdict(path, folder or path.parent) or "us"

    def _verdict(self, path: Path, folder: Path) -> Optional[Side]:
        """None when the file can't be read. Notebooks it runs or reads count like its own text."""
        first = notebook_facts(path)
        if not first.readable:
            return None
        root, name = str(self._real_root), str(path)
        if name.startswith(root) and NAMES_US.search(name[len(root):]):  # its real name, also when a link led here
            return "us"
        seen, waiting = {path}, [(path, first)]
        tables = False
        while waiting:
            here, facts = waiting.pop()
            if facts.names_us or not facts.readable:
                return "us"
            tables = tables or bool((facts.reads | facts.writes) & self._keys)
            for name in (*facts.needs, *facts.mentions):
                found = self._find(name, folder, here.parent) if name else []
                if not found and name in facts.needs:
                    return "us"
                for other in found:
                    if other not in seen:
                        seen.add(other)
                        waiting.append((other, notebook_facts(other)))
        return "in" if tables else "both"

    def _find(self, name: str, *folders: Path) -> list[Path]:
        """The notebooks inside the shared folder that `name` may mean, from any of the folders."""
        found = []
        for folder in dict.fromkeys((*folders, self._real_root)):
            try:
                path = (folder / name).resolve()
                if path.is_relative_to(self._real_root) and path.is_file() and path not in found:
                    found.append(path)
            except (OSError, ValueError):
                continue
        return found

    # -------------------------------------------------------------- targets
    def target(self, target: str, params: Optional[Mapping[str, object]] = None) -> Optional[Side]:
        """The country of a run target as it is now; None when it is gone and its name doesn't say."""
        if _names_us(f"{key}={value}" for key, value in (params or {}).items()):
            return "us"
        try:
            kind, ref = targets.parse(target)
        except ValueError:
            return "us"
        if kind == "job":
            return job_side(ref)
        if kind == "notebook":
            return self.notebook(ref)
        number = int(ref)
        if number not in self._pipelines:
            self._pipelines[number] = self._pipeline(number)
        return self._pipelines[number]

    def only(self, target: str, params: Optional[Mapping[str, object]] = None) -> Side:
        """The country of something with this one target (a schedule). Nothing left to decide by: the US."""
        return combined([self.target(target, params)])

    def _pipeline(self, pipeline_id: int) -> Optional[Side]:
        if self._db.get_pipeline(pipeline_id) is None:
            return None
        return combined([self.target(targets.step_target(step), step.params) for step in self._db.get_steps(pipeline_id)])

    # -------------------------------------------------------------- runs: what ran then
    def run(self, run: RunRow) -> Side:
        try:
            kind, ref = targets.parse(run.job_id)
        except ValueError:
            return "us"
        if kind == "pipeline":
            return self._pipeline_run(run)
        if _names_us(f"{key}={value}" for key, value in run.params.items()):
            return "us"
        if kind == "job":
            return job_side(ref) or "in"  # an old Indian job that was removed since
        return self._notebook_run(run, ref)

    def _pipeline_run(self, run: RunRow) -> Side:
        steps = run.spec.get("steps") if isinstance(run.spec, dict) else None
        if not isinstance(steps, list):
            return "us"
        sides: list[Optional[Side]] = []
        for step in steps:
            if not isinstance(step, dict) or not isinstance(step.get("params", {}), dict):
                return "us"
            target = str(step.get("target", ""))
            sides.append(self.target(target if step.get("kind") == "job" else f"notebook:{target}", step.get("params")))
        for step_run in self._db.list_steps(run.id):
            if step_run.output_path and self.run(step_run) == "us":  # its executed notebook may say more than the notebook
                return "us"
        return combined(sides)

    def _notebook_run(self, run: RunRow, rel: str) -> Side:
        if NAMES_US.search(rel):
            return "us"
        folder = self._real_root.joinpath(*PurePosixPath(rel).parts).parent
        executed = self._verdict(Path(run.output_path), folder) if run.output_path else None
        try:
            source = self._verdict(notebook_below(self._real_root, rel), folder)
        except (NotebookPathError, OSError):
            source = None
        return combined([executed, source])
