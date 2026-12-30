"""
The SQL editor's engine (NEW_PLAN_04 W2, W7).

- A read-only guard: only statements that read data run (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN, VALUES).
- One IPython kernel, a child process the app starts on the first query and stops after a quiet spell.
  Spark runs inside it in local mode (FINAIMINE_SPARK_ROLE=interactive); this module never imports pyspark.
- One query at a time. A query runs in the background; the page polls get(id) until it finishes.

The code that runs inside the kernel is workspace/sql_kernel.py.
"""

import asyncio
import logging
import queue
import re
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Protocol, Set

from jupyter_client.manager import AsyncKernelManager

from jobrunner.config import Settings
from jobrunner.db import Db
from jobrunner.hardening import child_env
from jobrunner.users import US_ACCESS_DENIED_MSG
from workspace.catalog import US_NAME

logger = logging.getLogger(__name__)

READ_ONLY_MESSAGE = ("Only queries that read data run here (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN, VALUES). "
                     "To change data, use a notebook.")
BLOCKED_MESSAGE = "This SQL feature isn't allowed in the SQL editor. Use a notebook."
DEAD_MESSAGE = "The SQL engine stopped unexpectedly. Run the query again to restart it."
NOT_FOUND_MESSAGE = "This table or view wasn't found. Check its name and database."
FAILED_MESSAGE = "The query failed."
RESULT_MIME = "application/vnd.finaimine.result+json"
MAX_STATEMENTS = 20
RESULTS_KEPT = 20
WARM_UP_TIMEOUT_S = 180
IDLE_CHECK_EVERY_S = 60

READ_KEYWORDS = {"SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "VALUES"}
QUERY_KEYWORDS = {"SELECT", "WITH", "VALUES"}  # these may not hide a write inside them
_WRITE_WORD = re.compile(r"\b(INSERT|MERGE|UPDATE|DELETE|CREATE|DROP|ALTER|TRUNCATE|OVERWRITE)\b", re.IGNORECASE)
_FIRST_WORD = re.compile(r"^[\s(]*([A-Za-z]+)")
# Run a shell command per row (TRANSFORM ... USING 'cmd'); join's USING (cols) is not followed by a string
# (a raw string, r'cmd', keeps its r in the masked form).
_SCRIPT_TRANSFORM = re.compile(r"\bUSING\s*r?(''|\"\")|\bROW\s+FORMAT\b", re.IGNORECASE)
# Call Java by name, directly or through IDENTIFIER(...), which can build any function name from strings,
# or read Delta tables by filesystem path (table_changes_by_path).
_JAVA_CALL = re.compile(
    r"\bIDENTIFIER\s*\(|\b(reflect|java_method|try_reflect|call_function|xpath\w*|table_changes_by_path)\s*\(",
    re.IGNORECASE,
)
# Refuse DESCRIBE/DESC DETAIL|HISTORY on path literals or file formats (catalog names keep working).
_DESC_PATH_MASKED = re.compile(r"\b(?:DESCRIBE|DESC)\s+(?:DETAIL|HISTORY)\s+r?(?:''|\"\")", re.IGNORECASE)
_DESC_PATH_NAMES = re.compile(
    r"\b(?:DESCRIBE|DESC)\s+(?:DETAIL|HISTORY)\s+"
    r"(?:(?:delta|parquet|orc|csv|json|text|avro|binaryfile|libsvm|xml)\s*\.|[^\s;]*[/\\])",
    re.IGNORECASE,
)
# Refuse format.`path` / format.'path' reads directly in SQL (defence in depth with runSQLOnFiles=false).
_PATH_SOURCE_NAMES = re.compile(
    r"\b(?:FROM|JOIN|TABLE|DESCRIBE|DESC)\s+"
    r"(?:delta|parquet|orc|csv|json|text|avro|binaryfile|libsvm|xml)\s*\.",
    re.IGNORECASE,
)
_PATH_SOURCE_MASKED = re.compile(
    r"\b(?:FROM|JOIN|TABLE|DESCRIBE|DESC)\s+r?(?:''|\"\")",
    re.IGNORECASE,
)


class ReadOnlyError(ValueError):
    pass


class BlockedFeatureError(ReadOnlyError):
    pass


class UsNotAllowed(ValueError):
    """The query names something of the US, for an account that may not see it."""


class EngineBusy(Exception):
    pass


class KernelError(Exception):
    pass


# ---------------------------------------------------------------- the guard

def _is_word_char(c: str) -> bool:
    return c.isalnum() or c == "_"


def _scan(sql: str) -> List[tuple]:
    """
    Split into statements as Spark's parser sees them: comments removed (each becomes one space), strings and
    `identifiers` kept whole. Returns (text, masked, names) triples. masked has every quoted part emptied, for keyword
    checks. names has string literals emptied and the backtick characters removed (the names inside kept), for
    function-name checks.
    A backslash escapes the next character inside '…' and "…" (Spark's default), except in raw strings (r'…').
    """
    pieces: List[tuple] = []
    text: List[str] = []
    masked: List[str] = []
    names: List[str] = []
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        if sql.startswith("--", i):
            end = sql.find("\n", i)
            i = n if end < 0 else end
            text.append(" ")
            masked.append(" ")
            names.append(" ")
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = n if end < 0 else end + 2
            text.append(" ")
            masked.append(" ")
            names.append(" ")
        elif c in "'\"`":
            raw = (c != "`" and i > 0 and sql[i - 1] in "rR" and (i < 2 or not _is_word_char(sql[i - 2])))
            j = i + 1
            while j < n and sql[j] != c:
                j += 2 if (sql[j] == "\\" and c != "`" and not raw) else 1
            end = min(j + 1, n)
            text.append(sql[i:end])
            masked.append(c + c)
            names.append(sql[i:end].replace("`", "") if c == "`" else c + c)
            i = end
        elif c == ";":
            pieces.append(("".join(text).strip(), "".join(masked).strip(), "".join(names).strip()))
            text, masked, names = [], [], []
            i += 1
        else:
            text.append(c)
            masked.append(c)
            names.append(c)
            i += 1
    pieces.append(("".join(text).strip(), "".join(masked).strip(), "".join(names).strip()))
    return [p for p in pieces if p[0]]


_ESCAPE = re.compile(r"\\(?:u([0-9a-fA-F]{4})|U([0-9a-fA-F]{8})|([01][0-7]{2})|(.))", re.DOTALL)
_STRINGS_SIDE_BY_SIDE = re.compile("\x00\\s*\x00")


def _unescape(match: re.Match) -> str:
    short, long, octal, plain = match.groups()
    if plain is not None:
        if plain in "0bnrtZ":  # a control character: it ends a word like a space does
            return " "
        return "\\" + plain if plain in "%_" else plain  # Spark keeps the backslash before these two
    code = int(octal, 8) if octal else int(short or long, 16)
    return chr(code) if code <= 0x10FFFF else ""


def _as_spark_reads(statement: str) -> str:
    """A statement without comments, as Spark takes it: escapes in strings replaced, 'a' 'b' joined to 'ab'."""
    out: List[str] = []
    i, n = 0, len(statement)
    while i < n:
        c = statement[i]
        if c not in "'\"":
            end = i + 1
            if c == "`":
                end = statement.find("`", i + 1) + 1 or n
            out.append(statement[i:end].replace("\x00", " "))
            i = end
            continue
        raw = bool(out) and out[-1] in ("r", "R") and (len(out) < 2 or not _is_word_char(out[-2][-1:] or " "))
        j = i + 1
        while j < n and statement[j] != c:
            j += 2 if statement[j] == "\\" and not raw else 1
        content = statement[i + 1:j]
        if raw:
            out.pop()
        out.append("\x00" + (content if raw else _ESCAPE.sub(_unescape, content)).replace("\x00", " ") + "\x00")
        i = j + 1
    return _STRINGS_SIDE_BY_SIDE.sub("", "".join(out))


def names_us(sql: str) -> bool:
    """Does the query name anything of the US (us_gold, us_backup …), outside comments, however it is written?"""
    return any(US_NAME.search(text) or US_NAME.search(_as_spark_reads(text)) for text, _, _ in _scan(sql))


def check_query(sql: str, allow_us: bool) -> List[str]:
    """check_read_only, and UsNotAllowed for a query that names the US when the account may not see it."""
    statements = check_read_only(sql)
    if not allow_us and names_us(sql):
        raise UsNotAllowed(US_ACCESS_DENIED_MSG)
    return statements


def split_statements(sql: str) -> List[str]:
    """The statements in `sql`, without comments, split on ; outside quotes; empty ones dropped."""
    return [text for text, _, _ in _scan(sql)]


def check_read_only(sql: str) -> List[str]:
    """The statements to run, or ValueError / ReadOnlyError / BlockedFeatureError saying why not."""
    pieces = _scan(sql or "")
    if not pieces:
        raise ValueError("Nothing to run.")
    if len(pieces) > MAX_STATEMENTS:
        raise ValueError(f"At most {MAX_STATEMENTS} statements at a time.")
    for _, masked, names in pieces:
        if (
            _SCRIPT_TRANSFORM.search(masked)
            or _JAVA_CALL.search(names)
            or _DESC_PATH_MASKED.search(masked)
            or _DESC_PATH_NAMES.search(names)
            or _PATH_SOURCE_MASKED.search(masked)
            or _PATH_SOURCE_NAMES.search(names)
        ):  # first: `FROM t SELECT TRANSFORM(...)`
            raise BlockedFeatureError(BLOCKED_MESSAGE)
        first = _FIRST_WORD.match(masked)
        keyword = first.group(1).upper() if first else ""
        if keyword not in READ_KEYWORDS:
            raise ReadOnlyError(READ_ONLY_MESSAGE)
        if keyword in QUERY_KEYWORDS and _WRITE_WORD.search(masked):
            raise ReadOnlyError(READ_ONLY_MESSAGE)
    return [text for text, _, _ in pieces]


# ---------------------------------------------------------------- results

@dataclass
class QueryResult:
    id: str
    sql: str
    status: str  # starting | running | done | error | cancelled
    started_at: str
    duration_ms: Optional[int] = None
    columns: List[str] = field(default_factory=list)
    types: List[str] = field(default_factory=list)
    rows: List[List[Optional[str]]] = field(default_factory=list)
    truncated: bool = False
    error: Optional[str] = None
    username: Optional[str] = None  # who submitted it
    # It names or read something of the US. Set before the rows and the error are, and the last field: whoever copies a
    # result while it is being filled in never gets US rows without it.
    uses_us: bool = False

    @property
    def finished(self) -> bool:
        return self.status in ("done", "error", "cancelled")


# ---------------------------------------------------------------- the kernel

class KernelLike(Protocol):
    async def start(self) -> None: ...

    async def execute(self, code: str, timeout_s: float) -> dict: ...

    async def interrupt(self) -> None: ...

    async def shutdown(self) -> None: ...

    def is_alive(self) -> bool: ...


class JupyterKernel:
    """An IPython kernel through jupyter_client. execute() returns the cell's result display data."""

    def __init__(self, settings: Settings):
        self._settings = settings
        self._km = None
        self._kc = None

    async def start(self) -> None:
        env = child_env()
        env["FINAIMINE_SPARK_ROLE"] = "interactive"
        self._km = AsyncKernelManager(kernel_name="python3")
        await self._km.start_kernel(env=env, cwd=str(self._settings.repo_dir))
        self._kc = self._km.client()
        self._kc.start_channels()
        await self._kc.wait_for_ready(timeout=60)

    async def execute(self, code: str, timeout_s: float) -> dict:
        kc = self._kc
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        msg_id = kc.execute(code, store_history=False, allow_stdin=False)
        payload: dict = {}
        error: Optional[str] = None
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError
            try:
                msg = await kc.get_iopub_msg(timeout=min(1.0, remaining))
            except queue.Empty:
                if not self.is_alive():
                    raise KernelError("The kernel process exited.") from None
                continue
            if msg.get("parent_header", {}).get("msg_id") != msg_id:
                continue  # left over from an earlier, interrupted query
            kind, content = msg["msg_type"], msg["content"]
            if kind == "display_data" and RESULT_MIME in content.get("data", {}):
                payload = content["data"][RESULT_MIME]
            elif kind == "error":
                evalue = content.get("evalue", "")
                error = evalue if evalue in (BLOCKED_MESSAGE, US_ACCESS_DENIED_MSG) else f"{content.get('ename', 'Error')}: {evalue}"
            elif kind == "status" and content.get("execution_state") == "idle":
                break
        await self._drain_reply(msg_id)
        if error is not None:
            raise KernelError(error)
        return payload

    async def _drain_reply(self, msg_id: str) -> None:
        while True:
            try:
                reply = await self._kc.get_shell_msg(timeout=5)
            except queue.Empty:
                return
            if reply.get("parent_header", {}).get("msg_id") == msg_id:
                return

    async def interrupt(self) -> None:
        await self._km.interrupt_kernel()

    async def shutdown(self) -> None:
        if self._kc is not None:
            self._kc.stop_channels()
        if self._km is not None:
            await self._km.shutdown_kernel(now=not self.is_alive())

    def is_alive(self) -> bool:
        process = getattr(getattr(self._km, "provisioner", None), "process", None)
        return process is not None and process.poll() is None


# ---------------------------------------------------------------- the engine

def _error_for(error: str, allow_us: bool) -> str:
    """Spark's errors can name US tables ("Did you mean [us_gold.prices]"); without the right, a plain text instead."""
    if allow_us or not US_NAME.search(error):
        return error
    return NOT_FOUND_MESSAGE if "NOT_FOUND" in error else FAILED_MESSAGE


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class SqlEngine:
    """One kernel, one query at a time. state: stopped | starting | ready | busy."""

    def __init__(self, db: Db, settings: Settings, kernel_factory: Optional[Callable[[], KernelLike]] = None):
        self.db = db
        self.settings = settings
        self._factory = kernel_factory or (lambda: JupyterKernel(settings))
        self._kernel: Optional[KernelLike] = None
        self._starting = False
        self._current: Optional[str] = None
        self._task: Optional[asyncio.Task] = None
        self._idle_task: Optional[asyncio.Task] = None
        self._cancel_requested: Set[str] = set()
        self._results: "OrderedDict[str, QueryResult]" = OrderedDict()
        self.last_used = time.monotonic()

    @property
    def state(self) -> str:
        if self._starting:
            return "starting"
        if self._current is not None:
            return "busy"
        if self._kernel is None or not self._kernel.is_alive():
            return "stopped"
        return "ready"

    def get(self, qid: str) -> Optional[QueryResult]:
        return self._results.get(qid)

    async def submit(self, sql: str, limit: int, username: Optional[str], allow_us: bool) -> str:
        """Start a query and return its id. `allow_us`: may this account see US stocks (users.sees_us)?"""
        statements = check_query(sql, allow_us)
        if self._current is not None:
            raise EngineBusy("A query is already running.")
        limit = max(1, min(int(limit), self.settings.sql_max_rows))
        qid = uuid.uuid4().hex[:12]
        needs_start = self._kernel is None or not self._kernel.is_alive()
        result = QueryResult(id=qid, sql=sql.strip(), status="starting" if needs_start else "running",
                             started_at=_now_iso(), username=username,
                             # Comments count here: the history shows them to everybody who may see the query.
                             uses_us=allow_us and (names_us(sql) or bool(US_NAME.search(sql))))
        self._results[qid] = result
        while len(self._results) > RESULTS_KEPT:
            self._results.popitem(last=False)
        self._current = qid
        self._starting = needs_start
        self.last_used = time.monotonic()
        self._task = asyncio.create_task(self._run(result, ";\n".join(statements), limit, allow_us))
        return qid

    async def cancel(self, qid: str) -> bool:
        result = self._results.get(qid)
        if result is None or result.finished or qid != self._current:
            return False
        self._cancel_requested.add(qid)
        if result.status == "running" and self._kernel is not None:
            await self._kernel.interrupt()  # PySpark cancels the query's jobs; the cell ends in KeyboardInterrupt
        return True

    async def idle_check(self, now: float) -> None:
        if self.state != "ready" or now - self.last_used < self.settings.sql_idle_min * 60:
            return
        logger.info("Stopping the SQL engine after %s idle minutes.", self.settings.sql_idle_min)
        await self._drop_kernel()

    async def start(self) -> None:
        if self._idle_task is None:
            self._idle_task = asyncio.create_task(self._idle_loop())

    async def stop(self) -> None:
        for task in (self._idle_task, self._task):
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
        self._idle_task = None
        await self._drop_kernel()

    # ------------------------------------------------------------ internals
    async def _idle_loop(self) -> None:
        while True:
            await asyncio.sleep(IDLE_CHECK_EVERY_S)
            try:
                await self.idle_check(time.monotonic())
            except Exception:
                logger.warning("SQL engine idle check failed", exc_info=True)

    async def _drop_kernel(self) -> None:
        kernel, self._kernel = self._kernel, None  # detach first: a new query starts a fresh one
        if kernel is not None:
            try:
                await kernel.shutdown()
            except Exception:
                logger.warning("Could not shut the SQL kernel down cleanly", exc_info=True)

    async def _start_kernel(self) -> None:
        await self._drop_kernel()  # a kernel that died while idle
        kernel = self._factory()
        self._kernel = kernel
        await kernel.start()
        await kernel.execute("from workspace.sql_kernel import warm_up\nwarm_up()", WARM_UP_TIMEOUT_S)

    @staticmethod
    def _fail(result: QueryResult, error: str, allow_us: bool, status: str = "error") -> None:
        result.uses_us = result.uses_us or (allow_us and bool(US_NAME.search(error)))
        result.status, result.error = status, _error_for(error, allow_us)

    async def _run(self, result: QueryResult, sql: str, limit: int, allow_us: bool) -> None:
        began = time.monotonic()
        try:
            if self._starting:
                try:
                    await self._start_kernel()
                except Exception as e:
                    await self._drop_kernel()
                    detail = f"did not start within {WARM_UP_TIMEOUT_S} s." if isinstance(e, TimeoutError) \
                        else f"could not start: {e}"
                    raise KernelError(f"The SQL engine {detail}") from None
                finally:
                    self._starting = False
            if result.id in self._cancel_requested:
                result.status = "cancelled"
                return
            result.status = "running"
            began = time.monotonic()
            code = f"from workspace.sql_kernel import run as _fm_run\n_fm_run({sql!r}, {limit}, {result.id!r}, {allow_us!r})"
            await self._execute(result, code, allow_us)
        except KernelError as e:
            self._fail(result, str(e), allow_us)
        except asyncio.CancelledError:
            self._fail(result, "The app stopped.", allow_us, "cancelled")
            raise
        except Exception as e:  # never leave a query "running" forever
            logger.exception("SQL query %s failed", result.id)
            self._fail(result, f"{type(e).__name__}: {e}", allow_us)
        finally:
            result.duration_ms = int((time.monotonic() - began) * 1000)
            self._cancel_requested.discard(result.id)
            self._current = None
            self._starting = False
            self.last_used = time.monotonic()
            self._record(result)

    async def _execute(self, result: QueryResult, code: str, allow_us: bool) -> None:
        kernel = self._kernel
        timeout = self.settings.sql_timeout_s
        try:
            payload = await kernel.execute(code, timeout)
        except TimeoutError:
            await kernel.interrupt()
            result.status, result.error = "error", f"Timed out after {timeout:g} s."
            return
        except KernelError as e:
            if not kernel.is_alive():
                await self._drop_kernel()
                result.status, result.error = "error", DEAD_MESSAGE
            elif result.id in self._cancel_requested:
                result.status, result.error = "cancelled", None
            else:
                self._fail(result, str(e), allow_us)
            return
        payload = payload or {}
        result.uses_us = result.uses_us or payload.get("uses_us") is not False  # an answer that doesn't say counts as US
        result.columns = [str(c) for c in payload.get("columns", [])]
        result.types = [str(t) for t in payload.get("types", [])]
        result.rows = [[None if v is None else str(v) for v in row] for row in payload.get("rows", [])]
        result.truncated = bool(payload.get("truncated", False))
        result.status = "done"

    def _record(self, result: QueryResult) -> None:
        error = "Cancelled." if result.status == "cancelled" else result.error
        rows = len(result.rows) if result.status == "done" else None
        try:
            self.db.add_query(result.sql, result.started_at, result.duration_ms or 0, rows, error, result.username,
                              uses_us=result.uses_us)
        except Exception:
            logger.warning("Could not record the query in the history", exc_info=True)
