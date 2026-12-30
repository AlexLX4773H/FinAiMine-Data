"""The SQL engine: one managed kernel, one query at a time, cancel, timeout, idle stop and restart."""

import asyncio
import dataclasses

import pytest

from jobrunner.sql_engine import (BLOCKED_MESSAGE, DEAD_MESSAGE, RESULT_MIME, EngineBusy, JupyterKernel, KernelError, ReadOnlyError,
                                  SqlEngine, UsNotAllowed)
from jobrunner.users import US_ACCESS_DENIED_MSG

pytestmark = pytest.mark.anyio

ROWS = {"columns": ["n"], "types": ["bigint"], "rows": [["3"]], "truncated": False, "uses_us": False}


class FakeKernel:
    """Plays a script: each query takes the next step (a payload, an exception, or an async callable)."""

    def __init__(self, script):
        self.script = script
        self.calls = []
        self.started = self.interrupts = self.shutdowns = 0
        self.alive = False
        self.interrupted = asyncio.Event()

    async def start(self):
        self.started += 1
        self.alive = True

    async def execute(self, code, timeout_s):
        self.calls.append((code, timeout_s))
        if "warm_up()" in code:
            return {}
        step = self.script.pop(0)
        if isinstance(step, BaseException):
            raise step
        if callable(step):
            return await step(self)
        return step

    async def interrupt(self):
        self.interrupts += 1
        self.interrupted.set()

    async def shutdown(self):
        self.shutdowns += 1
        self.alive = False

    def is_alive(self):
        return self.alive


@pytest.fixture
def make_engine(db, settings):
    kernels = []

    def make(script, kernel_cls=None, **overrides):
        def factory():
            kernels.append((kernel_cls or FakeKernel)(script))
            return kernels[-1]

        return SqlEngine(db, dataclasses.replace(settings, **overrides), kernel_factory=factory), kernels

    return make


async def settle(engine, qid, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not engine.get(qid).finished:
        assert asyncio.get_running_loop().time() < deadline, "query never finished"
        await asyncio.sleep(0.005)
    return engine.get(qid)


async def wait_until(condition, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert asyncio.get_running_loop().time() < deadline
        await asyncio.sleep(0.005)


async def test_query_returns_rows_and_records_history(make_engine, db):
    engine, kernels = make_engine([dict(ROWS), dict(ROWS)])
    assert engine.state == "stopped"
    qid = await engine.submit("SELECT count(*) AS n FROM bronze.t", 5000, "ann", True)
    assert engine.get(qid).status == "starting" and engine.state == "starting"
    result = await settle(engine, qid)
    assert (result.status, result.columns, result.types, result.rows, result.truncated) == (
        "done", ["n"], ["bigint"], [["3"]], False)
    assert result.duration_ms is not None and result.error is None
    kernel = kernels[0]
    assert kernel.calls[0] == ("from workspace.sql_kernel import warm_up\nwarm_up()", 180)
    assert kernel.calls[1] == ("from workspace.sql_kernel import run as _fm_run\n"
                               f"_fm_run('SELECT count(*) AS n FROM bronze.t', 1000, {qid!r}, True)", 300)
    assert engine.state == "ready"
    history = db.list_queries(50, include_us=True)
    assert (history[0].sql, history[0].row_count, history[0].error) == ("SELECT count(*) AS n FROM bronze.t", 1, None)
    second = await engine.submit("-- again\nSELECT 2; SELECT 3", 0, None, True)
    assert engine.get(second).status == "running"
    await settle(engine, second)
    assert kernel.started == 1 and len(kernels) == 1  # the kernel is reused
    assert kernel.calls[2][0].endswith(f"_fm_run('SELECT 2;\\nSELECT 3', 1, {second!r}, True)")


async def test_query_history_records_the_user(make_engine, db):
    engine, _ = make_engine([dict(ROWS), dict(ROWS)])
    qid = await engine.submit("SELECT 1", 10, "alice", True)
    assert engine.get(qid).username == "alice"
    await settle(engine, qid)
    await settle(engine, await engine.submit("SELECT 2", 10, None, True))
    assert [q.username for q in db.list_queries(50, include_us=True)] == [None, "alice"]


async def test_bad_query_never_starts_the_kernel(make_engine, db):
    engine, kernels = make_engine([])
    with pytest.raises(ReadOnlyError):
        await engine.submit("DROP TABLE bronze.prices", 10, None, True)
    with pytest.raises(ValueError, match="Nothing to run."):
        await engine.submit("  ", 10, None, True)
    assert kernels == [] and engine.state == "stopped" and db.list_queries(50, include_us=True) == []


async def test_second_query_while_busy_is_409(make_engine):
    release = asyncio.Event()

    async def slow(kernel):
        await release.wait()
        return dict(ROWS)

    engine, _ = make_engine([slow])
    first = await engine.submit("SELECT 1", 10, None, True)
    with pytest.raises(EngineBusy, match="A query is already running."):
        await engine.submit("SELECT 2", 10, None, True)
    release.set()
    assert (await settle(engine, first)).status == "done"
    second = await engine.submit("SELECT 2", 10, None, True)  # free again once the first is done
    assert second != first


async def test_cancel_interrupts_and_marks_cancelled(make_engine, db):
    async def until_interrupted(kernel):
        await kernel.interrupted.wait()
        raise KernelError("KeyboardInterrupt: ")

    engine, kernels = make_engine([until_interrupted, dict(ROWS)])
    qid = await engine.submit("SELECT 1", 10, None, True)
    await wait_until(lambda: engine.get(qid).status == "running")
    assert await engine.cancel(qid) is True
    result = await settle(engine, qid)
    assert result.status == "cancelled" and kernels[0].interrupts == 1
    assert db.list_queries(50, include_us=True)[0].error == "Cancelled."
    assert await engine.cancel(qid) is False and await engine.cancel("nope") is False
    assert engine.state == "ready"
    assert (await settle(engine, await engine.submit("SELECT 2", 10, None, True))).status == "done"


async def test_cancel_while_starting_never_runs_the_query(make_engine):
    engine, kernels = make_engine([dict(ROWS)])
    qid = await engine.submit("SELECT 1", 10, None, True)
    assert await engine.cancel(qid) is True
    assert (await settle(engine, qid)).status == "cancelled"
    assert len(kernels[0].calls) == 1  # the warm-up only


async def test_timeout_interrupts_and_reports(make_engine, db):
    engine, kernels = make_engine([TimeoutError()])
    result = await settle(engine, await engine.submit("SELECT 1", 10, None, True))
    assert (result.status, result.error) == ("error", "Timed out after 300 s.")
    assert kernels[0].interrupts == 1
    assert db.list_queries(50, include_us=True)[0].error == "Timed out after 300 s."


async def test_idle_engine_is_shut_down(make_engine):
    engine, kernels = make_engine([dict(ROWS)])
    await settle(engine, await engine.submit("SELECT 1", 10, None, True))
    await engine.idle_check(engine.last_used + 20 * 60 - 1)
    assert engine.state == "ready" and kernels[0].shutdowns == 0
    await engine.idle_check(engine.last_used + 20 * 60 + 1)
    assert engine.state == "stopped" and kernels[0].shutdowns == 1


async def test_idle_check_leaves_a_running_query_alone(make_engine):
    release = asyncio.Event()

    async def slow(kernel):
        await release.wait()
        return dict(ROWS)

    engine, kernels = make_engine([slow])
    qid = await engine.submit("SELECT 1", 10, None, True)
    await wait_until(lambda: engine.get(qid).status == "running")
    await engine.idle_check(engine.last_used + 10 ** 6)
    assert kernels[0].shutdowns == 0 and engine.state == "busy"
    release.set()
    await settle(engine, qid)


async def test_dead_kernel_reports_and_restarts(make_engine):
    async def dies(kernel):
        kernel.alive = False
        raise KernelError("The kernel process exited.")

    engine, kernels = make_engine([dies, dict(ROWS)])
    result = await settle(engine, await engine.submit("SELECT 1", 10, None, True))
    assert (result.status, result.error) == ("error", DEAD_MESSAGE)
    assert DEAD_MESSAGE == "The SQL engine stopped unexpectedly. Run the query again to restart it."
    assert engine.state == "stopped"
    again = await engine.submit("SELECT 1", 10, None, True)
    assert engine.get(again).status == "starting"
    assert (await settle(engine, again)).status == "done"
    assert len(kernels) == 2 and kernels[1].started == 1


async def test_kernel_that_died_while_idle_is_restarted(make_engine):
    engine, kernels = make_engine([dict(ROWS), dict(ROWS)])
    await settle(engine, await engine.submit("SELECT 1", 10, None, True))
    kernels[0].alive = False
    assert engine.state == "stopped"
    assert (await settle(engine, await engine.submit("SELECT 1", 10, None, True))).status == "done"
    assert len(kernels) == 2


async def test_kernel_error_is_shown_and_logged(make_engine, db):
    engine, _ = make_engine([KernelError("AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] nope")])
    result = await settle(engine, await engine.submit("SELECT * FROM nope", 10, None, True))
    assert (result.status, result.error) == ("error", "AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] nope")
    assert db.list_queries(50, include_us=True)[0].error == "AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] nope"
    assert engine.state == "ready"


class NoJvmKernel(FakeKernel):
    async def execute(self, code, timeout_s):
        raise KernelError("Py4JError: no JVM")


async def test_engine_that_cannot_start_reports_it(make_engine):
    engine, kernels = make_engine([], kernel_cls=NoJvmKernel)
    result = await settle(engine, await engine.submit("SELECT 1", 10, None, True))
    assert result.status == "error" and result.error == "The SQL engine could not start: Py4JError: no JVM"
    assert engine.state == "stopped" and kernels[0].shutdowns == 1


async def test_only_the_last_twenty_results_are_kept(make_engine):
    engine, _ = make_engine([dict(ROWS) for _ in range(21)])
    ids = []
    for _ in range(21):
        ids.append(await engine.submit("SELECT 1", 10, None, True))
        await settle(engine, ids[-1])
    assert engine.get(ids[0]) is None and engine.get(ids[1]) is not None and engine.get(ids[-1]) is not None


async def test_stop_shuts_the_kernel_down(make_engine):
    engine, kernels = make_engine([dict(ROWS)])
    await engine.start()
    await settle(engine, await engine.submit("SELECT 1", 10, None, True))
    await engine.stop()
    assert kernels[0].shutdowns == 1 and engine.state == "stopped"


@pytest.mark.filterwarnings("ignore:Proactor event loop:RuntimeWarning")  # pyzmq on Windows
async def test_jupyter_kernel_round_trip(settings):
    """A real IPython kernel: display data comes back as the payload, errors as KernelError, and Cancel works."""
    pytest.importorskip("ipykernel")
    kernel = JupyterKernel(settings)
    await kernel.start()
    try:
        assert kernel.is_alive()
        code = f"from IPython.display import display\ndisplay({{{RESULT_MIME!r}: {{'columns': ['a']}}}}, raw=True)"
        assert await kernel.execute(code, 30) == {"columns": ["a"]}
        assert await kernel.execute("import os\nos.environ['FINAIMINE_SPARK_ROLE']", 30) == {}
        with pytest.raises(KernelError, match="ZeroDivisionError: division by zero"):
            await kernel.execute("1/0", 30)
        task = asyncio.ensure_future(kernel.execute("import time\nwhile True: time.sleep(0.01)", 60))
        await asyncio.sleep(1.0)
        await kernel.interrupt()
        with pytest.raises(KernelError, match="KeyboardInterrupt"):
            await asyncio.wait_for(task, 20)
        with pytest.raises(TimeoutError):
            await kernel.execute("import time\ntime.sleep(2)", 0.5)
        assert await kernel.execute(code, 30) == {"columns": ["a"]}  # the late reply of the timed-out cell is ignored
    finally:
        await kernel.shutdown()
    assert not kernel.is_alive()


class FakeKernelClient:
    """Plays back the messages a kernel sends for one cell that failed."""

    def __init__(self, ename, evalue):
        self.messages = [{"msg_type": "error", "content": {"ename": ename, "evalue": evalue}},
                         {"msg_type": "status", "content": {"execution_state": "idle"}}]

    def execute(self, code, store_history, allow_stdin):
        return "m1"

    async def get_iopub_msg(self, timeout):
        return {"parent_header": {"msg_id": "m1"}, **self.messages.pop(0)}

    async def get_shell_msg(self, timeout):
        return {"parent_header": {"msg_id": "m1"}}


async def kernel_error_for(settings, ename, evalue):
    kernel = JupyterKernel(settings)
    kernel._kc = FakeKernelClient(ename, evalue)
    with pytest.raises(KernelError) as caught:
        await kernel.execute("code", 5)
    return str(caught.value)


async def test_a_refused_feature_reaches_the_user_as_exactly_the_blocked_message(settings):
    assert await kernel_error_for(settings, "PermissionError", BLOCKED_MESSAGE) == BLOCKED_MESSAGE


async def test_other_kernel_errors_keep_their_class_name(settings):
    assert await kernel_error_for(settings, "AnalysisException", "nope") == "AnalysisException: nope"


# ------------------------------------------------------------------ US stocks
US_ROWS = {**ROWS, "uses_us": True}
NOT_FOUND = "AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] gold.x cannot be found. Did you mean [us_gold.prices]?"


async def uses_us(engine, db, sql, allow_us=True):
    result = await settle(engine, await engine.submit(sql, 10, "ann", allow_us))
    last = db.list_queries(1, include_us=True)[0]
    assert (last.sql, last.uses_us) == (sql, result.uses_us)
    return result.uses_us


async def test_the_kernels_answer_says_whether_a_query_used_the_us(make_engine, db):
    without_flag = {k: v for k, v in ROWS.items() if k != "uses_us"}
    engine, kernels = make_engine([dict(ROWS), dict(US_ROWS), without_flag, {}, dict(ROWS), dict(ROWS), dict(ROWS)])
    assert await uses_us(engine, db, "SELECT 1") is False
    assert await uses_us(engine, db, "SELECT 1") is True  # only the plan could tell
    assert await uses_us(engine, db, "SELECT 1") is True  # an answer that doesn't say counts as the US
    assert await uses_us(engine, db, "SELECT 1") is True
    assert await uses_us(engine, db, "SELECT * FROM us_gold.x") is True
    assert await uses_us(engine, db, "SELECT 1 -- us_gold") is True  # the history shows comments too
    assert await uses_us(engine, db, "SELECT 1", allow_us=False) is False
    assert kernels[0].calls[-1][0].endswith(", False)")


async def test_a_query_that_failed_counts_by_its_text(make_engine, db):
    async def cancelled(kernel):
        await kernel.interrupted.wait()
        raise KernelError("KeyboardInterrupt: ")

    engine, _ = make_engine([KernelError("ParseException: x"), KernelError("ParseException: x"), TimeoutError(),
                             KernelError(NOT_FOUND), cancelled])
    assert await uses_us(engine, db, "SELECT * FROM gold.x") is False
    assert await uses_us(engine, db, "SELECT * FROM us_gold.x") is True
    assert await uses_us(engine, db, "SELECT * FROM us_gold.y") is True
    assert await uses_us(engine, db, "SELECT * FROM gold.x") is True  # its error names a US table
    qid = await engine.submit("SELECT * FROM us_gold.z", 10, "ann", True)
    await wait_until(lambda: engine.get(qid).status == "running")
    assert engine.get(qid).uses_us  # known before it ends
    await engine.cancel(qid)
    await settle(engine, qid)
    assert db.list_queries(1, include_us=False)[0].sql == "SELECT * FROM gold.x"


async def test_a_us_query_without_the_right_never_starts_the_kernel(make_engine, db):
    engine, kernels = make_engine([])
    with pytest.raises(UsNotAllowed, match=US_ACCESS_DENIED_MSG):
        await engine.submit("SELECT * FROM us_gold.prices", 10, "ann", False)
    assert kernels == [] and db.list_queries(50, include_us=True) == []


async def test_no_error_names_a_us_table_without_the_right(make_engine, db):
    engine, _ = make_engine([KernelError(NOT_FOUND), KernelError("Py4JJavaError: us_gold is broken"),
                             KernelError(US_ACCESS_DENIED_MSG), KernelError("AnalysisException: gold.x: no column a")])
    texts = [(await settle(engine, await engine.submit("SELECT * FROM gold.x", 10, "ann", False))).error
             for _ in range(4)]
    assert texts[0] == "This table or view wasn't found. Check its name and database."
    assert texts[1] == "The query failed."
    assert texts[2:] == [US_ACCESS_DENIED_MSG, "AnalysisException: gold.x: no column a"]
    history = db.list_queries(50, include_us=False)
    assert [q.error for q in reversed(history)] == texts
    engine, _ = make_engine([KernelError(NOT_FOUND)])
    assert (await settle(engine, await engine.submit("SELECT * FROM gold.x", 10, "ann", True))).error == NOT_FOUND


async def test_a_refusal_in_the_kernel_reads_like_one_in_the_app(settings):
    class Client:
        def __init__(self):
            self.messages = [
                {"parent_header": {"msg_id": "m"}, "msg_type": "error",
                 "content": {"ename": "PermissionError", "evalue": US_ACCESS_DENIED_MSG}},
                {"parent_header": {"msg_id": "m"}, "msg_type": "status", "content": {"execution_state": "idle"}}]

        def execute(self, code, **kwargs):
            return "m"

        async def get_iopub_msg(self, timeout):
            return self.messages.pop(0)

        async def get_shell_msg(self, timeout):
            return {"parent_header": {"msg_id": "m"}}

    kernel = JupyterKernel(settings)
    kernel._kc = Client()
    with pytest.raises(KernelError) as refused:
        await kernel.execute("x", 5)
    assert str(refused.value) == US_ACCESS_DENIED_MSG
