"""
The SQL editor (NEW_PLAN_04 W2, W7): read-only Spark SQL over bronze.*, silver.* and gold.*, run on the managed
kernel (jobrunner/sql_engine.py). A query runs in the background; its result partial polls until it finishes.
"""

import csv
import io
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import PlainTextResponse, Response

from jobrunner.pages import Web
from jobrunner.sql_engine import EngineBusy, QueryResult
from jobrunner.tables import table_schema
from jobrunner.workspace_view import WorkspaceView
from workspace import catalog

HISTORY_SHOWN = 50
GONE = "This result is no longer kept. Run the query again."
NOT_YOURS = "You can only cancel your own queries."
_PLAIN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_NUMBER = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?")
_FORMULA_START = ("=", "+", "-", "@", "\t", "\r")


def csv_cell(value: Optional[str]) -> str:
    """A spreadsheet must not run a cell as a formula: prefix ' unless the cell is just a number."""
    if value is None:
        return ""
    if value.startswith(_FORMULA_START) and not _NUMBER.fullmatch(value):
        return "'" + value
    return value


def fmt_ms(ms: Optional[int]) -> str:
    if ms is None:
        return ""
    seconds = ms / 1000
    if seconds < 60:
        return f"{seconds:.1f} s"
    minutes, rest = divmod(int(seconds), 60)
    return f"{minutes}m {rest:02d}s"


def _identifier(name: str) -> str:
    return name if _PLAIN_NAME.match(name) else "`" + name.replace("`", "``") + "`"


def table_tree(tables: Mapping[str, str]) -> list:
    """Layers → tables that exist → columns, for the editor's side panel."""
    layers = {layer: [] for layer in (*catalog.LAYERS, catalog.BACKUP_LAYER, "operations")}
    for key, path in tables.items():
        try:
            layer, name = catalog.layer_of(key), catalog.sql_name(key)
        except ValueError:
            continue
        if not (Path(path) / "_delta_log").is_dir():
            continue
        try:
            columns = [{"name": c.name, "insert": _identifier(c.name), "type": c.type} for c in table_schema(path)]
        except Exception:
            columns = []
        layers.setdefault(layer, []).append({"name": name.split(".", 1)[1], "sql_name": name, "columns": columns})
    return [{"name": layer, "tables": tables} for layer, tables in layers.items()]


def register(app: FastAPI, web: Web) -> None:
    engine = web.sql_engine
    web.templates.env.filters["ms"] = fmt_ms

    def result_response(request: Request, result: QueryResult):
        response = web.render(request, "partials/sql_result.html", r=result)
        if result.finished:
            response.headers["HX-Trigger"] = "sqlDone"  # the history list reloads
        return response

    def submitted(request: Request, view: WorkspaceView, qid: str):
        result = view.query_result(qid)
        return PlainTextResponse(GONE, status_code=404) if result is None else result_response(request, result)

    @app.get("/sql", dependencies=web.need("reader"))
    def sql_page(request: Request, q: str = ""):
        view = web.view(request)
        return web.render(request, "sql.html", active="/sql", layers=table_tree(view.tables()), q=q,
                          limit=web.settings.sql_max_rows, history=view.queries(HISTORY_SHOWN),
                          history_shown=HISTORY_SHOWN, sql_state=engine.state)

    @app.post("/sql/run", dependencies=web.need("reader", csrf=True))
    async def sql_run(request: Request):
        form = await request.form()
        raw_limit = str(form.get("limit", "")).strip()
        try:
            limit = int(raw_limit) if raw_limit else web.settings.sql_max_rows
        except ValueError:
            return PlainTextResponse("Limit must be a whole number.", status_code=400)
        view = await run_in_threadpool(web.view, request)
        try:
            qid = await engine.submit(str(form.get("sql", "")), limit, request.state.user.name, view.sees_us)
        except EngineBusy as e:
            return PlainTextResponse(str(e), status_code=409)
        except ValueError as e:  # the read-only guard, "Nothing to run.", too many statements
            return PlainTextResponse(str(e), status_code=400)
        return submitted(request, view, qid)

    @app.get("/sql/results/{qid}.csv", dependencies=web.need("reader"))
    def sql_csv(request: Request, qid: str):
        result = web.view(request).query_result(qid)
        if result is None:
            return PlainTextResponse(GONE, status_code=404)
        if not result.finished:
            return PlainTextResponse("The query hasn't finished yet.", status_code=409)
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow([csv_cell(c) for c in result.columns])
        writer.writerows([csv_cell(v) for v in row] for row in result.rows)
        return Response(out.getvalue(), media_type="text/csv; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="query-{result.id}.csv"'})

    @app.get("/sql/results/{qid}", dependencies=web.need("reader"))
    def sql_result(request: Request, qid: str):
        return submitted(request, web.view(request), qid)

    @app.post("/sql/cancel/{qid}", dependencies=web.need("reader", csrf=True))
    async def sql_cancel(request: Request, qid: str):
        view = await run_in_threadpool(web.view, request)
        result = view.query_result(qid)
        if result is None:
            return PlainTextResponse(GONE, status_code=404)
        user = request.state.user
        if result.username != user.name and not user.can("admin"):
            headers = {"HX-Trigger": json.dumps({"showToast": NOT_YOURS})} if request.headers.get("HX-Request") else {}
            return PlainTextResponse(NOT_YOURS, status_code=403, headers=headers)
        await engine.cancel(qid)
        return submitted(request, view, qid)

    @app.get("/sql/history", dependencies=web.need("reader"))
    def sql_history(request: Request):
        return web.render(request, "partials/sql_history.html", history=web.view(request).queries(HISTORY_SHOWN))

    @app.post("/sql/history/clear", dependencies=web.need("reader", csrf=True))
    def sql_history_clear(request: Request):
        user = request.state.user
        web.db.clear_queries(None if user.can("admin") else user.name)
        response = web.render(request, "partials/sql_history.html",
                              history=web.view(request).queries(HISTORY_SHOWN))
        response.headers["HX-Trigger"] = json.dumps({"showToast": "History cleared"})
        return response

    @app.get("/partials/sql-status", dependencies=web.need("reader"))
    def sql_status(request: Request):
        return web.render(request, "partials/sql_status.html", sql_state=engine.state)
