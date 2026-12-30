"""The Tables page: Bronze/Silver/Gold folders, preview, schema, history and CREATE statement."""

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import PlainTextResponse

from jobrunner.pages import Web
from jobrunner.tables import (create_statement, preview, table_history, table_infos, table_schema, tables_by_layer,
                              total_size_mb)

NOT_READY = "This table can't be read yet."


def register(app: FastAPI, web: Web) -> None:
    def table_path(request: Request, name: str) -> str:
        path = web.view(request).tables().get(name)
        if path is None:
            raise HTTPException(status_code=404, detail="No such table")
        return path

    @app.get("/tables", dependencies=web.need("reader"))
    def tables_page(request: Request):
        infos = table_infos(web.view(request).tables())
        return web.render(request, "tables.html", active="/tables", layers=tables_by_layer(infos),
                          total_size_mb=total_size_mb(infos))

    @app.get("/tables/{name}/preview", dependencies=web.need("reader"))
    def table_preview(request: Request, name: str):
        path = table_path(request, name)
        try:
            df = preview(path)
        except Exception:
            return PlainTextResponse(NOT_READY, status_code=404)
        rows = [["" if v is None else str(v) for v in row] for row in df.itertuples(index=False)]
        return web.render(request, "partials/table_preview.html", columns=[str(c) for c in df.columns], rows=rows)

    @app.get("/tables/{name}/schema", dependencies=web.need("reader"))
    def table_schema_partial(request: Request, name: str):
        path = table_path(request, name)
        try:
            columns = table_schema(path)
        except Exception:
            return PlainTextResponse(NOT_READY, status_code=404)
        return web.render(request, "partials/table_schema.html", columns=columns)

    @app.get("/tables/{name}/history", dependencies=web.need("reader"))
    def table_history_partial(request: Request, name: str):
        path = table_path(request, name)
        try:
            entries = table_history(path)
        except Exception:
            return PlainTextResponse(NOT_READY, status_code=404)
        return web.render(request, "partials/table_history.html", entries=entries)

    @app.get("/tables/{name}/ddl", dependencies=web.need("reader"))
    def table_ddl_partial(request: Request, name: str):
        path = table_path(request, name)
        try:
            statement = create_statement(name, path)
        except Exception:
            return PlainTextResponse(NOT_READY, status_code=404)
        return web.render(request, "partials/table_ddl.html", table=name, statement=statement)
