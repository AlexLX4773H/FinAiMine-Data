"""Storage location pages: shared Delta warehouse (parquet tables) and notebooks folder browsers."""

from pathlib import Path

from fastapi import FastAPI, HTTPException, Request

from workspace.catalog import workspace_paths
from config import settings as cfg
from jobrunner.pages import Web
from jobrunner.storage import StorageError, format_size, list_directory


def register(app: FastAPI, web: Web) -> None:
    def _smb_hint(host: str, share_name: str) -> str:
        clean = (host or "").strip()
        if not clean or clean in ("localhost", "127.0.0.1"):
            return ""
        return f"\\\\{clean}\\{share_name}"

    @app.get("/storage/warehouse", dependencies=web.need("reader"))
    def storage_warehouse(request: Request, path: str = ""):
        root = Path(cfg.DELTA_WAREHOUSE_PATH)
        all_tables = workspace_paths()
        try:
            listing = list_directory(root, path, root_label="delta_warehouse", table_paths=all_tables)
        except StorageError as e:
            raise HTTPException(status_code=404, detail=str(e)) from None
        host_path = web.settings.host_warehouse_dir or str(root)
        return web.render(
            request,
            "storage.html",
            active="/storage/warehouse",
            title="Warehouse files",
            subtitle="Shared location where the Delta table backends (Parquet files and _delta_log) are stored.",
            base_href="/storage/warehouse",
            mode="warehouse",
            host_path=host_path,
            runtime_path=str(root),
            smb_hint=_smb_hint(web.settings.server_host, "delta_warehouse"),
            external_url=web.settings.warehouse_files_url,
            jupyter_url="",
            listing=listing,
            total_size_text=format_size(listing.total_bytes),
        )

    @app.get("/storage/notebooks", dependencies=web.need("reader"))
    def storage_notebooks(request: Request, path: str = ""):
        root = web.settings.notebooks_dir
        try:
            listing = list_directory(root, path, root_label="notebooks")
        except StorageError as e:
            raise HTTPException(status_code=404, detail=str(e)) from None
        host_path = web.settings.host_notebooks_dir or str(root)
        return web.render(
            request,
            "storage.html",
            active="/storage/notebooks",
            title="Notebook files",
            subtitle="Shared folder where your .ipynb notebooks are stored (mounted into JupyterLab and the job runner).",
            base_href="/storage/notebooks",
            mode="notebooks",
            host_path=host_path,
            runtime_path=str(root),
            smb_hint=_smb_hint(web.settings.server_host, "notebooks"),
            external_url=web.settings.notebooks_files_url,
            jupyter_url=web.settings.jupyter_url,
            listing=listing,
            total_size_text=format_size(listing.total_bytes),
        )
