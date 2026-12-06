# FinAiMine Workspace (notebooks · SQL · catalog · pipelines) — Implementation Plan

> 🆕 **NEW PLAN** · Status: **implemented** (2026-12-06) on `feat/workspace`; the container and Docker Desktop checks (open boxes in Tasks 1, 4–8 and Task 10 Steps 3–5) are still to do · Order: 01 → 03 → **04**
>
> **Changed while implementing** (the code is the reference):
> - The SQL kernel runs only the statements the guard approved. The guard reads raw strings (`r'…'`) and a leading `(` the way Spark does. The CSV download puts `'` before a cell that starts with `= + - @` unless the cell is a plain number, so negative numbers stay numbers.
> - **SQL editor:**
>   - Cancel also cancels the query's Spark job group. A query that times out keeps its kernel; replies from older queries are ignored.
>   - An engine that can't start says so on the query.
> - **Pipelines:** a notebook step's file is checked when the step starts, so a scheduled pipeline whose notebook was moved fails at that step. A job whose module is missing from the checkout counts as unknown.
> - **Run page:** the Log and Notebook output tabs are links (`?tab=output`). The step names of a pipeline run come from its snapshot, so the run of a renamed or deleted pipeline still reads right.
> - **Job notebooks:** comments between two cells go to the cell below. The Run cell keeps the comments at the top of the `__main__` block.
> - **Tests:** the pipeline-runner tests and a real IPython-kernel test also run on Windows.
>
> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking. Every task ends with a test run and a commit.

**Goal:** Turn the job app into a small personal Databricks / Azure Synapse. It gets a workspace of `.ipynb` notebooks in a host folder, a catalog with Bronze/Silver/Gold folders and CREATE statements, a read-only Spark SQL editor, and pipelines that chain jobs and notebooks. Every built-in job can be read as a notebook.

**Architecture:** The FastAPI app (`jobrunner/`) stays the single web UI on port 8090, and the web process still never imports pyspark.
- **Notebooks:** edited in JupyterLab, which runs as a new container from the same image on port 8888 and is embedded in the app.
- **Notebook runs:** they run through papermill as ordinary queued child processes on the Spark cluster.
- **SQL:** queries run in a dedicated IPython kernel that the app starts, interrupts and stops through `jupyter_client`. That kernel holds a small local-mode Spark session, so it never competes with jobs for the cluster.
- **Pipelines:** an ordered list of steps that takes a single queue slot.

**Tech Stack:** FastAPI · Jinja2 · HTMX 2 · vanilla `app.js` · SQLite · APScheduler 3 · JupyterLab 4 · `jupyter_client` 8 · papermill · nbformat · mistune 3 + bleach 6 · `deltalake` 1.7 · PySpark 3.5.3 + Delta 3.2.1 · pytest + anyio

**Spec:** the **Design** section below (approved 2026-12-06) + [`NEW_PLAN_03`](NEW_PLAN_03_JOB_RUNNER_UI.md) (app stack, theme tokens, auth, queue rules D1–D10) + [`NEW_PLAN_01`](NEW_PLAN_01_SPARK_ON_CASAOS.md) (image, compose, sizing).

> **Relation to `GROK_PLAN.md`:** "Notebooks: explore and verify only; ETL stays in `etl/`" **still holds** for the pipeline's own code (W1). What's new: *your own* notebooks may now run as jobs and pipeline steps.

---

## Design

### What the owner asked for

1. Tables page: collapsible **Bronze / Silver / Gold folders**.
2. **Pipelines** in their own sidebar tab.
3. Jobs under **folder headers, collapsed by default** (▸ / ▾).
4. A **SQL editor** tab that queries the tables with **Spark SQL**, plus a **"show CREATE statement"** button per table.
5. A **Notebooks** section: create `.ipynb` notebooks, run them like jobs, **chain notebooks (and jobs) into pipelines**.
6. The **basics of Databricks / Synapse**: workspace, catalog, SQL editor, workflows, compute status.
7. Notebooks stored in a **shared host folder**, not only inside Docker.
8. Every built-in job **readable as a notebook**, with an **icon** showing whether it can be opened as one.

### Decisions (approved 2026-12-06, don't re-open)

| # | Decision |
|---|---|
| W1 | **Job notebooks are view-only and generated from the code.** Each job's `.py` file is shown as notebook cells, so it always matches what runs. **Copy to workspace** writes an editable `.ipynb` into the shared folder. Jobs keep running the `.py` code; `run_pipeline.py` and the tests are untouched. |
| W2 | **The SQL editor is read-only.** It allows SELECT / WITH / SHOW / DESCRIBE / DESC / EXPLAIN / VALUES. Anything else is refused with: *"Only queries that read data run here (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN, VALUES). To change data, use a notebook."* |
| W3 | **A pipeline is an ordered list of steps** (job or notebook). Steps run one after another, and the pipeline stops at the first failure; later steps are recorded as `SKIPPED`. A whole pipeline takes **one queue slot**, so no other job runs between its steps. Each step keeps its own timeout. |
| W4 | **It runs on both machines, sized per profile.** `server-12g`: 1 core / 1g. `laptop-32g`: 4 cores / **1536m**. `auto` derives the size. Interactive sessions start on first use and stop after 20 idle minutes. *(Changed from the 3g first suggested for the laptop: 1536m is what fits beside a running job inside Docker Desktop's 20 GB without tripping the existing memory check.)* |
| W5 | **Interactive Spark runs in local mode** (`local[N]`), never on the cluster. One executor takes 7g of the laptop worker's 9g (3g of the server's 4g), so a second app on the cluster would block jobs or wait behind them. **Notebooks run as jobs or pipeline steps use the cluster**, like every job. The switch is `FINAIMINE_SPARK_ROLE=interactive`. |
| W6 | **JupyterLab is the notebook editor.** It runs as the `finaimine-workspace` container (same image) on **8888**. The app embeds it in an iframe, with "Open in new tab ↗" beside it, and it uses the app's password (`JOBRUNNER_PASSWORD`, hashed at start-up). |
| W7 | **The SQL engine is a dedicated IPython kernel** that the app manages through `jupyter_client.AsyncKernelManager`. That gives Cancel (interrupt), a real process kill on idle (the JVM's memory is freed) and a restart after a crash. The code that runs inside the kernel lives in `workspace/sql_kernel.py`. |
| W8 | **Tables are named the Databricks way:** `bronze.prices`, `silver.news`, `gold.stock_features`, from the `TABLE_PATHS` key split at the first `_`. They are registered as external Delta tables in the SQL kernel and in every notebook session. |
| W9 | **CREATE statements are built from the Delta log with `deltalake`** in the web process (no Spark), so they work even when the SQL engine is stopped. |
| W10 | **The shared notebook folder** is `FINAIMINE_NOTEBOOKS_DIR`: Windows `C:/FinAiMine/notebooks`, Linux `/DATA/FinAiMine/notebooks`. If it is empty, the repo's `notebooks/` folder is used. It is mounted at `/data/notebooks` in every container. A step points at its notebook by **relative path**; a step whose notebook has gone shows "missing" and fails with `notebook not found: <path>`. |
| W11 | **Notebooks run through papermill:** `flock … python -m papermill <nb> <state>/notebook_runs/<run_id>.ipynb --cwd <nb dir> --log-output --no-progress-bar -r key value …`. The executed notebook is saved and shown on the run page. |

### Non-goals

Multi-user or permissions · Git integration · co-editing · creating or resizing clusters · DAG pipelines or parallel steps · writes from the SQL editor · charts in the SQL editor · our own notebook editor · renaming, deleting or uploading notebooks in the app (JupyterLab does all three) · lineage · alerts.

### What it looks like

The theme tokens and component rules are NEW_PLAN_03's, unchanged.

**Sidebar** (sections; each page passes its section link as `active`, as today):
```
◆ FINAIMINE · WORKSPACE                  Spark ● 1 worker · 12 cores   SQL ○ stopped   Queue 0   ⏻
───────────────┬──────────────────────────────────────────────────────────────────────────────
 WORKSPACE     │
  Notebooks    │
 DATA          │
  Tables       │
  SQL editor   │
 WORKFLOWS     │
  Pipelines    │
  Jobs         │
  Runs         │
  Schedules    │
 COMPUTE       │
  Cluster ↗    │
  History ↗    │
  Settings     │
```

**Jobs** (the Pipelines group moves to its own tab; every group starts collapsed, and its header still shows what's inside):
```
 ▸ INGEST        5 jobs · ⟳ 1 running · ✗ 1 failed
 ▾ TRANSFORM     2 jobs
     ○ Build Silver tables   📓   never   —   —        ▶
     ○ Build Gold tables     📓   never   —   —        ▶
 ▸ CHECKS        3 jobs
```
- **📓** (`static/notebook.svg`, gold): the job opens as a notebook. Tooltip "Open as notebook".
- **`{ }`** (`static/script.svg`, silver-dim): script only. Tooltip "Script only — view source".
- Both icons are links with an `aria-label`.

**Tables:** Bronze / Silver / Gold folders, collapsed by default. Each header shows `5 tables · newest change today 00:35 IST`. Each table row has **Preview · Schema · History · CREATE · Query ↗**. CREATE opens a panel with the statement and a **Copy** button.

**SQL editor** (`/sql`):
```
 Tables          │ SELECT ticker, date, close FROM silver.prices
 ▸ bronze (5)    │ WHERE ticker = 'TCS.NS' ORDER BY date DESC
 ▾ silver (4)    │
   ▸ prices      │ [▶ Run  Ctrl+Enter] [■ Cancel]  Limit [1000]  ⤓ CSV        Engine ● ready · local[4]
   ▸ news        │ ✓ 1,000 rows (more not shown) · 2.4 s
 ▸ gold (4)      │ ┌ ticker │ date       │ close ┐ …
                 │ ▸ History (last 50)
```

**Notebooks** (`/notebooks`): a folder tree of the shared folder. Each notebook row shows its modified time, last run status and the actions **Open · ▶ Run as job · + Add to pipeline · ≡ Runs**. The toolbar has **New notebook** and **New folder**. **Open** = `/notebooks/open?path=…`, a page with JupyterLab in an iframe at `lab/tree/<path>`.

**Pipelines** (`/pipelines`): **Built-in** (the three `run_pipeline.py` pipelines, the same rows as today) and **Your pipelines**. The editor holds a name, a description and ordered steps: kind, target, parameters (`key=value` lines), timeout, and the buttons ↑ ↓ ✕ / + Add step (submit buttons, no JS). A run shows its steps as chips: `✓ Prices → ✓ Silver → ⟳ my_features.ipynb → ◌ Gold`.

---

## Global Constraints

- Python 3.12. The image pins `pandas<3`, `numpy<2`, `pyarrow<26` (`docker/constraints.txt`); new dependencies must install under those pins.
- **No `import pyspark` at module level anywhere under `jobrunner/` or in `workspace/catalog.py`.** Spark code lives in `workspace/sql_kernel.py`, `workspace/notebook_helpers.py` and inside `register_tables`.
- No Node build and no CDN. JS goes in `jobrunner/static/app.js` only; the CSP stays strict: no inline scripts or styles, no `eval`.
- Every POST needs the CSRF token. Every notebook path from a form or URL goes through `notebooks.resolve_notebook`. Run parameters reach child processes only as argv items, never through a shell.
- **New env names:**
  - `FINAIMINE_NOTEBOOKS_DIR` (host folder)
  - `FINAIMINE_SPARK_ROLE` (`job` | `interactive`, default `job`)
  - `INTERACTIVE_SPARK_CORES`, `INTERACTIVE_SPARK_MEMORY`, `INTERACTIVE_SPARK_UI_PORT` (default `4041`)
  - `SPARK_SQL_WAREHOUSE_DIR`
  - `JOBRUNNER_NOTEBOOKS_DIR` (default `/data/notebooks`)
  - `JOBRUNNER_SQL_IDLE_MIN` (default `20`), `JOBRUNNER_SQL_TIMEOUT_S` (default `300`), `JOBRUNNER_SQL_MAX_ROWS` (default `1000`)
- **Ports:** app **8090**, JupyterLab **8888**, live Spark job UI 9040 (unchanged). Jupyter URL = `http://${SERVER_HOST}:8888`.
- **Notebook parameters:** keys match `^[A-Za-z_]\w{0,40}$`; values are at most 500 characters with no NUL; at most 20 per run.
- **Timeouts:** default notebook timeout 60 min; step timeouts 1–600 min.
- Times are stored in UTC ISO-8601 and shown in IST (unchanged).
- **Running the tests:**
  - On Windows: `.\.venv\Scripts\python -m pytest -q`. Tests that need `flock` or process groups are skipped there.
  - In the image, from `deploy/casaos`: `docker compose build`, then `docker compose run --rm --no-deps finaimine-jobs python -m pytest -q <path>`.

## Review Focus

1. **A notebook renamed or moved in JupyterLab after it was put in a pipeline or schedule.** The step fails with `notebook not found: <path>`, the pipeline page shows `⚠ missing`, and nothing crashes. *(Task 5 `test_missing_notebook_step_fails_clearly`, Task 7 `test_pipeline_list_marks_missing_notebook`)*
2. **The SQL kernel dies mid-query** (out of memory, killed). The query shows "The SQL engine stopped unexpectedly. Run the query again to restart it.", the pill shows *stopped*, and the next query restarts the engine. *(Task 8 `test_dead_kernel_reports_and_restarts`)*
3. **Two browser tabs run SQL at once.** The second gets HTTP 409 "A query is already running." immediately, never a hang. *(Task 8 `test_second_query_while_busy_is_409`)*
4. **The container restarts in the middle of a pipeline.** The parent run and the running step both show `Failed` with "interrupted by restart", and new runs still work. *(Task 5 `test_mark_interrupted_fails_pipeline_and_step`)*
5. **Notebook paths with spaces and non-ASCII letters** (`My work/Ölpreis analyse.ipynb`) open, run and can be added to pipelines; the iframe URL is percent-encoded. *(Task 6 `test_unicode_notebook_path_round_trips`)*

---

## File map

| File | Responsibility |
|---|---|
| `workspace/catalog.py` | Layer and SQL names for `TABLE_PATHS` keys; `register_tables(spark)` |
| `workspace/notebook_helpers.py` | The lazy `spark` and the `%%sql` magic for notebooks (loaded by the IPython startup file) |
| `workspace/jupyter_config.py` | Pure function: JupyterLab server settings from env (password hash, CSP, culling) |
| `workspace/sql_kernel.py` | Code that runs **inside** the SQL kernel: session, query → JSON payload |
| `workspace/examples/Getting started.ipynb` | Seeded into an empty notebooks folder |
| `docker/jupyter_server_config.py`, `docker/ipython_startup.py` | Thin wrappers that apply the two modules above |
| `jobrunner/pages/__init__.py` | `Web` context passed to per-feature route modules |
| `jobrunner/pages/{catalog,notebooks,pipelines,sql,job_notebooks}.py` | Routes for each feature (`register(app, web)`) |
| `jobrunner/targets.py` | Run targets `<job>` / `pipeline:<id>` / `notebook:<path>`: resolve, validate, argv |
| `jobrunner/notebooks.py` | Safe paths, folder tree, create and copy notebooks, seed |
| `jobrunner/nbrender.py` | Notebook → safe HTML cells |
| `jobrunner/notebook_view.py` | Job `.py` → notebook cells |
| `jobrunner/pipelines.py` | Pipeline editor form parsing, step actions, validation |
| `jobrunner/sql_engine.py` | Read-only guard, kernel lifecycle, query state, result cache |
| `jobrunner/db.py` | + migration v1, pipelines, steps, query history |
| `jobrunner/runner.py` | + targets, pipeline execution |
| `jobrunner/tables.py` | + layers, schema, history, CREATE statement |

---

## Task 0: This plan in the repo

- [x] **Step 1:** Add this file and link it in the README's docs table (the row next to `NEW_PLAN_03`).
- [x] **Step 2: Commit**
```bash
git add docs/NEW_PLAN_04_WORKSPACE.md README.md
git commit -m "docs: NEW_PLAN_04 workspace plan (notebooks, SQL, catalog, pipelines)"
```

---

## Task 1: Navigation sections, folder groups, Pipelines tab (built-in)

**Files:**
- Create: `workspace/__init__.py`, `workspace/catalog.py`, `jobrunner/pages/__init__.py`, `jobrunner/pages/pipelines.py`, `jobrunner/templates/pipelines.html`, `jobrunner/templates/partials/job_table.html`, `tests/workspace/__init__.py`, `tests/workspace/test_catalog.py`, `tests/jobrunner/test_web_folders.py`
- Modify: `jobrunner/main.py` (NAV, `job_groups`, run/cancel return the table), `jobrunner/jobs.py`, `jobrunner/tables.py`, `jobrunner/templates/{base,jobs,tables}.html`, delete `partials/job_rows.html` (replaced by `job_table.html`), `jobrunner/static/{app.js,theme.css}`

**Interfaces:**
- Produces:
  - `workspace.catalog.LAYERS = ("bronze", "silver", "gold")`
  - `layer_of(key: str) -> str` (`"bronze_prices"` → `"bronze"`, ValueError for an unknown prefix)
  - `sql_name(key: str) -> str` (`"gold_stock_features"` → `"gold.stock_features"`)
  - `jobrunner.jobs.PIPELINE_GROUP = "Pipelines"`
  - `@dataclass JobGroup(name: str, slug: str, rows: List[Tuple[JobSpec, Optional[RunRow]]], running: int, failed: int)`
  - `group_jobs(specs: Sequence[JobSpec], last: Mapping[str, RunRow]) -> List[JobGroup]`: `running` counts QUEUED/RUNNING last runs; `failed` counts FAILED/TIMED_OUT last runs
  - `jobrunner.tables.TableInfo` gains `layer: str = ""` and `sql_name: str = ""`
  - `@dataclass LayerGroup(name: str, tables: List[TableInfo], newest_commit_utc: Optional[str])`
  - `tables_by_layer(infos: List[TableInfo]) -> List[LayerGroup]`: always three groups, in `LAYERS` order
  - `jobrunner.pages.Web`, a dataclass with `settings, db, queue, scheduler, render, templates` (Task 8 adds `sql_engine`)
  - every page module exposes `register(app: FastAPI, web: Web) -> None`
- Markup contract, used by app.js and later pages:
  - a folder is any element with `data-folder="<page>:<id>"`, containing a `button.folder-toggle[aria-expanded]`
  - CSS hides a closed folder's body: `tbody.folder:not(.is-open) > tr:not(.folder-head)` and `.folder:not(.is-open) > .folder-body`

- [x] **Step 1: Write the failing tests**

```python
# tests/workspace/test_catalog.py
import pytest
from workspace import catalog

@pytest.mark.parametrize("key, layer, name", [
    ("bronze_prices", "bronze", "bronze.prices"),
    ("silver_mutual_funds", "silver", "silver.mutual_funds"),
    ("gold_stock_features", "gold", "gold.stock_features"),
])
def test_layer_and_sql_name(key, layer, name):
    assert (catalog.layer_of(key), catalog.sql_name(key)) == (layer, name)

def test_unknown_layer_is_rejected():
    with pytest.raises(ValueError):
        catalog.layer_of("platinum_x")
```

```python
# tests/jobrunner/test_web_folders.py  (uses the logged_in fixture)
def test_jobs_page_has_no_pipelines_group(logged_in):
    page = logged_in.get("/").text
    assert "Prices (yfinance)" in page and "Full pipeline (incremental)" not in page

def test_pipelines_page_lists_builtin_pipelines(logged_in):
    page = logged_in.get("/pipelines").text
    for title in ("Full pipeline (incremental)", "Full pipeline + train models", "Backfill 5 years"):
        assert title in page

def test_job_groups_render_as_closed_folders(logged_in):
    page = logged_in.get("/").text
    for slug in ("ingest", "transform", "model", "checks", "maintenance"):
        assert f'data-folder="jobs:{slug}"' in page
    assert page.count('class="folder-toggle" aria-expanded="false"') == 5

def test_folder_summary_counts_running_and_failed(logged_in, db):
    # insert_run helper: RunRow(..., status="RUNNING") for ingest_prices and status="FAILED" for ingest_news
    ...
    assert "5 jobs · ⟳ 1 running · ✗ 1 failed" in logged_in.get("/").text

def test_jobs_partial_renders_whole_table_for_polling(logged_in):
    body = logged_in.get("/partials/jobs").text
    assert body.lstrip().startswith("<thead") and 'data-folder="jobs:checks"' in body

def test_run_from_pipelines_page_returns_pipeline_table(logged_in):
    r = logged_in.post("/jobs/pipeline_daily/run?view=pipelines",
                       headers={"X-CSRF-Token": logged_in.csrf, "HX-Request": "true"})
    assert r.status_code == 200 and "Backfill 5 years" in r.text and "Prices (yfinance)" not in r.text

def test_tables_page_groups_tables_by_layer(logged_in):
    page = logged_in.get("/tables").text
    for layer, count in (("bronze", 5), ("silver", 4), ("gold", 4)):
        assert f'data-folder="tables:{layer}"' in page and f"{count} tables" in page

def test_sidebar_has_sections(logged_in):
    page = logged_in.get("/").text
    for label in ("Data", "Workflows", "Compute"):
        assert f'<div class="nav-label">{label}</div>' in page
    assert 'href="/pipelines"' in page
```

- [x] **Step 2: Run them to see them fail**

Run: `.\.venv\Scripts\python -m pytest tests/workspace/test_catalog.py tests/jobrunner/test_web_folders.py -q`
Expected: FAIL (ImportError for `workspace`; Pipelines group still on the Jobs page)

- [x] **Step 3: Implement**
  - `workspace/catalog.py`: only the naming functions in this task (no pyspark import).
  - `group_jobs` goes in `jobs.py`. The slug is `group.lower()`; the summary text appears only when the count is non-zero: `"{n} jobs"`, `" · ⟳ {running} running"`, `" · ✗ {failed} failed"`.
  - `main.py`: build `NAV` in `create_app` as a list of `(section, [(href, label, external)])`:
    - Data: Tables
    - Workflows: Pipelines, Jobs, Runs, Schedules
    - Compute: Cluster ↗, History ↗, Settings
    - Tasks 6 and 8 add Workspace/Notebooks and Data/SQL editor
  - `base.html` loops over the sections and changes the brand sub-text to `· WORKSPACE`.
  - `partials/job_table.html` renders `<thead>` plus one `<tbody class="folder" data-folder="jobs:{slug}">` per group. The group's first row is `<tr class="folder-head">` with the toggle button (`▸`/`▾` via CSS on `[aria-expanded]`) and the summary.
  - `jobs.html` and `pipelines.html` wrap that partial in `<table id="job-table" class="table jobs" data-poll="/partials/jobs?view=…" data-poll-every="5000">`.
  - `POST /jobs/{id}/run` and `POST /runs/{id}/cancel` take `view: str = "jobs"` (`"jobs"` | `"pipelines"`, anything else → `"jobs"`) and return the table for that view when `HX-Target == "job-table"`. Every button in the partial uses `hx-target="#job-table"` and carries `?view=`.
  - `/pipelines` (`pages/pipelines.py`): the built-in pipelines only in this task, as one open folder that can't be collapsed.
  - `/tables`: one `<tbody class="folder" data-folder="tables:{layer}">` per `LayerGroup`, with `"{n} tables"` and `newest change {when} IST` in its header.
  - `app.js`:
    - `initFolders(root)` restores open folders from `localStorage["finaimine.folders"]` (a JSON list of `data-folder` ids). It runs on load and on `htmx:afterSwap`.
    - A click on `.folder-toggle` flips `is-open` on the closest `[data-folder]`, sets `aria-expanded` and saves.
    - **Poller fix:** skip the refresh only when `el.querySelector("details.options[open]")` or the focused element inside `el` is an `input`, `select` or `textarea`.
  - `theme.css`: `.folder-head`, `.folder-toggle`, the folder rules above, and `.nav-label` spacing. Only the existing theme tokens.

- [x] **Step 4: Run the whole job app suite**

Run: `.\.venv\Scripts\python -m pytest tests/jobrunner tests/workspace -q`
Expected: PASS

- [ ] **Step 5: Check by hand** with `uvicorn --factory jobrunner.main:create_app --port 8090` (set `JOBRUNNER_PASSWORD`, `JOBRUNNER_SECRET_KEY` and `JOBRUNNER_STATE_DIR` to a temp folder):
  - folders start closed
  - opening INGEST survives 10 s of polling
  - an open folder stays open after a reload
  - an open ⚙ Options form still pauses the polling

- [x] **Step 6: Commit**
```bash
git add workspace jobrunner tests/workspace tests/jobrunner/test_web_folders.py
git commit -m "feat(ui): sidebar sections, collapsible job and table folders, Pipelines tab"
```

---

## Task 2: Catalog extras — schema, history, CREATE statement

**Files:**
- Create: `jobrunner/pages/catalog.py`, `jobrunner/templates/partials/{table_schema,table_history,table_ddl}.html`, `tests/jobrunner/test_tables_ddl.py`
- Modify: `jobrunner/tables.py`, `jobrunner/main.py` (move the `/tables` routes into `pages/catalog.py`), `jobrunner/templates/tables.html`, `jobrunner/static/app.js`

**Interfaces:**
- Consumes: `workspace.catalog.sql_name`, `TableInfo`.
- Produces:
  - `@dataclass Column(name: str, type: str, nullable: bool, partition: bool)`
  - `@dataclass HistoryEntry(version: int, timestamp_utc: str, operation: str, parameters: str)`
  - `spark_type(delta_type: Union[str, dict]) -> str`
  - `table_schema(path: str) -> List[Column]`
  - `table_history(path: str, limit: int = 20) -> List[HistoryEntry]`
  - `create_statement(key: str, path: str) -> str`

  All of them read with `deltalake` (`DeltaTable.schema().to_json()`, `.metadata().partition_columns / .configuration / .description`, `.history(limit)`).
- Routes: `GET /tables/{name}/schema|history|ddl` → partial, or 404 "No such table" / "This table can't be read yet."

- [x] **Step 1: Write the failing tests** (build a real table in `tmp_path`):

```python
import decimal, pyarrow as pa
from deltalake import write_deltalake
from jobrunner import tables

def make_table(path):
    t = pa.table({
        "ticker": pa.array(["A"]), "n": pa.array([1], pa.int64()), "i": pa.array([1], pa.int32()),
        "s": pa.array([1], pa.int16()), "b": pa.array([1], pa.int8()), "f": pa.array([1.0], pa.float32()),
        "x": pa.array([1.0]), "ok": pa.array([True]), "dt": pa.array([1], pa.date32()),
        "ts": pa.array([1], pa.timestamp("us", tz="UTC")), "tsn": pa.array([1], pa.timestamp("us")),
        "dec": pa.array([decimal.Decimal("1.23")], pa.decimal128(10, 2)), "bin": pa.array([b"x"]),
        "arr": pa.array([[1]], pa.list_(pa.int64())), "m": pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64())),
        "st": pa.array([{"a": 1, "b": "x"}], pa.struct([("a", pa.int64()), ("b", pa.string())])),
        "my col": pa.array(["v"]),
    })
    write_deltalake(str(path), t, partition_by=["ticker"],
                    configuration={"delta.appendOnly": "false"}, description="it's demo")

def test_create_statement_is_exact(tmp_path):
    make_table(tmp_path / "prices")
    assert tables.create_statement("bronze_prices", str(tmp_path / "prices")) == (
        "CREATE TABLE IF NOT EXISTS bronze.prices (\n"
        "  ticker STRING,\n  n BIGINT,\n  i INT,\n  s SMALLINT,\n  b TINYINT,\n  f FLOAT,\n  x DOUBLE,\n"
        "  ok BOOLEAN,\n  dt DATE,\n  ts TIMESTAMP,\n  tsn TIMESTAMP_NTZ,\n  dec DECIMAL(10,2),\n  bin BINARY,\n"
        "  arr ARRAY<BIGINT>,\n  m MAP<STRING, BIGINT>,\n  st STRUCT<a: BIGINT, b: STRING>,\n  `my col` STRING\n"
        ")\nUSING DELTA\nPARTITIONED BY (ticker)\n"
        f"LOCATION '{tmp_path / 'prices'}'\n"
        "COMMENT 'it\\'s demo'\n"
        "TBLPROPERTIES (\n  'delta.appendOnly' = 'false'\n);"
    )

def test_schema_marks_partition_columns(tmp_path): ...   # ticker partition=True, n partition=False
def test_history_lists_versions_newest_first(tmp_path): ...  # after a 2nd append: [1, 0], operation "WRITE"
def test_ddl_endpoint_404_for_unknown_and_not_created(logged_in): ...
def test_ddl_endpoint_escapes_html(logged_in, monkeypatch, tmp_path): ...  # table description "<b>x</b>" shows as &lt;b&gt;
```

  On Windows the `LOCATION` in the test uses the same `str(path)` the function gets; there's no path rewriting.

- [x] **Step 2: Run them to see them fail** — `.\.venv\Scripts\python -m pytest tests/jobrunner/test_tables_ddl.py -q` → FAIL (no `create_statement`).
- [x] **Step 3: Implement**
  - **`spark_type` mapping:** string→STRING, long→BIGINT, integer→INT, short→SMALLINT, byte→TINYINT, float→FLOAT, double→DOUBLE, boolean→BOOLEAN, date→DATE, timestamp→TIMESTAMP, timestamp_ntz→TIMESTAMP_NTZ, `decimal(p,s)`→`DECIMAL(p,s)`, binary→BINARY, `{"type":"array"}`→`ARRAY<…>`, `map`→`MAP<k, v>`, `struct`→`STRUCT<a: T, b: T>`. An unknown type is upper-cased as is.
  - **Column names** are back-quoted unless they match `^[A-Za-z_][A-Za-z0-9_]*$`; `NOT NULL` is added when `nullable` is false.
  - **Strings:** single quotes and backslashes are escaped with a backslash.
  - **Omitted clauses:** `PARTITIONED BY`, `COMMENT` and `TBLPROPERTIES` are left out when empty.
  - **Tables page:** each existing table gets the buttons Schema / History / CREATE. They load into the preview row (`#preview-{name}`), and the CREATE panel has `<button data-copy="#ddl-{name}">Copy</button>`.
  - **`app.js` `[data-copy]`:** use `navigator.clipboard.writeText` when it exists. Otherwise (plain-http LAN pages have no clipboard API), select a temporary `<textarea>` and call `document.execCommand("copy")`. Toast "Copied".
- [x] **Step 4: Run** `.\.venv\Scripts\python -m pytest tests/jobrunner -q` → PASS.
- [x] **Step 5: Commit** — `git commit -m "feat(tables): schema, history and CREATE statement per table"`

---

## Task 3: Interactive Spark role and sizing

**Files:**
- Modify: `config/settings.py`, `config/spark_config.py`, `config/resources.py`, `docker/Dockerfile`, `tests/conftest.py` (`SETTINGS_ENV_VARS` + the new names), `tests/test_settings.py`, `tests/test_resources.py`, `workspace/catalog.py`
- Test: `tests/workspace/test_catalog.py`

**Interfaces:**
- Produces:
  - `config.settings`: `FINAIMINE_SPARK_ROLE`, `INTERACTIVE_SPARK_CORES`, `INTERACTIVE_SPARK_MEMORY`, `SPARK_SQL_WAREHOUSE_DIR`
  - when `FINAIMINE_SPARK_ROLE == "interactive"`: `SPARK_MASTER == f"local[{INTERACTIVE_SPARK_CORES}]"`, `SPARK_DRIVER_MEMORY == INTERACTIVE_SPARK_MEMORY`, `SPARK_UI_PORT == int(INTERACTIVE_SPARK_UI_PORT or 4041)`. Any `SPARK_MASTER` / `SPARK_DRIVER_MEMORY` in the env is ignored in this role.
  - `get_spark()` sets `spark.sql.warehouse.dir` to `SPARK_SQL_WAREHOUSE_DIR`. The default is `str(DELTA_WAREHOUSE_PATH)` for the `job` role (unchanged) and `<tempdir>/finaimine-spark-warehouse` for `interactive`.
  - `config.resources`: `SIZING_VARS` + `INTERACTIVE_SPARK_CORES`, `INTERACTIVE_SPARK_MEMORY`; `MEMORY_VARS` + `INTERACTIVE_SPARK_MEMORY`
  - `workspace.catalog.register_tables(spark, table_paths: Optional[Mapping[str, str]] = None) -> List[str]` returns the SQL names it registered in this call. It skips tables without `_delta_log`, and names it already registered in this session (a module-level set keyed by `id(spark)`).

- [x] **Step 1: Write the failing tests**

```python
# tests/test_settings.py
def test_interactive_role_runs_spark_locally(load_settings):
    s = load_settings({"FINAIMINE_SPARK_ROLE": "interactive", "INTERACTIVE_SPARK_CORES": "3",
                       "INTERACTIVE_SPARK_MEMORY": "2g", "SPARK_MASTER": "spark://x:7077",
                       "SPARK_DRIVER_MEMORY": "9g"})
    assert (s.SPARK_MASTER, s.SPARK_DRIVER_MEMORY, s.SPARK_UI_PORT) == ("local[3]", "2g", 4041)
    assert s.SPARK_SQL_WAREHOUSE_DIR.endswith("finaimine-spark-warehouse")

def test_job_role_keeps_the_cluster(load_settings):
    s = load_settings({"SPARK_MASTER": "spark://x:7077"})
    assert s.FINAIMINE_SPARK_ROLE == "job" and s.SPARK_MASTER == "spark://x:7077"
    assert s.SPARK_SQL_WAREHOUSE_DIR == str(s.DELTA_WAREHOUSE_PATH)

def test_unknown_role_is_rejected(load_settings):
    with pytest.raises(ValueError, match="FINAIMINE_SPARK_ROLE"):
        load_settings({"FINAIMINE_SPARK_ROLE": "driver"})
```

  In `tests/test_resources.py`, `plan()` takes two more values (`icores`, `imem`) and the expectations become:
```python
(SERVER,          plan("3",  "2560m", "2g",    "1g",    "512m", "6",  "1", "512m")),
(LAPTOP_DD,       plan("12", "7680m", "6g",    "2304m", "1g",   "24", "3", "1536m")),
(LAPTOP_LINUX,    plan("12", "8g",    "6400m", "2816m", "1g",   "24", "3", "1792m")),
(LAPTOP_DD_TODAY, plan("12", "1g",    "768m",  "1g",    "512m", "24", "3", "512m")),
# test_auto_plan_uses_the_given_budget_instead_of_measuring:
plan("4", "3584m", "2816m", "1g", "512m", "8", "1", "768m")
# profiles:
PROFILES["server-12g"] == plan("3", "4g", "3g", "1536m", "512m", "6", "1", "1g")
PROFILES["laptop-32g"] == plan("12", "9g", "7g", "3g", "1g", "24", "4", "1536m")
```
  Add `test_laptop_profile_fits_docker_desktop_with_an_interactive_session`: `r.resolve({}, {"FINAIMINE_PROFILE": "laptop-32g"}, LAPTOP_DD).warnings == []`.

```python
# tests/workspace/test_catalog.py
class FakeSpark:
    def __init__(self): self.calls = []
    def sql(self, q): self.calls.append(q)

def test_register_tables_creates_layers_and_existing_tables(tmp_path):
    (tmp_path / "p" / "_delta_log").mkdir(parents=True)
    spark = FakeSpark()
    names = catalog.register_tables(spark, {"bronze_prices": str(tmp_path / "p"), "gold_x": str(tmp_path / "nope")})
    assert names == ["bronze.prices"]
    assert spark.calls == ["CREATE DATABASE IF NOT EXISTS bronze", "CREATE DATABASE IF NOT EXISTS silver",
                           "CREATE DATABASE IF NOT EXISTS gold",
                           f"CREATE TABLE IF NOT EXISTS bronze.prices USING DELTA LOCATION '{tmp_path / 'p'}'"]
    assert catalog.register_tables(spark, {"bronze_prices": str(tmp_path / "p")}) == []  # already registered
```

- [x] **Step 2: Run them to see them fail** — `.\.venv\Scripts\python -m pytest tests/test_settings.py tests/test_resources.py tests/workspace -q` → FAIL.
- [x] **Step 3: Implement**
  - **`auto_plan`:** `interactive = max(512, min(3072, floor_to(memory_mib * 0.10, 256)))`, `worker = max(1024, floor_to(memory_mib - 3*daemon - 2*driver - interactive, 512))`, `INTERACTIVE_SPARK_CORES = max(1, cpus // 4)`.
  - **`_warnings`:** the "need" sum adds `INTERACTIVE_SPARK_MEMORY`.
  - **Dockerfile:** `ARG INTERACTIVE_SPARK_CORES=` and `ARG INTERACTIVE_SPARK_MEMORY=` after the app `COPY`, plus their lines in `build.env`.
  - **`register_tables`:** imports nothing from pyspark; the `LOCATION` quoting follows Task 2's rule.
- [x] **Step 4: Run** `.\.venv\Scripts\python -m pytest -q` → PASS (the whole suite: sizing touches the deploy tests too).
- [x] **Step 5: Commit** — `git commit -m "feat(config): interactive Spark role and sizing; register tables as bronze/silver/gold"`

---

## Task 4: Shared notebook folder and the JupyterLab container

**Files:**
- Create: `workspace/jupyter_config.py`, `workspace/notebook_helpers.py`, `docker/jupyter_server_config.py`, `docker/ipython_startup.py`, `tests/workspace/test_jupyter_config.py`, `tests/workspace/test_notebook_helpers.py`
- Modify: `deploy/casaos/docker-compose.yml`, `deploy/casaos/casaos-app.yml`, `deploy/casaos/.env.example`, `deploy/casaos/.env.windows.example`, `docker/Dockerfile`, `docker/entrypoint.sh`, `jobrunner/config.py`, `jobrunner/main.py` (CSP), `tests/test_deploy_files.py`, `requirements.txt`

**Interfaces:**
- Produces:
  - `workspace.jupyter_config.server_settings(env: Mapping[str, str]) -> dict` with keys `root_dir`, `hashed_password`, `csp`, `cull_idle_timeout` (1200), `cull_interval` (60), `cull_connected` (True), `use_atomic_writing` (False). It raises ValueError naming `JOBRUNNER_PASSWORD` when that is missing or shorter than 12 characters.
  - `workspace.notebook_helpers`: `session()` (cached `get_spark(required=True)` + `register_tables`), `LazySpark` (starts `session()` on first attribute access), `sql_magic(line: str, cell: str)` (`session().sql(cell).limit(int(line) if line.strip() else 1000).toPandas()`), `load_ipython_extension(ip)`
  - `jobrunner.config.Settings` gains `notebooks_dir: Path = Path("/data/notebooks")` plus the properties `jupyter_url` (`http://{server_host}:8888`) and `notebook_runs_dir` (`state_dir / "notebook_runs"`)
  - `jobrunner.main.csp_header(jupyter_url: str) -> str` = today's CSP + `; frame-src {jupyter_url}`

- [x] **Step 1: Write the failing tests**

```python
# tests/workspace/test_jupyter_config.py
from jupyter_server.auth import passwd_check
def test_settings_from_env():
    s = server_settings({"JOBRUNNER_PASSWORD": "a-long-password", "SERVER_HOST": "192.168.1.50"})
    assert s["csp"] == "frame-ancestors 'self' http://192.168.1.50:8090"
    assert passwd_check(s["hashed_password"], "a-long-password")
    assert (s["root_dir"], s["cull_idle_timeout"], s["cull_connected"]) == ("/data/notebooks", 1200, True)
def test_short_password_is_refused(): ...  # pytest.raises(ValueError, match="JOBRUNNER_PASSWORD")
```

```python
# tests/workspace/test_notebook_helpers.py  (no Spark: monkeypatch notebook_helpers._start)
def test_load_registers_spark_and_sql_magic(): ...    # fake ip: push() got "spark", register_magic_function got ("cell", "sql")
def test_lazy_spark_starts_once(monkeypatch): ...      # two attribute reads → _start called once
def test_sql_magic_limits_rows(monkeypatch): ...       # "%%sql 5" → fake df.limit(5).toPandas()
```

```python
# tests/test_deploy_files.py: update the constants and add
ALWAYS_ON = ["spark-master", "spark-worker", "spark-history", "finaimine-jobs", "finaimine-workspace"]
VOLUMES = [..., "/DATA/FinAiMine/notebooks:/data/notebooks"]
def test_workspace_runs_jupyter_with_interactive_spark():
    for compose in (MAIN, CASA):
        ws = compose["services"]["finaimine-workspace"]
        assert ws["ports"] == ["8888:8888"] and ws["environment"]["FINAIMINE_SPARK_ROLE"] == "interactive"
def test_notebooks_folder_is_mounted_everywhere(): ...  # MAIN volumes include "${FINAIMINE_NOTEBOOKS_DIR:-../../notebooks}:/data/notebooks"
# test_casaos_template_ships_no_password also checks finaimine-workspace
# the env-template tests: FINAIMINE_NOTEBOOKS_DIR == "/DATA/FinAiMine/notebooks" / "C:/FinAiMine/notebooks"

# tests/jobrunner/test_web.py
def test_csp_allows_framing_jupyter_only(logged_in):
    assert "frame-src http://localhost:8888" in logged_in.get("/").headers["Content-Security-Policy"]
```

- [x] **Step 2: Run them to see them fail** — `.\.venv\Scripts\python -m pytest tests/workspace tests/test_deploy_files.py tests/jobrunner/test_web.py -q` → FAIL.
- [x] **Step 3: Implement**
  - **Compose (`x-finaimine` anchor):** add the volume `${FINAIMINE_NOTEBOOKS_DIR:-../../notebooks}:/data/notebooks`.
  - **New service `finaimine-workspace`:** `<<: *finaimine`, `hostname: finaimine-workspace`, `command: ["jupyter", "lab", "--config=/app/docker/jupyter_server_config.py"]`. Environment: `FINAIMINE_SPARK_ROLE: interactive`, `DELTA_ENGINE: spark`, `DELTA_WAREHOUSE_PATH`, `ARTIFACTS_DIR`, `SPARK_EVENT_LOG_DIR`, `INTERACTIVE_SPARK_CORES: ${INTERACTIVE_SPARK_CORES:-}`, `INTERACTIVE_SPARK_MEMORY: ${INTERACTIVE_SPARK_MEMORY:-}`. Ports `["8888:8888"]`, `restart: unless-stopped`, healthcheck `curl -fsS http://localhost:8888/login`.
  - **`finaimine-jobs`** gets the same two `INTERACTIVE_*` lines; the SQL kernel needs them in Task 8.
  - **CasaOS file:** mirror all of this with literal values (`"1"`, `"1g"`, `JOBRUNNER_PASSWORD: ""`).
  - **`docker/jupyter_server_config.py`:** `s = server_settings(os.environ)`, then set:
    - `c.ServerApp.ip/port/open_browser/root_dir/allow_remote_access = True`
    - `c.IdentityProvider.token = ""`
    - `c.PasswordIdentityProvider.hashed_password` and `.password_required = True`
    - `c.ServerApp.tornado_settings = {"headers": {"Content-Security-Policy": s["csp"]}}`
    - `c.MappingKernelManager.cull_*`
    - `c.FileContentsManager.use_atomic_writing`
  - **`docker/ipython_startup.py`:** `from workspace.notebook_helpers import load_ipython_extension; load_ipython_extension(get_ipython())`.
  - **Dockerfile:** `ENV PYTHONPATH=/app`; after the app `COPY`, copy the startup file to `/home/app/.ipython/profile_default/startup/00-finaimine.py`, owned by `app`.
  - **`entrypoint.sh`:** `mkdir -p … /data/state/notebook_runs`.
  - **`.env` templates:** `FINAIMINE_NOTEBOOKS_DIR` with a "create it first" comment, plus `INTERACTIVE_SPARK_CORES=` and `INTERACTIVE_SPARK_MEMORY=` in the sizing block.
  - **`requirements.txt`:** pin `jupyter_client>=8`, `nbformat>=5.9`, `papermill>=2.6`, `bleach>=6`, `mistune>=3` (they arrive with JupyterLab today; the pins make them explicit).
- [x] **Step 4: Run** `.\.venv\Scripts\python -m pytest -q` → PASS.
- [ ] **Step 5: Check in Docker Desktop**
  - From `deploy/casaos`: `docker compose build; docker compose up -d`.
  - `http://localhost:8888` asks for the app password.
  - A new notebook saved in JupyterLab appears in `C:\FinAiMine\notebooks` in Explorer.
  - In a cell, `spark.range(3).count()` → 3, and `spark.sparkContext.master` → `local[4]`.
- [x] **Step 6: Commit** — `git commit -m "feat(workspace): JupyterLab container on the shared notebook folder, lazy spark and %%sql"`

---

## Task 5: DB migration, run targets and the pipeline runner

**Files:**
- Create: `jobrunner/targets.py`, `jobrunner/notebooks.py` (only `NotebookPathError` + `resolve_notebook` in this task), `tests/jobrunner/test_targets.py`, `tests/jobrunner/test_pipeline_runner.py`
- Modify: `jobrunner/db.py`, `jobrunner/jobs.py` (`flock_prefix`), `jobrunner/runner.py`, `jobrunner/scheduler.py`, `jobrunner/main.py` (titles via `targets.title_of`; `STATUS_LABELS["SKIPPED"] = ("↷", "Skipped", "st-cancelled")`; runs filter accepts any target), `tests/jobrunner/test_config_db.py`, `tests/jobrunner/test_scheduler.py`, `tests/jobrunner/conftest.py` (`FakeQueue` keeps its signature)

**Interfaces:**
- Produces (`db.py`):
  - `SCHEMA_VERSION = 1`; `RUN_STATUSES` + `"SKIPPED"`
  - `RunRow` + `parent_run_id: Optional[str] = None`, `step_index: Optional[int] = None`, `output_path: Optional[str] = None`, `spec: Optional[dict] = None` (column `spec_json`)
  - `@dataclass StepRow(kind: str, target: str, params: Dict[str, str], timeout_min: float)`
  - `@dataclass PipelineRow(id: int, name: str, description: str, created_at: str, updated_at: str)`
  - `@dataclass QueryRow(id: int, sql: str, started_at: str, duration_ms: int, row_count: Optional[int], error: Optional[str])`
  - `Db.list_runs(job_id=None, status=None, limit=50, offset=0, include_steps: bool = False)`, `Db.list_steps(parent_run_id: str) -> List[RunRow]` (by `step_index`)
  - `Db.list_pipelines() -> List[PipelineRow]`, `Db.get_pipeline(id) -> Optional[PipelineRow]`, `Db.get_steps(id) -> List[StepRow]`
  - `Db.save_pipeline(pipeline_id: Optional[int], name: str, description: str, steps: Sequence[StepRow]) -> int` (replaces all steps in one transaction), `Db.delete_pipeline(id) -> None`, `Db.schedules_for(target: str) -> List[ScheduleRow]`
  - `Db.add_query(sql, started_at, duration_ms, row_count, error) -> int` (keeps the newest 500), `Db.list_queries(limit=50) -> List[QueryRow]`
  - `last_run_per_job()` ignores step runs; `delete_runs_before()` returns log paths **and** output paths
- Produces (`notebooks.py`): `class NotebookPathError(ValueError)`, `resolve_notebook(root: Path, rel: str, must_exist: bool = True) -> Path`
- Produces (`targets.py`):
  - `NOTEBOOK_TIMEOUT_MIN = 60.0`
  - `@dataclass(frozen=True) Target(kind: str, ref: str, title: str, timeout_min: float)`
  - `parse(target: str) -> Tuple[str, str]`
  - `resolve(target: str, db: Db, settings: Settings) -> Target` (ValueError: `unknown job: x` / `unknown pipeline: 7` / `notebook not found: a.ipynb`)
  - `validate_target_params(target: Target, params: Mapping[str, str]) -> Dict[str, str]` (job → `jobs.validate_params`, notebook → `validate_notebook_params`, pipeline → must be empty)
  - `validate_notebook_params(params: Mapping[str, str]) -> Dict[str, str]`
  - `parse_params_text(text: str) -> Dict[str, str]` (`key=value` lines; blank lines skipped; a line without `=` → ValueError)
  - `child_argv(target: Target, params: Mapping[str, str], run_id: str, settings: Settings) -> List[str]`
  - `all_targets(db, settings) -> List[Tuple[str, List[Tuple[str, str]]]]` (optgroups "Jobs", "Built-in pipelines", "Your pipelines", "Notebooks")
  - `title_of(target: str, db, settings) -> str` (never raises)
- Produces (`jobs.py`): `flock_prefix(lock_path: Path, wait_s: int) -> List[str]` (reused by `build_argv`)
- Produces (`runner.py`): `RunQueue.enqueue(target: str, params, trigger) -> str` (job ids work as before); `RunQueue.current_step -> Optional[Tuple[int, int, str]]` (1-based step, total, step title)

- [x] **Step 1: Write the failing tests**

```python
# tests/jobrunner/test_config_db.py
def test_migrates_v0_database_without_losing_rows(tmp_path):
    # create the old SCHEMA by hand (copy the v0 SQL into the test), insert one run + one schedule
    db = Db(tmp_path / "old.db"); db.init()
    assert db.get_run("r1").status == "SUCCEEDED" and db.get_schedule(1).name == "s"
    with sqlite3.connect(tmp_path / "old.db") as c:
        assert c.execute("PRAGMA user_version").fetchone()[0] == 1
    db.update_run("r1", status="SKIPPED")              # the new CHECK accepts it

def test_save_pipeline_replaces_steps(db): ...           # save 3 steps, save again with 1 → get_steps == [that one]
def test_last_run_per_job_ignores_steps(db): ...         # a child run of ingest_prices doesn't show as its last run
def test_delete_runs_before_returns_output_files_too(db): ...
def test_mark_interrupted_fails_pipeline_and_step(db): ...  # parent and child RUNNING → both FAILED "interrupted by restart"
```

```python
# tests/jobrunner/test_targets.py  (runs on Windows)
@pytest.mark.parametrize("target, parsed", [
    ("ingest_prices", ("job", "ingest_prices")), ("pipeline:3", ("pipeline", "3")),
    ("notebook:My work/a b.ipynb", ("notebook", "My work/a b.ipynb"))])
def test_parse(target, parsed): ...
@pytest.mark.parametrize("bad", ["", "pipeline:", "pipeline:x", "notebook:", "other:1"])
def test_parse_rejects(bad): ...
@pytest.mark.parametrize("params", [{"1x": "a"}, {"a-b": "a"}, {"k": "x\x00"}, {"k": "x" * 501},
                                    {f"k{i}": "v" for i in range(21)}])
def test_bad_notebook_params_rejected(params): ...
def test_notebook_argv(settings, tmp_path):
    # settings with notebooks_dir=tmp_path/"nb"; nb/"a b.ipynb" exists
    argv = targets.child_argv(t, {"ticker": "TCS.NS"}, "run1", settings)
    assert argv[argv.index("python"):] == ["python", "-m", "papermill", str(nb / "a b.ipynb"),
        str(settings.notebook_runs_dir / "run1.ipynb"), "--cwd", str(nb), "--log-output",
        "--no-progress-bar", "-r", "ticker", "TCS.NS"]
    assert argv[:2] == ["flock", "--wait"]
def test_pipeline_target_takes_no_params(...): ...
def test_empty_pipeline_cannot_be_queued(...): ...        # RunQueue.enqueue("pipeline:1", ...) → ValueError "pipeline has no steps"
@pytest.mark.parametrize("rel", ["../x.ipynb", "/etc/x.ipynb", "C:/x.ipynb", "a/../../x.ipynb", "x.py", ""])
def test_resolve_notebook_rejects(tmp_path, rel): ...     # NotebookPathError
def test_resolve_notebook_rejects_symlink_escape(tmp_path): ...  # skip if os.symlink isn't allowed
```

```python
# tests/jobrunner/test_pipeline_runner.py  (same skip rule and FAKE jobs as test_runner.py)
async def test_pipeline_steps_run_in_order(queue, db): ...      # hello, hello → parent SUCCEEDED; steps [0,1]; steps[1].started_at >= steps[0].finished_at
async def test_failed_step_skips_the_rest(queue, db): ...       # hello, fail3, hello → [SUCCEEDED, FAILED, SKIPPED]; parent message "step 2 (Fail) failed"
async def test_cancel_pipeline_mid_step(queue, db): ...         # sleepy, hello; cancel(parent) → [CANCELLED, SKIPPED], parent CANCELLED
async def test_cancel_by_step_id_cancels_pipeline(queue, db): ...
async def test_no_job_runs_between_pipeline_steps(queue, db): ...  # job queued after the pipeline starts only after the parent finishes
async def test_queued_pipeline_uses_its_snapshot(queue, db): ...   # edit steps while queued → the run uses the old steps
async def test_missing_notebook_step_fails_clearly(queue, db, settings): ...  # file deleted after enqueue → step FAILED "notebook not found: gone.ipynb", the rest SKIPPED
```

- [x] **Step 2: Run them to see them fail**
  - Windows: `.\.venv\Scripts\python -m pytest tests/jobrunner/test_targets.py tests/jobrunner/test_config_db.py -q` → FAIL.
  - The pipeline runner tests run in the container (Global Constraints).
- [x] **Step 3: Implement**
  - **Migration:** `init()` creates the v0 tables `IF NOT EXISTS`, then applies each migration whose number is above `PRAGMA user_version`, inside `BEGIN … COMMIT`. v1 does this:
    1. creates `runs_v1` with the new columns and the `SKIPPED` CHECK, copies the rows, drops `runs`, renames `runs_v1`
    2. recreates `idx_runs_job_queued` and adds `idx_runs_parent`
    3. creates `pipelines`, `pipeline_steps`, `query_history`
    4. sets `user_version = 1`
  - **Enqueue:**
    - a notebook run stores `output_path` when it is queued
    - a pipeline run stores `spec = {"pipeline_id", "name", "steps": [{"kind", "target", "params", "timeout_min", "title"}]}`, with every step's params validated at that moment
  - **Runner split:** `_run_child(run, argv, timeout_min) -> str` does today's body of `_execute` (log header and footer, statuses, exit codes) and returns the final status.
  - **`_execute_pipeline`:**
    - creates each child run row when its step starts (`job_id` = the step target, `trigger` = the parent's, `parent_run_id`, `step_index`)
    - writes `# step 2/3 Build Silver tables → run <child>` lines to the parent's log
    - on a non-`SUCCEEDED` step, inserts `SKIPPED` rows for the remaining steps; the parent becomes `CANCELLED` if the step was cancelled, else `FAILED` with `step {n} ({title}) {failed|timed out}`
    - a step whose target no longer resolves is recorded `FAILED` with the resolve error and never started
  - **Cancel:** `cancel(id)` on the parent or on the current child flags the parent and terminates the current process.
  - **Scheduler:** `upsert`, `_register`, `_fire` and `run_now` use `targets.resolve` + `validate_target_params`.
- [ ] **Step 4: Run**
  - Windows: `.\.venv\Scripts\python -m pytest tests/jobrunner -q` → PASS.
  - Container: `docker compose run --rm --no-deps finaimine-jobs python -m pytest tests/jobrunner -q` → PASS.
- [x] **Step 5: Commit** — `git commit -m "feat(runner): run targets, pipeline runs with skipped steps, DB migration v1"`

---

## Task 6: Notebooks page and notebook runs

**Files:**
- Create: `jobrunner/nbrender.py`, `jobrunner/pages/notebooks.py`, `jobrunner/templates/{notebooks,notebook_open}.html`, `jobrunner/templates/partials/{notebook_tree,notebook_cells}.html`, `workspace/examples/Getting started.ipynb`, `tests/jobrunner/test_notebooks.py`, `tests/jobrunner/test_nbrender.py`, `tests/jobrunner/test_web_notebooks.py`
- Modify: `jobrunner/notebooks.py`, `jobrunner/main.py` (NAV Workspace/Notebooks, seed on start, `/runs/{id}/output`), `jobrunner/templates/run_detail.html`, `jobrunner/static/theme.css`

**Interfaces:**
- Consumes: `resolve_notebook`, `targets.parse_params_text`, `RunQueue.enqueue("notebook:<rel>", …)`, `Settings.jupyter_url`, `Settings.notebooks_dir`.
- Produces (`notebooks.py`):
  - `@dataclass NotebookEntry(rel: str, name: str, modified_utc: str, size: int)`
  - `@dataclass Folder(rel: str, name: str, folders: List["Folder"], notebooks: List[NotebookEntry])`
  - `tree(root: Path) -> Folder` (skips dot-folders and `.ipynb_checkpoints`; folders before notebooks; sorted case-insensitively)
  - `all_folders(root: Path) -> List[str]`
  - `create_notebook(root: Path, folder_rel: str, name: str) -> str`
  - `create_folder(root: Path, parent_rel: str, name: str) -> str` (both validate names with `^[\w][\w .()\-]{0,80}$` and raise ValueError "already exists")
  - `copy_into(root: Path, folder_rel: str, filename: str, nb: dict) -> str` (adds `-2`, `-3` … before `.ipynb` when the name is taken)
  - `seed(root: Path, example: Path) -> bool` (copies only when the folder has no `.ipynb`)
  - `new_notebook_json(title: str) -> dict`
- Produces (`nbrender.py`): `@dataclass RenderedCell(kind: str, html: Markup, outputs: List[Markup], execution_count: Optional[int])`, `render_notebook(nb: dict, with_outputs: bool = True) -> List[RenderedCell]`
- Routes:
  - `GET /notebooks`
  - `POST /notebooks/new` (folder, name → 303 to the open page)
  - `POST /notebooks/folders`
  - `GET /notebooks/open?path=`
  - `POST /notebooks/run` (path, params text → HX toast, else 303 to the run)
  - `GET /runs/{id}/output`

- [x] **Step 1: Write the failing tests**

```python
# test_nbrender.py
def test_markdown_script_and_handlers_are_removed():
    cells = render_notebook(nb_with(markdown="hi <script>alert(1)</script> <img src=x onerror=alert(2)>"))
    assert "<script" not in cells[0].html and "onerror" not in cells[0].html and "alert" not in cells[0].html
def test_html_output_keeps_tables_drops_scripts_and_styles():
    out = render_notebook(nb_with(html="<style>.a{}</style><script>x()</script><table><tr><td>1</td></tr></table>"))
    html = out[0].outputs[0]
    assert "<table>" in html and "<script" not in html and ".a{}" not in html and "x()" not in html
def test_code_is_escaped(): ...          # source "<b>" shows as &lt;b&gt;
def test_error_output_strips_ansi(): ...  # "\x1b[31mValueError\x1b[0m" → "ValueError"
def test_bad_png_is_dropped(): ...       # image/png "not base64!" → no <img>

# test_notebooks.py
def test_tree_lists_nested_and_skips_checkpoints(tmp_path): ...
def test_create_notebook_is_valid_nbformat(tmp_path): ...     # nbformat.validate(nbformat.read(...))
@pytest.mark.parametrize("name", ["../x", "a/b", "", ".hidden"])
def test_create_notebook_rejects_bad_names(tmp_path, name): ...
def test_copy_into_adds_suffix(tmp_path): ...                 # "a.ipynb", "a-2.ipynb", "a-3.ipynb"
def test_seed_only_into_empty_folder(tmp_path): ...

# test_web_notebooks.py  (settings with notebooks_dir=tmp_path/"nb", via dataclasses.replace)
def test_run_rejects_path_traversal_and_queues_nothing(logged_in, fake_queue):
    r = post_with_csrf(logged_in, "/notebooks/run", {"path": "../x.ipynb"})
    assert r.status_code == 400 and fake_queue.enqueued == []
def test_run_rejects_bad_param_names(logged_in, fake_queue): ...   # "ticker=TCS.NS\n1bad=x" → 400
def test_run_queues_notebook_target(logged_in, fake_queue):
    # a.ipynb exists; params "ticker=TCS.NS"
    assert fake_queue.enqueued == [("notebook:a.ipynb", {"ticker": "TCS.NS"}, "manual")]
def test_open_page_frames_jupyter(logged_in):
    assert 'src="http://localhost:8888/lab/tree/a.ipynb"' in logged_in.get("/notebooks/open?path=a.ipynb").text
def test_unicode_notebook_path_round_trips(logged_in, fake_queue):
    # "My work/Ölpreis analyse.ipynb": shown in the tree; iframe src ends with "/lab/tree/My%20work/%C3%96lpreis%20analyse.ipynb";
    # run queues "notebook:My work/Ölpreis analyse.ipynb"
def test_run_output_renders_executed_notebook(logged_in, db, tmp_path): ...  # RunRow with output_path → its text output shows
```

- [x] **Step 2: Run them to see them fail** — `.\.venv\Scripts\python -m pytest tests/jobrunner -q -k "notebook or nbrender"` → FAIL.
- [x] **Step 3: Implement**
  - **Markdown:** `mistune.html(src)`, then `bleach.clean(…, tags=MD_TAGS, attributes={"a": ["href", "title"]}, protocols=["http", "https", "mailto"], strip=True)`. `MD_TAGS` = p, h1–h6, ul, ol, li, code, pre, em, strong, a, blockquote, table, thead, tbody, tr, th, td, hr, br.
  - **HTML outputs:** first remove `<(script|style)\b[^>]*>.*?</\1>` (with `re.S | re.I`), then bleach with the table tags + div, span, b, i and only `colspan` / `rowspan` attributes.
  - **PNG outputs:** only data matching `^[A-Za-z0-9+/=\s]+$` becomes `<img src="data:image/png;base64,…" alt="">`.
  - **Tree:** each folder is a `[data-folder="nb:<rel>"]` div with a `.folder-body`. Each notebook row shows `fmt_when(modified)`, the status of the target's last run from `db.last_run_per_job()["notebook:<rel>"]`, and Open / ▶ / ≡ (`/runs?job=notebook:<rel>`).
  - **Open page:** `<iframe class="nb-frame" src="{{ jupyter_url }}/lab/tree/{{ rel|urlencode }}" title="JupyterLab">`, the "Open in new tab ↗" link and a ▶ Run as job form.
  - **Run page:** when `run.output_path` is set it gets the tabs Log | Notebook output. The output partial polls `hx-trigger="every 3s"` while the run is active and drops the trigger once it isn't.
  - **Seeding:** the lifespan seeds the notebooks folder from `workspace/examples/Getting started.ipynb`. The example covers `spark`, `%%sql SHOW TABLES IN gold` and a `parameters` cell.
- [x] **Step 4: Run** `.\.venv\Scripts\python -m pytest tests/jobrunner -q` → PASS.
- [ ] **Step 5: Check in Docker Desktop** (rebuild): create a notebook from the app, edit it in the iframe, then ▶ Run as job. The run shows in the Spark master UI (:9080), and its Notebook output tab shows the cell outputs.
- [x] **Step 6: Commit** — `git commit -m "feat(notebooks): workspace tree, create, run as job via papermill, rendered output"`

---

## Task 7: Pipelines tab — your pipelines

**Files:**
- Create: `jobrunner/pipelines.py`, `jobrunner/templates/pipeline_edit.html`, `jobrunner/templates/partials/{pipeline_steps,step_chips}.html`, `tests/jobrunner/test_pipelines.py`, `tests/jobrunner/test_web_pipelines.py`
- Modify: `jobrunner/pages/pipelines.py`, `jobrunner/templates/{pipelines,run_detail,schedules,runs,notebooks}.html`, `jobrunner/main.py` (schedules use `targets.all_targets`)

**Interfaces:**
- Consumes: `Db.save_pipeline / get_steps / list_pipelines / delete_pipeline / schedules_for / list_steps`, `StepRow`, `targets.resolve / validate_target_params / parse_params_text / all_targets`, `notebooks.resolve_notebook`.
- Produces (`pipelines.py`):
  - `steps_from_form(form: Mapping[str, str]) -> List[StepRow]`: fields `steps-{i}-kind|target|params|timeout`, ordered by `i`
  - `apply_action(steps: List[StepRow], action: str) -> List[StepRow]`: `add`, `up:{i}`, `down:{i}`, `remove:{i}`; a move past either end does nothing; `add` appends `StepRow("job", "ingest_prices", {}, 30)`
  - `validate_pipeline(name: str, steps: List[StepRow], db: Db, settings: Settings, pipeline_id: Optional[int] = None) -> List[StepRow]`. It raises ValueError for: a name that is empty, longer than 80 or duplicate (`"a pipeline called X already exists"`); no steps (`"add at least one step"`); a bad target or params (the resolve error); a timeout outside 1–600.
  - `step_state(step: StepRow, settings: Settings) -> str` → `"ok"` | `"missing"` (the notebook no longer exists)
- Routes:
  - `GET /pipelines/new`, `GET /pipelines/{id}`
  - `POST /pipelines` and `POST /pipelines/{id}`: `action` = `save` | `add` | `up:i` | `down:i` | `remove:i`. Every action except `save` re-renders the form unsaved.
  - `POST /pipelines/{id}/delete`: 400 `"used by schedule X"` while a schedule targets the pipeline
  - `POST /pipelines/{id}/run`
  - `POST /pipelines/{id}/steps` (append a notebook step; used by the Notebooks page's "+ Add to pipeline")

- [x] **Step 1: Write the failing tests**

```python
# test_pipelines.py
S = [StepRow("job", "ingest_prices", {}, 30), StepRow("job", "transform_silver", {}, 30)]
def test_apply_action_moves_and_removes():
    assert apply_action(S, "up:1") == [S[1], S[0]]
    assert apply_action(S, "down:1") == S and apply_action(S, "remove:0") == [S[1]]
    assert apply_action(S, "add")[-1] == StepRow("job", "ingest_prices", {}, 30)
def test_steps_from_form_orders_by_index(): ...
@pytest.mark.parametrize("timeout", ["0", "601", "abc"])
def test_bad_timeout_rejected(timeout): ...

# test_web_pipelines.py
def test_create_run_and_delete_pipeline(logged_in, db, fake_queue): ...  # 303; db.get_steps; run → enqueued [("pipeline:1", {}, "manual")]; delete → gone
def test_duplicate_name_is_400(logged_in): ...
def test_unknown_job_and_missing_notebook_are_400(logged_in): ...         # "unknown job: nope", "notebook not found: x.ipynb"
def test_pipeline_list_marks_missing_notebook(logged_in, db, settings): ...  # save with a.ipynb, delete the file → page shows "⚠ missing"
def test_cannot_delete_pipeline_used_by_schedule(logged_in, db): ...     # 400 "used by schedule Nightly"
def test_schedule_form_offers_pipelines_and_notebooks(logged_in, db): ... # <optgroup label="Your pipelines"> with value "pipeline:1"
def test_pipeline_run_page_lists_steps(logged_in, db): ...                # parent + 2 child rows → chips "✓ Prices (yfinance) → ↷ Build Silver tables"
```
  In `tests/jobrunner/test_scheduler.py`: `test_schedule_accepts_pipeline_target` and `test_schedule_rejects_unknown_target`, using the real `JobScheduler.upsert`.

- [x] **Step 2: Run them to see them fail** — `.\.venv\Scripts\python -m pytest tests/jobrunner -q -k pipeline` → FAIL.
- [x] **Step 3: Implement**
  - **Pipelines page:** "Your pipelines" table with name, step chips (`⚠ missing` on a missing notebook), last run status, and ▶ / Edit / ≡.
  - **Editor:** one row per step:
    - a kind `<select>`
    - a target `<select>` with Jobs or Notebooks optgroups (the server renders both and the kind chooses which is submitted; no JS needed — the target select's `name` is `steps-{i}-target-{kind}` and `steps_from_form` picks the one matching the kind)
    - a params textarea
    - a timeout input
    - the ↑ ↓ ✕ submit buttons
  - **Run page:** for a pipeline parent, the chips plus a steps table (status, duration, link to each step's run). A step's run page shows "Step 2 of 3 · ↑ <pipeline run>".
  - **Runs page:** top-level runs only (`include_steps=False`).
  - **Schedules:** the select uses `all_targets`; the tickers, period and skip_news fields stay as they are (validation refuses them for non-job targets).
  - **Notebooks page:** each notebook row gets "+ Add to pipeline" (`<details class="options">` holding a pipeline select).
- [x] **Step 4: Run** `.\.venv\Scripts\python -m pytest tests/jobrunner -q` → PASS.
- [ ] **Step 5: Check in Docker Desktop:**
  - build a pipeline Prices → a notebook → Build Silver and run it: ✓ ✓ ✓
  - put `raise ValueError("x")` in the notebook and run again: ✓ ✗ ↷
  - schedule it, then use Run now
- [x] **Step 6: Commit** — `git commit -m "feat(pipelines): build, run and schedule pipelines of jobs and notebooks"`

---

## Task 8: SQL editor

**Files:**
- Create: `jobrunner/sql_engine.py`, `workspace/sql_kernel.py`, `jobrunner/pages/sql.py`, `jobrunner/templates/sql.html`, `jobrunner/templates/partials/{sql_result,sql_tree,sql_history}.html`, `tests/jobrunner/test_sql_guard.py`, `tests/jobrunner/test_sql_engine.py`, `tests/jobrunner/test_web_sql.py`, `tests/workspace/test_sql_kernel.py`
- Modify: `jobrunner/main.py` (`create_app(…, sql_engine=None)`, lifespan start/stop, NAV Data/SQL editor, status bar pill), `jobrunner/config.py` (`sql_idle_min`, `sql_timeout_s`, `sql_max_rows` from `JOBRUNNER_SQL_*`), `jobrunner/pages/__init__.py` (`Web.sql_engine`), `jobrunner/templates/{tables,partials/status_bar}.html` (Query ↗ link, engine pill), `jobrunner/static/app.js`, `tests/test_spark_integration.py`, `tests/jobrunner/conftest.py` (`FakeSqlEngine` fixture)

**Interfaces:**
- Produces (`sql_engine.py`):
  - `READ_ONLY_MESSAGE` = the W2 sentence
  - `class ReadOnlyError(ValueError)`, `class EngineBusy(Exception)` (message "A query is already running."), `class KernelError(Exception)`
  - `split_statements(sql: str) -> List[str]`: strips `--` and `/* */` comments, splits on `;` outside `'…'`, `"…"` and `` `…` ``, drops empty pieces
  - `check_read_only(sql: str) -> List[str]`:
    - raises `ValueError("Nothing to run.")` when empty, and `ValueError("At most 20 statements at a time.")` beyond that
    - raises `ReadOnlyError(READ_ONLY_MESSAGE)` unless each statement's first keyword is SELECT / WITH / SHOW / DESCRIBE / DESC / EXPLAIN / VALUES
    - also raises it when a SELECT / WITH / VALUES statement contains INSERT, MERGE, UPDATE, DELETE, CREATE, DROP, ALTER, TRUNCATE or OVERWRITE as a bare word outside quotes
  - `@dataclass QueryResult(id: str, sql: str, status: str, started_at: str, duration_ms: Optional[int], columns: List[str], types: List[str], rows: List[List[Optional[str]]], truncated: bool, error: Optional[str])`. Status is `"starting" | "running" | "done" | "error" | "cancelled"`.
  - `class KernelLike(Protocol)`: `async start()`, `async execute(code: str, timeout_s: float) -> dict` (the payload; raises `KernelError(message)`), `async interrupt()`, `async shutdown()`, `is_alive() -> bool`
  - `class JupyterKernel(KernelLike)`, built on `AsyncKernelManager(kernel_name="python3")`:
    - env = `os.environ` + `FINAIMINE_SPARK_ROLE=interactive`, `cwd = settings.repo_dir`
    - collects `display_data` with the MIME type `application/vnd.finaimine.result+json`
    - an `error` reply → `KernelError(f"{ename}: {evalue}")`
  - `class SqlEngine(db: Db, settings: Settings, kernel_factory: Callable[[], KernelLike] = JupyterKernel factory)`:
    - `state: str`, one of `stopped|starting|ready|busy`
    - `async submit(sql: str, limit: int) -> str`: validates first (no kernel start on a bad query); `limit` is clamped to `1..settings.sql_max_rows`; raises `EngineBusy` while busy; the query runs as a background task
    - `get(qid) -> Optional[QueryResult]` (keeps the last 20)
    - `async cancel(qid) -> bool`
    - `async idle_check(now: float) -> None`
    - `async start()` / `async stop()`
  - the code sent to the kernel is `from workspace.sql_kernel import run as _fm_run\n_fm_run({sql!r}, {limit}, {qid!r})`
- Produces (`workspace/sql_kernel.py`):
  - `to_payload(pdf: "pd.DataFrame", types: List[str], limit: int) -> dict`: keys `columns, types, rows, truncated`; values become `None` or `str` (timestamps and dates `isoformat()`, bytes `hex()`, nested values `json.dumps(…, default=str)`)
  - `run_payload(sql: str, limit: int, group: str) -> dict`: session from `notebook_helpers.session()`, then `register_tables`, `setJobGroup(group, "FinAiMine SQL", True)`, then each statement in order; the result is the last statement that returns rows, fetched with `.limit(limit + 1).toPandas()`
  - `run(sql, limit, group) -> None` (displays the payload)
  - `warm_up() -> None`
- Routes:
  - `GET /sql?q=`
  - `POST /sql/run`: 400 for a guard error, 409 for `EngineBusy`; otherwise the result partial with `hx-get="/sql/results/{id}" hx-trigger="every 1s" hx-swap="outerHTML"` while it isn't finished
  - `GET /sql/results/{id}`, `POST /sql/cancel/{id}`
  - `GET /sql/results/{id}.csv`: shown rows only; cells starting with `= + - @` get a leading `'`
  - `GET /sql/history`
  - `GET /partials/sql-status`

- [x] **Step 1: Write the failing tests**

```python
# test_sql_guard.py
@pytest.mark.parametrize("sql, n", [
    ("SELECT 1", 1), ("  select * from bronze.prices;", 1), ("WITH a AS (SELECT 1) SELECT * FROM a", 1),
    ("SHOW TABLES IN gold", 1), ("SHOW CREATE TABLE bronze.prices", 1), ("DESCRIBE TABLE silver.news", 1),
    ("EXPLAIN SELECT 1", 1), ("VALUES (1)", 1), ("SELECT 'a;b' AS x", 1), ("-- c\nSELECT 1", 1),
    ("SELECT 'insert' AS x", 1), ("SELECT `delete` FROM t", 1), ("SELECT 1; SELECT 2", 2)])
def test_allowed(sql, n): assert len(check_read_only(sql)) == n

@pytest.mark.parametrize("sql", [
    "DROP TABLE bronze.prices", "INSERT INTO x VALUES (1)", "with x as (select 1) insert into y select * from x",
    "/* SELECT */ DELETE FROM x", "SELECT 1; DROP TABLE x", "MERGE INTO t USING s ON 1=1 WHEN MATCHED THEN DELETE",
    "CREATE TABLE x AS SELECT 1", "SET spark.sql.x=1", "CACHE TABLE x", "REFRESH TABLE x"])
def test_refused(sql):
    with pytest.raises(ReadOnlyError, match="use a notebook"): check_read_only(sql)

@pytest.mark.parametrize("sql", ["", "   ;  ", "-- only a comment"])
def test_nothing_to_run(sql): ...

# test_sql_engine.py  (FakeKernel: scripted payloads, records calls; anyio)
async def test_query_returns_rows_and_records_history(db, settings): ...
async def test_bad_query_never_starts_the_kernel(db, settings): ...
async def test_second_query_while_busy_is_409(...): ...       # EngineBusy on the engine; 409 + message from the route (test_web_sql)
async def test_cancel_interrupts_and_marks_cancelled(...): ...
async def test_timeout_interrupts_and_reports(...): ...        # error "Timed out after 300 s."
async def test_idle_engine_is_shut_down(...): ...              # idle_check(now=last_used + 20*60 + 1) → shutdown called, state "stopped"
async def test_dead_kernel_reports_and_restarts(...): ...      # is_alive False mid-query → error "The SQL engine stopped unexpectedly. Run the query again to restart it."; next submit starts again
async def test_kernel_error_is_shown_and_logged(...): ...      # KernelError("AnalysisException: …") → status error, db.list_queries()[0].error

# test_sql_kernel.py (no Spark)
def test_to_payload_stringifies_and_truncates(): ...           # 3 rows, limit 2 → truncated True, 2 rows; None stays None; date → "2026-12-06"; bytes → hex; nested → JSON

# test_web_sql.py
def test_run_refuses_writes(logged_in): ...                    # 400 contains "use a notebook"
def test_results_escape_html(logged_in, fake_sql): ...         # column "<b>" and value "<script>" are escaped
def test_csv_download_escapes_formulas(logged_in, fake_sql): ... # "=1+1" → "'=1+1"
def test_status_pill_shows_engine_state(logged_in, fake_sql): ...

# tests/test_spark_integration.py  (marker spark)
def test_sql_kernel_reads_a_registered_table(shared_tmp_dir, monkeypatch): ...  # write a small Delta table, TABLE_PATHS patched → run_payload("SELECT count(*) AS n FROM bronze.t", 10, "g")["rows"] == [["3"]]
```

- [x] **Step 2: Run them to see them fail** — `.\.venv\Scripts\python -m pytest tests/jobrunner -q -k sql; .\.venv\Scripts\python -m pytest tests/workspace -q` → FAIL.
- [x] **Step 3: Implement**
  - **Startup and idle:** the lifespan starts `sql_engine.start()`, which runs the idle loop: every 60 s, `idle_check(time.monotonic())`. The kernel starts on the first submit with `warm_up()` (a 180 s timeout); the state is `starting` until it returns.
  - **Interrupt and Cancel:** interrupt sends SIGINT. PySpark's handler cancels the running jobs, and the cell ends with `KeyboardInterrupt`, which means `cancelled`.
  - **Page:**
    - the tree: layers → tables → columns (from `table_schema`) using the folder markup. Clicking a table name inserts its `sql_name` at the cursor.
    - `<textarea id="sql-editor" name="sql">` prefilled from `q`, a limit input (default `settings.sql_max_rows`), and the Run / Cancel / CSV buttons
    - the history as a collapsed folder; clicking an entry loads its SQL
  - **`app.js`** on `#sql-editor`:
    - Tab inserts two spaces
    - Ctrl+Enter submits the form
    - on `htmx:configRequest` for the SQL form, if the textarea has a selection, the `sql` parameter becomes the selected text
  - **Tables page:** add the "Query ↗" link (`/sql?q=SELECT * FROM {sql_name} LIMIT 100`, URL-encoded).
- [ ] **Step 4: Run**
  - Windows: `.\.venv\Scripts\python -m pytest -q` → PASS.
  - Container: `docker compose run --rm --no-deps finaimine-jobs python -m pytest -m spark tests/test_spark_integration.py -q` → PASS. The Spark cluster must be up for the other spark tests.
- [ ] **Step 5: Check in Docker Desktop:**
  - the first query shows "starting", then `SELECT count(*) FROM bronze.prices` returns the row count
  - `DROP TABLE bronze.prices` is refused
  - Cancel stops `SELECT count(*) FROM bronze.prices a CROSS JOIN bronze.prices b`
  - CSV downloads
  - after 20 idle minutes the pill shows "stopped" and `docker stats finaimine-finaimine-jobs-1` shows the memory drop
- [x] **Step 6: Commit** — `git commit -m "feat(sql): read-only Spark SQL editor on a managed kernel with idle stop and cancel"`

---

## Task 9: Jobs readable as notebooks

**Files:**
- Create: `jobrunner/notebook_view.py`, `jobrunner/pages/job_notebooks.py`, `jobrunner/templates/job_notebook.html`, `jobrunner/static/notebook.svg`, `jobrunner/static/script.svg`, `tests/jobrunner/test_notebook_view.py`
- Modify: `jobrunner/templates/partials/job_table.html`, `jobrunner/main.py` (pass the notebook info to the job table), `jobrunner/static/theme.css`

**Interfaces:**
- Consumes: `JobSpec`, `nbrender.render_notebook(nb, with_outputs=False)`, `notebooks.copy_into`.
- Produces:
  - `@dataclass JobNotebook(convertible: bool, source: Optional[Path], reason: str)`
  - `source_path(spec: JobSpec, repo_dir: Path) -> Optional[Path]`: `python -m a.b` → `a/b.py`; `python x.py` → `x.py`
  - `inspect_job(spec: JobSpec, repo_dir: Path) -> JobNotebook`. The `reason` is `""`, `"source file not found"`, `"the source doesn't parse"` or `"no __main__ block to run"`; results are cached per `(path, mtime)`.
  - `split_cells(source: str) -> List[Tuple[str, str]]`: a list of `("markdown" | "code", text)`
  - `job_to_notebook(spec: JobSpec, repo_dir: Path) -> dict`: nbformat v4 with a python3 kernelspec; raises ValueError when the job isn't convertible
- Routes:
  - `GET /jobs/{id}/notebook`: the read-only cells, or the plain source with the reason
  - `GET /jobs/{id}/notebook.ipynb`: `application/x-ipynb+json`, sent as an attachment
  - `POST /jobs/{id}/notebook/copy`: 303 to `/notebooks/open?path=Jobs%20(copies)/<id>.ipynb`
- **Cell rules for `split_cells`:**
  1. The module docstring becomes a markdown cell.
  2. Each top-level `def`, `async def` or `class` (with its decorators and the comment lines directly above it) becomes its own code cell.
  3. Every run of consecutive other top-level statements (imports, `logging.basicConfig`, `logger = …`, constants) becomes one code cell. The cell spans from the run's first line to its last, keeping the blank lines in between.
  4. A top-level `if __name__ == "__main__":` becomes a markdown cell `## Run`, then a code cell with its body dedented. It is always last.
- `job_to_notebook` puts a markdown cell first: `# {title}`, then `_Read-only view of \`{rel path}\` — the code this job runs._`, then `Command: \`{' '.join(spec.argv)}\``.

- [x] **Step 1: Write the failing tests**

```python
SAMPLE = '''"""Doc line."""

import logging
logger = logging.getLogger(__name__)

LIMIT = 5

# helper comment
def helper():
    return LIMIT

class Thing:
    pass

if __name__ == "__main__":
    helper()
'''
def test_split_cells_order_and_kinds():
    assert split_cells(SAMPLE) == [
        ("markdown", "Doc line."),
        ("code", "import logging\nlogger = logging.getLogger(__name__)\n\nLIMIT = 5"),
        ("code", "# helper comment\ndef helper():\n    return LIMIT"),
        ("code", "class Thing:\n    pass"),
        ("markdown", "## Run"),
        ("code", "helper()"),
    ]

def test_every_job_converts_or_says_why(settings):
    for spec in JOBS.values():
        info = inspect_job(spec, settings.repo_dir)
        assert info.convertible, (spec.id, info.reason)   # all 15 jobs have a __main__ block today
        nb = nbformat.from_dict(job_to_notebook(spec, settings.repo_dir))
        nbformat.validate(nb)
        assert nb.cells[0].cell_type == "markdown" and spec.title in nb.cells[0].source
        assert nb.cells[-2].source == "## Run"

def test_missing_main_is_script_only(tmp_path): ...       # a JobSpec pointing at a file without __main__ → reason "no __main__ block to run"
def test_job_rows_show_notebook_icon(logged_in): ...      # 'href="/jobs/ingest_prices/notebook"' and 'title="Open as notebook"'
def test_job_notebook_page_and_download(logged_in): ...  # "def run_ingest_prices" is on the page; the .ipynb parses
def test_copy_to_workspace_adds_suffix(logged_in, settings): ...  # 1st → Jobs (copies)/ingest_prices.ipynb, 2nd → ingest_prices-2.ipynb
def test_unknown_job_notebook_is_404(logged_in): ...
```

- [x] **Step 2: Run them to see them fail** — `.\.venv\Scripts\python -m pytest tests/jobrunner/test_notebook_view.py -q` → FAIL.
- [x] **Step 3: Implement.**
  - **Line ranges:** use `ast` nodes' `lineno` / `end_lineno` (and `decorator_list[0].lineno`) to cut exact source lines, so comments inside functions survive. Strip trailing blank lines from each cell.
  - **Icons:** the Jobs and Pipelines rows get the icon from `inspect_job`: `notebook.svg` with title "Open as notebook", or `script.svg` with title "Script only — view source". Both link to `/jobs/{id}/notebook`.
- [x] **Step 4: Run** `.\.venv\Scripts\python -m pytest tests/jobrunner -q` → PASS.
- [x] **Step 5: Commit** — `git commit -m "feat(jobs): read every job as a notebook; copy it to the workspace"`

---

## Task 10: README, GROK_PLAN note and the end-to-end check

**Files:** Modify `README.md`, `docs/GROK_PLAN.md`, `docs/NEW_PLAN_04_WORKSPACE.md` (status line + "Changed while implementing").

- [x] **Step 1: README "Workspace" section:**
  - the URLs (app :8090, JupyterLab :8888)
  - creating `C:\FinAiMine\notebooks` / `/DATA/FinAiMine/notebooks` (owned by `APP_UID` on Linux)
  - `spark` and `%%sql` in notebooks; table names `bronze.*` / `silver.*` / `gold.*`
  - SQL is read-only; papermill `parameters` cells
  - interactive sizing, plus what to lower on `server-12g` if memory runs out: `INTERACTIVE_SPARK_MEMORY=768m`, or stop the workspace container with `docker compose stop finaimine-workspace`
- [x] **Step 2: `GROK_PLAN.md` §Notebooks:** one line — *your* notebooks may run as jobs and pipeline steps (NEW_PLAN_04), while the pipeline's ETL stays in `etl/`.
- [ ] **Step 3: Full suite** — Windows `.\.venv\Scripts\python -m pytest -q`; container `docker compose run --rm --no-deps finaimine-jobs python -m pytest -q` and `… -m spark -q` with the cluster up → all PASS.
- [ ] **Step 4: End-to-end on Docker Desktop** (laptop profile, `http://localhost:8090`):
  - [ ] **Jobs:** folders start closed and survive the refresh; 📓 opens a read-only notebook; Copy to workspace creates `C:\FinAiMine\notebooks\Jobs (copies)\ingest_prices.ipynb`.
  - [ ] **Tables:** Bronze/Silver/Gold folders. CREATE for `bronze_prices` shows `CREATE TABLE IF NOT EXISTS bronze.prices (…) USING DELTA PARTITIONED BY (ticker) LOCATION '/data/delta_warehouse/bronze/prices'`. Schema and History load.
  - [ ] **SQL:** starting → `SELECT count(*) FROM bronze.prices` = the row count on the Tables page. DROP is refused. Cancel works. CSV downloads. Idle stop frees the memory.
  - [ ] **Notebooks:** new → edit in the iframe (same password) → `%%sql SELECT * FROM gold.predictions LIMIT 5` → Run as job → the cluster runs it → the Notebook output tab shows the outputs.
  - [ ] **Pipelines:** Prices → notebook → Build Silver gives ✓ ✓ ✓; a broken notebook gives ✓ ✗ ↷; schedule + Run now.
  - [ ] **Restart:** `docker compose restart finaimine-jobs` during a pipeline → the parent and the step both show "interrupted by restart"; the next run works.
- [ ] **Step 5: 👤 Owner, on the CasaOS server:** deploy; run one job and one SQL query at the same time and watch `docker stats`; confirm that the server-12g sizes hold.
- [x] **Step 6: Commit** — `git commit -m "docs: workspace guide; NEW_PLAN_04 done"`
