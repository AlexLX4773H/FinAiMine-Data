# FinAiMine Job Runner (black · gold · silver) — Implementation Plan

> 🆕 **NEW PLAN** · Status: **Tasks 1–7 implemented** (branch `feat/job-runner`, 2026-12-03; checklist passed on Docker Desktop) · **Server deploy (Task 7 step 5) pending — owner** · Order: 01 → **03** (02 any time)
>
> **Changed while implementing** (the code is the reference): strict Content-Security-Policy, so the job-row refresh lives in `app.js` and pauses while an options form is open; the `trigger` SQL column is quoted; Stop on the Jobs page returns the job rows and Run/Stop show a toast; a job ended by a graceful restart is recorded as "interrupted by restart"; `login`/`post_with_csrf` are pytest fixtures.

> **For the implementing agent:** start only after **NEW_PLAN_01 Tasks 1–5** are done (image, compose file, env names, `scripts/spark_smoke_test.py`, `scripts/delta_maintenance.py`). Work on a branch (`feat/job-runner`), task by task, ticking the checkboxes as you go. Every task ends with a test run and a commit. Steps marked **👤 Owner** happen on the CasaOS server. If your environment has the superpowers skills, use `superpowers:executing-plans`.

**Goal:** A web app on the CasaOS server (`http://<server-ip>:8090`) for starting the pipeline's jobs, watching their logs live, seeing past runs, setting schedules and checking how fresh each Delta table is. It's styled black, gold and silver, and laid out like Docker Desktop's container list, except each row is a pipeline job.

**Architecture:** A FastAPI app in this repo (`jobrunner/`) runs as the `finaimine-jobs` container, from the same image as Spark (NEW_PLAN_01). The web process **never imports pyspark**. Each job runs as a child process (`python -m …`) that becomes a Spark driver on the cluster. Jobs run one at a time, through a queue plus the shared `flock` writer lock. SQLite stores runs and schedules, APScheduler fires the schedules in IST, and Server-Sent Events stream the logs.

**Tech Stack:** FastAPI · Uvicorn · Jinja2 · HTMX 2 (vendored file) · APScheduler 3.x · SQLite (stdlib) · httpx · `deltalake` · pytest + anyio

**Spec:** the **Decisions** table below (approved 2026-12-02) + [`NEW_PLAN_01`](NEW_PLAN_01_SPARK_ON_CASAOS.md) (image, compose anchors, env names, ports, paths) + [`docs/GROK_PLAN.md`](GROK_PLAN.md).

> **Relation to `GROK_PLAN.md`:**
> - **§9 "Schedule (when you need it, not before)"** → scheduling happens now, inside this app.
> - **§10 "No pytest suite required on day one"** → this app has its own test suite. The pipeline code is not touched.
> - **Still in force (§1, §12):** *never start Spark inside HTTP handlers.* Jobs are child processes, and the web process only reads Delta through `deltalake`.

## Decisions (approved, don't re-open)

| # | Decision |
|---|---|
| D1 | Stack: FastAPI + Uvicorn + server-rendered Jinja2 pages + **HTMX 2** (a vendored file, no CDN, so it works on the LAN without internet), plus a small vanilla `app.js` for live logs (`EventSource`). No Node or React build. |
| D2 | Runs as the `finaimine-jobs` service (same image as Spark) on port **8090**. It publishes **9040** for the live Spark job UI and is the CasaOS main app (`x-casaos.main`). |
| D3 | Each job is a child process: `flock --wait <s> --conflict-exit-code 75 /data/state/locks/writer.lock <argv>`, started in its own process group (`start_new_session=True`). |
| D4 | **One job at a time**, in a FIFO queue. Manual and scheduled runs share the queue. |
| D5 | State lives in SQLite at `/data/state/jobrunner.db` (WAL mode). Logs go to `/data/state/logs/<run_id>.log`. Runs and logs older than **90 days** are deleted every day at 03:00 IST. |
| D6 | Schedules use **APScheduler 3.x** (`apscheduler>=3.10,<4`), time zone **Asia/Kolkata**, `coalesce=True`, `misfire_grace_time=3600`, `max_instances=1`. The day-of-week field takes **names only** (`mon`..`sun`): APScheduler 3 counts numeric days differently from crontab. |
| D7 | Default schedules, added only while the schedules table is empty: **Daily refresh** `0 19 * * mon-fri` → `pipeline_daily`; **Weekly retrain** `0 9 * * sat` → `pipeline_train`; **Weekly maintenance** `0 8 * * sun` → `delta_maintenance`. All of them can be edited in the app. |
| D8 | Auth: one password (`JOBRUNNER_PASSWORD`, at least 12 characters) and a signed session cookie (`JOBRUNNER_SECRET_KEY`, at least 32 characters, `SameSite=Strict`, 7 days). Every POST needs a CSRF token. 5 failed logins per 5 minutes per IP → 429. The app refuses to start if either variable is missing or too short. LAN only; for remote access, use Tailscale (it's in the CasaOS app store), never port-forwarding. |
| D9 | The theme tokens below are fixed. |
| D10 | The Tables page reads Delta through `deltalake` only: metadata plus a 50-row preview. |

## Global Constraints

- Python 3.12. The app runs on Linux, in the container. Tests that need `flock` or process groups are skipped on Windows (`os.name == "nt"`) and run in the container.
- Env names: `JOBRUNNER_PASSWORD`, `JOBRUNNER_SECRET_KEY`, `JOBRUNNER_STATE_DIR` (default `/data/state`), `JOBRUNNER_REPO_DIR` (default `/app`), `JOBRUNNER_LOG_RETENTION_DAYS` (default `90`), `JOBRUNNER_LOCK_WAIT_S` (default `600`), `SPARK_MASTER_UI_URL` (default `http://spark-master:9080`), `SERVER_HOST` (default `localhost`), plus every NEW_PLAN_01 Spark name.
- Ports: app **8090**, live Spark job UI **9040**. Links: master `http://${SERVER_HOST}:9080`, history `http://${SERVER_HOST}:9180`, live job `http://${SERVER_HOST}:9040`.
- Never log or render secret values. HTML-escape every piece of log text: Jinja autoescape stays on, and `app.js` inserts lines as text nodes.
- Times are stored as UTC ISO-8601 and shown in IST.
- No `import pyspark` anywhere under `jobrunner/`.

## Review Focus

1. **Injection-like parameters** (`RELIANCE.NS;rm -rf /`, spaces, `$(id)`, `|`) → HTTP 400 and nothing is queued. (Task 2 `test_bad_tickers_rejected`; Task 6 `test_invalid_params_return_400_and_nothing_queued`)
2. **Double-clicking Run, or a schedule firing during a manual run** → the second run shows `Queued` and starts only after the first one ends. (Task 3 `test_runs_execute_one_at_a_time`)
3. **Container restart in the middle of a run** → after start-up, that run shows `Failed` with "interrupted by restart", and new runs still work. (Task 1 `test_mark_interrupted_fails_active_runs`; Task 3 `test_start_marks_interrupted_runs_failed`)
4. **A numeric day-of-week in a cron** (`0 19 * * 1-5`) → rejected with "Use day names (mon..sun)"; the next run time is shown correctly in IST. (Task 4 `test_cron_rejects_numeric_day_of_week`, `test_next_fire_skips_weekend`)
5. **Secrets and HTML** → the Settings page shows only "set" / "not set", and a log line `<script>alert(1)</script>` shows up as text. (Task 6 `test_settings_page_hides_secret_values`, `test_run_page_escapes_log_html`)

---

## What it looks like

**Theme tokens** (`jobrunner/static/theme.css`, exact):
```css
:root {
  --bg: #0B0B0C;          /* page */
  --surface: #141416;     /* sidebar, cards, tables */
  --surface-2: #1C1D20;   /* hover, active nav, inputs */
  --border: #2C2E33;
  --gold: #D4AF37;        /* primary buttons, running, active nav, brand */
  --gold-bright: #F1D27A; /* hover, focus ring */
  --gold-deep: #A8862B;   /* warnings in logs */
  --silver: #C0C0C0;      /* secondary text, borders of secondary buttons */
  --platinum: #E5E4E2;    /* main text */
  --silver-dim: #8A8D91;  /* muted text */
  --ok: #6FBF73;          /* "Succeeded" label only */
  --fail: #E0605E;        /* "Failed"/"Timed out" labels, danger buttons, errors */
  --radius: 10px;
  --font-ui: system-ui, -apple-system, "Segoe UI", Roboto, Ubuntu, sans-serif;
  --font-mono: ui-monospace, "Cascadia Code", "JetBrains Mono", Consolas, monospace;
}
```

**Component rules:**
- **Page:** background `--bg`, text `--platinum`, muted text `--silver-dim`, 14px base size, line height 1.5. No web fonts (the app works offline on the LAN).
- **Sidebar:** 220px wide, `--surface` background, 1px `--border` on the right. Nav items in `--silver`. The active item gets `--gold` text, a 3px `--gold` bar on the left and a `--surface-2` background.
- **Top bar:** brand `◆ FINAIMINE` in `--gold` followed by `· JOBS` in `--silver`. Under it is a 1px "brushed silver" line (`linear-gradient(90deg, transparent, var(--silver), transparent)`). On the right: the Spark status pill, the queue count and logout.
- **Cards and tables:** `--surface` background, 1px `--border`, corners `--radius`. Rows hover to `--surface-2`. Group headings are small caps in `--silver-dim` with letter spacing.
- **Buttons:**
  - Primary: `--gold` background, `--bg` text, `--gold-bright` on hover.
  - Secondary: transparent with a 1px `--silver` border and `--silver` text, `--platinum` text on hover.
  - Danger (Stop / Cancel): 1px `--fail` border and `--fail` text.
  - Focus: a 2px `--gold-bright` ring with a 2px offset.
- **Status labels:** always an icon *and* text, never color alone.

  | Label | Color |
  |---|---|
  | `⟳ Running` | `--gold`, with a pulsing dot (static when `prefers-reduced-motion` is set) |
  | `◌ Queued` | `--silver` |
  | `✓ Succeeded` | `--ok` |
  | `✗ Failed` | `--fail` |
  | `⏱ Timed out` | `--fail` |
  | `■ Cancelled` | `--silver-dim` |
- **Log viewer:** `#070708` background, `--font-mono` at 13px, `--silver` text. Lines with `>>> STEP` are `--gold`; `[WARNING]` lines are `--gold-deep`; `[ERROR]` and `Traceback` lines are `--fail`. It scrolls to the bottom automatically unless the user has scrolled up.
- **Contrast:** every text/background pair above is at least 4.5:1.

**Jobs page** (the home page; rows refresh every 5 s):
```
◆ FINAIMINE · JOBS                          Spark ● 1 worker · 3 cores    Queue 0    ⏻
──────────┬──────────────────────────────────────────────────────────────────────────
 Jobs     │  PIPELINES
 Runs     │  ● Full pipeline (incremental)   today 19:00   6m 12s   ✓ Succeeded   ▶ ⚙ ≡
 Schedules│  ● Full pipeline + train models  Sat 09:00     14m 2s   ✓ Succeeded   ▶ ⚙ ≡
 Tables   │  ○ Backfill 5 years              never           —          —        ▶ ⚙
 Settings │  INGEST
 Spark ↗  │  ● Prices (yfinance)             today 19:01   48s      ✓ Succeeded   ▶   ≡
          │  ● Bhavcopy + delivery % (NSE)   today 19:02   12s      ✗ Failed      ▶   ≡
          │  ◉ News (RSS + yfinance)         running…      0m 31s   ⟳ Running     ■   ≡
```
`▶` runs the job, `⚙` opens an inline options form (a `<details>` element) for jobs that take parameters, `≡` opens the last run, and `■` stops a running job.

**Run detail:**
```
← Runs   Full pipeline (incremental)                         ⟳ Running    [ ■ Cancel ]
         run 3f9c1a2b7d10 · manual · tickers=RELIANCE.NS,TCS.NS · started 19:00:04 IST
         Spark: live job ↗ :9040    history ↗ :9180
┌──────────────────────────────────────────────────────────────────────────────────────┐
│ # run=3f9c1a2b7d10 job=pipeline_daily trigger=manual params={...} started=...        │
│ 2026-12-02 19:00:05 [INFO] >>> STEP 1: BRONZE                       ← gold           │
│ 2026-12-02 19:00:41 [INFO] Upserting 30 price rows into /data/delta_warehouse/...    │
│ 2026-12-02 19:01:02 [WARNING] RSS fetch failed for EconomicTimes    ← gold-deep      │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

**Tables page:**
```
TABLE                  ROWS     VERSION   LAST CHANGE         OPERATION   SIZE
bronze_prices        62,140        14     today 19:01 IST     MERGE       4.1 MB   [Preview]
silver_prices        62,090        14     today 19:03 IST     WRITE       3.8 MB   [Preview]
gold_predictions          —         —     not created yet         —          —
```

## Job catalog (exact)

All argv run from `JOBRUNNER_REPO_DIR` (`/app`), prefixed with `flock --wait <JOBRUNNER_LOCK_WAIT_S> --conflict-exit-code 75 <lock_path>`.

| id | group | title | argv | params | timeout (min) | needs_module |
|---|---|---|---|---|---|---|
| `pipeline_daily` | Pipelines | Full pipeline (incremental) | `python run_pipeline.py` | tickers, skip_news, period | 120 | — |
| `pipeline_train` | Pipelines | Full pipeline + train models | `python run_pipeline.py --train` | tickers, skip_news | 180 | — |
| `backfill_5y` | Pipelines | Backfill 5 years | `python run_pipeline.py --period 5y` | tickers, skip_news | 240 | — |
| `ingest_prices` | Ingest | Prices (yfinance) | `python -m etl.ingest_prices` | — | 30 | — |
| `ingest_bhavcopy` | Ingest | Bhavcopy + delivery % (NSE) | `python -m etl.ingest_bhavcopy` | — | 30 | — |
| `ingest_news` | Ingest | News (RSS + yfinance) | `python -m etl.ingest_news` | — | 30 | — |
| `ingest_fundamentals` | Ingest | Fundamentals (yfinance) | `python -m etl.ingest_fundamentals` | — | 30 | — |
| `ingest_mutual_funds` | Ingest | Mutual fund NAVs (mftool) | `python -m etl.ingest_mutual_funds` | — | 15 | — |
| `transform_silver` | Transform | Build Silver tables | `python -m etl.transform_silver` | — | 30 | — |
| `transform_gold` | Transform | Build Gold tables | `python -m etl.transform_gold` | — | 30 | — |
| `train_models` | Model | Train models + predictions | `python -m models.train` | — | 120 | — |
| `qa_checks` | Checks | Data quality checks | `python -m etl.qa` | — | 10 | — |
| `check_sources` | Checks | Check data sources | `python -m scripts.check_sources` | — | 10 | `scripts/check_sources.py` (NEW_PLAN_02 B4) |
| `spark_smoke_test` | Checks | Spark smoke test | `python -m scripts.spark_smoke_test` | — | 10 | `scripts/spark_smoke_test.py` |
| `delta_maintenance` | Maintenance | Delta maintenance (OPTIMIZE + VACUUM) | `python -m scripts.delta_maintenance` | — | 60 | `scripts/delta_maintenance.py` |

**Parameter rules:**
- `tickers`: strip the whole value and the spaces next to each comma (never spaces inside a ticker), uppercase, then match `^[A-Z0-9&^.\-]{1,20}(,[A-Z0-9&^.\-]{1,20}){0,99}$` → `--tickers <value>`.
- `skip_news`: `on`, `true` or `1` → `--skip-news`.
- `period`: `^(\d{1,2}(d|mo|y)|max)$` → `--period <value>`.

Empty values are dropped. Any other key, or any value that doesn't match, raises a `ValueError`.

## Routes

| Method | Path | Login | Returns |
|---|---|---|---|
| GET | `/login` | no | Login form |
| POST | `/login` | no (CSRF) | 303 → `/`; 401 for a wrong password; 429 when rate-limited |
| POST | `/logout` | yes | 303 → `/login` |
| GET | `/` | yes | Jobs page |
| GET | `/partials/jobs` | yes | Job rows (polled every 5 s) |
| GET | `/partials/status` | yes | Top-bar status (polled every 10 s) |
| POST | `/jobs/{job_id}/run` | yes | Form fields = params. HTMX request → job rows partial; otherwise 303 → `/runs/{id}`. Bad params → 400 with the message. |
| GET | `/runs` | yes | History; query `job`, `status`, `page` (50 per page) |
| GET | `/runs/{run_id}` | yes | Detail: header + log (finished runs: last 500 lines rendered server-side; active runs: live stream) |
| GET | `/runs/{run_id}/partials/header` | yes | Header partial |
| GET | `/runs/{run_id}/stream` | yes | SSE: `data: <line>\n\n` per line, then `event: done\ndata: <STATUS>\n\n` |
| POST | `/runs/{run_id}/cancel` | yes | Header partial |
| GET | `/schedules` | yes | List + edit form (with presets: Weekdays 19:00, Daily 07:00, Saturdays 09:00, Sundays 08:00) |
| POST | `/schedules` · `/schedules/{id}` | yes | Create · update (name, job_id, cron, params, enabled) |
| POST | `/schedules/{id}/run-now` | yes | 303 → `/runs/{id}` |
| GET | `/tables` | yes | Table list |
| GET | `/tables/{name}/preview` | yes | Partial: first 50 rows |
| GET | `/settings` | yes | Read-only summary |
| GET | `/api/health` | no | `{"ok": true}` |
| GET | `/api/status` | yes (401 when logged out) | `{"running": <run_id or null>, "queue": <n>, "spark": {...}}` |

## Data model (exact SQL, in `jobrunner/db.py`)

```sql
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS runs (
  id          TEXT PRIMARY KEY,                -- uuid4().hex[:12]
  job_id      TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}',
  status      TEXT NOT NULL CHECK (status IN ('QUEUED','RUNNING','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')),
  trigger     TEXT NOT NULL CHECK (trigger IN ('manual','schedule')),
  queued_at   TEXT NOT NULL,                   -- ISO-8601 UTC
  started_at  TEXT,
  finished_at TEXT,
  exit_code   INTEGER,
  message     TEXT,
  log_path    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_runs_job_queued ON runs(job_id, queued_at DESC);
CREATE TABLE IF NOT EXISTS schedules (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  name        TEXT NOT NULL,
  job_id      TEXT NOT NULL,
  cron        TEXT NOT NULL,
  params_json TEXT NOT NULL DEFAULT '{}',
  enabled     INTEGER NOT NULL DEFAULT 1
);
```

**Run messages (exact):**

| Outcome | Status | Message |
|---|---|---|
| Exit code 0 | `SUCCEEDED` | none |
| Exit code 75 | `FAILED` | `writer lock busy (another write job is running)` |
| Other non-zero exit | `FAILED` | `exit code N` |
| Timeout | `TIMED_OUT` | `timed out after N min` |
| Cancel | `CANCELLED` | `cancelled by user` |
| Restart while active | `FAILED` | `interrupted by restart` |

**Log file:**
- First line: `# run=<id> job=<job_id> trigger=<trigger> params=<json> started=<iso>`
- Last line: `# finished status=<STATUS> exit=<code or -> duration=<seconds>s`

## File map

| File | New / Modify | Responsibility |
|---|---|---|
| `jobrunner/__init__.py` | New | Package marker |
| `jobrunner/config.py` | New | Env → `Settings`, with validation |
| `jobrunner/db.py` | New | SQLite schema and queries |
| `jobrunner/jobs.py` | New | Job catalog, parameter validation → argv |
| `jobrunner/runner.py` | New | Queue, child processes, cancel, timeout, restart recovery, log follow |
| `jobrunner/scheduler.py` | New | APScheduler wiring, default schedules, daily cleanup |
| `jobrunner/tables.py` | New | Delta freshness and preview via `deltalake` |
| `jobrunner/spark_status.py` | New | Spark master `/json/` status |
| `jobrunner/auth.py` | New | Password check, session, CSRF, login rate limit |
| `jobrunner/main.py` | New | `create_app()`, routes, lifespan |
| `jobrunner/templates/` | New | `base.html`, `login.html`, `jobs.html`, `run_detail.html`, `runs.html`, `schedules.html`, `tables.html`, `settings.html`, and `partials/` (`job_rows.html`, `status_bar.html`, `run_header.html`, `table_preview.html`) |
| `jobrunner/static/theme.css`, `app.js`, `logo.svg`, `htmx.min.js` | New | Theme; live logs; gold ◆ mark; vendored HTMX 2.x (record the version in a first-line comment) |
| `tests/jobrunner/conftest.py` + `test_*.py` | New | Tests |
| `requirements.txt` | Modify | Add the web dependencies; pin APScheduler below 4 |
| `deploy/casaos/docker-compose.yml`, `deploy/casaos/.env.example` | Modify | `finaimine-jobs` service; `x-casaos` main; job app secrets |

---

### Task 1: Dependencies, config and database

**Files:**
- Modify: `requirements.txt`
- Create: `jobrunner/__init__.py`, `jobrunner/config.py`, `jobrunner/db.py`, `tests/jobrunner/conftest.py`, `tests/jobrunner/test_config_db.py`

**Interfaces:**
- Produces, in `jobrunner.config`:
  - `@dataclass(frozen=True) class Settings` with fields `password: str`, `secret_key: str`, `state_dir: Path`, `repo_dir: Path`, `log_retention_days: int`, `lock_wait_s: int`, `spark_master_ui_url: str`, `server_host: str`, `tz: str = "Asia/Kolkata"`.
  - Properties: `db_path = state_dir/"jobrunner.db"`, `logs_dir = state_dir/"logs"`, `lock_path = state_dir/"locks"/"writer.lock"`, `link_master = f"http://{server_host}:9080"`, `link_history = f"http://{server_host}:9180"`, `link_live = f"http://{server_host}:9040"`.
  - `load_settings(env: Mapping[str, str] = os.environ) -> Settings`. It raises `ValueError` naming the variable, never its value. For example: `JOBRUNNER_PASSWORD must be set and at least 12 characters`.
- Produces, in `jobrunner.db`:
  - `RUN_STATUSES` (the six statuses) and `ACTIVE_STATUSES = ("QUEUED", "RUNNING")`.
  - `@dataclass class RunRow` with fields `id`, `job_id`, `params: dict[str, str]`, `status`, `trigger`, `queued_at`, `log_path`, and the optional fields `started_at`, `finished_at`, `exit_code`, `message`.
  - `@dataclass class ScheduleRow` with fields `id: int`, `name`, `job_id`, `cron`, `params: dict[str, str]`, `enabled: bool`.
  - `class Db(path: Path)` with these methods:
    - `init() -> None`
    - `insert_run(run: RunRow) -> None`
    - `update_run(run_id: str, **fields) -> None`
    - `get_run(run_id: str) -> RunRow | None`
    - `list_runs(job_id=None, status=None, limit=50, offset=0) -> list[RunRow]` (newest first)
    - `last_run_per_job() -> dict[str, RunRow]`
    - `mark_interrupted() -> int`: active runs → `FAILED` with message `interrupted by restart`; returns how many it changed
    - `delete_runs_before(cutoff_iso: str) -> list[str]`: returns the deleted runs' log paths
    - `list_schedules() -> list[ScheduleRow]`
    - `get_schedule(schedule_id: int) -> ScheduleRow | None`
    - `insert_schedule(name, job_id, cron, params, enabled=True) -> int`
    - `update_schedule(schedule_id: int, **fields) -> None`

    Use one `sqlite3` connection per call (`timeout=10`); `params` is stored as JSON text.

- [ ] **Step 1: Dependencies.** In `requirements.txt`, change `apscheduler>=3.10.0` to `apscheduler>=3.10,<4` and add:
```
fastapi>=0.115
uvicorn[standard]>=0.30
jinja2>=3.1
python-multipart>=0.0.9
itsdangerous>=2.2
httpx>=0.27
```
Run: `.\.venv\Scripts\pip install -r requirements-dev.txt`

- [ ] **Step 2: Write the fixtures and the failing tests.**

`tests/jobrunner/conftest.py` fixtures:
- `anyio_backend` returns `"asyncio"`.
- `settings`: `state_dir=tmp_path`, `repo_dir=<repo root>`, password `"test-password-123"`, secret `"s" * 40`, `lock_wait_s=600`, `server_host="localhost"`.
- `db`: `Db(tmp_path / "t.db")` after `init()`.

`tests/jobrunner/test_config_db.py`:
```python
def test_load_settings_requires_long_password():
    with pytest.raises(ValueError, match="JOBRUNNER_PASSWORD") as err:
        load_settings({"JOBRUNNER_PASSWORD": "short", "JOBRUNNER_SECRET_KEY": "k" * 40})
    assert "short" not in str(err.value)

def test_load_settings_defaults_and_paths():
    s = load_settings({"JOBRUNNER_PASSWORD": "p" * 12, "JOBRUNNER_SECRET_KEY": "k" * 32})
    assert s.db_path == Path("/data/state/jobrunner.db")
    assert s.lock_path == Path("/data/state/locks/writer.lock")
    assert (s.log_retention_days, s.lock_wait_s, s.link_history) == (90, 600, "http://localhost:9180")

def test_run_roundtrip(db):
    db.insert_run(RunRow(id="r1", job_id="qa_checks", params={"a": "1"}, status="QUEUED",
                         trigger="manual", queued_at="2026-12-02T13:30:00+00:00", log_path="/x/r1.log"))
    db.update_run("r1", status="SUCCEEDED", exit_code=0)
    r = db.get_run("r1")
    assert (r.status, r.exit_code, r.params) == ("SUCCEEDED", 0, {"a": "1"})

def test_mark_interrupted_fails_active_runs(db):
    for rid, status in [("r1", "RUNNING"), ("r2", "QUEUED"), ("r3", "SUCCEEDED")]:
        db.insert_run(RunRow(id=rid, job_id="qa_checks", params={}, status=status, trigger="manual",
                             queued_at="2026-12-02T13:30:00+00:00", log_path=f"/x/{rid}.log"))
    assert db.mark_interrupted() == 2
    assert (db.get_run("r1").status, db.get_run("r1").message) == ("FAILED", "interrupted by restart")
    assert db.get_run("r3").status == "SUCCEEDED"

def test_last_run_per_job_is_newest(db): ...          # two runs of one job → the later queued_at wins
def test_delete_runs_before_returns_log_paths(db): ... # old run deleted and its log path returned; new run kept
```

- [ ] **Step 3: Run them and confirm they fail**: `.\.venv\Scripts\python -m pytest tests/jobrunner/test_config_db.py -q` → FAIL (`ModuleNotFoundError: jobrunner`)
- [ ] **Step 4: Implement `jobrunner/config.py` and `jobrunner/db.py`**
- [ ] **Step 5: Run them and confirm they pass** → `6 passed`
- [ ] **Step 6: Commit**
```
git add requirements.txt jobrunner/ tests/jobrunner/
git commit -m "feat(jobrunner): settings and SQLite store for runs and schedules"
```

---

### Task 2: Job catalog and parameter validation

**Files:**
- Create: `jobrunner/jobs.py`, `tests/jobrunner/test_jobs.py`

**Interfaces:**
- `@dataclass(frozen=True) class JobSpec` with fields `id`, `group`, `title`, `description`, `argv: tuple[str, ...]`, `params: tuple[str, ...]`, `timeout_min: float`, `needs_module: str | None = None`.
- `JOBS: dict[str, JobSpec]`: exactly the catalog table, in that order. Write a one-line description for each job.
- `available_jobs(repo_dir: Path) -> list[JobSpec]`: catalog order, leaving out jobs whose `needs_module` file doesn't exist under `repo_dir`.
- `validate_params(job_id: str, params: Mapping[str, str]) -> dict[str, str]`: returns the normalised params. It raises `ValueError` with one of `unknown job: <id>`, `parameter not allowed for <job>: <key>`, `invalid tickers` or `invalid period`.
- `build_argv(job_id: str, params: Mapping[str, str], lock_path: Path, lock_wait_s: int) -> list[str]`: calls `validate_params`, then returns `["flock", "--wait", str(lock_wait_s), "--conflict-exit-code", "75", str(lock_path), *spec.argv, *flags]`. Flags follow the order `--tickers`, `--skip-news`, `--period`. It reads the module-level `JOBS` at call time.

- [ ] **Step 1: Write the failing tests**
```python
def test_build_argv_pipeline_with_params(tmp_path):
    lock = tmp_path / "w.lock"
    argv = build_argv("pipeline_daily", {"tickers": " reliance.ns, ^nsei ", "skip_news": "on", "period": "1mo"}, lock, 600)
    assert argv == ["flock", "--wait", "600", "--conflict-exit-code", "75", str(lock),
                    "python", "run_pipeline.py", "--tickers", "RELIANCE.NS,^NSEI", "--skip-news", "--period", "1mo"]

@pytest.mark.parametrize("bad", ["RELIANCE.NS;rm -rf /", "A B", "$(id)", "TCS.NS|ls", "X" * 21])
def test_bad_tickers_rejected(bad):
    with pytest.raises(ValueError, match="invalid tickers"):
        validate_params("pipeline_daily", {"tickers": bad})

def test_param_not_allowed_for_job():
    with pytest.raises(ValueError, match="parameter not allowed"):
        validate_params("ingest_prices", {"tickers": "TCS.NS"})

def test_unknown_job():
    with pytest.raises(ValueError, match="unknown job"):
        validate_params("rm_everything", {})

@pytest.mark.parametrize("period,ok", [("5y", True), ("10d", True), ("1mo", True), ("max", True),
                                       ("5 y", False), ("100y", False), ("1w", False)])
def test_period_validation(period, ok):
    if ok:
        assert validate_params("pipeline_daily", {"period": period}) == {"period": period}
    else:
        with pytest.raises(ValueError, match="invalid period"):
            validate_params("pipeline_daily", {"period": period})

def test_available_jobs_hides_missing_modules(tmp_path):
    ids = [j.id for j in available_jobs(tmp_path)]
    assert "pipeline_daily" in ids
    assert not {"check_sources", "spark_smoke_test", "delta_maintenance"} & set(ids)
```
- [ ] **Step 2: Run them and confirm they fail**: `.\.venv\Scripts\python -m pytest tests/jobrunner/test_jobs.py -q` → FAIL
- [ ] **Step 3: Implement `jobrunner/jobs.py`**
- [ ] **Step 4: Run them and confirm they pass**
- [ ] **Step 5: Commit**
```
git add jobrunner/jobs.py tests/jobrunner/test_jobs.py
git commit -m "feat(jobrunner): job catalog with strict parameter validation"
```

---

### Task 3: The runner (queue, child processes, cancel, timeout, recovery)

**Files:**
- Create: `jobrunner/runner.py`, `tests/jobrunner/test_runner.py`

**Interfaces:**
- Consumes: `Db`, `Settings`, `build_argv`, `JOBS`.
- Produces: `class RunQueue(db: Db, settings: Settings, env: Mapping[str, str] | None = None, grace_s: float = 20.0)`:
  - `async start() -> None`: create `settings.logs_dir` and the folder of `settings.lock_path` if they're missing, run `db.mark_interrupted()`, then start one worker task.
  - `async stop() -> None`: stop the worker and terminate the current child.
  - `enqueue(job_id: str, params: Mapping[str, str], trigger: str) -> str`: validates through `build_argv` (raises `ValueError`), inserts a `QUEUED` row with `log_path = logs_dir/<run_id>.log`, and returns the run id.
  - `async cancel(run_id: str) -> bool`: a queued run is removed and marked `CANCELLED`. For a running one: `os.killpg(pgid, SIGTERM)`, wait up to `grace_s`, then `SIGKILL`, then `CANCELLED`. Returns `False` for unknown or finished runs.
  - `current_run_id -> str | None` and `queue_length -> int` (properties).
  - `async follow_log(run_id: str, poll_s: float = 0.5) -> AsyncIterator[str]`: yields every line (without the trailing newline) from the start of the file, then keeps following until the run is no longer active and the file has been read to the end.
- **How a run executes:** `asyncio.create_subprocess_exec(*argv, cwd=repo_dir, stdout=<log file>, stderr=STDOUT, start_new_session=True, env=<os.environ + env>)`. The child gets `timeout_min * 60` seconds (then SIGTERM, grace, SIGKILL → `TIMED_OUT`). Write the header and footer lines and set the status and message exactly as in "Run messages". Format N in `timed out after N min` with `:g`.

- [ ] **Step 1: Write the failing tests** (module-level `pytestmark = [pytest.mark.anyio, pytest.mark.skipif(os.name == "nt", reason="needs flock and process groups; run in the container")]`). The fixture `queue` monkeypatches `jobrunner.jobs.JOBS` with these fake jobs, builds `RunQueue(db, settings, grace_s=2)`, then `start()`s it and `stop()`s it afterwards:
```python
FAKE = {
    "hello":  JobSpec("hello", "Test", "Hello", "", ("python", "-c", "print('hi', flush=True); import time; time.sleep(1)"), (), 1),
    "fail3":  JobSpec("fail3", "Test", "Fail", "", ("python", "-c", "import sys; sys.exit(3)"), (), 1),
    "sleepy": JobSpec("sleepy", "Test", "Sleepy", "", ("python", "-c", "import time; time.sleep(60)"), (), 1),
    "slow":   JobSpec("slow", "Test", "Slow", "", ("python", "-c", "import time; time.sleep(60)"), (), 0.05),
}

async def test_runs_execute_one_at_a_time(queue, db):
    a = queue.enqueue("hello", {}, "manual")
    b = queue.enqueue("hello", {}, "manual")
    assert db.get_run(b).status == "QUEUED"
    await wait_done(db, b)
    assert db.get_run(a).status == db.get_run(b).status == "SUCCEEDED"
    assert db.get_run(b).started_at >= db.get_run(a).finished_at

async def test_nonzero_exit_marks_failed(queue, db):
    r = queue.enqueue("fail3", {}, "manual"); await wait_done(db, r)
    assert (db.get_run(r).status, db.get_run(r).exit_code, db.get_run(r).message) == ("FAILED", 3, "exit code 3")

async def test_cancel_running_job(queue, db):
    r = queue.enqueue("sleepy", {}, "manual"); await wait_status(db, r, "RUNNING")
    assert await queue.cancel(r) is True
    await wait_done(db, r, timeout=10)
    assert (db.get_run(r).status, db.get_run(r).message) == ("CANCELLED", "cancelled by user")

async def test_cancel_queued_job_never_starts(queue, db): ...   # 'sleepy' running, cancel the queued 'hello': CANCELLED, started_at is None
async def test_timeout_marks_timed_out(queue, db): ...          # 'slow' → TIMED_OUT, "timed out after 0.05 min"
async def test_start_marks_interrupted_runs_failed(db, settings): ...  # RUNNING row inserted before start() → FAILED "interrupted by restart"
async def test_lock_busy_is_reported(db, settings, monkeypatch): ...   # hold fcntl.flock on settings.lock_path with lock_wait_s=1 → FAILED "writer lock busy (another write job is running)"
async def test_follow_log_streams_until_done(queue, db):
    r = queue.enqueue("hello", {}, "manual")
    lines = [line async for line in queue.follow_log(r, poll_s=0.1)]
    assert lines[0].startswith(f"# run={r} job=hello") and "hi" in lines
    assert lines[-1].startswith("# finished status=SUCCEEDED exit=0")
```
`wait_done` and `wait_status` are small polling helpers in `conftest.py` (0.1 s steps, 30 s default timeout).
- [ ] **Step 2: Run them in the container and confirm they fail.** From `deploy/casaos`: `docker compose build` and then `docker compose run --rm --no-deps pipeline python -m pytest tests/jobrunner/test_runner.py -q` → FAIL (`ModuleNotFoundError: jobrunner.runner`)
- [ ] **Step 3: Implement `jobrunner/runner.py`**
- [ ] **Step 4: Rebuild and run them in the container; confirm they pass** → `8 passed`
- [ ] **Step 5: Commit**
```
git add jobrunner/runner.py tests/jobrunner/
git commit -m "feat(jobrunner): single-file queue with child processes, cancel, timeout and restart recovery"
```

---

### Task 4: Scheduler

**Files:**
- Create: `jobrunner/scheduler.py`, `tests/jobrunner/test_scheduler.py`

**Interfaces:**
- `DEFAULT_SCHEDULES = (("Daily refresh", "pipeline_daily", "0 19 * * mon-fri"), ("Weekly retrain", "pipeline_train", "0 9 * * sat"), ("Weekly maintenance", "delta_maintenance", "0 8 * * sun"))`
- `validate_cron(cron: str, tz: str = "Asia/Kolkata") -> None`:
  1. Requires exactly 5 fields.
  2. The 5th field must be `*` or day names, ranges and lists of names only (`mon-fri`, `sat,sun`). Otherwise raise `ValueError("Use day names (mon..sun) in the day-of-week field")`.
  3. Then `CronTrigger.from_crontab(cron, timezone=tz)` must succeed; any error becomes `ValueError("invalid cron: …")`.
- `next_fire_time(cron: str, after: datetime, tz: str = "Asia/Kolkata") -> datetime`
- `format_ist(dt: datetime) -> str`, giving for example `"Mon 07 Dec 19:00 IST"`.
- `class JobScheduler(db: Db, queue: RunQueue, settings: Settings)` with these methods:
  - `start() -> None`: seed `DEFAULT_SCHEDULES` if there are no schedules; register enabled schedules whose job is in `available_jobs`, logging a warning for the rest; register daily cleanup at `0 3 * * *`.
  - `shutdown() -> None`
  - `upsert(schedule_id: int | None, name: str, job_id: str, cron: str, params: Mapping[str, str], enabled: bool) -> int`: validates with `validate_cron` and `validate_params`.
  - `next_run(schedule_id: int) -> datetime | None`
  - `run_now(schedule_id: int) -> str`: enqueues with trigger `"schedule"`.

  APScheduler setup: `AsyncIOScheduler(timezone=settings.tz, job_defaults={"coalesce": True, "misfire_grace_time": 3600, "max_instances": 1})`. A fired schedule calls `queue.enqueue(job_id, params, "schedule")`.
- `housekeeping(db: Db, logs_dir: Path, retention_days: int, now: datetime | None = None) -> int`: deletes runs older than the cutoff and their log files, and returns how many runs it deleted.

- [ ] **Step 1: Write the failing tests**
```python
def test_cron_rejects_numeric_day_of_week():
    with pytest.raises(ValueError, match="day names"):
        validate_cron("0 19 * * 1-5")

def test_next_fire_skips_weekend():
    ist = ZoneInfo("Asia/Kolkata")
    nxt = next_fire_time("0 19 * * mon-fri", datetime(2026, 12, 5, 10, 0, tzinfo=ist))   # Saturday
    assert nxt == datetime(2026, 12, 7, 19, 0, tzinfo=ist)                             # Monday
    assert format_ist(nxt) == "Mon 07 Dec 19:00 IST"

def test_defaults_seeded_once(db, fake_queue, settings):
    for _ in range(2):
        s = JobScheduler(db, fake_queue, settings); s.start(); s.shutdown()
    assert [x.cron for x in db.list_schedules()] == ["0 19 * * mon-fri", "0 9 * * sat", "0 8 * * sun"]

def test_run_now_uses_schedule_trigger(db, fake_queue, settings): ...       # enqueued tuple ends with "schedule"
def test_upsert_rejects_bad_params(db, fake_queue, settings): ...          # tickers "A;B" → ValueError, nothing saved
def test_housekeeping_deletes_old_runs_and_logs(db, tmp_path): ...         # run from 2026-08-01 + log removed; run from 2026-12-01 kept; returns 1 (now=2026-12-02, 90 days)
```
`fake_queue` (in `conftest.py`): records `enqueue(job_id, params, trigger)` calls in `.enqueued` and returns `"run000000001"`. `start()` needs a running event loop, so these tests are `@pytest.mark.anyio`.
- [ ] **Step 2: Run them and confirm they fail**: `.\.venv\Scripts\python -m pytest tests/jobrunner/test_scheduler.py -q` → FAIL
- [ ] **Step 3: Implement `jobrunner/scheduler.py`**
- [ ] **Step 4: Run them and confirm they pass**
- [ ] **Step 5: Commit**
```
git add jobrunner/scheduler.py tests/jobrunner/
git commit -m "feat(jobrunner): IST schedules with day-name cron, defaults and daily cleanup"
```

---

### Task 5: Read-only views (Delta tables, Spark status)

**Files:**
- Create: `jobrunner/tables.py`, `jobrunner/spark_status.py`, `tests/jobrunner/test_views_data.py`

**Interfaces:**
- `@dataclass class TableInfo` with fields `name`, `path`, `exists: bool`, and the optional fields `version: int`, `last_commit_utc: str`, `last_operation: str`, `row_count: int`, `size_mb: float`.
- `table_infos(table_paths: Mapping[str, str]) -> list[TableInfo]`: never raises; a missing or non-Delta folder gives `exists=False` with the other fields `None`. Row count and size are the sums of `num_records` and `size_bytes` from `DeltaTable(path).get_add_actions(flatten=True)` (convert it to a pyarrow table first if it comes back as an arro3 batch). The last commit comes from `next(iter(history(1)))` (`deltalake` 1.7 returns a generator, so `history(1)[0]` fails; `timestamp` in ms → ISO UTC; `operation`). Also set `spark.ui.showConsoleProgress=false` in `config/spark_config.py` before building the live log viewer: Spark's `[Stage N: …]` progress bars otherwise fill every run log.
- `preview(path: str, limit: int = 50) -> pandas.DataFrame`
- `@dataclass class ClusterStatus` with fields `online: bool`, `alive_workers: int = 0`, `cores: int = 0`, `cores_used: int = 0`, `memory_mb: int = 0`, `active_apps: int = 0`.
- `fetch_cluster_status(master_ui_url: str, client: httpx.Client | None = None, timeout_s: float = 2.0) -> ClusterStatus`: GET `{url}/json/` and read the fields `aliveworkers`, `cores`, `coresused`, `memory` and `activeapps` (a list; use its length). Any error → `ClusterStatus(online=False)`.

- [ ] **Step 1: Write the failing tests**
```python
def test_table_infos_reports_version_rows_and_operation(tmp_path):
    p = str(tmp_path / "t")
    write_deltalake(p, pd.DataFrame({"a": [1, 2, 3]}))
    write_deltalake(p, pd.DataFrame({"a": [4, 5]}), mode="append")
    info = table_infos({"t": p, "missing": str(tmp_path / "nope")})
    assert (info[0].exists, info[0].version, info[0].row_count, info[0].last_operation) == (True, 1, 5, "WRITE")
    assert (info[1].exists, info[1].row_count) == (False, None)

def test_preview_limits_rows(tmp_path): ...   # 120 rows written → preview(p).shape[0] == 50

def test_cluster_status_parses_master_json():
    payload = {"aliveworkers": 1, "cores": 3, "coresused": 0, "memory": 3072, "activeapps": [], "status": "ALIVE"}
    client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, json=payload)))
    s = fetch_cluster_status("http://spark-master:9080", client=client)
    assert (s.online, s.alive_workers, s.cores, s.memory_mb, s.active_apps) == (True, 1, 3, 3072, 0)

def test_cluster_status_offline_on_error():
    def refuse(req):
        raise httpx.ConnectError("refused")
    client = httpx.Client(transport=httpx.MockTransport(refuse))
    assert fetch_cluster_status("http://x:9080", client=client).online is False
```
- [ ] **Step 2: Run them and confirm they fail**: `.\.venv\Scripts\python -m pytest tests/jobrunner/test_views_data.py -q` → FAIL
- [ ] **Step 3: Implement `jobrunner/tables.py` and `jobrunner/spark_status.py`**
- [ ] **Step 4: Run them and confirm they pass** → `4 passed`
- [ ] **Step 5: Commit**
```
git add jobrunner/tables.py jobrunner/spark_status.py tests/jobrunner/test_views_data.py
git commit -m "feat(jobrunner): Delta table freshness and Spark cluster status"
```

---

### Task 6: The web app (pages, login, live logs, theme)

**Files:**
- Create: `jobrunner/auth.py`, `jobrunner/main.py`, `jobrunner/templates/**`, `jobrunner/static/theme.css`, `jobrunner/static/app.js`, `jobrunner/static/logo.svg`, `jobrunner/static/htmx.min.js`, `tests/jobrunner/test_web.py`

**Interfaces:**
- `create_app(settings: Settings | None = None, *, queue: RunQueue | None = None, scheduler: JobScheduler | None = None, db: Db | None = None, start_background: bool = True) -> FastAPI`:
  - Settings default to `load_settings()`.
  - Objects passed in are used as they are (tests inject fakes).
  - The lifespan calls `db.init()` and, when `start_background` is true, also `queue.start()` + `scheduler.start()` (and stops them on shutdown).
  - Uvicorn starts it with `--factory jobrunner.main:create_app`.
- `jobrunner.auth`:
  - `class LoginRateLimiter(max_failures: int = 5, window_s: int = 300)` with methods `blocked(ip, now=None) -> bool`, `record_failure(ip, now=None)` and `reset(ip)`.
  - `check_password(given: str, expected: str) -> bool`, using `hmac.compare_digest`.
  - `csrf_token(request) -> str`: creates the per-session token.
  - `require_csrf(request) -> None`: accepts the header `X-CSRF-Token` or the form field `csrf_token`; anything else → `HTTPException(403)`.
  - `require_login(request) -> None`: pages → 303 to `/login`; `/api/*` → 401.
- Session: Starlette `SessionMiddleware(secret_key=settings.secret_key, same_site="strict", https_only=False, max_age=604800)`.
- `base.html`:
  - Renders `<meta name="csrf-token" content="…">` and `<body hx-headers='{"X-CSRF-Token": "…"}'>`.
  - Non-HTMX forms carry a hidden `csrf_token`.
  - Loads `theme.css`, `htmx.min.js` and `app.js` from `/static`.
- **Settings page:** shows `DELTA_ENGINE`, `DELTA_WAREHOUSE_PATH`, `SPARK_MASTER`, how many tickers are tracked (`len(TRACKED_TICKERS)`), and the Python, pyspark and deltalake versions (via `importlib.metadata.version`; never `import pyspark`). For `NEWSAPI_KEY` and `FMP_KEY` it shows only `set` or `not set`, read from `os.environ` on each request (not from values cached at import).
- **Live logs:** `app.js` opens `new EventSource("/runs/<id>/stream")` and appends each `data` line to `<pre id="log">` as a text node, colouring it by the rules in "What it looks like". On `event: done` it closes and runs `htmx.ajax('GET', '/runs/<id>/partials/header', '#run-header')`. The stream response sets `Cache-Control: no-cache` and `X-Accel-Buffering: no`; the final event's status comes from `db.get_run(id).status`.
- **Page behaviour:** follow "What it looks like" and the Routes table. Job rows poll every 5 s and the status bar every 10 s. Spark links use `settings.link_master` / `link_history` / `link_live`. Errors (400) show as a banner with a `--fail` border.

- [ ] **Step 1: Write the failing tests**

Fixtures in `tests/jobrunner/conftest.py`:
- `client`: `TestClient(create_app(settings, queue=fake_queue, scheduler=fake_scheduler, db=db, start_background=False))`.
- `logged_in`: GET `/login`, read the token with the regex `name="csrf-token" content="([^"]+)"`, POST `/login` with the password and token, and return the client with `.csrf` set.
- `post_with_csrf(client, url, data)`: sends the token in the `X-CSRF-Token` header.
- `login(client, password)`: GET `/login`, read the token, POST `/login`, and return the POST response.

Fakes:
- `fake_scheduler` records `upsert` and `run_now` calls, and `next_run` returns `None`.
- `fake_queue` also has `lines` and a `follow_log` that yields them.

```python
def test_pages_require_login(client):
    r = client.get("/", follow_redirects=False)
    assert (r.status_code, r.headers["location"]) == (303, "/login")

def test_api_status_requires_login(client):
    assert client.get("/api/status").status_code == 401

def test_health_is_public(client):
    assert client.get("/api/health").json() == {"ok": True}

def test_login_rate_limited_after_five_failures(client):
    for _ in range(5):
        assert login(client, password="wrong-password").status_code == 401
    assert login(client, password="wrong-password").status_code == 429

def test_post_without_csrf_is_forbidden(logged_in):
    assert logged_in.post("/jobs/qa_checks/run").status_code == 403

def test_run_enqueues_normalised_params(logged_in, fake_queue):
    r = post_with_csrf(logged_in, "/jobs/pipeline_daily/run", {"tickers": "reliance.ns, ^nsei", "skip_news": "on"})
    assert r.status_code in (200, 303)
    assert fake_queue.enqueued == [("pipeline_daily", {"tickers": "RELIANCE.NS,^NSEI", "skip_news": "on"}, "manual")]

def test_invalid_params_return_400_and_nothing_queued(logged_in, fake_queue):
    r = post_with_csrf(logged_in, "/jobs/pipeline_daily/run", {"tickers": "RELIANCE.NS;rm -rf /"})
    assert r.status_code == 400 and fake_queue.enqueued == []

def test_settings_page_hides_secret_values(logged_in, monkeypatch):
    monkeypatch.setenv("NEWSAPI_KEY", "sekret-123")
    html = logged_in.get("/settings").text
    assert "NEWSAPI_KEY" in html and "sekret-123" not in html and "test-password-123" not in html

def test_run_page_escapes_log_html(logged_in, db, settings):
    log = settings.logs_dir / "r1.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("<script>alert(1)</script>\n", encoding="utf-8")
    db.insert_run(RunRow(id="r1", job_id="qa_checks", params={}, status="SUCCEEDED", trigger="manual",
                         queued_at="2026-12-02T13:30:00+00:00", log_path=str(log)))
    html = logged_in.get("/runs/r1").text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html and "<script>alert(1)" not in html

def test_stream_sends_lines_then_done(logged_in, fake_queue, db): ...
    # finished run r2 (SUCCEEDED); fake_queue.lines = ["a", "b"]
    # body == "data: a\n\ndata: b\n\nevent: done\ndata: SUCCEEDED\n\n"
```
- [ ] **Step 2: Run them and confirm they fail**: `.\.venv\Scripts\python -m pytest tests/jobrunner/test_web.py -q` → FAIL
- [ ] **Step 3: Implement `auth.py`, `main.py`, the templates and the static files.** Download HTMX 2.x from `https://unpkg.com/htmx.org@2/dist/htmx.min.js` into `jobrunner/static/htmx.min.js` and add a first-line comment with the exact version and the date.
- [ ] **Step 4: Run them and confirm they pass**, then run the whole suite: `.\.venv\Scripts\python -m pytest -q` (the runner tests are skipped on Windows)
- [ ] **Step 5: Commit**
```
git add jobrunner/ tests/jobrunner/
git commit -m "feat(jobrunner): black/gold/silver web UI with login, live logs, schedules and tables"
```

---

### Task 7: Container wiring, local check, deploy

**Files:**
- Modify: `deploy/casaos/docker-compose.yml` (add the service; change `x-casaos`), `deploy/casaos/.env.example`

- [ ] **Step 1: Add the service** under `services:`, reusing the anchors from NEW_PLAN_01:
```yaml
  finaimine-jobs:
    <<: *finaimine
    hostname: finaimine-jobs
    depends_on:
      spark-master: { condition: service_healthy }
      spark-worker: { condition: service_started }
    command: ["uvicorn", "--factory", "jobrunner.main:create_app",
              "--host", "0.0.0.0", "--port", "8090"]
    environment:
      <<: *base-env
      DELTA_ENGINE: spark
      DELTA_WAREHOUSE_PATH: /data/delta_warehouse
      ARTIFACTS_DIR: /data/state/artifacts/models
      SPARK_MASTER: spark://spark-master:7077
      SPARK_MASTER_UI_URL: http://spark-master:9080
      SPARK_DRIVER_HOST: auto
      SPARK_DRIVER_BIND_ADDRESS: 0.0.0.0
      SPARK_UI_PORT: "9040"
      SPARK_DRIVER_MEMORY: ${SPARK_DRIVER_MEMORY:-1g}
      SPARK_EXECUTOR_MEMORY: ${SPARK_EXECUTOR_MEMORY:-2g}
      SPARK_SHUFFLE_PARTITIONS: ${SPARK_SHUFFLE_PARTITIONS:-8}
      SPARK_EVENT_LOG_DIR: file:///data/state/spark-events
      JOBRUNNER_STATE_DIR: /data/state
      JOBRUNNER_REPO_DIR: /app
    ports: ["8090:8090", "9040:9040"]
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost:8090/api/health"]
      interval: 30s
      timeout: 5s
      retries: 5
```
In `x-casaos`, set `main: finaimine-jobs`, `port_map: "8090"` and `tagline: { en_us: Run and schedule FinAiMine data jobs }`.

Append to `deploy/casaos/.env.example`:
```
# ---- Job app login (required) ----
# A long password (12+ characters) and a random secret (32+ characters). Make the secret with:
#   python -c "import secrets; print(secrets.token_urlsafe(48))"
JOBRUNNER_PASSWORD=
JOBRUNNER_SECRET_KEY=
```

- [ ] **Step 2: Local check (Docker Desktop).** Add `JOBRUNNER_PASSWORD` and `JOBRUNNER_SECRET_KEY` to your local `deploy/casaos/.env`, then:
```
cd deploy/casaos
docker compose build
docker compose up -d
docker compose run --rm --no-deps pipeline python -m pytest tests/jobrunner -q
```
Expected: every service is `healthy`, every job runner test passes in the container, and http://localhost:8090 shows the login page.

- [ ] **Step 3: Click-through checklist** (at http://localhost:8090):
  1. You can log in. A wrong password five times shows "Too many attempts" (429).
  2. The Jobs page lists every job grouped as in the catalog, and the top bar shows `Spark ● 1 worker`.
  3. **Spark smoke test** → `⟳ Running` (gold) → the live log streams → `✓ Succeeded`. The run appears at http://localhost:9180.
  4. **Full pipeline** with tickers `RELIANCE.NS,TCS.NS,^NSEI` and skip news on → `✓ Succeeded`. The Tables page shows new versions and row counts.
  5. Start **Full pipeline**, then press **Cancel** → `■ Cancelled` within about 20 s.
  6. Press ▶ twice quickly on one job → the second run shows `◌ Queued` and starts after the first.
  7. The Schedules page shows the 3 defaults with next runs in IST. Editing the Daily refresh time and toggling it off and on both work. A cron `0 19 * * 1-5` is refused with the day-names message.
  8. `docker compose restart finaimine-jobs` while a job runs → after the restart, that run shows `✗ Failed` "interrupted by restart".
  9. Settings shows `NEWSAPI_KEY` / `FMP_KEY` as set or not set, never the values.

- [ ] **Step 4: Commit**
```
git add deploy/casaos/docker-compose.yml deploy/casaos/.env.example
git commit -m "feat(deploy): finaimine-jobs service as the CasaOS main app on :8090"
```

- [ ] **Step 5 (👤 Owner): Deploy on the server**
```bash
cd /DATA/AppData/finaimine-src && git pull
cd deploy/casaos
nano .env        # set JOBRUNNER_PASSWORD and JOBRUNNER_SECRET_KEY
docker compose build && docker compose up -d
```
Open `http://<server-ip>:8090` and bookmark it. Run **Spark smoke test** once, then leave the default schedules on. The CasaOS dashboard may list these containers with limited controls; manage them with the commands above. For access away from home, install **Tailscale** from the CasaOS app store; don't open ports on your router.

## Done when

- `docker compose run --rm --no-deps pipeline python -m pytest -q` passes on the server, including `tests/jobrunner`.
- Every item on the Task 7 checklist works on the server at `http://<server-ip>:8090`.
- The weekday 19:00 IST **Daily refresh** has run on its own at least once, and its run shows `✓ Succeeded`.
