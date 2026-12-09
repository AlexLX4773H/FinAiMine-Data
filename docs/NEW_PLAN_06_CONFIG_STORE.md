# FinAiMine Config Store — Implementation Plan

> 🆕 **NEW PLAN** · Status: **implemented** (2026-12-09; progress and rulings in [`NEW_PLAN_06_PROGRESS.md`](NEW_PLAN_06_PROGRESS.md)) · Order: 01 → 03 → 04 → 05 → **06**
>
> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking. Every task ends with a test run and a commit.

**Goal:** These settings live in JSON files in a shared folder that people can read and edit:
- which stocks, indices and mutual funds to track,
- how many years of history to backfill,
- the weights for a stock score.

Every ingest records how far it has loaded, so the next run fetches only what's missing. The job app gets a **Config** page to view and edit these files. Other apps edit them through a JSON API that needs a token. Nothing new runs in the background, so the feature uses no extra memory.

**Architecture:**
- **Store:** `config/store.py` reads, checks and writes the JSON files under `CONFIG_STORE_PATH`, which is `/data/config` in Docker:
  - Files are checked against pydantic models.
  - Every write is atomic.
  - Each file has an ETag (the sha256 of its bytes).
  - The last 20 versions of each file are kept.
  - Missing files are seeded from `config/defaults/`.
- **Run state:** `etl/run_state.py` works out the date windows to fetch for each stock or fund from `state/<source>.json`, and updates that file after a successful upsert. The logic is pure functions with a thin I/O layer.
- **ETL:** the ingests read the universe and `ingestion.json` from the store, not from `.env`:
  - Prices, bhavcopy and mutual funds fetch only their windows.
  - Every step records its last success.
- **Config page:** `jobrunner/pages/config.py`. It has a JSON editor for each config file, the run state, and the saved versions.
- **API:** `/api/config*` and `/api/state*`. These routes accept the session cookie or `Authorization: Bearer` with an API token that the admin creates on the Users page.
- **Deploy:** a new host folder, `/DATA/FinAiMine/config`, is mounted at `/data/config` in all five containers.

**Tech Stack:** pydantic v2 · stdlib `json`, `hashlib`, `os.replace` · FastAPI · Jinja2 · HTMX 2 · SQLite · yfinance · mftool · nselib · Docker Compose · pytest

**Spec:** the **Design** section below (approved 2026-12-09), plus:
- [`NEW_PLAN_03`](NEW_PLAN_03_JOB_RUNNER_UI.md): the app, the queue and the writer lock.
- [`NEW_PLAN_04`](NEW_PLAN_04_WORKSPACE.md): pages and pipelines.
- [`NEW_PLAN_05`](NEW_PLAN_05_USERS_AND_ROLES.md): roles, `need()` and CSRF.

## Global Constraints

- **No new dependencies.** Use pydantic v2 (already in `requirements.txt`), stdlib `json`, `hashlib`, `secrets` and `os.replace`.
- **What goes where:**
  - `.env` keeps secrets and the settings for the machine and the deployment: API keys, `JOBRUNNER_*`, Spark sizing and paths.
  - The config folder holds what data to collect and how.
  - Config files never hold secrets, because the repo is public.
- **Imports:**
  - `config/resources.py` still imports only the standard library.
  - `config/store.py` may import `config.settings` and pydantic, never pyspark.
  - The web process still never imports pyspark.
- **Path lookup.** `config/store.py` reads `settings.CONFIG_STORE_PATH` on every call (`from config import settings`, then `settings.CONFIG_STORE_PATH`), so the `load_settings` fixture in `tests/conftest.py` is enough to point it at a temp folder. Add `CONFIG_STORE_PATH` and `FINAIMINE_CONFIG_DIR` to `SETTINGS_ENV_VARS`.
- **Who writes what.**
  - People write config files, through the Config page, the API or by hand.
  - Only job processes write state files. Every job already runs inside `flock` on the writer lock, so state writes never race.
  - The page and the API change state only by queueing the `reset_state` job.
- **Missing data stays missing.** A key's `last_date` moves only to a date that is present in the loaded rows. Never write a date that wasn't loaded.
- **Dates:**
  - Run-state dates are ISO `YYYY-MM-DD` trading dates.
  - "Today" is the date in Asia/Kolkata.
  - Timestamps are UTC ISO-8601 with seconds.
- **Deploy files.** `docker-compose.yml` and `casaos-app.yml` mount `/data/config` in every service, and `tests/test_deploy_files.py` enforces it.
- **Fixed copy:**
  - Saved: "Saved. Jobs use it from their next run."
  - Not saved: "Not saved: {n} problem(s) below."
  - Stale: "Someone saved this file after you opened it. Your text is below: reload the page, then apply your changes again."
  - Reset queued: "Queued. The next run fetches {keys} again from the configured start."
  - Token created: "Copy this token now. It won't be shown again."
  - Env var ignored (log warning): "{VAR} is set but ignored: this now comes from {path}."
  - A job stopped by a bad file: "{file} line {line} column {col}: {msg}" for broken JSON, "{file}: {loc}: {msg}" for a schema error.

## Review Focus

1. **Upgrading with a full warehouse.** The first run after the upgrade must not refetch 5 years for every stock. The state is bootstrapped from each Bronze table's min and max date per key. → Task 2 test, Task 3 test, Task 9 live check.
2. **A new stock in the same run as old ones.** The new stock gets the full `backfill_years`, and the others fetch only `last_date − overlap_days`. → Task 2 test.
3. **Raising `backfill_years` from 5 to 10.** The older years are fetched once, not on every run. → Task 2 test.
4. **A delisted or renamed ticker.** It returns no rows, keeps its old `last_date`, is listed in `no_data`, and doesn't block the others. → Task 2 test.
5. **A hand edit with broken JSON.** Jobs stop with the file, line and column. The Config page still opens, shows the text and the error, and lets you fix it. → Task 1 test, Task 6 test.
6. **Saves at the same time.** Two saves from the app or the API that start from the same version: the second gets "stale" (412) and writes nothing. A hand edit over SMB is last-writer-wins, as documented. → Task 1 test, Task 7 test.
7. **Bearer tokens.** A token works only on `/api/config*` and `/api/state*`. On the Jobs page (`/`) and every other page it's ignored, so the request is treated as logged out. A reader token can't `PUT`, and a revoked token gets 401 at once. → Task 7 tests.

## File Structure

| File | Responsibility |
|---|---|
| `config/store.py` (new) | Models for every file; load, check, save (atomic, ETag, history); seeding; state read and write |
| `config/defaults/universe.json` (new) | The Nifty 50, `^NSEI` and 8 AMFI schemes (moved out of `config/settings.py`) |
| `config/defaults/ingestion.json` (new) | `backfill_years: 5`, `overlap_days: 5`, the per-source settings |
| `config/defaults/scoring.json` (new) | A `default` profile over factors that already exist in Gold |
| `etl/run_state.py` (new) | `plan_windows`, `plan_sessions`, `apply_results`, `bootstrap_from_frame` (pure); `load_or_bootstrap`, `recording` (I/O) |
| `scripts/run_state.py` (new) | CLI: `reset --source S --keys A,B` and `rebuild [--source S]` |
| `config/settings.py` | Add `CONFIG_STORE_PATH`; remove `TRACKED_TICKERS`, `TRACKED_MF_SCHEMES`, `NIFTY_50_TICKERS`, `GOOGLE_NEWS_RSS_ENABLED`; `equity_tickers(tickers)` takes a list |
| `etl/ingest_prices.py` | Windows from the state; `start` and `end` instead of `period`; `backfill` flag; record results |
| `etl/ingest_bhavcopy.py` | Sessions from the state (`plan_sessions`) |
| `etl/ingest_mutual_funds.py` | NAV history over each scheme's window (`get_scheme_historical_nav_for_dates`) |
| `etl/ingest_news.py`, `etl/ingest_fundamentals.py` | Universe and switches from the store; Google News `when:{lookback_days}d`; record last success |
| `etl/transform_silver.py`, `etl/transform_gold.py`, `etl/qa.py`, `models/train.py` | Record last success or failure |
| `run_pipeline.py` | Universe from the store; `--backfill`; switched-off sources are skipped |
| `scripts/check_sources.py` | Google News switch from `ingestion.json` |
| `jobrunner/jobs.py` | Jobs `reset_state` and `rebuild_state`; `backfill_5y` runs `--backfill` |
| `jobrunner/runner.py` | Passes `FINAIMINE_JOB_RUN_ID` to every child process |
| `jobrunner/db.py` | Migration 3: `api_tokens` |
| `jobrunner/tokens.py` (new) | Make, hash, look up and revoke API tokens |
| `jobrunner/auth.py`, `jobrunner/pages/__init__.py` | `need(role, csrf=False, token=False)`: bearer support on the routes that ask for it |
| `jobrunner/pages/config.py` (new) | The Config page |
| `jobrunner/pages/config_api.py` (new) | `/api/config*` and `/api/state*` |
| `jobrunner/pages/users.py`, `templates/users.html` | The API tokens section (admin) |
| `jobrunner/templates/config.html`, `partials/config_*.html` (new) | The Config page's tabs |
| `jobrunner/main.py` | `ensure_seeded()` at startup; **Data → Config** in the nav; Settings shows the tracked count from the store |
| `docker/Dockerfile` | `ENV CONFIG_STORE_PATH=/data/config`; create `/data/config` owned by `app` |
| `deploy/casaos/docker-compose.yml`, `casaos-app.yml` | Mount the config folder in every service; `FINAIMINE_CONFIG_DIR` on `finaimine-jobs` |
| `.env.example`, `deploy/casaos/.env.example`, `.env.windows.example` | `CONFIG_STORE_PATH` / `FINAIMINE_CONFIG_DIR`; `TRACKED_*` lines replaced by a pointer to `universe.json` |
| `.gitignore` | `config_store/` (the `.venv`'s config folder) |
| `notebooks/00_verify_pyspark_delta.ipynb`, `notebooks/04_delta_explorer.ipynb` | Read the tickers from the store |
| `README.md`, `CLAUDE.md` | The Config section and settings table; an architecture paragraph |
| Tests | `tests/test_config_store.py`, `tests/test_run_state.py`, `tests/test_ingest_windows.py` (new); `tests/jobrunner/test_web_config.py`, `test_api_tokens.py`, `test_web_config_api.py` (new); `test_jobs.py`, `test_runner.py`, `test_config_db.py`, `test_web_roles.py`, `tests/test_deploy_files.py`, `tests/test_scripts.py`, `tests/test_settings.py` (changed) |

---

## Design

### Why

We want one place, easy to read and edit, for two things:
- **What to collect:** stocks, indices, mutual funds, how far back to load, and later the scoring weights.
- **How far each source has got:** the last successful run and the last loaded date, so the next run continues from there.

Other apps (FinAiMine-AI, FinAiMine-UI) must be able to read and change the configuration. The server has 12 GB. Spark peaks around 7 GB and other apps use about 3 GB, so nothing new may sit in memory.

### What exists today (found while designing)

- **Stocks and funds:** `TRACKED_TICKERS` and `TRACKED_MF_SCHEMES` come from `.env`, with defaults written into `config/settings.py:61-88`. Changing them means editing `.env` and re-creating the containers. In CasaOS that's a settings save.
- **How far back to load is fixed in code:**
  - `etl/ingest_prices.py:27` fetches `5y` when the **whole table** is empty and `10d` otherwise.
  - `etl/ingest_bhavcopy.py:100` fetches 15 sessions on an empty table and 7 otherwise.
  - `etl/ingest_news.py:150` fixes Google News at `when:7d`.
- **Nothing records how far each source has been loaded.** So **a stock added today gets only 10 days of history**, unless someone runs **Backfill 5 years**, which refetches all 50 stocks.
- **Mutual funds** load only the latest NAV (`get_scheme_quote`). There's no NAV history.
- **Job runs** are recorded in SQLite (`jobrunner.db`, table `runs`). That's a history of job runs, not of data coverage.
- **Every writing job** runs inside `flock` on `/data/state/locks/writer.lock` (`jobrunner/jobs.py:190`). Two jobs never write at once.
- **No scoring logic** exists in this repo yet.

### Decided with the owner (2026-12-09)

- **Storage:** JSON files, not MongoDB or SQLite.
- **Folder:** a new `/DATA/FinAiMine/config`, not inside the warehouse.
- **Scoring weights** are for a stock score this repo will compute in Gold later. This plan stores and checks them; NEW_PLAN_07 computes the score.
- **Other apps** read *and edit* the configuration through an API.

### Approaches

| Approach | Memory | Pros | Cons |
|---|---|---|---|
| **JSON files in a shared folder (picked)** | 0 MB | Open and edit with any editor or over SMB; back up with `cp`; nothing new to run; works the same in the `.venv` | You build the checks, the atomic writes and the conflict detection yourself (small); no query language |
| MongoDB container | 300–500 MB resident, even with `--wiredTigerCacheSizeGB 0.25` | Network access, queries, Compass | A sixth container on a tight server; a new secret; its own backups; a Mongo instance for Windows development; data files aren't readable JSON |
| Tables in `jobrunner.db` | 0 MB | Transactions for free | No files to open; on Windows Docker it lives in a Docker volume, so other repos can't read it |
| A Delta table | 0 MB idle | Same engine as the data | Needs Spark or `deltalake` to read a few hundred bytes; awkward to hand-edit |

### Decisions

**D1 — JSON files.** The writer lock already orders every write the jobs make, so a database server would add nothing but memory. The files are under 100 KB, and a job reads each one once.

**D2 — The folder.**

| Where | Path |
|---|---|
| Server (CasaOS) | `/DATA/FinAiMine/config` |
| In every container | `/data/config` |
| Compose host-folder setting | `FINAIMINE_CONFIG_DIR`; empty means the Docker volume `finaimine-config` |
| Docker on Windows | `C:\FinAiMine\config` (`FINAIMINE_CONFIG_DIR=C:/FinAiMine/config`) |
| Path the code reads | `CONFIG_STORE_PATH`: `/data/config` in the image (`ENV`), `./config_store` (git-ignored) in the `.venv` |

There are no file locks in this folder, only atomic replaces, so a Windows bind mount is safe. The writer lock stays in `/data/state`, which on Windows is a Docker volume.

**D3 — Two kinds of file.**
```
/data/config/
├── universe.json        stocks, indices, mutual funds            ← people
├── ingestion.json       backfill years, overlap, sources         ← people
├── scoring.json         weight profiles for the future score     ← people
├── state/                                                         ← jobs only
│   ├── prices.json  bhavcopy.json  mutual_funds.json
│   ├── news.json  fundamentals.json
│   └── transform_silver.json  transform_gold.json  train.json  qa.json
└── .history/            <name>.<UTC stamp>.<who>.json, the 20 newest per file
```

**D4 — Schemas.** These are pydantic v2 models with `model_config = ConfigDict(extra="forbid")`, so a mistyped key is an error, not something silently ignored. Every file has `"schema_version": 1`. A file with a newer version than the code knows is refused with "made by a newer FinAiMine".

`universe.json`:
```json
{
  "schema_version": 1,
  "stocks": [
    {"ticker": "RELIANCE.NS", "enabled": true, "name": "Reliance Industries"},
    {"ticker": "TCS.NS", "enabled": true}
  ],
  "indices": [{"ticker": "^NSEI", "enabled": true, "name": "Nifty 50"}],
  "mutual_funds": [{"scheme_code": "120716", "enabled": true}]
}
```
- `ticker` is trimmed and upper-cased, and must match `^[A-Z0-9&^.\-]{1,20}$`, the same character set as `jobs._TICKERS_RE`. Index tickers start with `^`; stock tickers must not.
- `scheme_code` matches `^\d{3,8}$`.
- `name` is optional, up to 80 characters.
- Tickers are unique across stocks and indices, and scheme codes are unique.
- Limits: at most 500 stocks, 20 indices and 200 funds.
- `enabled: false` keeps an entry, and its state, without fetching it.

`ingestion.json`:
```json
{
  "schema_version": 1,
  "backfill_years": 5,
  "overlap_days": 5,
  "sources": {
    "prices":       {"enabled": true},
    "bhavcopy":     {"enabled": true, "backfill_sessions": 15, "max_sessions_per_run": 30},
    "news":         {"enabled": true, "google_news_rss": true, "lookback_days": 7},
    "fundamentals": {"enabled": true},
    "mutual_funds": {"enabled": true, "backfill_history": true}
  }
}
```

| Field | Range |
|---|---|
| `backfill_years` | 1–20 |
| `overlap_days` | 0–30 |
| `backfill_sessions` | 1–1500 |
| `max_sessions_per_run` | 1–250 |
| `lookback_days` | 1–30 |

`scoring.json`:
```json
{
  "schema_version": 1,
  "active_profile": "default",
  "profiles": {
    "default": {
      "description": "Balanced: trend and momentum, checked by sentiment and delivery",
      "weights": {"momentum": 0.25, "trend": 0.2, "rsi": 0.1, "volatility": 0.1,
                  "delivery_spike": 0.15, "sentiment": 0.1, "value": 0.1}
    }
  }
}
```
- Profile names and factor names match `^[a-z][a-z0-9_]{0,39}$`.
- Weights are between 0 and 100, and at least one is above 0. The consumer normalises them.
- `active_profile` must name an existing profile.
- NEW_PLAN_07 adds the list of known factors.

`state/<source>.json` (written by jobs):
```json
{
  "schema_version": 1,
  "source": "prices",
  "last_success": {"run_id": "3f2a9c1b7d4e", "job_run_id": "9c41e0d2a7b3",
                   "finished_at": "2026-12-09T13:42:10+00:00", "rows": 255},
  "last_attempt": {"run_id": "3f2a9c1b7d4e", "finished_at": "2026-12-09T13:42:10+00:00",
                   "status": "succeeded", "error": null, "no_data": ["OLDCO.NS"]},
  "keys": {"RELIANCE.NS": {"covered_from": "2021-12-09", "last_date": "2026-12-09"}}
}
```
- `job_run_id` is set when the job app started the run.
- `status` is `succeeded` or `failed`. `error` is the exception's first line, up to 500 characters.
- Sources without windows (news, fundamentals, transforms, train, QA) have no `keys`.

**D5 — Choosing what to fetch.**

`wanted_start = today − backfill_years` in calendar years. On 29 February it becomes 28 February.

For each key:
- **No state** (a new key): one window, `[wanted_start, today]`.
- **State `{covered_from, last_date}`:**
  - Forward window: `[last_date − overlap_days, today]`. The overlap picks up late corrections, and the MERGE makes re-fetching harmless.
  - If `wanted_start < covered_from`, a backward window too: `[wanted_start, covered_from − 1 day]`.
  - If the two windows touch or overlap, they merge into one.
- **`force_backfill`** (`--backfill`): `[wanted_start, today]` for every key, whatever its state.

Keys whose windows are exactly the same share one window, so they go into one `yf.download(tickers, start, end=today + 1 day)` call. In a normal daily run, every known key shares one window.

After the upsert succeeds, `apply_results` updates each key that got rows:
- `last_date` = the later of the old value and the newest row date.
- `covered_from` = the earlier of the old value and the earliest window start planned for that key. "We asked from here" counts even when the stock listed later, so a stock that listed in 2023 isn't refetched every run.

A key that got **no rows** keeps its old state and is listed in `last_attempt.no_data`.

If the upsert **fails**, only `last_attempt` is written (`status: failed`), and the exception is raised again.

The sources:
- **Prices:** one key per ticker, stocks and indices alike.
- **Mutual funds:** one key per scheme.
  - With `backfill_history: true`, each window comes from `Mftool().get_scheme_historical_nav_for_dates(code, start, end)`. It's in the installed mftool; check its date format and its return shape when you implement.
  - If that call fails for a scheme, fall back to `get_scheme_quote` (today's NAV only), and don't move `covered_from` back. Never fake a backfill.
- **Bhavcopy:** one key, `NSE`. It's a market-wide file per day.
  - `plan_sessions` lists weekdays, oldest first: from `last_date − overlap_days` to today, or the newest `backfill_sessions` weekdays when there's no state.
  - It's capped at `max_sessions_per_run`, so a long gap fills over several runs without hammering NSE.
  - `covered_from` isn't used for bhavcopy, and there's no automatic backward fill.
- **News:** no windows. Google News uses `when:{lookback_days}d`, and `google_news_rss` switches it on or off.
- **Fundamentals, Silver, Gold, training, QA:** no windows. They only record `last_success` and `last_attempt`.

Overrides:
- `--tickers A,B` plans only those keys and leaves the state of the others alone.
- `--period 1mo` (kept) fetches that period for the keys being run. Each key's state is then updated from its own rows: `covered_from` = the earlier of the old value and the key's first row date, and `last_date` from its last row.
- The job `backfill_5y` keeps its id, so existing schedules keep working. It becomes "Backfill (configured years)" and runs `run_pipeline.py --backfill`.

**D6 — Writing safely.**
- **Atomic writes:** write `<name>.json.tmp-<random>` in the same folder, then flush, then `os.fsync`, then `os.replace`. No reader ever sees half a file.
- **ETag:** the sha256 hex of the file's bytes. In HTTP headers it's quoted.
- **Saves must match:** `save_text(name, text, if_match=etag, who=…)` re-reads the file and compares ETags before it writes. A mismatch raises `StaleError` and writes nothing.
- **History:**
  - Before a save replaces a file, the current bytes are copied to `.history/<name>.<YYYYMMDDTHHMMSSZ>.<who>.json`.
  - Only the 20 newest are kept per file.
  - `<who>` is the username, `token-<name>` for an API token, or `restore` for a restore.
  - A hand edit isn't recorded on its own, but it ends up in history as the version before the next app save.
- **Snapshots:** jobs load each file once, when they start. A save during a run applies from the next run.
- **Size:** a config file over 256 KB is refused.
- **Bad files stop jobs.**
  - Broken JSON raises `ConfigError` with the file, line and column.
  - A schema error lists every problem as `{loc: "stocks.3.ticker", msg}`.
  - A job stops at once with that message. Nothing is fetched with half a config.

**D7 — Seeding and upgrading.**
- `store.ensure_seeded(env=os.environ)` runs in two places:
  - when the job app starts (in `create_app`, next to the example notebook),
  - and on a job's first `store.load`.
- It creates each **missing** config file from `config/defaults/` and never overwrites a file that exists.
- **One-time move from `.env`:** while seeding `universe.json`, if `TRACKED_TICKERS` or `TRACKED_MF_SCHEMES` is set, their values replace the defaults.
  - Tickers starting with `^` become indices.
  - Seeding `ingestion.json` takes `GOOGLE_NEWS_RSS_ENABLED`.
  - Each value that's taken logs a line.
- **Afterwards** those variables are ignored, and every load logs the fixed warning while they're still set.
- **No state yet, but a table with rows:** `load_or_bootstrap(source)` first builds the state from the Bronze table:

  | Source | Key | `covered_from` / `last_date` |
  |---|---|---|
  | prices | `ticker` | min / max of `date` |
  | mutual funds | `scheme_code` | min / max of `date` |
  | bhavcopy (key `NSE`) | — | max of `bhav_date` for `last_date` |

  It reads with `config.spark_config.read_delta_table`, so it works on both engines. Upgrading costs one table read, not a 5-year refetch.
- The **`rebuild_state`** job runs the same bootstrap by hand, for recovery.
- **Linking state to runs:** the runner sets `FINAIMINE_JOB_RUN_ID=<run id>` in each child's environment, and the state records it as `job_run_id`, so the Config page can link to `/runs/<id>`.

**D8 — Config page** (`/config`, **Data → Config** in the nav, readers and up).

The tabs are **Universe · Ingestion · Scoring · Run state · History**.

- **Universe, Ingestion and Scoring:**
  - A summary goes first. Universe shows enabled and disabled counts and a table of tickers and funds with their `last_date`. Ingestion shows the values in words. Scoring shows the active profile and its weights as percentages.
  - A JSON editor comes next: a monospace `<textarea>` holding the file's raw text, with **Validate** (reader) and **Save** (contributor). A hidden field holds the ETag the page was rendered with.
  - Problems are listed by path.
  - A file that doesn't parse still opens in the editor, with its error, so it can be fixed in place.
- **Run state:**
  - For each source: last success (in IST, linked to its run), the last attempt with its status, error and `no_data` list.
  - For the windowed sources, a table of keys with `covered_from`, `last_date` and how many weekdays they're behind.
  - Writers see checkboxes and **Reset selected**, which queues `reset_state` with those keys. The next run fetches them from `wanted_start`.
- **History:** each file's saved versions (when and who). **View** shows the old text. **Restore** (contributor) saves it back as a new version, checked like any save.

| Route | Role | What it does |
|---|---|---|
| `GET /config` (`?tab=`) | reader | The page |
| `POST /config/{name}/validate` | reader, CSRF | Checks the posted text; nothing is written |
| `POST /config/{name}` | contributor, CSRF | Saves; form fields `text` and `etag` |
| `GET /config/{name}/history/{version}` | reader | One old version, read-only |
| `POST /config/{name}/restore/{version}` | contributor, CSRF | Restores it |
| `POST /config/state/{source}/reset` | writer, CSRF | Queues `reset_state` |

`{name}` is one of `universe`, `ingestion` or `scoring`. Anything else is a 404. `{source}` is one of `prices`, `bhavcopy` or `mutual_funds`. A `{version}` is a history file name, matched against a strict pattern and never joined into a path unchecked.

**D9 — API for other apps.**

| Method and path | Role | Answer |
|---|---|---|
| `GET /api/config` | reader | `[{name, etag, updated_at, valid}]` |
| `GET /api/config/{name}` | reader | 200: the file as JSON, with `ETag: "<hex>"`. A file that doesn't parse or check gives **422** `{detail, errors, etag}`, so the caller can `PUT` a fix |
| `PUT /api/config/{name}` | contributor | Body: the whole document. Needs `If-Match` (**428** without it). **412** if stale, **422** `{detail, errors:[{loc,msg}]}` if invalid, **413** over 256 KB, **200** `{etag}` when saved |
| `GET /api/config/{name}/history` | reader | `[{version, saved_at, who}]` |
| `POST /api/config/{name}/restore/{version}` | contributor | 200 `{etag}` |
| `GET /api/state` | reader | `{source: {last_success, last_attempt}}` for every source |
| `GET /api/state/{source}` | reader | The whole state file |
| `POST /api/state/{source}/reset` | writer | Body `{"keys": [...]}` → **202** `{run_id}` |

- **Login:** the session cookie, with `X-CSRF-Token` on writes as today, or `Authorization: Bearer fam_<token>`.
- **Where bearer works:** only on routes declared with `web.need(role, csrf=True, token=True)`, which are these API routes.
  - A bearer request skips the CSRF check, because it carries no cookie for a forged page to borrow.
  - On every other route the header is ignored.
- **Bad tokens:** an unknown or revoked token gets **401** `{"detail": "invalid token"}` with `WWW-Authenticate: Bearer`.
- **Tokens:**
  - The admin makes and revokes them on the **Users** page, under "API tokens": a name (same rule as usernames) and a role (`reader`, `writer` or `contributor`, never admin).
  - A token is `fam_` + `secrets.token_urlsafe(32)`. It's shown once, stored as `sha256(token)` hex, and never logged.
  - Revoking takes effect on the next request.
  - `last_used_at` is updated at most once a minute.
- **Callers:** FinAiMine-AI's backend keeps its token in its own git-ignored `.env`. The React UI calls FinAiMine-AI, never this API directly, so no token reaches a browser and no CORS is needed.

**D10 — Resources.** No new process or container, and nothing polls. A job reads each config file once. A page or API call reads only the file it shows. History is capped at 20 versions per file, a few MB at most.

### Known limits (go in the README)

- A hand edit over SMB or in CasaOS Files is last-writer-wins. If the Config page is open on the same file, its next save is refused as stale, which is the safe direction.
- Lowering `backfill_years` doesn't delete old data. It only stops fetching further back.
- Bhavcopy doesn't backfill years on its own (NSE rate limits). Raise `backfill_sessions` and let `max_sessions_per_run` spread the load.
- **Route A (CasaOS) upgrade:** the new mount needs `casaos-app.yml` re-imported (keep your values) or the volume added by hand. Route B picks it up with `docker compose up -d`.

### Left to the builder

- How the templates and partials look, within the existing theme.
- The exact log lines, apart from the fixed copy.
- Whether `plan_windows` returns windows sorted by `(start, keys)` or in another stable order. Tests compare sets.
- How `jobrunner/pages/config_api.py` turns `LoginRequired` and `RoleRequired` into JSON 401 and 403 for `/api/*` paths. Follow what `/api/whoami` does.

### Out of scope / follow-ups

- **NEW_PLAN_07:** compute the stock score in Gold from `scoring.json`, and add the list of known factors.
- Form editors (toggles and number fields) in place of raw JSON.
- Calling the API from a browser (CORS) and a `PATCH` for partial edits.
- Moving Spark sizing or secrets out of `.env`.

---

## Tasks

### Task 1: The store: models, load, save, seeding

**Files:**
- Create: `config/store.py`, `config/defaults/universe.json`, `config/defaults/ingestion.json`, `config/defaults/scoring.json`
- Modify: `config/settings.py` (add `CONFIG_STORE_PATH = _env_path("CONFIG_STORE_PATH", "./config_store")`; settings doesn't create the folder, the store does on first write), `tests/conftest.py` (`SETTINGS_ENV_VARS`), `.gitignore` (`config_store/`)
- Test: `tests/test_config_store.py`

**Interfaces:**
- Produces:
  - `CONFIG_NAMES = ("universe", "ingestion", "scoring")`
  - `STATE_SOURCES = ("prices", "bhavcopy", "mutual_funds", "news", "fundamentals", "transform_silver", "transform_gold", "train", "qa")`
  - `WINDOWED_SOURCES = ("prices", "bhavcopy", "mutual_funds")`
  - `HISTORY_KEEP = 20`, `MAX_BYTES = 256 * 1024`
  - Models: `Universe`, `Ingestion`, `Scoring`, `SourceState`, `KeyRange`
  - `class ConfigError(ValueError)` with `.name` and `.errors: List[Dict[str, str]]` (`loc`, `msg`)
  - `class StaleError(Exception)`
  - `root() -> Path`, `etag_of(data: bytes) -> str`
  - `ensure_seeded(env: Mapping[str, str] = os.environ) -> List[str]`: the names it created
  - `read_text(name) -> Tuple[str, str]`: text and ETag, unchecked
  - `validate_text(name, text) -> BaseModel`: raises `ConfigError`
  - `load(name) -> BaseModel`: seeds if missing, then checks
  - `save_text(name, text, *, if_match: str, who: str) -> str`: the new ETag
  - `list_history(name) -> List[HistoryEntry]`, `read_history(name, version) -> str`, `restore(name, version, *, who) -> str`
  - `tracked_tickers(universe=None) -> List[str]` (enabled stocks, then enabled indices), `tracked_schemes(universe=None) -> List[str]`
  - `load_state(source) -> SourceState` (empty when missing), `save_state(source, state) -> None`

- [ ] **Step 1: Write the failing tests.** They use the `load_settings` fixture with `{"CONFIG_STORE_PATH": str(tmp_path / "cfg")}`. The names in them are placeholders.

```python
from config import store


@pytest.fixture
def cfg(load_settings, tmp_path):
    load_settings({"CONFIG_STORE_PATH": str(tmp_path / "cfg")})
    return tmp_path / "cfg"


def test_defaults_are_valid_and_seeded(cfg):
    assert set(store.ensure_seeded(env={})) == {"universe", "ingestion", "scoring"}
    u = store.load("universe")
    assert "RELIANCE.NS" in store.tracked_tickers(u) and "^NSEI" in store.tracked_tickers(u)
    assert len(u.mutual_funds) == 8
    assert store.ensure_seeded(env={}) == []          # never overwrites


def test_seed_takes_tracked_values_from_env_once(cfg):
    store.ensure_seeded(env={"TRACKED_TICKERS": "tcs.ns, ^NSEI", "TRACKED_MF_SCHEMES": "120716"})
    u = store.load("universe")
    assert [s.ticker for s in u.stocks] == ["TCS.NS"]
    assert [i.ticker for i in u.indices] == ["^NSEI"]
    assert [m.scheme_code for m in u.mutual_funds] == ["120716"]


def test_unknown_key_is_refused(cfg):
    store.ensure_seeded(env={})
    with pytest.raises(store.ConfigError) as err:
        store.validate_text("ingestion", '{"schema_version": 1, "backfil_years": 10}')
    assert any("backfil_years" in e["loc"] for e in err.value.errors)


@pytest.mark.parametrize("bad", ['"ticker": "TCS NS"', '"ticker": "^NSEI"'])  # a space; an index among stocks
def test_bad_stock_ticker_is_refused(cfg, bad):
    with pytest.raises(store.ConfigError):
        store.validate_text("universe", '{"schema_version": 1, "stocks": [{%s, "enabled": true}],'
                                        ' "indices": [], "mutual_funds": []}' % bad)


def test_broken_json_names_line_and_column(cfg):
    with pytest.raises(store.ConfigError) as err:
        store.validate_text("scoring", '{\n  "schema_version": 1,\n  "profiles": {\n}')
    assert "line" in str(err.value) and "column" in str(err.value)


def test_stale_save_writes_nothing(cfg):
    store.ensure_seeded(env={})
    text, tag = store.read_text("ingestion")
    store.save_text("ingestion", text.replace('"backfill_years": 5', '"backfill_years": 10'), if_match=tag, who="ana")
    with pytest.raises(store.StaleError):
        store.save_text("ingestion", text, if_match=tag, who="ben")
    assert store.load("ingestion").backfill_years == 10


def test_history_keeps_the_20_newest(cfg):
    store.ensure_seeded(env={})
    for years in range(1, 23):
        text, tag = store.read_text("ingestion")
        new = re.sub(r'"backfill_years": \d+', f'"backfill_years": {years}', text)
        store.save_text("ingestion", new, if_match=tag, who="ana")
    assert len(store.list_history("ingestion")) == 20


def test_save_leaves_no_temp_files(cfg):
    store.ensure_seeded(env={})
    text, tag = store.read_text("scoring")
    store.save_text("scoring", text, if_match=tag, who="ana")
    assert not list(cfg.glob("*.tmp*"))


def test_state_round_trip(cfg):
    st = store.load_state("prices")
    assert st.keys == {} and st.last_success is None
    st.keys["TCS.NS"] = store.KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))
    store.save_state("prices", st)
    assert store.load_state("prices").keys["TCS.NS"].last_date == date(2026, 12, 8)
```

  Also test these:
  - A scoring profile with all weights at 0 is refused.
  - An `active_profile` that doesn't exist is refused.
  - A duplicate ticker is refused.
  - A file over 256 KB is refused.
  - `schema_version: 2` gives "made by a newer FinAiMine".
  - `load` logs the fixed warning when `TRACKED_TICKERS` is set after seeding.
  - `read_history` refuses `../x` and anything else that doesn't match the version pattern.
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/test_config_store.py -q`. Expected: FAIL (`ModuleNotFoundError: config.store`).
- [ ] **Step 3: Implement.**
  - Move the Nifty 50 list and the 8 schemes from `config/settings.py` into `config/defaults/universe.json`, so the defaults don't change.
  - Leave `settings.TRACKED_*` in place until Task 3, which removes them together with their callers.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(config): JSON config store with checks, atomic saves, ETags and history"`

### Task 2: Run state: windows, results, bootstrap

**Files:**
- Create: `etl/run_state.py`
- Test: `tests/test_run_state.py`

**Interfaces:**
- Consumes: `store.KeyRange`, `store.load_state`, `store.save_state` (Task 1).
- Produces:
  - `Window(start: date, end: date, keys: Tuple[str, ...])`: frozen, with both ends inclusive.
  - `wanted_start(today, years) -> date`, `today_ist() -> date`
  - `plan_windows(keys, state: Mapping[str, KeyRange], today, backfill_years, overlap_days, force_backfill=False) -> List[Window]`
  - `plan_sessions(last_date: Optional[date], today, backfill_sessions, overlap_days, max_per_run) -> List[date]`
  - `apply_results(state, windows, loaded: Mapping[str, Tuple[date, date]]) -> Tuple[Dict[str, KeyRange], List[str]]`: the new state and the `no_data` keys
  - `bootstrap_from_frame(df, key_col, date_col) -> Dict[str, KeyRange]`
  - `load_or_bootstrap(source) -> SourceState`: bootstraps from the Bronze table when the state is missing and the table has rows
  - `recording(source, run_id)`: a context manager. Success writes `last_success` and `last_attempt`; an exception writes `last_attempt(status="failed")` and is raised again. The object it yields has `.rows`, `.keys` and `.no_data` for the step to fill in. `job_run_id` comes from `FINAIMINE_JOB_RUN_ID`.

- [ ] **Step 1: Write the failing tests.**

```python
from etl.run_state import Window, apply_results, plan_sessions, plan_windows, wanted_start
from config.store import KeyRange

TODAY = date(2026, 12, 9)          # a Wednesday
KNOWN = {"TCS.NS": KeyRange(covered_from=date(2021, 12, 9), last_date=date(2026, 12, 8))}


def test_new_key_gets_the_full_backfill():
    assert plan_windows(["INFY.NS"], {}, TODAY, 5, 5) == [Window(date(2021, 12, 9), TODAY, ("INFY.NS",))]


def test_known_key_fetches_from_last_date_minus_overlap():
    assert plan_windows(["TCS.NS"], KNOWN, TODAY, 5, 5) == [Window(date(2026, 12, 3), TODAY, ("TCS.NS",))]


def test_new_and_known_keys_in_one_run():
    got = set(plan_windows(["TCS.NS", "INFY.NS"], KNOWN, TODAY, 5, 5))
    assert got == {Window(date(2026, 12, 3), TODAY, ("TCS.NS",)), Window(date(2021, 12, 9), TODAY, ("INFY.NS",))}


def test_known_keys_share_one_window():
    state = {**KNOWN, "INFY.NS": KNOWN["TCS.NS"]}
    assert plan_windows(["TCS.NS", "INFY.NS"], state, TODAY, 5, 5) == [
        Window(date(2026, 12, 3), TODAY, ("INFY.NS", "TCS.NS"))]


def test_raising_backfill_years_fills_the_gap_once():
    windows = plan_windows(["TCS.NS"], KNOWN, TODAY, 10, 5)
    assert Window(date(2016, 12, 9), date(2021, 12, 8), ("TCS.NS",)) in windows
    new, no_data = apply_results(KNOWN, windows, {"TCS.NS": (date(2016, 12, 12), TODAY)})
    assert new["TCS.NS"] == KeyRange(covered_from=date(2016, 12, 9), last_date=TODAY) and no_data == []
    assert plan_windows(["TCS.NS"], new, TODAY, 10, 5) == [Window(date(2026, 12, 4), TODAY, ("TCS.NS",))]


def test_key_without_rows_keeps_its_state_and_is_reported():
    state = {**KNOWN, "OLDCO.NS": KeyRange(covered_from=date(2021, 12, 9), last_date=date(2025, 1, 10))}
    windows = plan_windows(["TCS.NS", "OLDCO.NS"], state, TODAY, 5, 5)
    new, no_data = apply_results(state, windows, {"TCS.NS": (date(2026, 12, 3), TODAY)})
    assert new["OLDCO.NS"] == state["OLDCO.NS"] and no_data == ["OLDCO.NS"]


def test_a_stock_listed_late_is_not_refetched_every_run():
    windows = plan_windows(["NEWIPO.NS"], {}, TODAY, 5, 5)
    new, _ = apply_results({}, windows, {"NEWIPO.NS": (date(2024, 3, 1), TODAY)})
    assert new["NEWIPO.NS"].covered_from == date(2021, 12, 9)
    assert plan_windows(["NEWIPO.NS"], new, TODAY, 5, 5) == [Window(date(2026, 12, 4), TODAY, ("NEWIPO.NS",))]


def test_force_backfill_ignores_last_date():
    assert plan_windows(["TCS.NS"], KNOWN, TODAY, 5, 5, force_backfill=True) == [
        Window(date(2021, 12, 9), TODAY, ("TCS.NS",))]


def test_leap_day():
    assert wanted_start(date(2028, 2, 29), 5) == date(2023, 2, 28)


def test_bhavcopy_continues_oldest_first_weekdays_only_and_capped():
    days = plan_sessions(date(2026, 10, 1), TODAY, backfill_sessions=15, overlap_days=5, max_per_run=30)
    assert days[0] == date(2026, 9, 28)            # 26 Sep is a Saturday
    assert len(days) == 30 and all(d.weekday() < 5 for d in days) and days == sorted(days)


def test_bhavcopy_without_state_takes_the_newest_backfill_sessions():
    days = plan_sessions(None, TODAY, backfill_sessions=15, overlap_days=5, max_per_run=30)
    assert len(days) == 15 and days[-1] == TODAY
```

  Also test these:
  - `bootstrap_from_frame` on a small frame gives the min and max date per key.
  - `load_or_bootstrap("prices")` against a temporary Delta table written with `write_delta_table` (the `deltalake` engine) builds the state, writes it, and leaves an existing state file alone.
  - `recording` writes `last_success` on success, and on an exception writes `last_attempt.status == "failed"` and raises the exception again.
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/test_run_state.py -q`. Expected: FAIL (`ModuleNotFoundError`).
- [ ] **Step 3: Implement** the rules in D5. Keep the planning functions free of I/O.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(etl): plan fetch windows from run state and record what was loaded"`

### Task 3: Ingests and the pipeline use the store

**Files:**
- Modify: `etl/ingest_prices.py`, `etl/ingest_bhavcopy.py`, `etl/ingest_mutual_funds.py`, `etl/ingest_news.py`, `etl/ingest_fundamentals.py`, `etl/transform_silver.py`, `etl/transform_gold.py`, `etl/qa.py`, `models/train.py`, `run_pipeline.py`, `scripts/check_sources.py`, `config/settings.py`, `jobrunner/main.py` (the Settings page's "Tracked tickers" row counts `store.tracked_tickers()`), `notebooks/00_verify_pyspark_delta.ipynb`, `notebooks/04_delta_explorer.ipynb`, `.env.example`
- Test: `tests/test_ingest_windows.py` (new), `tests/test_settings.py`, existing ingest tests

**Interfaces:**
- Consumes: Tasks 1 and 2.
- Produces:
  - `fetch_yfinance_prices(tickers, period=None, start=None, end=None)`. `end` is exclusive, as in yfinance. The caller passes `window.end + 1 day`.
  - `run_ingest_prices(tickers=None, period=None, run_id=None, backfill=False)`
  - `run_ingest_mutual_funds(scheme_codes=None, run_id=None, backfill=False)`
  - `run_pipeline.py --backfill`
  - `settings.equity_tickers(tickers: Sequence[str])`, which now needs its argument.

- [ ] **Step 1: Write the failing tests.** Monkeypatch `yf.download`, the mftool calls and `upsert_delta_table`, and point the store at a temp folder:
  - A new ticker and a known ticker in one run make two `yf.download` calls. Assert their `start` and `end`.
  - After the run, `state/prices.json` has both tickers, and `last_date` is the newest row date the mock returned.
  - A ticker for which the mock returns nothing ends up in `last_attempt.no_data`, and its state is unchanged.
  - If `upsert_delta_table` raises, the state's `keys` are unchanged and `last_attempt.status == "failed"`.
  - `backfill=True` fetches from `wanted_start` for every ticker.
  - `--period 1mo` passes `period` and no `start`.
  - `sources.prices.enabled: false` makes no download, and the step logs that it was skipped.
  - Mutual funds with `backfill_history` call `get_scheme_historical_nav_for_dates` with the window. If that raises, they fall back to `get_scheme_quote` and `covered_from` doesn't move back.
  - Bhavcopy calls `fetch_bhavcopy_day` for exactly the days from `plan_sessions`.
  - Google News URLs use `when:{lookback_days}d`.
  - `config.settings` no longer has `TRACKED_TICKERS`. In `tests/test_settings.py`, replace the assertions about it.
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/test_ingest_windows.py tests/test_settings.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement.**
  - Each ingest checks its own `enabled` switch, so running a single module respects it too.
  - Silver, Gold, QA and training wrap their work in `run_state.recording(...)`.
  - Remove `NIFTY_50_TICKERS`, `TRACKED_*` and `GOOGLE_NEWS_RSS_ENABLED` from `config/settings.py`, and point the notebooks at `store.tracked_tickers()`.
  - In `.env.example`, replace the `TRACKED_*` lines with: "The stocks and funds are in `config_store/universe.json` (the job app's Config page in Docker)."
- [ ] **Step 4: Run the whole suite, then a real run.**
  - Run `python -m pytest -q`. Expected: all PASS.
  - Then run `python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news` twice. The second run logs a window starting at `last_date − 5 days`.
- [ ] **Step 5: Commit.** `git commit -m "feat(etl): ingests fetch from each key's last loaded date; universe comes from the config store"`

### Task 4: Jobs: reset and rebuild the run state; backfill from config

**Files:**
- Create: `scripts/run_state.py`
- Modify: `jobrunner/jobs.py`, `jobrunner/runner.py` (add `"FINAIMINE_JOB_RUN_ID": run.id` to the child's `env` at `runner.py:310`)
- Test: `tests/jobrunner/test_jobs.py`, `tests/jobrunner/test_runner.py`, `tests/test_scripts.py`

**Interfaces:**
- Produces these jobs:
  - `JobSpec("reset_state", "Maintenance", "Reset last loaded dates", "Forget the last loaded date of some stocks or funds; the next run fetches them from the configured start.", ("python", "-m", "scripts.run_state", "reset"), ("source", "keys"), 5)`
  - `JobSpec("rebuild_state", "Maintenance", "Rebuild run state from tables", "Read the first and last date of every stock and fund from the Bronze tables into the run state.", ("python", "-m", "scripts.run_state", "rebuild"), ("source",), 30)`
  - `backfill_5y` keeps its id. Its title becomes "Backfill (configured years)", it runs `_PIPELINE + ("--backfill",)`, and its description says it fetches every stock and fund from `backfill_years` in `ingestion.json`.
  - `pipeline_daily`'s description becomes "…prices continue from each ticker's last loaded date."
- Parameters:
  - `source` must be one of `WINDOWED_SOURCES`.
  - `keys` uses the `tickers` rule: comma-separated, up to 100, upper-cased. Scheme codes and `NSE` fit it.
  - `build_argv` maps them to `--source` and `--keys`.

- [ ] **Step 1: Write the failing tests:**
  - An unknown `source` is refused.
  - `keys` with a space or a `/` is refused.
  - The argv of `reset_state` ends with `scripts.run_state reset --source prices --keys TCS.NS,INFY.NS`.
  - The argv of `backfill_5y` contains `--backfill`.
  - The runner's child env holds `FINAIMINE_JOB_RUN_ID`, in the existing Linux-only runner test, which skips on Windows.
  - `scripts.run_state reset` removes only the listed keys.
  - `rebuild` rewrites the state from a temporary table.
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_jobs.py tests/test_scripts.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(jobs): reset and rebuild run state; backfill uses the configured years"`

### Task 5: The config folder in every container

**Files:**
- Modify: `docker/Dockerfile` (`ENV CONFIG_STORE_PATH=/data/config`; add `/data/config` to the `mkdir -p … && chown -R app:app /data` line)
- Modify: `deploy/casaos/docker-compose.yml`:
  - In `x-finaimine.volumes`, add `${FINAIMINE_CONFIG_DIR:-finaimine-config}:/data/config`.
  - Under `volumes:`, add `finaimine-config: {}`.
  - On `finaimine-jobs`, add `FINAIMINE_CONFIG_DIR: ${FINAIMINE_CONFIG_DIR:-}`.
- Modify: `deploy/casaos/casaos-app.yml`:
  - In every service, add `/DATA/FinAiMine/config:/data/config`.
  - On `finaimine-jobs`, add `FINAIMINE_CONFIG_DIR: "/DATA/FinAiMine/config"`.
- Modify: `deploy/casaos/.env.example` (`FINAIMINE_CONFIG_DIR=/DATA/FinAiMine/config`), `deploy/casaos/.env.windows.example` (`FINAIMINE_CONFIG_DIR=C:/FinAiMine/config`)
- Modify: `jobrunner/config.py` (`Settings.host_config_dir` from `FINAIMINE_CONFIG_DIR`, shown on the Config page as the host path)
- Test: `tests/test_deploy_files.py`

- [ ] **Step 1: Write the failing tests.**
  - Add `"/DATA/FinAiMine/config:/data/config"` to the `VOLUMES` list at the top of `tests/test_deploy_files.py`. `test_casaos_app_matches_the_main_compose_file` already checks every CasaOS service against that list.
  - Then add these, mirroring `test_notebooks_folder_is_mounted_everywhere`. `yaml.safe_load` resolves the `<<: *finaimine` merge, so every service lists its volumes.

```python
def test_config_folder_is_mounted_everywhere():
    for name in ALWAYS_ON:
        assert "${FINAIMINE_CONFIG_DIR:-finaimine-config}:/data/config" in MAIN["services"][name]["volumes"], name


def test_main_compose_keeps_config_in_a_volume_unless_a_folder_is_given():
    assert "finaimine-config" in MAIN["volumes"]


def test_image_points_the_store_at_the_config_folder():
    assert "CONFIG_STORE_PATH=/data/config" in (ROOT / "docker/Dockerfile").read_text(encoding="utf-8")
```
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/test_deploy_files.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement.** In the README's server step 1, add `/DATA/FinAiMine/config` to the `mkdir` and `chown` lines, and add `C:\FinAiMine\config` to the Windows `mkdir`.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(deploy): mount the shared config folder in every container"`

### Task 6: Config page

**Files:**
- Create: `jobrunner/pages/config.py`, `jobrunner/templates/config.html`, `jobrunner/templates/partials/config_editor.html`, `partials/config_state.html`, `partials/config_history.html`
- Modify: `jobrunner/main.py`:
  - Register the page.
  - Add `("/config", "Config", False, "reader")` to the **Data** nav section.
  - Call `store.ensure_seeded()` in `create_app`. Log and continue on `OSError`, as the example-notebook seeding does.
- Test: `tests/jobrunner/test_web_config.py` (new), `tests/jobrunner/test_web_roles.py` (add the routes in D8 to `EXPECTED_ROLES`)

- [ ] **Step 1: Write the failing tests:**
  - A reader sees all five tabs, and no **Save** or **Reset selected**.
  - A contributor saves a valid edit and sees "Saved. Jobs use it from their next run.", and the file on disk changed.
  - An invalid edit shows "Not saved: 1 problem(s) below." with `backfill_years`, keeps the posted text, and leaves the file unchanged.
  - A save with an old `etag` shows the stale message and keeps the posted text.
  - With `universe.json` holding broken JSON, `GET /config?tab=universe` returns 200 and shows the text and the line/column error.
  - A writer's **Reset selected** queues a `reset_state` run with `source` and `keys`, and shows the queued message. A reader's POST gets 403.
  - Restore puts an old version back and adds a history entry `restore`.
  - A `version` like `..%2Funiverse.json` gives 404.
  - The run-state tab links `job_run_id` to `/runs/<id>`.
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_web_config.py tests/jobrunner/test_web_roles.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement.** Queue the reset the same way `POST /jobs/{job_id}/run` does: `queue.enqueue("reset_state", params, "manual", started_by=request.state.user.name)`.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(config): Config page to view and edit the config files and the run state"`

### Task 7: API tokens and the config API

**Files:**
- Create: `jobrunner/tokens.py`, `jobrunner/pages/config_api.py`
- Modify: `jobrunner/db.py`:
  - Migration 3:

    ```sql
    CREATE TABLE api_tokens (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL UNIQUE,
      role TEXT NOT NULL CHECK (role IN ('reader','writer','contributor')),
      token_hash TEXT NOT NULL UNIQUE,
      created_at TEXT NOT NULL,
      last_used_at TEXT,
      revoked INTEGER NOT NULL DEFAULT 0
    );
    ```

  - Methods to insert, list, get by hash, revoke, and touch `last_used_at`.
- Modify: `jobrunner/auth.py` (`need(role, csrf=False, token=False)`), `jobrunner/pages/__init__.py` (the `Web.need` type), `jobrunner/pages/users.py`, `jobrunner/templates/users.html`
- Test: `tests/jobrunner/test_api_tokens.py`, `tests/jobrunner/test_web_config_api.py` (new); `tests/jobrunner/test_config_db.py` (v2 → v3 keeps users, runs and pipelines); `tests/jobrunner/test_web_roles.py`

**Interfaces:**
- Produces:
  - `tokens.PREFIX = "fam_"`
  - `tokens.create(db, name, role) -> str`: returns the plain token once
  - `tokens.resolve(db, raw) -> Optional[CurrentUser]`: the existing `jobrunner.users.CurrentUser`, with `name=f"token-{token name}"` and the token's role. `.can(role)` then follows the same role order as users, and `started_by` and the history's `who` need no special case.
- **`need(role, csrf, token=True)`:**
  - With `Authorization: Bearer …`: resolve the token, set `request.state.user` and `request.state.auth = "token"`, check the role, and skip CSRF.
  - Without the header: today's session path.
- **`need(role, csrf, token=False)`:** never reads the header.

- [ ] **Step 1: Write the failing tests** (`TEST_TOKEN_NAME = "finaimine-ai"`):

```python
def test_bearer_reads_config_and_gets_an_etag(client, admin_token):
    r = client.get("/api/config/universe", headers={"Authorization": f"Bearer {admin_token('reader')}"})
    assert r.status_code == 200 and r.headers["ETag"].startswith('"') and "stocks" in r.json()


def test_put_needs_if_match_and_refuses_stale(client, admin_token):
    auth = {"Authorization": f"Bearer {admin_token('contributor')}"}
    doc = client.get("/api/config/ingestion", headers=auth)
    body = {**doc.json(), "backfill_years": 10}
    assert client.put("/api/config/ingestion", json=body, headers=auth).status_code == 428
    ok = client.put("/api/config/ingestion", json=body, headers={**auth, "If-Match": doc.headers["ETag"]})
    assert ok.status_code == 200
    stale = client.put("/api/config/ingestion", json=body, headers={**auth, "If-Match": doc.headers["ETag"]})
    assert stale.status_code == 412


def test_reader_token_cannot_write(client, admin_token):
    auth = {"Authorization": f"Bearer {admin_token('reader')}", "If-Match": '"x"'}
    assert client.put("/api/config/ingestion", json={}, headers=auth).status_code == 403


def test_bearer_is_ignored_outside_the_api(client, admin_token):
    r = client.get("/", headers={"Authorization": f"Bearer {admin_token('contributor')}"},  # the Jobs page
                   follow_redirects=False)
    assert r.status_code in (302, 303, 401)


def test_revoked_token_is_refused_at_once(client, admin_token, db):
    raw = admin_token("reader")
    tokens.revoke(db, TEST_TOKEN_NAME)
    r = client.get("/api/config", headers={"Authorization": f"Bearer {raw}"})
    assert r.status_code == 401 and r.headers["WWW-Authenticate"] == "Bearer"
```

  Also test these:
  - An invalid `PUT` body gives 422 with `errors[*].loc`, and over 256 KB gives 413.
  - `POST /api/state/prices/reset` with a writer token gives 202 and a queued `reset_state` run started by `token-finaimine-ai`.
  - `GET /api/state` lists every source.
  - A cookie `PUT` without `X-CSRF-Token` gives 403.
  - The plain token appears in the creation response only once. The Users page and the DB hold only its hash.
  - Only the admin can create or revoke tokens.
  - The token's name follows the username rule.
  - The history entry from an API save has `who == "token-finaimine-ai"`.
- [ ] **Step 2: Run them and check they fail.** Run `python -m pytest tests/jobrunner/test_api_tokens.py tests/jobrunner/test_web_config_api.py tests/jobrunner/test_config_db.py -q`. Expected: FAIL.
- [ ] **Step 3: Implement.** On `/api/*` paths, `LoginRequired` and `RoleRequired` answer with JSON 401 and 403, never a redirect.
- [ ] **Step 4: Run the whole suite and check it passes.** Run `python -m pytest -q`. Expected: all PASS.
- [ ] **Step 5: Commit.** `git commit -m "feat(api): config and run-state API with admin-issued API tokens"`

### Task 8: Docs

**Files:**
- Modify: `README.md`:
  - A new section, **Config and run state**:
    - what each file holds and where it lives,
    - the three ways to edit: the Config page, SMB or CasaOS Files, and the API (a `curl` example with `fam_<token>` as a placeholder),
    - the run-state rules in plain words,
    - the known limits.
  - "How it works": prices continue from each ticker's last loaded date, and a new stock gets `backfill_years`.
  - "Stop it…": a gap of any length fills itself on the next run.
  - First run, step 3: the first run downloads `backfill_years` (5 by default).
  - Backup row: add `/DATA/FinAiMine/config`.
  - Settings table: remove `TRACKED_*` and `GOOGLE_NEWS_RSS_ENABLED`; add `CONFIG_STORE_PATH` and `FINAIMINE_CONFIG_DIR`.
  - Repo layout: `config/` gains `store.py` and `defaults/`.
  - Route A upgrade note: re-import `casaos-app.yml` for the new mount.
  - Docs table: set the status to *implemented*.
- Modify: `CLAUDE.md`. Add a **Config store** paragraph under Architecture:
  - The files and `CONFIG_STORE_PATH`.
  - People write config; only jobs write state, under the writer lock.
  - Add a source by adding it to `STATE_SOURCES` and wrapping its work in `run_state.recording`.
  - Bearer tokens only on `token=True` routes.
- Modify: this file. Set the status to **implemented** and the date.

- [ ] **Step 1: Write the docs.**
- [ ] **Step 2: Check them.** Run `python -m pytest tests/test_deploy_files.py -q`, since some deploy tests read the README. Expected: PASS.
- [ ] **Step 3: Commit.** `git commit -m "docs(config): config store, run state and config API"`

### Task 9: End-to-end check in Docker

- [ ] **Step 1: Run the Linux and Spark tests.**
  - `cd deploy/casaos; docker compose build; docker compose up -d`
  - `docker compose run --rm pipeline python -m pytest -q -m "spark or not spark"`
  - Expected: all PASS.
- [ ] **Step 2: Check the upgrade path.** Against a warehouse that already has prices and no `state/` folder:
  - Run **Full pipeline (incremental)**.
  - The log shows "bootstrapped prices state from bronze.prices", and one window that starts 5 days before the last date.
  - `state/prices.json` exists.
- [ ] **Step 3: Check a new stock.** Add a stock on the Config page, then run **Prices (yfinance)**:
  - The new stock gets `backfill_years` of rows.
  - The others fetch only the overlap.
  - Run state shows the new `last_date`.
- [ ] **Step 4: Check the API.**
  - Create a contributor token on Users.
  - `curl -s -H "Authorization: Bearer fam_<token>" http://localhost:8090/api/config/ingestion -D -` returns 200 with an `ETag`.
  - A `PUT` with an old ETag returns 412.
  - A reader token's `PUT` returns 403.
  - `curl -H "Authorization: Bearer fam_<token>" http://localhost:8090/` (the Jobs page) is redirected to login.
- [ ] **Step 5: Check resources.** `docker stats` shows no new container and no change in idle memory.
