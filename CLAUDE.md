# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Indian-stocks Delta Lake warehouse (Bronze → Silver → Gold → return model) plus a FastAPI/HTMX job app ("jobrunner") that runs, schedules and inspects the jobs, with a JupyterLab workspace and a read-only SQL editor. README.md is the user guide (deploy, sizing, roles); this file covers what you need when changing code.

## Commands

Development happens on Windows in `.venv` (PowerShell):

```powershell
pip install -r requirements-dev.txt
python -m pytest -q                                              # default run: excludes -m spark
python -m pytest tests/jobrunner/test_jobs.py::test_name -q       # one test
python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news   # quick pipeline subset
python -m etl.transform_gold                                     # any single step runs as a module
```

`pytest.ini` sets `pythonpath = .` and `addopts = -m "not spark"`. Tests that need flock, process groups or `/proc` skip on Windows. To run those and the Spark integration tests, start the compose stack and run them inside the image:

```powershell
cd deploy/casaos; docker compose run --rm pipeline python -m pytest -q -m "spark or not spark"
```

There is no linter or formatter config in the repo.

## Architecture

### Delta I/O: one API, two engines
All table reads and writes go through `config/spark_config.py`: `write_delta_table`, `read_delta_table`, `upsert_delta_table` (MERGE on natural keys, last write wins, duplicates dropped before the write). `DELTA_ENGINE` picks the engine:
- `deltalake` (Windows dev default): the Rust writer, falling back to Spark and then to raw parquet.
- `spark` (Docker): every operation goes through Spark, and errors are raised with no fallback.

ETL modules pass pandas frames and table paths from `config.settings.TABLE_PATHS`. They don't call Spark directly. The key `bronze_prices` becomes the catalog name `bronze.prices` (`workspace/catalog.py` splits the key at the first underscore), so a new table needs only a `TABLE_PATHS` entry.

`config/settings.py` loads `.env` and creates the warehouse folders when it is imported. Tests that depend on settings use the `load_settings` fixture in `tests/conftest.py`, which reloads the module with a clean environment and doesn't read `.env`. If you add an env var that settings reads, add it to `SETTINGS_ENV_VARS` there. `config/resources.py` (Spark sizing, run by every container's entrypoint) imports only the standard library and must never import `config.settings`.

`FINAIMINE_SPARK_ROLE=interactive` (notebooks, SQL editor) forces a small `local[N]` Spark with a scratch SQL warehouse, so interactive work never takes the cluster's executor away from a job.

### Config store (`config/store.py`, `etl/run_state.py`)
What to collect lives in JSON files under `CONFIG_STORE_PATH` (`./config_store` in dev, git-ignored; `/data/config` in Docker): `universe.json`, `ingestion.json` and `scoring.json`, which are pydantic models with `extra="forbid"`, seeded from `config/defaults/`. Next to them are `state/<source>.json` and `.history/`. Code reads them through `store.load(name)`, `store.tracked_tickers()` and `store.tracked_schemes()`. `config.settings` no longer has `TRACKED_*` or `GOOGLE_NEWS_RSS_ENABLED`, and `.env` keeps only machine settings and secrets.
- **People write config** through the Config page, SMB or the API. App and API saves go through `store.save_text` with the file's ETag (atomic write, and the replaced version goes to `.history/`).
- **Only jobs write `state/`**, under the writer lock. `run_state.plan_windows` and `apply_results` decide each key's fetch window from its `last_date`. A watermark only moves to dates present in the loaded rows.
- **Adding a source:** add it to `STATE_SOURCES` (also to `WINDOWED_SOURCES` and `run_state.BOOTSTRAP` if it loads by date), and wrap its work in `run_state.recording(source, run_id)`.
- Tests get an empty store per test from an autouse fixture in `tests/conftest.py`.

### Job app (`jobrunner/`)
- **The web process never imports pyspark.** Every run is a child process: an argv list with no shell, wrapped in `flock` on the shared writer lock (`jobs.flock_prefix`). The child becomes the Spark driver. Exit code 75 means the writer lock was busy. The Tables page reads Delta through `deltalake` only.
- **Schedules** (`scheduler.py`): APScheduler holds them in memory only, so `schedules.last_due_at` records when each was last handled. `_catch_up` (2 min after start, then every 5 min) queues a missed one once; `_fire` skips what it already queued. Changing the cron, target or state of a schedule resets it.
- **Run targets** (`targets.py`): a single string is stored in `runs.job_id` and `schedules.job_id`. It has three forms: a job id from `jobs.JOBS`, `pipeline:<id>`, or `notebook:<relative path>` (run with papermill).
- **Adding a job:** add a `JobSpec` to `jobs.JOBS`. Parameters are whitelisted: allow them in `validate_params` and map them to flags in `build_argv`.
- **Queue** (`runner.py`): one run at a time. A pipeline holds the single slot for all its steps, each step is a child run with `parent_run_id`, and the first failure marks the remaining steps SKIPPED.
- **API tokens:** `need(role, csrf, token=True)` also accepts `Authorization: Bearer fam_…`. Tokens are made by the admin on the Users page and stored as sha256 in `api_tokens` (`jobrunner/tokens.py`). Only the `/api/config*` and `/api/state*` routes pass `token=True`, and `test_web_roles.py` fails if another route does. A token request skips CSRF; every other route never reads the header.
- **Routes:** `main.create_app` holds the core pages. Feature pages live in `jobrunner/pages/*.py`, each with `register(app, web)` taking the shared `Web` context (including `pages/profile.py` for `/api/me/*` profile/email/password/access requests and `/ui/signup*`). Every route declares `dependencies=web.need("<role>")`, and every POST uses `web.need("<role>", csrf=True)`. Roles, lowest to highest: viewer < reader < writer < contributor < admin. The admin comes only from `JOBRUNNER_USERNAME`/`JOBRUNNER_PASSWORD` and is never stored in the DB.
- **Accounts, passwords and mirror:** `jobrunner/passwords.py` hashes new passwords with Argon2id (`m=65536, t=3, p=1`), verifies legacy fixed-cost scrypt (upgrading on login via CAS without changing `session_epoch`; a busy upgrade is skipped so login still succeeds), and bounds KDF concurrency to 2 (waiting up to `KDF_WAIT_S = 2.0` s before raising `PasswordBusyError`). `LoginRateLimiter.finish` uses a three-way outcome (`success`, `failure`, `neither`) so busy/stale/validation errors never clear prior failures. `SignupRateLimiter` allows 10 POST attempts/hour/IP. DB schema is v9 (`users.account_id` is a permanent opaque 32-hex id; `.env` admin uses `ENV_ADMIN_ACCOUNT_ID = "env-admin"`; `Db.init` migrates under one `BEGIN IMMEDIATE` write lock; v9 adds `portfolios_sealed` and `portfolio_meta`; v7 added email, `created_via`, `signup_daily_counts`, `reserved_usernames`, `access_requests`, `PRAGMA foreign_keys = ON`). `Db.delete_user` detaches the account's tracking rows in Delta with random request IDs before committing deletion (rolling back on Delta failure). `jobrunner/accounts_delta.py` mirrors the 8 account columns (`username`, `email`, `role`, `password_hash`, `disabled`, `created_via`, `created_at`, `updated_at` — never `account_id`, `session_epoch`, `last_login_at`, or access requests) to `state_dir/accounts_delta` off the event loop with no CDF, outside the warehouse/catalog/wiki/AI. `python -m jobrunner.reserve_names name1 name2` reserves historical usernames against public signup.
- **Portfolios:** `jobrunner/portfolio_seal.py` (AES-256-GCM via `JOBRUNNER_PORTFOLIO_KEY`, falling back to `JOBRUNNER_SECRET_KEY`, plus a sealed key check), `jobrunner/portfolio_store.py` (SQLite `portfolios_sealed` + `portfolio_meta`, owned by `user:<account_id>` / `admin:env-admin`; `Db.migrate_portfolios` seals legacy v8 rows with a persistent `cleanup_pending` flag cleared only after verified `VACUUM` + WAL truncation), `platform/portfolio.py` (valuation), `platform/instruments.py` (matching against `bronze_instruments`), `platform/schemas.py` (`Me.account_id`, `MatchRowIn.exchange` allow-list) and `pages/portfolio.py` (`/api/me/portfolios*`, `/api/me/holdings/*`, requiring `X-FinAiMine-Expected-Account`, also checked when present on `/api/tracking/*`; Data and UI must ship together). Every store call verifies readiness (cleanup flag + key check) and active `(username, account_id)`, and holdings must never reach the warehouse, wiki, SQL catalog, logs or AI. `_clean_name` rejects PANs, e-mails, 9+ digit runs and labelled identifiers (`Client ID: AB1234`, `Demat IN12345678`, etc.). The file itself is parsed in the UI's browser code; don't add an upload route. A name alone never decides a match. Unknown cost is `None`, not zero. Tracking requests still go through `tracking_store` and admin review.
- **Logos:** `etl/ingest_logos.py` stores links only, in `silver_company_logos`. Wikimedia allows one request at a time and its `Retry-After` is honoured. Lookup order is Wikidata P154 → Wikipedia lead image → matching article logo file → official website icon (or fund house site for ETFs). `logo_url` in `universe.json` wins.
- **Host isolation:** `jobrunner/host_policy.py` is the outermost pure-ASGI middleware (`HostPolicyMiddleware`) plus `InternalCORSMiddleware`. When `JOBRUNNER_DASHBOARD_HOSTS` or `JOBRUNNER_DATA_HOSTS` is set, strict mode allows internal hosts (loopback, private/link-local IPs, single-label names, `.local`/`.lan`/`.home.arpa`/`.internal`, plus `JOBRUNNER_INTERNAL_HOSTS`), accepts HTTPS on listed public hosts when `scope["scheme"] == "https"` or a single raw `X-Forwarded-Proto` header starts with `https` (normalizing `scope["scheme"] = "https"` without needing `FORWARDED_ALLOW_IPS`), isolates dashboard vs data routes (Data enforces a `contributor` floor), disables public CORS/websockets, and returns 400/421/404/405 for invalid/unknown/wrong-surface requests. Internal hosts are untouched. Admin's global 10-failures/300s limiter cap applies on public hosts only.
- **Secrets hardening** (`hardening.py`): child processes get `child_env()`, which strips the `JOBRUNNER_*` login secrets, and the app makes itself non-dumpable. Any new subprocess or kernel launch must use `child_env()`.
- **SQL editor:** `sql_engine.py` (read-only statement guard, an IPython kernel started on demand) runs `workspace/sql_kernel.py` inside that kernel. The guard and the kernel together keep reflection, scripts, file reads, `table_changes_by_path(...)`, and by-path `DESCRIBE DETAIL/HISTORY` out (while catalog-name `table_changes(...)` and `DESCRIBE DETAIL/HISTORY` keep working). Treat changes there as security changes and extend `test_sql_guard.py` / `test_sql_kernel_hardening.py`.
- **Login return** (`returnto.py`): `/login?next=` goes back only to an absolute URL whose origin is in `JOBRUNNER_RETURN_ORIGINS` (`Settings.return_origins`), and those origins are also added to the CSP `form-action`. Anything else is ignored; a malformed entry stops start-up.
- **JupyterLab** (`workspace/jupyter_auth.py`) has no login of its own. It forwards the app's session cookie to `GET /api/whoami` and admits contributors and the admin only. When in doubt, it denies access.

### Deployment files that must stay in step
`deploy/casaos/docker-compose.yml` (Route B, CLI) and `deploy/casaos/casaos-app.yml` (Route A, CasaOS UI) describe the same five containers, each mounting `/data/config` and joining the `finaimine` network with the fixed Docker name `finaimine-net` (`networks.finaimine.name`). The two platform containers — `finaimine-ai` (FinAiMine-AI) and `finaimine-ui` (FinAiMine-UI) — join `finaimine-net` as an external network. `tests/test_deploy_files.py` fails when the deploy files drift, so a change to one goes into the other. Login secrets belong only in `finaimine-jobs`, and that container starts as root (`user: "0:0"`) so its PID 1 environment stays root-only. The entrypoint then drops to `app`.

## Rules that aren't obvious from the code

- **Missing data stays missing:** never zero-fill. `etl/qa.py` flags zero-filled values.
- **The model target** is the next-session return from `adj_close`, not the price. Report the zero-return baseline and `beats_baseline`, and never a made-up "confidence %".
- **Design docs:** `docs/GROK_PLAN.md`, `docs/NEW_PLAN_01`–`06`, `NEW_PLAN_08` (login return) and `NEW_PLAN_09` (platform containers) are current. `docs/plan.md`, `INDIAN_STOCKS_DELTA_PLAN.md` and `PYSPARK_JUPYTERLAB_SETUP_PLAN.md` are history; don't take table names, the catalog class or the model target from them.
- **Secrets:** the repo is public, so docs, plans and tests use placeholder passwords (as in `tests/jobrunner/conftest.py`), and real values live only in git-ignored `.env` files.
- **Commit messages** follow `type(scope): summary`, for example `fix(users): …` or `feat(workspace): …`.
