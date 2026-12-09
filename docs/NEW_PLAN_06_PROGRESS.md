# NEW_PLAN_06 (config store): progress tracker

- **Plan:** [`NEW_PLAN_06_CONFIG_STORE.md`](NEW_PLAN_06_CONFIG_STORE.md)
- **Branch:** `feat/config-store`, started from `main` at `f997f02`
- **Started:** 2026-12-09
- **Baseline before Task 1:** `python -m pytest -q` → 771 passed, 14 skipped

## How to resume in a new session

1. `git checkout feat/config-store`, then `git log --oneline main..HEAD` to see what's committed.
2. In the table below, the first task that isn't ✅ is next. A ✅ task's commits are in git. Don't redo it.
3. Tell Claude: *"Continue NEW_PLAN_06 from docs/NEW_PLAN_06_PROGRESS.md."* Claude reads the next task in the plan and carries on from there.
4. Before resuming, read the **Rulings**. They are decisions made during the build, and later tasks depend on them.

## Tasks

Status: ✅ done · 🔄 in progress · ⏳ pending

| # | Task | Status | Commit | Tests at the end of the task |
|---|------|--------|--------|------------------------------|
| 1 | The store: models, load, save, seeding | ✅ done | `feat(config): JSON config store…` | full suite: 803 passed, 14 skipped |
| 2 | Run state: windows, results, bootstrap | ✅ done | `feat(etl): plan fetch windows from run state…` | full suite (see ledger) |
| 3 | Ingests and the pipeline use the store | ✅ done | `feat(etl): ingests fetch from each key's last loaded date…` | full suite: 850 passed, 14 skipped; two real runs (2nd fetched prices 2026-12-04 → 12-09, 4 bhavcopy sessions) |
| 4 | Jobs: reset and rebuild the run state; backfill from config | ✅ done | `feat(jobs): reset and rebuild run state…` | full suite: 872 passed, 15 skipped (runner test is Linux-only) |
| 5 | The config folder in every container | ✅ done | `feat(deploy): mount the shared config folder…` | full suite: 878 passed, 15 skipped |
| 6 | Config page | ✅ done | `feat(config): Config page to view and edit…` | full suite: 901 passed, 15 skipped |
| 7 | API tokens and the config API | ✅ done | `feat(api): config and run-state API with admin-issued API tokens` | full suite: 946 passed, 15 skipped |
| 8 | Docs | ✅ done | `docs(config): config store, run state and config API` | deploy tests: 32 passed; full suite at task-done |
| 9 | End-to-end check in Docker | ✅ done | `docs(config): …` | Your stack rebuilt and recreated; container suite with Spark: 985 passed. Upgrade, new-key, API and resource checks pass on real data (see Rulings) |
| — | Final whole-branch review | ✅ done (self-review) | `fix(etl): …` | One Important finding fixed (a broken state file blocked its own repair); four Minor findings deferred (see Rulings). Suite: 952 passed, 15 skipped |

## Rulings

Decisions made during the build where the plan was silent or wrong. Each one says what was decided, why, and what it costs if it's wrong.

- **Setup:** Work on branch `feat/config-store` in this folder, not in a separate worktree. **Why:** the `.venv` and the VS Code workspace live here. **Cost if wrong:** none; the branch keeps `main` clean either way.

- **Task 1, history test:** the plan's test raised `backfill_years` to 22, past its maximum of 20. The test varies `overlap_days` (0–30) instead. **Cost if wrong:** none; it's a test fix.
- **Task 1, history file names:** the timestamp goes down to microseconds (`YYYYMMDDTHHMMSSffffffZ`), not seconds. **Why:** two saves in the same second would otherwise overwrite each other's history entry. **Cost if wrong:** longer file names.
- **Task 1, meaning of `who` in history:** a history entry is the version that was *replaced*, and `who` is the person whose save replaced it. A restore is recorded as `restore-<user>` rather than plain `restore`, so you can still see who restored it. **Cost if wrong:** the page wording in Task 6 must say "replaced by".
- **Task 1, failed runs:** `last_attempt` also carries an optional `job_run_id`, so a failed run links to its log. **Cost if wrong:** one extra optional field.
- **Task 1, fund names:** the default `universe.json` has no names for the 8 funds. I can't confirm which fund each code is, so names stay missing rather than guessed. **Cost if wrong:** you add the names by hand.
- **Task 1, test isolation:** `TRACKED_TICKERS` and `TRACKED_MF_SCHEMES` are added to the `load_settings` fixture's cleared variables, so a developer's own `.env` can't change what the tests seed. **Cost if wrong:** none.
- **Task 2, resetting every key:** a state file that exists but has no keys is *not* rebuilt from the tables. Only a missing file is. `store.has_state(source)` was added for this. **Why:** otherwise resetting every key would quietly undo itself on the next run. **Cost if wrong:** after deleting every key by hand you run **Rebuild run state** yourself.
- **Task 3, mftool history call:** `get_scheme_historical_nav_for_dates` exists, so mutual funds do get real NAV history. It reads its dates as `dd-mm-yyyy` (not the documented format), and when a scheme has no data it returns something other than a list of rows. The code passes `dd-mm-yyyy` and skips anything that isn't a row. **Cost if wrong:** if a future mftool changes the format, the history call fails and that scheme falls back to the latest quote, with a log line; nothing is faked.
- **Task 3, `--period`:** a run with `--period` still updates the state through a small helper (`period_windows`): `covered_from` becomes the earlier of its old value and the first row loaded, `last_date` the newest row loaded. **Cost if wrong:** none; it follows D5.
- **Task 3, `loaded_ranges`:** this helper was written in Task 2 without a test, so it was taken out there and re-added test-first in Task 3. **Cost if wrong:** none.
- **Task 3, upgrade test data:** the bootstrap test's first price row is now 2021-06-01, before `wanted_start`. With a later first row the code correctly fetches the missing day backwards, which is right but wasn't what the test meant to show. **Cost if wrong:** none; it's test data.
- **Task 3, the "set but ignored" warning:** each old env var (`TRACKED_TICKERS`, `TRACKED_MF_SCHEMES`, `GOOGLE_NEWS_RSS_ENABLED`) is warned about once per process, and not at all in the run where seeding just used its value. **Why:** the first real run logged the same warning four times, once right after the value had been taken. **Cost if wrong:** someone who misses the single line keeps a stale line in `.env`; it does nothing.
- **Task 4, `reset_state` needs its parameters:** the job is refused (HTTP 400, or when saving a schedule or pipeline step) unless it has both `source` and `keys`. **Why:** without them a plain **Run** click or a schedule would start a job that can only fail. **Cost if wrong:** none.
- **Task 4, the Jobs page form:** the **Options** form gets a **Source** list and a **Keys** field, so the two new jobs can be run from the Jobs page before the Config page exists (Task 6). The brief didn't list the template. **Cost if wrong:** one small template block.
- **Task 4, resetting a source that has no state file yet:** `reset` first builds the state from the Bronze table, then removes the keys. **Why:** otherwise it would write a near-empty file, and every other stock would refetch the full backfill on the next run. **Cost if wrong:** a reset reads one Bronze table.
- **Task 5, the old Google News switch:** `GOOGLE_NEWS_RSS_ENABLED` is removed from `casaos-app.yml` and both deploy `.env` templates, and a test keeps it out. The templates now point to `ingestion.json`. **Cost if wrong:** none; the app has ignored it since Task 3.
- **Task 5, folder ownership:** no entrypoint change. A new Docker volume takes the image folder's `app` owner, and on the server the README's `chown -R 1000:1000 /DATA/FinAiMine` already covers `config`. **Cost if wrong:** if someone creates the folder as root and skips the `chown`, the first save fails with "Permission denied"; the README's troubleshooting row already shows the fix.
- **Task 6, after a save or a reset:** a successful save or restore sends the browser back to the page (`?saved=1` / `?restored=1`), and a reset to `?tab=state&queued=<run id>` with a link to the run, so reloading never posts twice. A failed save answers 400 (problems listed) or 409 (stale), keeping the posted text. **Cost if wrong:** none.
- **Task 6, line endings:** browsers send a textarea's lines with CRLF; the page turns them back into LF before checking and saving. **Why:** otherwise every save from Windows-style browsers would rewrite the whole file with CRLF. **Cost if wrong:** none.
- **Task 6, "weekdays behind":** counts weekdays after `last_date` up to today; market holidays aren't known, so they count too. **Cost if wrong:** after a holiday a key shows one day more than it really is behind.
- **Task 6, not checked in a browser:** the page is covered by tests of its HTML, but I haven't looked at it in a browser on Windows (the job app's queue needs Linux). Task 9's Docker check covers it. **Cost if wrong:** layout issues show up only then.
- **Task 7, reissuing a token:** a revoked token's name can be used again. Creating it removes the revoked row first, because names are unique. **Why:** rotating `finaimine-ai` keeps the same name, so the history still says `token-finaimine-ai`. **Cost if wrong:** the old row's created and last-used times are gone.
- **Task 7, how an API save is written:** `PUT` stores the body re-indented with 2 spaces, keeping the caller's key order, so the file stays easy to read and hand-edit. **Cost if wrong:** a caller's own formatting isn't kept.
- **Task 7, order of `PUT` checks:** size (413) comes before `If-Match` (428), then JSON and schema (422), then stale (412). **Cost if wrong:** none.
- **Task 7, other `Authorization` schemes:** only `Bearer` counts as a token. Anything else (for example `Basic`) is treated as no token, so an API call without a session gets 401 "login required". **Cost if wrong:** none.
- **Task 7, the CSRF route test:** `test_every_route_goes_through_need` now also covers `PUT`, and allows the token-aware CSRF check only on routes that take tokens. **Cost if wrong:** none.
- **Task 7, showing the token:** the page that shows a new token is sent with `Cache-Control: no-store`. **Cost if wrong:** none.
- **Task 8, upgrade steps:** besides re-importing `casaos-app.yml` (Route A), the README tells Route B to add `FINAIMINE_CONFIG_DIR=/DATA/FinAiMine/config` to an existing `.env`. **Why:** an `.env` copied from the old template lacks it, so the files would go into a Docker volume instead of the shared folder. **Cost if wrong:** none.
- **Task 9, how far it went:** the branch's image was built under a separate tag (`finaimine-data:config-store-check`) and the test suite ran in a throwaway container with no network and no mounts. The running stack and its data in `C:\FinAiMine` were left alone. The Spark tests (they need the cluster and write a temporary folder into the warehouse) and steps 2–5 (they rebuild the running containers, run the pipeline on real data and change the config) are left for you to run or approve. **Cost if wrong:** a problem those steps would find is still unknown.
- **Task 9, two fixes it found:** the run-state tests built their Bronze tables through Spark inside the image (`DELTA_ENGINE=spark`), which can't work on a test's temporary folder. They now use the `deltalake` engine, as `test_transforms.py` already did. And `config_store/` is now in `.dockerignore`, so your local lists and run state aren't copied into the image. **Cost if wrong:** none.
- **Task 9, a flaky test that was already there:** `tests/workspace/test_catalog.py::test_register_tables_refreshes_when_commit_zero_changes` failed once in the container and passes alone. `register_tables` remembers sessions by `id(spark)`, and a new fake session can get a freed one's id. This branch doesn't touch `workspace/`, so it's left alone. **Cost if wrong:** an occasional red run in Docker until it's fixed.
- **Final review, who reviewed:** I reviewed the whole branch myself; no fresh reviewer was asked. A self-review shares the author's blind spots. **Cost if wrong:** a problem a fresh reader would catch is still there.
- **Final review, fixed — a broken state file blocked its own repair:** a hand edit that broke `state/prices.json` (or bhavcopy, mutual funds) made every ingest fail, and **Rebuild run state from tables** failed too, because it read the broken file first. Now the rebuild replaces a broken file, the ingest stops with a message naming the fix (it never guesses dates), a failed step never swaps a broken file for one with no dates, and other sources replace a broken file on their next success. The Run state tab says the same. **Cost if wrong:** none.
- **Final review, deferred (minor):**
  - Building the state from Bronze reads the whole table; bhavcopy grows by about 3,500 rows a session, so a rebuild gets slower over the years.
  - Bhavcopy stops moving forward if 30 planned sessions in a row return no rows (a long NSE outage); a **Reset last loaded dates** on `market` gets it going.
  - The API's `PUT` reads the whole body before checking its size; it could check `Content-Length` first.
  - If only the backward window fails while the forward one loads, `covered_from` still moves back to `wanted_start`, so those older years aren't retried unless you reset the key.
- **Final review, set aside (out of scope in the plan):** computing the score, form editors, CORS, deleting data when `backfill_years` goes down.
- **Task 9, the rest of the check (2026-12-09, run on your stack with your OK):**
  - Step 1: images rebuilt, containers recreated, all healthy. The app database went to version 3 with all 10 runs kept (a copy from before is at `/data/state/jobrunner.db.pre-config-store.bak`). Container suite with Spark: 985 passed.
  - Step 2: the first Full pipeline run built each source's state from Bronze (prices 50 keys, bhavcopy 1, mutual funds 8) and fetched `2026-12-04 to 2026-12-09` for 50 tickers. Two one-off fills: `DRREDDY.NS`, whose Bronze history began 2026-11-26, got its 5 years; the mutual funds got 5 years of NAV history. `TATAMOTORS.NS` returns nothing from Yahoo, so it's listed under "No rows for" and the others carried on.
  - Step 3: `RELIANCE.NS` was reset through the API (the app queued and ran `reset_state`), and `TATAMOTORS.NS` was turned off through the API. The next Prices run took 50 tickers, fetched 5 years for RELIANCE and only the overlap for the other 49. `universe.json` was then restored through the API.
  - Step 4: contributor GET 200 with ETag; stale `PUT` 412; reader `PUT` 403; a token on the Jobs page 303 to login; an unknown or revoked token 401. The two test tokens were revoked and deleted.
  - Step 5: still five containers; idle memory about 1.23 GB, against 1.49 GB before.
- **Task 9, runs started from the command line:** the Full pipeline and Prices runs were started inside the jobs container (through its entrypoint, without the login secrets), and the test tokens were made with `tokens.create`, not the Users page. **Why:** the Jobs and Users pages need the admin login, and I don't handle your password. **Cost if wrong:** those two runs aren't in the Runs list (the reset is), and the Users-page form wasn't used live; its tests cover it.
- **Task 9, step 3 without a new stock:** instead of adding a stock, I reset an existing one and turned off a dead one, then restored the file. **Why:** a new stock would put 5 years of a stock you didn't pick into Bronze, and Silver and Gold carry it from then on. The reset key goes through the same "no state, so the full window" rule. **Cost if wrong:** adding a stock on the Config page wasn't tried in a browser.
- **Task 9, `.env` left alone:** my edit to `deploy/casaos/.env` was blocked, so it still lacks `FINAIMINE_CONFIG_DIR` and still has `GOOGLE_NEWS_RSS_ENABLED=true` (ignored, one warning a run). The config files live in the Docker volume `finaimine_finaimine-config` until you add `FINAIMINE_CONFIG_DIR=C:/FinAiMine/config` and run `docker compose up -d`. **Cost if wrong:** after that switch the folder starts from the defaults and the state is rebuilt from Bronze (no refetch); the volume's run records and history stay behind unless copied.
- **Task 9, found (already there before this branch):** the README's "Run a job from the command line" (`docker exec … python run_pipeline.py`) fails with `ValueError: invalid literal for int()` when `.env` leaves `SPARK_SHUFFLE_PARTITIONS` blank, because `docker exec` skips the entrypoint that fills in the Spark sizing. Going through `sh /app/docker/entrypoint.sh` works. Not fixed here.

## Notes

- The executor's own ledger is in `.superpowers/sdd/NEW_PLAN_06_CONFIG_STORE/progress.md`. It's git-ignored and holds the same completion lines, written by the tooling. This file is the one that's committed and readable.
