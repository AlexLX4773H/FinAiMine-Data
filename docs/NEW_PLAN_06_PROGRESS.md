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
| 1 | The store: models, load, save, seeding | ⏳ pending | | |
| 2 | Run state: windows, results, bootstrap | ⏳ pending | | |
| 3 | Ingests and the pipeline use the store | ⏳ pending | | |
| 4 | Jobs: reset and rebuild the run state; backfill from config | ⏳ pending | | |
| 5 | The config folder in every container | ⏳ pending | | |
| 6 | Config page | ⏳ pending | | |
| 7 | API tokens and the config API | ⏳ pending | | |
| 8 | Docs | ⏳ pending | | |
| 9 | End-to-end check in Docker (needs the Docker stack; done by hand or in a session with Docker) | ⏳ pending | | |
| — | Final whole-branch review | ⏳ pending | | |

## Rulings

Decisions made during the build where the plan was silent or wrong. Each one says what was decided, why, and what it costs if it's wrong.

- **Setup:** Work on branch `feat/config-store` in this folder, not in a separate worktree. **Why:** the `.venv` and the VS Code workspace live here. **Cost if wrong:** none; the branch keeps `main` clean either way.

## Notes

- The executor's own ledger is in `.superpowers/sdd/NEW_PLAN_06_CONFIG_STORE/progress.md`. It's git-ignored and holds the same completion lines, written by the tooling. This file is the one that's committed and readable.
