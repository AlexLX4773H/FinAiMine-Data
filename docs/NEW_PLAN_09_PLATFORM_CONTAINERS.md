# The Platform's Containers Join the Data Stack — Implementation Plan

> 🆕 **NEW PLAN** · Status: **approved by the owner on 21 Dec 2026. Building.** · Order: after 08. Runs alongside the Assistant plans in FinAiMine-AI and FinAiMine-UI.
>
> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking. Every task ends with a test run and a commit.
>
> **Who does what (owner's instruction):** Gemini Hydrogen (`antigravity` / `gemini-4-hydrogen`, thought level `xhigh`) implements; Grok (`cursor` / `grok-4.7`) validates. Claude orchestrates and keeps [`InProgress.md`](../../InProgress.md) at the workspace root current.

**Goal:** FinAiMine-AI and FinAiMine-UI each run in their own container next to this repo's stack, on one shared Docker network with a fixed name, reading this stack's warehouse and config store read-only, with the shared login working end to end.

**Architecture:**
- **No new service here.** This repo keeps its five containers. The only code change is a fixed network name (`finaimine-net`) in both deploy files, so the other two repos' compose files can join it as an external network whatever the compose project is called (Route A through CasaOS or Route B on the command line).
- **The other two repos own their containers** (`FinAiMine-AI/deploy`, `FinAiMine-UI/deploy`). This repo documents how the three fit together and the one setting it owns for them, `JOBRUNNER_RETURN_ORIGINS`.

**Tech Stack:** Docker Compose · pytest (`tests/test_deploy_files.py`)

**Spec:** [`FinAiMine-UI/docs/superpowers/specs/2026-12-21-assistant-design.md`](../../FinAiMine-UI/docs/superpowers/specs/2026-12-21-assistant-design.md) §10.

## Global Constraints

- **Network name:** `finaimine-net`, declared under `networks:` in `deploy/casaos/docker-compose.yml` and `deploy/casaos/casaos-app.yml` as `finaimine: { name: finaimine-net }`. Services keep `networks: [finaimine]`.
- **Volumes are not renamed.** The existing volumes (`finaimine_finaimine-config`, `finaimine_finaimine-state`) hold the owner's config and job history; renaming them would orphan that data.
- **Read-only for the platform:** FinAiMine-AI mounts the warehouse and the config store `:ro`. This stack stays the only writer.
- **Secrets:** agents never open, print or commit a real `.env` (`deploy/casaos/.env`, `.env.local-test`). `JOBRUNNER_RETURN_ORIGINS` is set by the owner.
- Commit messages `type(scope): summary`.

## Review Focus

1. **The network name changes while the stack is running.** Expect `docker compose up -d` to recreate the containers onto `finaimine-net` with their volumes intact (job history, config) and the job app healthy. Checked by hand in Task 2, step 2.
2. **The platform UI is reached by IP while the workspace is reached by `localhost`** (or `casaos.local` vs an IP). Expect the README to say plainly that all three must use one host name, and the login return to refuse the mismatched origin as today. Documented in Task 1; checked in Task 2.
3. **FinAiMine-AI tries to write the warehouse.** Expect a read-only-filesystem error, never a changed table. Checked in Task 2, step 4.

---

### Task 1: A fixed network name and the platform docs

**Files:**
- Modify: `deploy/casaos/docker-compose.yml`, `deploy/casaos/casaos-app.yml` (network `name: finaimine-net`)
- Modify: `tests/test_deploy_files.py`
- Modify: `README.md` (a "Running the whole platform" section), `deploy/casaos/.env.windows.example` (the `JOBRUNNER_RETURN_ORIGINS` example becomes `http://localhost:5173`), `CLAUDE.md` ("Deployment files that must stay in step" mentions the network name and the two platform containers that join it; "Design docs" lists `NEW_PLAN_09` as current)

- [ ] **Step 1: Write the failing test** in `tests/test_deploy_files.py`:

```python
def test_network_has_a_fixed_name_in_both_files():
    for doc in (compose(), casaos_app()):   # the file's existing loaders
        assert doc["networks"]["finaimine"] == {"name": "finaimine-net"}
        assert all(s.get("networks") == ["finaimine"] for name, s in doc["services"].items())
```

- [ ] **Step 2: Run it and see it fail.** `python -m pytest tests/test_deploy_files.py -q`
- [ ] **Step 3: Set the name** in both files.
- [ ] **Step 4: Run it and see it pass;** then `python -m pytest -q`.
- [ ] **Step 5: Write the README section** "Running the whole platform": the three parts and their ports (workspace 8090, API 8000, UI 5173; Ollama on the host at 11434); start order (this stack, then `FinAiMine-AI/deploy`, then `FinAiMine-UI/deploy`, each `docker compose up -d --build`); one host name for all three; `JOBRUNNER_RETURN_ORIGINS=http://localhost:5173` on Windows (`http://casaos.local:5173` on the server); FinAiMine-AI reads the warehouse and config store read-only; links to the two repos' deploy READMEs.
- [ ] **Step 6: Commit** `feat(deploy): fixed network name for the platform containers` (code and test) and `docs(deploy): running the whole platform` (README, CLAUDE.md, env example).

### Task 2: The three parts together (validation, no code)

Run on the Windows laptop with Docker Desktop and Ollama running.

- [ ] **Step 1:** Owner: set `JOBRUNNER_RETURN_ORIGINS=http://localhost:5173` in `deploy/casaos/.env`.
- [ ] **Step 2:** `cd deploy/casaos; docker compose up -d` → all five containers healthy; `docker network inspect finaimine-net` lists them; the Config page still shows the owner's universe (the volume survived).
- [ ] **Step 3:** Bring up `FinAiMine-AI/deploy` and `FinAiMine-UI/deploy`. `docker network inspect finaimine-net` now also lists `finaimine-ai` and `finaimine-ui`.
- [ ] **Step 4:** `docker compose -f ../../../FinAiMine-AI/deploy/docker-compose.yml exec finaimine-ai sh -c "touch /data/delta_warehouse/x"` fails with "Read-only file system".
- [ ] **Step 5:** In a browser at `http://localhost:5173`: signed out → *Sign in* → the workspace login at `:8090` → back on the UI signed in; Markets loads real data; the Assistant answers a question with sources.
- [ ] **Step 6:** Record the result in `InProgress.md`.

---

## Validation (agreed with Grok, 21 Dec 2026)

**PASS** = the commands succeed, the named test asserts what the step says, and the probes find no defect.

| Task | Commands | Probes |
|---|---|---|
| 1 | `python -m pytest tests/test_deploy_files.py -q`; `python -m pytest -q` | the volume names in both files are unchanged (`finaimine-config`, `finaimine-state`, `finaimine-warehouse`); the README's ports (8090, 8000, 5173, 11434), names and start order match the three compose files |
| 2 | steps 2–5 above, each output recorded | the warehouse `touch` from `finaimine-ai` fails read-only; with the UI opened at `http://127.0.0.1:5173` while the workspace is `localhost`, sign-in does not return and the README explains why (one host name); with Ollama stopped, the Assistant shows its notice and Send is disabled |

Grok never opens `deploy/casaos/.env`; the owner sets `JOBRUNNER_RETURN_ORIGINS` before Task 2.
