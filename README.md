# FinAiMine-Data

FinAiMine-Data collects Indian stock prices, mutual fund NAVs, fundamentals and news. Use the web workspace to run and schedule pipelines, inspect logs, query Delta tables with SQL, work in notebooks and manage accounts. Optional training produces next-session return estimates.

**Start here:** [Docker quick start](#docker-quick-start) · [Full platform](#running-the-whole-platform) · [CasaOS](#install-on-the-casaos-server) · [Repository layout](#repo-layout)

It runs in three places:

| Where | What runs | Delta engine |
|-------|-----------|--------------|
| **CasaOS server** (Ubuntu 24.04, always on) | Spark cluster + job app in Docker, scheduled runs, the shared warehouse | Spark (`DELTA_ENGINE=spark`) |
| **Windows laptop or any Linux PC** (Docker) | The same Docker stack, sized for that machine | Spark (`DELTA_ENGINE=spark`) |
| **Windows PC** (development) | The same Python code in a `.venv`, notebooks, tests | Rust `deltalake` (no Java needed) |

## Docker quick start

Use Docker with Linux containers and Compose v2 or newer. Run the commands from this repository's root. For an existing installation, keep its `.env` and storage paths and skip the template copy.

1. **Prepare the deployment settings.** On Windows with Docker Desktop, run these commands in PowerShell.

   ```powershell
   New-Item -ItemType Directory -Force -Path C:\FinAiMine\delta_warehouse,C:\FinAiMine\notebooks,C:\FinAiMine\config
   Copy-Item deploy/casaos/.env.windows.example deploy/casaos/.env
   ```

   On Linux, run `cp deploy/casaos/.env.example deploy/casaos/.env`. Choose writable host directories or leave the warehouse, state and config paths empty for named volumes. Set `APP_UID` and `APP_GID` to your user and group IDs. For a local PC use `SERVER_HOST=localhost` and `FINAIMINE_PROFILE=auto`.

2. **Edit `deploy/casaos/.env` before starting.** Set `JOBRUNNER_USERNAME`, a unique `JOBRUNNER_PASSWORD` (12+ characters) and a random `JOBRUNNER_SECRET_KEY` (32+ characters). Generate the secret with `python -c "import secrets; print(secrets.token_urlsafe(48))"`. For the local UI set `JOBRUNNER_RETURN_ORIGINS=http://localhost:5173`. Keep this file private.

3. **Build and start the five Data services.**

   ```sh
   docker compose -f deploy/casaos/docker-compose.yml config --quiet
   docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
   docker compose -f deploy/casaos/docker-compose.yml ps
   ```

4. **Populate the warehouse.** Sign in at [Jobs](http://localhost:8090). Run **Spark smoke test**, then **Full pipeline (incremental)**. Open the run log and check the QA warnings. The first run fetches history. Subsequent runs use each source's saved progress. Run **Full pipeline + train models** if you want predictions.
5. **Connect the dashboard and chat.** Continue to [Running the whole platform](#running-the-whole-platform). The Data workspace works independently.

For logs run `docker compose -f deploy/casaos/docker-compose.yml logs --tail 100 finaimine-jobs`. Use the same Compose file with `stop` and `start` to pause and resume. Keep the volumes and bind-mounted folders when updating.

## How it works

| Source | Bronze | Silver | Gold or dashboard use |
|---|---|---|---|
| Yahoo Finance, NSE index archive | Prices | Daily returns | Stock features, index history and portfolio summaries |
| NSE bhavcopy | Equity prices and delivery | Delivery fields and missing-close recovery | Delivery spikes and market breadth |
| RSS, Yahoo Finance and optional NewsAPI | Articles | Scored news | Daily sentiment and news feed |
| Yahoo Finance and optional FMP | Fundamentals | Company metrics | Stock details and screening |
| AMFI via mftool | Fund NAVs | Fund history | Fund charts and returns |

- **Bronze** merges provider records by key. The price loader can recover a missing Nifty 50 close from the official NSE index file for the same date.
- **Silver** cleans and deduplicates rows, scores news sentiment and joins delivery data. Missing NSE equity closes can use the matching EQ bhavcopy for the same symbol and date within the day's trading range. `close_source` records the source. Missing closes remain null when no valid match exists.
- **Gold** contains technical indicators, delivery spikes, returns versus the Nifty, sentiment and portfolio summaries. Predictions require training.
- **QA** reports duplicate keys, missing closes, implausible prices and tracked tickers absent from the latest session. A successful job can still report gaps. Check **Runs** before treating a session as complete.

### Warehouse layout

```
delta_warehouse/
├── bronze/   prices · bhavcopy · news · fundamentals · mutual_funds
├── silver/   prices · news · fundamentals · mutual_funds
└── gold/     stock_features · sentiment_agg · predictions · portfolio_summary
```

### Data sources and API keys

The default pipeline needs no API key. `NEWSAPI_KEY` and `FMP_KEY` enable optional providers. After editing the deployment environment, rerun `docker compose up -d` from `deploy/casaos` so the containers receive the new values. Run **Check data sources** (or `python -m scripts.check_sources`) to see OK, FAIL or SKIP for each source. A rate limit or unavailable provider can leave partial coverage. Which APIs are free or paid, and how to get them: [`docs/NEW_PLAN_02_DATA_APIS.md`](docs/NEW_PLAN_02_DATA_APIS.md).

---

## Install on the CasaOS server

### What gets installed

**One image** (`finaimine-data`, built from [`docker/Dockerfile`](docker/Dockerfile)) runs **five containers** that stay up:

| Container | Port(s) | What it is |
|-----------|---------|------------|
| `finaimine-jobs` | **8090**, 9040 | The job app (and the Spark driver for the jobs it runs; 9040 = live Spark UI of the current job) |
| `spark-master` | 9080 | Spark cluster manager and its dashboard |
| `spark-worker` | 9081 | Does the Spark work |
| `spark-history` | 9180 | Spark History Server: every finished job |
| `finaimine-workspace` | **8888** | JupyterLab for your notebooks; the app's Notebooks page shows it in a frame ([Workspace](#workspace-notebooks-sql-editor-and-pipelines)) |

Two compose files describe these same containers. **Use one of them, not both**, because they'd fight over the same names and ports:

| File | Use it for |
|------|------------|
| [`deploy/casaos/casaos-app.yml`](deploy/casaos/casaos-app.yml) | **Route A (recommended): the CasaOS web UI.** You create the app in CasaOS and then monitor, start and stop it there. All settings are written in the file, so CasaOS can show and edit them. |
| [`deploy/casaos/docker-compose.yml`](deploy/casaos/docker-compose.yml) | **Route B: the command line.** Settings come from `deploy/casaos/.env`. It also has an on-demand service, `pipeline` (port 9041), for command-line job runs. |

A test (`tests/test_deploy_files.py`) keeps the two files in step.

Data lives outside the containers, so it survives restarts, rebuilds and reinstalls:

| Host folder | In the containers | Holds |
|-------------|-------------------|-------|
| `/DATA/FinAiMine/delta_warehouse` | `/data/delta_warehouse` | The Delta tables |
| `/DATA/AppData/finaimine` | `/data/state` | Job history (`jobrunner.db`), run logs, Spark event logs, trained models, the writer lock, executed notebooks |
| `/DATA/FinAiMine/notebooks` | `/data/notebooks` | Your notebooks (shared by the app and JupyterLab) |
| `/DATA/FinAiMine/config` | `/data/config` | The config store: stocks, funds, backfill years, scoring weights, and each source's run state |

The `server-12g` profile sizes the stack for the current server (Intel i5-4590T, 4 cores, 12 GB RAM, ~3 GB already used by other apps). Spark gets 3 cores and peaks around 7 GB while a job runs, and about 1 GB when idle. Another machine uses another profile or `auto`; see [Resources and sizing](#resources-and-sizing).

### 1. Prepare the server over SSH (both routes, once)

CasaOS can't build Docker images, so the image is built from the command line.

**Check the server.** You need Ubuntu 24.04, Docker 24+ with Compose v2, at least 10 GB free on `/DATA`, and these ports free:

```bash
lsb_release -ds; uname -m; nproc; free -h; df -h /DATA
docker version --format '{{.Server.Version}}'; docker compose version
sudo ss -tulpn | grep -E ':(8090|8888|9040|9041|9080|9081|9180)\b' || echo "ports free"
```

If another CasaOS app already uses one of the ports, change both numbers of that port in the compose file you use.

**Create the data folders.** The containers run as user id 1000:

```bash
sudo mkdir -p /DATA/FinAiMine/delta_warehouse /DATA/FinAiMine/notebooks /DATA/FinAiMine/config /DATA/AppData/finaimine /DATA/AppData/finaimine-src
sudo chown -R 1000:1000 /DATA/FinAiMine /DATA/AppData/finaimine /DATA/AppData/finaimine-src
```

**Get the code:**

```bash
command -v git || sudo apt-get install -y git
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git /DATA/AppData/finaimine-src
```

If the repo is private, use a GitHub personal access token as the password. If `id -u` doesn't print 1000, run the clone with `sudo -u '#1000'` or `chown` the folder afterwards.

**Build the image:**

```bash
cd /DATA/AppData/finaimine-src
docker build -f docker/Dockerfile -t finaimine-data .   # the first build can take 10–20 minutes
docker images finaimine-data                                          # must list the image
```

**Note two values** you'll need in either route: the server's LAN IP (`hostname -I`, first address) and a random secret for the job app (`python3 -c "import secrets; print(secrets.token_urlsafe(48))"`).

Then follow **Route A** or **Route B**.

### 2A. Route A: create the app in the CasaOS web UI

1. Copy the contents of [`deploy/casaos/casaos-app.yml`](deploy/casaos/casaos-app.yml). Either open it on GitHub and use **Copy raw file**, or print it on the server with `cat /DATA/AppData/finaimine-src/deploy/casaos/casaos-app.yml`.
2. In the CasaOS dashboard, click **+** (top right of the apps area) → **Install a customized app** → **Import** → the **Docker Compose** tab, and paste the file.
3. Before installing, change these values, either in the pasted text or in the settings form CasaOS shows next (they're the `finaimine-jobs` container's environment variables):

   | Value | Change to |
   |-------|-----------|
   | `192.168.1.50` (3 places: `SPARK_PUBLIC_DNS`, `SERVER_HOST`, the icon address) | The server's LAN IP |
   | `JOBRUNNER_USERNAME` | The admin's user name (3 to 32 characters; `admin` if you leave it) |
   | `JOBRUNNER_PASSWORD` | The admin's login password, 12 or more characters |
   | `JOBRUNNER_SECRET_KEY` | The random secret from step 1 (32 or more characters) |
   | `NEWSAPI_KEY`, `FMP_KEY` | Optional; leave empty |

   The job app refuses to start while the password or secret is empty, so a forgotten value can't leave it open.
4. Click **Install**. A **FinAiMine** tile appears on the dashboard; click it to open the job app on port 8090.

**If the install stops with "pull access denied" or "image not found":** CasaOS couldn't find the image on the server. Run `docker images finaimine-data`; it must list the image, so rebuild if it doesn't. The file sets `pull_policy: never` so CasaOS uses the local image instead of looking for it online. If your CasaOS version still refuses, use Route B; everything else in this README works the same.

**To change a setting later** (an API key, the password, the memory sizes): open the FinAiMine app's settings in CasaOS, edit the value and save. CasaOS re-creates the containers with the new values.

### 2B. Route B: the command line

```bash
cd /DATA/AppData/finaimine-src/deploy/casaos
cp .env.example .env
nano .env      # SERVER_HOST = the LAN IP; JOBRUNNER_USERNAME; JOBRUNNER_PASSWORD (12+ characters); JOBRUNNER_SECRET_KEY = the secret
docker compose up -d
docker compose ps   # after a minute, all five services show "healthy"
```

`FINAIMINE_PROFILE=server-12g` in `.env` already sizes Spark for 12 GB / 4 cores. `.env` is git-ignored, so it never goes to GitHub. Containers started this way may show in the CasaOS dashboard with fewer controls; manage them with the commands in this README.

### 3. First run (both routes)

Open **http://&lt;server-ip&gt;:8090** and log in with `JOBRUNNER_USERNAME` (`admin` unless you changed it) and `JOBRUNNER_PASSWORD`. Then:

1. The top bar should show **Spark ● 1 worker**.
2. Run **Spark smoke test**. It should end with ✓ Succeeded.
3. Run **Full pipeline (incremental)**. The first run downloads `backfill_years` (5 by default) of prices for 50 stocks, so it takes a while; follow it in the live log.
4. Run **Full pipeline + train models** to create the first predictions.

From then on the default schedules keep everything fresh: **weekdays 19:00 IST** refresh, **Saturday 09:00** retrain, **Sunday 08:00** table maintenance. You can change them on the **Schedules** page.

### Monitor it

| What to check | In the browser | On the command line |
|---------------|----------------|---------------------|
| Is it running? | Route A: the FinAiMine tile on the CasaOS dashboard shows whether the app is running | `docker ps --filter name=finaimine` |
| CPU and memory | CasaOS dashboard: the server's CPU and RAM | `docker stats $(docker ps -q --filter name=finaimine)` (per container) |
| Container logs | Route A: the app's menu or settings in CasaOS ("Logs" or "Terminal & Logs", depending on the CasaOS version) | `docker logs -f $(docker ps -q --filter name=finaimine-jobs)` |
| Jobs | Job app (:8090): **Jobs** (status of every job), **Runs** (history and live logs), **Tables** (how fresh each table is), top bar (Spark status, queue) | — |
| Spark | Cluster **:9080**, finished jobs **:9180**, the job running now **:9040** | — |

### Stop it when you're not using it

Stopping frees the memory and CPU Spark uses: about 1 GB when idle, up to ~7 GB during a job. Your data stays on disk.

- **CasaOS web UI (Route A):** open the FinAiMine tile's menu and stop the app. Start it again from the same menu.
- **Command line (either route):**

  ```bash
  docker stop $(docker ps -q --filter name=finaimine)     # stop all four containers
  docker start $(docker ps -aq --filter name=finaimine)   # start them again
  ```

  Route B can also use `docker compose stop` and `docker compose start` in `deploy/casaos`.

What to know:
- It stays stopped, even after the server reboots, until you start it again (`restart: unless-stopped`).
- Schedules don't run while it's stopped, and missed runs aren't made up later. After a long stop, run **Full pipeline (incremental)** by hand if you need fresh data. Every source continues from its last loaded date, so a gap of any length fills itself on the next run (bhavcopy at most 30 sessions per run, so a long gap takes a few runs).
- Stopping in the middle of a job is safe. The job app gets up to 30 seconds to stop the job cleanly; the run is recorded as "interrupted by restart" and you can run it again.

### Update to the latest code

Rebuild the image over SSH, then re-create the containers so they use it:

```bash
cd /DATA/AppData/finaimine-src && git pull
docker build -f docker/Dockerfile -t finaimine-data .
```

- **Route A:** open the FinAiMine app's settings in CasaOS and save. CasaOS re-creates the containers from the new image. If your CasaOS version doesn't, re-create them from the folder where CasaOS keeps each app's compose file: `sudo ls /var/lib/casaos/apps` shows the folder, then run `sudo docker compose up -d --force-recreate` inside it. **This version also needs a changed app definition (see below), so a plain save isn't enough.**
- **Route B:** `cd deploy/casaos && docker compose up -d`.

An `.env` or CasaOS app made before the sizing profiles existed keeps working unchanged: its explicit `SPARK_*` values (and the old worker command's `--cores 3 --memory 4g`) still win. You don't need to re-import `casaos-app.yml` for the sizing profiles.

**Upgrading to the users-and-roles version on Route A requires re-importing `casaos-app.yml`, with your values kept** (the user name, password, secret key, server IP and API keys from step 3 of Route A). Saving the old app keeps its old definition, and with it two gaps: `finaimine-jobs` doesn't run PID 1 as root, so every job and notebook can read the login secrets from `/proc/1/environ`, and `finaimine-workspace` still has `JOBRUNNER_PASSWORD` in its environment. If you'd rather edit by hand, add `user: "0:0"` to `finaimine-jobs` and remove `JOBRUNNER_PASSWORD` from `finaimine-workspace`. The job app logs a warning at startup ("PID 1 isn't root-owned") while the gap is open. Route B (compose) picks both changes up on its own with `docker compose up -d`.

**Upgrading to the config-store version** adds a host folder, `/DATA/FinAiMine/config`, mounted at `/data/config` in every container. Create it first: `sudo mkdir -p /DATA/FinAiMine/config && sudo chown 1000:1000 /DATA/FinAiMine/config`.
- **Route A:** re-import `casaos-app.yml` with your values kept, or add the volume `/DATA/FinAiMine/config` → `/data/config` to every container by hand. Without the mount the config files live inside the containers and are lost when they're re-created.
- **Route B:** add `FINAIMINE_CONFIG_DIR=/DATA/FinAiMine/config` to `deploy/casaos/.env` (without it the files go in a Docker volume), then `docker compose up -d`.
- If `.env` or the CasaOS app still sets `TRACKED_TICKERS`, `TRACKED_MF_SCHEMES` or `GOOGLE_NEWS_RSS_ENABLED`, the first start copies them into the config files. Remove them afterwards; they're ignored from then on.
- The first run reads each stock's first and last date from the Bronze tables, so nothing is downloaded again.

### Other everyday tasks

| Task | How |
|------|-----|
| Add an API key | Route A: set `NEWSAPI_KEY` / `FMP_KEY` in the app's settings in CasaOS. Route B: edit `.env`, then `docker compose up -d`. Then run **Check data sources** in the job app. |
| Run a job from the command line | `docker exec -u app $(docker ps -q --filter name=finaimine-jobs) flock --wait 600 /data/state/locks/writer.lock python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI` (Route B also has `docker compose run --rm pipeline …`) |
| Change which stocks or funds are tracked | **Data → Config → Universe** in the job app, or edit `universe.json` in `/DATA/FinAiMine/config`. The next run fetches a new stock's full history. |
| Back up | Copy `/DATA/FinAiMine/delta_warehouse`, `/DATA/FinAiMine/config` and `/DATA/AppData/finaimine` |
| Reach it away from home | Install **Tailscale** from the CasaOS app store; don't forward ports on your router |

### Optional: read the data from Windows

The server is the only writer. To read the tables from your PC (notebooks, FinAiMine-AI):

1. In CasaOS → **Files**, open `/DATA/FinAiMine`, right-click `delta_warehouse` → **Share**.
2. On Windows, map `\\<server-ip>\delta_warehouse` as drive `W:`.
3. Point FinAiMine-AI's `.env` at `DELTA_WAREHOUSE_PATH=W:/`. Keep this repo's own Windows `.env` on `./delta_warehouse`, so a run on your PC never writes to the server's data.

### If something goes wrong

| Symptom | Fix |
|---------|-----|
| CasaOS install fails with "pull access denied" / "image not found" | The image isn't on the server: `docker images finaimine-data` must list it. Rebuild (step 1), then install again. |
| Locked out of the job app | Check `JOBRUNNER_USERNAME` and `JOBRUNNER_PASSWORD` in `.env` (Route A: in the app's settings in CasaOS), then run `docker compose up -d` (Route A: save the settings). The admin comes only from there; the Users page can't reset the admin. |
| `finaimine-jobs` keeps restarting | Check its logs (see **Monitor it**). Usually `JOBRUNNER_PASSWORD` (12+ characters) or `JOBRUNNER_SECRET_KEY` (32+) is empty: Route A in the app's settings, Route B in `.env`. |
| Top bar shows **Spark ○ offline** | `docker ps --filter name=finaimine`: start the stopped Spark containers (CasaOS, or `docker start`). |
| `Permission denied` under `/data` | `sudo chown -R 1000:1000 /DATA/FinAiMine /DATA/AppData/finaimine` |
| `port is already allocated` | Another app uses that port; change both numbers of the port in the compose file you use. |
| A job fails with **writer lock busy** | Another write job (or a command-line run) is still running; wait for it to finish. |
| The server starts swapping during runs | Lower the memory: `SPARK_EXECUTOR_MEMORY` to `2g` and `SPARK_WORKER_MEMORY` to `3g`. Route A: in the app's settings (`SPARK_WORKER_MEMORY` is on the `spark-worker` container). Route B: set both in `.env`, then `docker compose up -d`. Or use `FINAIMINE_PROFILE=auto`, which leaves 40% of the server's memory to everything else. |
| A container log starts with `finaimine: WARNING: FinAiMine may need about …` | The sizes don't fit the memory Docker has. See [Resources and sizing](#resources-and-sizing). |
| A container stops at once with `finaimine: SPARK_… must be …` | A sizing value is mistyped (sizes look like `4g` or `1536m`; cores are whole numbers). Fix it in `.env` or the CasaOS settings. |

The full server plan, with sizing and design notes: [`docs/NEW_PLAN_01_SPARK_ON_CASAOS.md`](docs/NEW_PLAN_01_SPARK_ON_CASAOS.md). The job app's design: [`docs/NEW_PLAN_03_JOB_RUNNER_UI.md`](docs/NEW_PLAN_03_JOB_RUNNER_UI.md).

---

## Run the Docker stack on Windows or a Linux PC

The same [`deploy/casaos/docker-compose.yml`](deploy/casaos/docker-compose.yml) runs anywhere Docker does. Only the `.env` differs.

### Windows with Docker Desktop

Follow the [Docker quick start](#docker-quick-start) for the Windows template and first run. Check the resources available to Spark with `docker info --format "{{.NCPU}} CPUs, {{.MemTotal}} bytes"`. See [Resources and sizing](#resources-and-sizing) to choose a profile. Leave memory for Windows and other applications.

The Windows template uses these storage locations. Run the Compose commands below from `deploy/casaos`.

- **Your notebooks** go in `C:\FinAiMine\notebooks`, so you can open, copy and back them up from Windows Explorer.
- **The Delta tables** go in `C:\FinAiMine\delta_warehouse`, so Windows tools can read them. To read them from notebooks, point this repo's own `.env` at that folder: `DELTA_WAREHOUSE_PATH=C:/FinAiMine/delta_warehouse`. Don't run the `.venv` pipeline against that folder while Docker is writing to it.
- **Job history, logs and the writer lock** stay in the `finaimine_finaimine-state` Docker volume. SQLite and file locks are unreliable on Windows-folder mounts.
- **If Docker can't mount `C:\FinAiMine`**, add it under **Settings** → **Resources** → **File sharing**.

Stop the stack with `docker compose stop`; your data stays.

### A Linux PC

```bash
cd deploy/casaos
cp -n .env.example .env
nano .env
# Apply the settings below before starting the stack.
docker compose up -d --build --wait
```

In `.env`, set:
- `FINAIMINE_WAREHOUSE_DIR` and `FINAIMINE_STATE_DIR`: folders you own, or leave both empty to use Docker volumes.
- `FINAIMINE_NOTEBOOKS_DIR`: a folder you own for your notebooks, or empty to use the repo's `notebooks/` folder.
- `SERVER_HOST=localhost`.
- `APP_UID` and `APP_GID`: the output of `id -u` and `id -g`, so the containers can write to your folders.
- `FINAIMINE_PROFILE`: `auto`, or `laptop-32g` on a 32 GB / 16-thread machine.
- The three `JOBRUNNER_*` values: `JOBRUNNER_USERNAME`, `JOBRUNNER_PASSWORD` and `JOBRUNNER_SECRET_KEY`.

---

## Running the whole platform

The full platform runs three containerised parts on one shared Docker network (`finaimine-net`), plus Ollama on the host for the local model:

| Part | Compose file | Service(s) | Port(s) | Notes |
|------|--------------|------------|---------|-------|
| **Data stack** | [`deploy/casaos/docker-compose.yml`](deploy/casaos/docker-compose.yml) (or [`deploy/casaos/casaos-app.yml`](deploy/casaos/casaos-app.yml)) | `finaimine-jobs`, `finaimine-workspace`, `spark-master`, `spark-worker`, `spark-history` | **8090** (workspace & login), 8888, 9080, 9081, 9180, 9040 | Creates `finaimine-net`; this stack stays the only writer |
| **Platform API** | `FinAiMine-AI/deploy/docker-compose.yml` | `finaimine-ai` | **8000** | Joins external `finaimine-net`; mounts the warehouse and config store **read-only** (`:ro`); reaches Ollama on the host at `http://host.docker.internal:11434` |
| **Platform UI** | `FinAiMine-UI/deploy/docker-compose.yml` | `finaimine-ui` | **5173** (host) → **8080** (nginx) | Joins external `finaimine-net`; serves the web app |
| **Ollama** | Host machine (not in a container) | — | **11434** | Local LLM on the host GPU |

### Connect all seven containers

The browser calls the API for data and the workspace for sign-in. Only the API reads the shared Delta tables on behalf of the UI. Ollama runs on the host, outside Docker.

1. Complete the [Data quick start](#docker-quick-start). Start Ollama on the host and run `ollama pull qwen3.5:9b`.
2. In **FinAiMine-AI**, copy `deploy/.env.example` to `deploy/.env` once. Copy **both** `FINAIMINE_WAREHOUSE_DIR` and `FINAIMINE_CONFIG_DIR` from Data's `deploy/casaos/.env`, including blank values for named volumes. Keep `WORKSPACE_URL=http://finaimine-jobs:8090` and set `UI_ORIGINS=http://localhost:5173`.
3. In **FinAiMine-UI**, copy `deploy/.env.example` to `deploy/.env` once. For local use keep the browser URLs `http://localhost:8000` and `http://localhost:8090`.
4. With all three repos cloned side by side, run from their **parent directory** after Data is healthy.

   ```sh
   docker compose -f FinAiMine-AI/deploy/docker-compose.yml up -d --build --wait
   docker compose -f FinAiMine-UI/deploy/docker-compose.yml up -d --build --wait
   ```

5. Check [API health](http://localhost:8000/api/health), open [Markets](http://localhost:5173) and sign in. Compare the NSE close date and stock coverage with the last successful run. In [Assistant](http://localhost:5173/assistant), ask “Which tracked stocks gained in the latest session?” and check the sources.

**One host name and shared login.** Set `JOBRUNNER_RETURN_ORIGINS` in `deploy/casaos/.env` (or in the CasaOS app settings for Route A) to the platform UI's address:
- Windows: `JOBRUNNER_RETURN_ORIGINS=http://localhost:5173`
- CasaOS server: `JOBRUNNER_RETURN_ORIGINS=http://casaos.local:5173`

Reach all three services — the UI (`:5173`), FinAiMine-AI (`:8000`) and the workspace (`:8090`) — at **one host name** (for example `localhost` on Windows or `casaos.local` on the server; never mix `localhost` with `127.0.0.1` or a LAN IP). The workspace's `finaimine_session` cookie is scoped to that host name, and `/login?next=` refuses any origin not in `JOBRUNNER_RETURN_ORIGINS`.

See [API deployment](https://github.com/AlexLX4773H/FinAiMine-AI#run-in-docker) and [UI deployment](https://github.com/AlexLX4773H/FinAiMine-UI#run-in-docker) for their own settings and deploy instructions, and [`docs/NEW_PLAN_09_PLATFORM_CONTAINERS.md`](docs/NEW_PLAN_09_PLATFORM_CONTAINERS.md) for the plan.

---

## Workspace: notebooks, SQL editor and pipelines

The job app is also a small personal Databricks. Its sidebar has the sections **Workspace**, **Data**, **Workflows** and **Compute**.

| Page | What you do there |
|------|-------------------|
| **Notebooks** | Your `.ipynb` notebooks as a folder tree, with **New notebook** and **New folder**. **Open** edits a notebook in JupyterLab inside the app; **Open in new tab ↗** goes to JupyterLab itself on **:8888**. JupyterLab uses the app's login, with no separate password; only contributors and the admin get in (see [Users and roles](#users-and-roles)). **▶ Run** runs the saved notebook as a job on the Spark cluster. The executed notebook, with its outputs, is on the run's **Notebook output** tab. |
| **Tables** | Bronze, Silver and Gold folders. Each table has **Preview**, **Schema**, **History**, **CREATE** (the table's statement, with a Copy button) and **Query ↗**, which opens the SQL editor. |
| **SQL editor** | Spark SQL over the tables (details below). |
| **Pipelines** | The three built-in pipelines, plus your own: an ordered list of jobs and notebooks. The steps run in order, and the first failure stops the rest; the steps after it show ↷ Skipped. Schedule a pipeline on **Schedules** like any job. |
| **Jobs** | The 📓 icon opens a job's code as a read-only notebook, built from its `.py` file so it always matches what runs. **Copy to workspace** saves an editable copy under `Jobs (copies)/` in your notebook folder. A dimmed `{ }` icon means the job is script only. |

**The shared notebook folder.** Notebooks live in a host folder, not inside a container: `/DATA/FinAiMine/notebooks` on the server and `C:\FinAiMine\notebooks` on Windows, set by `FINAIMINE_NOTEBOOKS_DIR`. If you leave it empty, the repo's own `notebooks/` folder is used. Both `finaimine-jobs` and `finaimine-workspace` mount it at `/data/notebooks`. On Linux the folder must belong to `APP_UID` (1000 unless you changed it):

```bash
sudo mkdir -p /DATA/FinAiMine/notebooks && sudo chown -R 1000:1000 /DATA/FinAiMine/notebooks
```

When the folder is empty, the app puts `Getting started.ipynb` in it.

**In a notebook:**
- **`spark` is ready to use.** The session starts the first time a cell uses it, not when the notebook opens. In JupyterLab it's a small local Spark (sizes below); a notebook run as a job or a pipeline step uses the cluster, like every job.
- **`%%sql`** runs a cell as Spark SQL and shows up to 1,000 rows. `%%sql 50` shows 50.
- **Table names** are `bronze.*`, `silver.*` and `gold.*`, for example `bronze.prices`, `silver.news` and `gold.stock_features`: the same names as in the SQL editor and the CREATE statements.
- **Parameters.** Tag one cell `parameters` (in JupyterLab: the right sidebar, **Common Tools** → **Cell Tags**). The values you type in a run's or a pipeline step's **Parameters** box, one `key=value` per line, are added after that cell as strings (papermill's `-r`).
- **Save before you run** (Ctrl+S): a run uses the notebook as saved.

**The SQL editor** only reads. It runs `SELECT`, `WITH`, `SHOW`, `DESCRIBE`, `EXPLAIN` and `VALUES`, and refuses anything else with "To change data, use a notebook."
- Ctrl+Enter runs the query, or only the selected text if there is a selection. Clicking a table or column name in the side panel puts it in the editor.
- At most `JOBRUNNER_SQL_MAX_ROWS` rows are shown (1,000 by default), and **⤓ CSV** downloads them.
- One query runs at a time. It stops after `JOBRUNNER_SQL_TIMEOUT_S` seconds (300 by default); **■ Cancel** stops it sooner.
- The **SQL** pill in the top bar shows the engine's state. The engine starts with the first query, which can take a minute, and stops after `JOBRUNNER_SQL_IDLE_MIN` quiet minutes (20 by default) to give its memory back.
- The last 50 queries are listed under the editor.

**Memory.** JupyterLab notebooks and the SQL editor each get their own small local Spark and never use the cluster, so they don't hold up jobs. Each one gets:

| Profile | Cores | Memory |
|---------|-------|--------|
| `server-12g` | 1 | 1g |
| `laptop-32g` | 4 | 1536m |
| `auto` | a quarter of the worker's cores (at least 1) | 10% of the memory budget, from 512m to 3g |

`INTERACTIVE_SPARK_CORES` and `INTERACTIVE_SPARK_MEMORY` override these. JupyterLab stops a notebook's kernel after 20 idle minutes, and that frees its Spark.

**If the server (`server-12g`) runs short of memory** while a job runs next to a query or a notebook, do one of these:
- Set `INTERACTIVE_SPARK_MEMORY=768m` (in `.env`, or in the CasaOS settings for Route A).
- Stop the workspace container while you don't need JupyterLab: `docker compose stop finaimine-workspace`. The SQL editor runs inside `finaimine-jobs`, so it keeps working.

The design: [`docs/NEW_PLAN_04_WORKSPACE.md`](docs/NEW_PLAN_04_WORKSPACE.md).

---

## Users and roles

Everyone logs in with a username and a password. There is exactly one **admin**, set in `.env` (`JOBRUNNER_USERNAME` and `JOBRUNNER_PASSWORD`). The admin adds the other users on the **Users** page (**Compute** in the sidebar, admin only). The admin isn't stored in the app: it can't be edited, disabled or deleted there, and changing either value in `.env` logs the admin out.

**After upgrading to this version everyone logs in again, now with a username.**

Each role includes everything the roles above it in this table can do:

| Role | Can do |
|------|--------|
| **Reader** | See every page (jobs, runs and logs, tables, schedules, pipelines, notebook outputs, settings, config); run read-only SQL; download CSV; **Validate** a config edit |
| **Writer** | Run existing jobs, pipelines and notebooks (with parameters); **Run now** on a schedule; stop runs; reset run-state keys on the Config page |
| **Contributor** | Create and edit pipelines, schedules and notebooks, and delete pipelines; write code in JupyterLab (which can also delete notebooks); save and restore the config files |
| **Admin** | Everything, plus the **Users** page and its **API tokens** |

**Adding a user.** Log in as the admin, open **Users**, and fill in the user name (3 to 32 characters: a to z, 0 to 9, dot, underscore, hyphen), the role and a password (12 to 256 characters, typed twice). On the same page the admin can change a role, reset a password, disable or delete a user. Every user can change their own password on the **Account** page (top bar). Runs and SQL queries show who started them ("by *name*").

**A password with special characters.** In `.env`, wrap a `JOBRUNNER_PASSWORD` that contains `#`, `$` or quotes in single quotes (`JOBRUNNER_PASSWORD='your#password'`), and don't use a single quote (`'`) inside it.

**Signing in to the platform UI.** Set `JOBRUNNER_RETURN_ORIGINS` in `.env` to the address of the platform UI, for example `JOBRUNNER_RETURN_ORIGINS=http://casaos.local:5173` (several addresses are separated by commas). The UI then sends people to this app's login page with `?next=` and, after they sign in, the login page sends them back to the UI. Only an address in the list is accepted; any other `next` is ignored and people land on the home page as before. Leave it empty to turn the return off. The UI, FinAiMine-AI and this app must be reached at the same host name (`casaos.local` in the example, not a mix of that and an IP address) for the shared login to work. A mistyped entry stops the job app at start-up with a message naming it.

**Give Contributor only to people you'd trust as admin.** A contributor's notebooks, pipelines and JupyterLab code run as the app's own user, so they can get around every other role. Readers and writers can't run code of their own (writers run existing jobs and notebooks; the SQL editor is locked down for them).

**Known limits:**
- JupyterLab checks who you are when a tab connects. A contributor you disable, delete or demote keeps a tab they already have open, and any code it's running, until it reconnects. Restart JupyterLab (`docker compose restart finaimine-workspace`) to cut them off at once.
- JupyterLab's own **File > Log Out** doesn't end your app session. Use the app's **Log out**.
- The Spark pages (:9080, :9081, :9180, :9040) can be viewed by anyone on your network, read-only (the "kill" links are off).
- The SQL editor blocks every known way to run commands or read files. An unknown Spark trick that runs a command would still run as the app user. A file read alone doesn't reveal the admin password or the signing key.
- There's no email reset, no forced password change at first login and no audit log beyond "started by". If the admin forgets the password, change it in `.env`.

The design: [`docs/NEW_PLAN_05_USERS_AND_ROLES.md`](docs/NEW_PLAN_05_USERS_AND_ROLES.md).

---

## Config and run state

What to collect, and how far each source has got, live as JSON files in one folder: `/DATA/FinAiMine/config` on the server, `C:\FinAiMine\config` with Docker on Windows, and `config_store/` (git-ignored) in the `.venv` on your PC. Inside the containers it's `/data/config` (`CONFIG_STORE_PATH`). Secrets, Spark sizes and the other machine settings stay in `.env`.

| File | Holds | Written by |
|------|-------|------------|
| `universe.json` | The stocks, indices and mutual-fund schemes to track, each with `enabled` and an optional name | You |
| `ingestion.json` | `backfill_years` (5), `overlap_days` (5), and a switch and settings per source: bhavcopy sessions, Google News RSS, how many days of news, fund NAV history | You |
| `scoring.json` | Weight profiles for a stock score (the score itself isn't computed yet) | You |
| `state/<source>.json` | Each source's last success and last attempt. For prices, bhavcopy and mutual funds, also the first and last date loaded for each ticker, fund or market | Jobs only |
| `.history/` | The 20 newest replaced versions of each of the three files above | The app |

The three files are created from `config/defaults/` (the Nifty 50, `^NSEI` and 8 AMFI schemes) the first time the app or a job starts. If `.env` still sets `TRACKED_TICKERS`, `TRACKED_MF_SCHEMES` or `GOOGLE_NEWS_RSS_ENABLED`, that first copy takes their values. After that they're ignored, with a warning, so remove them.

**Three ways to edit:**

1. **The Config page** (**Data → Config**). Each file shows a summary above a JSON editor.
   - **Validate** checks an edit without saving (every role). **Save** needs Contributor.
   - Problems are listed by field, such as `stocks.3.ticker`, and a broken file still opens so you can fix it in place.
   - If someone saved the file after you opened it, your save is refused. Copy your edit, reload, and make it again.
   - **Run state** shows each source's last runs and every key's dates. A Writer can tick keys and **Reset selected**, and the next run fetches them from the configured start.
   - **History** lists the kept versions, with **View** and **Restore** (Contributor).
2. **The shared folder**, over SMB or in CasaOS Files. Edit the JSON in any text editor; jobs read it when they next start. A hand edit isn't checked until then (a job stops with the file, line and field in its log) and isn't kept in `.history/`.
3. **The API**, for other apps such as FinAiMine-AI's backend. The admin creates a token on the **Users** page under **API tokens**: a name and a role (Reader, Writer or Contributor). The token is shown once. Keep it in that app's git-ignored `.env`.

   ```bash
   TOKEN=fam_<token>
   # read it; the ETag header names this version
   curl -s -D - -H "Authorization: Bearer $TOKEN" http://<server-ip>:8090/api/config/ingestion
   # send the whole file back with that ETag
   curl -s -X PUT -H "Authorization: Bearer $TOKEN" -H 'If-Match: "<etag>"' -H "Content-Type: application/json" \
        --data @ingestion.json http://<server-ip>:8090/api/config/ingestion
   ```

   | Route | Role | Answer |
   |-------|------|--------|
   | `GET /api/config` | Reader | Each file's name, ETag, when it changed and whether it's valid |
   | `GET /api/config/{name}` | Reader | The file, with an `ETag` header. A broken file gives 422 with its problems and ETag, so you can send a fix |
   | `PUT /api/config/{name}` | Contributor | Needs `If-Match`: 428 without it, 412 if the file changed since, 422 with the problems, 413 over 256 KB, 200 `{etag}` when saved |
   | `GET /api/config/{name}/history`, `POST /api/config/{name}/restore/{version}` | Reader, Contributor | The kept versions; put one back |
   | `GET /api/state`, `GET /api/state/{source}` | Reader | Every source's last runs; one source's whole state |
   | `POST /api/state/{source}/reset` | Writer | Body `{"keys": ["TCS.NS"]}`; 202 `{run_id}` of the queued reset |

   `{name}` is `universe`, `ingestion` or `scoring`. A token works only on these routes. An unknown or revoked token gets 401, and revoking applies to the next request. The app's own session works here too, with the `X-CSRF-Token` header on changes.

**How a run picks what to fetch.** Prices and mutual funds keep dates per ticker or scheme. Bhavcopy keeps them for one market key, `NSE`.
- A new stock or fund gets the full `backfill_years`.
- A key that's been loaded fetches from its last loaded date minus `overlap_days`, up to today. The overlap picks up late corrections, and a gap of any length fills itself.
- Raising `backfill_years` (say from 5 to 10) fetches the missing older years once.
- A key that returns no rows keeps its dates and is listed under "No rows for" on the Run state tab; the others carry on. A failed run changes no dates.
- Bhavcopy starts with `backfill_sessions` sessions, then fills the missing weekdays oldest first, at most `max_sessions_per_run` per run.
- **Backfill (configured years)** (`run_pipeline.py --backfill`) fetches every key from `backfill_years` again. `--period 1mo` still works and still records the dates.
- After an upgrade, the first run reads each key's dates from the Bronze tables, so nothing is downloaded again. **Rebuild run state from tables** (a Maintenance job) does the same by hand; **Reset last loaded dates** forgets some keys.
- A broken `state/` file (bad JSON from a hand edit) stops the ingest of prices, bhavcopy or mutual funds rather than guess its dates. Fix the file, or run **Rebuild run state from tables**. Other sources replace a broken file on their next successful run.

**Known limits:**
- A hand edit over SMB or in CasaOS Files is last-writer-wins. If the Config page is open on the same file, its next save is refused as stale, which is the safe direction.
- Lowering `backfill_years` doesn't delete old data. It only stops fetching further back.
- Bhavcopy doesn't backfill years on its own (NSE rate limits). Raise `backfill_sessions` and let `max_sessions_per_run` spread the load.
- **Weekdays behind** on the Run state tab counts market holidays as weekdays.

The design: [`docs/NEW_PLAN_06_CONFIG_STORE.md`](docs/NEW_PLAN_06_CONFIG_STORE.md).

---

## Resources and sizing

Every container works out the Spark sizes when it starts, with the same rules, so the master, worker and job app always agree. The first line of each container's log shows the result:

```
finaimine: docker-desktop, 12 CPUs, 19.5 GB seen -> profile laptop-32g: worker 12 cores / 9g, executor 7g, driver 3g, daemons 1g, 24 shuffle partitions
```

**For each size, the first of these that is set wins.** Empty counts as not set.

1. **At deploy time**: the size in `.env` (Route B, Windows, Linux PC) or the CasaOS settings form (Route A).
2. **At build time**: a `--build-arg` baked into the image (see below).
3. **The profile**: `FINAIMINE_PROFILE`, from deploy time, else build time, else `auto`.

| Profile | For | Worker cores | Worker / executor memory | Driver | Daemons | Shuffle partitions |
|---------|-----|--------------|--------------------------|--------|---------|--------------------|
| `server-12g` | The CasaOS server (4 cores, 12 GB) | 3 | 4g / 3g | 1536m | 512m | 6 |
| `laptop-32g` | The i9-9980HK laptop (16 threads, 32 GB; Docker Desktop at 20 GB) | 12 | 9g / 7g | 3g | 1g | 24 |
| `auto` | Any machine: measured when the container starts | ¾ of the CPUs (at least one left free) | the rest of the memory budget | 15% of it | 512m or 1g | 2 × cores |

How `auto` measures the machine:
- On Docker Desktop (Windows or macOS) the VM is already FinAiMine's share of the PC, so `auto` uses 85% of the memory Docker has. On a Linux host it uses 60%, leaving the rest to the OS and other apps.
- It respects container memory and CPU limits.
- To choose the totals instead of measuring, set `FINAIMINE_CPUS` (for example `8`) and `FINAIMINE_MEMORY` (for example `16g`). These two only apply to `auto`.

The sizes you can set one by one: `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`, `SPARK_EXECUTOR_MEMORY`, `SPARK_DRIVER_MEMORY`, `SPARK_DAEMON_MEMORY`, `SPARK_SHUFFLE_PARTITIONS`. Memory looks like `4g` or `1536m`. Keep the executor at or below the worker's memory.

**At build time.** This is useful for Route A, where the image is built once over SSH:

```bash
docker build -f docker/Dockerfile -t finaimine-data \
  --build-arg FINAIMINE_PROFILE=laptop-32g \
  --build-arg APP_UID=$(id -u) --build-arg APP_GID=$(id -g) .
# Fixed sizes work too, for example: --build-arg SPARK_WORKER_MEMORY=6g
```

A mistyped build argument stops the build. A mistyped deploy-time value stops the container, with a message naming the setting.

**See what a machine gets, and where each value came from** (env, image, profile or auto):

```bash
docker compose run --rm --no-deps finaimine-jobs python -m config.resources
```

If the sizes won't fit the memory Docker has, every container log says so, and the containers start anyway. On Windows, raise Docker Desktop's memory; anywhere, you can switch to `FINAIMINE_PROFILE=auto`.

---

## Develop on Windows

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
copy .env.example .env
```

Without Spark, the pipeline uses the Rust `deltalake` engine, so no Java is needed. Set `DELTA_WAREHOUSE_PATH` to an absolute path if FinAiMine-AI runs from another folder.

```powershell
python run_pipeline.py                                                         # ingest + silver + gold + QA
python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI --skip-news           # quick subset
python run_pipeline.py --train                                                  # also fit models and append predictions
python -m scripts.check_sources                                                 # is every data source reachable?
```

Each step also runs on its own: `python -m etl.ingest_prices`, `etl.ingest_bhavcopy`, `etl.ingest_news`, `etl.ingest_fundamentals`, `etl.ingest_mutual_funds`, `etl.transform_silver`, `etl.transform_gold`, `etl.qa`, `models.train`.

### Tests

```powershell
python -m pytest -q                       # unit tests (Spark and Linux-only tests are skipped on Windows)
```

The Spark integration tests and the job runner's process tests run in the Docker image against the local stack. Start the stack as in [Run the Docker stack on Windows or a Linux PC](#run-the-docker-stack-on-windows-or-a-linux-pc), then run:

```powershell
cd deploy/casaos
docker compose run --rm pipeline python -m pytest -q -m "spark or not spark"
```

### Notebooks

| File | Purpose |
|------|---------|
| `notebooks/00_verify_pyspark_delta.ipynb` | Optional Spark/Delta round trip through the project helpers |
| `notebooks/04_delta_explorer.ipynb` | Read Gold with `deltalake` + itables/Plotly |

Start them with `jupyter lab`.

---

## Model

- **Target:** next-session **return** (from `adj_close`), not the raw closing price.
- **Baseline:** predict a `0` return. Metrics on the last 20% of the time series: mean absolute error of returns and direction accuracy. `beats_baseline` is true only if the model beats the baseline on both.
- No made-up "confidence %": the UI shows `test_direction_accuracy`.
- One model per ticker, saved as `<ticker>.joblib` under `ARTIFACTS_DIR` (git-ignored).

---

## Repo layout

| Path | What's in it |
|------|--------------|
| `run_pipeline.py` | The single entry point: Bronze → Silver → Gold → (train) → QA |
| `config/` | `settings.py` (machine settings from `.env`), `store.py` (the config store: checked JSON files, history, run state), `defaults/` (the first universe, ingestion and scoring files), `spark_config.py` (Delta read/write/merge for both engines), `resources.py` (Spark sizing per machine) |
| `etl/` | One module per ingest source, the Silver and Gold transforms, QA checks, `run_state.py` (what each run fetches next) |
| `models/` | The return model and training |
| `scripts/` | `check_sources`, `spark_smoke_test`, `delta_maintenance`, `run_state` (reset or rebuild the run state) |
| `jobrunner/` | The job app: FastAPI, HTMX templates, black/gold/silver theme, queue, scheduler, pipelines, notebooks, SQL editor |
| `workspace/` | Code that runs inside notebooks and the SQL editor's kernel: the lazy `spark`, `%%sql`, table names, the example notebook |
| `docker/`, `deploy/casaos/` | The image and the compose stack (server, Windows laptop, Linux PC), with an `.env` template for each |
| `tests/` | pytest suite (`tests/jobrunner/` for the job app) |
| `notebooks/` | Exploration only; ETL code stays in `etl/` |
| `docs/` | Plans (see below) |

## Settings

The main settings are below. The full lists are in [`.env.example`](.env.example) (the `.venv` on your PC), [`deploy/casaos/.env.example`](deploy/casaos/.env.example) (Docker on Linux) and [`deploy/casaos/.env.windows.example`](deploy/casaos/.env.windows.example) (Docker on Windows).

| Setting | Default | What it does |
|---------|---------|--------------|
| `DELTA_WAREHOUSE_PATH` | `./delta_warehouse` | Where the Delta tables live |
| `DELTA_ENGINE` | `deltalake` | `spark` on the server, `deltalake` on the PC |
| `CONFIG_STORE_PATH` | `./config_store` (`/data/config` in Docker) | Where the config store lives: the stocks, funds and backfill years are there now, not in `.env` ([Config and run state](#config-and-run-state)) |
| `NEWSAPI_KEY`, `FMP_KEY` | empty | Optional API keys |
| `JOBRUNNER_USERNAME` | `admin` | The admin's user name for the job app (Docker only) |
| `JOBRUNNER_PASSWORD`, `JOBRUNNER_SECRET_KEY` | — | The admin's password and the key that signs sessions (Docker only; required there) |
| `JOBRUNNER_RETURN_ORIGINS` | empty | Docker: platform UI addresses the login page may send people back to ([Users and roles](#users-and-roles)) |
| `FINAIMINE_PROFILE` | `auto` | Docker: Spark sizes for this machine: `server-12g`, `laptop-32g` or `auto` ([Resources and sizing](#resources-and-sizing)) |
| `FINAIMINE_CPUS`, `FINAIMINE_MEMORY` | measured | Docker, `auto` only: how much FinAiMine may use in total |
| `FINAIMINE_WAREHOUSE_DIR`, `FINAIMINE_STATE_DIR` | Docker volumes | Docker: host folders for the tables and the job state |
| `FINAIMINE_NOTEBOOKS_DIR` | the repo's `notebooks/` | Docker: the host folder for your notebooks ([Workspace](#workspace-notebooks-sql-editor-and-pipelines)) |
| `FINAIMINE_CONFIG_DIR` | a Docker volume | Docker: the host folder for the config store |
| `INTERACTIVE_SPARK_CORES`, `INTERACTIVE_SPARK_MEMORY` | from the profile | Docker: the local Spark of each notebook and of the SQL editor |
| `JOBRUNNER_SQL_IDLE_MIN`, `JOBRUNNER_SQL_TIMEOUT_S`, `JOBRUNNER_SQL_MAX_ROWS` | `20`, `300`, `1000` | Docker: when the SQL engine stops, how long a query may run, how many rows are shown |
| `APP_UID`, `APP_GID` | `1000` | Docker build: the user the containers run as (match your Linux user) |

## Docs

| Doc | Status |
|-----|--------|
| [`docs/GROK_PLAN.md`](docs/GROK_PLAN.md) | The base design: tables, keys, model rules |
| [`docs/NEW_PLAN_01_SPARK_ON_CASAOS.md`](docs/NEW_PLAN_01_SPARK_ON_CASAOS.md) | Spark cluster on CasaOS (implemented) |
| [`docs/NEW_PLAN_02_DATA_APIS.md`](docs/NEW_PLAN_02_DATA_APIS.md) | Which APIs are free or paid (implemented) |
| [`docs/NEW_PLAN_03_JOB_RUNNER_UI.md`](docs/NEW_PLAN_03_JOB_RUNNER_UI.md) | The job app (implemented) |
| [`docs/NEW_PLAN_04_WORKSPACE.md`](docs/NEW_PLAN_04_WORKSPACE.md) | Workspace: notebooks, SQL editor, catalog, pipelines (implemented) |
| [`docs/NEW_PLAN_05_USERS_AND_ROLES.md`](docs/NEW_PLAN_05_USERS_AND_ROLES.md) | Usernames, an admin from `.env`, admin-managed users with roles (implemented) |
| [`docs/NEW_PLAN_06_CONFIG_STORE.md`](docs/NEW_PLAN_06_CONFIG_STORE.md) | Stocks, funds, backfill years and scoring weights as JSON files in a shared folder; each ingest continues from its last loaded date; Config page and config API (implemented) |
| [`docs/NEW_PLAN_08_PLATFORM_LOGIN_RETURN.md`](docs/NEW_PLAN_08_PLATFORM_LOGIN_RETURN.md) | After login, return to an allowlisted platform UI address (`?next=`, `JOBRUNNER_RETURN_ORIGINS`) (implemented) |
| [`docs/NEW_PLAN_09_PLATFORM_CONTAINERS.md`](docs/NEW_PLAN_09_PLATFORM_CONTAINERS.md) | Fixed Docker network `finaimine-net` and running the platform containers together (in progress) |
| `docs/plan.md`, `docs/INDIAN_STOCKS_DELTA_PLAN.md`, `docs/PYSPARK_JUPYTERLAB_SETUP_PLAN.md` | Older plans, kept for history; don't follow them for table names, the Spark catalog class or the model target |
