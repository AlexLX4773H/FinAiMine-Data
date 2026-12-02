# FinAiMine-Data

The data side of **Fin AI Mine**: a Delta Lake warehouse for Indian stocks (the Nifty 50, the Nifty index `^NSEI` and a few mutual funds), built from free data sources, with a next-day return model and a black/gold/silver web app to run and schedule the jobs.

It has two homes:

| Where | What runs | Delta engine |
|-------|-----------|--------------|
| **CasaOS server** (Ubuntu 24.04, always on) | Spark cluster + job app in Docker, scheduled runs, the shared warehouse | Spark (`DELTA_ENGINE=spark`) |
| **Windows PC** (development) | The same Python code in a `.venv`, notebooks, tests | Rust `deltalake` (no Java needed) |

The other two repos read this warehouse: **FinAiMine-AI** (FastAPI + LangChain) and **FinAiMine-UI** (React) read the Gold tables with `deltalake` → pandas from a shared `DELTA_WAREHOUSE_PATH`. They never start Spark.

---

## How it works

```
Free sources                      Bronze (raw)        Silver (clean)       Gold (analytics + ML)
──────────────                    ─────────────       ──────────────       ─────────────────────
yfinance  (.NS, ^NSEI)       ──►  prices         ──►  prices          ──►  stock_features
nselib    (NSE bhavcopy)     ──►  bhavcopy       ─┘   news (+VADER)   ──►  sentiment_agg
RSS + Google News + yfinance ──►  news           ──►  fundamentals         predictions  (next-day return)
yfinance  fundamentals       ──►  fundamentals   ──►  mutual_funds         portfolio_summary
mftool    (AMFI NAVs)        ──►  mutual_funds   ──►
```

- **Bronze** keeps raw rows and merges new ones on natural keys, so history is never lost. The first price run downloads 5 years; later runs fetch the last 10 days.
- **Silver** is typed, de-duplicated and has news sentiment (VADER). Missing values stay missing (no zero-filling).
- **Gold** holds technical indicators (SMA, EMA, RSI, MACD, Bollinger, ATR, 52-week range), delivery-% spikes, return vs the Nifty, daily sentiment, model predictions and a one-row-per-ticker summary.
- **QA** checks for duplicate keys, impossible prices and zero-filled values after every run.

### Warehouse layout

```
delta_warehouse/
├── bronze/   prices · bhavcopy · news · fundamentals · mutual_funds
├── silver/   prices · news · fundamentals · mutual_funds
└── gold/     stock_features · sentiment_agg · predictions · portfolio_summary
```

### Data sources and API keys

Every source the pipeline uses is **free and needs no key**: yfinance, nselib (NSE), mftool (AMFI), Economic Times / Moneycontrol RSS and Google News RSS. `NEWSAPI_KEY` and `FMP_KEY` are optional; leave them empty until you have them. A key added later is picked up on the next run, and the **Check data sources** job (or `python -m scripts.check_sources`) shows each source as OK, FAIL or SKIP. Which APIs are free or paid, and how to get them: [`docs/NEW_PLAN_02_DATA_APIS.md`](docs/NEW_PLAN_02_DATA_APIS.md).

---

## Install on the CasaOS server

### What gets installed

There is **one Docker Compose file**, [`deploy/casaos/docker-compose.yml`](deploy/casaos/docker-compose.yml), and **one image** (`finaimine-data:spark-3.5.3`, built from [`docker/Dockerfile`](docker/Dockerfile)) that every container uses. The compose file defines five services:

| Service | Runs | Port(s) | What it is |
|---------|------|---------|------------|
| `finaimine-jobs` | always | **8090**, 9040 | The job app (and the Spark driver for the jobs it runs; 9040 = live Spark UI of the current job) |
| `spark-master` | always | 9080 | Spark cluster manager and its dashboard |
| `spark-worker` | always | 9081 | Does the Spark work |
| `spark-history` | always | 9180 | Spark History Server: every finished job |
| `pipeline` | only when you call it | 9041 | Command-line runs (`docker compose run --rm pipeline …`) |

Data lives outside the containers, so it survives rebuilds:

| Host folder | In the containers | Holds |
|-------------|-------------------|-------|
| `/DATA/FinAiMine/delta_warehouse` | `/data/delta_warehouse` | The Delta tables |
| `/DATA/AppData/finaimine` | `/data/state` | Job history (`jobrunner.db`), run logs, Spark event logs, trained models, the writer lock |

Sized for the current server (Intel i5-4590T, 4 cores, 12 GB RAM, ~3 GB already used by other apps): Spark gets 3 cores and peaks around 7 GB while a job runs, and about 1 GB when idle.

### Steps

Run these over SSH on the server.

**1. Check the server.** You need Ubuntu 24.04, Docker 24+ with Compose v2, at least 10 GB free on `/DATA`, and the ports free:

```bash
lsb_release -ds; uname -m; nproc; free -h; df -h /DATA
docker version --format '{{.Server.Version}}'; docker compose version
sudo ss -tulpn | grep -E ':(8090|9040|9041|9080|9081|9180)\b' || echo "ports free"
```

If a port is taken by another CasaOS app, change both numbers of that port in `docker-compose.yml`.

**2. Create the folders.** The containers run as user id 1000:

```bash
sudo mkdir -p /DATA/FinAiMine/delta_warehouse /DATA/AppData/finaimine /DATA/AppData/finaimine-src
sudo chown -R 1000:1000 /DATA/FinAiMine /DATA/AppData/finaimine /DATA/AppData/finaimine-src
```

**3. Get the code:**

```bash
command -v git || sudo apt-get install -y git
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git /DATA/AppData/finaimine-src
```

If the repo is private, use a GitHub personal access token as the password. If `id -u` doesn't print 1000, run the clone with `sudo -u '#1000'` or `chown` the folder afterwards.

**4. Configure:**

```bash
cd /DATA/AppData/finaimine-src/deploy/casaos
cp .env.example .env
hostname -I                                                    # the first address is the server's LAN IP
python3 -c "import secrets; print(secrets.token_urlsafe(48))"  # a random secret for the job app
nano .env
```

In `.env`, set:

| Setting | Value |
|---------|-------|
| `SERVER_HOST` | The server's LAN IP (used in links inside the Spark dashboards) |
| `JOBRUNNER_PASSWORD` | The job app's login password, 12 or more characters |
| `JOBRUNNER_SECRET_KEY` | The random secret printed above (32 or more characters) |
| `SPARK_*` | Leave as they are: they're already sized for 12 GB / 4 cores |
| `NEWSAPI_KEY`, `FMP_KEY` | Optional; leave empty |

`.env` is git-ignored; it never goes to GitHub.

**5. Build and start:**

```bash
docker compose build      # the first build downloads Spark, Java and the Python packages; it can take 10–20 minutes
docker compose up -d
docker compose ps         # after a minute, all four services show "healthy"
```

**6. Open the job app** at **http://&lt;server-ip&gt;:8090** and log in with `JOBRUNNER_PASSWORD`. Then:

1. The top bar should show **Spark ● 1 worker**.
2. Run **Spark smoke test**. It should end with ✓ Succeeded.
3. Run **Full pipeline (incremental)**. The first run downloads 5 years of prices for 50 stocks, so it takes a while; follow it in the live log.
4. Run **Full pipeline + train models** to create the first predictions.

From then on the default schedules keep everything fresh: **weekdays 19:00 IST** refresh, **Saturday 09:00** retrain, **Sunday 08:00** table maintenance. You can change them on the **Schedules** page.

**7. Optional: read the data from Windows.** The server is the only writer. To read the tables from your PC (notebooks, FinAiMine-AI):

1. In CasaOS → **Files**, open `/DATA/FinAiMine`, right-click `delta_warehouse` → **Share**.
2. On Windows, map `\\<server-ip>\delta_warehouse` as drive `W:`.
3. Point FinAiMine-AI's `.env` at `DELTA_WAREHOUSE_PATH=W:/`. Keep this repo's own Windows `.env` on `./delta_warehouse`, so a run on your PC never writes to the server's data.

### Day to day

| Task | Command (in `/DATA/AppData/finaimine-src/deploy/casaos`) |
|------|------------------------------------------------------------|
| Update to the latest code | `git -C ../.. pull && docker compose build && docker compose up -d` |
| Stop everything | `docker compose down` (data stays in `/DATA`) |
| Start again | `docker compose up -d` |
| Add an API key | Edit `.env`, then `docker compose up -d`, then run **Check data sources** |
| See the job app's own log | `docker compose logs -f finaimine-jobs` |
| Run a job from the command line | `docker compose run --rm pipeline python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,^NSEI` |
| Back up | Copy `/DATA/FinAiMine/delta_warehouse` and `/DATA/AppData/finaimine` |

For access away from home, install **Tailscale** from the CasaOS app store; don't forward ports on your router. Containers started from the command line may show in the CasaOS dashboard with limited controls; manage them with the commands above.

### If something goes wrong

| Symptom | Fix |
|---------|-----|
| `finaimine-jobs` keeps restarting | `docker compose logs finaimine-jobs`. Usually `JOBRUNNER_PASSWORD` (12+ characters) or `JOBRUNNER_SECRET_KEY` (32+) is missing in `.env`. |
| Top bar shows **Spark ○ offline** | `docker compose ps`; restart with `docker compose up -d spark-master spark-worker`. |
| `Permission denied` under `/data` | `sudo chown -R 1000:1000 /DATA/FinAiMine /DATA/AppData/finaimine` |
| `port is already allocated` | Another app uses that port; change both numbers of the port in `docker-compose.yml`. |
| A job fails with **writer lock busy** | Another write job (or a command-line run) is still running; wait for it to finish. |
| The server starts swapping during runs | In `.env` set `SPARK_EXECUTOR_MEMORY=2g` and `SPARK_WORKER_MEMORY=3g`, then `docker compose up -d`. |

The full server plan, with sizing and design notes: [`docs/NEW_PLAN_01_SPARK_ON_CASAOS.md`](docs/NEW_PLAN_01_SPARK_ON_CASAOS.md). The job app's design: [`docs/NEW_PLAN_03_JOB_RUNNER_UI.md`](docs/NEW_PLAN_03_JOB_RUNNER_UI.md).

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

The Spark integration tests and the job runner's process tests run in the Docker image against the local stack. With Docker Desktop, use a local copy of the server's `.env` (sizes and folders shrunk for a PC, `SERVER_HOST=localhost`, folders under `deploy/casaos/_local/`, which is git-ignored):

```powershell
cd deploy/casaos
docker compose build
docker compose up -d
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
| `config/` | `settings.py` (all settings come from `.env`), `spark_config.py` (Delta read/write/merge for both engines) |
| `etl/` | One module per ingest source, the Silver and Gold transforms, QA checks |
| `models/` | The return model and training |
| `scripts/` | `check_sources`, `spark_smoke_test`, `delta_maintenance` |
| `jobrunner/` | The job app: FastAPI, HTMX templates, black/gold/silver theme, queue, scheduler |
| `docker/`, `deploy/casaos/` | The image and the compose stack for the server |
| `tests/` | pytest suite (`tests/jobrunner/` for the job app) |
| `notebooks/` | Exploration only; ETL code stays in `etl/` |
| `docs/` | Plans (see below) |

## Settings

The main ones; the full lists are in [`.env.example`](.env.example) (PC) and [`deploy/casaos/.env.example`](deploy/casaos/.env.example) (server).

| Setting | Default | What it does |
|---------|---------|--------------|
| `DELTA_WAREHOUSE_PATH` | `./delta_warehouse` | Where the Delta tables live |
| `DELTA_ENGINE` | `deltalake` | `spark` on the server, `deltalake` on the PC |
| `TRACKED_TICKERS` | Nifty 50 + `^NSEI` | Comma-separated Yahoo tickers |
| `TRACKED_MF_SCHEMES` | 8 AMFI schemes | Comma-separated scheme codes |
| `NEWSAPI_KEY`, `FMP_KEY` | empty | Optional API keys |
| `GOOGLE_NEWS_RSS_ENABLED` | `true` | Per-ticker Google News |
| `JOBRUNNER_PASSWORD`, `JOBRUNNER_SECRET_KEY` | — | Job app login (server only; required there) |

## Docs

| Doc | Status |
|-----|--------|
| [`docs/GROK_PLAN.md`](docs/GROK_PLAN.md) | The base design: tables, keys, model rules |
| [`docs/NEW_PLAN_01_SPARK_ON_CASAOS.md`](docs/NEW_PLAN_01_SPARK_ON_CASAOS.md) | Spark cluster on CasaOS — implemented |
| [`docs/NEW_PLAN_02_DATA_APIS.md`](docs/NEW_PLAN_02_DATA_APIS.md) | Which APIs are free or paid — implemented |
| [`docs/NEW_PLAN_03_JOB_RUNNER_UI.md`](docs/NEW_PLAN_03_JOB_RUNNER_UI.md) | The job app — implemented |
| `docs/plan.md`, `docs/INDIAN_STOCKS_DELTA_PLAN.md`, `docs/PYSPARK_JUPYTERLAB_SETUP_PLAN.md` | Older plans, kept for history; don't follow them for table names, the Spark catalog class or the model target |
