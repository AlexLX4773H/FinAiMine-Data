# FinAiMine-Data

Local **pandas + Delta Lake** warehouse for Indian cash equities (Nifty 50). Implementation follows [`docs/GROK_PLAN.md`](docs/GROK_PLAN.md).

Older docs under `docs/` are historical. Do not follow them for table names, Spark catalog class, or ML target.

FinAiMine-AI / FinAiMine-UI should read Gold tables with `deltalake` → pandas from a shared `DELTA_WAREHOUSE_PATH`. Do not start Spark inside HTTP handlers.

---

## Warehouse

```
delta_warehouse/
├── bronze/
│   ├── prices/          # yfinance OHLCV (.NS / ^NSEI)
│   ├── bhavcopy/        # NSE delivery % (nselib)
│   ├── news/            # RSS + yfinance news
│   ├── fundamentals/    # yfinance (FMP optional)
│   └── mutual_funds/    # mftool NAV
├── silver/              # typed, keyed, VADER; no OHLCV zero-fill
└── gold/
    ├── stock_features/  # technicals, delivery spike, vs-Nifty, sentiment join
    ├── sentiment_agg/
    ├── predictions/     # next-session return (append)
    └── portfolio_summary/  # one row per ticker
```

Default engine: native `deltalake`. PySpark is optional.

---

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env
```

Set `DELTA_WAREHOUSE_PATH` to an **absolute** path if FinAiMine-AI runs from another repo. API keys are optional: every source works without one, and a key added to `.env` later is picked up on the next run (see [`docs/NEW_PLAN_02_DATA_APIS.md`](docs/NEW_PLAN_02_DATA_APIS.md) for which are free and how to get them).

---

## Run

```bash
# Ingest + silver + gold + QA (no model)
python run_pipeline.py

# Subset (faster smoke test)
python run_pipeline.py --tickers RELIANCE.NS,TCS.NS,HDFCBANK.NS,INFY.NS,^NSEI --skip-news

# Fit return models and MERGE gold_predictions
python run_pipeline.py --train

python -m etl.ingest_prices
python -m etl.ingest_bhavcopy
python -m etl.ingest_news
python -m etl.ingest_fundamentals
python -m etl.ingest_mutual_funds
python -m etl.transform_silver
python -m etl.transform_gold
python -m etl.qa
python -m scripts.check_sources   # is every data source reachable? (API keys: SKIP until set)
python -m models.train
```

Bronze tables **MERGE** on natural keys (first prices run is 5y, later runs last 10d).

---

## Run on the CasaOS server (Spark)

On the server the same pipeline runs on a Spark standalone cluster in Docker, and Spark writes every Delta table (`DELTA_ENGINE=spark`). Setup and server steps: [`docs/NEW_PLAN_01_SPARK_ON_CASAOS.md`](docs/NEW_PLAN_01_SPARK_ON_CASAOS.md). Stack: [`deploy/casaos/docker-compose.yml`](deploy/casaos/docker-compose.yml).

```bash
cd deploy/casaos
cp .env.example .env                       # set SERVER_HOST, sizing, JOBRUNNER_PASSWORD, JOBRUNNER_SECRET_KEY
docker compose build
docker compose up -d                       # Spark cluster + the job app
```

Then open **http://&lt;server-ip&gt;:8090**, the black/gold/silver job app ([`docs/NEW_PLAN_03_JOB_RUNNER_UI.md`](docs/NEW_PLAN_03_JOB_RUNNER_UI.md)): run any pipeline step, watch its log live, cancel it, see past runs, edit schedules (default: weekdays 19:00 IST refresh, Saturday 09:00 retrain, Sunday 08:00 maintenance) and check how fresh each Delta table is. One job runs at a time. Command-line runs still work: `docker compose run --rm pipeline python run_pipeline.py`.

| Port | What |
|------|------|
| 8090 | Job app (login with `JOBRUNNER_PASSWORD`) |
| 9040 | Live Spark UI of the job the app is running |
| 9080 | Spark master UI |
| 9081 | Spark worker UI |
| 9180 | Spark History Server (finished runs) |
| 9041 | Live UI of a command-line run (`docker compose run --service-ports pipeline …`) |

Windows dev keeps using `deltalake` (no JVM). Only the server writes the shared warehouse; Windows reads it through a read-only share.

---

## Model

- **Target:** next-session **return** (`adj_close`), not raw close.
- **Baseline:** predict `0` return.
- Metrics on the last 20% time fold: MAE of returns and direction accuracy. `beats_baseline` is true only if both beat naive.
- No fake “confidence %”. UI should show `test_direction_accuracy`.
- Artifacts: `artifacts/models/<ticker>.joblib` (gitignored).

---

## Notebooks

| File | Purpose |
|------|---------|
| `notebooks/00_verify_pyspark_delta.ipynb` | Optional Spark/Delta round-trip via project helpers |
| `notebooks/04_delta_explorer.ipynb` | Read Gold with `deltalake` + itables/Plotly |

```bash
jupyter lab
```

---

## Config

| Env | Default |
|-----|---------|
| `DELTA_WAREHOUSE_PATH` | `./delta_warehouse` |
| `MARKET` | `IN` |
| `TRACKED_TICKERS` | Nifty 50 + `^NSEI` |
| `TRACKED_MF_SCHEMES` | small AMFI list |
