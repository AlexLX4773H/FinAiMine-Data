# FinAiMine-Data — Grok Plan

> Revised plan for **this repo only**. It supersedes `plan.md`, `INDIAN_STOCKS_DELTA_PLAN.md`, and `PYSPARK_JUPYTERLAB_SETUP_PLAN.md` as the implementation source of truth. Those files stay as historical context; do not execute them as-is.

**System context (other repos):** FinAiMine-AI (FastAPI + LangChain) and FinAiMine-UI (React) consume Gold tables from a shared local warehouse. Hosting, Ollama, Groq, and auth live in those repos — not here.

---

## 1. Decision: what v1 is

| Decision | Choice |
|----------|--------|
| Product | Local research warehouse + next-day **return** model for Indian cash equities |
| Universe | Nifty 50 constituents + `^NSEI` + a small MF watchlist (5–10 schemes) |
| US mega-caps | **Not v1.** Add later with `market=US` / `calendar=NYSE` on the same table names |
| Engine | **pandas + `deltalake` (Rust) by default.** PySpark optional, not required for daily bars |
| Write pattern | Incremental MERGE / upsert on natural keys. No full overwrite of bronze |
| ML target | Next-session **return** (and optional direction). Not raw next-day close |
| Notebooks | Explore and verify only. ETL stays in `etl/` and `models/` |
| Spark per HTTP request | **Never.** AI/UI read Gold via `deltalake` → pandas (or DuckDB later) |

Rationale: ~50 symbols × daily bars is small. Spark session cost dominates. Windows Hadoop/winutils is optional if the Rust writer is the default path.

---

## 2. What not to do (from the old plans)

- Do not maintain two path schemes (`bronze/prices` vs `bronze/prices_in`).
- Do not scrape Screener.in as a core source (ToS + breakage). yfinance financials first.
- Do not pull broker WebSocket ticks into this warehouse (Angel/Zerodha/Dhan belong in a trading bot).
- Do not convert daily OHLCV from UTC to IST; session **dates** are already calendar dates. Apply IST only to news timestamps.
- Do not `fillna(0)` on OHLCV — zeros poison SMA/RSI/MACD.
- Do not treat `(1 - MAPE) * 100` as statistical confidence.
- Do not start Spark inside FastAPI request handlers.
- Do not hardcode `g:\LX\...` or a system `Python312` path in docs or `settings.py`. Use `.venv` and `DELTA_WAREHOUSE_PATH`.
- Do not copy `org.apache.spark.sql.delta.catalog.DeltaCatalogExtension`. The class is **`DeltaCatalog`**.

---

## 3. Architecture

```
Sources (free)
  yfinance (.NS / ^NSEI)     → bronze/prices
  nselib bhavcopy            → bronze/bhavcopy
  Moneycontrol / ET RSS      → bronze/news
  yfinance financials        → bronze/fundamentals
  mftool                     → bronze/mutual_funds
        │
        ▼
  Silver (clean, typed, keyed, sentiment)
        │
        ▼
  Gold (technicals, delivery, vs-Nifty, sentiment daily, predictions, summary)
        │
        ├── JupyterLab explorer (read-only)
        └── FinAiMine-AI / UI  (shared DELTA_WAREHOUSE_PATH)
```

Default engine: ingest in pandas → `write_deltalake` MERGE/append.  
Optional: Spark for full-history bhavcopy or future option-chain volumes.

---

## 4. Universe & config

`config/settings.py` (via `.env`):

```
DELTA_WAREHOUSE_PATH=<absolute path, shared with FinAiMine-AI>
MARKET=IN
TRACKED_TICKERS=RELIANCE.NS,TCS.NS,...  # Nifty 50 + ^NSEI
TRACKED_MF_SCHEMES=<scheme codes>
```

Every price/fundamental row carries:

| Column | Meaning |
|--------|---------|
| `ticker` | Yahoo-style (`RELIANCE.NS`, `^NSEI`) |
| `symbol` | NSE symbol without suffix, when known |
| `market` | `IN` |
| `currency` | `INR` |
| `exchange` | `NSE` / `INDEX` |
| `source` | `yfinance` / `nselib` / … |
| `_ingested_at` | UTC timestamp |
| `_run_id` | pipeline run identifier |

Keep `PYSPARK_PYTHON` pointing at the **active venv**, never a hardcoded system interpreter.

---

## 5. Table contract (single naming scheme)

Paths stay as they already are in `TABLE_PATHS`. Do **not** introduce `_in` suffixes.

### 5.1 Bronze (append or MERGE; never lose history)

| Table | Natural key | Notes |
|-------|-------------|--------|
| `bronze/prices` | `(ticker, date, source)` | Raw OHLCV; keep both `close` and `adj_close`. Include dividends/splits if present. `period` default 10y on first run, then incremental. |
| `bronze/bhavcopy` | `(symbol, series, bhav_date)` | Official NSE EOD + `delivery_qty`, `delivery_pct`. |
| `bronze/news` | `(ticker, url)` else `(ticker, headline, published_at)` (one story fetched for several tickers keeps a row per ticker) | RSS first; yfinance news fallback. Store `published_at` UTC + `published_at_ist`. |
| `bronze/fundamentals` | `(ticker, period, source)` | yfinance (income/balance/ratios). FMP optional later. |
| `bronze/mutual_funds` | `(scheme_code, date)` | mftool NAV. |

### 5.2 Silver (rebuild from bronze or MERGE)

| Table | Rules |
|-------|--------|
| `silver/prices` | Types, drop exact dupes, **nulls stay null**, `(ticker, date)` unique. Prefer `adj_close` for returns; keep raw `close`. Map NSE bhavcopy onto Yahoo tickers where possible. |
| `silver/news` | Dedup, IST for display, VADER on `headline + summary`. Labels: Bullish / Bearish / Neutral. Weak ticker linkage is OK in v1; do not pretend entity resolution is solved. |
| `silver/fundamentals` | Numeric casts; profit margin only when `revenue > 0`; no fake zeros for missing PE. |
| `silver/mutual_funds` | NAV change %; drop bad NAVs (`<= 0`). |

### 5.3 Gold (analytics + ML)

| Table | Purpose |
|-------|---------|
| `gold/stock_features` | Per ticker/date: SMA 20/50/200, EMA 12/26, RSI 14, MACD, Bollinger, ATR 14, 52w range, 20d vol, **delivery spike** (when bhavcopy joined), **return vs `^NSEI`**. |
| `gold/sentiment_agg` | Daily `avg_sentiment`, counts by label, news volume. |
| `gold/predictions` | **Append** `(ticker, as_of_date, model_version)`: predicted return, implied close, direction, metrics vs baseline. |
| `gold/portfolio_summary` | Snapshot for dashboard: latest closes, day return, vs-Nifty, sentiment, top movers. Structured columns — not `str(list_of_dicts)`. |

Partition: `ticker` only, and only if it helps local reads. Do not partition tiny tables by `year` + `ticker`.

---

## 6. Ingestion strategy (v1 sources)

| Priority | Source | Role |
|----------|--------|------|
| 1 | yfinance `.NS` / `^NSEI` | History + splits/dividends + basic financials |
| 2 | nselib bhavcopy | Delivery % (India-specific signal) |
| 3 | Moneycontrol / Economic Times RSS | Indian news (NewsAPI is US-centric; skip for IN v1) |
| 4 | mftool | NAV alongside equities |

Out of v1: Finnhub, Alpha Vantage, CoinGecko, SEC EDGAR, Screener scrape, broker APIs, FinBERT (optional later if VADER is too generic).

First backfill: 10 years daily. Incremental: last 5–10 calendar days MERGE.

---

## 7. Transforms

### Silver

- Dedup with last `_ingested_at` winning.
- Indian holidays: do not forward-fill prices across closed days.
- Sentiment: VADER in-process; instantiate the analyzer **once** per run (not per row).

### Gold technicals

Keep current indicator set; add:

- ATR(14)
- Bollinger `%B` and bandwidth
- Distance to 52w high/low: `(close - low) / (high - low)`
- `delivery_pct / rolling_mean(delivery_pct, 20)` when joined
- `excess_return = ticker_return - nifty_return` for that date

Join sentiment on `(ticker, date)` into the feature frame used by the model (left join; missing news = null, not 0, unless you add an explicit `news_present` flag).

---

## 8. Model

**Target:** `r_{t+1} = adj_close_{t+1} / adj_close_t - 1`  
Optional secondary: `sign(r_{t+1})`.

**Features (v1):** lags of return (1,2,3,5), SMA ratios, RSI, MACD hist, BB `%B`, 20d vol, vs-Nifty excess return, delivery spike if present, same-day sentiment if present.

**Training:**

- Time-based split or walk-forward (purged; no shuffle).
- Always report **naive baseline**: predict `0` return (or last close for price). If the model does not beat baseline on **direction accuracy** and MAE of returns, do not ship it to Gold as “alpha”.
- One model per ticker is acceptable for v1; document that it will not generalize to new names.

**Outputs** (`gold/predictions`, append-only):

- `as_of_date`, `ticker`, `predicted_return`, `implied_close`, `direction`
- `baseline_return` (0), `model_version`, `train_end_date`
- `test_mae_return`, `test_direction_accuracy` (from last walk-forward fold)
- Do **not** emit a fake 55–95% “confidence”. If you need a number for UI, use `test_direction_accuracy` and label it as such.

sklearn GradientBoosting is enough for v1. Keep xgboost optional; do not list unused libraries as core.

Persist fitted models under `artifacts/models/` (gitignored) so AI does not retrain on every chat.

---

## 9. Pipeline runner & schedule

`run_pipeline.py` stays the single entry:

1. Bronze incremental ingest (prices, bhavcopy, news, fundamentals, MFs)
2. Silver
3. Gold features + sentiment + summary
4. Train/predict **only if** `--train` or a weekday after-market flag

Add CLI flags: `--skip-news`, `--tickers=...`, `--train`.

Schedule (when you need it, not before): APScheduler or Windows Task Scheduler, **15:45–16:30 IST** weekdays. Until then, remove unused scheduler pressure from the “must implement” list.

Each run logs `_run_id`, row counts in/out, and MERGE stats.

---

## 10. Data quality (minimum)

Fail or warn, do not silently write junk:

- Duplicate natural keys after silver
- `high < low`, `close` outside `[low, high]`
- Negative volume
- Zero-filled OHLCV
- Gap of > 5 trading days for an active ticker (holiday calendar optional later)
- Prediction date not equal to last feature date

No pytest suite is required on day one; a `python -m etl.qa` (or functions called at the end of silver/gold) is enough.

---

## 11. Spark & Jupyter (local Windows)

### Engine policy

1. Try `deltalake` read/write first.
2. Use PySpark only for jobs that actually need windowed SQL at scale.
3. `get_spark()` may stay as a helper; do not make ETL depend on a live JVM.

### If Spark is used

- JDK **17** preferred (Spark 3.5.x). JDK 21 + `--add-opens` is a fallback.
- Catalog: `org.apache.spark.sql.delta.catalog.DeltaCatalog`
- `spark.driver.host` / `bindAddress` = `127.0.0.1`
- winutils optional; if chmod errors appear, stay on Rust writer.
- `spark.pyspark.python` = venv interpreter.

### Notebooks

| Notebook | Job |
|----------|-----|
| `00_verify_pyspark_delta.ipynb` | Keep: env + round-trip write/read via **project helpers** |
| `04_delta_explorer.ipynb` | **Build next:** itables + Plotly + Delta history on Gold |
| `01`–`03` ingest/transform notebooks | **Do not create.** Call `python -m etl...` instead |

Explorer may use `deltalake.DeltaTable` so it works without Java.

**Since NEW_PLAN_04:** *your* notebooks may run as jobs and as pipeline steps from the job app, while the pipeline's own ETL stays in `etl/` (and `models/`).

---

## 12. Contract for FinAiMine-AI / UI

AI tools read:

- `gold/stock_features` — latest N rows per ticker, indicators
- `gold/sentiment_agg` — recent sentiment
- `gold/predictions` — latest `model_version` per ticker
- `gold/portfolio_summary` — dashboard
- `silver/fundamentals` — latest period only

Implementation: `deltalake` + pandas (milliseconds). Shared `.env` absolute `DELTA_WAREHOUSE_PATH`. No Spark in the API process.

---

## 13. Implementation phases (this repo)

Replace the old 7-week full-product timeline.

### Phase A — Align config & contracts (small)

- [ ] Set default tickers to Nifty 50 + `^NSEI`
- [ ] Add `market`, `currency`, `source`, `_run_id` to bronze writers
- [ ] Fix `PYSPARK_PYTHON` to venv / `sys.executable` only
- [ ] Document `DeltaCatalog` (already correct in `spark_config.py`)

### Phase B — Incremental lake

- [ ] MERGE/upsert helpers in `spark_config.py` (Rust `merge` or read-combine-write with key uniqueness)
- [ ] Bronze ingest last-N-days + merge
- [ ] Stop overwrite of bronze; stop zero-fill of prices
- [ ] nselib → `bronze/bhavcopy` + join on silver/gold

### Phase C — Gold feature store

- [ ] ATR, %B, 52w distance, vs-Nifty, delivery spike
- [ ] Join sentiment into the feature frame
- [ ] Portfolio summary as real columns / nested JSON, not `str(dict)`

### Phase D — Honest model

- [ ] Return target + naive baseline + walk-forward metrics
- [ ] Append predictions; save `artifacts/models/`
- [ ] Drop fake confidence

### Phase E — News (India)

- [ ] RSS ingest for IN names
- [ ] Keep yfinance news as fallback
- [ ] VADER once-per-run

### Phase F — Explorer & QA

- [ ] `04_delta_explorer.ipynb`
- [ ] Row-count / key / OHLC sanity checks
- [ ] README: venv, `.env`, `python run_pipeline.py`, Jupyter explorer only

**Done for Data v1** when: Nifty 50 lands in Gold, delivery and vs-Nifty exist, predictions beat (or honestly lose to) baseline, explorer opens tables without Spark, AI can point at the warehouse path.

---

## 14. Later (explicitly out of v1)

- US listings as `market=US` on the same tables
- FinBERT, FMP, Alpha Vantage
- Intraday / F&O / broker streams
- Cloud Delta, Vercel/Render, swapping lake to Postgres
- Cross-sectional model (one model, all tickers)
- LangChain tools (FinAiMine-AI repo)

---

## 15. Mapping from old docs

| Old doc | Use now |
|---------|---------|
| `plan.md` | Product vision for the 3-repo system. Ignore Spark snippet, cloud handwave, US-only defaults, price-level ML. |
| `INDIAN_STOCKS_DELTA_PLAN.md` | Source scoring + delivery % + vs-Nifty ideas. Ignore `_in` paths, notebook-ETL, Screener, broker APIs, IST on daily bars. |
| `PYSPARK_JUPYTERLAB_SETUP_PLAN.md` | Windows JDK / winutils / kernel how-to. Ignore `DeltaCatalogExtension`, hardcoded paths, “100% operational” if writes fell back to CSV. |

When code and this file disagree, **change the code to match this file** unless a comment in the PR explains why.
