# FinAiMine-Data

The data engine behind FinAiMine, a self-hosted research platform for Indian stocks and mutual funds.

It collects end-of-day market data, cleans it, works out indicators and news sentiment, trains a simple return model, and stores everything as Delta Lake tables on your own machine. A web workspace lets you run and schedule the jobs, browse the tables, write SQL, open notebooks and manage who can sign in.

You can run this repository on its own. The other two add to it:

| Repository | What it adds | Default port |
|---|---|---|
| **FinAiMine-Data** (this one) | Data collection, the warehouse, the job workspace and all user accounts | 8090 |
| [FinAiMine-UI](https://github.com/AlexLX4773H/FinAiMine-UI) | The dashboard for charts, screening, news and watchlists | 5173 |
| [FinAiMine-AI](https://github.com/AlexLX4773H/FinAiMine-AI) | A chat assistant that answers from your warehouse, using a local model | 8000 |

All three can share one machine or run on separate machines in the same LAN.

**Contents:** [How the data flows](#how-the-data-flows) · [The workspace](#the-workspace) · [Accounts and sign-up](#accounts-and-sign-up) · [Before you start](#before-you-start) · [Windows](#deploy-on-windows) · [Linux](#deploy-on-linux) · [CasaOS](#deploy-on-casaos) · [First run](#first-run) · [Settings](#settings) · [Publish with Cloudflare Tunnel](#publish-with-cloudflare-tunnel) · [Update](#update) · [Clean reset](#clean-reset)

## How the data flows

```mermaid
flowchart LR
    S["Yahoo Finance<br>NSE Bhavcopy<br>AMFI NAVs<br>News feeds<br>Instrument lists"] --> B["Bronze<br>raw rows"]
    B --> V["Silver<br>cleaned and typed"]
    V --> G["Gold<br>features and predictions"]
    G --> W["Workspace :8090"]
    G --> U["FinAiMine-UI"]
    G --> A["FinAiMine-AI"]
```

| Layer | What it holds |
|---|---|
| **Bronze** | Rows as they arrive: daily prices and corporate actions, NSE trade and delivery figures, news, company fundamentals, fund NAVs, and the NSE, BSE and AMFI lists of every stock, ETF and fund with its ISIN |
| **Silver** | The same data with types fixed, duplicates removed, daily returns added and news scored for sentiment. Also a link to each tracked company's logo |
| **Gold** | Per-stock features such as moving averages, RSI, MACD, volatility and delivery spikes, plus daily sentiment, a portfolio summary and model predictions |
| **Operations** | Requests from users to track more stocks, ETFs or funds |

A new install tracks 62 Indian stocks covering the Nifty 50, Bank Nifty and SENSEX, the three indexes (`^NSEI`, `^NSEBANK`, `^BSESN`) and eight mutual funds, with 10 years of daily price and NAV history (`backfill_years` in `ingestion.json`). You can change that list on the Config page, or approve requests that people send from the dashboard.

Every source in the diagram works without an API key. Keys for NewsAPI and Financial Modeling Prep are optional extras.

### Company logos

`silver.company_logos` holds a link to each tracked company's logo, never the picture. The **Company logos** job tries these confirmed sources in order:

1. The company's logo on Wikidata (matched by ISIN or NSE symbol).
2. The lead image on its confirmed English Wikipedia article, if its file name looks like a logo.
3. A logo file used inside that article, matching the company's name.
4. The icon on the company's official website (from Yahoo Finance), or its fund house's website for ETFs.

Found logos are checked again after 30 days. Stocks without a logo are checked on every run. A stock with no confirmed logo shows its initials in the dashboard.

- To choose a logo yourself, set `logo_url` for that stock in `universe.json` on the Config page.
- To stop the lookups, set `sources.logos.enabled` to `false` in `ingestion.json`.
- Browsers load logos directly from Wikimedia and company websites, so those servers can see a visitor's IP address.
- Logos are trademarks of their companies, and some on Wikipedia are not freely licensed. Check that before you publish the dashboard to other people.

### Stock lists and index maps

**Update stock list** and **US update stock list** run after the instrument lists in the daily pipelines. They replace `operations.stocks` and `us_operations.stocks` with one row per configured stock or ETF, including its enabled flag. Removing a stock from the configuration removes its row on the next run. The stock list backup and restore jobs cover these rows only. Tracking requests stay separate.

The jobs check the [Nifty 50 CSV](https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv), the [Bank Nifty CSV](https://www.niftyindices.com/IndexConstituent/ind_niftybanklist.csv), BSE Indices' SENSEX JSON (`bseindices.com`, cached as BSE scrip codes and mapped on each run through `bronze.instruments` to `.NS` by ISIN or `.BO` otherwise), and [Wikipedia's S&P 500 list](https://en.wikipedia.org/wiki/List_of_S%26P_500_companies) when a country's saved list is missing or over seven days old. A failed check keeps the last good list. Unmapped BSE codes are logged and skipped while the rest of the index stays. The log names members missing from the enabled stocks. On an existing installation, add `^NSEBANK` and `^BSESN` under indices and enable `AUBANK.NS`, `CANBK.NS`, `IDFCFIRSTB.NS`, `PNB.NS`, `UNIONBANK.NS` and `YESBANK.NS` (plus `BSE.NS`, `ETERNAL.NS`, `INDIGO.NS`, `JIOFIN.NS` and `MAXHEALTH.NS`) in the Indian universe through the Config API if missing. New defaults do not overwrite existing lists.

The market overview returns each stock's `indexes` as `maps` (for example `["nifty50", "niftybank", "sensex"]` or `["sp500"]`, `[]` for no match, `null` when membership is unknown) and an `indexes` array in registry order containing each country index whose ticker has rows in the warehouse (`nifty` stays unchanged and `^NSEI` remains the benchmark). Search returns matching indexes for the country before stocks and funds. To add an index from an existing source, add one entry (including its price ticker) to `config/indexes.py` and run the stock list job.

### Piotroski F-score and Magic Formula

**Annual statements** (`ingest_annual_statements` / `us_ingest_annual_statements`) follows `sources.fundamentals.enabled` and stores only the annual lines needed for scoring in `bronze.annual_statements` / `us_bronze.annual_statements` (in each period's reported currency, preferring Yahoo's per-period statement currency code over `financialCurrency`). A stock is asked again after 7 days, when never asked, or after a share split; empty or failed answers never overwrite stored figures. **Build stock scores** (`build_stock_scores` / `us_build_stock_scores`) runs after `transform_gold` as an optional step and rebuilds `gold.piotroski_scores` and `gold.magic_formula_ranks` (and their `us_gold.*` twins) in full. `GET /api/stocks` includes `f_score`, `magic_rank` and `magic_ranked`, and `GET /api/stocks/{symbol}/scores` returns the yearly Piotroski checks and monthly Magic Formula ranks (returning `[]` and `reason: "no_data"` if the tables are missing). Magic Formula ranks today's tracked stocks only, so companies that left the list are missing from past ranking days.

### Finding ISINs

`bronze.instruments` holds the ISIN of every listed NSE/BSE stock, ETF and AMFI mutual fund. `bronze.bhavcopy` does not store ISINs.

Join a tracked NSE stock or ETF to its ISIN through `symbol` and the `nse_*` sources:

```sql
SELECT p.ticker, p.date, p.close, i.isin, i.name
FROM silver.prices p
JOIN bronze.instruments i
  ON i.source LIKE 'nse_%' AND i.symbol = p.symbol
WHERE p.ticker = 'RELIANCE.NS'
ORDER BY p.date DESC
LIMIT 10
```

Join a mutual fund to its ISIN through the AMFI scheme code:

```sql
SELECT f.scheme_code, f.date, f.nav, i.isin, i.isin_alt, i.name
FROM silver.mutual_funds f
JOIN bronze.instruments i
  ON i.source = 'amfi' AND i.code = f.scheme_code
ORDER BY f.date DESC
LIMIT 10
```

### Portfolios

People can upload their holdings in the dashboard. The file is read in their browser and never reaches this service. It receives names and codes, matches them against `bronze.instruments`, and saves the names, holdings and counts encrypted in `jobrunner.db` (AES-256-GCM). It uses `JOBRUNNER_PORTFOLIO_KEY`, or `JOBRUNNER_SECRET_KEY` when that is empty. Only the `finaimine-jobs` web process holds that key; notebooks and jobs do not. Portfolios aren't in the warehouse, the SQL editor or the Wiki, and no page here shows them. Portfolio names reject PANs, e-mail addresses, long digit runs and labelled account identifiers (such as `Client ID: AB1234`, `Demat IN12345678`, `DP ID`, `BO ID`, `UCC`, `Folio`, `Account No` or `A/C`). Deleted accounts are detached from both portfolios and tracking requests, so a recreated account with the same name starts empty. If the key check fails, a row is damaged or migration cleanup is still pending, portfolio routes return 503 and write or delete nothing until fixed. A Contributor can still change the state files (for example, an account's password hash), so the role is for trusted people only.

Holdings that aren't tracked arrive on **Tracking requests** like any other request, so you still decide what gets collected.

Portfolio valuation calculates **Invested** and profit or loss from holdings that have both a current price and a known cost. Unpriced holdings are excluded, and when **All portfolios** merges the same instrument across portfolios, the combined cost is treated as unknown if any contributing cost is unknown. Zero cost stays zero (showing rupee profit without a percentage). These cost figures cover currently held positions, not historical cash flows.

Some choices worth knowing:

- **Adjusted closes are corrected after a dividend.** Yahoo lowers all earlier adjusted closes after a dividend, while a daily run fetches only the last days. After storing an Indian run's prices, the job compares each stock's adjusted closes with its dividends. Where they no longer agree, it asks for that stock's history again and corrects `adj_close` only. If the answer doesn't agree either, nothing changes and the next run tries again. Splits are repaired in Silver.
- **Prices are end of day, plus optional 5-minute intraday bars.** Daily prices feed Silver, Gold and the models, and today's daily price is stored only after 15:45 IST. `bronze.prices_intraday` stores 5-minute bars (up to ~40 MB/year for 74 symbols, partitioned by IST `session_date`, kept up to `sources.intraday.retention_days`, default 365 days; Yahoo only serves the last 60 trading days, about 3 months, so the history grows to a year over time). A finished session (ingested after 15:45 IST) is loaded once and not fetched again, except once when its first answer was cut short (a same-evening answer whose last bar starts before 15:00 IST), and after a share split (that evening and once more the next day). If a batch of two or more tickers is empty, the job checks `^NSEI` over the same dates and continues without waiting if the index has bars. A recent session that is missing for one stock is asked for again on the next few runs. When the market is closed, opening a chart fetches only sessions the table lacks. While a viewer watches a 1, 2 or 5-session chart during market hours (Mon–Fri 09:15–15:30 IST), the web API refreshes that stock about once a minute and flushes finished bars into Delta every 5 minutes (even when nobody asks again). Yahoo Finance is an unofficial source and bars may be delayed.
- **Missing data stays missing.** Gaps are never filled with zeros, and a data quality job flags zero-filled values.
- **Fundamentals are stored in INR.** When Yahoo Finance or FMP reports a company's accounts in another currency (such as USD for INFY and HCLTECH), revenue and net income (and FMP EPS) are converted to rupees using the 12-month average daily exchange rate from Yahoo Finance, or left empty if the currency or rate is missing.
- **Multi-horizon predictions are tracked and scored honestly.** Registered models predict forward returns across 1D, 2D, 1W, 2W, 1M, 3M, 6M and 1Y (6M and 1Y are experimental). Three active models run in `models/registry.py`:
  1. **Market-wide (`pooled-gb` v3.0, default):** pools all stocks with market-wide measures, removes the training median return and centres in-training predictions so it can say UP or DOWN. Because it uses measures shared by the whole market, it can give nearly every stock the same direction on one day.
  2. **Stock-specific (`stock-gb` v1.0):** fits one small `HistGradientBoostingRegressor` per stock (needs at least 250 labelled rows), adding quarterly promoter, DII and FII shareholding (joined strictly before session date, first published revision) for 3M–1Y.
  3. **Sector peers (`sector-gb` v1.0):** fits one model per sector group (sector with >= 4 tracked stocks, else macro >= 3, else Other; ETFs/unknown share Funds) using own, leave-one-out peer and market features, with no shareholding. Today's sector classification is applied across history.
  - **Walk-forward evaluation (73 instruments; "always up" = saying up every time):**

    | Period | Market-wide right % | Stock-specific right % | Sector peers right % | Always up % |
    |---|---:|---:|---:|---:|
    | 1D | 51.2 | 50.0 | 50.1 | 50.4 |
    | 2D | 49.4 | 49.9 | 49.6 | 51.1 |
    | 1W | 49.2 | 49.7 | 49.4 | 52.7 |
    | 2W | 49.6 | 50.1 | 49.6 | 53.6 |
    | 1M | 48.5 | 50.1 | 50.0 | 55.3 |
    | 3M | 48.4 | 52.7 | 48.4 | 59.0 |
    | 6M | 45.2 | 56.8 | 46.5 | 65.5 |
    | 1Y | 45.1 | 61.0 | 50.0 | 72.2 |

    Only market-wide 1D beat "always up", and by under one point; the stock-specific and sector models tell stocks apart (mixed up and down on the same day) and shareholding helped the stock-specific model for 3M–1Y. The two narrower models scale each guess toward zero by how many separate periods of history stand behind it (about ten for one year), so long-period sizes stay realistic; the direction never changes. Long periods overlap so they rest on few independent cases. The leaderboard's live scores come from real saved guesses and `gold.prediction_outcomes`; its backtest figures come from `gold.prediction_backtests`.
  - **Train models and predict pipeline:** Job `pipeline_models` (`python run_pipeline.py --models-only`) runs `score_predictions`, `train_models`, and `qa_checks` using stored data only (no downloads), exits non-zero if scoring fails, Gold is unusable, any model that should have run fails, or no model produces any guess (models with zero guesses are skipped with a reason), and skips `sector-gb` cleanly if `silver.company_profile` is absent. Missing `silver.shareholding` runs `stock-gb` with those columns NaN; neither breaks `pooled-gb`.
  - **What is stored:** `gold.prediction_guesses` keeps every guess from every run (append-only). `gold.prediction_outcomes` records each matured guess once against current Gold `adj_close` prices (insert-only). Late guesses (issued at or after 09:15 IST of the next session), repeat runs for the same slot, missing prices after 10 sessions, and single-day price breaks beyond -35%/+50% are marked `not_counted` with a reason while still keeping realized return when known. `gold.prediction_backtests` stores purged expanding walk-forward summaries from the middle of history. `gold.predictions` remains the default model's 1D projection for legacy readers.
  - **Retired model:** Existing `gold.predictions` rows are imported once as `per-stock-gb` (horizon 1D) and kept visible on the leaderboard without retraining.
  - **Adding a model:** Subclass `models.base.Forecaster` (`id`, `label`, `version`, `description`, `fit(train_frame, horizon_sessions)`, `predict(frame)`) and add one entry to `FORECASTERS` in `models/registry.py`. Training runs every registered model; a failure in one model is logged and does not stop the others.
  - **Honest limits:** No probabilities or confidence percentages are invented. Stocks with short histories (< 80 sessions), without a finite `adj_close`, or without a price for the newest session, do not receive new guesses, and past tests leave out rows with short histories too. Direction accuracy measures how often the sign was right; it does not establish that the model can pick which stocks will perform best. Walk-forward backtests purge training rows whose label window reaches into each test fold, and past performance does not guarantee future results.
- **NSE filings and Funds Calculator:** `ingest_nse_filings` fetches shareholding patterns, quarterly/annual results and company profiles (macro, sector, industry, issued shares, face value) into additive Bronze/Silver tables created on first write without running `create_*_tables`. Failures never stop the full pipeline. The Funds Calculator uses `silver.mutual_funds`, then `silver.fund_nav_cache`, then `mfapi.in` on demand (never enlarging tracked funds), supports Past performance (0.005% stamp duty from 1 Jul 2020, XIRR for SIP, CAGR for lump sum) and Expected return modes.

### US stocks

FinAiMine-Data also supports S&P 500 stocks in completely separate databases (`us_bronze`, `us_silver`, `us_gold`, `us_operations`, `us_backup`), config files (`config_store/us/`), run state, jobs (`us_*`), pipelines and schedules. No table, setting or run state is shared with India; accounts, the rule that one job runs at a time, and the pace of requests to Yahoo are.

- **Who can see it:** only **Reader+**, **Writer**, **Contributor** and **Admin** accounts. Viewers and Readers see only India. That rule is fixed in code with no setting to change it.
- **What is collected and from where (all free, no paid API key):**
  - Daily prices, splits, dividends and 5-minute intraday bars from Yahoo Finance (`yfinance`; session 09:30–16:00 `America/New_York`, final after 16:15 `America/New_York`).
  - Fundamentals, company profiles and dated ownership snapshots (insiders % and institutions %) from Yahoo Finance.
  - Quarterly and yearly financial results (10-K and 10-Q) from SEC EDGAR (`data.sec.gov` and `www.sec.gov`, paced at up to 5 requests/s).
  - Listed US equities and ETFs from Nasdaq Trader symbol files (`nasdaqlisted.txt`, `otherlisted.txt`).
  - US news from Yahoo Finance, CNBC and MarketWatch RSS feeds, Google News US search (can be switched off), and yfinance news.
  - Daily `USD/INR` exchange rates (`USDINR=X` from Yahoo Finance) in `us_bronze.fx_rates` / `us_silver.fx_rates` for cross-country conversion.
  - Company logo links from Wikidata (matched by SEC CIK), English Wikipedia and official company websites.
- **Starting list:** 503 S&P 500 share classes plus `^GSPC`, checked in at `config/defaults/us/universe.json`. Add or remove stocks on **Config** (`United States` tab) or via **Tracking requests**.
- **First load:** run the **US backfill (configured years)** pipeline (`us_backfill`, which takes hours for 503 stocks and 10 years of history), then **US train models and predict** (`us_pipeline_models`). Start it after India's evening run has finished: only one run goes at a time for both countries, so a daily refresh that comes due meanwhile waits in the queue.
- **Schedules:** three US schedules are added once, **switched off**; turn them on yourself on the Schedules page after the first load: **US daily refresh** (`06:00` Tue–Sat IST), **US daily retrain** (`06:30` Tue–Sat IST) and **US weekly maintenance** (`08:30` Sun IST).
- **`SEC_CONTACT_EMAIL`:** optional setting in `.env`, sent only to `sec.gov` hosts in the `User-Agent` header and never logged. While it is empty, the 503 starting stocks (which already include CIKs) still download SEC results; newly added stocks without a `cik` in `us/universe.json` are skipped.

This is a research tool, not financial advice.

## The workspace

| Page | What it is for |
|---|---|
| **Jobs, Runs, Schedules** | Run ingestion, transforms, training, backups and maintenance by hand or on a timetable, with live logs. A scheduled run missed while the computer was off or asleep starts by itself a few minutes after it is back: once per schedule, oldest first. So does a scheduled run that a restart cut off (not one that recreates tables, and not after three restarts in a row). Scheduled runs wait until the internet and Spark are there (the Schedules page says which ones wait, and for what), and a job that Spark gives no worker for 5 minutes is stopped. A run also fails when 10 or more stocks were asked for and no prices, news or fundamentals came back. List pages (Users, Schedules, Jobs, Pipelines, Tracking requests, Tables, Notebooks, Notebook files, and Config > run state — not Warehouse files or SQL editor) share a right-aligned search bar that filters from 2 characters, hides non-matching cards/groups, opens matching folders (restoring them when cleared), and clears with Escape or ×. On Runs, search by job, run id, trigger or person (updates automatically after you stop typing, from 2 characters or when cleared), and click **Refresh** beside the filters to update both the list and the running status beside the title |
| **Pipelines** | Chain jobs and notebooks into one run. Click a pipeline to see the jobs it runs, in order. Opening a pipeline run (built-in or your own) starts on its jobs table showing each job's status and duration; click a started job to view or follow its own log |
| **Tables, SQL editor** | Browse table schemas, previews, history and CREATE statements (each button toggles open and closed), see how much disk space each table and each layer takes, run read-only SQL, and clear query history (all for the admin, own queries for others) |
| **Notebooks** | JupyterLab with Spark ready to use |
| **Config** | Choose what to collect and how far back, with version history |
| **Tracking requests** | Enable, hold or reject instruments people have asked for |
| **Wiki** | Where each table comes from, which jobs read or write it, and plain-language guides to the prediction models |
| **Assistant** | Ask questions about the Wiki (needs FinAiMine-AI) |
| **Users** | Create accounts and set roles |

Each role includes everything the one before it can do:

| Role | Can do |
|---|---|
| **Viewer** | Use the dashboard, save preferences and watchlists, search and request tracking, and use the dashboard assistant (no workspace, JupyterLab or API tokens; predictions off by default) |
| **Reader** | View every page except Users, run read-only SQL and see predictions, for Indian stocks only: tables, jobs, runs, notebooks and wiki entries about US stocks stay hidden |
| **Reader+** | Same permissions as Reader, with US data and predictions as well as India |
| **Writer** | Run and cancel jobs, pipelines and notebooks |
| **Contributor** | Edit config, schedules, pipelines and notebooks, open JupyterLab and review tracking requests (trusted role — can read and change container state files such as `jobrunner.db` and `accounts_delta`, for example an account's password hash, though it lacks the portfolio key) |
| **Admin** | Manage users, access requests and API tokens |

## Accounts and sign-up

The Data wiki page "User roles: who can see and do what" compares all roles in detail.

### Account types

- **Admin** comes only from `JOBRUNNER_USERNAME` / `JOBRUNNER_PASSWORD` in `deploy/casaos/.env` and is never stored in SQLite or the Delta mirror.
- **Database accounts** (`viewer`, `reader`, `reader_plus`, `writer`, `contributor`) are stored in SQLite (`state_dir/jobrunner.db`) and managed on the **Users** page. Every **Viewer** (whether created by the admin or self-registered) keeps the dashboard assistant; predictions follow `JOBRUNNER_VIEWER_PREDICTIONS`.
- Passwords use Argon2id (`m=65536 KiB`, `t=3`, `p=1`). Existing scrypt hashes keep working and upgrade automatically on the next successful login.
- **Contributor** is a trusted role: notebooks and jobs can read and change `/data/state`, including `jobrunner.db` (for example, an account's password hash) and `accounts_delta`. Portfolios are encrypted with a key only `finaimine-jobs` holds, so Contributors can't read them directly, though they can still tamper with state files. Grant Contributor only to people you trust as admin.

### Self sign-up

Public self-registration is **off by default**. To turn it on:

1. Set `JOBRUNNER_SIGNUP_ENABLED=true` in `deploy/casaos/.env` (only `true` or `false` are accepted).
2. Optionally adjust `JOBRUNNER_SIGNUP_DAILY_LIMIT` (default `20` successful creations per UTC day, allowed range `1`–`1000`). Deleting an account does not refund the counter.
3. Restart `finaimine-jobs` (`docker compose -f deploy/casaos/docker-compose.yml up -d`).

Self-registered accounts always start as **Viewer**. Sign-up lives on `/ui/signup` (never served on a public Data host) and is limited to 10 POST attempts per hour per client IP. Deleted usernames are reserved against public re-use (the admin can still re-create them, which lifts the reservation). Migration v7 automatically reserves historical usernames from `runs.started_by` and `query_history.username`, and startup reserves orphan rows from `user_state.db`. To reserve extra names (such as old AI chat usernames) before turning sign-up on:

```bash
docker compose -f deploy/casaos/docker-compose.yml exec -u app finaimine-jobs \
  python -m jobrunner.reserve_names old_alice old_bob
```

### Access requests

Signed-in users can request a higher role from the dashboard profile page (`/profile`):

- Email is required before submitting a request and is **unverified** (no verification email or password recovery is sent).
- Viewers and Readers can request Reader+. Reader+ accounts can request Writer or Contributor.
- Only one pending request is allowed per user, and users must withdraw a pending request before changing their email.
- On **Users**, the admin sees pending requests (plus a 30-second pending count badge) and approves the exact requested role or rejects it. Verify the person's identity independently before approving higher access, especially Contributor.
- Changing a user's role manually or disabling the account cancels any pending request.

### Where accounts are stored

- **Authority:** `state_dir/jobrunner.db` (SQLite, schema v13) holds accounts (including permanent `account_id`, excluded from the Delta mirror), `session_epoch`, `last_login_at`, `signup_daily_counts`, `reserved_usernames`, `access_requests`, encrypted portfolios and their metadata (`portfolio_meta`), runs, schedules, pipelines, tokens and query history.
- **Delta mirror:** `state_dir/accounts_delta` is a separate operational Delta table maintained off the event loop by `finaimine-jobs`. It stores `username`, `email`, `role`, `password_hash` (Argon2id/scrypt hash string, never a plaintext password), `disabled`, `created_via`, `created_at`, and `updated_at` — **not** `session_epoch`, `last_login_at`, or access requests. Change Data Feed is never enabled on it. It is outside the warehouse, `TABLE_PATHS`, Spark catalog, Tables, Storage, wiki and AI mounts.
- A plain login updates only `last_login_at` in SQLite and causes no Delta commit unless it upgrades a legacy scrypt hash.
- **Not a backup substitute:** `accounts_delta` is a mirror only, with no restore command. Always back up `jobrunner.db` (and `user_state.db`, AI state, warehouse and config) consistently. Vacuum runs daily with a 168-hour minimum retention, so old Parquet files and backups can retain removed usernames past vacuum.
- If `jobrunner.db` is missing while `state_dir/accounts_delta` exists, startup stops rather than initializing an empty database. Restore `jobrunner.db` from backup or deliberately archive `accounts_delta` before reinitializing.

## Before you start

You need Git and Docker with Compose v2 (`docker compose version` should print a version). The first build downloads Java, Spark and the Python packages, so it needs an internet connection and some patience.

The stack runs five containers from one image: a Spark master, a Spark worker, the Spark history server, the workspace and JupyterLab. The ready-made sizes were written for a 12 GB server and a 32 GB laptop. For anything else, use `FINAIMINE_PROFILE=auto`.

> [!WARNING]
> These services use plain HTTP and are meant for a home or office network. Don't forward their ports to the internet.

If you want the whole platform, deploy in this order: Data, then AI, then UI.

## Deploy on Windows

Use Docker Desktop with Linux containers. Under **Settings → Resources**, give it enough memory first. Its default can be too small for Spark. If you don't see memory sliders there, set the limit in `.wslconfig` instead.

Run these in PowerShell:

```powershell
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git
cd FinAiMine-Data

# Folders you can open in Explorer
New-Item -ItemType Directory -Force -Path C:\FinAiMine\delta_warehouse,C:\FinAiMine\config,C:\FinAiMine\notebooks

# Create the settings file once, with a random signing key
if (!(Test-Path deploy/casaos/.env)) {
    $bytes = New-Object byte[] 48
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $key = [Convert]::ToBase64String($bytes)
    $template = Get-Content deploy/casaos/.env.windows.example -Raw -Encoding UTF8
    $settings = $template.Replace('JOBRUNNER_SECRET_KEY=', "JOBRUNNER_SECRET_KEY=$key").
        Replace('FINAIMINE_PROFILE=laptop-32g', 'FINAIMINE_PROFILE=auto').
        Replace('JOBRUNNER_RETURN_ORIGINS=', 'JOBRUNNER_RETURN_ORIGINS=http://localhost:5173')
    [IO.File]::WriteAllText((Join-Path $PWD 'deploy/casaos/.env'), $settings)
}

# Set JOBRUNNER_PASSWORD (12 or more characters), then save and close Notepad.
# To open it from other devices, also set SERVER_HOST to this PC's LAN IP
# and add that address to JOBRUNNER_RETURN_ORIGINS, such as ,http://192.168.1.50:5173
Start-Process notepad.exe -ArgumentList deploy/casaos/.env -Wait
```

Build and start:

```powershell
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
docker compose -f deploy/casaos/docker-compose.yml ps
Start-Process http://localhost:8090
```

Leave `FINAIMINE_STATE_DIR` empty on Windows. Job history uses SQLite and file locks, which are unreliable on Windows folder mounts, so it lives in a Docker volume.

## Deploy on Linux

Run these as your normal user. If that user isn't in the `docker` group, put `sudo` in front of each `docker` command.

```bash
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git
cd FinAiMine-Data

# Pick where the data lives. The containers run as your user, so your user must own it.
BASE=/srv/finaimine
SERVER_IP=192.168.1.50   # this machine's LAN IP
sudo install -d -o "$(id -u)" -g "$(id -g)" "$BASE" "$BASE"/{delta_warehouse,config,notebooks,state}

# Create the settings file once, with a random signing key
if [ ! -f deploy/casaos/.env ]; then
  sed -e "s|/DATA/FinAiMine|$BASE|" \
      -e "s|/DATA/AppData/finaimine|$BASE/state|" \
      -e "s|^APP_UID=.*|APP_UID=$(id -u)|" \
      -e "s|^APP_GID=.*|APP_GID=$(id -g)|" \
      -e "s|^FINAIMINE_PROFILE=.*|FINAIMINE_PROFILE=auto|" \
      -e "s|^SERVER_HOST=.*|SERVER_HOST=$SERVER_IP|" \
      -e "s|^JOBRUNNER_RETURN_ORIGINS=.*|JOBRUNNER_RETURN_ORIGINS=http://localhost:5173,http://$SERVER_IP:5173|" \
      -e "s|^JOBRUNNER_SECRET_KEY=.*|JOBRUNNER_SECRET_KEY=$(openssl rand -hex 32)|" \
      deploy/casaos/.env.example > deploy/casaos/.env
  chmod 600 deploy/casaos/.env
fi

# Set JOBRUNNER_PASSWORD (12 or more characters)
nano deploy/casaos/.env
```

Build and start:

```bash
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
docker compose -f deploy/casaos/docker-compose.yml ps
curl -fsS http://localhost:8090/api/health
```

Then open `http://<server-ip>:8090`.

## Deploy on CasaOS

CasaOS can't build images, so both options start over SSH. Choose one. They use the same ports and project name and can't run side by side.

Replace `192.168.1.50` with your server's address in everything below. If `docker` reports a permission error, put `sudo` in front of it.

### Prepare the server (both options)

```bash
sudo install -d -o 1000 -g 1000 /DATA/FinAiMine/{delta_warehouse,config,notebooks} /DATA/AppData/finaimine
sudo install -d -o "$(id -u)" -g "$(id -g)" /DATA/FinAiMine/src
cd /DATA/FinAiMine/src
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git
cd FinAiMine-Data
```

### Option A: Docker Compose over SSH (recommended)

This is the easier one to update later.

```bash
if [ ! -f deploy/casaos/.env ]; then
  sed -e "s|^SERVER_HOST=.*|SERVER_HOST=192.168.1.50|" \
      -e "s|^JOBRUNNER_RETURN_ORIGINS=.*|JOBRUNNER_RETURN_ORIGINS=http://192.168.1.50:5173|" \
      -e "s|^JOBRUNNER_SECRET_KEY=.*|JOBRUNNER_SECRET_KEY=$(openssl rand -hex 32)|" \
      deploy/casaos/.env.example > deploy/casaos/.env
  chmod 600 deploy/casaos/.env
fi

# Set JOBRUNNER_PASSWORD (12 or more characters).
# Keep FINAIMINE_PROFILE=server-12g for a 4-core, 12 GB server. Use auto for anything else.
nano deploy/casaos/.env

docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
```

Open `http://192.168.1.50:8090`.

### Option B: Install from the CasaOS web UI

This makes FinAiMine a regular app on the CasaOS dashboard.

1. Build the image and generate a signing key:

   ```bash
   docker build -f docker/Dockerfile -t finaimine-data .
   openssl rand -hex 32
   ```

2. Open [`deploy/casaos/casaos-app.yml`](deploy/casaos/casaos-app.yml) and copy its contents into a text editor. In your copy:
   - replace every `192.168.1.50` with your server's IP
   - under `finaimine-jobs`, set `JOBRUNNER_PASSWORD` and `JOBRUNNER_SECRET_KEY`
   - if you will run the dashboard, set `JOBRUNNER_RETURN_ORIGINS` to its address, such as `http://192.168.1.50:5173`
   - if your server isn't close to 4 cores and 12 GB, set every `FINAIMINE_PROFILE` to `auto` and blank the `SPARK_*_MEMORY`, `SPARK_WORKER_CORES`, `SPARK_SHUFFLE_PARTITIONS` and `INTERACTIVE_SPARK_*` values
3. In CasaOS, choose **+ → Install a customized app → Import**, paste your copy and install it.

Keep the edited copy private. It contains your password.

## First run

1. Sign in at port 8090 with `JOBRUNNER_USERNAME` (default `admin`) and your password.
2. On **Jobs**, run **Check data sources** to confirm the machine can reach every source.
3. Run **Full pipeline (incremental)**. The first run fills an empty warehouse, so it takes longer than later ones.
4. Run **Train models + predictions** if you want model estimates. The regular pipeline doesn't train.
5. On **Schedules**, add a run for weekday evenings, after NSE publishes its end-of-day files.
6. On **Users**, create an account for each person. The dashboard uses these accounts too.

Other addresses, all on the same host:

| Port | Service |
|---|---|
| 8090 | Workspace |
| 8888 | JupyterLab (contributors and admins) |
| 9080 / 9081 | Spark master / worker |
| 9180 | Spark history |
| 9040 | Spark UI of the running job |

## Settings

Settings live in `deploy/casaos/.env`. After a change, run the start command again. Compose recreates only what it needs to.

| Setting | Meaning |
|---|---|
| `JOBRUNNER_USERNAME`, `JOBRUNNER_PASSWORD` | The first admin account. The password needs at least 12 characters |
| `JOBRUNNER_SECRET_KEY` | At least 32 random characters. Signs login cookies and, while `JOBRUNNER_PORTFOLIO_KEY` is empty, encrypts saved portfolios. Keep a copy, and see [Secret keys](#secret-keys) before you change it or move to another machine |
| `JOBRUNNER_PORTFOLIO_KEY` | Optional key (32+ characters) that encrypts uploaded portfolios. Leave empty to use `JOBRUNNER_SECRET_KEY` |
| `SERVER_HOST` | The address other machines use for this server |
| `JOBRUNNER_RETURN_ORIGINS` | Every address people use to open the dashboard, separated by commas. Sign-in only returns to addresses listed here |
| `JOBRUNNER_VIEWER_PREDICTIONS` | Whether Viewer accounts may see model predictions in the dashboard (`false` by default) |
| `JOBRUNNER_CLIENT_IP_HEADER` | Optional header carrying the real client IP for login rate limiting (for example `CF-Connecting-IP`). Empty by default, which uses the peer address |
| `JOBRUNNER_SIGNUP_ENABLED` | Enable public Viewer self-registration on `/ui/signup` (`false` by default; `true` or `false` only) |
| `JOBRUNNER_SIGNUP_DAILY_LIMIT` | Maximum successful self-registrations per UTC date (`20` by default; integer `1`–`1000`) |
| `JOBRUNNER_DASHBOARD_HOSTS` | Comma-separated public dashboard hostnames (for example `dashboard.example.com`). Empty keeps LAN-only routing. Each entry must appear as `https://<host>` in `JOBRUNNER_RETURN_ORIGINS` |
| `JOBRUNNER_DATA_HOSTS` | Comma-separated public workspace hostnames (for example `data.example.com`). Empty keeps LAN-only routing |
| `JOBRUNNER_INTERNAL_HOSTS` | Extra internal hostnames accepted in strict mode (empty by default). Loopback, private/link-local IPs, single-label names, and `.local`/`.lan`/`.home.arpa`/`.internal` are already internal |
| `JOBRUNNER_DATA_URL` | Optional canonical HTTPS origin of a listed Data DNS host (for example `https://data.example.com`). Controls workspace links on the public dashboard for Contributors and Admins |
| `FORWARDED_ALLOW_IPS` | IP/CIDR of a trusted reverse proxy allowed to set `X-Forwarded-For` (default `127.0.0.1`). Not needed for tunnel HTTPS detection on listed public hosts, which read a single raw `X-Forwarded-Proto: https` header directly |
| `ASSISTANT_API_URL` | Where FinAiMine-AI runs |
| `DELIVERY_SPIKE_RATIO` | A stock's delivery % counts as a spike at this multiple of its 20-session average (`1.5` by default). Use the same value in FinAiMine-AI |
| `FINAIMINE_WAREHOUSE_DIR` | Delta tables on the host |
| `FINAIMINE_CONFIG_DIR` | Config files and load history. Give FinAiMine-AI the same folder when it runs on this host |
| `FINAIMINE_NOTEBOOKS_DIR` | Your notebooks |
| `FINAIMINE_STATE_DIR` | Accounts, job history and logs. Leave empty to use a Docker volume |
| `JOBRUNNER_WAREHOUSE_FILES_URL`, `JOBRUNNER_NOTEBOOKS_FILES_URL` | Optional links to your own file manager, shown on the file pages |
| `NEWSAPI_KEY`, `FMP_KEY` | Optional extra news and fundamentals (India only) |
| `SEC_CONTACT_EMAIL` | Optional contact email sent only to `sec.gov` hosts for SEC EDGAR requests; never logged. Empty works for the 503 starting US stocks |

> [!WARNING]
> Only set `JOBRUNNER_CLIENT_IP_HEADER` when a proxy in front of FinAiMine-Data (such as Cloudflare Tunnel) always overwrites that header on every request. Otherwise clients can send a fake header to bypass login rate limiting.

### Secret keys

Only FinAiMine-Data uses `JOBRUNNER_SECRET_KEY` and `JOBRUNNER_PORTFOLIO_KEY`. FinAiMine-AI and FinAiMine-UI never need them. They don't protect passwords, so changing them doesn't affect anyone's password.

| Situation | Which key to use |
|---|---|
| Separate installs, each with its own database | A different key on each, so one leaked key doesn't affect the others |
| Moving or restoring `jobrunner.db` to another machine | The same keys. Copy both lines from the old `.env` |

**Back up the keys.** They are only in `deploy/casaos/.env` (or your private CasaOS copy), which Git ignores. Keep a copy in a password manager, apart from your database backups. Without the right key, saved portfolios can't be recovered.

**To change `JOBRUNNER_SECRET_KEY`:**

1. If `JOBRUNNER_PORTFOLIO_KEY` is empty, set it to the current `JOBRUNNER_SECRET_KEY`. If it already has a value, leave it alone.
2. Put the new value in `JOBRUNNER_SECRET_KEY`. To make one, run `python -c "import secrets; print(secrets.token_urlsafe(48))"`.
3. Run the start command again. Everyone has to sign in again, and portfolios still open.

If you skip step 1, portfolios stay unavailable until you put the old key back. Nothing is deleted.

### Running on separate machines

Give each machine a static IP. This example uses `192.168.1.10` for Data, `.20` for AI and `.30` for the UI. In this repository's `.env`:

```ini
SERVER_HOST=192.168.1.10
JOBRUNNER_RETURN_ORIGINS=http://192.168.1.30:5173
ASSISTANT_API_URL=http://192.168.1.20:8000
```

Open port 8090 in this machine's firewall. Open 8888 too if people will use JupyterLab from other machines. If the UI's proxy address should be trusted for real client IPs, set `FORWARDED_ALLOW_IPS` to it.

### Resources and sizing

`FINAIMINE_PROFILE` decides how much CPU and memory Spark gets:

| Profile | Made for |
|---|---|
| `auto` | Any machine. Measures it each time the containers start |
| `server-12g` | A 4-core server with 12 GB |
| `laptop-32g` | A 32 GB laptop with Docker Desktop set to 20 GB and 12 CPUs |

With `auto`, FinAiMine uses about 75% of the CPUs, and 60% of the memory on Linux or 85% of what Docker Desktop has. Set `FINAIMINE_CPUS` and `FINAIMINE_MEMORY` to choose the limits yourself. Any `SPARK_*` size you set takes priority over the profile.

To see the sizes in use:

```bash
docker exec -u app $(docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs) python -m config.resources
```

Always keep `-u app` when running something inside `finaimine-jobs`. Without it, the command creates files as root that the app can't change later.

## Publish with Cloudflare Tunnel

When exposing FinAiMine over the internet with Cloudflare Tunnel, publish **two separate HTTPS hostnames** with **separate Cloudflare Access policies** and keep everything else LAN-only:

| Public hostname | Tunnel origin | Access policy | What it serves |
|---|---|---|---|
| `https://dashboard.example.com` | `http://localhost:5173` (FinAiMine-UI) | Wider dashboard policy, or none to open it to everyone (only after confirming exposure and rate-limit settings) | Dashboard SPA, `/ui/*`, `/api/me*`, market/news/funds/tracking APIs and assistant proxy |
| `https://data.example.com` | `http://localhost:8090` (FinAiMine-Data) | Separate **restricted** policy (trusted Contributors and Admins only) | Workspace app for **Contributor and Admin only** (lower roles and bearer tokens below Contributor get `403`) |

> [!WARNING]
> **Never publish** JupyterLab (`8888`), the Spark UIs (`9080`, `9081`, `9180`, `9040`, `9041`), or FinAiMine-AI (`8000`) through the tunnel or router port forwarding. Keep those reachable on the home/office network only.

Example `deploy/casaos/.env` settings for FinAiMine-Data (keep LAN origins too if you still access the dashboard locally):

```ini
JOBRUNNER_RETURN_ORIGINS=http://192.168.1.50:5173,https://dashboard.example.com
JOBRUNNER_DASHBOARD_HOSTS=dashboard.example.com
JOBRUNNER_DATA_HOSTS=data.example.com
JOBRUNNER_DATA_URL=https://data.example.com
# Leave empty unless you need an extra non-LAN DNS name treated as internal:
JOBRUNNER_INTERNAL_HOSTS=
# Set only when the tunnel/proxy always overwrites CF-Connecting-IP and direct port access is blocked:
JOBRUNNER_CLIENT_IP_HEADER=CF-Connecting-IP
# Optional: only for trusting X-Forwarded-For from a proxy container or gateway (not needed for public HTTPS detection):
FORWARDED_ALLOW_IPS=127.0.0.1
# Keep false until Access, backups and username reservations are verified:
JOBRUNNER_SIGNUP_ENABLED=false
JOBRUNNER_SIGNUP_DAILY_LIMIT=20
```

In the Cloudflare dashboard, turn on **Always Use HTTPS** for the domain. Without it, `http://` addresses open unencrypted and the dashboard reports Data as unreachable. The [UI README](https://github.com/AlexLX4773H/FinAiMine-UI#publishing-behind-an-https-tunnel) covers the other Cloudflare settings.

Configure the tunnel to send the fixed matching `Host` header for each hostname, force HTTPS (`X-Forwarded-Proto: https`), overwrite `CF-Connecting-IP`, and deny unmatched hostnames. On public hosts:

- Requests with an invalid `Host` return `400`, unlisted non-internal hosts return `421`, and requests without `scheme=https` or a single raw `X-Forwarded-Proto` header starting with `https` return `400` (even when arriving from the Docker gateway or nginx container without changing `FORWARDED_ALLOW_IPS`).
- Cross-origin CORS grants and public websocket handshakes are disabled.
- Browser writes (including auth and workspace forms) must carry the exact own HTTPS `Origin`; bearer API token requests remain exempt.
- Workspace links to Spark, JupyterLab, SMB shares, and external file browsers are hidden on `data.example.com` (including the notebook iframe).
- On public hosts only, the admin username has an extra 10-failures-per-300-s cap across all IPs; internal LAN hosts keep only the per-visitor limit so strangers cannot lock out the admin.

Also add `https://dashboard.example.com` to `UI_ORIGINS` in FinAiMine-AI's `deploy/.env` (keeping `WORKSPACE_URL` internal, never public).

## Update

Let running jobs finish and save open notebooks first. Your data and settings are kept.

Windows, Linux and CasaOS option A:

```bash
git pull
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
```

CasaOS option B. The path is where CasaOS normally keeps imported apps:

```bash
git pull
docker build -f docker/Dockerfile -t finaimine-data .
sudo docker compose -f /var/lib/casaos/apps/finaimine-data/docker-compose.yml up -d
```

Back up the warehouse, config and state (`jobrunner.db`, `user_state.db`, and AI's `chat.db`) together, with the containers stopped (or using SQLite's backup API). The key that hides usernames in tracking requests lives in `jobrunner.db`, and `state_dir/accounts_delta` is a mirror only — never a replacement for backing up `jobrunner.db`. Keep a copy of `deploy/casaos/.env` too, stored separately: a restored `jobrunner.db` needs its original [secret keys](#secret-keys) to open portfolios.

**Coming from a version without corporate-action ingestion (`actions=True`):** existing `bronze.prices` rows have no split or dividend values until they are downloaded again. Run **Backfill (configured years)** once from **Pipelines** after updating so `silver.prices` can detect and repair any unadjusted split breaks.

**Coming from a version without portfolios:** run **Instrument lists (NSE, BSE, AMFI)** and **Company logos (Wikidata, Wikipedia, websites)** once from **Jobs** after updating. The daily pipeline keeps both current from then on. Don't run the "Create" table jobs for this, because they empty existing tables.

**Coming from schema v8 (plain-text portfolios):** update **FinAiMine-Data and FinAiMine-UI together** because `/api/me` now includes `account_id` and portfolio routes require the `X-FinAiMine-Expected-Account` header. On first start, `finaimine-jobs` assigns each account a permanent `account_id`, encrypts existing portfolios with `JOBRUNNER_PORTFOLIO_KEY` (or `JOBRUNNER_SECRET_KEY`), removes the old plain-text tables, and records a cleanup-pending flag until `VACUUM` and WAL truncation are verified (portfolio routes return 503 until cleanup finishes; the rest of the app still starts). Backups taken before this version may still hold plain-text portfolios. If you change the key later without keeping the old value in `JOBRUNNER_PORTFOLIO_KEY`, the key check fails and every portfolio route (writes included) returns 503 without deleting or modifying anything until you restore the key. If there are no stored portfolios, a new key replaces the check value automatically. Recreated same-name accounts start empty (both portfolios and tracking requests).

**Coming from a version without US stocks (schema v10 or older):** update **FinAiMine-Data, FinAiMine-AI and FinAiMine-UI together**. Stop the containers and back up the warehouse, the config folder, `jobrunner.db`, `user_state.db` and AI's `chat.db` first: the first start changes both databases, and older images refuse the new `jobrunner.db`. Your Indian tables, config, schedules and pipelines stay as they are. New are the `us/` folder in the config folder and the US jobs and pipelines, with three schedules that are **switched off**; the `us_*` tables come with the first US load. Only Reader+, Writer, Contributor and Admin accounts see US data. For that load, see [US stocks](#us-stocks).

For a rollback from schema v7 or newer, stop all writes and close public ingress first, restore matching pre-upgrade backups (AI's `chat.db` included) and images together, delete stale `-wal`/`-shm` sidecars from the restore target, and archive `state_dir/accounts_delta` so it rebuilds cleanly from the restored SQLite database. Older images skip newer versions and cannot verify Argon2id hashes, so never just downgrade `PRAGMA user_version`.

<details>
<summary><strong>Upgrading an older Windows install</strong></summary>

Skip these on a fresh install. Finish active jobs and save notebooks before you start.

**Move config out of a Docker volume.** Older versions kept config in a volume. The script checks its copy and refuses to overwrite a folder that already has files.

```powershell
docker compose -f deploy/casaos/docker-compose.yml stop finaimine-jobs
if ($LASTEXITCODE -ne 0) { throw 'Stop Data jobs before copying' }
.\scripts\Export-SharedConfig.ps1 -Destination C:\FinAiMine\config
# Set FINAIMINE_CONFIG_DIR=C:/FinAiMine/config in the Data and AI .env files before restarting.
```

**Retire an old Docker group.** The project used to be called `finaimine`, and briefly `finaimin-data`. This removes the old containers and keeps the volumes.

```powershell
foreach ($oldGroup in 'finaimine','finaimin-data') {
    if (docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml ps -aq) {
        docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml rm --stop --force
        if ($LASTEXITCODE -ne 0) { throw "Could not retire $oldGroup" }
    }
}
```

**Import watchlists from an older AI install.** Older versions kept these in FinAiMine-AI. Use this only if both installs have the same accounts. Values already in Data are kept.

```powershell
$oldAI = docker ps -q --filter 'label=com.docker.compose.project=finaimine-ai' --filter 'label=com.docker.compose.service=finaimine-ai'
if ($oldAI) { docker stop $oldAI }
if ($LASTEXITCODE -ne 0) { throw 'Stop AI before importing preferences' }
docker volume inspect finaimine-ai_finaimine-ai-state
if ($LASTEXITCODE -ne 0) { throw 'Old AI volume not found' }
$jobs = docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs
if (!$jobs) { throw 'Start Data first' }
docker run --rm --volumes-from $jobs -v finaimine-ai_finaimine-ai-state:/legacy:ro --entrypoint python finaimine-data scripts/import_ui_state.py
# Start AI again afterwards.
```

</details>

## Clean reset

> [!CAUTION]
> This permanently deletes the Delta tables, custom config, notebooks, accounts, job history and tracking requests. Back up anything you want to keep. If FinAiMine-AI runs on the same host, stop it first.

Your `.env` file is kept, so the same admin login works afterwards. Run these from the repository root.

**Windows**

```powershell
$compose = 'deploy/casaos/docker-compose.yml'
$mounts = (docker compose -f $compose config --format json | ConvertFrom-Json).services.'finaimine-jobs'.volumes
if ($LASTEXITCODE -ne 0 -or !$mounts) { throw 'Check the Compose settings first' }
$binds = @($mounts | Where-Object type -eq bind | ForEach-Object { $_.source.Replace('/', '\') })
$mounts | Format-Table type,source,target
if ((Read-Host 'Type RESET to delete Data storage') -eq 'RESET') {
    docker compose -f $compose down --volumes --remove-orphans
    if ($LASTEXITCODE -ne 0) { throw 'Stop services using Data storage before resetting' }
    # Only the default folders are cleared. Delete custom folders yourself.
    foreach ($folder in 'C:\FinAiMine\delta_warehouse','C:\FinAiMine\config','C:\FinAiMine\notebooks') {
        if ($folder -in $binds -and (Test-Path -LiteralPath $folder)) {
            Remove-Item -LiteralPath $folder -Recurse -Force -ErrorAction Stop
            New-Item -ItemType Directory -Path $folder
        }
    }
    docker compose -f $compose up -d --build --wait
}
```

**Linux**

```bash
BASE=/srv/finaimine   # the folder you chose during setup
read -rp "Type RESET to delete everything in $BASE: " answer
if [ "$answer" = RESET ]; then
  docker compose -f deploy/casaos/docker-compose.yml down --volumes --remove-orphans &&
  sudo rm -rf "${BASE:?}"/{delta_warehouse,config,notebooks,state} &&
  sudo install -d -o "$(id -u)" -g "$(id -g)" "$BASE"/{delta_warehouse,config,notebooks,state} &&
  docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
fi
```

**CasaOS**

For option B, uninstall the app in CasaOS first, run this without its two `docker compose` lines, then import the app again.

```bash
read -rp 'Type RESET to delete all FinAiMine data: ' answer
if [ "$answer" = RESET ]; then
  docker compose -f deploy/casaos/docker-compose.yml down --volumes --remove-orphans &&
  sudo rm -rf /DATA/FinAiMine/{delta_warehouse,config,notebooks} /DATA/AppData/finaimine &&
  sudo install -d -o 1000 -g 1000 /DATA/FinAiMine/{delta_warehouse,config,notebooks} /DATA/AppData/finaimine &&
  docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
fi
```

## Troubleshooting

| Problem | What to check |
|---|---|
| The workspace container keeps restarting | The password needs 12 or more characters and the secret key 32 or more. The log names the problem: `docker compose -f deploy/casaos/docker-compose.yml logs finaimine-jobs` |
| "Permission denied" under `/data` on Linux or CasaOS | The host folders must belong to `APP_UID` and `APP_GID` from `.env`. If you change those two, rebuild |
| Jobs wait forever or Spark runs out of memory | Give Docker more memory, or set `FINAIMINE_PROFILE=auto` |
| The dashboard has no data | Run the full pipeline once |
| Uploaded holdings aren't matched | Run **Instrument lists (NSE, BSE, AMFI)** once |
| Portfolios are unavailable after a move, a restore or a key change | The key doesn't match the database. Put the original key back (see [Secret keys](#secret-keys)). The log says `Portfolio key check failed` |
| The Assistant page says it is unavailable | Start FinAiMine-AI and check `ASSISTANT_API_URL` |

Working on the code? [CLAUDE.md](CLAUDE.md) covers the architecture, tests and conventions.
