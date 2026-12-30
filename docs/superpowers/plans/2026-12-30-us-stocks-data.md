# US Stocks: Data Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Collect, transform, model and serve S&P 500 data in its own `us_*` databases, config and jobs, without changing anything Indian.

**Architecture:** A frozen country profile (`config/markets.py`) replaces scattered Indian constants. A job process serves one country, chosen by `MARKET`; inside it `TABLE_PATHS["bronze_prices"]` already points at that country's folder, so shared ETL code keeps its keys. The web process serves both countries through one `Warehouse`, `Universe` and live-price service each.

**Tech Stack:** Python 3.12, pandas 2.3, deltalake 1.7, PySpark 3.5, FastAPI, pydantic v2, yfinance 1.9, pytest.

**Spec:** [`2026-12-30-us-stocks-design.md`](../../../../FinAiMine-UI/docs/superpowers/specs/2026-12-30-us-stocks-design.md)

**Branch:** `feat/us-stocks` from `main`. Order across repos: this plan, then the [AI plan](../../../../FinAiMine-AI/docs/superpowers/plans/2026-12-30-us-stocks-ai.md), then the [UI plan](../../../../FinAiMine-UI/docs/superpowers/plans/2026-12-30-us-stocks-ui.md).

| Tasks | Builder | Checker |
|---|---|---|
| 1–5 | Astra (medium) | Claude |
| 6–8 | Helium | Astra (high) |
| 9–10 | Sol | Claude |
| 11 | Astra (medium) | Claude |
| 12 | Helium | Astra (high) |
| 13 | Astra (medium) | Claude |

## Global Constraints
- India's outputs are identical after every task (Task 1's `compare` passes), and `python -m pytest -q` passes.
- Missing stays missing: never zero-fill.
- US and Indian jobs never read or write each other's tables, config or run state.
- Stock limit 1,000 in both countries.
- Only `writer` and above get anything about US stocks. The server enforces it with one rule, `sees_us` (Task 11). There is no setting to change it.
- US session 09:30–16:00 `America/New_York`, final 16:15. India 09:15–15:30 `Asia/Kolkata`, final 15:45. Use `ZoneInfo`, never a fixed offset.
- US index `^GSPC`, "S&P 500", slug `sp500`. India `^NSEI`, "Nifty 50", slug `nifty50`.
- `SEC_CONTACT_EMAIL` goes only to `sec.gov` hosts, and is never logged. SEC requests stay at or below 5 per second (the limit is 10).
- No US fund tables, jobs or routes.
- Imports at the top of every module. New environment variables read by settings go into `SETTINGS_ENV_VARS` in `tests/conftest.py`.
- `deploy/casaos/docker-compose.yml` and `casaos-app.yml` change together.
- Commit messages follow `type(scope): summary`.

## Review Focus
1. **Daylight saving:** in some weeks New York is 9.5 hours behind India and in others 10.5. A 16:10 New York bar must not count as final in either. Task 5.
2. **Share classes:** `GOOG` and `GOOGL` have one SEC number. Both must get results, from one download. Task 7.
3. **Yahoo throttles halfway through 503 stocks.** Loaded stocks are kept, the rest keep their old dates and are fetched next run. Task 6.
4. **A US job started with `MARKET` missing or misspelt** must stop, not write to India. Task 10.
5. **An account is deleted** while it has US tracking requests. Those rows are detached too. Task 11.
6. **A Reader builds a US table name inside a query**, such as `IDENTIFIER('us' || '_gold.prices')`, so a text check misses it. It must be refused. Task 13.

---

### Task 1: India baseline

**Files:** Create `scripts/market_baseline.py`, `tests/test_market_baseline.py`

**Interfaces:** Produces `python -m scripts.market_baseline capture --warehouse DIR --config DIR --out DIR` and `… compare BEFORE AFTER` (exit 0 when equal, 1 with a list of differences).

- [ ] **Step 1: Failing tests.** `test_same_input_compares_equal`; `test_changed_close_is_reported` (one changed `close` gives exit 1 and names table, ticker and date); `test_run_columns_are_ignored` (columns starting with `_` and `run_id` don't count).
- [ ] **Step 2:** `python -m pytest tests/test_market_baseline.py -q` fails.
- [ ] **Step 3: Implement.** `capture` runs the Silver and Gold transforms on the given **copy** with `DELTA_ENGINE=deltalake`, and saves every Silver and Gold table sorted by key. It also saves the JSON of `/api/market/overview`, `/api/stocks`, `/api/index/nifty50/history`, `/api/news`, `/api/funds`, `/api/predictions/board`, and three stocks' detail and history, with today pinned to the newest session. It refuses to run on the path in `DELTA_WAREHOUSE_PATH`.
- [ ] **Step 4:** Tests pass.
- [ ] **Step 5:** Copy the live warehouse and config out of the container to a folder outside the repo, capture twice from two fresh copies, and compare. Expected: equal. Keep the first capture as the baseline.
- [ ] **Step 6: Commit** `test(baseline): record India's outputs for comparison`.

### Task 2: Country profile and table locations

**Files:** Create `config/markets.py`, `tests/test_markets.py`. Modify `config/settings.py`, `workspace/catalog.py`, `etl/table_ddl.py`, `etl/meta.py`, `jobrunner/tables.py`, `jobrunner/pages/sql.py`, `jobrunner/pages/storage.py`, `tests/conftest.py`, `tests/workspace/test_catalog.py`, `tests/test_create_tables.py`

**Interfaces:** Produces
```python
MarketId = Literal["IN", "US"]
@dataclass(frozen=True)
class Market:
    id: MarketId; query: str; label: str; currency: str; tz: ZoneInfo
    open: time; close: time; final: time; last_bar_complete: time
    index_ticker: str; index_name: str; index_slug: str
    db_prefix: str       # "" or "us_"
    config_subdir: str   # "" or "us"
    suffixes: tuple[str, ...]
IN: Market; US: Market
MARKETS: Mapping[MarketId, Market]
def get_market(value: str) -> Market          # ValueError on anything unknown
def market_from_query(value: str) -> Market   # "in" / "us"
```
- `settings.MARKET_PROFILE: Market`; `settings.table_paths_for(market: Market) -> dict[str, str]` with **unprefixed** keys; `settings.TABLE_PATHS = table_paths_for(MARKET_PROFILE)`; the same pair for backups; `settings.tracking_requests_path(market)`.
- `catalog.workspace_paths()` returns both countries with **prefixed** keys (`us_bronze_prices`). `catalog.sql_name("us_bronze_prices") == "us_bronze.prices"`; `catalog.sql_name("us_backup_bronze_prices") == "us_backup.bronze_prices"`; `catalog.market_of(key) -> Market`; `catalog.physical_key(key, market) -> str`.

- [ ] **Step 1: Failing tests.** With `MARKET=US`, `TABLE_PATHS["bronze_prices"]` ends in `us_bronze/prices`; `MARKET=UK` raises `ValueError`; unset gives India and today's exact paths; US paths have no `mutual_funds`, `fund_nav_cache`, `bhavcopy`; both `sql_name` cases above; no path is shared by the two countries; US `create_*`, backup and restore SQL names only `us_` databases.
- [ ] **Step 2:** They fail.
- [ ] **Step 3: Implement.** US DDL specs reuse India's specs without the delivery columns, and with `published_at_local` in place of `published_at_ist`. US `shareholding` columns: `ticker`, `as_of_date`, `insiders_pct`, `institutions_pct`, `source`, plus the usual run columns.
- [ ] **Step 4:** Full tests and Task 1's `compare` pass.
- [ ] **Step 5: Commit** `feat(markets): country profile and us_ databases`.

### Task 3: US config store and the 1,000 limit

**Files:** Modify `config/store.py`, `etl/run_state.py`, `scripts/run_state.py`, `tests/test_config_store.py`. Create `config/defaults/us/{universe,ingestion,scoring}.json`, `scripts/build_us_universe.py`, `tests/test_us_config.py`

**Interfaces:** `store.root(market: Market | None = None)`; every public function gains `market: Market | None = None`, meaning this process's country. Models `USUniverse`, `USIngestion`; `USStock` adds `cik: str | None` (1–10 digits). `state_sources(market)` and `windowed_sources(market)` replace direct use of the two constants. US sources: `prices, intraday, news, fundamentals, sec_filings, instruments, logos, fx_rates, transform_silver, transform_gold, train, qa`. India's list gains `fx_rates`.

- [ ] **Step 1: Failing tests.** 1,000 stocks validate and 1,001 don't, in both countries; a 1,000-stock file saves within the size limit; `mutual_funds` in a US file is refused; saving US config leaves India's bytes unchanged; the US starting list has 503 unique tickers, each with a `cik`, includes `BRK-B` and `BF-B`, and has `^GSPC` as its index; an existing India store loads unchanged.
- [ ] **Step 2:** They fail.
- [ ] **Step 3: Implement.** Raise `MAX_BYTES` to 512 KB. `build_us_universe.py` reads Wikipedia's S&P 500 table and swaps `.` for `-`; it is run once and its output committed. US scoring drops `delivery_spike` and shares its weight across the other factors in proportion.
- [ ] **Step 4:** Full tests and `compare` pass.
- [ ] **Step 5: Commit** `feat(config): separate US config and a 1,000-stock limit`.

### Task 4: Memory at 503 stocks

**Files:** Modify `jobrunner/platform/warehouse.py`. Create `scripts/memory_check.py`, `tests/jobrunner/test_warehouse_columns.py`

**Interfaces:** `Warehouse(root: Path, market: Market = IN, recheck_s=60.0, clock=time.monotonic)`; `TABLES` stays unprefixed and `market.db_prefix` is applied to the folder. Produces `COLUMNS: dict[str, tuple[str, ...]]`, the columns read per table.

- [ ] **Step 1: Failing tests.** A US warehouse reads `us_gold/…` only; unlisted columns aren't loaded; a listed column missing from the table is tolerated; `table()` still returns a frame the caller can change safely.
- [ ] **Step 2:** They fail.
- [ ] **Step 3: Implement** column selection and categorical tickers, and stop `derived` from copying whole frames for builders that only read.
- [ ] **Step 4:** `python -m scripts.memory_check` builds a temporary 503 × 2,512-row feature table, serves overview, stocks and one detail, and prints added peak memory. **Pass: at most 600 MB**, on the first load, when a refreshed table replaces a loaded one, and when several first requests arrive together. If it can't be reached, stop and report to the orchestrator before Task 5.
- [ ] **Step 5:** Full tests and `compare` pass. **Commit** `perf(warehouse): load only the columns the dashboard uses`.

### Task 4b: Tables that grow every day stay out of memory (added 30 Dec 2026)

The dashboard loads every prediction guess, every outcome and every news article. All three grow daily, about seven times faster for the US than for India, so a check on day-one data would pass and the limit would break months later.

**Files:** Modify `jobrunner/platform/predictions.py`, `jobrunner/platform/news.py`, `jobrunner/platform/warehouse.py`, `scripts/memory_check.py`. Test: `tests/jobrunner/test_predictions_api.py`, `tests/jobrunner/test_platform_api.py`, `tests/jobrunner/test_warehouse_columns.py`

**Interfaces:** `Warehouse.rows(key, columns, filters) -> pd.DataFrame` reads matching rows of the pinned version without caching them. The answers of the prediction and news routes don't change.

- [ ] **Step 1: Failing tests.** One stock's guess history reads only that stock's rows; live scores and the latest guesses equal those of today's code on the same data, including ties, missing outcomes and unknown models; news pages, filters, counts and cursors equal today's, including articles that share a time; article text is read only for the page being shown; none of the three tables is ever held whole.
- [ ] **Step 2:** They fail. **Step 3:** Implement.
- [ ] **Step 4:** `python -m scripts.memory_check --one-year` uses one year of guesses, outcomes and news for **both** countries. **Pass, in the container image:** the whole process peaks at or below 1,520 MB, which is today's India-only 920 MB plus the 600 MB limit, on first load, refresh and eight first requests. Each prediction and news route answers in under 2 seconds once warm. The day-one check still passes.
- [ ] **Step 5:** Full tests and `compare` pass. **Commit** `perf(platform): keep growing tables out of memory`.

### Task 5: Sessions, time zones and the index

**Files:** Modify `etl/intraday_store.py`, `etl/ingest_intraday.py`, `etl/ingest_prices.py`, `etl/run_state.py`, `etl/score_predictions.py`, `etl/transform_gold.py`, `models/features.py`, `models/context.py`, `jobrunner/intraday_live.py`, `jobrunner/platform/stock_rows.py`, `jobrunner/platform/market.py`, `jobrunner/platform/news.py`. Test: `tests/test_market_sessions.py`

**Interfaces:** Functions using `IST`, `SESSION_*` or `^NSEI` take `market: Market`, defaulting to `settings.MARKET_PROFILE`. `run_state.today_ist()` becomes `run_state.market_today(market=None)`. `IntradayLiveService(..., market: Market = IN)`.

- [ ] **Step 1: Failing tests.** US session of 2026-07-15 is not final at 20:10 UTC and is at 20:16; that of 2026-12-29 is not final at 21:10 UTC and is at 21:16; `is_market_open` is true at 14:35 UTC on 29 Dec 2026 and false at 14:25; a half-day session (last bar 12:55 New York) becomes final after 16:15; a US guess issued at 09:30 New York on the next session is `late`, one at 09:29 is not; the US calendar comes from `^GSPC`.
- [ ] **Step 2:** They fail.
- [ ] **Step 3: Implement.** The Nifty archive fallback for a missing close stays India-only. A half day may be fetched once more; that is accepted.
- [ ] **Step 4:** No `Asia/Kolkata`, `^NSEI` or `15:45` constant is left in the files above: `grep -nE "Asia/Kolkata|\^NSEI|time\(15, ?45\)"` finds only comments and India-only branches. Full tests and `compare` pass.
- [ ] **Step 5: Commit** `refactor(markets): sessions and index come from the country profile`.

### Task 6: US prices, news, fundamentals, profiles, ownership, lists and logos

**Files:** Modify `etl/ingest_prices.py`, `etl/ingest_news.py`, `etl/ingest_fundamentals.py`, `etl/ingest_instruments.py`, `etl/ingest_logos.py`. Create `etl/us_profile.py`, `tests/test_us_ingest.py`

**Interfaces:** `us_profile.run_ingest_us_profile(tickers=None, run_id=None) -> pd.DataFrame` writes `company_profile` and `shareholding`, Bronze and Silver. Existing `run_ingest_*` signatures don't change.

**Split (30 Dec 2026):** 6a is everything except prices and can be built before Task 5; 6b is `etl/ingest_prices.py` (batches of 50, partial failures) and comes after Task 5, which edits the same file.

**Found in real answers (30 Dec 2026):** Yahoo gives `BRK-B` a price-to-book of 0.0011 (book value of an A share), and `CCEP` a book value in EUR beside a price in USD: both are stored as missing. Share counts come from `impliedSharesOutstanding`, because `sharesOutstanding` leaves out the other classes. Institutions can hold more than 100% (`NWSA` 107.8%); it is stored as reported. The four feeds are Yahoo (S&P 500), CNBC top news, CNBC finance and MarketWatch top stories; Yahoo's `/news/rssindex` is gone and MarketWatch's other feeds stopped in 2025. FMP and NewsAPI keys are not used for the US: their free limits are far below 503 calls a day.

- [ ] **Step 1: Failing tests** with recorded responses, no network. `BRK-B` keeps its dash; prices go in batches of 50 and a failed batch leaves its tickers' run state unchanged while the others are saved; US accounts in USD are not converted, and accounts in EUR are converted to USD; Nasdaq's two files give rows with `isin` null, and test issues are dropped; US news uses the four US feeds and `gl=US`; ambiguous one- and two-letter tickers (`A`, `IT`, `ON`) match only by company name; a second run on one day adds no second ownership row.
- [ ] **Step 2:** They fail.
- [ ] **Step 3: Implement.** `TARGET_CURRENCY` comes from the profile. Fundamentals and profiles share one `info` call per stock, four at a time. Logos match Wikidata by SEC number, then fall back to India's later steps.
- [ ] **Step 4:** Full tests and `compare` pass. A real run on `AAPL,BRK-B,JPM,^GSPC` into a temporary warehouse writes every table.
- [ ] **Step 5: Commit** `feat(us): prices, news, fundamentals, profiles, lists and logos`.

### Task 7: SEC results

**Files:** Create `etl/sec_client.py`, `etl/ingest_sec_filings.py`, `tests/test_sec_filings.py`, `tests/fixtures/sec/`. Modify `config/settings.py`, both `.env.example` files, both compose files

**Interfaces:** `SecClient.get_json(url: str) -> dict`; `parse_results(facts: dict, ticker: str) -> pd.DataFrame`; `run_ingest_sec_filings(tickers=None, run_id=None) -> pd.DataFrame` writes `financial_results`, Bronze and Silver.

Period lengths in days: quarter 80–100, nine months 260–285, year 350–380. Revenue tags, first with a value for that period wins: `Revenues`, `RevenuesNetOfInterestExpense`, `RevenueFromContractWithCustomerExcludingAssessedTax`, `RevenueFromContractWithCustomerIncludingAssessedTax`, `SalesRevenueNet`. Profit: `NetIncomeLoss`. The value is from the latest filing; `published_at` is the first filing's date.

Rules added 30 Dec 2026 after reading real files (Apple, Alphabet, JPMorgan, Walmart, Berkshire, Exxon):
- **Only 10-K and 10-Q filings count** (with `/A` and transition forms). Proxy statements repeat rounded figures: JPMorgan's 2025 profit is 57048000000 in the 10-K and 57000000000 in a later proxy.
- **A derived fourth quarter subtracts like from like:** the first tag that has both the year and the nine months with the same start date. JPMorgan reports `Revenues` for the year only, and `RevenuesNetOfInterestExpense` for both. Both figures are taken as first reported: the year from its first filing, the nine months as known then. Companies restate one before the other, and mixing them gave Apple 12.9 instead of 7.9 billion for a 2008 quarter.
- **One row per period:** `filing_id` depends on ticker, period and period type only, so a restated value replaces the old one. `revision` is the form (`10-K`, `10-Q`), or `derived` for a derived quarter; there is no new column. `source` is `SEC`, `source_url` is the filing's folder on sec.gov under the company's own number, `consolidated` is true, `total_income` equals `revenue` because the pages show `total_income`, and `owners_profit` equals `profit`.
- **A data file can lack its newest filing** (Exxon's old number does). That filing is recorded as a `missing` row in Bronze and looked for again after 7 days, not every day.
- **A company can move to a new SEC number** (Exxon did on 1 July 2026; the old number lists no tickers, and our list already has the new one, whose history starts in 2025). If the SEC's record doesn't list the stock's ticker, the job logs a warning naming the stock and its `cik`, and keeps stored rows.

- [ ] **Step 1: Failing tests.** Apple's year ending 2026-09-26 gives revenue 478834000000 and profit 132175000000; the fourth quarter is the year minus nine months with `derived = true`, and is absent when either is missing; no matching tag gives null revenue, not 0; `GOOG` and `GOOGL` both get rows from one download; an unchanged newest 10-K/10-Q skips the large download; the e-mail is sent to `www.sec.gov` and `data.sec.gov` and to nothing else; with no e-mail a stock without a `cik` is skipped with one log line naming `SEC_CONTACT_EMAIL`; a 403 or 429 stops SEC requests for that run and keeps stored rows.
- [ ] **Step 2:** They fail.
- [ ] **Step 3: Implement.** User-Agent is `FinAiMine` plus the e-mail when set.
- [ ] **Step 4:** Full tests, including `tests/test_deploy_files.py`, and `compare` pass.
- [ ] **Step 5: Commit** `feat(us): quarterly and yearly results from the SEC`.

### Task 8: Exchange rates in both countries

**Files:** Create `etl/ingest_fx_rates.py`, `tests/test_fx_rates.py`. Modify the Bronze and Silver DDL files, `jobrunner/platform/warehouse.py`

**Interfaces:** `run_ingest_fx_rates(run_id=None, backfill=False) -> pd.DataFrame`. Table `fx_rates`: `rate_date STRING, base STRING, quote STRING, rate DOUBLE`, key `(rate_date, base, quote)`; always `USD`, `INR`.

- [ ] **Step 1: Failing tests.** Today's unfinished day is not stored; a rate outside 20–300 is rejected and logged; a rerun adds no rows; each country writes only its own table; a failed download keeps old rows and doesn't stop the pipeline.
- [ ] **Step 2:** They fail. **Step 3:** Implement from `USDINR=X`. **Step 4:** Full tests and `compare` pass (the new table is not in the baseline).
- [ ] **Step 5: Commit** `feat(fx): daily USD/INR rates for both countries`.

### Task 9: US Silver, Gold, models and checks

**Files:** Modify `etl/transform_silver.py`, `etl/transform_gold.py`, `etl/qa.py`, `models/context.py`, `models/stock_gb.py`, `models/train.py`. Test: `tests/test_us_transforms.py`

- [ ] **Step 1: Failing tests.** US Silver runs with no `bhavcopy` table; US Gold has no delivery columns and its `excess_return` is against `^GSPC`; the stock-specific model uses no ownership inputs for the US; `sector-gb` groups US stocks by their own sectors; training in US mode writes only `us_gold` and a separate artifacts folder; quality checks use US names and don't look for funds.
- [ ] **Step 2:** They fail. **Step 3:** Implement.
- [ ] **Step 4:** Time `train` on generated data for 503 stocks and report it. If it exceeds the 120-minute limit, report before changing model settings.
- [ ] **Step 5:** Full tests and `compare` pass. **Commit** `feat(us): Silver, Gold, models and quality checks`.

### Task 10: US jobs, pipelines and schedules

**Files:** Modify `jobrunner/jobs.py`, `jobrunner/runner.py`, `jobrunner/scheduler.py`, `jobrunner/pipelines.py`, `jobrunner/targets.py`, `jobrunner/db.py`, `run_pipeline.py`, `scripts/delta_maintenance.py`, `scripts/check_sources.py`. Test: `tests/jobrunner/test_us_jobs.py`

**Interfaces:** `JobSpec.market: MarketId = "IN"`. US ids are `us_` plus India's id, except `us_backfill`; there are no US `bhavcopy`, `nse_filings` or `mutual_funds` jobs, and `us_ingest_profile` and `us_ingest_sec_filings` are added. India gains `ingest_fx_rates`. Groups are India's names with a `US ` prefix. The runner sets `MARKET` from the spec for **every** job, over any inherited value. A US job also passes `--market US`, and `run_pipeline.py` and each `python -m` entry point stop with an error if it differs from `MARKET`.

A refusal by the SEC is recorded as failed in run state but ends the job normally, so the day's later steps still run.

- [ ] **Step 1: Failing tests.** Every US job's child gets `MARKET=US`, and every Indian job's `MARKET=IN` even if the app's own environment says US; a mismatch exits non-zero before any write; `pipeline_steps("us_pipeline_daily")` matches what `run_pipeline.py` does in US mode; India's step lists change only by `ingest_fx_rates`; `us_delta_maintenance` touches only `us_*`; schedules below are added once to an existing database, switched off, and aren't re-added after deletion.

  | Name | Job | Cron |
  |---|---|---|
  | US daily refresh | `us_pipeline_daily` | `0 6 * * tue-sat` |
  | US daily retrain | `us_train_models` | `30 6 * * tue-sat` |
  | US weekly maintenance | `us_delta_maintenance` | `30 8 * * sun` |

- [ ] **Step 2:** They fail. **Step 3:** Implement. Time limits: daily 180 minutes, train 240, backfill 480.
- [ ] **Step 4:** Full tests and `compare` pass. **Commit** `feat(us): jobs, pipelines and schedules`.

### Task 11: Dashboard API, live prices and tracking

**Files:** Modify `jobrunner/platform/{routes,schemas,search,universe,stock_rows,market,news,predictions,company_financials,state_store}.py`, `jobrunner/main.py`, `jobrunner/intraday_live.py`, `jobrunner/tracking.py`, `jobrunner/tracking_store.py`, `jobrunner/host_policy.py`, `jobrunner/pages/portfolio.py`, and the API contract in FinAiMine-UI. Test: `tests/jobrunner/test_us_platform_api.py`

**Interfaces:**
- `users.sees_us(user: CurrentUser) -> bool`: true for `writer`, `contributor`, `admin`. `/api/me`, `/api/whoami` and `/ui/whoami` gain `us_access: bool`.
- Below that: `market=us` and the `sp500` route answer 403, "US stocks are not available to this account."; so does reading or saving a `us:` state key. Stored `us:` values and US tracking requests are kept, and return if the role is raised again.
- `market=in|us` (default `in`) on overview, search, stocks and their sub-routes, news, predictions and tracking. Anything else is 422.
- `GET /api/index/sp500/history`. `/api/index/nifty50/history` is unchanged.
- US results: sources read `SEC`, not `NSE`; each period carries `derived: true` when its `revision` is `derived` (US answers only); four quarters in a row are accepted without month-end dates, because companies such as Apple end quarters on a Saturday.
- US shareholding answers `{symbol, source, snapshots: [{as_of, insiders_pct, institutions_pct}]}`.
- News keeps the field `published_at_ist`; for the US its offset is New York's.
- Saved-state keys: `^(us:)?(watchlist|layouts|prefs|drawings:[A-Z0-9&-]{1,20})$` or `formulas`.

- [ ] **Step 1: Failing tests.** No `market` gives byte-identical Indian answers; `market=us` returns `AAPL` and never an Indian symbol; `market=uk` is 422; fund routes with `market=us` are 404; the new index route works on a public dashboard host; **for each route above and each `us:` key, Viewer and Reader get 403 and Writer gets data, on the internal and the public host; an unknown role gets no US access; a Writer made Reader is refused on the next request, and an open live-price stream for a US stock ends;** a US tracking search offers only US-listed shares and ETFs, and an Indian one is unchanged; enabling a US request edits only the US list; **deleting an account detaches its rows in both tables, and rolls back both if one fails**; US live prices don't refresh when the US market is closed.
- [ ] **Step 2:** They fail. **Step 3:** Implement. The two live services share one limit on Yahoo calls.
- [ ] **Step 4:** Full tests and `compare` pass. **Commit** `feat(api): serve US stocks to the dashboard`.

### Task 12: Workspace pages, Wiki and documents

**Files:** Modify `jobrunner/pages/{config,config_api,catalog,wiki,tracking}.py` and their templates, `jobrunner/wiki.py`, `jobrunner/wiki_pages/prediction_models/*.md`, `README.md`, `CLAUDE.md`. Test: `tests/jobrunner/test_us_wiki.py`, `tests/jobrunner/test_web_config.py`

**Interfaces:** Config pages and `/api/config*`, `/api/state*` take `market=in|us`, default `in`. Each wiki entry gains `market: "in" | "us" | "both"`; table ids use prefixed keys (`table:us_bronze_prices`).

- [ ] **Step 1: Failing tests.** Every US table, source and job has an entry with a real description (none says "Configured Delta table"); no US entry mentions NSE, Nifty, IST or INR, except `fx_rates`; `us_bronze.prices` links to `us_ingest_prices` and never to an Indian job; the notebook scanner recognises `us_` tables; the Wiki filter by country works without JavaScript; saving US config from the page leaves India's file unchanged; the `/api/wiki` answer is under 6 MB (the Assistant's limit is 8 MB).
- [ ] **Step 2:** They fail. **Step 3:** Implement. US model notes are entries of their own with `market: "us"`, and say that testing today's S&P 500 members flatters the results. A `both` entry holds no US details.
- [ ] **Step 4:** Full tests and `compare` pass. **Commit** `feat(wiki): document US data and jobs`.

### Task 13: Keep US data from Readers in the workspace

**Files:** Modify `jobrunner/main.py`, `jobrunner/db.py`, `jobrunner/sql_engine.py`, `workspace/sql_kernel.py`, `jobrunner/wiki.py`, `jobrunner/pages/{catalog,sql,storage,config,config_api,wiki,pipelines,job_notebooks,notebooks,tracking}.py` and their templates, `CLAUDE.md`. Create `jobrunner/us_access.py`. Test: `tests/jobrunner/test_us_access.py`, `tests/jobrunner/test_sql_guard.py`, `tests/workspace/test_sql_kernel_hardening.py`

**Interfaces:**
- `us_access.py`: `visible_table(user, key)`, `visible_job(user, job_id)`, `visible_run(user, run, db)`, `visible_target(user, target, db)`, `visible_notebook(user, path)`, all `-> bool`. A target is US if it is a US job, a pipeline with a US step, or a notebook that names a US table, job or config path. Unreadable notebooks count as US.
- `run_payload(sql, limit, group, allow_us: bool)`; its answer gains `uses_us: bool`. `engine.submit(sql, limit, username, allow_us)`. No default for `allow_us`.
- `QueryResult.uses_us` and `query_history.uses_us INTEGER NOT NULL DEFAULT 0` (database version 10). A query that failed before its tables were known counts as US if its text contains `us_`.

A refused query says "US stocks are not available to this account." Two checks are needed in the kernel. The statement check refuses any `us_` database name, including in `SHOW`, `DESCRIBE`, `EXPLAIN` and strings. (`USE` is already blocked for everyone.) The plan check looks at the storage location of every table in the analysed plan, which also catches names built at run time. `SHOW` and `DESCRIBE` don't have such a plan, so for these accounts they accept plain names only, not `IDENTIFIER(...)`.

- [ ] **Step 1: Failing test over every route.** `test_every_reader_route_hides_us` lists all routes a Reader can open, and fails if a new one is added without a decision. With US tables, jobs, runs, schedules, a mixed pipeline, a notebook and requests present, a Reader's page never contains `us_`, `AAPL` or `S&P 500`, and direct links to those items answer 404. A Writer sees them all.
- [ ] **Step 2: Failing SQL tests.** As a Reader, each of these is refused and returns no rows: `SELECT * FROM us_gold.prices`; the same with backticks, a comment inside the name, a CTE, a subquery, and a join with an Indian table; `table_changes('us_gold.prices', 0)`; `IDENTIFIER('us' || '_gold.prices')`; `DESCRIBE HISTORY us_gold.prices`; `DESCRIBE IDENTIFIER('us' || '_gold.prices')`; `EXPLAIN SELECT * FROM us_gold.prices`; `SHOW TABLES IN us_gold`. `SHOW DATABASES` lists no `us_` name. Indian queries work as before. A Reader gets 404 for a Writer's US result and its CSV, and doesn't see it in the history.
- [ ] **Step 3: Failing tests for the rest.** A Reader's API token gets 403 for `market=us` on `/api/config*` and `/api/state*`; `/api/wiki` has no `us` entries for a Reader; log streams and run output of US runs are 404; the notebook zip leaves US notebooks out; while a US job runs, status pages and `/api/status` say "Another job is running" and give no id.
- [ ] **Step 4:** They fail. **Step 5:** Implement.
- [ ] **Step 6:** Full tests and `compare` pass, and the SQL tests also pass inside the image with real Spark: `docker compose run --rm pipeline python -m pytest -q -m "spark or not spark" tests/jobrunner/test_sql_guard.py tests/workspace/test_sql_kernel_hardening.py`.
- [ ] **Step 7: Commit** `feat(access): US data needs the Writer role`.

### Task 14: First US load on the running stack

Run by the orchestrator, after the AI and UI plans and the owner's go-ahead.

- [ ] Stop the containers. Back up the warehouse, the config folder, `jobrunner.db`, `user_state.db` and AI's `chat.db` together: the old images refuse the upgraded `jobrunner.db`. Rebuild the three images. Start the first load after India's 19:00 run.
- [ ] Run `us_backfill`, then `us_train_models`. Record times, row counts and memory of both services (each at most 600 MB above before).
- [ ] Compare 10 stocks' closes with Yahoo and 5 companies' yearly revenue with their 10-Ks.
- [ ] Run India's daily pipeline and check its row counts and pages against the day before.
- [ ] Sign in as a Viewer, a Reader and a Writer on the running stack and repeat the access checks of Task 13, the dashboard and the Assistant.
- [ ] Turn on the three US schedules, and check the next morning's run.
