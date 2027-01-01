# Bank Nifty and SENSEX maps, one of each indicator, and three new indicators: implementation plan

**Goal:** three changes the owner asked for on 1 Jan 2027, across FinAiMine-Data and FinAiMine-UI.

1. Bank Nifty and SENSEX join the index list, each with its own map.
2. The chart holds at most one of each indicator and each formula. Clicking one that is on the chart removes it.
3. New indicators for stocks: Piotroski F-score, Magic Formula, Golden Cross.

**Branch:** `feat/index-maps-and-scores` in both repositories.

## Global constraints

- Implementers don't commit, push, stash, switch branches or touch the running `finaimine-*` containers, `C:/FinAiMine`, or any `.env`. The planner reviews, tests and commits.
- Several implementers work in the same checkout at once. Edit only what your task owns. In shared files (marked below) make small, local edits, read the file again right before each edit, and never rewrite or reformat the whole file.
- Imports at the top of the module. No inline imports in functions, annotations or interface fields.
- Missing data stays missing: never zero-fill, never guess, never carry a value the source doesn't support.
- The repositories are public: no real names, addresses, passwords or holdings in code, tests or docs.
- Read `CLAUDE.md` (Data) and `README.md`/`DESIGN.md` (UI) first. Write the failing test first. Run only the tests of the files you touch (the planner runs the full suites) and report the command and its result.
- Tests never call the network. Use made-up figures.
- A new behaviour updates the matching wiki entry, README part and `CLAUDE.md` line.
- No new dependencies.

## Contract between Data and UI

Every field is additive. Nothing existing changes name, type or meaning.

**Index ids:** `nifty50` "Nifty 50" `^NSEI`; `niftybank` "Bank Nifty" `^NSEBANK`; `sensex` "SENSEX" `^BSESN`; `sp500` "S&P 500" `^GSPC`. Registry order is display order.

**`GET /api/market/overview`** gains

```
indexes: [{ id, name, close, change, change_pct, date, bars_1y: [{date, close}] }]
```

One entry per registry index of the country whose ticker has rows in the warehouse, same rules and rounding as `nifty`. `nifty` stays as it is. `map[].maps` may now hold `niftybank` and `sensex`.

**`GET /api/search`**: `kind: "index"` results can now be any index of the country.

**`GET /api/stocks`**: each row gains `f_score: int | null`, `magic_rank: int | null`, `magic_ranked: int | null` (how many stocks were ranked).

**`GET /api/stocks/{symbol}/scores`** (new, both countries, same access as `/api/stocks/{symbol}`, 404 for a stock that isn't tracked):

```
{
  "symbol": "ABC",
  "source": "gold_piotroski_scores,gold_magic_formula_ranks",
  "piotroski": [            // one per financial year, oldest first
    { "period_end": "2026-03-31", "known_from": "2026-05-20", "known_from_estimated": false,
      "score": 7,           // 0..9, null unless all nine checks are known
      "checks": { "profit": true, "cash_flow": true, "roa_up": false, "cash_over_profit": true, "debt_down": true,
                  "liquidity_up": true, "no_new_shares": false, "margin_up": true, "turnover_up": true } } ],
  "magic": {
    "reason": null,         // null | "sector" | "no_data": why there is no rank at the latest session
    "points": [             // one per ranking day, oldest first
      { "date": "2026-12-31", "rank": 12, "ranked": 48, "earnings_yield_pct": 6.1, "return_on_capital_pct": 34.0 } ] }
}
```

A check is `true`, `false` or `null` (not known). Missing tables give `[]` and `reason: "no_data"`, not an error.

## Rules for the scores

**Annual figures** come from Yahoo through yfinance: `Ticker.income_stmt`, `.balance_sheet`, `.cashflow` (4 or 5 years). Checked on 1 Jan 2027: `Ordinary Shares Number` is already adjusted for later splits and bonus issues; `Total Revenue` is absent for Indian stocks, where the line is `Operating Revenue`; banks have no gross profit, EBIT, current assets or current liabilities; TCS, INFY and HINDUNILVR have no `Long Term Debt` line but do have `Long Term Debt And Capital Lease Obligation`; some stocks report in USD (`info["financialCurrency"]`) while their price is in INR; NESTLEIND changed its year end, so two neighbouring columns can be more than a year apart; some columns are mostly empty.

**Piotroski**, year `t` against `t-1`; the two year ends must be 350 to 380 days apart, otherwise the comparing checks are null. All ratios use year-end total assets.

| id | passes when |
|---|---|
| `profit` | net income > 0 |
| `cash_flow` | operating cash flow > 0 |
| `roa_up` | net income / assets rose |
| `cash_over_profit` | operating cash flow > net income |
| `debt_down` | long-term debt (leases included) / assets fell, or is zero in both years |
| `liquidity_up` | current assets / current liabilities rose |
| `no_new_shares` | shares did not rise |
| `margin_up` | gross profit / revenue rose |
| `turnover_up` | revenue / assets rose |

`score` = number of passes, null unless all nine are known. A bank therefore has no score, and the UI says why.

**Magic Formula** (Greenblatt), among the tracked stocks of one country:

- Left out: sector `Financial Services`; utilities (`Power` in India, `Utilities` in the US); ETFs; stocks with no known sector; stocks missing any figure below.
- Return on capital = EBIT / (net PPE + max(0, (current assets - cash and short-term investments) - (current liabilities - current debt))). Left out when the divisor is not positive.
- Earnings yield = EBIT / EV, EV = shares x close + total debt + minority interest - cash and short-term investments. Minority interest may be missing (then there is none). Left out when EV is not positive.
- Figures in another currency are converted with the average rate of that financial year for EBIT and the rate of the year end for balances. No rate, no rank.
- Guard: where the warehouse has a current market cap, shares x latest close must be within a factor of 2 of it, otherwise the stock is left out and named in the log.
- Rank each of the two (1 = highest), add the two ranks, rank the sum (1 = best); ties by higher earnings yield, then ticker. No ranking on a day with fewer than 10 stocks.
- Ranking days: the last session of every month since the first day with enough stocks, and the latest session. Each day uses only what was known then: the newest year whose `known_from` is on or before it, and not older than 18 months.
- It ranks today's tracked stocks, so stocks that left the list are missing from the past. The wiki says so.

**`known_from`:** the earliest `published_at` of that stock's year result with the same `period_end` in `silver_financial_results`; otherwise year end + 60 days (India) or + 90 days (US) with `known_from_estimated: true`. The score on a stock row is the newest with `known_from` on or before `as_of`, not older than 18 months.

## Task 1: indexes in Data

Owns `config/indexes.py`, `etl/update_stock_list.py`, `config/defaults/universe.json`, `jobrunner/platform/market.py`, `platform/search.py`, and their tests. Shared: `platform/schemas.py`, `wiki.py`, `README.md`, `CLAUDE.md`.

- Registry: `niftybank` from `https://www.niftyindices.com/IndexConstituent/ind_niftybanklist.csv` (source `nifty`; 14 members on 1 Jan 2027, accept 10 to 20) and `sensex` from a new source `bse`: `https://www.bseindices.com/AsiaIndexAPI/api/Codewise_Indices/w?code=16`, JSON `{"Table": [{"SCRIP_CODE": "532921", "TransDate": ..., ...}]}`, needs `Referer: https://www.bseindices.com/`; exactly 30 members. Each `Index` also gets its price ticker.
- The BSE source gives BSE codes. Turn them into tickers through `bronze_instruments`: the `bse` row with that `code`, then the NSE row with the same `isin` (`<symbol>.NS`); without one, `<bse symbol>.BO`. The cached list in `state/indexes/sensex.json` must survive this: keep what was read (codes) in the cache and do the mapping on each run. If a code can't be mapped, log it and go on; the rest of the index stays. A list that can't be read or has an unbelievable number of members changes nothing for that index, as today.
- Tests that say an index of a known source needs only one entry stay true.
- Default universe: indices `^NSEBANK` and `^BSESN`; stocks AUBANK, CANBK, IDFCFIRSTB, PNB, UNIONBANK, YESBANK (`.NS`, enabled, with names). All 30 SENSEX members are tracked already.
- Look for every place that treats index rows specially (`is_index_ticker`, `^NSEI`, `index_ticker`, QA, models, portfolio summary, predictions, page data) and make sure two more index tickers don't become stocks, model inputs or a second calendar. The benchmark stays the Nifty 50. Show it with a test.
- Overview `indexes` and search as in the contract: "nifty" finds Nifty 50 then Bank Nifty; "bank nifty", "nifty bank", "banknifty" find Bank Nifty; "sensex" and "bse sensex" find SENSEX; "bank" finds Bank Nifty and then the bank stocks as before. What "nifty" and US searches return for the first index stays the same.

## Task 2: scores in Data

Owns new files `etl/ingest_annual_statements.py`, `etl/build_stock_scores.py`, `jobrunner/platform/scores.py`, and the DDL modules, `config/settings.py` table keys, `config/store.py`, `jobrunner/jobs.py`, `run_pipeline.py`, `platform/warehouse.py`, `platform/routes.py`, `platform/stock_rows.py`, `page_data.py` and their tests. Shared: `platform/schemas.py`, `wiki.py`, `README.md`, `CLAUDE.md`. The commit `4bb771f` (`update_stock_list`) shows every place a new table and job must be added.

- `bronze_annual_statements`: one row per `ticker` and `period_end`, figures in the currency they were reported in (`currency`), upserted on that key. Only the lines the rules need. A year with neither net income nor total assets is not stored. An empty or failed answer never overwrites stored figures with nulls.
- Job `ingest_annual_statements` (+ `us_` twin), follows the `fundamentals` switch. A stock is asked again when it was last asked over 7 days ago, was never asked, or had a split since. Use at most 4 threads and the existing pacing and retry helpers for Yahoo, if any. One stock failing never stops the job; failures are in the run state.
- Job `build_stock_scores` (+ twin) after `transform_gold` writes `gold_piotroski_scores` and `gold_magic_formula_ranks` in full each time. The score functions are pure (frames in, frames out) and vectorised: under 60 s and 1 GB for 503 US stocks with 5 years.
- Both jobs are optional steps in `run_pipeline.py`: a failure is logged and the run goes on.
- API as in the contract. The tables are read through `Warehouse` with projected columns and memoised by table versions, and prepared in `page_data.py` with the rest. A missing table is not an error.
- US tables, jobs, runs and wiki entries stay hidden from accounts without US access; the existing walking tests cover the new route, tables and jobs.

## Task 3: the chart

Owns `FinAiMine-UI/src/features/chart/**`, `src/features/formula/**`, `src/features/glossary/**`. Also adds to `src/data/contract.ts`, `http.ts`, `queries.ts` and the sample data: the `scores` endpoint and the three stock-row fields (Task 4 uses them; add these first).

**One of each**

- Indicator menu: clicking (or Enter on) an entry that is on the chart removes it; otherwise it adds it. One undo step either way. The row shows "On chart" with the tick, and on hover or keyboard focus "Remove" in the same space, so nothing moves. `role="option"` gets `aria-checked`. Status: "Added SMA 20" / "Removed SMA 20".
- The same for saved formulas in the menu (same name = same formula).
- In the Formula panel, plotting a formula whose name is on the chart replaces that one in place (same id, place and pane height, one undo step). It doesn't add a second and doesn't remove it.
- The rule lives in `layoutReducer`, not only in the menu: adding a kind that is there changes nothing.
- Saved layouts: exact repeats (same kind and parameters, or same formula name) collapse to the first when read. Two of one kind with different parameters (SMA 20 and SMA 50 saved earlier) both stay until the person removes them; the menu then says "2 on chart" and one click removes both.

**Golden Cross** (`golden_cross`, group Trend, price pane, defaults 50 and 200, fast < slow): the two simple averages as lines, a marker where the fast one crosses above the slow (golden cross) and another where it crosses below (death cross). The two markers differ by shape and place, not only by colour. The averages are of closes that exist; a session without one has no value. A cross is between two neighbouring sessions that both have both averages; touching without crossing is not a cross. The legend shows both averages, and the latest cross up to the crosshair's bar with its date ("Golden cross 12 Nov 2026"). Works on D, W, M; with too little history it says what it waits for, like the others. Keywords: crossover, death cross, 50 200, moving average.

**Piotroski F-score** (`piotroski`) and **Magic Formula** (`magic_formula`), new group "Fundamentals", own pane, not on intraday ranges, daily/weekly/monthly:

- Data from `/api/stocks/{symbol}/scores`, fetched only when one of them is on the chart. They go to the indicator beside the bars, like the Nifty closes do for `vs Nifty`, so their arrival doesn't reset zoom.
- Piotroski: a step line from 0 to 9. A bar's value is the newest score with `known_from` on or before the bar's date, none before the first and none once it is over 18 months past `period_end`. Axis fixed 0 to 9. Legend: "7 of 9 · year to Mar 2026".
- Magic Formula: a step line from 0 to 100, the share of the other ranked stocks it beats: `(ranked - rank) / (ranked - 1) * 100`. Higher is better, as with the F-score. A bar's value is the newest ranking day on or before it, none once that is over 45 days old. Legend: "rank 12 of 48 · earnings yield 6.1% · return on capital 34.0%".
- No score: the pane stays and its legend says why: "Not scored: banks and insurers don't report the figures it needs", "Not ranked: financial and utility companies are left out", or "No annual figures yet".
- Table view, keyboard announcements, glossary terms (`piotroski`, `magic_formula`, `golden_cross`; say what it is, never what to do), legends and settings work as for the others. Funds stay without an indicator menu.

## Task 4: Markets, stock details and the stock list

Owns `FinAiMine-UI/src/features/markets/**`, `src/pages/Markets*`, `src/features/search/**`, `src/features/stock/**`, `src/features/screener/**`, `src/pages/Stock*`, `src/app/country/**`, `src/lib/prefs/**`, and sample overview/search data. Adds the overview's `indexes` type to `contract.ts`.

- **Index choice:** a segmented control "Nifty 50 | Bank Nifty | SENSEX" in the map's and in the index panel's head. Both show the same choice, kept in the address as `?index=niftybank` (none for the country's main index; an unknown value is the main index; changing it replaces the history entry and keeps the scroll position). No control for a country with one index, or when the server sends no `indexes`.
- Panel and map follow the choice: title, level, day change, chart, texts for screen readers and empty states. An index with stocks but without prices yet says so in the panel, and its map still works. `vs Nifty` and everything else keep the country's main index.
- A search result for an index opens Markets with that index chosen.
- At 390 px the controls fit without sideways scrolling.
- **Stock page, Details:** a section "Scores" after Fundamentals. Piotroski: "7 of 9", the year, and the nine checks in plain words, each with passed / not passed / not known as icon and text. Magic Formula: rank of how many, earnings yield, return on capital, ranking day. Or why there is none (same words as Task 3). Not for ETFs or when the server has no such endpoint (404 from an older server hides the section).
- **Stock list:** two optional columns, hidden at first, sortable with empty ones last: "F-score" and "Magic rank".

## Review focus

1. Anything that turns the two new index tickers into stocks or changes the Nifty 50 benchmark.
2. Look-ahead: a score shown before its year was published.
3. Currency and share-count mistakes in the Magic Formula (INFY, HCLTECH, WIPRO; stocks with a recent split).
4. A saved layout losing an indicator that wasn't an exact repeat; undo after a removal.
5. India's existing answers: only additions (`python -m scripts.market_baseline`).

## Finish

Full suites of both repositories, type check, lint and build; a run of the new jobs on a copy of the real tables with the scores of a few stocks worked out by hand; a browser check at 1440 and 390 px. Installing needs the owner's word: it adds six stocks and two indexes to the live list.
