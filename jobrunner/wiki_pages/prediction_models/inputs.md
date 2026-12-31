### Source to input map

All active models read from the same price pipeline, plus up to two optional NSE filing tables.

| Source | Warehouse table | What models read |
|---|---|---|
| Yahoo Finance and NSE index archive | `bronze.prices` to `silver.prices` to `gold.stock_features` | `adj_close`, `close`, and `volume` (calendar only) |
| NSE shareholding filings (optional) | `silver.shareholding` | Quarterly promoter, DII, and FII percentages (`stock-gb` at 3M+) |
| NSE company profiles (optional) | `silver.company_profile` | Latest `macro` and `sector` labels (`sector-gb`) |

![Data lineage diagram showing bronze.prices to silver.prices to gold.stock_features rebuilt into 20 shared inputs for all three active models, while optional NSE filings feed silver.shareholding for stock-gb (3M to 1Y) and silver.company_profile for sector-gb, and listing unused tables.](../../static/wiki/data-lineage.svg)

Even though `gold.stock_features` already stores columns like `rsi_14`, `macd_hist`, and `dist_52w`, the training code does **not** use those pre-calculated indicator columns. It recalculates all 20 shared inputs directly from `adj_close`.

### Close versus adjusted close

`close` (ordinary close) can be rescaled after a split or spin-off. `adj_close` (adjusted close) rewrites past prices to account for share splits and dividends so a 2-for-1 split does not look like a sudden `-50%` crash.

When a dividend, split or spin-off appears and the download omits older stored closes from before the event, the daily job requests the stock's full history. If too many days are missing or the request fails, the job keeps that stock's previous prices and retries on the next run.

In `gold.stock_features`, `sma_20/50/200`, `macd_hist`, `rsi_14`, and `dist_52w` use ordinary `close`. Gold's `volatility_20d` and `excess_return` read `silver.prices.daily_return`, which uses `adj_close` with a fallback to `close`.

The prediction models recalculate every shared indicator strictly from positive `adj_close` only. Ordinary `close` is kept solely as `origin_close` (the starting rupee price used to compute `implied_close`).

### How sessions are counted

First, the code builds a market calendar of real trading days:

- Every date present for Nifty 50 (`^NSEI`), **plus**
- Every date on which at least **10%** of then-active non-index stocks (and at least 1 stock) traded with `volume > 0`.

If a table has no `volume` column, only `^NSEI` dates are used (falling back to all dates if `^NSEI` is absent). Holiday rows repeated by a data source are filtered out before feature calculation.

Returns (`ret_k`) count steps along this **market calendar**, keeping missing-session gaps exact. Moving averages, RSI, MACD, volatility, and the 52-week position count the **stock's own** calendar-filtered price rows.

### All twenty shared inputs

The table below lists every column in `FEATURE_COLS` by its exact name. All 20 are computed strictly from data on or before that row's date.

| Input name | Plain question | Units / when missing |
|---|---|---|
| `ret_1` | Return over last 1 session? | Decimal; missing if either price absent |
| `ret_2` | Return over last 2 sessions? | Decimal; missing if either price absent |
| `ret_5` | Return over last 5 sessions? | Decimal; missing if either price absent |
| `ret_10` | Return over last 10 sessions? | Decimal; missing if either price absent |
| `ret_21` | Return over last 21 sessions (~1M)? | Decimal; missing if either price absent |
| `ret_63` | Return over last 63 sessions (~3M)? | Decimal; missing if either price absent |
| `ret_126` | Return over last 126 sessions (~6M)? | Decimal; missing if either price absent |
| `ret_252` | Return over last 252 sessions (~1Y)? | Decimal; missing if either price absent |
| `ratio_sma20` | Price vs 20-row average? | Ratio (`1.0` = equal); needs 20 rows |
| `ratio_sma50` | Price vs 50-row average? | Ratio (`1.0` = equal); needs 50 rows |
| `ratio_sma200` | Price vs 200-row average? | Ratio (`1.0` = equal); needs 200 rows |
| `rsi_14` | Balance of recent gains vs losses? | 0 to 100; needs 14 rows; missing if 0 losses |
| `macd_hist_pct` | Short vs long momentum gap / price? | Fraction of price; needs ~34 rows |
| `volatility_20d` | Yearly-scaled swing of daily moves? | Decimal; needs 20 daily returns |
| `excess_return` | 1-session move minus Nifty 50? | Decimal; missing if either return absent |
| `dist_52w` | Position inside 252-row high/low band? | 0 to 1; needs 20 rows; missing if high = low |
| `mkt_med_ret_5` | Middle 5-session move across stocks? | Decimal; same for every stock that day |
| `mkt_med_ret_21` | Middle 21-session move across stocks? | Decimal; same for every stock that day |
| `mkt_med_ret_63` | Middle 63-session move across stocks? | Decimal; same for every stock that day |
| `mkt_med_ret_252` | Middle 252-session move across stocks? | Decimal; same for every stock that day |

### Formulas and small examples

**Past returns (`ret_k`, for `k` = 1, 2, 5, 10, 21, 63, 126, 252)** measure how much the adjusted close changed over `k` market-calendar sessions.

```text
ret_k = (adj_close[t] / adj_close[t - k]) - 1
```

Meaning: divide today's adjusted close by the adjusted close `k` market sessions ago, then subtract one. Example Motors teaching example: ₹204 today versus ₹200 five sessions ago gives `ret_5 = (204 / 200) - 1 = +0.02` (`+2%`).

**Moving-average ratios (`ratio_sma20`, `ratio_sma50`, `ratio_sma200`)** compare today's price to the simple average of the stock's last 20, 50, or 200 own rows.

```text
ratio_smaN = adj_close / mean(last N adj_close values)
```

Meaning: values above `1.0` sit above the recent average; below `1.0` sit below it. Teaching example: price ₹210 with a 20-row average of ₹200 gives `ratio_sma20 = 1.05`.

**RSI (`rsi_14`)** tracks whether recent day-to-day changes have been mostly gains or mostly losses, smoothed with exponential weights (`alpha = 1/14`, minimum 14 rows).

```text
avg_gain = EWM(max(change, 0), alpha = 1/14)
avg_loss = EWM(max(-change, 0), alpha = 1/14)
rs       = avg_gain / avg_loss     (missing if avg_loss = 0)
rsi_14   = 100 - (100 / (1 + rs))
```

Meaning: values closer to 100 mean stronger recent gains; closer to 0 mean stronger losses. If there were no losses at all (`avg_loss = 0`), `rsi_14` is stored as missing (`NaN`), not `100`. Teaching example: if `avg_gain = 2` and `avg_loss = 1`, `rs = 2` and `rsi_14 = 100 - (100 / 3) = 66.7`.

**MACD histogram fraction (`macd_hist_pct`)** checks whether a faster trend average (12 rows) is speeding ahead of or falling behind a slower one (26 rows), compared with its own 9-row smoothed line, divided by price so expensive and cheap shares stay comparable.

```text
macd          = EWM(adj_close, span=12) - EWM(adj_close, span=26)
signal        = EWM(macd, span=9)
macd_hist_pct = (macd - signal) / adj_close
```

Meaning: positive values mean short-term momentum sits above its recent average; it is a decimal fraction of price (not multiplied by 100). Teaching example: `macd = 3`, `signal = 2`, `adj_close = ₹200` gives `macd_hist_pct = (3 - 2) / 200 = +0.005` (`0.5%` of price).

**Volatility (`volatility_20d`)** measures how jumpy the stock's own daily percentage moves were over the last 20 rows, scaled up to an annual figure using `sqrt(252)`.

```text
volatility_20d = std(last 20 own daily returns) * sqrt(252)
```

Meaning: multiply the 20-day standard deviation of own adjusted-close returns by roughly `15.87` to express noise on a yearly scale. Teaching example: a daily standard deviation of `0.01` (`1%`) gives `0.01 * 15.8745 = 0.1587` (`15.9%` annualised).

**Excess return (`excess_return`)** asks whether the stock beat or trailed the Nifty 50 index on that single session.

```text
excess_return = ret_1 - nifty_ret_1
```

Meaning: subtract Nifty 50's calendar-aligned 1-session adjusted return from the stock's `ret_1`. Teaching example: Example Motors `+2.0%` and Nifty 50 `+0.5%` gives `excess_return = +0.015` (`+1.5` percentage points).

**52-week position (`dist_52w`)** shows where today's price sits between the lowest and highest adjusted close over the stock's last 252 own rows (starting after 20 rows).

```text
dist_52w = (adj_close - min_252) / (max_252 - min_252)
```

Meaning: `0` is at the low, `1` is at the high, and `0.5` is halfway. It is missing if the high equals the low. Teaching example: low ₹160, high ₹240, today ₹220 gives `(220 - 160) / (240 - 160) = 0.75`.

**Market median returns (`mkt_med_ret_k`, for `k` = 5, 21, 63, 252)** take the middle `ret_k` across all non-index stocks on the same date (including the stock itself).

```text
mkt_med_ret_k = median(ret_k across all non-index stocks on date)
```

Meaning: one number shared by every stock on that date representing the typical market move. Teaching example: returns `-2%`, `+1%`, `+6%` give `mkt_med_ret_5 = +1%` (`+0.01`).

### The other 23 inputs and model matrix

The 20 shared inputs above cover the core price panel. The remaining 23 inputs are documented on their model pages:

- **9 shareholding inputs** (`sh_*`): see [Stock-specific model](/wiki?entry=model:stock-gb).
- **14 sector peer inputs** (`sec_*`, `secrel_*`, `secmkt_*`): see [Sector peers model](/wiki?entry=model:sector-gb).

| Input group | Count | Models that use it |
|---|---:|---|
| Own price inputs (`ret_*`, `ratio_sma*`, `rsi_14`, `macd_hist_pct`, `volatility_20d`, `excess_return`, `dist_52w`) | 16 | All 3 active models |
| Market median inputs (`mkt_med_ret_*`) | 4 | All 3 active models |
| Shareholding inputs (`sh_*`) | 9 | `stock-gb` only (3M, 6M, 1Y) |
| Sector peer inputs (`sec_*`, `secrel_*`, `secmkt_*`) | 14 | `sector-gb` only |

Current models keep missing values missing (`NaN`) and never zero-fill them. Inputs that hold only one constant value in a training set are dropped before fitting.

### Data stored but NOT used by current models

The warehouse collects several other datasets for charts, screening, and research that the current prediction models do **not** read:

- News headlines and sentiment scores (`silver.news`, `gold.sentiment_agg`)
- NSE delivery volume and delivery percentages (`bronze.bhavcopy`)
- Company fundamentals, EPS, P/E ratios, and financial results (`silver.fundamentals`, `silver.financial_results`)
- 5-minute intraday price bars (`bronze.prices_intraday`)
- Mutual fund NAVs (`silver.mutual_funds`, `silver.fund_nav_cache`)

Trading `volume` is never given to the models as an input feature either; it is used only to help decide which dates count as market-calendar trading days.
