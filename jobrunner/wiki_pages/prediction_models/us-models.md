### The three active US models

Every US training run fits three gradient-boosted tree models (`HistGradientBoostingRegressor`) from zero for each of the eight horizons (`1D` through `1Y`). They read only US data from `us_gold.stock_features` and, for sector grouping, `us_silver.company_profile`.

| Model | How it fits | Inputs used | Size reduction |
|---|---|---|---|
| `pooled-gb` v3.0 (Market-wide, default) | One shared fit across all non-index US stocks | 20 shared inputs | None |
| `stock-gb` v1.0 (Stock-specific) | One small fit per stock (needs 250+ labelled rows) | 20 shared inputs at every horizon | Yes |
| `sector-gb` v1.0 (Sector peers) | One fit per sector group (needs 250+ labelled rows) | 34 inputs (own, peer, market) | Yes |

A retired model id, `per-stock-gb` (`v2.0-return-gb`), is no longer trained. If legacy rows exist in `us_gold.predictions`, they are imported once as `per-stock-gb` `1D` guesses so historical comparisons remain visible.

### What inputs the US models use — and what they lack

All three models calculate their inputs directly from adjusted close (`adj_close`, past prices rewritten for splits and dividends) aligned to the S&P 500 (`^GSPC`) session calendar. Missing values stay missing (`NaN`); they are never filled with zeros.

The **20 shared inputs** are:

- **Past returns (`ret_1`, `ret_2`, `ret_5`, `ret_10`, `ret_21`, `ret_63`, `ret_126`, `ret_252`):** trailing price changes over 1 to 252 trading sessions.
- **Moving-average ratios (`ratio_sma20`, `ratio_sma50`, `ratio_sma200`):** adjusted close divided by its 20-, 50- and 200-session averages.
- **Momentum and trend (`rsi_14`, `macd_hist_pct`):** 14-session RSI and MACD histogram scaled by price.
- **Risk and range (`volatility_20d`, `dist_52w`):** 20-session annualised return volatility and position inside the 252-session range.
- **Market context (`excess_return`, `mkt_med_ret_5`, `mkt_med_ret_21`, `mkt_med_ret_63`, `mkt_med_ret_252`):** stock 1-session return minus the S&P 500 1-session return, and the same-day cross-stock median returns across all tracked non-index US stocks.

The **14 peer inputs** used only by `sector-gb` add leave-one-out average peer returns over 1, 5, 21, 63, 126 and 252 sessions (`sec_*`), stock return minus peer mean (`secrel_*` at 5, 21, 63, 252), and peer mean minus whole-market median (`secmkt_*` at 5, 21, 63, 252). Each peer mean excludes the stock itself and needs at least 2 other valid peers on that day. Sector groups use the company's sector when at least 4 tracked stocks share it, falling back to `macro` when at least 3 share it, and otherwise `Other`. Stocks without a sector or profile form the group `Funds`. Today's sector labels from `us_silver.company_profile` are applied across history.

**What the US models do not use:**

- **No ownership inputs:** `us_silver.shareholding` holds only a dated snapshot pair (`insiders_pct` and `institutions_pct`) with no free historical archive, so no US model reads it. `stock-gb` uses only the 20 shared inputs at every horizon, including `3M`, `6M` and `1Y`.
- **No delivery inputs:** US exchanges do not publish daily delivery percentages, so no delivery feature exists.

### How a model turns raw training labels into a guess

For each horizon `h`, the target label is the forward return on `adj_close`: `adj_close[t + h] / adj_close[t] - 1`.

1. **Cap extremes (winsorise):** training labels are clipped to their 1st and 99th percentiles so rare crashes or spikes do not dominate tree splits.
2. **Subtract the usual move:** each model fits on `label - median(label)` during training, and subtracts the median of its own in-training predictions at forecast time.
3. **Shrink narrow models (`size_weight`):** because overlapping 1-year windows share most days, `stock-gb` and `sector-gb` multiply each guess by `periods / (periods + 30)`, where `periods = unique_dates / horizon_sessions`. This shrinks the size toward zero without changing the sign.
4. **Apply the sign rule:** values `>= 0` become `UP`, and values strictly `< 0` become `DOWN`.

Because `pooled-gb` subtracts its in-training median prediction and uses whole-market measures shared across stocks on the same day, many stocks can receive the exact same prediction — including **`0.0%`**, which means the model saw no difference from the usual move. Because `>= 0` maps to `UP`, those guesses are stored and scored as `UP`, but they are **not** a forecast of a rise, and the dashboard and the Assistant show them as "No change". In the first full US training (30 December 2026), `pooled-gb`'s `1D` guess was exactly `0.0%` for 454 of 502 stocks.

Tree settings:

- `pooled-gb`: `max_iter=100`, `learning_rate=0.05`, `max_depth=4`, `min_samples_leaf=min(50, max(5, rows // 10))`.
- `stock-gb`: `max_iter=60`, `learning_rate=0.05`, `max_depth=2`, `min_samples_leaf=40`.
- `sector-gb`: `max_iter=100`, `learning_rate=0.05`, `max_depth=4`, `min_samples_leaf=min(50, max(5, rows // 10))`.

See [How to read a US prediction](/wiki?entry=model:us-overview) and [How the US models are tested and scored](/wiki?entry=model:us-testing).
