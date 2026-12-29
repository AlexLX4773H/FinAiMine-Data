### What the market-wide model does

The Market-wide model is the app's default. It studies the past of every tracked stock together, looking for price patterns that were followed by better or worse returns than usual, whichever company they came from. It is like a doctor who learns from every patient in the hospital instead of just one.

The benefit is experience: all the stocks together give far more past examples than any single stock has. The cost is that it knows nothing special about Example Motors beyond its recent price behaviour.

In the app its id is `pooled-gb`, version `3.0`. It is trained once per horizon, so there are 8 fitted versions, one for each period from `1D` to `1Y`. An index such as Nifty 50 is never one of the stocks it learns from. Its `1D` guesses are also copied into the older `gold.predictions` table.

![Market-wide pooled fit showing past rows from Stock A, Stock B, and Stock C entering one shared model fit per horizon with 20 inputs and no size weight, then producing a separate guess for each stock.](../../static/wiki/pooled-fit.svg)

In the diagram, past rows from Stock A, Stock B, and Stock C all feed one shared fit for each horizon. That single fit then scores today's row for each stock separately to output a guess per stock.

### Inputs used and missing tables

`pooled-gb` uses all 20 shared inputs (`FEATURE_COLS`): 16 inputs measured from each stock's own price history (plus its return relative to Nifty 50) and 4 whole-market median return inputs (`mkt_med_ret_5`, `mkt_med_ret_21`, `mkt_med_ret_63`, `mkt_med_ret_252`).

It does not use shareholding filings or company sector profiles. If `silver.shareholding` or `silver.company_profile` is missing or empty, `pooled-gb` still runs normally. Full definitions and formulas for all 20 inputs live on [Every data point the models use](/wiki?entry=model:inputs).

### Formula for a pooled guess

After clipping extreme labels, subtracting the training median return, and fitting the trees, `pooled-gb` applies no size weight. Its final output is simply the tree output minus the median prediction on the training set.

```text
predicted_return = raw_model_output - median(training_predictions)
```

Meaning: take the fitted model's guess for a stock today and subtract the model's middle guess across all training rows.

Teaching example for Example Motors: suppose the pooled trees output `+1.1%` for a `1D` row, and the median training prediction was `+0.3%`.

```text
+1.1% - +0.3% = +0.8%   (direction: UP)
```

The final value is rounded to 6 decimal places when saved in `gold.prediction_guesses`. Because `implied_close` uses the unrounded return multiplied by ordinary close, small rounding differences of a paisa are possible.

### Why nearly every stock can get the same direction

On any single date, the 4 whole-market median inputs (`mkt_med_ret_k`) are identical for every stock.

Teaching example: suppose on one trading day, three stocks have 5-session returns of `-2%`, `+1%`, and `+6%`. When sorted, the middle value is `+1%`.

```text
sorted 5-session returns: -2%, +1%, +6%  ->  mkt_med_ret_5 = +1%
```

Every stock receives `mkt_med_ret_5 = +1%` on that date. Because `pooled-gb` pools all dates together and only centres its predictions across the entire training history (never balancing UP and DOWN inside a single day), a shared market condition can push nearly every stock's guess above zero or below zero at the same time.

The dashboard shows a plain notice when at least 90% of 20 or more displayed guesses point the same way. Subtracting the training median does not prevent that clustering on a single day.

### Settings and limits

| Setting | Value |
|---|---|
| Model ID and version | `pooled-gb` `3.0` |
| Max trees (`max_iter`) | 100 (ceiling; early stopping can trigger above 10,000 rows) |
| Max depth (`max_depth`) | 4 (at most 16 end points per tree) |
| Learning rate | 0.05 |
| Minimum rows per leaf | `min(50, max(5, rows // 10))` |
| Random seed | 42 |
| Size weight | None (weight is always 1.0) |

Minimum row rules still apply: the training frame needs at least 20 matured rows overall for a horizon to fit, and a stock needs at least 80 valid adjusted-price sessions on the market calendar (plus a price for the newest session) to receive a new guess. Index tickers such as `^NSEI` are excluded.

Because the pooled training set across dozens of stocks and 10 years normally exceeds 10,000 rows, scikit-learn's `early_stopping='auto'` setting is active by default and may stop before 100 trees. That behaviour comes from the library and can change by version.

### Retired model note: per-stock-gb

Before the multi-horizon models existed, the warehouse ran a single-horizon model called `per-stock-gb` (`v2.0-return-gb`, labelled **One model per stock (retired)**). It fitted one model per stock for the next trading session (`1D`) only.

It is no longer trained. When `gold.prediction_guesses` is empty on a fresh install that still has legacy `gold.predictions` rows, the scoring job imports those old rows once as `per-stock-gb` so they remain visible on the leaderboard.
