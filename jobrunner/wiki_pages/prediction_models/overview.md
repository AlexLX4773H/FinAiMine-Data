### What a prediction is

A prediction is a small computer model's estimate of how far a stock's price might move over a chosen number of trading days, compared with its usual historical move.

Every guess contains two main pieces of information: a direction (`UP` or `DOWN`) and an estimated return percentage. For example, `+1.5%` means the model expects the stock to do about 1.5 percentage points better than its usual move over that period. The app then shows it as if it were a move from today's price, which is a simplification explained under "What a prediction cannot tell you" below.

That number is never a probability, a confidence score, or financial advice. It does not mean "1.5% chance of rising" and it does not mean a move is likely.

### Following one guess from start to finish

This guide uses a fictional company called Example Motors. All of its numbers are invented for teaching.

At the end of a trading session (one day the stock market is open), Example Motors has an ordinary closing price of ₹200. The model runs for the `1W` horizon (5 trading sessions) and outputs a predicted return of `+0.015`, shown as `+1.5%`.

Because `+1.5%` is zero or higher, the direction is `UP`. The app also calculates an implied close (a rough price estimate) by multiplying the ordinary closing price by `1 + predicted return`.

```text
implied_close = round(origin_close * (1 + predicted_return), 2)
```

Meaning: multiply the ordinary closing price by one plus the decimal predicted return, then round to two decimals.

Teaching example for Example Motors:

```text
200 * (1 + 0.015) = 200 * 1.015 = ₹203.00
```

A predicted return of `0%` or higher is always labelled `UP`. Any value strictly below `0%` is labelled `DOWN`.

![Prediction pipeline flow from daily prices and optional NSE filings through cleaning, inputs, three models, saved guesses, waiting, and scoring, with new prices feeding future training runs and no arrow from scores back to training.](../../static/wiki/overview-flow.svg)

Reading the diagram from top to bottom:

1. Daily prices from Yahoo Finance and NSE enter the warehouse, along with optional NSE corporate filings. After a dividend, split or spin-off, the job reloads earlier prices if the download omits any stored closes from before the event.
2. Cleaning and alignment build the Silver and Gold tables.
3. The model code recalculates its inputs directly from adjusted close (prices rewritten for splits and dividends).
4. Three separate models fit from zero on historical data, once per horizon (8 horizons total).
5. Each run appends new guesses to an append-only ledger (`gold.prediction_guesses`).
6. The platform waits until the target trading session finishes (strictly after 15:45 IST).
7. A scoring job compares each matured guess against actual prices and writes the outcome once.

A separate green dashed path shows new daily prices arriving and changing future training runs. There is no arrow from scored outcomes back to training: the models never read their past scores to fix their own mistakes.

### The eight horizons

A horizon is how many market-calendar trading sessions ahead the model looks. Weekends and market holidays are not counted. The two longest horizons are marked experimental because 10 years of daily data contain very few non-overlapping 6-month or 1-year stretches.

| Horizon | Trading sessions | Experimental |
|---|---:|---|
| `1D` | 1 | No |
| `2D` | 2 | No |
| `1W` | 5 | No |
| `2W` | 10 | No |
| `1M` | 21 | No |
| `3M` | 63 | No |
| `6M` | 126 | Yes |
| `1Y` | 252 | Yes |

### Meet the three models

Three active models run whenever training executes. Each model reads historical price patterns and makes its own guesses for all eight horizons.

| Model | How it fits | Inputs used |
|---|---|---|
| `pooled-gb` v3.0 (Market-wide, default) | One shared fit across all non-index stocks | 20 shared inputs; no size reduction |
| `stock-gb` v1.0 (Stock-specific) | One small fit per stock (needs 250+ labelled rows) | 20 below 3M, 29 from 3M (+ shareholding); size reduced |
| `sector-gb` v1.0 (Sector peers) | One fit per sector group (needs 250+ labelled rows) | 34 inputs (own, peer, market); no shareholding; size reduced |

A fourth model id, `per-stock-gb` (`v2.0-return-gb`), is retired. It predicted `1D` only and is no longer trained; old rows from `gold.predictions` were imported once so past comparisons remain visible.

### Where guesses and answers live

Guesses and results are kept in four Gold tables:

- `gold.prediction_guesses` keeps every guess from every model and run (rows are only added, never overwritten).
- `gold.prediction_outcomes` stores each matured guess's result once (insert-only).
- `gold.prediction_backtests` stores summary scores from testing on past history.
- `gold.predictions` holds only the default model's (`pooled-gb`) `1D` guesses for older readers, labelling directions `BULLISH` or `BEARISH` instead of `UP` or `DOWN`.

### Three minimums you will see often

A stock must pass different row checks at different steps:

- **80 sessions** of valid adjusted prices on market-calendar dates are required before a stock receives a live guess or enters a backtest test fold.
- **20 finished training rows** overall are required before a horizon fits at all.
- **250 labelled rows** per stock (`stock-gb`) or per sector group (`sector-gb`) are required before those narrower models fit that stock or group.

If a stock does not have a price row for the newest market session, it receives no new guess on that run and keeps its previous guess.

### What a prediction cannot tell you

The models remove the usual historical drift (the typical upward or downward move over that horizon) when they learn, and they never add that drift back. Yet `implied_close` adds the drift-adjusted return straight onto today's ordinary close, and live scoring checks the `UP`/`DOWN` sign against the raw price move versus zero. See [How the models learn](/wiki?entry=model:learning) and [How live guesses are scored](/wiki?entry=model:scoring) for what this mismatch means when you read a guess.

The system never calculates or displays a confidence percentage or win probability for an individual guess. It also does not measure which input was "most important" for a forecast. In historical testing on 73 instruments, most model-and-horizon pairs scored below simply guessing `UP` every time; see [How the models are tested on the past](/wiki?entry=model:backtesting).

### Words used in this guide

| Term | Plain meaning |
|---|---|
| Trading session | One day the Indian stock market is open and recorded in the market calendar |
| Ordinary close | The actual closing share price printed at the end of a trading day (`close`) |
| Adjusted close | Past closing prices rewritten to account for share splits and dividends (`adj_close`) |
| Label | The real future return attached to a past row so a model can learn from it |
| Usual drift | The middle (median) historical return seen during training for a horizon |
| Size weight | A multiplier between 0 and 1 that shrinks guesses toward zero when little separate history stands behind them |
| Walk-forward test | Testing on later periods the model did not see when it was fitted |
