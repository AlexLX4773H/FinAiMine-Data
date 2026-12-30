### How testing on the past works

Each training run tests all three active US models on historical data using an expanding **walk-forward backtest**.

1. History is sorted by S&P 500 (`^GSPC`) trading sessions and split starting at the exact midpoint (`n // 2`).
2. The test moves forward in yearly steps (folds) of **252 trading sessions**.
3. On each fold, the model trains only on past rows whose future answer finishes strictly before the test block begins (a purge gap):

```text
allow training row if: train_calendar_index + h < test_start_index
```

4. A test row is scored only if the stock already had at least **80 valid adjusted-price sessions** on that date. Each horizon needs at least **20 training rows** overall.
5. Every model and horizon is compared with two simple baselines:
   - **Direction (`right_pct`) vs "Always up":** `UP` is right when actual return `> 0`; `DOWN` is right when actual return `< 0`; exactly `0` is wrong for both. "Always up" guesses `UP` on every row.
   - **Average error (`MAE`) vs zero guess (`baseline_mae`):** average absolute distance between guess and actual return, compared with always guessing `0%`.
6. Because daily rows on longer horizons overlap heavily, the backtest also records the approximate count of separate periods: `periods = max(1, unique_tested_dates // horizon_sessions)`.

### Why testing today's S&P 500 flatters the result

The starting US universe is **today's** S&P 500 membership (503 share classes). When you test today's index members on past years (ten years of prices, of which about the last five are scored), companies that dropped out of the index (because they failed, shrank, merged or were removed) are missing from the data.

Testing only the survivors flatters historical returns and makes long-horizon "always up" and model accuracy look stronger than what someone choosing from the live index in real time would have seen. Read every historical result below with that limitation in mind.

### First full US training results (30 December 2026)

502 US stocks, tested from **28 December 2021**. The end depends on the horizon, because an answer must be known: the short horizons end in December 2026, `1M` in November 2026, `3M` in September 2026, `6M` in June 2026 and `1Y` in December 2025. "Right" is how often the direction (`UP` or `DOWN`) matched the real move; "Always up" is how often guessing `UP` every time was right. Numbers are rounded to one decimal.

| Horizon | `pooled-gb` right % | `stock-gb` right % | `sector-gb` right % | Always up % | Separate periods |
|---|---:|---:|---:|---:|---:|
| `1D` | 49.0 | 50.0 | 49.9 | 51.4 | 1255 |
| `2D` | 49.5 | 50.1 | 49.8 | 52.1 | 627 |
| `1W` | 49.8 | 50.1 | 50.3 | 52.9 | 250 |
| `2W` | 49.5 | 50.3 | 49.8 | 53.5 | 124 |
| `1M` | 49.6 | 50.6 | 49.9 | 54.0 | 58 |
| `3M` | 49.1 | 51.0 | 50.5 | 57.0 | 18 |
| `6M` | 52.4 | 51.1 | 52.0 | 61.5 | 8 |
| `1Y` | 55.2 | 53.8 | 53.4 | 67.0 | 3 |

`stock-gb`'s "always up" differs from the other two models by at most `0.1` percentage points.

Reading those numbers plainly:

- **No model beats "always up" at any horizon.** Even at `1Y`, where `pooled-gb` reached `55.2%`, simply saying `UP` every time was right `67.0%` of the time.
- **Average error (`MAE`) is also larger than guessing zero everywhere**, except for `pooled-gb`, `stock-gb` and `sector-gb` at `1Y`, which rests on only **3 separate periods** — far too few to trust.
- In this first training, `pooled-gb`'s `1D` guess was exactly `0.0%` for 454 of 502 stocks, which counts as `UP` in the score although it isn't a forecast of a rise (the dashboard shows "No change").

### How live US guesses are scored

Before new training runs, `us_score_predictions` checks every pending guess in `us_gold.prediction_guesses` against current `us_gold.stock_features` `adj_close` values (insert-only into `us_gold.prediction_outcomes`):

- **Target session:** the `h`-th S&P 500 (`^GSPC`) session after `as_of_date`. A session counts only when it is final — strictly after **16:15 New York time** (`America/New_York`, handling daylight saving automatically). Until then, the guess stays pending.
- **Realized return:** `adj_close[target_date] / adj_close[as_of_date] - 1`. A realized return of exactly `0` counts as wrong for both `UP` and `DOWN`.
- **Non-counted guesses:** the outcome is still saved with a reason when known, and excluded from counted accuracy:
  - `late`: issued at or after **09:30 New York time** on the first trading session after `as_of_date` (or missing a valid timestamp).
  - `repeat`: a second on-time run for the same `(model_id, ticker, as_of_date, horizon)` slot.
  - `no_price`: missing origin or target price with 10 or more sessions elapsed past the target date.
  - `price_break`: any single-day move outside `-35%` to `+50%` inside `(as_of_date, target_date]`.

Backtests do **not** apply `late`, `repeat`, `no_price` or `price_break` exclusions. Once written to `us_gold.prediction_outcomes`, a row is never changed.

See [How to read a US prediction](/wiki?entry=model:us-overview) and [How the US models work](/wiki?entry=model:us-models).
