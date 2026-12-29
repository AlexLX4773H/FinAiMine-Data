### Pending guesses and target dates

When a training run saves a guess in `gold.prediction_guesses`, the future has not happened yet. That guess stays **pending** until its target trading session is final.

A trading session is treated as final only **strictly after 15:45 IST** on that day. Until then, no outcome row is written.

Two different target dates appear in the app:

- **Estimated target date (`target_date_est`):** saved when the guess is issued by stepping forward `h` Monday-to-Friday weekdays. It ignores market holidays.
- **Real target date (`target_date`):** filled in by the scoring job using the actual `h`-th market-calendar session strictly after `as_of_date`.

### Realised return and right or wrong

Once the target session is final and both prices exist and are positive, the scoring job computes the realised return from the current Gold snapshot's `adj_close` (so later splits and dividends adjust both ends consistently).

```text
realized_return = (adj_close[target_date] / adj_close[as_of_date]) - 1
abs_error       = |realized_return - predicted_return|
```

Meaning: divide the ending adjusted close by the starting adjusted close, subtract one for the actual return, and measure how many percentage points away the guess landed.

Teaching example for Example Motors: if `adj_close` is ₹200 on the guess date and ₹204 on the target date, `realized_return = (204 / 200) - 1 = +0.02` (`+2.0%`). If the model predicted `+1.5%`, `abs_error = |0.02 - 0.015| = 0.005` (`0.5` percentage points).

Scoring checks direction with strict zero rules:

- Predicted `UP` (`>= 0`) is right only when `realized_return > 0`.
- Predicted `DOWN` (`< 0`) is right only when `realized_return < 0`.
- A realised return of **exactly `0`** is wrong for both `UP` and `DOWN` (and wrong for `always_up_right`).

Remember the honest mismatch from [How the models learn](/wiki?entry=model:learning): the models remove usual drift when predicting and never add it back, yet scoring compares their `UP`/`DOWN` sign against the **raw** realised return versus zero, and `implied_close` multiplies ordinary `close` by `1 + predicted_return`.

### Checks that exclude a guess from the score

Not every matured guess is counted in the headline score. The scoring job checks five gates in order and records `counted = false` plus a reason when one triggers. These exclusions apply to live scoring only, never to historical backtests.

![Live guess scoring flow checking whether the target day is final after 15:45 IST, issued before 09:15 IST next session (else late), first on-time guess for the slot (else repeat), both adj_close prices present after 10 sessions (else no_price), and no daily move below -35% or above +50% (else price_break), before recording a counted outcome.](../../static/wiki/scoring-flow.svg)

| Reason | When it triggers |
|---|---|
| `late` | Issued at or after `09:15 IST` on the first trading session after `as_of_date`, or missing an issuance timestamp |
| `repeat` | A later on-time run for the same `(model_id, ticker, as_of_date, horizon)` slot |
| `no_price` | Missing positive `adj_close` at start or target date once 10 further calendar sessions have finalized |
| `price_break` | Any single observed daily move in `(as_of_date, target_date]` strictly below `-35%` or strictly above `+50%` |

Priority order is `late`, then `repeat`, then `no_price` (when prices are still missing after 10 sessions) or `price_break`. Even when a guess is marked `late`, `repeat`, or `price_break`, its `realized_return`, `right`, `always_up_right`, and `abs_error` are still stored if valid prices exist.

Once a guess receives a row in `gold.prediction_outcomes`, that row is **never changed** (insert-only).

### Teaching example: two on-time runs on the same day

Suppose Example Motors gets two on-time runs for the same `(model_id, ticker, as_of_date, horizon)` slot:

- Run 1 (issued first, before `09:15 IST` next session) guesses `UP`.
- Run 2 (issued later, still before `09:15 IST` next session) guesses `DOWN`.
- Later, Example Motors rises `+2%`.

Because the scoring job sorts pending guesses earliest-first, Run 1 wins the slot: it is saved as **counted** and **right**. Run 2 is saved as `repeat` (`counted = false`, though its own `right` field records `false`). On the dashboard, however, the latest-guesses list displays the newest run (`Run 2`).

### Reading the leaderboard

Each model card on the leaderboard separates two kinds of numbers:

- **Live scores** combine **every `model_version`** of a `model_id` using counted rows from `gold.prediction_guesses` and `gold.prediction_outcomes`. Unscored repeat runs on the same slot count together as **one** pending guess.
- **Backtest figures** show the **latest** row in `gold.prediction_backtests` matching an active model's **current version** (retired models can show any version).

No probability or confidence percentage is ever shown on the leaderboard.

### Where everything is stored

| Table | Role |
|---|---|
| `gold.prediction_guesses` | Append-only ledger of every guess from every model run |
| `gold.prediction_outcomes` | Insert-only scored outcomes with `counted` and `reason` |
| `gold.prediction_backtests` | Walk-forward summary rows per model, version, run, and horizon |
| `gold.predictions` | Legacy `1D` projection of the default model (`BULLISH`/`BEARISH`) |

When `gold.prediction_guesses` is empty, the scoring job also performs a one-time import of existing rows from `gold.predictions` as the retired `per-stock-gb` model.
