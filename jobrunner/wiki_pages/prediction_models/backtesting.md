### Testing without peeking ahead

To judge how a model behaves on unseen data, each training run performs an expanding **walk-forward backtest** for every active model and every horizon.

A walk-forward test starts at the exact midpoint of the panel's sorted market dates (`n // 2`). It steps forward in blocks (called folds) of **252 trading sessions** (roughly one market year). On each fold, the model trains on everything allowed before the block, gets tested on the block, and then the training window grows by another 252 sessions for the next fold.

![Walk-forward backtest timeline showing three folds starting at the midpoint of history, where the training block grows by 252 sessions each fold, a red gap separates training from the test block, and the last fold covers the remaining days.](../../static/wiki/walk-forward-timeline.svg)

In the diagram, Fold 1 trains on the first half of history and tests on the next 252 sessions. Fold 2 grows the training block to cover Fold 1's dates and tests on the next 252 sessions, and Fold 3 finishes the remaining dates.

### The gap between training and testing

A past row's label looks `h` sessions into the future. If a training row sits too close to the start of the test block, its answer leaks future prices from inside the test period.

The backtest drops (purges) every training row whose label window reaches or crosses the start of the test block:

```text
allow training row if: train_calendar_index + h < test_start_index
```

Meaning: a past row may train only if its future answer finishes strictly before the first session of the test block.

Teaching example for Example Motors on the `1W` horizon (`h = 5`), if the test block starts at session `101`:

- Session `95`: answer is on `95 + 5 = 100` (`100 < 101`), so session `95` **may train**.
- Session `96`: answer is on `96 + 5 = 101` (not `< 101`), so session `96` **may not train**.

Rows in the test block are scored only if the stock already had at least `80` valid adjusted-price sessions on that date. Each fold requires at least `20` training rows overall. Unlike live scoring, backtests do **not** apply `late`, `repeat`, `no_price`, or `price_break` exclusions.

### How direction and size error are scored

Each test row is checked on two questions against simple baselines:

1. **Direction (`right_pct`) vs always up (`always_up_pct`):** did the model pick the right sign? `UP` is right when actual return `> 0`; `DOWN` is right when actual return `< 0`. An actual return of exactly `0` is wrong for both.
2. **Size error (`MAE`) vs zero guess (`baseline_mae`):** how far off was the predicted percentage from the real return, ignoring sign?

```text
abs_error    = |realized_return - predicted_return|
MAE          = average(abs_error)
baseline_mae = average(|realized_return|)
```

Meaning: measure the average gap in percentage points between each guess and reality, and compare it against always guessing `0%`.

Teaching example for Example Motors: suppose the model predicts `+2%` and the stock actually falls `-1%`.

```text
direction: predicted UP, actual DOWN  -> wrong
abs_error: |-1% - (+2%)| = 3 percentage points
zero-guess error: |-1% - 0%| = 1 percentage point
```

In that example, always guessing `0%` was closer by 2 percentage points.

### Why long horizons rest on few separate cases

Daily tests on a 1-year horizon share almost all the same trading days. Tuesday's 1-year guess overlaps with Wednesday's 1-year guess on 251 of 252 days.

To keep that overlap honest, backtest summaries also record an approximate count of non-overlapping periods:

```text
periods = max(1, unique_tested_dates // horizon_sessions)
```

Meaning: divide the number of distinct tested dates by the horizon length (rounding down, minimum 1). Roughly 1,260 tested dates hold about 1,260 separate `1D` periods, yet only `5` separate `1Y` periods (`1260 // 252 = 5`).

### Published historical results (73 instruments)

The table below reproduces the published historical walk-forward evaluation on 73 instruments (also noted in `gold.prediction_backtests` and the repository README). "Always up" means guessing `UP` on every single row.

| Period | Market-wide right % | Stock-specific right % | Sector peers right % | Always up % |
|---|---:|---:|---:|---:|
| `1D` | 51.2 | 50.0 | 50.1 | 50.4 |
| `2D` | 49.4 | 49.9 | 49.6 | 51.1 |
| `1W` | 49.2 | 49.7 | 49.4 | 52.7 |
| `2W` | 49.6 | 50.1 | 49.6 | 53.6 |
| `1M` | 48.5 | 50.1 | 50.0 | 55.3 |
| `3M` | 48.4 | 52.7 | 48.4 | 59.0 |
| `6M` | 45.2 | 56.8 | 46.5 | 65.5 |
| `1Y` | 45.1 | 61.0 | 50.0 | 72.2 |

Look plainly at those numbers: across all 24 model-and-horizon entries, **only Market-wide `1D` beat always-up, by `0.8` percentage points** (`51.2%` vs `50.4%`). Every other entry scored below simply saying `UP` every time.

In that evaluation, `stock-gb` and `sector-gb` mixed `UP` and `DOWN` guesses across stocks on the same day. `stock-gb` scored higher at longer horizons (`61.0%` at `1Y`), but so did always-up (`72.2%`), because prices rose over most long periods. A higher percentage at a longer horizon is therefore not proof of more skill. The published notes say that shareholding data helped `stock-gb` from `3M` to `1Y`; this table alone cannot show how much.

Direction accuracy only counts how often the sign was right. It does not prove a model can pick winning stocks, and past backtest results do not guarantee future results. Live backtest runs written by your own server live in `gold.prediction_backtests`.
