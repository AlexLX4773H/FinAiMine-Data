### Practice questions with known answers

A model cannot look into the future when making a live guess. To learn patterns, it studies past rows where the answer is already known.

Each past row is a practice question: "On this date, given this stock's recent price moves, what happened over the next `h` trading sessions?" The known answer is called a label.

### How labels are built

For each stock and each horizon length `h` (for example, `5` sessions for `1W`), the label measures the percentage change from that day's adjusted close to the adjusted close `h` market-calendar sessions later.

```text
label = (adj_close[session + h] / adj_close[session]) - 1
```

Meaning: divide the future adjusted closing price by the starting adjusted closing price, then subtract one to get a decimal return.

Teaching example for Example Motors: if the adjusted close is ₹100 on the starting session and ₹106 five sessions later:

```text
(106 / 100) - 1 = 1.06 - 1 = +0.06  (which is +6.0%)
```

If either the starting price or the future price is missing or not positive, that row has no label and is left out of training.

### Capping extreme moves

Stock prices occasionally jump or crash wildly because of rare news or bad data. A few extreme rows can pull a simple average far off course.

Before training, each model finds the 1st percentile (lower edge) and 99th percentile (upper edge) of all valid training labels in that fit. Any label below the 1st percentile is capped up to that floor, and any label above the 99th percentile is capped down to that ceiling.

```text
clipped_label = clip(label, quantile_01, quantile_99)
```

Meaning: replace the lowest 1% of returns with the 1% boundary value, and the highest 1% with the 99% boundary value.

Teaching example: if 99% of moves sit between `-15%` and `+18%`, a rare `+45%` jump is capped at `+18%` for training only. Actual prices and live scoring are never capped.

### Removing usual drift

Stock markets tend to drift upward over long stretches. If a model trains on raw returns, it quickly discovers that saying `UP` most of the time looks safe.

To focus on relative differences instead of the average rise, each model calculates the median (the middle value when sorted) of the clipped training labels and subtracts it from every training label.

```text
centered_label = clipped_label - median(clipped_training_labels)
```

Meaning: shift every training answer so half sit above zero and half sit below zero.

Teaching example for Example Motors: suppose the clipped label is `+6%` and the median training return is `+2%`.

```text
+6% - +2% = +4%
```

That centered `+4%` means Example Motors beat the usual training return by 4 percentage points.

### How a decision tree asks questions

All three active models use scikit-learn's `HistGradientBoostingRegressor`, which builds collections of small decision trees. A decision tree works like a short flowchart of yes-or-no questions about the input numbers.

Each question splits rows into two piles. When a row runs out of questions, it lands in an end point (called a leaf) that stores one small number.

![Illustrative decision tree with invented thresholds showing two yes or no questions leading to three end-point adjustment values, and a note that missing inputs follow whichever branch worked best during training.](../../static/wiki/decision-tree.svg)

In the teaching diagram above (thresholds are invented):

- Question 1 asks whether the 5-session return is above `0%`. If `No`, the row stops at End point A (`-0.4%`).
- If `Yes`, Question 2 asks whether RSI is above `70`. If `No`, it lands at End point B (`+0.6%`); if `Yes`, End point C (`-0.2%`).

Current models keep missing inputs blank (`NaN`) rather than filling them with zeros. During training, each split learns which branch (left or right) works best when that input is missing. Any input column with fewer than two distinct valid values is dropped before fitting. If no input varies at all, the model skips trees and returns `0.0` (which counts as `UP`).

### How many small corrections add up (boosting)

One tiny tree cannot capture much. Gradient boosting builds trees one after another, where each new tree tries to fix the mistakes left by the earlier trees combined.

Think of estimating a daily commute time (teaching example):

1. Start with a plain guess: `30` minutes.
2. Check a trip that actually took `40` minutes. The leftover error is `+10` minutes.
3. Build one small tree that finds similar trips (say, rainy Mondays) where the error was around `+10` minutes.
4. Instead of adding the full `+10` minutes at once, multiply by a small step size called the learning rate (`0.05`). Add `0.5` minutes so the estimate moves to `30.5` minutes.
5. Measure the new leftover errors and build the next tree to nudge them a little closer.

```text
new_estimate = old_estimate + (learning_rate * tree_correction)
```

Meaning: update the running estimate by adding only 5% of the latest tree's suggested fix.

Teaching example:

```text
30 + (0.05 * 10) = 30 + 0.5 = 30.5 minutes
```

![Gradient boosting loop starting at a 30-minute commute baseline, measuring a +10 minute error, fitting a small tree, adding 0.05 of the correction to reach 30.5 minutes, looping back to repeat, and stopping at 60 trees for stock-gb or 100 trees for pooled-gb and sector-gb.](../../static/wiki/boosting-loop.svg)

Taking tiny steps prevents a single tree from overreacting to noisy days.

### Tree limits and stopping rules

Each active model uses slightly different size limits inside `HistGradientBoostingRegressor`:

| Setting | `pooled-gb` and `sector-gb` | `stock-gb` |
|---|---|---|
| Max trees (`max_iter`) | 100 | 60 |
| Max depth (`max_depth`) | 4 (at most 16 end points) | 2 (at most 4 end points) |
| Learning rate | 0.05 | 0.05 |
| Minimum rows per leaf | `min(50, max(5, rows // 10))` | 40 |
| Random seed | 42 | 42 |

By default, scikit-learn sets `early_stopping='auto'`, which stops adding trees early only when a fit has more than 10,000 rows (or when a separate validation set is passed, which this code does not pass). In practice, `100` is a ceiling for large fits like `pooled-gb`, while `stock-gb` (one stock, far under 10,000 rows) normally builds all `60` trees. This is library behaviour and can change in future scikit-learn versions.

### Centering predictions and the drift mismatch

Even after training on centered labels, the median of the model's predictions on its own training rows may not sit at exactly zero. Each model records that training-prediction median and subtracts it from every new output.

```text
centered_pred = raw_model_output - median(training_predictions)
```

Meaning: subtract the model's typical training-set guess so roughly half of training predictions are `UP` and half are `DOWN`.

Teaching example for Example Motors: if the fitted trees output `+3.0%` on a new row and the median prediction across training rows was `+0.5%`:

```text
+3.0% - +0.5% = +2.5%   (before any size weight)
```

For `stock-gb` and `sector-gb`, this result is then multiplied by a size weight between `0` and `1` to shrink uncertain long-horizon guesses. See [Stock-specific model](/wiki?entry=model:stock-gb) for the exact formula and table. `pooled-gb` applies no size weight.

Notice an important mismatch: the usual drift removed during training is never added back. Yet `implied_close` multiplies today's ordinary close by `1 + predicted_return`, and live scoring compares the `UP`/`DOWN` direction against the raw realised return versus zero. If a market rose `+2%` on average in training, a guess of `0%` really means "about the usual `+2%`", yet it is shown as no change and scored as `UP`. In the same way, a small `DOWN` guess can mean "a smaller rise than usual", yet it is marked wrong if the price rises at all.

### What happens on the next training run

There are no default schedules for training. On each training run you start or schedule, every active model is fitted from zero using all rows that currently have a finished label.

New daily prices do change the next fit because they add new labelled rows and update recent inputs. Past results stored in `gold.prediction_outcomes` are never read during training, so the models do not learn from whether their earlier live guesses were right or wrong.
