### What the stock-specific model does

The Stock-specific model studies one company at a time. The model for Example Motors learns only from what happened to Example Motors in the past, like a doctor who has followed one patient for years. For guesses of 3 months or longer it also looks at who owns the company.

In the app its id is `stock-gb`, version `1.0`. It is trained separately for each stock and each horizon.

Because one stock has far fewer historical rows than the whole market pooled together, `stock-gb` uses smaller trees (depth 2, at most 4 end points) and requires at least **250 labelled rows** for a stock before fitting that stock's model. A stock with fewer than 250 labelled rows gets no guess from `stock-gb` for that horizon.

### Inputs by horizon

For horizons shorter than `3M` (under 63 trading sessions: `1D`, `2D`, `1W`, `2W`, `1M`), `stock-gb` uses the 20 shared inputs (`FEATURE_COLS`).

For `3M`, `6M`, and `1Y` (63 sessions or longer), it adds 9 quarterly shareholding inputs from `silver.shareholding`, making **29 inputs** in total. If `silver.shareholding` is missing or empty, those 9 columns stay blank (`NaN`) and `stock-gb` still runs using the remaining inputs.

US stocks have no ownership history, so for them `stock-gb` uses the 20 shared inputs at every horizon.

### The nine shareholding inputs

Shareholding filings report what percentage of a company is held by promoters (founders and controlling owners), domestic institutions (`DII`, such as mutual funds and insurers), and foreign institutions (`FII`).

Values are percentages from `0` to `100`. Changes are simple subtractions expressed in percentage points.

| Input name | Plain meaning | Formula |
|---|---|---|
| `sh_prom` | Latest usable promoter stake (%) | `promoters_pct` |
| `sh_dii` | Latest usable domestic institution stake (%) | `dii_pct` |
| `sh_fii` | Latest usable foreign institution stake (%) | `fii_pct` |
| `sh_prom_d1` | Promoter change over 1 quarter (percentage points) | `sh_prom(q) - sh_prom(q - 1Q)` |
| `sh_prom_d4` | Promoter change over 4 quarters (percentage points) | `sh_prom(q) - sh_prom(q - 4Q)` |
| `sh_dii_d1` | DII change over 1 quarter (percentage points) | `sh_dii(q) - sh_dii(q - 1Q)` |
| `sh_dii_d4` | DII change over 4 quarters (percentage points) | `sh_dii(q) - sh_dii(q - 4Q)` |
| `sh_fii_d1` | FII change over 1 quarter (percentage points) | `sh_fii(q) - sh_fii(q - 1Q)` |
| `sh_fii_d4` | FII change over 4 quarters (percentage points) | `sh_fii(q) - sh_fii(q - 4Q)` |

Here is the change formula written out:

```text
sh_<group>_d1 = sh_<group>(quarter) - sh_<group>(quarter - 1 quarter)
sh_<group>_d4 = sh_<group>(quarter) - sh_<group>(quarter - 4 quarters)
```

Meaning: subtract the earlier calendar quarter's holding percentage from the current quarter's percentage to get the change in percentage points.

Teaching example for Example Motors: suppose promoters held `48%` last quarter, `45%` four quarters ago, and `50%` this quarter.

```text
sh_prom    = 50%
sh_prom_d1 = 50 - 48 = +2 percentage points
sh_prom_d4 = 50 - 45 = +5 percentage points
```

If the prior quarter (1 or 4 calendar quarters earlier) was not yet published on or before this quarter's IST publication date, that change stays blank (`NaN`).

### When a filing becomes usable

To prevent peeking into the future during training, shareholding data is attached strictly **after** the date it was published in IST (Indian Standard Time).

![Shareholding filing timeline showing a quarter ending 31 March, the first filing published on 15 April IST, becoming usable on the first trading session after 15 April, staying attached to later rows, and a later revision for 31 March being ignored.](../../static/wiki/shareholding-timeline.svg)

Four strict rules govern which filing attaches to each session:

1. A filing published on **15 April IST** is **not** usable on 15 April itself. It becomes usable starting on the first trading session strictly after 15 April (for example, 16 April).
2. Only the **first published version** of each quarter is kept (sorted by full publication timestamp, then revision and filing ID as tie-breakers). Later revisions for the same quarter are ignored.
3. A late filing for an older quarter **never replaces** a newer quarter that was already published.
4. A prior quarter (`d1` or `d4`) is used only if it was already published on or before the current quarter's IST publication date.

Plain calendar dates (`YYYY-MM-DD`) without a clock time are treated as UTC midnight (05:30 IST on that same date) before deriving the IST date.

### Why long-horizon guesses are shrunk (size weight)

Ten years of daily prices contain roughly 2,500 trading days, yet only about 10 separate non-overlapping 1-year moves. Because consecutive daily labels overlap heavily, a model fitted on one stock can react too strongly to just a few long swings.

`stock-gb` multiplies its centered guess by a `size_weight` between `0` and `1`. The weight shrinks the size of the guess toward zero when fewer separate periods stand behind it. It is always positive, so it never flips `UP` to `DOWN` or `DOWN` to `UP`.

```text
periods      = unique_training_dates / horizon_sessions
size_weight  = periods / (periods + 30)
final_guess  = size_weight * (raw_model_output - median(training_predictions))
```

Meaning: count how many separate horizon-length periods fit in the training history, divide that count by itself plus 30, then scale the centered prediction by that fraction.

Teaching example for Example Motors: suppose a stock has `1,890` unique training dates for the `3M` horizon (`63` sessions), and the centered prediction is `+4.0%`.

```text
periods     = 1890 / 63 = 30
size_weight = 30 / (30 + 30) = 0.5
final_guess = 0.5 * +4.0% = +2.0%   (direction stays UP)
```

Notice the constant `30` means a guess keeps exactly half its size when there are 30 separate periods of history. Here is the weight for every horizon using a teaching example of `2,480` unique training dates:

| Horizon (sessions) | Separate periods (2,480 / sessions) | Size weight |
|---|---:|---:|
| `1D` (1) | 2,480.0 | 0.9880 |
| `2D` (2) | 1,240.0 | 0.9764 |
| `1W` (5) | 496.0 | 0.9430 |
| `2W` (10) | 248.0 | 0.8921 |
| `1M` (21) | 118.1 | 0.7974 |
| `3M` (63) | 39.4 | 0.5675 |
| `6M` (126, experimental) | 19.7 | 0.3962 |
| `1Y` (252, experimental) | 9.8 | 0.2470 |

For `1Y`, nearly three-quarters of the raw centered estimate is trimmed away because fewer than 10 separate yearly outcomes exist in `2,480` sessions.

### Settings

| Setting | Value |
|---|---|
| Model ID and version | `stock-gb` `1.0` |
| Max trees (`max_iter`) | 60 (normally builds all 60 under 10,000 rows) |
| Max depth (`max_depth`) | 2 (at most 4 end points per tree) |
| Learning rate | 0.05 |
| Minimum rows per leaf | 40 |
| Random seed | 42 |
| Minimum labelled rows per stock | 250 |

Because each stock's 10-year history is well below 10,000 rows, scikit-learn's `early_stopping='auto'` stays off and `stock-gb` normally builds all 60 trees. This is library behaviour and can change by version.
