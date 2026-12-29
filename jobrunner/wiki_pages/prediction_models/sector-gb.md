### What the sector peers model does

The Sector peers model sits between the other two. It learns from a group of similar companies, such as banks or carmakers, and it looks at how a stock is doing compared with the others in its group. If Example Motors has risen while other carmakers fell, this model can see that.

In the app its id is `sector-gb`, version `1.0`. It is trained separately for each sector group and each horizon.

It uses **34 inputs** in total:

- **16 own inputs** (every input in `FEATURE_COLS` except the 4 `mkt_med_ret_k` columns)
- **14 peer inputs** comparing the stock's sector peers (excluding the stock itself)
- **4 market inputs** (`mkt_med_ret_5`, `mkt_med_ret_21`, `mkt_med_ret_63`, `mkt_med_ret_252`)

`sector-gb` uses **no shareholding data**. If `silver.company_profile` is missing or empty, `sector-gb` is skipped cleanly without failing the rest of training.

### The fourteen peer inputs

Peer inputs look at the average return of other companies in the same sector on the exact same date, always leaving out the stock being scored.

| Input name | Plain meaning | Formula |
|---|---|---|
| `sec_1` | Peer mean 1-session return | `mean(peers' ret_1)` |
| `sec_5` | Peer mean 5-session return | `mean(peers' ret_5)` |
| `sec_21` | Peer mean 21-session return | `mean(peers' ret_21)` |
| `sec_63` | Peer mean 63-session return | `mean(peers' ret_63)` |
| `sec_126` | Peer mean 126-session return | `mean(peers' ret_126)` |
| `sec_252` | Peer mean 252-session return | `mean(peers' ret_252)` |
| `secrel_5` | Stock minus peers (5 sessions) | `ret_5 - sec_5` |
| `secrel_21` | Stock minus peers (21 sessions) | `ret_21 - sec_21` |
| `secrel_63` | Stock minus peers (63 sessions) | `ret_63 - sec_63` |
| `secrel_252` | Stock minus peers (252 sessions) | `ret_252 - sec_252` |
| `secmkt_5` | Peers minus market (5 sessions) | `sec_5 - mkt_med_ret_5` |
| `secmkt_21` | Peers minus market (21 sessions) | `sec_21 - mkt_med_ret_21` |
| `secmkt_63` | Peers minus market (63 sessions) | `sec_63 - mkt_med_ret_63` |
| `secmkt_252` | Peers minus market (252 sessions) | `sec_252 - mkt_med_ret_252` |

All values are stored as decimal returns (for example, `0.04` means `4` percentage points).

```text
sec_k    = (sum of group's valid ret_k - own ret_k) / count of other valid peers
secrel_k = ret_k - sec_k
secmkt_k = sec_k - mkt_med_ret_k
```

Meaning: average the returns of peer stocks excluding this stock, then measure how far this stock is ahead of its peers and how far the peers are ahead of the market median.

### Leave-one-out example and peer fallback

Teaching example for Example Motors on one trading date: suppose Example Motors returned `+6%` over 21 sessions, its three sector peers returned `+2%`, `-1%`, and `+5%`, and the whole-market median return (`mkt_med_ret_21`) was `+1%`.

Example Motors is left out of its own peer average:

```text
sec_21    = (+2% + (-1%) + +5%) / 3 = +6% / 3 = +2%
secrel_21 = +6% - +2% = +4 percentage points (+0.04)
secmkt_21 = +2% - +1% = +1 percentage point  (+0.01)
```

![Leave-one-out peer mean diagram excluding Example Motors (+6%), averaging Peer 1 (+2%), Peer 2 (-1%), and Peer 3 (+5%) into sec_k (+2%), then computing secrel_k (+4 pts) and secmkt_k (+1 pt).](../../static/wiki/peer-mean-loo.svg)

A peer mean requires **at least 2 other valid peers** on that date. If a stock's `sector` has fewer than 2 other valid peers on a given date, `sec_k` falls back to the broader `macro` classification's leave-one-out mean. If even `macro` lacks 2 other valid peers, `sec_k`, `secrel_k`, and `secmkt_k` stay blank (`NaN`).

### Separate rule for training groups

Choosing the peer mean fallback above is separate from deciding which stocks share a fitted model (`sector_group`).

![Sector training group choice showing ETFs and missing profiles labelled Funds, then checking if 4+ tracked stocks share the sector name, else if 3+ share the macro name, else assigning Other; each group needs 250+ labelled rows.](../../static/wiki/sector-group-choice.svg)

Training groups follow this order using counts of tracked non-index stocks present in the panel:

1. Read each symbol's latest NSE classification (`macro` and `sector`). ETFs (`Mutual Fund Scheme`) and symbols with missing profiles or missing `macro` are labelled `Funds` for both `macro` and `sector`.
2. If the stock's `sector` has **4 or more** tracked stocks, use that `sector` as the training group.
3. Otherwise, if its `macro` (including `Funds`) has **3 or more** tracked stocks, use `macro`.
4. Otherwise, put the stock in the `Other` training group.

Important limitation: today's latest company profile snapshot is applied across all past history. If a company changed sectors years ago, historical rows still carry its current label.

### Minimum rows, size weight, and settings

Each training group must have at least **250 labelled rows** to fit a model for a horizon. If a group has fewer than 250 rows, stocks in that group receive no guess from `sector-gb` for that horizon.

`sector-gb` uses the exact same `size_weight` formula as [Stock-specific model](/wiki?entry=model:stock-gb), counting unique training dates inside that sector group:

```text
periods     = unique_group_dates / horizon_sessions
size_weight = periods / (periods + 30)
final_guess = size_weight * (raw_model_output - median(training_predictions))
```

Meaning: scale the centered group estimate down toward zero when fewer separate horizon-length periods exist for that group; the direction never changes.

| Setting | Value |
|---|---|
| Model ID and version | `sector-gb` `1.0` |
| Max trees (`max_iter`) | 100 (ceiling; early stopping can trigger above 10,000 rows) |
| Max depth (`max_depth`) | 4 (at most 16 end points per tree) |
| Learning rate | 0.05 |
| Minimum rows per leaf | `min(50, max(5, rows // 10))` |
| Random seed | 42 |
| Minimum labelled rows per group | 250 |
| Shareholding inputs | None |

Note: `sector-gb` counts unique dates for a group as `dates.nunique()`, so a group with 10 years of daily data behaves much like the `2,480`-date example table on [Stock-specific model](/wiki?entry=model:stock-gb). Large groups above 10,000 rows trigger scikit-learn's `early_stopping='auto'`, which is library behaviour that can change by version.
