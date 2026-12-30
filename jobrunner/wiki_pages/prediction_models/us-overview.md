### What a US prediction is

A prediction is a small computer model's estimate of how far a US stock's price might move over a chosen number of trading days, compared with its usual historical move.

Every guess contains two main pieces of information: a direction (`UP` or `DOWN`) and an estimated return percentage. For example, `+1.5%` means the model expects the stock to do about 1.5 percentage points better than its usual move over that period. The app then multiplies today's ordinary closing price by `1 + predicted_return` to show an implied close:

```text
implied_close = round(origin_close * (1 + predicted_return), 2)
```

For a fictional Example Corp closing at `$200.00`, a guess of `+1.5%` (`+0.015`) gives an implied close of `$203.00`.

That number is never a probability, a confidence score, a win chance or financial advice. It does not mean "1.5% chance of rising", and it does not mean a move is likely.

### What `UP`, `DOWN` and `0.0%` mean

A predicted return of `0%` or higher is stored and scored as `UP`. Only a value strictly below `0%` is `DOWN`.

**A guess of exactly `0.0%` means the model found no difference from the usual move.** It is **not** a forecast that the price will rise. The dashboard and the Assistant therefore call a guess that rounds to `0.00%` **"No change"** and leave it out when they count or list stocks expected to rise or fall. In the stored tables and in the score it remains `UP`. In the first full US training (30 December 2026), the Market-wide model's (`pooled-gb`) `1D` guess was exactly `0.0%` for 454 of 502 stocks.

### The eight horizons

A horizon is how many US market-calendar trading sessions ahead the model looks, using the S&P 500 (`^GSPC`) session calendar (plus any day the index lacks on which at least 10% of the tracked stocks traded). Weekends and US market holidays are skipped. The two longest horizons are marked experimental because ten years of daily prices contain very few separate 6-month or 1-year stretches.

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

### Where US guesses and answers live

US prediction data is kept in four `us_gold` tables, completely separate from any other country:

- `us_gold.prediction_guesses` keeps every guess from every model and run (append-only; rows are never overwritten).
- `us_gold.prediction_outcomes` stores each matured guess's result once (insert-only).
- `us_gold.prediction_backtests` stores summary scores from testing on past history.
- `us_gold.predictions` holds only the default model's (`pooled-gb`) `1D` guesses for older readers, labelling directions `BULLISH` or `BEARISH`.

### Three minimums you will see often

- **80 sessions** of valid adjusted prices (`adj_close`) on S&P 500 calendar dates are required before a stock receives a live guess or enters a test fold.
- **20 matured training rows** overall are required before a horizon fits at all.
- **250 labelled rows** per stock (`stock-gb`) or per sector group (`sector-gb`) are required before those narrower models fit that stock or group.

If a stock has no price row for the newest S&P 500 session, it receives no new guess on that run and keeps its previous guess.

### Honest limits

The models subtract the usual historical move (the median return) during training and never add it back. Yet `implied_close` adds that drift-adjusted estimate onto today's ordinary close, and live scoring checks the `UP`/`DOWN` sign against the raw price move versus zero.

The system never calculates or displays a confidence percentage or win probability. In the first full historical test on 502 S&P 500 stocks, **no model beat simply saying `UP` every time at any horizon**, and testing today's S&P 500 members on past years flatters results because companies that dropped out are missing.

Continue with [How the US models work](/wiki?entry=model:us-models) and [How the US models are tested and scored](/wiki?entry=model:us-testing).
