# Forecast test: Prophet vs. the last price

The first version of this project forecast the Brent crude price with
[Prophet](https://facebook.github.io/prophet/), retrained daily. Before the new web app,
the model was tested properly. It did worse than the simplest possible forecast and was
replaced by the U.S. Energy Information Administration's
[Short-Term Energy Outlook](https://www.eia.gov/outlooks/steo/).

## Setup

- Data: daily Brent closing prices, 22 Dec 2021 – 20 Dec 2026 (1,257 trading days).
- Model: Prophet with weekly and yearly seasonality, `changepoint_prior_scale=0.05`,
  80% interval — the settings the daily job used (`scripts/train_prophet.py`).
- Rolling-origin backtest: 8 forecasts, each 90 trading days (about four months) ahead,
  each trained only on prices before its start. Starts are 60 trading days apart.
- Baseline: the last known price, repeated (naive forecast).
- Measures: mean absolute error in dollars per barrel; share of days the real price fell
  inside the model's 80% interval.

Script: [`scripts/backtest_prophet.py`](../scripts/backtest_prophet.py) (read only).

## Results

| Trained up to | Prophet error | Last-price error | Inside 80% range |
|---|---:|---:|---:|
| 2024-12-09 | $6.48 | $3.56 | 43% |
| 2025-03-07 | $10.20 | $3.90 | 19% |
| 2025-06-03 | $10.06 | $2.74 | 7% |
| 2025-08-27 | $4.19 | $4.03 | 82% |
| 2025-11-20 | $15.00 | $12.08 | 34% |
| 2026-02-19 | $25.91 | $24.29 | 16% |
| 2026-05-15 | $12.90 | $19.02 | 33% |
| 2026-08-12 | $6.59 | $9.89 | 68% |
| **Mean** | **$11.42** | **$9.94** | **38%** |

- Prophet beat the baseline in 2 of 8 tests, both in 2026 as prices fell back from the
  spike after the US–Israeli strikes on Iran (28 Feb 2026).
- In the calm months of 2025 it was off by about $10 a barrel against $3–4 for the baseline.
- Its 80% interval held the real price 38% of the time: its uncertainty was far too narrow.

## Why

- **Spurious yearly pattern.** Five years of prices are too few to learn a yearly cycle;
  the model fitted swings of about ±$15 that are not a real seasonal effect.
- **Weekly effect.** It learned a day-of-week effect from weekend gaps, giving a jump of
  about $5 at the start of each forecast.
- **Trend follows the spike.** Trained on all data, its trend sat at the 2026 spike and it
  forecast a rise from $103 to $123 within four months.

Oil prices move mainly on supply, demand and events, which a model of past prices alone
cannot see. The EIA forecast is built from supply and demand balances, so the web app
shows it instead. Prophet still runs in the daily job only for the old Streamlit app and
goes when that is retired.
