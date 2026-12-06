# Findings - FinTech Transaction Platform

All numbers come from `run_pipeline.py` on the UCI Online Retail extract
(541,909 raw rows). Reproduce with the commands in the README.

## Data quality

- 5,270 exact duplicate invoice lines (1.0% of raw rows) were removed before
  any aggregation.
- 9,251 cancellation lines (invoice numbers starting with `C`) are real
  returns/cancellations; keeping them in a revenue mart would understate sales.
- 1,336 lines have a negative quantity without a cancellation invoice - an
  anomaly worth a monitoring rule in production.
- 2,512 lines have a zero or negative unit price (manual adjustments,
  damaged-goods write-offs, postage lines priced at 0).
- 135,037 lines (25%) have no customer id. They are kept: guest checkouts
  are valid sales, and dropping them would remove a quarter of revenue.

## Sales

- 19,960 orders, 4,338 unique customers, 3,922 unique products, 38 countries.
- Total revenue GBP 10,641,558.95 between 2010-12-01 and 2011-12-09.
- Revenue builds through the year into a November 2011 peak of GBP 1,503,329.78
  (2,769 orders). December 2011 shows GBP 637,790.33 but covers only 9 days.
- The UK accounts for 84.6% of revenue (GBP 9.00M). The top export markets are
  the Netherlands (GBP 285K), Ireland/EIRE (GBP 283K) and Germany (GBP 229K).

## What this would feed

The marts in this repo (monthly/daily revenue, top products, country
revenue) are the aggregate tables a dashboard reads. The `chart_*.png`
files are a lightweight render of the same numbers.
