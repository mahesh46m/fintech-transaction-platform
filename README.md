# FinTech Transaction Platform

End-to-end batch pipeline for real transaction data: raw landing zone, typed
and deduplicated curated layer, data-quality validation checks, and
Spark SQL marts that feed the dashboard charts.

- **Author:** Mahesh M
- **Stack:** PySpark 3.5, pandas, matplotlib
- **Data:** UCI Online Retail dataset - 541,909 real transaction line items
  from a UK-based online retailer, Dec 2010 - Dec 2011 (public, no synthetic rows)

## Data source

[UCI Machine Learning Repository - Online Retail (ID 352)](https://archive.ics.uci.edu/dataset/352/online+retail).
One row per invoice line: invoice number, stock code, description, quantity,
timestamp, unit price, customer id, country. Re-fetch it with
`python download_data.py`; raw extracts are not committed.

## Pipeline

```
online_retail_raw.parquet   (from download_data.py, not committed)
  -> run_pipeline.py
       1. raw      row count landed
       2. curated  typed columns, exact-duplicate removal, derived fields
                   (line_amount, order_date, is_cancellation)
       3. validate data-quality checks -> validation_report.json
       4. marts    Spark SQL aggregates -> the CSV marts in this repo
  -> make_charts.py -> chart_*.png
```

Run it:

```bash
pip install -r requirements.txt
python download_data.py
python run_pipeline.py
python make_charts.py
```

## Validation checks (this snapshot)

| Check | Rows | Treatment |
|---|---:|---|
| Raw rows landed | 541,909 | - |
| Exact duplicate lines | 5,270 | removed |
| Cancellation lines (invoice prefix `C`) | 9,251 | excluded from sales marts |
| Null customer id | 135,037 | kept - guest checkouts are valid sales |
| Negative quantity without a cancellation invoice | 1,336 | flagged anomaly, excluded from sales marts |
| Non-positive unit price | 2,512 | adjustments/write-offs, excluded from sales marts |
| Null product description | 1,454 | kept, description not used in marts |

## Headline results (curated sales data)

- 19,960 orders from 4,338 customers across 38 countries
- GBP 10.64M total revenue, Dec 1 2010 - Dec 9 2011
- Peak month November 2011: GBP 1.50M (December 2011 is a partial month, 9 days)
- UK is 84.6% of revenue; top export markets are the Netherlands, Ireland (EIRE) and Germany

See `findings.md` for detail and the `chart_*.png` files for the charts.

## Dashboard

![Monthly revenue](chart_1-monthly-revenue.png)
![Country revenue](chart_2-country-revenue.png)
![Top products](chart_3-top-products.png)
![Daily orders](chart_4-daily-orders.png)

## Limits

- Batch only. A streaming/real-time layer is not implemented here.
- One retailer, one year, GBP only; no multi-currency handling.
- The dataset has no transaction ids beyond invoice lines, so line-level
  dedupe relies on the full (invoice, product, qty, price, timestamp) key.
- Charts are rendered with matplotlib; the same marts can feed a BI tool
  (Power BI/Tableau) unchanged.
