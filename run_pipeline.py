"""Batch transaction pipeline (PySpark).

Stages:
  1. raw      - read the Parquet landing zone produced by download_data.py
  2. curated  - typed, deduplicated transactions with derived columns
  3. validate - data-quality checks written to data/processed/validation_report.json
  4. marts    - Spark SQL aggregates (monthly/daily revenue, top products,
                country revenue) written as CSVs to data/processed/

Everything runs locally with `python src/run_pipeline.py`; no cluster required.
"""
import json
import os

from pyspark.sql import SparkSession, functions as F

BASE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(BASE, "online_retail_raw.parquet")
OUT = os.path.dirname(os.path.abspath(__file__))


def write_csv(df, name):
    rows = df.toPandas()
    path = os.path.join(OUT, name)
    rows.to_csv(path, index=False)
    print(f"  wrote {path} ({len(rows)} rows)")


def main():
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("fintech-transaction-pipeline")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(OUT, exist_ok=True)

    # ---- 1. raw ------------------------------------------------------
    raw = spark.read.parquet(RAW)
    raw_count = raw.count()
    print(f"raw rows: {raw_count:,}")

    # ---- 2. curated --------------------------------------------------
    tx = (
        raw.withColumn("Quantity", F.col("Quantity").cast("int"))
        .withColumn("UnitPrice", F.col("UnitPrice").cast("double"))
        .withColumn("is_cancellation", F.col("InvoiceNo").startswith("C"))
        .withColumn("line_amount", F.col("Quantity") * F.col("UnitPrice"))
        .withColumn("order_date", F.to_date("InvoiceDate"))
        .withColumn("order_month", F.date_trunc("month", "InvoiceDate").cast("date"))
    )
    # exact duplicate line items (same invoice, product, qty, price, timestamp)
    dup_count = tx.count() - tx.dropDuplicates(
        ["InvoiceNo", "StockCode", "Quantity", "UnitPrice", "InvoiceDate"]
    ).count()
    tx = tx.dropDuplicates(["InvoiceNo", "StockCode", "Quantity", "UnitPrice", "InvoiceDate"])
    tx.cache()
    curated_count = tx.count()
    print(f"curated rows after dedupe: {curated_count:,} (removed {dup_count:,} exact duplicates)")

    # ---- 3. validation ----------------------------------------------
    null_customer = tx.filter(F.col("CustomerID").isNull()).count()
    neg_qty_non_cancel = tx.filter((F.col("Quantity") < 0) & (~F.col("is_cancellation"))).count()
    nonpositive_price = tx.filter(F.col("UnitPrice") <= 0).count()
    null_description = tx.filter(F.col("Description").isNull()).count()
    cancellations = tx.filter(F.col("is_cancellation")).count()

    checks = [
        {"check": "raw_row_count", "value": raw_count, "detail": "rows landed from source extract"},
        {"check": "exact_duplicate_lines_removed", "value": dup_count,
         "detail": "identical invoice+product+qty+price+timestamp lines"},
        {"check": "curated_row_count", "value": curated_count, "detail": "rows after dedupe"},
        {"check": "null_customer_id", "value": null_customer,
         "detail": "rows with no customer id (kept: B2C guest checkouts are valid sales)"},
        {"check": "cancellation_lines", "value": cancellations,
         "detail": "invoice numbers prefixed with C (returns/cancellations)"},
        {"check": "negative_quantity_non_cancellation", "value": neg_qty_non_cancel,
         "detail": "negative quantities without a C invoice - flagged anomalies"},
        {"check": "nonpositive_unit_price", "value": nonpositive_price,
         "detail": "zero/negative prices (manual adjustments, damaged goods write-offs)"},
        {"check": "null_description", "value": null_description, "detail": "lines with no product description"},
    ]
    with open(os.path.join(OUT, "validation_report.json"), "w") as f:
        json.dump(checks, f, indent=2)
    for c in checks:
        print(f"  {c['check']}: {c['value']:,}")

    tx.createOrReplaceTempView("transactions")

    # ---- 4. marts -----------------------------------------------------
    sales = "SELECT * FROM transactions WHERE NOT is_cancellation AND UnitPrice > 0 AND Quantity > 0"

    monthly = spark.sql(f"""
        SELECT order_month,
               COUNT(DISTINCT InvoiceNo) AS orders,
               COUNT(DISTINCT CustomerID) AS customers,
               ROUND(SUM(line_amount), 2) AS revenue
        FROM ({sales})
        GROUP BY order_month ORDER BY order_month
    """)
    write_csv(monthly, "monthly_revenue.csv")

    daily = spark.sql(f"""
        SELECT order_date,
               COUNT(DISTINCT InvoiceNo) AS orders,
               ROUND(SUM(line_amount), 2) AS revenue
        FROM ({sales})
        GROUP BY order_date ORDER BY order_date
    """)
    write_csv(daily, "daily_revenue.csv")

    top_products = spark.sql(f"""
        SELECT StockCode, MAX(Description) AS description,
               SUM(Quantity) AS units_sold,
               ROUND(SUM(line_amount), 2) AS revenue
        FROM ({sales})
        GROUP BY StockCode
        ORDER BY revenue DESC LIMIT 15
    """)
    write_csv(top_products, "top_products.csv")

    country = spark.sql(f"""
        SELECT Country,
               COUNT(DISTINCT InvoiceNo) AS orders,
               ROUND(SUM(line_amount), 2) AS revenue
        FROM ({sales})
        GROUP BY Country ORDER BY revenue DESC
    """)
    write_csv(country, "country_revenue.csv")

    headline = spark.sql(f"""
        SELECT COUNT(DISTINCT InvoiceNo) AS orders,
               COUNT(DISTINCT CustomerID) AS customers,
               COUNT(DISTINCT StockCode) AS products,
               COUNT(DISTINCT Country) AS countries,
               ROUND(SUM(line_amount), 2) AS revenue,
               ROUND(AVG(line_amount), 4) AS avg_line_amount,
               MIN(order_date) AS first_date, MAX(order_date) AS last_date
        FROM ({sales})
    """).collect()[0].asDict()

    metrics = {
        "source": "UCI Online Retail dataset (real UK online retailer transactions, 2010-2011)",
        "raw_rows": raw_count,
        "curated_rows": curated_count,
        "sales_metrics": {k: (str(v) if hasattr(v, "isoformat") else v) for k, v in headline.items()},
    }
    with open(os.path.join(OUT, "metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)
    print(json.dumps(metrics["sales_metrics"], indent=2, default=str))

    spark.stop()


if __name__ == "__main__":
    main()
