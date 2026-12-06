"""Download the UCI Online Retail dataset and convert it to Parquet (raw layer).

Source: UCI Machine Learning Repository, "Online Retail" (ID 352).
Real transactional data from a UK-based online retailer, 2010-12-01 to 2011-12-09.
https://archive.ics.uci.edu/dataset/352/online+retail
"""
import io
import os
import zipfile

import pandas as pd
import requests

URL = "https://archive.ics.uci.edu/static/public/352/online+retail.zip"
RAW_DIR = os.path.dirname(os.path.abspath(__file__))


def main() -> None:
    os.makedirs(RAW_DIR, exist_ok=True)
    out_path = os.path.join(RAW_DIR, "online_retail_raw.parquet")
    print(f"Downloading {URL} ...")
    resp = requests.get(URL, timeout=300)
    resp.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        name = [n for n in zf.namelist() if n.lower().endswith(".xlsx")][0]
        with zf.open(name) as f:
            df = pd.read_excel(f)
    for col in ["InvoiceNo", "StockCode", "Description", "Country"]:
        df[col] = df[col].astype(object)
    # microsecond timestamps + plain UTF-8 strings keep the Parquet readable
    # by Spark 3.x
    df["InvoiceDate"] = df["InvoiceDate"].astype("datetime64[us]")
    df.to_parquet(out_path, index=False, coerce_timestamps="us")
    print(f"Wrote {len(df):,} rows to {out_path}")


if __name__ == "__main__":
    main()
