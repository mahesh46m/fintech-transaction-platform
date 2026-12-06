"""Render dashboard charts from the processed marts (chart_*.png)."""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.dirname(os.path.abspath(__file__))
IMG = os.path.dirname(os.path.abspath(__file__))


plt.rcParams.update({"figure.dpi": 120, "axes.spines.top": False, "axes.spines.right": False})

# 1. Monthly revenue trend
m = pd.read_csv(os.path.join(DATA, "monthly_revenue.csv"), parse_dates=["order_month"])
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.plot(m["order_month"], m["revenue"] / 1e6, marker="o", color="#0b5394")
ax.set_title("Monthly revenue (GBP millions)")
ax.set_ylabel("Revenue (GBP M)")
ax.grid(alpha=0.3)
fig.autofmt_xdate()
fig.tight_layout()
fig.savefig(os.path.join(IMG, "chart_1-monthly-revenue.png"))
plt.close(fig)

# 2. Top countries by revenue (excl. UK, which dominates)
c = pd.read_csv(os.path.join(DATA, "country_revenue.csv"))
c_ex = c[c["Country"] != "United Kingdom"].head(10).iloc[::-1]
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.barh(c_ex["Country"], c_ex["revenue"] / 1e3, color="#38761d")
ax.set_title("Top 10 export markets by revenue, excl. UK (GBP thousands)")
ax.set_xlabel("Revenue (GBP K)")
fig.tight_layout()
fig.savefig(os.path.join(IMG, "chart_2-country-revenue.png"))
plt.close(fig)

# 3. Top products
p = pd.read_csv(os.path.join(DATA, "top_products.csv")).head(10).iloc[::-1]
labels = p["description"].str.slice(0, 38)
fig, ax = plt.subplots(figsize=(9, 5))
ax.barh(labels, p["revenue"] / 1e3, color="#b45f06")
ax.set_title("Top 10 products by revenue (GBP thousands)")
ax.set_xlabel("Revenue (GBP K)")
fig.tight_layout()
fig.savefig(os.path.join(IMG, "chart_3-top-products.png"))
plt.close(fig)

# 4. Daily orders
d = pd.read_csv(os.path.join(DATA, "daily_revenue.csv"), parse_dates=["order_date"])
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.plot(d["order_date"], d["orders"], color="#674ea7", linewidth=0.9)
ax.set_title("Daily order volume")
ax.set_ylabel("Orders")
ax.grid(alpha=0.3)
fig.autofmt_xdate()
fig.tight_layout()
fig.savefig(os.path.join(IMG, "chart_4-daily-orders.png"))
plt.close(fig)

print("charts written to", IMG)
