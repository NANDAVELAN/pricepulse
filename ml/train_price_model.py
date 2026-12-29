"""Learns how weekly sales react to price, from Redshift, and writes price_model.json next to the price sync Lambda.

Run: python ml/train_price_model.py
The last 10 weeks are never trained on. They are used only to check the model. Deploy the Lambda again to use a new model.
"""

import json
import time
from pathlib import Path

import boto3
import numpy as np
from scipy.optimize import minimize

TEST_WEEKS = 10
SMOOTHING = 2.0  # pulls each product's price reaction towards the average of all products
MIN_MARGIN = 1.05  # the same limits as the Lambda
COMPETITOR_CAP = 1.05
MODEL_FILE = Path(__file__).parents[1] / "lambda_functions" / "pricepulse-price-sync" / "price_model.json"

# One row per product, store and week that had a sale and a known competitor price. Only completed orders show real demand
SQL = """
    WITH traffic AS (
        SELECT store_sk, DATE_TRUNC('week', order_date) AS week, COUNT(*) AS orders
        FROM gold.gold_fact_orders WHERE order_status = 'COMPLETED' GROUP BY 1, 2
    ),
    sales AS (
        SELECT product_sk, store_sk, DATE_TRUNC('week', order_date) AS week, COUNT(*) AS lines, SUM(quantity) AS units,
               SUM(quantity * unit_price) / SUM(quantity) AS price
        FROM gold.gold_fact_sales
        WHERE order_id IN (SELECT order_id FROM gold.gold_fact_orders WHERE order_status = 'COMPLETED')
        GROUP BY 1, 2, 3
    ),
    competitor AS (
        SELECT product_sk, store_sk, DATE_TRUNC('week', observation_date) AS week, AVG(competitor_price) AS price
        FROM gold.gold_fact_competitor GROUP BY 1, 2, 3
    )
    SELECT p.product_id, s.store_sk::VARCHAR, DATEDIFF(week, DATE '2024-01-01', s.week::DATE) AS week, s.lines, s.units, t.orders,
           s.price::FLOAT8, c.price::FLOAT8, p.list_price::FLOAT8, p.unit_cost::FLOAT8
    FROM sales s
    JOIN competitor c USING (product_sk, store_sk, week)
    JOIN traffic t USING (store_sk, week)
    JOIN gold.gold_dim_products p USING (product_sk)
"""


def read_rows():
    client = boto3.client("redshift-data", region_name="us-east-1")
    sid = client.execute_statement(WorkgroupName="pricepulse-wg", Database="pricepulse_dw", Sql=SQL)["Id"]
    while (d := client.describe_statement(Id=sid))["Status"] not in ("FINISHED", "FAILED", "ABORTED"):
        time.sleep(1)
    if d["Status"] != "FINISHED":
        raise RuntimeError(d.get("Error"))
    pages = client.get_paginator("get_statement_result").paginate(Id=sid)
    return [[next(iter(v.values())) for v in row] for page in pages for row in page["Records"]]


def poisson(y, product, own, gap, offset, weight, n, never_zero):
    """Poisson regression: log(y) = product level + product's own-price slope * own + shared gap slope * gap.

    A week without a sale has no recorded price, so those weeks are missing from the data. never_zero corrects for that;
    without it the model thinks customers care less about price than they do.
    """

    def loss(t):
        level, slope, mean, g = t[:n], t[n : 2 * n], t[2 * n], t[2 * n + 1]
        eta = offset + level[product] + slope[product] * own + g * gap
        mu = np.exp(eta)
        seen = -np.expm1(-mu) if never_zero else 1.0
        log_likelihood = (weight * (y * eta - mu - np.log(seen))).sum() - SMOOTHING / 2 * ((slope - mean) ** 2).sum()
        r = weight * (y - mu / seen)
        grad = np.concatenate([
            np.bincount(product, r, n), np.bincount(product, r * own, n) - SMOOTHING * (slope - mean),
            [SMOOTHING * (slope - mean).sum(), (r * gap).sum()],
        ])
        return -log_likelihood, -grad

    start = np.zeros(2 * n + 2)
    start[:n] = np.log((weight * y).sum() / (weight * np.exp(offset)).sum())
    fit = minimize(loss, start, jac=True, method="L-BFGS-B", options={"maxiter": 5000, "maxfun": 10000})
    if not fit.success:
        raise RuntimeError(f"Training did not finish: {fit.message}")
    return fit.x[:n], fit.x[n : 2 * n], fit.x[2 * n + 1]


def train(d, n, use_price=True):
    """Two parts: how many bills contain the product, and how many units each of those bills has."""
    own, gap = np.log(d["price"] / d["list"]) * use_price, np.log(d["price"] / d["comp"]) * use_price
    bills = poisson(d["lines"], d["product"], own, gap, np.log(d["orders"]), np.ones(len(own)), n, True)
    units = poisson(d["units"] / d["lines"], d["product"], own, gap, np.zeros(len(own)), d["lines"], n, False)
    return bills, units


def expected_units(model, d, price, sold_only=False, use_price=True):
    own, gap, p = np.log(price / d["list"]) * use_price, np.log(price / d["comp"]) * use_price, d["product"]
    bills, per_bill = (np.exp(level[p] + slope[p] * own + g * gap) for level, slope, g in model)
    bills = bills * d["orders"]
    return (bills / -np.expm1(-bills) if sold_only else bills) * per_bill


def elasticity(model):
    """% change in units for a 1% price change while the competitor stays still."""
    return sum(slope + g for _, slope, g in model)


def best_price(e, cost, low, high):
    """The price with the most profit, kept inside the range of prices the model has seen."""
    ideal = np.where(e < -1, cost * e / np.minimum(e + 1, -1e-9), np.inf)
    return np.maximum(np.clip(ideal, low, high), cost * MIN_MARGIN)


def main():
    rows = read_rows()
    ids = sorted({r[0] for r in rows})
    n = len(ids)
    names = ["week", "lines", "units", "orders", "price", "comp", "list", "cost"]
    d = dict(zip(names, np.array([r[2:] for r in rows], float).T))
    d["product"] = np.searchsorted(ids, [r[0] for r in rows])
    d["cell"] = np.unique([f"{r[0]} {r[1]}" for r in rows], return_inverse=True)[1]
    is_test = d["week"] > d["week"].max() - TEST_WEEKS
    old, new = ({k: v[m] for k, v in d.items()} for m in (~is_test, is_test))
    print(f"{len(rows):,} product-store-weeks: {len(old['week']):,} to train on, {len(new['week']):,} to test on")

    model = train(old, n)
    flat = train(old, n, use_price=False)
    average = np.bincount(old["cell"], old["units"], d["cell"].max() + 1) / np.maximum(np.bincount(old["cell"], minlength=d["cell"].max() + 1), 1)

    def error(prediction):
        return 100 * np.abs(prediction - new["units"]).sum() / new["units"].sum()

    errors = {
        "simple_average": error(average[new["cell"]]),
        "model_without_price": error(expected_units(flat, new, new["price"], True, False)),
        "model": error(expected_units(model, new, new["price"], True)),
    }
    print("Error on unseen weeks:", {k: f"{v:.1f}%" for k, v in errors.items()})

    # Profit: prices are chosen with the old weeks, but judged by a second model that learned only from the unseen weeks.
    judge = train(new, n)
    low, high = np.quantile(old["price"] / old["list"], [0.01, 0.99])
    best = best_price(elasticity(model)[new["product"]], new["cost"], low * new["list"], high * new["list"])
    policies = {
        "list_price": new["list"],
        "match_competitor": np.maximum(new["comp"], new["cost"] * MIN_MARGIN),
        "model": best,
        "model_with_cap": np.maximum(np.minimum(best, new["comp"] * COMPETITOR_CAP), new["cost"] * MIN_MARGIN),
    }
    profit = {k: float(((p - new["cost"]) * expected_units(judge, new, p)).sum()) for k, p in policies.items()}
    units = {k: float(expected_units(judge, new, p).sum()) for k, p in policies.items()}
    for k in policies:
        print(f"{k:17} price {100 * (policies[k] / new['list']).mean():5.1f}% of list | units {units[k]:9,.0f} | profit {profit[k]:12,.0f}")

    e = elasticity(model)
    print(f"Elasticity: average {e.mean():.2f}, from {e.min():.2f} to {e.max():.2f}")
    result = {
        "low": round(float(low), 4), "high": round(float(high), 4),
        "elasticity": {p: round(float(x), 3) for p, x in zip(ids, e)},
        "error_pct": {k: round(v, 1) for k, v in errors.items()}, "estimated_profit": {k: round(v) for k, v in profit.items()},
    }
    if profit["model_with_cap"] <= profit["match_competitor"]:
        raise SystemExit("The model does not beat matching the competitor, so price_model.json was not changed")
    MODEL_FILE.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
