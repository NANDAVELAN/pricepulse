"""The training query of the price model, run in SQLite on a tiny shop."""

import importlib.util
import re
import sqlite3
import sys
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import MagicMock

SCRIPT = Path(__file__).resolve().parents[3] / "ml" / "train_price_model.py"


def monday(_, day):
    day = date.fromisoformat(day)
    return str(day - timedelta(days=day.weekday()))


def training_rows(db, monkeypatch):
    for name in ("numpy", "scipy", "scipy.optimize"):  # only the training needs them, not the query
        monkeypatch.setitem(sys.modules, name, MagicMock())
    spec = importlib.util.spec_from_file_location("train_price_model", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    db.create_function("DATE_TRUNC", 2, monday)
    db.create_function("WEEKS", 2, lambda a, b: (date.fromisoformat(b) - date.fromisoformat(a)).days // 7)
    sql = module.SQL.replace("gold.", "").replace("DATEDIFF(week, DATE ", "WEEKS(")
    return db.execute(re.sub(r"::\w+", "", sql)).fetchall()


def test_the_model_learns_only_from_completed_orders(monkeypatch):
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE gold_fact_orders (order_id, store_sk, order_date, order_status);
        CREATE TABLE gold_fact_sales (order_id, product_sk, store_sk, order_date, quantity, unit_price);
        CREATE TABLE gold_fact_competitor (product_sk, store_sk, observation_date, competitor_price);
        CREATE TABLE gold_dim_products (product_sk, product_id, list_price, unit_cost);
        INSERT INTO gold_fact_orders VALUES ('O1', 1, '2024-01-09', 'COMPLETED'), ('O2', 1, '2024-01-09', 'CANCELLED'),
            ('O3', 1, '2024-01-09', 'REFUNDED'), ('O4', 1, '2024-01-10', 'COMPLETED');
        INSERT INTO gold_fact_sales VALUES ('O1', 1, 1, '2024-01-09', 2, 100.0), ('O2', 1, 1, '2024-01-09', 50, 10.0),
            ('O3', 1, 1, '2024-01-09', 30, 10.0);
        INSERT INTO gold_fact_competitor VALUES (1, 1, '2024-01-11', 98.0);
        INSERT INTO gold_dim_products VALUES (1, 'P1', 110.0, 70.0);
    """)
    # product, store, week, bills with the product, units, all bills, price, competitor price, list price, cost
    assert training_rows(db, monkeypatch) == [("P1", 1, 1, 1, 2, 2, 100.0, 98.0, 110.0, 70.0)]
