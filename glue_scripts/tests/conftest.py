"""Loads the two Glue scripts with fake AWS modules and runs them on small local files."""

import csv
import importlib.util
import sqlite3
import sys
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

for name in ("boto3", "awsglue", "awsglue.utils", "awsglue.context", "awsglue.job", "awsglue.dynamicframe"):
    sys.modules[name] = MagicMock()

from pyspark.sql import SparkSession  # noqa: E402

SCRIPTS = Path(__file__).resolve().parents[1]
T = "2026-01-05T05:00:00+00:00"

# A small, clean shop: O2 is a guest order, and O3 has two products, so its return cannot name one
ROWS = {
    "stores": [dict(store_id="ST1", store_name="Store", city="Chennai", country="IN", store_type="X", opened_date="2020-01-01",
                    timezone="Asia/Kolkata", is_active="true")],
    "suppliers": [dict(supplier_id="SUP1", supplier_name="Supplier", country="IN", lead_time_days="3", payment_terms="N30", active="true")],
    "products": [dict(product_id=p, sku=p, product_name=p, category="C", brand="B", supplier_id="SUP1", unit_cost="70", list_price="100",
                      currency="INR", tax_rate="0.05", unit="pack", is_active="true", created_at=T) for p in ("P1", "P2")],
    "customers": [dict(customer_id="C1", customer_segment="RETAIL", city="Chennai", country="IN", signup_date="2024-01-01",
                       loyalty_tier="NONE", email="c1@example.test", is_active="true")],
    "promotions": [dict(promotion_id="PR1", promotion_name="Sale", promotion_type="FIXED", discount_value="5", start_date="2026-01-01",
                        end_date="2026-02-01", channel="POS", status="ACTIVE")],
    "orders": [dict(order_id=o, customer_id=c, store_id="ST1", order_timestamp=T, order_status="COMPLETED", channel="POS", currency="INR",
                    subtotal="200", tax_amount="10", shipping_amount="0", total_amount="210", promotion_id="", source_system="S", updated_at=T)
               for o, c in (("O1", "C1"), ("O2", ""), ("O3", "C1"))],
    "order_lines": [dict(order_line_id=i, order_id=o, product_id=p, line_number="1", quantity="2", unit_price="100", discount_amount="0",
                         line_amount="200", currency="INR", promotion_id="", source_updated_at=T)
                    for i, o, p in (("L1", "O1", "P1"), ("L2", "O2", "P1"), ("L3", "O3", "P1"), ("L4", "O3", "P2"))],
    "payments": [dict(payment_id="PAY1", order_id="O1", payment_method="UPI", payment_status="CAPTURED", amount="210", currency="INR",
                      provider="UPI", payment_timestamp=T, provider_reference="R1")],
    "returns": [dict(return_id=r, order_id=o, customer_id=c, return_timestamp=T, reason="X", refund_amount="50", return_status="OK")
                for r, o, c in (("R2", "O2", ""), ("R3", "O3", "C1"))],
    "inventory_snapshots": [dict(snapshot_id="I1", snapshot_timestamp=T, store_id="ST1", product_id="P1", on_hand_qty="10", reserved_qty="1",
                                 reorder_point="5", source_system="E")],
    "competitor_prices": [dict(observation_id="CP1", competitor_id="C", competitor_name="N", product_id="P1", store_id="ST1", observed_at=T,
                               competitor_price="99", currency="INR", availability="IN_STOCK", source="WEB")],
    "price_changes": [dict(price_change_id="PC1", product_id="P1", store_id="ST1", old_price="100", new_price="95", effective_timestamp=T,
                           reason="MANUAL")],
}


def load(filename):
    spec = importlib.util.spec_from_file_location("glue_job", SCRIPTS / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def session():
    spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")             .getOrCreate())
    spark.sparkContext.setLogLevel("OFF")
    yield spark
    spark.stop()


class FakeRedshift:
    """Runs the job's own SQL in SQLite, one statement at a time, as Glue's Redshift connection does."""

    def __init__(self):
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.create_function("STRICT_INT", 1, int)  # SQLite reads bad text as 0, but Redshift raises an error
        self.write_dynamic_frame = self

    def from_options(self, frame, connection_type, connection_options, transformation_ctx):
        stage = connection_options["dbtable"].removeprefix("gold.")
        columns = ", ".join(frame.columns)
        self.db.execute(f"CREATE TABLE IF NOT EXISTS {stage.removeprefix('stg_')} ({columns})")
        self.db.execute(f"DROP TABLE IF EXISTS {stage}")
        self.db.execute(f"CREATE TABLE {stage} ({columns})")
        rows = [[float(v) if isinstance(v, Decimal) else v if v is None or isinstance(v, int) else str(v) for v in r] for r in frame.collect()]
        self.db.executemany(f"INSERT INTO {stage} VALUES ({', '.join('?' * len(frame.columns))})", rows)
        try:
            for sql in connection_options["postactions"].split(";"):
                self.db.execute(sql.replace("gold.", "").replace("CAST(", "STRICT_INT(").replace(" AS INTEGER)", ")")).fetchall()
        except sqlite3.Error:
            self.db.execute("ROLLBACK")
            raise

    def column(self, table, name):
        return sorted(r[0] for r in self.db.execute(f"SELECT {name} FROM {table}"))


class Lake:
    """Bronze, Silver and Gold folders on disk, and the two jobs that fill them."""

    def __init__(self, spark, root):
        self.spark, self.root = spark, root
        self.silver_root = f"file://{root}/silver"
        self.b2s = load("Bronze to Silver transformation.py")
        self.b2s.spark, self.b2s.run_id = spark, "run-1"
        self.b2s.find_bronze_s3_uri = lambda table: f"file://{root}/bronze/{table}.csv"
        self.b2s.sync_catalog_table = lambda *a: None
        self.b2s.configure_spark(spark)
        self.s2g = load("silver to gold transformation.py")
        self.s2g.spark, self.s2g.write_redshift = spark, False
        self.s2g.silver_root, self.s2g.gold_root = self.silver_root, f"file://{root}/gold"
        self.s2g.sync_gold_catalog = lambda *a: None
        (root / "bronze").mkdir()
        for table in ROWS:
            self.write(table, ROWS[table])

    def connect_redshift(self):
        self.s2g.glueContext = redshift = FakeRedshift()
        self.s2g.DynamicFrame = MagicMock(fromDF=lambda df, context, name: df)
        self.s2g.write_redshift, self.s2g.redshift_conn = True, "test"
        return redshift

    def write(self, table, rows, extra=""):
        with open(self.root / "bronze" / f"{table}.csv", "w", newline="") as f:
            writer = csv.DictWriter(f, list(ROWS[table][0]))
            writer.writeheader()
            writer.writerows(rows)
            f.write(extra)

    def change(self, table, row=0, **values):
        """The clean rows of a table, with some values of one row replaced."""
        self.write(table, [{**r, **values} if n == row else r for n, r in enumerate(ROWS[table])])

    def to_silver(self, tables="all"):
        return self.b2s.run_tables(self.b2s.resolve_tables(tables), self.silver_root)

    def to_gold(self, tables="all"):
        self.s2g.run_tables(self.s2g.resolve_tables(tables))

    def silver(self, table):
        return self.spark.read.parquet(f"{self.silver_root}/{table}/").collect()

    def rejects(self, table):
        """{id: reason} for the rows that the last run refused."""
        rows = self.spark.read.parquet(f"{self.silver_root}/_rejects/{table}/").collect()
        return {r[0]: r.reject_reason for r in rows}

    def gold(self, table):
        return self.spark.read.parquet(f"file://{self.root}/gold/{table}/").collect()


@pytest.fixture
def lake(session, tmp_path):
    session.conf.set("spark.sql.ansi.enabled", "true")  # the default in Glue 6.0
    return Lake(session, tmp_path)


@pytest.fixture(params=["true", "false"], ids=["ansi_on", "ansi_off"])
def lake_in_both_modes(request, lake):
    """Strict casts are on in Glue 6.0 and off in older versions. The job must do the same in both."""
    lake.spark.conf.set("spark.sql.ansi.enabled", request.param)
    return lake
