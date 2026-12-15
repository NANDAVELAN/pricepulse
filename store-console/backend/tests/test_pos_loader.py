"""The POS loader Lambda, with a fake S3 and an in-memory SQLite database that runs its SQL in place of Redshift."""

import importlib.util
import io
import json
import sqlite3
from pathlib import Path
from urllib.parse import quote_plus

import boto3
import pytest

LAMBDA = Path(__file__).resolve().parents[3] / "lambda_functions" / "pricepulse-pos-loader" / "lambda_function.py"
PREFIX = "pricepulse/streaming/pos_bills/ingest_date=2026-12-15/"
E1, E2 = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"

# Same columns and order as bills_out and lines_out in glue_scripts/pricepulse-pos-stream-to-redshift.py
BILL_COLS = ("event_id, invoice_id, store_id, store_sk, date_sk, event_ts, payment_mode, payment_status, line_count, item_count, "
             "subtotal_amt, discount_pct, discount_amt, taxable_amt, gst_amt, round_off_amt, total_amt, ingested_at, bill_date")
LINE_COLS = ("bill_line_id, event_id, invoice_id, store_id, store_sk, product_id, product_sk, date_sk, line_item_seq, qty, unit_price, "
             "unit_cost, line_subtotal_amt, line_discount_amt, line_taxable_amt, line_gst_amt, line_net_amt, stock_after_sale, bill_date")


def bill(event_id=E1, products=("P0001", "P0002"), **changes):
    lines = [{"line_item_seq": n, "product_id": p, "product_name": "Dad's \\ snack", "qty": 2, "unit_price": 50.0, "unit_cost": 35.5,
              "line_subtotal_amt": 100.0, "line_discount_amt": 10.0, "line_taxable_amt": 90.0, "line_gst_amt": 4.5,
              "line_net_amt": 94.5, "inventory_effect": {"new_stock_qty": 8}} for n, p in enumerate(products, 1)]
    return {"event_id": event_id, "event_ts": "2026-12-14T20:00:00.123456Z", "store_id": "ST0001", "invoice_id": "INV-ST0001-000124-9F3A1C",
            "payment_mode": "UPI", "payment_status": "PAID", "line_count": len(lines), "item_count": 2 * len(lines), "subtotal_amt": 200.0,
            "discount_pct": 10.0, "discount_amt": 20.0, "taxable_amt": 180.0, "gst_amt": 9.0, "round_off_amt": 0.0, "total_amt": 189.0,
            "lines": lines, **changes}


class FakeAws:
    """S3 and the Redshift Data API in one object, with only the calls the loader makes."""

    def __init__(self):
        self.files, self.writes, self.fail_write, self.results = {}, [], False, {}
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.executescript(f"""
            ATTACH ':memory:' AS gold;
            CREATE TABLE gold.gold_dim_stores (store_id, store_sk);
            CREATE TABLE gold.gold_dim_products (product_id, product_sk);
            CREATE TABLE gold.gold_fact_pos_bills ({BILL_COLS});
            CREATE TABLE gold.gold_fact_pos_bill_lines ({LINE_COLS});
            INSERT INTO gold.gold_dim_stores VALUES ('ST0001', 101);
            INSERT INTO gold.gold_dim_products VALUES ('P0001', 201), ('P0002', 202);
        """)

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.files[Key].encode())}

    def execute_statement(self, Sql, **_):
        rows = self.db.execute(Sql)
        names = [c[0] for c in rows.description]
        self.results["read"] = {"ColumnMetadata": [{"name": n} for n in names], "Records": [
            [{"longValue" if isinstance(v, int) else "stringValue": v} for v in row] for row in rows]}
        return {"Id": "read"}

    def batch_execute_statement(self, Sqls, **_):
        self.writes.append(Sqls)
        if not self.fail_write:
            for sql in Sqls:
                if not sql.startswith("LOCK "):  # SQLite has no LOCK
                    self.db.execute(sql)
        return {"Id": "write"}

    def describe_statement(self, Id):
        return {"Status": "FAILED", "Error": "boom"} if Id == "write" and self.fail_write else {"Status": "FINISHED"}

    def get_statement_result(self, Id):
        return self.results[Id]

    def rows(self, table):
        cur = self.db.execute(f"SELECT * FROM gold.{table} ORDER BY 1")
        return [dict(zip([c[0] for c in cur.description], r)) for r in cur]

    def message(self, message_id, *lines, key=None):
        """Saves a file with these lines and returns the SQS record that S3 sends for it."""
        key = key or f"{PREFIX}{message_id}.json"
        self.files[key] = "\n".join(x if isinstance(x, str) else json.dumps(x) for x in lines) + "\n"
        body = {"Records": [{"s3": {"bucket": {"name": "bronze"}, "object": {"key": quote_plus(key, safe="/")}}}]}
        return {"messageId": message_id, "body": json.dumps(body)}


@pytest.fixture
def aws():
    return FakeAws()


@pytest.fixture
def load(aws, monkeypatch):
    for name in ("BRONZE_BUCKET", "REDSHIFT_WORKGROUP", "REDSHIFT_DATABASE"):
        monkeypatch.setenv(name, "bronze")
    monkeypatch.setattr(boto3, "client", lambda name, **_: aws)
    spec = importlib.util.spec_from_file_location("pos_loader_lambda", LAMBDA)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def run(*records):
        result = module.lambda_handler({"Records": list(records)}, None)
        return [f["itemIdentifier"] for f in result["batchItemFailures"]]
    return run


def test_loads_every_bill_in_a_file(aws, load):
    assert load(aws.message("m=1 a", bill(E1), "", bill(E2, products=["P0002"]))) == []  # the key is URL-encoded in the event

    bills, lines = aws.rows("gold_fact_pos_bills"), aws.rows("gold_fact_pos_bill_lines")
    assert [b["event_id"] for b in bills] == [E1, E2]
    assert [x["bill_line_id"] for x in lines] == [f"{E1}-1", f"{E1}-2", f"{E2}-1"]

    first = bills[0]
    assert first.pop("ingested_at")
    assert first == {
        "event_id": E1, "invoice_id": "INV-ST0001-000124-9F3A1C", "store_id": "ST0001", "store_sk": 101,
        "date_sk": 20261215, "event_ts": "2026-12-14 20:00:00.123456", "bill_date": "2026-12-15",  # 8 pm UTC is the next day in India
        "payment_mode": "UPI", "payment_status": "PAID", "line_count": 2, "item_count": 4, "subtotal_amt": 200, "discount_pct": 10,
        "discount_amt": 20, "taxable_amt": 180, "gst_amt": 9, "round_off_amt": 0, "total_amt": 189,
    }
    assert lines[1] == {
        "bill_line_id": f"{E1}-2", "event_id": E1, "invoice_id": "INV-ST0001-000124-9F3A1C", "store_id": "ST0001", "store_sk": 101,
        "product_id": "P0002", "product_sk": 202, "date_sk": 20261215, "line_item_seq": 2, "qty": 2, "unit_price": 50, "unit_cost": 35.5,
        "line_subtotal_amt": 100, "line_discount_amt": 10, "line_taxable_amt": 90, "line_gst_amt": 4.5, "line_net_amt": 94.5,
        "stock_after_sale": 8, "bill_date": "2026-12-15",
    }


def test_repeated_event_in_one_batch_keeps_the_newest(aws, load):
    newer = bill(event_ts="2026-12-14T21:00:00Z", products=["P0001"])
    assert load(aws.message("m1", newer, bill()), aws.message("m2", bill())) == []
    assert [b["event_ts"] for b in aws.rows("gold_fact_pos_bills")] == ["2026-12-14 21:00:00.000000"]
    assert len(aws.rows("gold_fact_pos_bill_lines")) == 1


def test_resent_bill_replaces_the_old_one(aws, load):
    load(aws.message("m1", bill()))
    load(aws.message("m2", bill(event_ts="2026-12-14T21:00:00Z", products=["P0001"])))
    assert [b["event_ts"] for b in aws.rows("gold_fact_pos_bills")] == ["2026-12-14 21:00:00.000000"]
    assert len(aws.rows("gold_fact_pos_bill_lines")) == 1  # the old second line is gone too


@pytest.mark.parametrize("bad", [
    "not json",
    bill(event_id="1' OR '1'='1"),
    bill(store_id="ST0001'"),
    bill(store_id="ST9999"),  # not in the store table
    bill(products=["P0001", "P9999"]),  # not in the product table
    bill(products=[]),
    bill(invoice_id="INV\\"),  # Redshift reads a backslash as an escape
    bill(total_amt="1); DROP TABLE x"),
    bill(total_amt=float("nan")),
    bill(line_count=1.5),
    bill(event_ts="yesterday"),
    bill(event_ts="2026-12-14T20:00:00"),  # no time zone
])
def test_bad_bill_fails_only_its_own_message(aws, load, bad):
    assert load(aws.message("bad", bad), aws.message("good", bill(E2))) == ["bad"]
    assert [b["event_id"] for b in aws.rows("gold_fact_pos_bills")] == [E2]


def test_ignores_test_events_and_other_files(aws, load):
    test_event = {"messageId": "t", "body": json.dumps({"Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "bronze"})}
    other_folder = aws.message("o", bill(), key="pricepulse/price_sync/latest/ST0001.json")
    other_type = aws.message("c", bill(), key=PREFIX + "bills.csv")
    assert load(test_event, other_folder, other_type) == []
    assert aws.writes == []


def test_failed_write_is_retried(aws, load):
    aws.fail_write = True
    with pytest.raises(RuntimeError, match="boom"):
        load(aws.message("m1", bill()))


def test_large_batch_stays_inside_the_data_api_limits(aws, load):
    many = [bill(f"{n:08d}-1111-4111-8111-111111111111") for n in range(1000)]
    assert load(aws.message("m1", *many)) == []
    assert len(aws.rows("gold_fact_pos_bills")) == 1000
    assert len(aws.writes) == 1  # one transaction
    assert len(aws.writes[0]) <= 40 and max(map(len, aws.writes[0])) < 100_000
