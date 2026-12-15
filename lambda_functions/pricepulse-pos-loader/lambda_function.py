import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import unquote_plus

import boto3

s3 = boto3.client("s3")
redshift = boto3.client("redshift-data")
glue = boto3.client("glue")

BUCKET = os.environ["BRONZE_BUCKET"]
WORKGROUP = os.environ["REDSHIFT_WORKGROUP"]
DATABASE = os.environ["REDSHIFT_DATABASE"]
GOLD_BUCKET = os.environ["GOLD_BUCKET"]
REDSHIFT_ROLE_ARN = os.environ["REDSHIFT_ROLE_ARN"]  # the role Redshift itself uses to write the Gold files

PREFIX = "pricepulse/streaming/pos_bills/"
IST = timezone(timedelta(hours=5, minutes=30))

# Same columns as bills_out and lines_out in glue_scripts/pricepulse-pos-stream-to-redshift.py, so change both together
BILL_COLUMNS = (
    "event_id, invoice_id, store_id, store_sk, date_sk, event_ts, payment_mode, payment_status, line_count, item_count, "
    "subtotal_amt, discount_pct, discount_amt, taxable_amt, gst_amt, round_off_amt, total_amt, ingested_at, bill_date"
)
LINE_COLUMNS = (
    "bill_line_id, event_id, invoice_id, store_id, store_sk, product_id, product_sk, date_sk, line_item_seq, qty, unit_price, "
    "unit_cost, line_subtotal_amt, line_discount_amt, line_taxable_amt, line_gst_amt, line_net_amt, stock_after_sale, bill_date"
)

# shortcut: the Data API takes 40 statements of 100 KB, about 2,500 bills at once; use COPY from S3 if a batch gets bigger
ROWS_PER_STATEMENT = 250


# The SQL below is built as text, so every value from a file must pass through one of these four checks first
def text(value):
    """Only plain characters: no quotes, and no backslash, which Redshift reads as an escape."""
    if not re.fullmatch(r"[A-Za-z0-9 _-]{1,64}", value):
        raise ValueError(f"Unexpected text: {value!r}")
    return value


def code(value):
    if not re.fullmatch(r"[A-Z0-9]{1,32}", value):
        raise ValueError(f"Bad store or product ID: {value!r}")
    return value


def number(value):
    d = Decimal(str(value))
    if not d.is_finite():
        raise ValueError(f"Not a number: {value!r}")
    return f"{d:f}"


def whole(value):
    d = Decimal(number(value))
    if d != int(d):
        raise ValueError(f"Not a whole number: {value!r}")
    return int(d)


def parse_bill(line):
    """One JSON line as checked values, ready for SQL. The warehouse keys (store_sk, product_sk) are added later."""
    b = json.loads(line, parse_float=Decimal)
    event_ts = datetime.fromisoformat(b["event_ts"])
    if event_ts.tzinfo is None:
        raise ValueError(f"event_ts has no time zone: {b['event_ts']!r}")
    if not b["lines"]:
        raise ValueError("The bill has no lines")
    day = event_ts.astimezone(IST)  # Indian business day
    return {
        "event_id": str(uuid.UUID(b["event_id"])),
        "invoice_id": text(b["invoice_id"]),
        "store_id": code(b["store_id"]),
        "event_ts": event_ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f"),
        "date_sk": day.strftime("%Y%m%d"),
        "bill_date": day.strftime("%Y-%m-%d"),
        "payment": f"'{text(b['payment_mode'])}', '{text(b['payment_status'])}'",
        "counts": f"{whole(b['line_count'])}, {whole(b['item_count'])}",
        "amounts": ", ".join(number(b[k]) for k in (
            "subtotal_amt", "discount_pct", "discount_amt", "taxable_amt", "gst_amt", "round_off_amt", "total_amt")),
        "lines": [{
            "seq": whole(x["line_item_seq"]),
            "product_id": code(x["product_id"]),
            "qty": whole(x["qty"]),
            "amounts": ", ".join(number(x[k]) for k in (
                "unit_price", "unit_cost", "line_subtotal_amt", "line_discount_amt", "line_taxable_amt", "line_gst_amt", "line_net_amt")),
            "stock": whole(x["inventory_effect"]["new_stock_qty"]),
        } for x in b["lines"]],
    }


def read_bills(message):
    """All bills in the files that one SQS message names. Empty for S3's test event and for files that are not bills."""
    bills = []
    for record in json.loads(message["body"]).get("Records", []):
        key = unquote_plus(record["s3"]["object"]["key"])
        if key.startswith(PREFIX) and key.endswith(".json"):
            body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode("utf-8")
            bills += [parse_bill(line) for line in body.split("\n") if line.strip()]
    return bills


def wait_for(statement_id):
    while True:
        d = redshift.describe_statement(Id=statement_id)
        if d["Status"] == "FINISHED":
            return
        if d["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Redshift: {d.get('Error')}")
        time.sleep(0.5)


def query(sql):
    sid = redshift.execute_statement(WorkgroupName=WORKGROUP, Database=DATABASE, Sql=sql)["Id"]
    wait_for(sid)
    # shortcut: reads one result page, which holds thousands of rows; a missing ID fails the message, so add paging if that happens
    return [[next(iter(cell.values())) for cell in row] for row in redshift.get_statement_result(Id=sid)["Records"]]


def read_keys(dimension, name):
    """{id: warehouse key} for one dimension table."""
    return dict(query(f"SELECT {name}_id, {name}_sk FROM gold.{dimension}"))


def chunks(rows):
    return [", ".join(rows[i:i + ROWS_PER_STATEMENT]) for i in range(0, len(rows), ROWS_PER_STATEMENT)]


def unload(table, columns, days):
    """Rewrites the Gold S3 folder of each day from Redshift. bill_date becomes the folder name, as in the Glue jobs."""
    # shortcut: a day whose only bills all moved to another day keeps its old files; delete that folder by hand if it happens
    dates = ", ".join(f"''{d}''" for d in days)
    # PARALLEL OFF: otherwise Redshift writes one tiny file per row
    return (f"UNLOAD ('SELECT {columns} FROM gold.{table} WHERE bill_date IN ({dates})') TO 's3://{GOLD_BUCKET}/pricepulse/gold/{table}/' "
            f"IAM_ROLE '{REDSHIFT_ROLE_ARN}' FORMAT PARQUET PARTITION BY (bill_date) CLEANPATH PARALLEL OFF")


def add_partitions(table, days):
    """Tells the Glue catalog about new day folders, so Athena can see them."""
    storage = glue.get_table(DatabaseName="pricepulse_gold", Name=table)["Table"]["StorageDescriptor"]
    errors = glue.batch_create_partition(DatabaseName="pricepulse_gold", TableName=table, PartitionInputList=[
        {"Values": [d], "StorageDescriptor": {**storage, "Location": f"s3://{GOLD_BUCKET}/pricepulse/gold/{table}/bill_date={d}/"}}
        for d in days
    ]).get("Errors", [])
    errors = [e for e in errors if e["ErrorDetail"]["ErrorCode"] != "AlreadyExistsException"]
    if errors:
        raise RuntimeError(f"Glue catalog: {errors}")


def write_bills(bills, stores, products):
    """Replaces these bills and their lines in Redshift, then rewrites their days in Gold S3, so a repeated bill never counts twice.

    If a statement fails, Redshift undoes its table changes, but S3 files already deleted or written stay that way. Gold can
    then be wrong until the retry rewrites the same days.
    """
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    bill_rows, line_rows = [], []
    for b in bills:
        store = f"'{b['store_id']}', {int(stores[b['store_id']])}"
        bill_rows.append(
            f"('{b['event_id']}', '{b['invoice_id']}', {store}, {b['date_sk']}, '{b['event_ts']}', {b['payment']}, "
            f"{b['counts']}, {b['amounts']}, '{now}', '{b['bill_date']}')"
        )
        line_rows += [
            f"('{b['event_id']}-{x['seq']}', '{b['event_id']}', '{b['invoice_id']}', {store}, '{x['product_id']}', "
            f"{int(products[x['product_id']])}, {b['date_sk']}, {x['seq']}, {x['qty']}, {x['amounts']}, {x['stock']}, '{b['bill_date']}')"
            for x in b["lines"]
        ]
    ids = chunks([f"'{b['event_id']}'" for b in bills])
    # A resent bill can move to a new day, so the day it leaves is rewritten too
    old_days = {d for i in ids for (d,) in query(f"SELECT DISTINCT bill_date FROM gold.gold_fact_pos_bills WHERE event_id IN ({i})")}
    days = sorted(old_days | {b["bill_date"] for b in bills})
    wait_for(redshift.batch_execute_statement(WorkgroupName=WORKGROUP, Database=DATABASE, Sqls=[
        "LOCK gold.gold_fact_pos_bills",  # one load at a time: two at once could add a bill twice or mix up a day's Gold files
        *(f"DELETE FROM gold.gold_fact_pos_bill_lines WHERE event_id IN ({i})" for i in ids),
        *(f"DELETE FROM gold.gold_fact_pos_bills WHERE event_id IN ({i})" for i in ids),
        *(f"INSERT INTO gold.gold_fact_pos_bills ({BILL_COLUMNS}) VALUES {r}" for r in chunks(bill_rows)),
        *(f"INSERT INTO gold.gold_fact_pos_bill_lines ({LINE_COLUMNS}) VALUES {r}" for r in chunks(line_rows)),
        unload("gold_fact_pos_bills", BILL_COLUMNS, days),
        unload("gold_fact_pos_bill_lines", LINE_COLUMNS, days),
    ])["Id"])
    for table in ("gold_fact_pos_bills", "gold_fact_pos_bill_lines"):
        add_partitions(table, days)


def lambda_handler(event, context):
    """Loads new POS bill files from Bronze S3 into Redshift and Gold S3.

    Firehose saves a file, S3 tells the SQS queue pricepulse-pos-load-q, and SQS starts this function with up to 10
    messages. A message with a bad bill is returned as failed, so only that one is tried again; after 3 tries SQS moves
    it to pricepulse-pos-load-dlq. If Redshift fails, the error is raised and every message is tried again.
    """
    failed, loads = [], []

    def fail(message_id, error):
        print(f"Message {message_id} failed: {type(error).__name__}: {error}")
        failed.append({"itemIdentifier": message_id})

    for message in event["Records"]:
        try:
            bills = read_bills(message)
        except Exception as e:
            fail(message["messageId"], e)
            continue
        if bills:
            loads.append((message["messageId"], bills))

    newest = {}
    if loads:
        stores, products = read_keys("gold_dim_stores", "store"), read_keys("gold_dim_products", "product")
        for message_id, bills in loads:
            unknown = ({b["store_id"] for b in bills} - stores.keys()) | ({x["product_id"] for b in bills for x in b["lines"]} - products.keys())
            if unknown:
                fail(message_id, ValueError(f"Not in the store or product table: {sorted(unknown)}"))
                continue
            for b in bills:
                if b["event_id"] not in newest or b["event_ts"] > newest[b["event_id"]]["event_ts"]:
                    newest[b["event_id"]] = b
    if newest:
        write_bills(list(newest.values()), stores, products)
    print(f"Loaded {len(newest)} bills and {sum(len(b['lines']) for b in newest.values())} lines; {len(failed)} messages failed")
    return {"batchItemFailures": failed}
