import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP, Decimal
from pathlib import Path

import boto3

s3 = boto3.client("s3")
redshift = boto3.client("redshift-data")
sns = boto3.client("sns")

BUCKET = os.environ["BRONZE_BUCKET"]
WORKGROUP = os.environ["REDSHIFT_WORKGROUP"]
DATABASE = os.environ["REDSHIFT_DATABASE"]
TOPIC_ARN = os.environ.get("SYNC_TOPIC_ARN", "")  # pricepulse-price-sync-events, empty sends no email
MAX_TRIES = int(os.environ.get("MAX_TRIES", "3"))  # must match Maximum receives on pricepulse-price-sync-q

IST = timezone(timedelta(hours=5, minutes=30))

MIN_MARGIN = Decimal("1.05")  # never sell below cost + 5%
DAILY_LIMIT = Decimal("0.05")  # never move more than 5% from the price at the start of the day

COMPETITOR_CAP = Decimal("1.05")  # never aim for more than 5% above the competitor

# Written by ml/train_price_model.py and deployed with this file
MODEL = json.loads(Path(__file__).with_name("price_model.json").read_text(encoding="utf-8"), parse_float=Decimal)

# The price set by the latest sync or undo, else the list price
PRICES_SQL = """
    WITH price_log AS (
        SELECT product_sk, new_price,
               ROW_NUMBER() OVER (PARTITION BY product_sk ORDER BY effective_timestamp DESC) AS rn,
               effective_timestamp < CAST(:day_start AS TIMESTAMP) AS before_today
        FROM gold.gold_fact_price_changes
        WHERE store_sk = (SELECT store_sk FROM gold.gold_dim_stores WHERE store_id = :store_id)
          AND (price_change_id LIKE 'SYNC-%' OR price_change_id LIKE 'UNDO-%')
    ),
    opening AS (
        SELECT product_sk, new_price, ROW_NUMBER() OVER (PARTITION BY product_sk ORDER BY rn) AS rn
        FROM price_log WHERE before_today
    )
    SELECT p.product_id, p.product_sk, s.store_sk, p.unit_cost, p.list_price,
           COALESCE(l.new_price, p.list_price) AS price,
           COALESCE(o.new_price, p.list_price) AS opening_price
    FROM gold.gold_dim_products p
    CROSS JOIN gold.gold_dim_stores s
    LEFT JOIN price_log l ON l.product_sk = p.product_sk AND l.rn = 1
    LEFT JOIN opening o ON o.product_sk = p.product_sk AND o.rn = 1
    WHERE s.store_id = :store_id AND p.is_active
"""


def model_price(product_id, list_price, cost):
    """The price with the most profit, inside the range of prices the model has seen. None for a product it does not know."""
    e = MODEL["elasticity"].get(product_id)  # % change in units for a 1% higher price
    if e is None:
        return None
    low, high = list_price * MODEL["low"], list_price * MODEL["high"]
    return min(max(cost * e / (e + 1), low), high) if e < -1 else high


def decide_price(price, opening, cost, competitor, best=None):
    """Returns (new price, reason). best is the model's price; without it we match the competitor.

    The margin floor wins over the daily limit, which wins over the competitor cap.
    """
    cent = Decimal("0.01")
    low = (opening * (1 - DAILY_LIMIT)).quantize(cent, ROUND_CEILING)
    high = (opening * (1 + DAILY_LIMIT)).quantize(cent, ROUND_FLOOR)
    floor = (cost * MIN_MARGIN).quantize(cent, ROUND_CEILING)
    cap = (competitor * COMPETITOR_CAP).quantize(cent, ROUND_FLOOR)
    if best is None:
        target, reason = competitor, "Matched competitor"
    elif best > cap:
        target, reason = cap, "Kept within 5% of competitor"
    else:
        target, reason = best.quantize(cent, ROUND_HALF_UP), "Best profit price"
    new = min(max(target, low), high)
    if new != target:
        reason = "5% daily limit reached"
    if new < floor:
        new, reason = floor, "Kept minimum margin"
    new = new.quantize(cent, ROUND_HALF_UP)
    return new, reason if new != price else "Already at the right price"


def wait_for(statement_id):
    while True:
        d = redshift.describe_statement(Id=statement_id)
        if d["Status"] == "FINISHED":
            return
        if d["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Redshift: {d.get('Error')}")
        time.sleep(0.5)


def query(sql, **params):
    sid = redshift.execute_statement(
        WorkgroupName=WORKGROUP, Database=DATABASE, Sql=sql,
        Parameters=[{"name": k, "value": v} for k, v in params.items()],
    )["Id"]
    wait_for(sid)
    page = redshift.get_statement_result(Id=sid)  # 50 short rows always fit in one page
    names = [c["name"] for c in page["ColumnMetadata"]]
    return [dict(zip(names, (next(iter(c.values())) for c in rec))) for rec in page["Records"]]


class CannotRetry(Exception):
    """A problem that a retry cannot fix, so the sync fails at once."""


def save(status):
    body = json.dumps(status).encode()
    s3.put_object(Bucket=BUCKET, Key=f"pricepulse/price_sync/latest/{status['store_id']}.json", Body=body, ContentType="application/json")
    if status["status"] != "RUNNING":
        s3.put_object(Bucket=BUCKET, Key=f"pricepulse/price_sync/runs/{status['sync_id']}.json", Body=body, ContentType="application/json")


def read_latest(store_id):
    """The store's status file, or None. Needs s3:ListBucket, or a missing file gives AccessDenied instead of NoSuchKey."""
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=f"pricepulse/price_sync/latest/{store_id}.json")["Body"].read())
    except s3.exceptions.NoSuchKey:
        return None


def statement_name(sync_id):
    return f"price-sync-{sync_id}"


def already_written(sync_id):
    """True if an earlier try already wrote this sync to Redshift. Redshift does not enforce primary keys, so we ask
    the Data API instead, which remembers each statement and its name for 24 hours. Waits for one that is still running."""
    for st in redshift.list_statements(StatementName=statement_name(sync_id), Status="ALL", RoleLevel=True)["Statements"]:
        if st["Status"] in ("SUBMITTED", "PICKED", "STARTED"):
            wait_for(st["Id"])
            return True
        if st["Status"] == "FINISHED":
            return True
    return False


def email(subject, lines):
    """Sends an email through SNS. A failed email is only logged, so the sync never fails or runs again because of it."""
    if not TOPIC_ARN:
        return
    try:
        sns.publish(TopicArn=TOPIC_ARN, Subject=subject[:100], Message="\n".join(lines))
    except Exception as e:
        print(f"Email not sent: {e}")


def fail(status, error):
    status.update(status="FAILED", error=str(error), changed=0, items=[])
    status.pop("writing", None)
    save(status)
    email(f"PricePulse: price sync failed for {status['store_id']}",
          [f"Store: {status['store_id']}", f"Sync: {status['sync_id']}", f"Error: {error}", "", "No prices were changed."])


def write_prices(sync_id, items, rows, now):
    """Both tables change together or not at all."""
    # The time is in UTC and the date is the shop's, like in every other fact table
    ts, day, date_sk = now.strftime("%Y-%m-%d %H:%M:%S.%f"), f"{now.astimezone(IST):%Y-%m-%d}", f"{now.astimezone(IST):%Y%m%d}"
    seen, changed = [], []
    for i in items:
        r = rows[i["product_id"]]
        keys = f"{date_sk}, {int(r['product_sk'])}, {int(r['store_sk'])}"
        if i["competitor_price"] is not None:
            seen.append(
                f"('WEB-{sync_id}-{i['product_id']}', {keys}, 'SPENCERS', 'Spencers', 'IN_STOCK', 'WEB', "
                f"{Decimal(str(i['competitor_price']))}, '{ts}', '{day}')"
            )
        if i["new_price"] != i["old_price"]:
            old, new = Decimal(str(i["old_price"])), Decimal(str(i["new_price"]))
            changed.append(
                f"('SYNC-{sync_id}-{i['product_id']}', {keys}, '{i['reason']}', {old}, {new}, {new - old}, '{ts}', '{day}')"
            )
    sqls = []
    if seen:
        sqls.append(
            "INSERT INTO gold.gold_fact_competitor (observation_id, date_sk, product_sk, store_sk, competitor_id, competitor_name, "
            "availability, source, competitor_price, observed_at, observation_date) VALUES " + ", ".join(seen)
        )
    if changed:
        sqls.append(
            "INSERT INTO gold.gold_fact_price_changes (price_change_id, date_sk, product_sk, store_sk, reason, old_price, new_price, "
            "price_delta, effective_timestamp, effective_date) VALUES " + ", ".join(changed)
        )
    if sqls:
        wait_for(redshift.batch_execute_statement(
            WorkgroupName=WORKGROUP, Database=DATABASE, Sqls=sqls, StatementName=statement_name(sync_id))["Id"])
    return len(changed)


def sync_prices(status, prices, latest):
    """Decides the new prices and writes them to Redshift once, even when SQS delivers the message again."""
    store_id, sync_id = status["store_id"], status["sync_id"]
    if latest and latest["sync_id"] == sync_id and latest.get("writing") and already_written(sync_id):
        # An earlier try wrote to Redshift but stopped before saving DONE: keep its items so Undo still works
        status.update({k: latest[k] for k in ("checked", "total", "changed", "items")})
        return

    midnight = datetime.now(IST).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    rows = {r["product_id"]: r for r in query(PRICES_SQL, store_id=store_id, day_start=midnight.strftime("%Y-%m-%d %H:%M:%S"))}
    status["checked"] = status["total"] = len(rows)
    try:
        found = {p: Decimal(v) for p, v in prices.items() if p in rows}
    except (ArithmeticError, TypeError, AttributeError):
        found = {}
    if not found or not all(v.is_finite() and v > 0 for v in found.values()):
        raise CannotRetry("No usable competitor prices, so no prices were changed")

    for product_id, r in sorted(rows.items()):
        price, competitor = Decimal(r["price"]), found.get(product_id)
        new, reason = (price, "No competitor price found, kept") if competitor is None else decide_price(
            price, Decimal(r["opening_price"]), Decimal(r["unit_cost"]), competitor,
            model_price(product_id, Decimal(r["list_price"]), Decimal(r["unit_cost"])))
        status["items"].append({
            "product_id": product_id, "old_price": float(price), "new_price": float(new),
            "competitor_price": None if competitor is None else float(competitor), "reason": reason,
        })
    status["changed"] = sum(i["new_price"] != i["old_price"] for i in status["items"])
    status["writing"] = True
    save(status)  # saved before writing, so a retry can tell whether this write finished
    write_prices(sync_id, status["items"], rows, datetime.now(timezone.utc))


def lambda_handler(event, context):
    """Sets new prices for one store from the competitor prices the app collected.

    The app sends one message per Sync prices click to the SQS queue pricepulse-price-sync-q, and SQS starts this
    function with that message (batch size 1). Returning normally deletes the message. Raising an error makes SQS try
    again after the visibility timeout, and after MAX_TRIES tries the message moves to pricepulse-price-sync-dlq.
    """
    record = event["Records"][0]
    tries = int(record["attributes"]["ApproximateReceiveCount"])
    try:
        message = json.loads(record["body"])
        store_id, sync_id, started_at, prices = message["store_id"], message["sync_id"], message["started_at"], message["prices"]
        if not re.fullmatch(r"[A-Z0-9]+-\d{14}", sync_id) or not sync_id.startswith(store_id + "-") or not isinstance(prices, dict):
            raise ValueError(f"Bad sync_id: {sync_id}")
    except (ValueError, KeyError, TypeError) as e:
        print(f"Dropped a message that is not a price sync: {e}")  # no status file to save it in, and a retry cannot fix it
        return {"skipped": "bad message"}

    latest = read_latest(store_id)
    if latest and latest["sync_id"] > sync_id:
        print(f"Skipped {sync_id}: a newer sync {latest['sync_id']} has started for {store_id}")
        return {"skipped": "newer sync"}
    if latest and latest["sync_id"] == sync_id and latest["status"] != "RUNNING":
        print(f"Skipped {sync_id}: already {latest['status']}")
        return {"skipped": "already finished"}

    status = {"store_id": store_id, "sync_id": sync_id, "status": "RUNNING", "started_at": started_at,
              "checked": 0, "total": 0, "changed": 0, "undone": False, "error": None, "items": []}
    try:
        sync_prices(status, prices, latest)
    except CannotRetry as e:
        fail(status, e)  # returning normally deletes the message, so SQS does not retry
        return {"failed": str(e)}
    except Exception as e:
        if tries >= MAX_TRIES:
            fail(status, e)  # the last try: SQS moves the message to the dead-letter queue
        else:
            print(f"Try {tries} of {MAX_TRIES} failed, SQS will retry: {e}")
        raise

    status["status"] = "DONE"
    status.pop("writing", None)
    save(status)
    found = sum(i["competitor_price"] is not None for i in status["items"])
    email(f"PricePulse: prices synced for {store_id}",
          [f"Store: {store_id}", f"Sync: {sync_id}", f"Products checked: {status['checked']}",
           f"Competitor prices found: {found}", f"Prices changed: {status['changed']}"])
    return {"changed": status["changed"], "found": found}
