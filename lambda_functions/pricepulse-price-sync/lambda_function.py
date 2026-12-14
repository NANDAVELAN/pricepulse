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

BUCKET = os.environ["BRONZE_BUCKET"]
WORKGROUP = os.environ["REDSHIFT_WORKGROUP"]
DATABASE = os.environ["REDSHIFT_DATABASE"]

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


def save(sync_id, status):
    body = json.dumps(status).encode()
    s3.put_object(Bucket=BUCKET, Key=f"pricepulse/price_sync/latest/{status['store_id']}.json", Body=body, ContentType="application/json")
    if status["status"] != "RUNNING":
        s3.put_object(Bucket=BUCKET, Key=f"pricepulse/price_sync/runs/{sync_id}.json", Body=body, ContentType="application/json")


def write_prices(sync_id, items, rows, now):
    """Both tables change together or not at all."""
    ts, day, date_sk = now.strftime("%Y-%m-%d %H:%M:%S.%f"), now.strftime("%Y-%m-%d"), now.strftime("%Y%m%d")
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
        wait_for(redshift.batch_execute_statement(WorkgroupName=WORKGROUP, Database=DATABASE, Sqls=sqls)["Id"])
    return len(changed)


def lambda_handler(event, context):
    """Sets new prices for one store from the competitor prices the app collected. Started by the Sync prices button."""
    store_id, sync_id = event["store_id"], event["sync_id"]
    if not re.fullmatch(r"[A-Z0-9]+-\d{14}", sync_id) or not sync_id.startswith(store_id + "-"):
        raise ValueError(f"Bad sync_id: {sync_id}")
    status = {"store_id": store_id, "sync_id": sync_id, "status": "RUNNING", "started_at": event["started_at"],
              "checked": 0, "total": 0, "changed": 0, "undone": False, "error": None, "items": []}
    try:
        midnight = datetime.now(IST).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
        rows = {r["product_id"]: r for r in query(PRICES_SQL, store_id=store_id, day_start=midnight.strftime("%Y-%m-%d %H:%M:%S"))}
        status["checked"] = status["total"] = len(rows)
        found = {p: Decimal(v) for p, v in event["prices"].items() if p in rows}
        if not found or not all(v.is_finite() and v > 0 for v in found.values()):
            raise RuntimeError("No usable competitor prices, so no prices were changed")

        for product_id, r in sorted(rows.items()):
            price, competitor = Decimal(r["price"]), found.get(product_id)
            new, reason = (price, "No competitor price found, kept") if competitor is None else decide_price(
                price, Decimal(r["opening_price"]), Decimal(r["unit_cost"]), competitor,
                model_price(product_id, Decimal(r["list_price"]), Decimal(r["unit_cost"])))
            status["items"].append({
                "product_id": product_id, "old_price": float(price), "new_price": float(new),
                "competitor_price": None if competitor is None else float(competitor), "reason": reason,
            })
        status["changed"] = write_prices(sync_id, status["items"], rows, datetime.now(timezone.utc))
        status["status"] = "DONE"
    except Exception as e:
        status.update(status="FAILED", error=str(e), items=[])
        save(sync_id, status)
        raise
    save(sync_id, status)
    return {"changed": status["changed"], "found": len(found)}
