import json
import os
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["BRONZE_BUCKET"]
PREFIX = os.environ.get("PREFIX", "pricepulse/streaming/pos_bills/")
REQUIRED = ["event_id", "event_ts", "store_id", "invoice_id", "total_amt", "lines"]


def lambda_handler(event, context):
    """Triggered by SQS with up to 10 bills. Saves each bill to S3 as one JSON file."""
    failures = []
    for record in event["Records"]:
        try:
            bill = json.loads(record["body"])
            missing = [k for k in REQUIRED if k not in bill]
            if missing:
                raise ValueError(f"missing fields: {missing}")

            ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            # File named after event_id: if SQS delivers the same bill twice,
            # the second write just replaces the first (idempotent).
            key = f"{PREFIX}ingest_date={ingest_date}/{bill['event_id']}.json"
            s3.put_object(
                Bucket=BUCKET,
                Key=key,
                Body=json.dumps(bill).encode("utf-8"),
                ContentType="application/json",
            )
            print(f"saved {key}")
        except Exception as exc:
            # Report only THIS message as failed; the rest of the batch counts as done.
            print(f"FAILED messageId={record['messageId']}: {exc}")
            failures.append({"itemIdentifier": record["messageId"]})

    return {"batchItemFailures": failures}