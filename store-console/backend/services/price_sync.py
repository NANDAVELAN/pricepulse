"""The Sync prices button: crawls competitor prices, sends them to the price sync queue, and undoes the last sync."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Optional

import boto3
from fastapi import HTTPException

from ..config import settings
from ..models import PriceSyncStatus
from . import price_crawler
from .aws_service import AwsStoreService
from .billing import IST

# The crawl stops after 9 minutes. Then SQS tries the Lambda up to 3 times: each try takes at most 1 minute,
# and a failed message comes back after the 6 minute visibility timeout, so the last try ends by minute 9 + 13 = 22.
STUCK_AFTER = timedelta(minutes=25)


def _s3():
    return boto3.client("s3", region_name=settings.aws_region)


def _save(status: PriceSyncStatus) -> None:
    _s3().put_object(
        Bucket=settings.s3_bucket,
        Key=f"pricepulse/price_sync/latest/{status.store_id}.json",
        Body=status.model_dump_json().encode(),
        ContentType="application/json",
    )


def get_status(aws: AwsStoreService, store_id: str) -> Optional[PriceSyncStatus]:
    aws._get_store(store_id)
    s3 = _s3()
    try:
        body = s3.get_object(Bucket=settings.s3_bucket, Key=f"pricepulse/price_sync/latest/{store_id}.json")["Body"].read()
    except s3.exceptions.NoSuchKey:
        return None
    status = PriceSyncStatus(**json.loads(body))
    if status.status == "RUNNING":
        if datetime.now(timezone.utc) - status.started_at > STUCK_AFTER:
            status.status, status.error = "FAILED", "The sync stopped without finishing. Please try again."
    else:
        aws.db.cache.invalidate_prefix(f"inventory:{store_id}:")  # so the next read shows the new prices
    return status


def start(aws: AwsStoreService, store_id: str) -> PriceSyncStatus:
    # shortcut: two clicks in the same second could both start, use an SQS FIFO queue if several people sync one store
    current = get_status(aws, store_id)
    if not settings.price_sync_queue_url:
        raise HTTPException(status_code=503, detail="Price sync is not set up: PRICE_SYNC_QUEUE_URL is empty.")
    if current and current.status == "RUNNING":
        raise HTTPException(status_code=409, detail="A price sync is already running for this store.")
    now = datetime.now(timezone.utc)
    status = PriceSyncStatus(store_id=store_id, sync_id=f"{store_id}-{now:%Y%m%d%H%M%S}", status="RUNNING", started_at=now)
    _save(status)
    return status


def run(status: PriceSyncStatus) -> None:
    """Runs after the response is sent. If the app is closed meanwhile, no prices change and STUCK_AFTER ends the sync."""
    try:
        links = price_crawler.read_links()
        status.total = len(links)

        def on_progress(n: int) -> None:
            status.checked = n
            if n % 5 == 0:
                _save(status)

        prices = price_crawler.crawl(links, on_progress)
        if not prices:
            raise RuntimeError("No competitor prices could be read, so no prices were changed")
        # The queue keeps the message until the price sync Lambda has finished it, and retries it if the Lambda fails
        boto3.client("sqs", region_name=settings.aws_region).send_message(
            QueueUrl=settings.price_sync_queue_url,
            MessageBody=json.dumps({
                "store_id": status.store_id, "sync_id": status.sync_id, "started_at": status.started_at.isoformat(),
                "prices": {product_id: str(price) for product_id, price in prices.items()},
            }),
        )
    except Exception as e:
        status.status, status.error = "FAILED", str(e)
        _save(status)
        raise


def undo(aws: AwsStoreService, store_id: str) -> PriceSyncStatus:
    status = get_status(aws, store_id)
    if not status or status.status != "DONE" or not status.changed or status.undone:
        raise HTTPException(status_code=409, detail="There is no price sync to undo for this store.")
    today = datetime.now(IST)  # the shop's date, like in every other fact table
    # Adds the reverse change instead of deleting, so the price history stays complete. Running it twice changes nothing.
    aws.db.execute_sql(
        f"""
        INSERT INTO {aws.schema}.gold_fact_price_changes
            (price_change_id, date_sk, product_sk, store_sk, reason, old_price, new_price, price_delta, effective_timestamp, effective_date)
        SELECT REPLACE(price_change_id, 'SYNC-', 'UNDO-'), CAST(:date_sk AS INT), product_sk, store_sk,
               'Sync undone', new_price, old_price, -price_delta, GETDATE(), CAST(:day AS DATE)
        FROM {aws.schema}.gold_fact_price_changes
        WHERE price_change_id LIKE 'SYNC-' || :sync_id || '-%'
          AND NOT EXISTS (
              SELECT 1 FROM {aws.schema}.gold_fact_price_changes WHERE price_change_id LIKE 'UNDO-' || :sync_id || '-%'
          )
        """,
        {"sync_id": status.sync_id, "day": f"{today:%Y-%m-%d}", "date_sk": f"{today:%Y%m%d}"},
    )
    status.undone = True
    _save(status)
    aws.db.cache.invalidate_prefix(f"inventory:{store_id}:")
    return status
