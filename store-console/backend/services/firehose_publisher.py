from __future__ import annotations

import logging

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import HTTPException

from ..config import settings
from ..models import PosBillCompletedEvent

logger = logging.getLogger(__name__)


def publish_bill_event(event: PosBillCompletedEvent) -> None:
    """Send one completed bill to Firehose.

    Firehose joins many records into one S3 file, so each bill ends with a newline:
    the file becomes JSON Lines (one bill per line), which Glue reads row by row.
    """
    data = (event.model_dump_json() + "\n").encode("utf-8")
    try:
        boto3.client("firehose", region_name=settings.aws_region).put_record(
            DeliveryStreamName=settings.firehose_stream_name,
            Record={"Data": data},
        )
    except (BotoCoreError, ClientError) as exc:
        logger.exception("Firehose put_record failed for invoice %s", event.invoice_id)
        raise HTTPException(
            status_code=502,
            detail="The bill could not be sent to AWS, so it was not completed. Please try again.",
        ) from exc