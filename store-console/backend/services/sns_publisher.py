from __future__ import annotations

import logging

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import HTTPException

from ..config import settings
from ..models import PosBillCompletedEvent

logger = logging.getLogger(__name__)


def publish_bill_event(event: PosBillCompletedEvent, low_stock_count: int) -> None:
    """Publish one completed bill. Attributes let SNS subscriptions filter without reading the body."""
    try:
        boto3.client("sns", region_name=settings.aws_region).publish(
            TopicArn=settings.sns_topic_arn,
            Message=event.model_dump_json(),
            MessageAttributes={
                "event_type": {"DataType": "String", "StringValue": event.event_type},
                "store_id": {"DataType": "String", "StringValue": event.store_id},
                "low_stock_count": {"DataType": "Number", "StringValue": str(low_stock_count)},
            },
        )
    except (BotoCoreError, ClientError) as exc:
        logger.exception("SNS publish failed for invoice %s", event.invoice_id)
        raise HTTPException(
            status_code=502,
            detail="The bill could not be sent to AWS, so it was not completed. Please try again.",
        ) from exc
