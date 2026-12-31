from __future__ import annotations

import logging
import threading
import time
from typing import Any, Optional

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from ..config import settings


logger = logging.getLogger(__name__)


class QueryError(RuntimeError):
    """Redshift was reached, but could not run the query."""


class TTLCache:
    """Thread-safe in-memory TTL cache for Redshift query results."""

    def __init__(self, ttl_seconds: int = 60) -> None:
        self._ttl = max(1, ttl_seconds)
        self._lock = threading.Lock()
        self._store: dict[str, tuple[float, Any]] = {}

    def get(self, key: str) -> Optional[Any]:
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if not entry:
                return None
            expires_at, value = entry
            if now >= expires_at:
                del self._store[key]
                return None
            return value

    def set(self, key: str, value: Any) -> Any:
        expires_at = time.monotonic() + self._ttl
        with self._lock:
            self._store[key] = (expires_at, value)
        return value

    def invalidate_prefix(self, prefix: str) -> None:
        with self._lock:
            for k in [k for k in self._store if k.startswith(prefix)]:
                del self._store[k]


class RedshiftDataClient:
    """Executes parameterized SQL against Redshift Serverless via boto3 redshift-data."""

    def __init__(self, **credentials: str) -> None:
        self._client = boto3.client("redshift-data", region_name=settings.aws_region, **credentials)
        self.cache = TTLCache(ttl_seconds=settings.cache_ttl_seconds)

    @staticmethod
    def _decode_cell(cell: dict[str, Any]) -> Any:
        if cell.get("isNull"):
            return None
        if "stringValue" in cell:
            return cell["stringValue"]
        if "longValue" in cell:
            return cell["longValue"]
        if "doubleValue" in cell:
            return cell["doubleValue"]
        if "booleanValue" in cell:
            return cell["booleanValue"]
        if "blobValue" in cell:
            return cell["blobValue"]
        return next(iter(cell.values()))

    def _cancel(self, stmt_id: str) -> None:
        """Otherwise the query keeps running, and costing, after we stop waiting for it."""
        try:
            self._client.cancel_statement(Id=stmt_id)
        except (BotoCoreError, ClientError) as e:
            logger.warning("Could not cancel Redshift statement %s: %s", stmt_id, e)

    def execute_sql(
        self,
        sql: str,
        params: Optional[dict[str, Any]] = None,
        poll_interval: float = 0.25,
        timeout_seconds: float = 60.0,
        max_rows: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        kwargs: dict[str, Any] = {
            "WorkgroupName": settings.redshift_workgroup,
            "Database": settings.redshift_database,
            "Sql": sql,
        }
        if params:
            kwargs["Parameters"] = [
                {"name": k, "value": str(v)} for k, v in params.items()
            ]

        last_err: Optional[Exception] = None
        for attempt in range(3):
            resp = self._client.execute_statement(**kwargs)
            stmt_id = resp["Id"]
            deadline = time.monotonic() + timeout_seconds

            failed_msg: Optional[str] = None
            while True:
                desc = self._client.describe_statement(Id=stmt_id)
                status = desc["Status"]
                if status == "FINISHED":
                    break
                if status in ("FAILED", "ABORTED"):
                    failed_msg = desc.get("Error", "Unknown error")
                    break
                if time.monotonic() > deadline:
                    self._cancel(stmt_id)
                    raise TimeoutError(f"Redshift statement {stmt_id} timed out after {timeout_seconds}s")
                time.sleep(poll_interval)

            if failed_msg is None:
                break

            is_transient = (
                "Internal error encountered" in failed_msg
                or "resuming" in failed_msg.lower()
                or "try again" in failed_msg.lower()
            )
            last_err = QueryError(f"Redshift statement {status}: {failed_msg}")
            if not is_transient or attempt == 2:
                raise last_err
            time.sleep(1.5 * (attempt + 1))

        if not desc.get("HasResultSet"):
            return []

        rows: list[dict[str, Any]] = []
        next_token: Optional[str] = None
        col_names: Optional[list[str]] = None

        while True:
            page_kwargs: dict[str, Any] = {"Id": stmt_id}
            if next_token:
                page_kwargs["NextToken"] = next_token
            page = self._client.get_statement_result(**page_kwargs)
            if col_names is None:
                col_names = [col["name"] for col in page["ColumnMetadata"]]
            for record in page.get("Records", []):
                values = [self._decode_cell(cell) for cell in record]
                rows.append(dict(zip(col_names, values)))
            next_token = page.get("NextToken")
            if not next_token or (max_rows is not None and len(rows) >= max_rows):
                break

        return rows[:max_rows]
