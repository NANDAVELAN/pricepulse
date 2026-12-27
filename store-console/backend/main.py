import logging
from typing import Optional

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .auth import require_login
from .config import settings
from .models import (
    BillCheckoutRequest,
    BillCheckoutResponse,
    ChatRequest,
    ChatResponse,
    InventoryResponse,
    OverviewResponse,
    PriceSyncStatus,
    SalesPeriod,
    SalesResponse,
    StoresResponse,
)
from .services import price_sync
from .services.aws_service import AwsStoreService
from .services.chat_service import answer_mock_chat
from .services.llm_chat_service import answer_llm_chat
from .services.mock_service import MockStoreService
from .services.redshift_client import QueryError

app = FastAPI(
    title="PricePulse Store Console API",
    version="2.0.0",
    description="Retail store console & POS billing backend supporting mock and AWS Redshift modes.",
    dependencies=[Depends(require_login)],
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

logger = logging.getLogger(__name__)


@app.exception_handler(QueryError)
def query_failed(request: Request, exc: Exception):
    logger.error("Redshift query failed for %s", request.url.path, exc_info=exc)
    return JSONResponse(
        status_code=503,
        content={"detail": "The database could not run this query. Try again. If it keeps failing, look in the app's log."},
    )


@app.exception_handler(TimeoutError)
def query_too_slow(request: Request, exc: Exception):
    logger.error("Redshift query timed out for %s", request.url.path, exc_info=exc)
    return JSONResponse(status_code=504, content={"detail": "The database took too long to answer. Please try again in a minute."})


@app.exception_handler(BotoCoreError)
@app.exception_handler(ClientError)
def aws_unavailable(request: Request, exc: Exception):
    logger.error("AWS call failed for %s", request.url.path, exc_info=exc)
    return JSONResponse(
        status_code=503,
        content={"detail": "Can't reach AWS. Your login may have expired: run 'aws login', then try again."},
    )


mock_service = MockStoreService()
aws_service: Optional[AwsStoreService] = None


def _get_aws_service() -> AwsStoreService:
    global aws_service
    if aws_service is None:
        aws_service = AwsStoreService()
    return aws_service


def _require_aws_mode() -> None:
    if settings.data_mode != "aws":
        raise HTTPException(status_code=400, detail="Price sync needs AWS mode (DATA_MODE=aws).")


@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "data_mode": settings.data_mode,
        "region": settings.aws_region,
        "redshift_workgroup": settings.redshift_workgroup,
        "redshift_database": settings.redshift_database,
        "redshift_schema": settings.redshift_schema,
        "cognito_client_id": settings.cognito_client_id,
    }


@app.get("/api/stores", response_model=StoresResponse)
def list_stores():
    if settings.data_mode == "aws":
        return StoresResponse(mode="aws", stores=_get_aws_service().list_stores())
    return StoresResponse(mode="mock", stores=mock_service.list_stores())


@app.get("/api/stores/{store_id}/overview", response_model=OverviewResponse)
def get_store_overview(store_id: str):
    if settings.data_mode == "aws":
        return _get_aws_service().get_overview(store_id)
    return mock_service.get_overview(store_id)


@app.get("/api/stores/{store_id}/inventory", response_model=InventoryResponse)
def get_store_inventory(
    store_id: str,
    q: Optional[str] = Query(default=None),
    category: Optional[str] = Query(default=None),
    status: Optional[str] = Query(default=None),
):
    if settings.data_mode == "aws":
        return _get_aws_service().get_inventory(store_id, q=q, category=category, status=status)
    return mock_service.get_inventory(store_id, q=q, category=category, status=status)


@app.get("/api/stores/{store_id}/sales", response_model=SalesResponse)
def get_store_sales(
    store_id: str,
    period: SalesPeriod = Query(default="month"),
):
    if settings.data_mode == "aws":
        return _get_aws_service().get_sales(store_id, period=period)
    return mock_service.get_sales(store_id, period=period)


@app.post("/api/stores/{store_id}/bills", response_model=BillCheckoutResponse)
def create_bill(store_id: str, payload: BillCheckoutRequest):
    if settings.data_mode == "aws":
        return _get_aws_service().create_bill(store_id, payload)
    return mock_service.create_bill(store_id, payload)


@app.get("/api/stores/{store_id}/price-sync", response_model=Optional[PriceSyncStatus])
def get_price_sync(store_id: str):
    return price_sync.get_status(_get_aws_service(), store_id) if settings.data_mode == "aws" else None


@app.post("/api/stores/{store_id}/price-sync", response_model=PriceSyncStatus, status_code=202)
def start_price_sync(store_id: str, background: BackgroundTasks):
    _require_aws_mode()
    status = price_sync.start(_get_aws_service(), store_id)
    background.add_task(price_sync.run, status)
    return status


@app.post("/api/stores/{store_id}/price-sync/undo", response_model=PriceSyncStatus)
def undo_price_sync(store_id: str):
    _require_aws_mode()
    return price_sync.undo(_get_aws_service(), store_id)


@app.post("/api/chat", response_model=ChatResponse)
def chat(payload: ChatRequest):
    if settings.data_mode == "aws":
        return answer_llm_chat(_get_aws_service(), payload.store_id, payload.question, payload.history)
    return answer_mock_chat(mock_service, payload.store_id, payload.question)
