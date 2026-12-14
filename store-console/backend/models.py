from datetime import datetime
from typing import Literal, Optional
from uuid import UUID
from pydantic import BaseModel, Field


StockStatus = Literal["OK", "Low", "Out"]
PaymentMode = Literal["Cash", "Card", "UPI"]
SalesPeriod = Literal["week", "month", "quarter", "year"]


class StoreInfo(BaseModel):
    store_id: str
    name: str
    city: str
    cashier: str


class StoresResponse(BaseModel):
    mode: str
    stores: list[StoreInfo]


class SourceMeta(BaseModel):
    mode: Literal["mock", "aws"]
    label: str
    refreshed_at: str
    warehouse: str
    llm_provider: str = "Mock"
    llm_connected: bool = False


class OverviewKPIs(BaseModel):
    today_sales: float
    last_tue_sales: float
    bills_count: int
    last_tue_bills: int
    avg_bill: float
    last_tue_avg_bill: float
    items_sold: int
    last_tue_items_sold: float
    low_stock_count: int
    out_of_stock_count: int


class HourlySalesPoint(BaseModel):
    hour: int
    label: str
    today: Optional[float] = None
    last_tue: float


class CategorySale(BaseModel):
    category: str
    revenue: float
    share_pct: float
    color: str


class TopSoldItem(BaseModel):
    product_id: str
    name: str
    sku: str
    category: str
    units_sold: int
    revenue: float


class LowStockAlert(BaseModel):
    product_id: str
    name: str
    sku: str
    supplier_name: str
    stock_qty: int
    reorder_level: int
    stock_status: StockStatus


class RecentBill(BaseModel):
    invoice_id: str
    billed_at_display: str
    item_count: int
    payment_mode: str
    total_amt: float


class TillState(BaseModel):
    next_invoice_id: str
    cashier_name: str


class OverviewResponse(BaseModel):
    store: StoreInfo
    kpis: OverviewKPIs
    hourly_sales: list[HourlySalesPoint]
    category_sales: list[CategorySale]
    top_sold: list[TopSoldItem]
    low_stock_alerts: list[LowStockAlert]
    till_state: TillState
    recent_bills: list[RecentBill]
    source_meta: SourceMeta


class InventoryKPIs(BaseModel):
    active_skus: int
    categories_count: int
    suppliers_count: int
    stock_value_at_cost: float
    total_units_on_hand: int
    low_stock_only_count: int
    low_or_out_count: int
    out_of_stock_count: int
    out_of_stock_names: list[str]


class InventoryItem(BaseModel):
    product_id: str
    name: str
    sku: str
    category: str
    supplier_name: str
    stock_qty: int
    reorder_level: int
    cost: float
    price: float
    competitor_price: float
    margin_pct: float
    competitor_gap_pct: float
    tax_rate_pct: float
    stock_status: StockStatus


class InventoryResponse(BaseModel):
    store: StoreInfo
    kpis: InventoryKPIs
    categories: list[str]
    items: list[InventoryItem]
    source_meta: SourceMeta


class SalesKPIs(BaseModel):
    revenue: float
    prev_revenue: float
    bills_count: int
    prev_bills_count: int
    avg_bill: float
    prev_avg_bill: float
    units_sold: int
    products_sold_count: int
    best_period_kind: str
    best_label: str
    best_value: float


class SalesBar(BaseModel):
    label: str
    value: float


class ProductSoldRow(BaseModel):
    rank: int
    product_id: str
    name: str
    sku: str
    category: str
    units: int
    revenue: float
    share_pct: float


class SalesResponse(BaseModel):
    store: StoreInfo
    period: SalesPeriod
    period_name: str
    period_label: str
    prev_label: str
    chart_title: str
    kpis: SalesKPIs
    bars: list[SalesBar]
    products_sold: list[ProductSoldRow]
    category_revenue: list[CategorySale]
    source_meta: SourceMeta


class BillLineRequest(BaseModel):
    product_id: str
    qty: int = Field(ge=1)


class BillCheckoutRequest(BaseModel):
    event_id: Optional[UUID] = None
    payment_mode: PaymentMode = "UPI"
    discount_pct: float = Field(default=0.0, ge=0.0, le=50.0)
    lines: list[BillLineRequest] = Field(min_length=1)


class InventoryEffect(BaseModel):
    qty_deducted: int
    prev_stock_qty: int
    new_stock_qty: int
    reorder_level: int
    stock_status: StockStatus


class BillLineEvent(BaseModel):
    line_item_seq: int
    product_id: str
    sku: str
    product_name: str
    category: str
    supplier_name: str
    qty: int
    unit_price: float
    unit_cost: float
    line_subtotal_amt: float
    line_discount_amt: float
    line_taxable_amt: float
    gst_rate_pct: float
    line_gst_amt: float
    line_round_off_amt: float
    line_net_amt: float
    inventory_effect: InventoryEffect


class PosBillCompletedEvent(BaseModel):
    event_type: Literal["POS_BILL_COMPLETED"] = "POS_BILL_COMPLETED"
    event_id: str
    event_ts: str
    billed_at_local: str
    store_id: str
    store_name: str
    city: str
    invoice_id: str
    cashier_name: str
    payment_mode: PaymentMode
    payment_status: Literal["PAID"] = "PAID"
    line_count: int
    item_count: int
    subtotal_amt: float
    discount_pct: float
    discount_amt: float
    taxable_amt: float
    gst_amt: float
    round_off_amt: float
    total_amt: float
    lines: list[BillLineEvent]


class BillCheckoutResponse(BaseModel):
    event: PosBillCompletedEvent
    low_stock_count: int
    next_invoice_id: str


class PriceSyncItem(BaseModel):
    product_id: str
    old_price: float
    new_price: float
    competitor_price: Optional[float] = None
    reason: str


class PriceSyncStatus(BaseModel):
    """The status file in S3, written by the app during the crawl and by the price sync Lambda at the end."""

    store_id: str
    sync_id: str
    status: Literal["RUNNING", "DONE", "FAILED"]
    started_at: datetime
    checked: int = 0
    total: int = 0
    changed: int = 0
    undone: bool = False
    error: Optional[str] = None
    items: list[PriceSyncItem] = Field(default_factory=list)


class ChatMessageInput(BaseModel):
    role: Literal["user", "assistant"]
    content: str


class ChatRequest(BaseModel):
    store_id: str
    question: str = Field(min_length=1, max_length=2000)
    history: list[ChatMessageInput] = Field(default_factory=list)


class ChatResponse(BaseModel):
    answer: str
    context_sources: str
    mode: Literal["mock", "aws"]
