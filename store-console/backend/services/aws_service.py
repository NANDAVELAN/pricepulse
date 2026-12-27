from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from typing import Any, Optional
import uuid

from fastapi import HTTPException

from ..config import settings
from ..models import (
    BillCheckoutRequest,
    BillCheckoutResponse,
    CategorySale,
    HourlySalesPoint,
    InventoryItem,
    InventoryKPIs,
    InventoryResponse,
    LowStockAlert,
    OverviewKPIs,
    OverviewResponse,
    ProductSoldRow,
    RecentBill,
    SalesBar,
    SalesKPIs,
    SalesPeriod,
    SalesResponse,
    SourceMeta,
    StoreInfo,
    TillState,
    TopSoldItem,
)
from .billing import _stock_status, build_bill_event
from .redshift_client import RedshiftDataClient
from .firehose_publisher import publish_bill_event

AWS_CATEGORY_COLORS = {
    "Produce": "#2e9e5b",
    "Staples": "#d9a400",
    "Pantry": "#d9a400",
    "Dairy": "#3b7dd8",
    "Bakery": "#e0603e",
    "Beverages": "#8a5a3c",
    "Snacks": "#c2417a",
    "Household": "#64748b",
    "Personal Care": "#20a39e",
    "Personal care": "#20a39e",
    "Grocery": "#5b8c5a",
    "Frozen": "#4f86c6",
}

CASHIERS = ["Priya", "Arun", "Kavya", "Rahul", "Meera", "Karthik", "Divya", "Vikram"]


def _num(val: Any, default: float = 0.0) -> float:
    return float(val) if val is not None else default


def _int(val: Any, default: int = 0) -> int:
    return int(val) if val is not None else default


def _format_hour(hour: int) -> str:
    h12 = hour - 12 if hour > 12 else (12 if hour == 0 else hour)
    suffix = " PM" if hour >= 12 else " AM"
    return f"{h12}{suffix}"


def _format_payment_label(method: Optional[str]) -> str:
    if not method:
        return "UPI"
    m = method.upper()
    if m == "CASH":
        return "Cash"
    if m == "CARD":
        return "Card"
    if m == "UPI":
        return "UPI"
    return m.replace("_", " ").title()


class AwsStoreService:
    """Serves Store Console read endpoints from Redshift pricepulse_dw.gold with TTL caching."""

    def __init__(self) -> None:
        self.db = RedshiftDataClient()
        self.schema = sc = settings.redshift_schema
        # Bills from this console stay in their own tables, because the batch job deletes rows it does not know from the others
        self.orders = f"""(
                SELECT order_id, store_sk, order_date, order_timestamp, order_status, total_amount
                FROM {sc}.gold_fact_orders
                UNION ALL
                SELECT invoice_id, store_sk, bill_date, event_ts, 'COMPLETED', total_amt
                FROM {sc}.gold_fact_pos_bills
            )"""
        self.sales = f"""(
                SELECT order_id, store_sk, product_sk, quantity, line_amount
                FROM {sc}.gold_fact_sales
                UNION ALL
                SELECT invoice_id, store_sk, product_sk, qty, line_taxable_amt  -- line_amount has no GST either
                FROM {sc}.gold_fact_pos_bill_lines
            )"""
        self.payments = f"""(
                SELECT order_id, store_sk, payment_method, payment_timestamp
                FROM {sc}.gold_fact_payments
                UNION ALL
                SELECT invoice_id, store_sk, payment_mode, event_ts
                FROM {sc}.gold_fact_pos_bills
            )"""
        # The newest stock count, less what was billed after it
        self.latest_inv = f"""latest_inv AS (
                SELECT
                    i.product_sk,
                    GREATEST(0, i.stock_qty - COALESCE(SUM(b.qty), 0)) AS stock_qty,
                    i.reorder_point
                FROM (
                    SELECT
                        product_sk,
                        snapshot_timestamp,
                        COALESCE(stock_quantity, on_hand_qty, 0) AS stock_qty,
                        COALESCE(reorder_point, 10) AS reorder_point,
                        ROW_NUMBER() OVER (
                            PARTITION BY product_sk
                            ORDER BY snapshot_date DESC, snapshot_timestamp DESC
                        ) AS rn
                    FROM {sc}.gold_fact_inventory
                    WHERE store_sk = :store_sk
                ) i
                LEFT JOIN (
                    SELECT l.product_sk, l.qty, pb.event_ts
                    FROM {sc}.gold_fact_pos_bill_lines l
                    JOIN {sc}.gold_fact_pos_bills pb ON pb.event_id = l.event_id
                    WHERE pb.store_sk = :store_sk
                ) b ON b.product_sk = i.product_sk AND b.event_ts > i.snapshot_timestamp
                WHERE i.rn = 1
                GROUP BY i.product_sk, i.stock_qty, i.reorder_point
            )"""
        has_hf = bool(settings.effective_hf_api_key)
        has_or = bool(settings.openrouter_api_key.strip())
        has_bedrock = bool(settings.bedrock_model_id.strip())
        self.llm_connected = has_bedrock or has_hf or has_or
        if has_bedrock:
            self.llm_provider = "Amazon Bedrock"
        elif has_hf:
            self.llm_provider = "HuggingFace"
        elif has_or:
            self.llm_provider = "OpenRouter (fallback)"
        else:
            self.llm_provider = "Bedrock / HuggingFace / OpenRouter"

    def _source_meta(self, refreshed_at: str = "Live") -> SourceMeta:
        return SourceMeta(
            mode="aws",
            label="Live Redshift",
            refreshed_at=refreshed_at,
            warehouse=f"{settings.redshift_database}.{self.schema}",
            llm_provider=self.llm_provider,
            llm_connected=self.llm_connected,
        )

    def _load_stores_map(self) -> dict[str, tuple[int, StoreInfo]]:
        cached = self.db.cache.get("stores_map")
        if cached is not None:
            return cached

        sql = f"""
            SELECT store_sk, store_id, store_name, city
            FROM {self.schema}.gold_dim_stores
            WHERE is_active = true
            ORDER BY store_id
        """
        rows = self.db.execute_sql(sql)
        stores_map: dict[str, tuple[int, StoreInfo]] = {}
        for idx, r in enumerate(rows):
            sid = str(r["store_id"])
            raw_name = str(r["store_name"] or sid)
            clean_name = raw_name.replace("PricePulse ", "").strip()
            stores_map[sid] = (
                int(r["store_sk"]),
                StoreInfo(
                    store_id=sid,
                    name=clean_name,
                    city=str(r["city"] or ""),
                    cashier=CASHIERS[idx % len(CASHIERS)],
                ),
            )
        return self.db.cache.set("stores_map", stores_map)

    def list_stores(self) -> list[StoreInfo]:
        return [info for _, info in self._load_stores_map().values()]

    def _get_store(self, store_id: str) -> tuple[int, StoreInfo]:
        stores_map = self._load_stores_map()
        if store_id not in stores_map:
            raise HTTPException(status_code=404, detail=f"Unknown or inactive store_id: {store_id}")
        return stores_map[store_id]

    def get_overview(self, store_id: str) -> OverviewResponse:
        cache_key = f"overview:{store_id}"
        cached = self.db.cache.get(cache_key)
        if cached is not None:
            return cached

        store_sk, store_info = self._get_store(store_id)
        sc = self.schema
        params = {"store_sk": store_sk}

        sql_kpis = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            ),
            ord_agg AS (
                SELECT
                    CASE WHEN o.order_date = mx.max_dt THEN 'cur' ELSE 'prev' END AS bucket,
                    COUNT(DISTINCT o.order_id) AS bills_cnt,
                    COALESCE(SUM(o.total_amount), 0) AS rev
                FROM {self.orders} o
                CROSS JOIN mx
                WHERE o.store_sk = :store_sk
                  AND o.order_status = 'COMPLETED'
                  AND o.order_date IN (mx.max_dt, DATEADD(day, -7, mx.max_dt))
                GROUP BY 1
            ),
            unit_agg AS (
                SELECT
                    CASE WHEN o.order_date = mx.max_dt THEN 'cur' ELSE 'prev' END AS bucket,
                    COALESCE(SUM(s.quantity), 0) AS units_cnt
                FROM {self.sales} s
                JOIN {self.orders} o ON o.order_id = s.order_id
                CROSS JOIN mx
                WHERE o.store_sk = :store_sk
                  AND o.order_status = 'COMPLETED'
                  AND o.order_date IN (mx.max_dt, DATEADD(day, -7, mx.max_dt))
                GROUP BY 1
            ),
            seq_info AS (
                SELECT COUNT(*) AS total_orders
                FROM {sc}.gold_fact_orders
                WHERE store_sk = :store_sk
            )
            SELECT
                (SELECT CAST(max_dt AS VARCHAR) FROM mx) AS max_dt,
                COALESCE((SELECT rev FROM ord_agg WHERE bucket = 'cur'), 0) AS cur_rev,
                COALESCE((SELECT rev FROM ord_agg WHERE bucket = 'prev'), 0) AS prev_rev,
                COALESCE((SELECT bills_cnt FROM ord_agg WHERE bucket = 'cur'), 0) AS cur_bills,
                COALESCE((SELECT bills_cnt FROM ord_agg WHERE bucket = 'prev'), 0) AS prev_bills,
                COALESCE((SELECT units_cnt FROM unit_agg WHERE bucket = 'cur'), 0) AS cur_units,
                COALESCE((SELECT units_cnt FROM unit_agg WHERE bucket = 'prev'), 0) AS prev_units,
                (SELECT total_orders FROM seq_info) AS total_orders
        """

        sql_hourly = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            )
            SELECT
                LEAST(22, GREATEST(8, CAST(EXTRACT(HOUR FROM DATEADD(minute, 330, o.order_timestamp)) AS INT))) AS hr_bucket,
                CASE WHEN o.order_date = mx.max_dt THEN 'cur' ELSE 'prev' END AS bucket,
                COALESCE(SUM(o.total_amount), 0) AS rev
            FROM {self.orders} o
            CROSS JOIN mx
            WHERE o.store_sk = :store_sk
              AND o.order_status = 'COMPLETED'
              AND o.order_date IN (mx.max_dt, DATEADD(day, -7, mx.max_dt))
            GROUP BY 1, 2
        """

        sql_cats = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            )
            SELECT
                COALESCE(p.category, 'Other') AS category,
                COALESCE(SUM(s.line_amount), 0) AS rev
            FROM {self.sales} s
            JOIN {self.orders} o ON o.order_id = s.order_id
            JOIN {sc}.gold_dim_products p ON p.product_sk = s.product_sk
            CROSS JOIN mx
            WHERE o.store_sk = :store_sk
              AND o.order_status = 'COMPLETED'
              AND o.order_date = mx.max_dt
            GROUP BY 1
            ORDER BY 2 DESC
        """

        sql_top = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            )
            SELECT
                p.product_id,
                p.product_name,
                p.sku,
                COALESCE(p.category, 'Other') AS category,
                SUM(s.quantity) AS units_sold,
                SUM(s.line_amount) AS rev
            FROM {self.sales} s
            JOIN {self.orders} o ON o.order_id = s.order_id
            JOIN {sc}.gold_dim_products p ON p.product_sk = s.product_sk
            CROSS JOIN mx
            WHERE o.store_sk = :store_sk
              AND o.order_status = 'COMPLETED'
              AND o.order_date = mx.max_dt
            GROUP BY 1, 2, 3, 4
            ORDER BY units_sold DESC, rev DESC
            LIMIT 6
        """

        sql_low = f"""
            WITH {self.latest_inv}
            SELECT
                p.product_id,
                p.product_name,
                p.sku,
                COALESCE(sup.supplier_name, 'Primary Supplier') AS supplier_name,
                li.stock_qty,
                li.reorder_point
            FROM latest_inv li
            JOIN {sc}.gold_dim_products p ON p.product_sk = li.product_sk
            LEFT JOIN {sc}.gold_dim_suppliers sup ON sup.supplier_sk = p.supplier_sk
            WHERE p.is_active AND li.stock_qty <= li.reorder_point
            ORDER BY CAST(li.stock_qty AS DOUBLE PRECISION) / NULLIF(li.reorder_point, 0) ASC, li.stock_qty ASC
        """

        sql_recent = f"""
            WITH ord_lines AS (
                SELECT order_id, SUM(quantity) AS item_count
                FROM {self.sales} s
                WHERE store_sk = :store_sk
                GROUP BY 1
            ),
            pay_one AS (
                SELECT
                    order_id,
                    payment_method,
                    ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY payment_timestamp DESC) AS rn
                FROM {self.payments} p
                WHERE store_sk = :store_sk
            )
            SELECT
                o.order_id,
                CAST(DATEADD(minute, 330, o.order_timestamp) AS VARCHAR) AS local_ts,
                COALESCE(ol.item_count, 1) AS item_count,
                COALESCE(pm.payment_method, 'UPI') AS payment_method,
                o.total_amount
            FROM {self.orders} o
            LEFT JOIN ord_lines ol ON ol.order_id = o.order_id
            LEFT JOIN pay_one pm ON pm.order_id = o.order_id AND pm.rn = 1
            WHERE o.store_sk = :store_sk AND o.order_status = 'COMPLETED'
            ORDER BY o.order_date DESC, o.order_timestamp DESC
            LIMIT 6
        """

        with ThreadPoolExecutor(max_workers=6) as pool:
            f_kpis = pool.submit(self.db.execute_sql, sql_kpis, params)
            f_hr = pool.submit(self.db.execute_sql, sql_hourly, params)
            f_cat = pool.submit(self.db.execute_sql, sql_cats, params)
            f_top = pool.submit(self.db.execute_sql, sql_top, params)
            f_low = pool.submit(self.db.execute_sql, sql_low, params)
            f_rec = pool.submit(self.db.execute_sql, sql_recent, params)

            k_rows = f_kpis.result()
            hr_rows = f_hr.result()
            cat_rows = f_cat.result()
            top_rows = f_top.result()
            low_rows = f_low.result()
            rec_rows = f_rec.result()

        kr = k_rows[0] if k_rows else {}
        max_dt = str(kr.get("max_dt") or date.today().isoformat())
        cur_rev = _num(kr.get("cur_rev"))
        prev_rev = _num(kr.get("prev_rev"))
        cur_bills = _int(kr.get("cur_bills"))
        prev_bills = _int(kr.get("prev_bills"))
        cur_units = _int(kr.get("cur_units"))
        prev_units = _int(kr.get("prev_units"))
        total_orders = _int(kr.get("total_orders"))

        cur_hour_map: dict[int, float] = {}
        prev_hour_map: dict[int, float] = {}
        for r in hr_rows:
            hb = _int(r["hr_bucket"])
            if r["bucket"] == "cur":
                cur_hour_map[hb] = _num(r["rev"])
            else:
                prev_hour_map[hb] = _num(r["rev"])

        max_cur_hr = max(cur_hour_map.keys()) if cur_hour_map else 17
        hourly_points: list[HourlySalesPoint] = []
        for hr in range(8, 23):
            hourly_points.append(
                HourlySalesPoint(
                    hour=hr,
                    label=_format_hour(hr),
                    today=round(cur_hour_map.get(hr, 0.0), 2) if hr <= max_cur_hr else None,
                    last_tue=round(prev_hour_map.get(hr, 0.0), 2),
                )
            )

        cat_total = sum(_num(r["rev"]) for r in cat_rows) or 1.0
        category_sales = [
            CategorySale(
                category=str(r["category"]),
                revenue=round(_num(r["rev"]), 2),
                share_pct=round(_num(r["rev"]) / cat_total * 100.0, 1),
                color=AWS_CATEGORY_COLORS.get(str(r["category"]), "#64748b"),
            )
            for r in cat_rows
        ]

        top_sold = [
            TopSoldItem(
                product_id=str(r["product_id"]),
                name=str(r["product_name"]),
                sku=str(r["sku"]),
                category=str(r["category"]),
                units_sold=_int(r["units_sold"]),
                revenue=round(_num(r["rev"]), 2),
            )
            for r in top_rows
        ]

        alerts = [
            LowStockAlert(
                product_id=str(r["product_id"]),
                name=str(r["product_name"]),
                sku=str(r["sku"]),
                supplier_name=str(r["supplier_name"]),
                stock_qty=_int(r["stock_qty"]),
                reorder_level=_int(r["reorder_point"]),
                stock_status=_stock_status(_int(r["stock_qty"]), _int(r["reorder_point"])),
            )
            for r in low_rows
        ]
        out_count = sum(1 for a in alerts if a.stock_status == "Out")

        recent_bills: list[RecentBill] = []
        for r in rec_rows:
            ts_str = str(r["local_ts"] or "")
            disp = ts_str[:16]
            try:
                dt = datetime.fromisoformat(ts_str.split(".")[0])
                h12 = dt.strftime("%I").lstrip("0") or "12"
                disp = f"{dt.strftime('%d %b')}, {h12}:{dt.strftime('%M %p')}"
            except ValueError:
                pass
            recent_bills.append(
                RecentBill(
                    invoice_id=str(r["order_id"]),
                    billed_at_display=disp,
                    item_count=_int(r["item_count"]),
                    payment_mode=_format_payment_label(r["payment_method"]),
                    total_amt=round(_num(r["total_amount"]), 2),
                )
            )

        res = OverviewResponse(
            store=store_info,
            kpis=OverviewKPIs(
                today_sales=round(cur_rev, 2),
                last_tue_sales=round(prev_rev, 2),
                bills_count=cur_bills,
                last_tue_bills=prev_bills,
                avg_bill=round(cur_rev / cur_bills, 2) if cur_bills else 0.0,
                last_tue_avg_bill=round(prev_rev / prev_bills, 2) if prev_bills else 0.0,
                items_sold=cur_units,
                last_tue_items_sold=float(prev_units),
                low_stock_count=len(alerts),
                out_of_stock_count=out_count,
            ),
            hourly_sales=hourly_points,
            category_sales=category_sales,
            top_sold=top_sold,
            low_stock_alerts=alerts,
            till_state=TillState(
                next_invoice_id=f"INV-{store_id}-{total_orders + 1:06d}",
                cashier_name=store_info.cashier,
            ),
            recent_bills=recent_bills,
            source_meta=self._source_meta(refreshed_at=max_dt),
        )
        return self.db.cache.set(cache_key, res)

    def get_inventory(
        self,
        store_id: str,
        q: Optional[str] = None,
        category: Optional[str] = None,
        status: Optional[str] = None,
    ) -> InventoryResponse:
        base_key = f"inventory:{store_id}:base"
        base_data = self.db.cache.get(base_key)

        if base_data is None:
            store_sk, store_info = self._get_store(store_id)
            sc = self.schema
            sql = f"""
                WITH {self.latest_inv},
                latest_comp AS (
                    SELECT
                        c.product_sk,
                        c.competitor_price,
                        ROW_NUMBER() OVER (
                            PARTITION BY c.product_sk
                            ORDER BY c.observation_date DESC, c.observed_at DESC
                        ) AS rn
                    FROM {sc}.gold_fact_competitor c
                    WHERE c.store_sk = :store_sk
                ),
                synced_price AS (
                    SELECT
                        product_sk,
                        new_price,
                        ROW_NUMBER() OVER (PARTITION BY product_sk ORDER BY effective_timestamp DESC) AS rn
                    FROM {sc}.gold_fact_price_changes
                    WHERE store_sk = :store_sk
                      AND (price_change_id LIKE 'SYNC-%' OR price_change_id LIKE 'UNDO-%')
                )
                SELECT
                    p.product_id,
                    p.product_name,
                    p.sku,
                    COALESCE(p.category, 'Other') AS category,
                    COALESCE(sup.supplier_name, 'Primary Supplier') AS supplier_name,
                    li.stock_qty,
                    li.reorder_point,
                    p.unit_cost,
                    COALESCE(sp.new_price, p.list_price) AS list_price,
                    COALESCE(p.tax_rate, 0.05) AS tax_rate,
                    COALESCE(lc.competitor_price, p.list_price) AS competitor_price
                FROM latest_inv li
                JOIN {sc}.gold_dim_products p ON p.product_sk = li.product_sk
                LEFT JOIN {sc}.gold_dim_suppliers sup ON sup.supplier_sk = p.supplier_sk
                LEFT JOIN latest_comp lc ON lc.product_sk = li.product_sk AND lc.rn = 1
                LEFT JOIN synced_price sp ON sp.product_sk = li.product_sk AND sp.rn = 1
                WHERE p.is_active
                ORDER BY p.product_name
            """
            rows = self.db.execute_sql(sql, {"store_sk": store_sk})

            all_items: list[InventoryItem] = []
            stock_value = 0.0
            total_units = 0
            low_or_out = 0
            out_names: list[str] = []
            cats_set: set[str] = set()
            sups_set: set[str] = set()

            for r in rows:
                qty = _int(r["stock_qty"])
                re_lvl = _int(r["reorder_point"], 10)
                cost = _num(r["unit_cost"])
                price = _num(r["list_price"])
                comp = _num(r["competitor_price"], price)
                st_status = _stock_status(qty, re_lvl)
                cat = str(r["category"])
                sup = str(r["supplier_name"])

                cats_set.add(cat)
                sups_set.add(sup)
                stock_value += qty * cost
                total_units += qty
                if st_status != "OK":
                    low_or_out += 1
                if st_status == "Out":
                    out_names.append(str(r["product_name"]))

                margin_pct = ((price - cost) / price * 100.0) if price > 0 else 0.0
                gap_pct = ((price / comp - 1.0) * 100.0) if comp > 0 else 0.0
                all_items.append(
                    InventoryItem(
                        product_id=str(r["product_id"]),
                        name=str(r["product_name"]),
                        sku=str(r["sku"]),
                        category=cat,
                        supplier_name=sup,
                        stock_qty=qty,
                        reorder_level=re_lvl,
                        cost=round(cost, 2),
                        price=round(price, 2),
                        competitor_price=round(comp, 2),
                        margin_pct=round(margin_pct, 1),
                        competitor_gap_pct=round(gap_pct, 1),
                        tax_rate_pct=round(_num(r["tax_rate"]) * 100.0, 2),
                        stock_status=st_status,
                    )
                )

            base_data = (
                store_info,
                InventoryKPIs(
                    active_skus=len(all_items),
                    categories_count=len(cats_set),
                    suppliers_count=len(sups_set),
                    stock_value_at_cost=round(stock_value, 2),
                    total_units_on_hand=total_units,
                    low_stock_only_count=low_or_out - len(out_names),
                    low_or_out_count=low_or_out,
                    out_of_stock_count=len(out_names),
                    out_of_stock_names=out_names,
                ),
                sorted(cats_set),
                all_items,
            )
            self.db.cache.set(base_key, base_data)

        store_info, kpis, categories, all_items = base_data
        query = (q or "").strip().lower()
        filtered = []
        for item in all_items:
            if category and category != "All" and item.category != category:
                continue
            if status == "Low" and item.stock_status == "OK":
                continue
            if status == "Out" and item.stock_status != "Out":
                continue
            if query and query not in f"{item.name}{item.sku}{item.supplier_name}".lower():
                continue
            filtered.append(item)

        return InventoryResponse(
            store=store_info,
            kpis=kpis,
            categories=categories,
            items=filtered,
            source_meta=self._source_meta(),
        )

    def create_bill(self, store_id: str, req: BillCheckoutRequest) -> BillCheckoutResponse:
        if not settings.firehose_stream_name.strip():
            raise HTTPException(
                status_code=503,
                detail="Billing is not set up: FIREHOSE_STREAM_NAME is empty in backend/.env.",
            )

        # shortcut: a bill lowers the stock only after the loader Lambda runs, 1 to 2 minutes later, so the last items can oversell; reserve stock at checkout if that matters
        self.db.cache.invalidate_prefix(f"inventory:{store_id}:")
        inventory = self.get_inventory(store_id)
        next_invoice_id = self.get_overview(store_id).till_state.next_invoice_id

        # The browser keeps one id per cart, so a retried bill is stored once.
        # next_invoice_id counts gold_fact_orders, which POS bills never enter, so the suffix keeps invoice ids unique
        event_id = str(req.event_id or uuid.uuid4())
        event = build_bill_event(
            inventory.store,
            inventory.items,
            req,
            event_id=event_id,
            invoice_id=f"{next_invoice_id}-{event_id[:6].upper()}",
        )

        low_lines = [line for line in event.lines if line.inventory_effect.stock_status != "OK"]
        publish_bill_event(event)

        newly_low = sum(
            1
            for line in low_lines
            if line.inventory_effect.prev_stock_qty > line.inventory_effect.reorder_level
        )
        return BillCheckoutResponse(
            event=event,
            low_stock_count=inventory.kpis.low_or_out_count + newly_low,
            next_invoice_id=next_invoice_id,
        )

    def get_sales(self, store_id: str, period: SalesPeriod = "month") -> SalesResponse:
        cache_key = f"sales:{store_id}:{period}"
        cached = self.db.cache.get(cache_key)
        if cached is not None:
            return cached

        store_sk, store_info = self._get_store(store_id)
        sc = self.schema

        cfg = {
            "week": {"days": 7, "name": "Last 7 days", "prev": "the 7 days before", "by": "Daily revenue", "best_kind": "day", "bucket": "day"},
            "month": {"days": 30, "name": "Last 30 days", "prev": "the 30 days before", "by": "Daily revenue", "best_kind": "day", "bucket": "day"},
            "quarter": {"days": 90, "name": "Last 90 days", "prev": "the 90 days before", "by": "Weekly revenue", "best_kind": "week", "bucket": "week"},
            "year": {"days": 365, "name": "Last 12 months", "prev": "the 12 months before", "by": "Monthly revenue", "best_kind": "month", "bucket": "month"},
        }[period]
        days = cfg["days"]
        bucket_unit = cfg["bucket"]
        params = {"store_sk": store_sk}

        if bucket_unit == "day":
            bucket_expr = "TO_CHAR(o.order_date, 'DD Mon')"
            order_expr = "o.order_date"
        elif bucket_unit == "week":
            bucket_expr = "TO_CHAR(DATE_TRUNC('week', o.order_date), 'DD Mon')"
            order_expr = "DATE_TRUNC('week', o.order_date)"
        else:
            bucket_expr = "TO_CHAR(DATE_TRUNC('month', o.order_date), 'Mon YY')"
            order_expr = "DATE_TRUNC('month', o.order_date)"

        sql_summary = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            ),
            bounds AS (
                SELECT
                    max_dt,
                    DATEADD(day, -{days - 1}, max_dt) AS cur_start,
                    DATEADD(day, -{2 * days - 1}, max_dt) AS prev_start,
                    DATEADD(day, -{days}, max_dt) AS prev_end
                FROM mx
            ),
            ord_agg AS (
                SELECT
                    CASE WHEN o.order_date >= b.cur_start THEN 'cur' ELSE 'prev' END AS win,
                    COUNT(DISTINCT o.order_id) AS bills_cnt,
                    COALESCE(SUM(o.total_amount), 0) AS rev
                FROM {self.orders} o
                CROSS JOIN bounds b
                WHERE o.store_sk = :store_sk
                  AND o.order_status = 'COMPLETED'
                  AND o.order_date BETWEEN b.prev_start AND b.max_dt
                GROUP BY 1
            )
            SELECT
                CAST(b.cur_start AS VARCHAR) AS cur_start,
                CAST(b.max_dt AS VARCHAR) AS max_dt,
                COALESCE((SELECT rev FROM ord_agg WHERE win = 'cur'), 0) AS cur_rev,
                COALESCE((SELECT rev FROM ord_agg WHERE win = 'prev'), 0) AS prev_rev,
                COALESCE((SELECT bills_cnt FROM ord_agg WHERE win = 'cur'), 0) AS cur_bills,
                COALESCE((SELECT bills_cnt FROM ord_agg WHERE win = 'prev'), 0) AS prev_bills
            FROM bounds b
        """

        sql_bars = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            )
            SELECT
                {order_expr} AS sort_key,
                {bucket_expr} AS lab,
                COALESCE(SUM(o.total_amount), 0) AS rev
            FROM {self.orders} o
            CROSS JOIN mx
            WHERE o.store_sk = :store_sk
              AND o.order_status = 'COMPLETED'
              AND o.order_date BETWEEN DATEADD(day, -{days - 1}, mx.max_dt) AND mx.max_dt
            GROUP BY 1, 2
            ORDER BY 1
        """

        sql_products = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            )
            SELECT
                p.product_id,
                p.product_name,
                p.sku,
                COALESCE(p.category, 'Other') AS category,
                SUM(s.quantity) AS units,
                COALESCE(SUM(s.line_amount), 0) AS rev
            FROM {self.sales} s
            JOIN {self.orders} o ON o.order_id = s.order_id
            JOIN {sc}.gold_dim_products p ON p.product_sk = s.product_sk
            CROSS JOIN mx
            WHERE o.store_sk = :store_sk
              AND o.order_status = 'COMPLETED'
              AND o.order_date BETWEEN DATEADD(day, -{days - 1}, mx.max_dt) AND mx.max_dt
            GROUP BY 1, 2, 3, 4
            ORDER BY rev DESC
            LIMIT 50
        """

        sql_cats = f"""
            WITH mx AS (
                SELECT MAX(order_date) AS max_dt
                FROM {self.orders} o
                WHERE store_sk = :store_sk AND order_status = 'COMPLETED'
            )
            SELECT
                COALESCE(p.category, 'Other') AS category,
                SUM(s.quantity) AS units,
                COUNT(DISTINCT s.product_sk) AS products_cnt,
                COALESCE(SUM(s.line_amount), 0) AS rev
            FROM {self.sales} s
            JOIN {self.orders} o ON o.order_id = s.order_id
            JOIN {sc}.gold_dim_products p ON p.product_sk = s.product_sk
            CROSS JOIN mx
            WHERE o.store_sk = :store_sk
              AND o.order_status = 'COMPLETED'
              AND o.order_date BETWEEN DATEADD(day, -{days - 1}, mx.max_dt) AND mx.max_dt
            GROUP BY 1
            ORDER BY rev DESC
        """

        with ThreadPoolExecutor(max_workers=4) as pool:
            f_sum = pool.submit(self.db.execute_sql, sql_summary, params)
            f_bar = pool.submit(self.db.execute_sql, sql_bars, params)
            f_prd = pool.submit(self.db.execute_sql, sql_products, params)
            f_cat = pool.submit(self.db.execute_sql, sql_cats, params)

            sum_rows = f_sum.result()
            bar_rows = f_bar.result()
            prd_rows = f_prd.result()
            cat_rows = f_cat.result()

        sr = sum_rows[0] if sum_rows else {}
        cur_start = str(sr.get("cur_start") or "")
        max_dt = str(sr.get("max_dt") or "")
        period_label = f"{cur_start} – {max_dt}" if cur_start and max_dt else cfg["name"]

        cur_rev = _num(sr.get("cur_rev"))
        prev_rev = _num(sr.get("prev_rev"))
        cur_bills = _int(sr.get("cur_bills"))
        prev_bills = _int(sr.get("prev_bills"))

        bars = [SalesBar(label=str(r["lab"]), value=round(_num(r["rev"]), 2)) for r in bar_rows]
        if not bars:
            bars = [SalesBar(label=max_dt or "N/A", value=0.0)]
        best_bar = max(bars, key=lambda b: b.value)

        cat_rev_total = sum(_num(r["rev"]) for r in cat_rows) or cur_rev or 1.0
        total_units = sum(_int(r["units"]) for r in cat_rows)

        products_sold = [
            ProductSoldRow(
                rank=idx + 1,
                product_id=str(r["product_id"]),
                name=str(r["product_name"]),
                sku=str(r["sku"]),
                category=str(r["category"]),
                units=_int(r["units"]),
                revenue=round(_num(r["rev"]), 2),
                share_pct=round(_num(r["rev"]) / cat_rev_total * 100.0, 1),
            )
            for idx, r in enumerate(prd_rows)
        ]

        category_revenue = [
            CategorySale(
                category=str(r["category"]),
                revenue=round(_num(r["rev"]), 2),
                share_pct=round(_num(r["rev"]) / cat_rev_total * 100.0, 1),
                color=AWS_CATEGORY_COLORS.get(str(r["category"]), "#64748b"),
            )
            for r in cat_rows
        ]

        res = SalesResponse(
            store=store_info,
            period=period,
            period_name=cfg["name"],
            period_label=period_label,
            prev_label=cfg["prev"],
            chart_title=cfg["by"],
            kpis=SalesKPIs(
                revenue=round(cur_rev, 2),
                prev_revenue=round(prev_rev, 2),
                bills_count=cur_bills,
                prev_bills_count=prev_bills,
                avg_bill=round(cur_rev / cur_bills, 2) if cur_bills else 0.0,
                prev_avg_bill=round(prev_rev / prev_bills, 2) if prev_bills else 0.0,
                units_sold=total_units,
                products_sold_count=sum(_int(r["products_cnt"]) for r in cat_rows),
                best_period_kind=cfg["best_kind"],
                best_label=best_bar.label,
                best_value=best_bar.value,
            ),
            bars=bars,
            products_sold=products_sold,
            category_revenue=category_revenue,
            source_meta=self._source_meta(refreshed_at=max_dt or "Live"),
        )
        return self.db.cache.set(cache_key, res)

    def build_chat_context(self, store_id: str) -> dict[str, Any]:
        """Collects compact live warehouse metrics to ground chat answers."""
        overview = self.get_overview(store_id)
        inventory = self.get_inventory(store_id)
        sales_month = self.get_sales(store_id, period="month")

        above_comp = [
            i for i in inventory.items if i.competitor_price > 0 and i.price > i.competitor_price
        ]
        above_comp.sort(key=lambda i: i.competitor_gap_pct, reverse=True)

        return {
            "store": overview.store.model_dump(),
            "latest_warehouse_date": overview.source_meta.refreshed_at,
            "today_kpis": overview.kpis.model_dump(),
            "today_categories": [c.model_dump() for c in overview.category_sales[:6]],
            "today_top_sold": [t.model_dump() for t in overview.top_sold],
            "low_stock_summary": {
                "total_low_or_out": inventory.kpis.low_or_out_count,
                "out_of_stock_count": inventory.kpis.out_of_stock_count,
                "most_urgent": [a.model_dump() for a in overview.low_stock_alerts[:10]],
            },
            "competitor_gaps_top10": [
                {
                    "name": i.name,
                    "sku": i.sku,
                    "our_price": i.price,
                    "competitor_price": i.competitor_price,
                    "gap_pct": i.competitor_gap_pct,
                }
                for i in above_comp[:10]
            ],
            "last_30_days_kpis": sales_month.kpis.model_dump(),
            "last_30_days_top_categories": [c.model_dump() for c in sales_month.category_revenue[:6]],
        }
