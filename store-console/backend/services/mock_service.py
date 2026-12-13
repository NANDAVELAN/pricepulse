from __future__ import annotations

from datetime import date, datetime, timedelta
import math
import threading
import uuid
from typing import Optional

from fastapi import HTTPException

from ..mock_data import (
    CATEGORY_COLORS,
    DAY_WEIGHT,
    HOURLY_WEIGHTS,
    PRODUCTS_SEED,
    SEASONALITY_MONTH,
    SOFAR_WEIGHT,
    STORES_SEED,
    WEEKDAY_FACTORS_JS,
)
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
    PosBillCompletedEvent,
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
from .billing import IST, _js_round, _stock_status, build_bill_event


def _inv_no(store_id: str, seq: int) -> str:
    return f"INV-{store_id}-{seq:06d}"


def _format_hour(hour: int) -> str:
    h12 = hour - 12 if hour > 12 else hour
    suffix = " PM" if hour >= 12 else " AM"
    return f"{h12}{suffix}"


def _format_inr_time(dt: datetime) -> str:
    hour12 = dt.strftime("%I").lstrip("0") or "12"
    return f"{hour12}:{dt.strftime('%M %p')}"


class _StoreRuntime:
    def __init__(self, idx: int, seed: dict):
        self.idx = idx
        self.seed = seed
        self.store = StoreInfo(
            store_id=seed["id"],
            name=seed["name"],
            city=seed["city"],
            cashier=seed["cashier"],
        )
        self.stock: dict[str, int] = {}
        self.sold: dict[str, int] = {}
        for k, p in enumerate(PRODUCTS_SEED):
            if p.stock == 0:
                self.stock[p.id] = 0
            else:
                val = _js_round(p.stock * seed["f"] + ((k * 7 + idx * 3) % 5) - 2)
                self.stock[p.id] = max(1, val)
            self.sold[p.id] = _js_round(p.base * seed["m"])

        self.rev0 = sum(self.sold[p.id] * p.price for p in PRODUCTS_SEED)
        self.bills0 = _js_round(self.rev0 / seed["avg"])
        self.extra_bills = 0
        self.inv_seq = seed["inv"]

        times = ["5:41 PM", "5:33 PM", "5:26 PM", "5:12 PM"]
        pays = ["UPI", "Card", "UPI", "Cash"]
        mults = [1.32, 0.58, 1.04, 0.81]
        self.recent_bills: list[RecentBill] = [
            RecentBill(
                invoice_id=_inv_no(seed["id"], seed["inv"] - 1 - k),
                billed_at_display=times[k],
                item_count=3 + ((k * 5 + idx) % 7),
                payment_mode=pays[k],  # type: ignore[arg-type]
                total_amt=float(_js_round(seed["avg"] * mults[k])),
            )
            for k in range(4)
        ]
        self.daily_series: list[tuple[date, float]] | None = None
        self.emitted_events: list[PosBillCompletedEvent] = []


class MockStoreService:
    def __init__(self) -> None:
        self._lock = threading.RLock()  # create_bill calls get_inventory while holding it
        self._categories = list(dict.fromkeys(p.category for p in PRODUCTS_SEED))
        self._suppliers_count = len({p.supplier for p in PRODUCTS_SEED})
        self._stores: dict[str, _StoreRuntime] = {
            s["id"]: _StoreRuntime(idx, s) for idx, s in enumerate(STORES_SEED)
        }

    def reset(self) -> None:
        """Reset all in-memory mock stores back to initial seed state (useful in tests)."""
        with self._lock:
            self._stores = {
                s["id"]: _StoreRuntime(idx, s) for idx, s in enumerate(STORES_SEED)
            }

    def _get_store(self, store_id: str) -> _StoreRuntime:
        rt = self._stores.get(store_id)
        if not rt:
            raise HTTPException(status_code=404, detail=f"Unknown store_id: {store_id}")
        return rt

    def _source_meta(self) -> SourceMeta:
        return SourceMeta(
            mode="mock",
            label="Sample data",
            refreshed_at="06:00",
            warehouse="pricepulse_gold · Mock",
            bedrock_connected=False,
        )

    def list_stores(self) -> list[StoreInfo]:
        return [rt.store for rt in self._stores.values()]

    def _calc_rev(self, rt: _StoreRuntime) -> float:
        return float(sum(rt.sold[p.id] * p.price for p in PRODUCTS_SEED))

    def _calc_units(self, rt: _StoreRuntime) -> int:
        return sum(rt.sold[p.id] for p in PRODUCTS_SEED)

    def _low_list(self, rt: _StoreRuntime) -> list[tuple[int, float, object]]:
        items = []
        for p in PRODUCTS_SEED:
            qty = rt.stock[p.id]
            if qty <= p.reorder:
                items.append((qty / p.reorder, qty, p))
        items.sort(key=lambda x: x[0])
        return items

    def _category_totals(self, rt: _StoreRuntime) -> list[CategorySale]:
        totals: dict[str, float] = {}
        for p in PRODUCTS_SEED:
            totals[p.category] = totals.get(p.category, 0.0) + rt.sold[p.id] * p.price
        grand = sum(totals.values()) or 1.0
        sorted_cats = sorted(totals.items(), key=lambda kv: kv[1], reverse=True)
        return [
            CategorySale(
                category=cat,
                revenue=round(val, 2),
                share_pct=round(val / grand * 100, 1),
                color=CATEGORY_COLORS.get(cat, "#64748b"),
            )
            for cat, val in sorted_cats
        ]

    def get_overview(self, store_id: str) -> OverviewResponse:
        with self._lock:
            rt = self._get_store(store_id)
            rev = self._calc_rev(rt)
            lw_rev = rt.rev0 / 1.12
            bills = rt.bills0 + rt.extra_bills
            lw_bills = _js_round(rt.bills0 / 1.09)
            units = self._calc_units(rt)
            lows = self._low_list(rt)
            out_count = sum(1 for _, qty, _ in lows if qty == 0)

            hourly: list[HourlySalesPoint] = []
            for i, w in enumerate(HOURLY_WEIGHTS):
                hour = 8 + i
                last_val = lw_rev * w / SOFAR_WEIGHT * (0.94 + ((i * 37 + rt.idx * 11) % 13) / 100.0)
                today_val = rev * w / SOFAR_WEIGHT if i < 10 else None
                hourly.append(
                    HourlySalesPoint(
                        hour=hour,
                        label=_format_hour(hour),
                        today=round(today_val, 2) if today_val is not None else None,
                        last_tue=round(last_val, 2),
                    )
                )

            top_products = sorted(PRODUCTS_SEED, key=lambda p: rt.sold[p.id], reverse=True)[:6]
            top_sold = [
                TopSoldItem(
                    product_id=p.id,
                    name=p.name,
                    sku=p.sku,
                    category=p.category,
                    units_sold=rt.sold[p.id],
                    revenue=round(rt.sold[p.id] * p.price, 2),
                )
                for p in top_products
            ]

            alerts = [
                LowStockAlert(
                    product_id=p.id,
                    name=p.name,
                    sku=p.sku,
                    supplier_name=p.supplier,
                    stock_qty=rt.stock[p.id],
                    reorder_level=p.reorder,
                    stock_status=_stock_status(rt.stock[p.id], p.reorder),
                )
                for _, _, p in lows
            ]

            return OverviewResponse(
                store=rt.store,
                kpis=OverviewKPIs(
                    today_sales=round(rev, 2),
                    last_tue_sales=round(lw_rev, 2),
                    bills_count=bills,
                    last_tue_bills=lw_bills,
                    avg_bill=round(rev / bills, 2) if bills else 0.0,
                    last_tue_avg_bill=round(lw_rev / lw_bills, 2) if lw_bills else 0.0,
                    items_sold=units,
                    last_tue_items_sold=round(units / 1.1, 2),
                    low_stock_count=len(lows),
                    out_of_stock_count=out_count,
                ),
                hourly_sales=hourly,
                category_sales=self._category_totals(rt),
                top_sold=top_sold,
                low_stock_alerts=alerts,
                till_state=TillState(
                    next_invoice_id=_inv_no(rt.store.store_id, rt.inv_seq),
                    cashier_name=rt.store.cashier,
                ),
                recent_bills=list(rt.recent_bills),
                source_meta=self._source_meta(),
            )

    def get_inventory(
        self,
        store_id: str,
        q: Optional[str] = None,
        category: Optional[str] = None,
        status: Optional[str] = None,
    ) -> InventoryResponse:
        with self._lock:
            rt = self._get_store(store_id)
            all_items: list[InventoryItem] = []
            stock_value = 0.0
            total_units = 0
            low_or_out = 0
            out_names: list[str] = []

            for p in PRODUCTS_SEED:
                qty = rt.stock[p.id]
                st_status = _stock_status(qty, p.reorder)
                stock_value += qty * p.cost
                total_units += qty
                if st_status != "OK":
                    low_or_out += 1
                if st_status == "Out":
                    out_names.append(p.name)

                margin_pct = (p.price - p.cost) / p.price * 100.0
                gap_pct = (p.price / p.competitor - 1.0) * 100.0
                all_items.append(
                    InventoryItem(
                        product_id=p.id,
                        name=p.name,
                        sku=p.sku,
                        category=p.category,
                        supplier_name=p.supplier,
                        stock_qty=qty,
                        reorder_level=p.reorder,
                        cost=p.cost,
                        price=p.price,
                        competitor_price=p.competitor,
                        margin_pct=round(margin_pct, 1),
                        competitor_gap_pct=round(gap_pct, 1),
                        stock_status=st_status,
                    )
                )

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
                store=rt.store,
                kpis=InventoryKPIs(
                    active_skus=len(PRODUCTS_SEED),
                    categories_count=len(self._categories),
                    suppliers_count=self._suppliers_count,
                    stock_value_at_cost=round(stock_value, 2),
                    total_units_on_hand=total_units,
                    low_stock_only_count=low_or_out - len(out_names),
                    low_or_out_count=low_or_out,
                    out_of_stock_count=len(out_names),
                    out_of_stock_names=out_names,
                ),
                categories=self._categories,
                items=filtered,
                source_meta=self._source_meta(),
            )

    def _ensure_daily(self, rt: _StoreRuntime) -> list[tuple[date, float]]:
        if rt.daily_series is not None:
            return rt.daily_series
        full = rt.rev0 / (SOFAR_WEIGHT / DAY_WEIGHT)
        seed = 1234 + rt.idx * 999

        def rnd() -> float:
            nonlocal seed
            seed = (seed * 16807) % 2147483647
            return seed / 2147483647.0

        end_dt = date(2026, 11, 30)
        arr: list[tuple[date, float]] = []
        for k in range(729, -1, -1):
            t = end_dt - timedelta(days=k)
            js_dow = (t.weekday() + 1) % 7
            val = (
                full
                * WEEKDAY_FACTORS_JS[js_dow]
                * SEASONALITY_MONTH[t.month - 1]
                * math.pow(1.14, -k / 365.0)
                * (0.9 + 0.2 * rnd())
            )
            arr.append((t, val))
        rt.daily_series = arr
        return arr

    def get_sales(self, store_id: str, period: SalesPeriod = "month") -> SalesResponse:
        with self._lock:
            rt = self._get_store(store_id)
            arr = self._ensure_daily(rt)
            months_short = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
            dow_short = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]

            period_cfg = {
                "week": {
                    "a": date(2026, 11, 24),
                    "b": date(2026, 11, 30),
                    "pa": date(2026, 11, 17),
                    "pb": date(2026, 11, 23),
                    "name": "This week",
                    "label": "24 – 30 Nov 2026",
                    "prev": "the week before",
                    "by": "Daily revenue",
                    "best_kind": "day",
                },
                "month": {
                    "a": date(2026, 11, 1),
                    "b": date(2026, 11, 30),
                    "pa": date(2026, 10, 1),
                    "pb": date(2026, 10, 31),
                    "name": "November",
                    "label": "November 2026",
                    "prev": "October (Diwali month)",
                    "by": "Daily revenue",
                    "best_kind": "day",
                },
                "quarter": {
                    "a": date(2026, 9, 1),
                    "b": date(2026, 11, 30),
                    "pa": date(2026, 6, 1),
                    "pb": date(2026, 8, 31),
                    "name": "Sep – Nov",
                    "label": "Sep – Nov 2026",
                    "prev": "Jun – Aug",
                    "by": "Weekly revenue",
                    "best_kind": "week",
                },
                "year": {
                    "a": date(2025, 12, 1),
                    "b": date(2026, 11, 30),
                    "pa": date(2024, 12, 1),
                    "pb": date(2025, 11, 30),
                    "name": "Last 12 months",
                    "label": "Dec 2025 – Nov 2026",
                    "prev": "the 12 months before",
                    "by": "Monthly revenue",
                    "best_kind": "month",
                },
            }[period]

            cur = [(t, v) for t, v in arr if period_cfg["a"] <= t <= period_cfg["b"]]
            prev = [(t, v) for t, v in arr if period_cfg["pa"] <= t <= period_cfg["pb"]]

            rev_total = sum(v for _, v in cur)
            prev_rev_total = sum(v for _, v in prev)
            bills = _js_round(rev_total / rt.seed["avg"])
            prev_bills = _js_round(prev_rev_total / (rt.seed["avg"] * 0.97))

            grouped: dict[int, SalesBar] = {}
            for t, v in cur:
                if period == "week":
                    k = t.day
                    lab = f"{dow_short[(t.weekday() + 1) % 7]} {t.day}"
                elif period == "month":
                    k = t.day
                    lab = str(t.day)
                elif period == "quarter":
                    k = (t - date(2026, 9, 1)).days // 7
                    lab = f"{t.day} {months_short[t.month - 1]}"
                else:
                    k = t.year * 12 + (t.month - 1)
                    lab = months_short[t.month - 1]
                if k not in grouped:
                    grouped[k] = SalesBar(label=lab, value=0.0)
                grouped[k].value += v

            bars = [SalesBar(label=b.label, value=round(b.value, 2)) for b in grouped.values()]
            best_bar = max(bars, key=lambda b: b.value)

            per_index = ["week", "month", "quarter", "year"].index(period)
            seed = 77 + rt.idx * 31 + per_index * 7

            def rnd() -> float:
                nonlocal seed
                seed = (seed * 16807) % 2147483647
                return seed / 2147483647.0

            weights = [(p, rt.sold[p.id] * p.price * (0.85 + 0.3 * rnd())) for p in PRODUCTS_SEED]
            weight_sum = sum(w for _, w in weights) or 1.0

            prod_rows_raw = []
            for p, w in weights:
                r = rev_total * w / weight_sum
                u = _js_round(r / p.price)
                if u > 0:
                    prod_rows_raw.append((p, u, r))
            prod_rows_raw.sort(key=lambda x: x[2], reverse=True)

            products_sold = [
                ProductSoldRow(
                    rank=idx + 1,
                    product_id=p.id,
                    name=p.name,
                    sku=p.sku,
                    category=p.category,
                    units=u,
                    revenue=round(r, 2),
                    share_pct=round(r / rev_total * 100.0, 1) if rev_total else 0.0,
                )
                for idx, (p, u, r) in enumerate(prod_rows_raw)
            ]
            total_units = sum(r.units for r in products_sold)

            cat_map: dict[str, float] = {}
            for row in products_sold:
                cat_map[row.category] = cat_map.get(row.category, 0.0) + row.revenue
            cat_rev = [
                CategorySale(
                    category=cat,
                    revenue=round(val, 2),
                    share_pct=round(val / rev_total * 100.0, 1) if rev_total else 0.0,
                    color=CATEGORY_COLORS.get(cat, "#64748b"),
                )
                for cat, val in sorted(cat_map.items(), key=lambda kv: kv[1], reverse=True)
            ]

            return SalesResponse(
                store=rt.store,
                period=period,
                period_name=period_cfg["name"],
                period_label=period_cfg["label"],
                prev_label=period_cfg["prev"],
                chart_title=period_cfg["by"],
                kpis=SalesKPIs(
                    revenue=round(rev_total, 2),
                    prev_revenue=round(prev_rev_total, 2),
                    bills_count=bills,
                    prev_bills_count=prev_bills,
                    avg_bill=round(rev_total / bills, 2) if bills else 0.0,
                    prev_avg_bill=round(prev_rev_total / prev_bills, 2) if prev_bills else 0.0,
                    units_sold=total_units,
                    products_sold_count=len(products_sold),
                    best_period_kind=period_cfg["best_kind"],
                    best_label=best_bar.label,
                    best_value=best_bar.value,
                ),
                bars=bars,
                products_sold=products_sold,
                category_revenue=cat_rev,
                source_meta=self._source_meta(),
            )

    def create_bill(self, store_id: str, req: BillCheckoutRequest) -> BillCheckoutResponse:
        with self._lock:
            rt = self._get_store(store_id)
            event = build_bill_event(
                rt.store,
                self.get_inventory(store_id).items,
                req,
                event_id=req.event_id or str(uuid.uuid4()),
                invoice_id=_inv_no(rt.store.store_id, rt.inv_seq),
            )

            for line in event.lines:
                rt.stock[line.product_id] = line.inventory_effect.new_stock_qty
                rt.sold[line.product_id] += line.qty

            rt.extra_bills += 1
            rt.inv_seq += 1
            rt.recent_bills.insert(
                0,
                RecentBill(
                    invoice_id=event.invoice_id,
                    billed_at_display=_format_inr_time(datetime.now(IST)),
                    item_count=event.item_count,
                    payment_mode=event.payment_mode,
                    total_amt=event.total_amt,
                ),
            )
            rt.recent_bills = rt.recent_bills[:10]
            rt.emitted_events.append(event)

            return BillCheckoutResponse(
                event=event,
                low_stock_count=len(self._low_list(rt)),
                next_invoice_id=_inv_no(rt.store.store_id, rt.inv_seq),
            )

    def get_emitted_events(self, store_id: str) -> list[PosBillCompletedEvent]:
        with self._lock:
            rt = self._get_store(store_id)
            return list(rt.emitted_events)
