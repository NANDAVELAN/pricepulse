"""POS bill calculation shared by mock and AWS modes."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math
from typing import Iterable

from fastapi import HTTPException

from ..models import (
    BillCheckoutRequest,
    BillLineEvent,
    InventoryEffect,
    InventoryItem,
    PosBillCompletedEvent,
    StockStatus,
    StoreInfo,
)

IST = timezone(timedelta(hours=5, minutes=30))


def _js_round(value: float) -> int:
    return int(math.floor(value + 0.5))


def _round2(value: float) -> float:
    # Same steps as round2 in frontend/src/utils/billing.js, so the preview and the bill always agree
    return math.floor((value + 1e-12) * 100 + 0.5) / 100


def _stock_status(stock_qty: int, reorder_level: int) -> StockStatus:
    if stock_qty <= 0:
        return "Out"
    if stock_qty <= reorder_level:
        return "Low"
    return "OK"


def _apportion(amount: float, shares: list[float]) -> list[float]:
    """Split an amount by share. The last line takes the remainder so the parts add up exactly."""
    parts: list[float] = []
    used = 0.0
    for share in shares[:-1]:
        part = _round2(amount * share)
        parts.append(part)
        used = _round2(used + part)
    return [*parts, _round2(amount - used)]


def build_bill_event(
    store: StoreInfo,
    items: Iterable[InventoryItem],
    req: BillCheckoutRequest,
    event_id: str,
    invoice_id: str,
) -> PosBillCompletedEvent:
    """Validate the cart against current stock and compute the bill. Changes no state."""
    products = {item.product_id: item for item in items}

    # Aggregate duplicate product lines defensively while preserving order
    qty_by_id: dict[str, int] = {}
    for line in req.lines:
        if line.product_id not in products:
            raise HTTPException(status_code=400, detail=f"Unknown product_id: {line.product_id}")
        qty_by_id[line.product_id] = qty_by_id.get(line.product_id, 0) + line.qty

    raw_items = []
    subtotal_amt = 0.0
    for pid, qty in qty_by_id.items():
        prod = products[pid]
        if qty > prod.stock_qty:
            raise HTTPException(status_code=400, detail=f"Only {prod.stock_qty} {prod.name} in stock.")
        line_sub = _round2(prod.price * qty)
        subtotal_amt = _round2(subtotal_amt + line_sub)
        raw_items.append((prod, qty, line_sub))

    discount_amt = _round2(subtotal_amt * req.discount_pct / 100.0)
    taxable_amt = _round2(subtotal_amt - discount_amt)

    # Split the discount across lines, then tax each line at its own rate
    n_lines = len(raw_items)
    shares = [(line_sub / subtotal_amt) if subtotal_amt > 0 else (1.0 / n_lines) for _, _, line_sub in raw_items]
    line_discounts = _apportion(discount_amt, shares)
    line_taxables = [_round2(line_sub - dis) for (_, _, line_sub), dis in zip(raw_items, line_discounts)]
    line_gsts = [_round2(taxable * prod.tax_rate_pct / 100.0) for (prod, _, _), taxable in zip(raw_items, line_taxables)]
    gst_amt = _round2(sum(line_gsts))

    raw_total = _round2(taxable_amt + gst_amt)
    total_amt = float(_js_round(raw_total))
    round_off_amt = _round2(total_amt - raw_total)
    line_round_offs = _apportion(round_off_amt, shares)
    line_events: list[BillLineEvent] = []

    for idx, (prod, qty, line_sub) in enumerate(raw_items):
        line_dis, line_taxable, line_gst, line_ro = (
            line_discounts[idx], line_taxables[idx], line_gsts[idx], line_round_offs[idx]
        )
        new_stock = prod.stock_qty - qty

        line_events.append(
            BillLineEvent(
                line_item_seq=idx + 1,
                product_id=prod.product_id,
                sku=prod.sku,
                product_name=prod.name,
                category=prod.category,
                supplier_name=prod.supplier_name,
                qty=qty,
                unit_price=prod.price,
                unit_cost=prod.cost,
                line_subtotal_amt=line_sub,
                line_discount_amt=line_dis,
                line_taxable_amt=line_taxable,
                gst_rate_pct=prod.tax_rate_pct,
                line_gst_amt=line_gst,
                line_round_off_amt=line_ro,
                line_net_amt=_round2(line_taxable + line_gst + line_ro),
                inventory_effect=InventoryEffect(
                    qty_deducted=qty,
                    prev_stock_qty=prod.stock_qty,
                    new_stock_qty=new_stock,
                    reorder_level=prod.reorder_level,
                    stock_status=_stock_status(new_stock, prod.reorder_level),
                ),
            )
        )

    now_utc = datetime.now(timezone.utc)
    return PosBillCompletedEvent(
        event_id=event_id,
        event_ts=now_utc.isoformat().replace("+00:00", "Z"),
        billed_at_local=now_utc.astimezone(IST).isoformat(timespec="seconds"),
        store_id=store.store_id,
        store_name=store.name,
        city=store.city,
        invoice_id=invoice_id,
        cashier_name=store.cashier,
        payment_mode=req.payment_mode,
        line_count=n_lines,
        item_count=sum(qty_by_id.values()),
        subtotal_amt=subtotal_amt,
        discount_pct=req.discount_pct,
        discount_amt=discount_amt,
        taxable_amt=taxable_amt,
        gst_amt=gst_amt,
        round_off_amt=round_off_amt,
        total_amt=total_amt,
        lines=line_events,
    )
