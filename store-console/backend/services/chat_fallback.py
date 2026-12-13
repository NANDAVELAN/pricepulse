from __future__ import annotations

import re
from typing import Any

from ..models import ChatResponse


def _inr(val: float) -> str:
    return f"₹{round(val):,}"


def _build_live_warehouse_fallback(ctx: dict[str, Any], question: str, err_reason: str) -> ChatResponse:
    """Deterministic fallback grounded in live Redshift pricepulse_dw.gold data when no AI model answers."""
    store = ctx["store"]
    kpis = ctx["today_kpis"]
    cats = ctx["today_categories"]
    top = ctx["today_top_sold"]
    low = ctx["low_stock_summary"]
    gaps = ctx["competitor_gaps_top10"]
    m_kpis = ctx["last_30_days_kpis"]
    q = question.lower()

    if re.search(r"reorder|low|stock|out of", q):
        urgent = low["most_urgent"][:4]
        urgent_txt = "; ".join(
            f"{a['name']} ({a['stock_qty']} left, reorder at {a['reorder_level']}, {a['supplier_name']})"
            for a in urgent
        )
        answer = (
            f"Store {store['store_id']} ({store['name']}) has {low['total_low_or_out']} products at or below reorder point "
            f"({low['out_of_stock_count']} out of stock). Most urgent: {urgent_txt}."
            if urgent_txt
            else f"All tracked SKUs in {store['name']} are above reorder point."
        )
        src = f"pricepulse_dw.gold (gold_fact_inventory · gold_dim_products · {err_reason})"
    elif re.search(r"compet|price|cheap|expensive", q):
        gap_txt = "; ".join(
            f"{g['name']} at {_inr(g['our_price'])} vs {_inr(g['competitor_price'])} (+{g['gap_pct']:.1f}%)"
            for g in gaps[:4]
        )
        answer = (
            f"Top products in {store['name']} priced above latest competitor observations: {gap_txt}."
            if gap_txt
            else f"No products in {store['name']} are currently priced above competitor observations."
        )
        src = f"pricepulse_dw.gold (gold_fact_competitor · gold_dim_products · {err_reason})"
    elif re.search(r"categor|lead", q):
        c_list = cats if cats else ctx["last_30_days_top_categories"]
        tot = sum(c["revenue"] for c in c_list) or 1.0
        top3 = ", ".join(f"{c['category']} ({_inr(c['revenue'])}, {c['revenue']/tot*100:.0f}%)" for c in c_list[:3])
        answer = f"Leading categories in {store['name']}: {top3}." if top3 else "No category sales found."
        src = f"pricepulse_dw.gold (gold_fact_sales · gold_dim_products · {err_reason})"
    elif re.search(r"top|best|most|sell", q):
        t_txt = ", ".join(f"{t['name']} ({t['units_sold']} units, {_inr(t['revenue'])})" for t in top[:4])
        answer = (
            f"Top sellers on {ctx['latest_warehouse_date']} in {store['name']}: {t_txt}."
            if t_txt
            else f"In the last 30 days, {store['name']} generated {_inr(m_kpis['revenue'])} across {m_kpis['bills_count']} bills."
        )
        src = f"pricepulse_dw.gold (gold_fact_sales · gold_dim_products · {err_reason})"
    else:
        rev = kpis["today_sales"]
        prev = kpis["last_tue_sales"]
        pct_str = f"{abs((rev / prev - 1) * 100):.1f}% {'up' if rev >= prev else 'down'}" if prev else "no prior week baseline"
        lead_cat = cats[0]["category"] if cats else "N/A"
        answer = (
            f"On {ctx['latest_warehouse_date']}, {store['name']} ({store['city']}) recorded {_inr(rev)} across "
            f"{kpis['bills_count']} completed bills ({pct_str} vs 7 days earlier). "
            f"Leading category: {lead_cat}. Over the last 30 days, revenue is {_inr(m_kpis['revenue'])} "
            f"({m_kpis['bills_count']} bills, avg {_inr(m_kpis['avg_bill'])})."
        )
        src = f"pricepulse_dw.gold (gold_fact_orders · gold_fact_sales · {err_reason})"

    return ChatResponse(answer=answer, context_sources=src, mode="aws")
