import re
from ..mock_data import PRODUCTS_SEED
from ..models import ChatResponse
from .mock_service import MockStoreService


def _inr(value: float) -> str:
    return f"₹{round(value):,}"


def answer_mock_chat(service: MockStoreService, store_id: str, question: str) -> ChatResponse:
    overview = service.get_overview(store_id)
    inventory = service.get_inventory(store_id)
    store = overview.store
    rev = overview.kpis.today_sales
    lw = overview.kpis.last_tue_sales or 1.0
    cats = overview.category_sales
    tot = sum(c.revenue for c in cats) or 1.0
    q = question.lower()

    if re.search(r"reorder|low|stock|out of", q):
        lows = overview.low_stock_alerts
        if not lows:
            return ChatResponse(
                answer=f"Nothing is below its reorder point in {store.name}.",
                context_sources="gold_fact_inventory · gold_dim_products · gold_dim_suppliers",
                mode="mock",
            )
        urgent = "; ".join(
            f"{a.name} ({a.stock_qty} left, reorder at {a.reorder_level})"
            for a in lows[:3]
        )
        outs = [a.name for a in lows if a.stock_qty == 0]
        out_msg = f"{', '.join(outs)} is already out of stock. " if outs else ""
        return ChatResponse(
            answer=(
                f"{len(lows)} products in {store.name} are at or below their reorder point. "
                f"Most urgent: {urgent}. {out_msg}"
                f"Most of these come from {lows[0].supplier_name}, so one order covers the top items."
            ),
            context_sources="gold_fact_inventory · gold_dim_products · gold_dim_suppliers",
            mode="mock",
        )

    if re.search(r"compet|price|cheap|expensive", q):
        above = [i for i in inventory.items if i.price > i.competitor_price]
        above.sort(key=lambda i: (i.price - i.competitor_price) / i.competitor_price, reverse=True)
        gaps = "; ".join(
            f"{i.name} at {_inr(i.price)} vs {_inr(i.competitor_price)} (+{((i.price / i.competitor_price - 1) * 100):.1f}%)"
            for i in above[:3]
        )
        return ChatResponse(
            answer=(
                f"{len(above)} of {len(inventory.items)} products are priced above the latest competitor observation. "
                f"The widest gaps: {gaps}. The other {len(inventory.items) - len(above)} are at or below the competitor price."
            ),
            context_sources="gold_fact_competitor · gold_dim_products",
            mode="mock",
        )

    if re.search(r"categor|lead", q):
        return ChatResponse(
            answer=(
                f"{cats[0].category} leads today with {_inr(cats[0].revenue)}, "
                f"{(cats[0].revenue / tot * 100):.0f}% of item sales, followed by "
                f"{cats[1].category} ({(cats[1].revenue / tot * 100):.0f}%) and "
                f"{cats[2].category} ({(cats[2].revenue / tot * 100):.0f}%)."
            ),
            context_sources="gold_fact_sales · gold_dim_products",
            mode="mock",
        )

    if re.search(r"top|best|most|sell", q):
        by_rev = sorted(
            overview.top_sold,
            key=lambda x: x.revenue,
            reverse=True,
        )
        by_units = sorted(overview.top_sold, key=lambda x: x.units_sold, reverse=True)
        top_str = ", ".join(f"{x.name} ({x.units_sold} units, {_inr(x.revenue)})" for x in by_rev[:3])
        lead_unit = by_units[0]
        return ChatResponse(
            answer=(
                f"By revenue, today's top sellers in {store.name} are {top_str}. "
                f"By units, {lead_unit.name} leads with {lead_unit.units_sold}."
            ),
            context_sources="gold_fact_sales · gold_dim_products",
            mode="mock",
        )

    if re.search(r"sale|revenue|today|why|up|down", q):
        direction = "up" if rev >= lw else "down"
        diff_pct = abs((rev / lw - 1) * 100)
        lead_cat = cats[0]
        cat_items = [t for t in overview.top_sold if t.category == lead_cat.category][:2]
        if not cat_items:
            cat_items_str = lead_cat.category
        else:
            cat_items_str = " and ".join(t.name for t in cat_items)
        return ChatResponse(
            answer=(
                f"{store.name} has taken {_inr(rev)} so far today, {direction} {diff_pct:.1f}% on last Tuesday at the same time. "
                f"{lead_cat.category} is the biggest contributor at {(lead_cat.revenue / tot * 100):.0f}% of item sales, "
                f"mainly {cat_items_str}. The busiest stretch so far was 2 to 3 PM."
            ),
            context_sources="gold_fact_sales · gold_fact_orders · gold_dim_products",
            mode="mock",
        )

    return ChatResponse(
        answer=(
            "I can't answer that in mock mode. Switch to DATA_MODE=aws in Phase 2 to query "
            "Amazon Bedrock with live Redshift pricepulse_dw.gold context for this store."
        ),
        context_sources="mock",
        mode="mock",
    )
