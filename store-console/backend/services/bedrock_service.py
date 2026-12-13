from __future__ import annotations

import json
import re
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from ..config import settings
from ..models import ChatMessageInput, ChatResponse
from .aws_service import AwsStoreService

SYSTEM_PROMPT = """You are PricePulse Store Assistant, an analytical copilot for a retail store manager.
You must answer strictly using the live Redshift pricepulse_dw.gold store context JSON provided below.
Be concise, concrete, and cite exact INR amounts (₹), product names, SKUs, stock counts, and percentages from the context.
If a metric is not present in the context, state clearly what is missing instead of inventing numbers."""


def _inr(val: float) -> str:
    return f"₹{round(val):,}"


def _build_live_warehouse_fallback(ctx: dict[str, Any], question: str, err_reason: str) -> ChatResponse:
    """Deterministic fallback grounded in live Redshift pricepulse_dw.gold data when Bedrock is unavailable."""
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


def answer_bedrock_chat(
    aws_service: AwsStoreService,
    store_id: str,
    question: str,
    history: list[ChatMessageInput],
) -> ChatResponse:
    ctx = aws_service.build_chat_context(store_id)
    context_json = json.dumps(ctx, ensure_ascii=False)

    # Build Bedrock Converse messages list (must start with user turn and alternate)
    messages: list[dict[str, Any]] = []
    for msg in history[-6:]:
        if not messages and msg.role != "user":
            continue
        if messages and messages[-1]["role"] == msg.role:
            continue
        messages.append({"role": msg.role, "content": [{"text": msg.content}]})

    user_prompt = (
        f"Live store warehouse context (pricepulse_dw.gold):\n{context_json}\n\n"
        f"Manager question: {question}"
    )
    if messages and messages[-1]["role"] == "user":
        messages[-1] = {"role": "user", "content": [{"text": user_prompt}]}
    else:
        messages.append({"role": "user", "content": [{"text": user_prompt}]})

    client = boto3.client("bedrock-runtime", region_name=settings.aws_region)
    candidate_models = list(
        dict.fromkeys([
            settings.bedrock_model_id,
            "amazon.nova-lite-v1:0",
            "amazon.nova-micro-v1:0",
            "us.meta.llama3-3-70b-instruct-v1:0",
            "us.anthropic.claude-haiku-4-5-20251001-v1:0",
        ])
    )

    last_err_code = "BedrockUnavailable"
    for model_id in candidate_models:
        try:
            resp = client.converse(
                modelId=model_id,
                system=[{"text": SYSTEM_PROMPT}],
                messages=messages,
                inferenceConfig={"maxTokens": 450, "temperature": 0.2},
            )
            parts = resp.get("output", {}).get("message", {}).get("content", [])
            answer_text = "".join(p.get("text", "") for p in parts).strip()
            if answer_text:
                aws_service.bedrock_connected = True
                return ChatResponse(
                    answer=answer_text,
                    context_sources=f"Amazon Bedrock ({model_id}) · pricepulse_dw.gold",
                    mode="aws",
                )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            msg = exc.response.get("Error", {}).get("Message", str(exc))
            last_err_code = f"Bedrock {code}: account verification pending" if "currently being verified" in msg else f"Bedrock {code}"
            aws_service.bedrock_connected = False
            if "currently being verified" in msg:
                break
        except BotoCoreError as exc:
            last_err_code = f"Bedrock error: {type(exc).__name__}"
            aws_service.bedrock_connected = False

    return _build_live_warehouse_fallback(ctx, question, last_err_code)
