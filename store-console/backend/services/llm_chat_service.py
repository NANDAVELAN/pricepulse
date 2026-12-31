from __future__ import annotations

import json
import logging
import re
import time
from dataclasses import dataclass
from typing import Any

import boto3
import httpx
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from ..config import settings
from ..models import ChatMessageInput, ChatResponse
from .aws_service import AwsStoreService
from .chat_fallback import _build_live_warehouse_fallback
from .redshift_client import QueryError, RedshiftDataClient

logger = logging.getLogger(__name__)

REDSHIFT_SCHEMA_DOC = """Redshift schema `gold` tables in database `pricepulse_dw`:
- gold.gold_dim_stores(store_sk BIGINT, store_id VARCHAR, store_name VARCHAR, city VARCHAR, country VARCHAR, store_type VARCHAR, opened_date DATE, timezone VARCHAR, is_active BOOLEAN)
- gold.gold_dim_products(product_sk BIGINT, product_id VARCHAR, sku VARCHAR, product_name VARCHAR, category VARCHAR, brand VARCHAR, supplier_sk BIGINT, supplier_id VARCHAR, unit_cost NUMERIC, list_price NUMERIC, unit_margin NUMERIC, margin_pct NUMERIC, tax_rate NUMERIC, unit VARCHAR, currency VARCHAR, is_active BOOLEAN)
- gold.gold_dim_suppliers(supplier_sk BIGINT, supplier_id VARCHAR, supplier_name VARCHAR, country VARCHAR, lead_time_days INT, payment_terms VARCHAR, is_active BOOLEAN)
- gold.gold_dim_date(date_sk INT, full_date DATE, year INT, quarter INT, month INT, month_name VARCHAR, day INT, day_of_week INT, weekday_name VARCHAR, week_of_year INT, year_month VARCHAR, is_weekend BOOLEAN)
- gold.gold_dim_customers(customer_sk BIGINT, customer_id VARCHAR, city VARCHAR, customer_segment VARCHAR, loyalty_tier VARCHAR, signup_date DATE, is_active BOOLEAN)
- gold.gold_dim_promotions(promotion_sk BIGINT, promotion_id VARCHAR, promotion_name VARCHAR, promotion_type VARCHAR, discount_value NUMERIC, start_date DATE, end_date DATE, channel VARCHAR, status VARCHAR)
- gold.gold_fact_orders(order_id VARCHAR, order_date_sk INT, customer_sk BIGINT, store_sk BIGINT, promotion_sk BIGINT, customer_id VARCHAR, store_id VARCHAR, order_timestamp TIMESTAMP, order_status VARCHAR, channel VARCHAR, currency VARCHAR, subtotal NUMERIC, tax_amount NUMERIC, shipping_amount NUMERIC, total_amount NUMERIC, order_date DATE)
- gold.gold_fact_sales(order_line_id VARCHAR, order_id VARCHAR, date_sk INT, customer_sk BIGINT, product_sk BIGINT, store_sk BIGINT, promotion_sk BIGINT, quantity INT, unit_price NUMERIC, discount_amount NUMERIC, line_amount NUMERIC, order_date DATE)
- gold.gold_fact_payments(payment_id VARCHAR, order_id VARCHAR, date_sk INT, customer_sk BIGINT, store_sk BIGINT, payment_method VARCHAR, payment_status VARCHAR, provider VARCHAR, payment_amount NUMERIC, payment_timestamp TIMESTAMP, payment_date DATE)
- gold.gold_fact_inventory(snapshot_id VARCHAR, date_sk INT, product_sk BIGINT, store_sk BIGINT, snapshot_timestamp TIMESTAMP, on_hand_qty INT, reserved_qty INT, stock_quantity INT, reorder_point INT, is_low_stock BOOLEAN, snapshot_date DATE)
- gold.gold_fact_competitor(observation_id VARCHAR, date_sk INT, product_sk BIGINT, store_sk BIGINT, competitor_id VARCHAR, competitor_name VARCHAR, availability VARCHAR, source VARCHAR, competitor_price NUMERIC, observed_at TIMESTAMP, observation_date DATE)
- gold.gold_fact_price_changes(price_change_id VARCHAR, date_sk INT, product_sk BIGINT, store_sk BIGINT, reason VARCHAR, old_price NUMERIC, new_price NUMERIC, price_delta NUMERIC, effective_timestamp TIMESTAMP, effective_date DATE)
- gold.gold_fact_returns(return_id VARCHAR, order_id VARCHAR, date_sk INT, customer_sk BIGINT, product_sk BIGINT, store_sk BIGINT, return_status VARCHAR, reason VARCHAR, refund_amount NUMERIC, return_timestamp TIMESTAMP, return_date DATE)
- gold.gold_fact_pos_bills(event_id VARCHAR, invoice_id VARCHAR, store_id VARCHAR, store_sk BIGINT, date_sk INT, event_ts TIMESTAMP, payment_mode VARCHAR, payment_status VARCHAR, line_count INT, item_count INT, subtotal_amt NUMERIC, discount_amt NUMERIC, taxable_amt NUMERIC, gst_amt NUMERIC, total_amt NUMERIC, bill_date DATE)
- gold.gold_fact_pos_bill_lines(bill_line_id VARCHAR, event_id VARCHAR, invoice_id VARCHAR, store_id VARCHAR, store_sk BIGINT, product_id VARCHAR, product_sk BIGINT, date_sk INT, qty INT, unit_price NUMERIC, unit_cost NUMERIC, line_taxable_amt NUMERIC, line_gst_amt NUMERIC, line_net_amt NUMERIC, bill_date DATE)

Important conventions:
- Bills made in this console are only in `gold_fact_pos_bills` and `gold_fact_pos_bill_lines`. Sales totals must add them with UNION ALL: `total_amt` matches `gold_fact_orders.total_amount`, and `line_taxable_amt` matches `gold_fact_sales.line_amount`. Stock on hand is the latest snapshot minus `qty` billed after it.
- Completed revenue orders use `order_status = 'COMPLETED'`.
- Payment totals from `gold_fact_payments` count only `payment_status = 'CAPTURED'`, because the table also holds REFUNDED and FAILED payments. Include those only if the user asks for them, and say in the answer which statuses you counted.
- `gold_fact_inventory` and `gold_fact_competitor` contain historical snapshots; use `ROW_NUMBER() OVER (PARTITION BY product_sk ORDER BY snapshot_date DESC, snapshot_timestamp DESC)` (or `observation_date DESC, observed_at DESC`) to get the latest state per product for a store.
- Always anchor date filters relative to the store's latest `order_date` or `bill_date` rather than `CURRENT_DATE`.
- `gold_fact_returns.product_sk` is NULL when the order had several products, because the source does not say which one came back. Say so when ranking returned products.
- The current selling price in a store is the latest `gold_fact_price_changes.new_price` whose `price_change_id` starts with SYNC- or UNDO-; if there is none, it is `gold_dim_products.list_price`.
- Customer names are private and cannot be queried. With `gold_dim_customers`, name every column you need instead of using `*`.
- Always filter queries to the active store (`store_sk = ...`) unless the user explicitly asks to compare across stores."""

CHAT_TOTAL_SECONDS = 60.0
CHAT_MAX_ROWS = 100

FORBIDDEN_SQL_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|COPY|UNLOAD|GRANT|REVOKE|VACUUM|ANALYZE|CALL|EXECUTE|MERGE|INTO)\b",
    re.IGNORECASE,
)
SYSTEM_OBJECT_RE = re.compile(r"\b(pg_|stl_|stv_|svl_|svv_|svcs_|sys_|information_schema\b|set_config\b)", re.IGNORECASE)
# Customer names must not reach an outside LLM. With this table a star, or new names for its columns, would bring them back
CUSTOMER_TABLE_RE = re.compile(r"\bgold_dim_customers\b", re.IGNORECASE)
STAR_RE = re.compile(r"(\bSELECT|\bALL|\bDISTINCT|\bTOP\s+\d+|[.,])\s*\*", re.IGNORECASE)  # not COUNT(*) or a * b
RENAMED_COLUMNS_RE = re.compile(r'\bgold_dim_customers"?\s+(AS\s+)?(?!(USING|ON|WHERE)\b)"?\w+"?\s*\(', re.IGNORECASE)

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "run_redshift_query",
            "description": (
                "Execute a read-only SELECT SQL query against Amazon Redshift `pricepulse_dw.gold` "
                "to inspect live inventory, sales, orders, margins, returns, promotions, or competitor prices."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "A single read-only PostgreSQL/Redshift SELECT or WITH CTE query referencing `gold.*` tables.",
                    },
                    "purpose": {
                        "type": "string",
                        "description": "Short explanation of what this query checks.",
                    },
                },
                "required": ["sql"],
            },
        },
    }
]


@dataclass(frozen=True)
class ProviderSpec:
    name: str
    display_name: str
    api_key: str
    endpoint: str
    headers: dict[str, str]
    models: list[str]


def validate_readonly_sql(raw_sql: str) -> str:
    """Validates that an LLM-generated query is a single safe read-only SELECT/WITH statement."""
    cleaned = raw_sql.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```[a-zA-Z]*\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned).strip()

    no_comments = re.sub(r"--[^\n]*", "", cleaned)
    no_comments = re.sub(r"/\*.*?\*/", "", no_comments, flags=re.DOTALL).strip()

    if no_comments.endswith(";"):
        no_comments = no_comments[:-1].strip()
    if ";" in no_comments:
        raise ValueError("Multiple SQL statements are not permitted.")

    if not re.match(r"^(SELECT|WITH)\b", no_comments, re.IGNORECASE):
        raise ValueError("Only read-only SELECT or WITH queries are permitted.")

    if FORBIDDEN_SQL_RE.search(no_comments):
        raise ValueError("Query contains forbidden write or administrative SQL keywords.")

    if SYSTEM_OBJECT_RE.search(no_comments):
        raise ValueError("System tables and functions are not permitted.")

    if re.search("customer_name", no_comments, re.IGNORECASE):
        raise ValueError("customer_name is private. Use customer_id instead.")
    if CUSTOMER_TABLE_RE.search(no_comments) and (STAR_RE.search(no_comments) or RENAMED_COLUMNS_RE.search(no_comments)):
        raise ValueError("With gold_dim_customers, name every column you need: no SELECT *, alias.* or renamed column lists.")

    if not re.search(r"\bLIMIT\s+\d+\b", no_comments, re.IGNORECASE):
        no_comments = f"SELECT * FROM ({no_comments}) AS _pp_sub LIMIT 100"

    return no_comments


def _extract_tables_used(sql: str) -> list[str]:
    found = re.findall(r"\b(?:gold\.)?(gold_[a-z_]+)\b", sql.lower())
    return list(dict.fromkeys(found))


def _build_provider_specs() -> list[ProviderSpec]:
    specs: dict[str, ProviderSpec] = {}

    bedrock_model = settings.bedrock_model_id.strip()
    if bedrock_model:
        specs["bedrock"] = ProviderSpec(
            name="bedrock",
            display_name="Amazon Bedrock",
            api_key="aws-login",
            endpoint="",
            headers={},
            models=[bedrock_model],
        )

    hf_key = settings.effective_hf_api_key
    specs["huggingface"] = ProviderSpec(
        name="huggingface",
        display_name="HuggingFace",
        api_key=hf_key,
        endpoint=f"{settings.hf_base_url.rstrip('/')}/chat/completions",
        headers={
            "Authorization": f"Bearer {hf_key}",
            "Content-Type": "application/json",
        },
        models=settings.hf_model_candidates,
    )

    or_key = settings.openrouter_api_key.strip()
    specs["openrouter"] = ProviderSpec(
        name="openrouter",
        display_name="OpenRouter",
        api_key=or_key,
        endpoint=f"{settings.openrouter_base_url.rstrip('/')}/chat/completions",
        headers={
            "Authorization": f"Bearer {or_key}",
            "Content-Type": "application/json",
            "HTTP-Referer": settings.openrouter_referer,
            "X-Title": settings.openrouter_app_title,
        },
        models=settings.openrouter_model_candidates,
    )

    ordered: list[ProviderSpec] = []
    for p_name in settings.provider_order_list:
        if p_name in specs:
            ordered.append(specs[p_name])
    for fallback_name, spec in specs.items():
        if fallback_name not in settings.provider_order_list:
            ordered.append(spec)
    return ordered


def _chat_db() -> RedshiftDataClient:
    """SQL written by the LLM gets its own read-only login. Without it the query fails; it never uses the app's login."""
    if not settings.chat_role_arn:
        raise QueryError("The chat's read-only login is not set up")
    try:
        creds = boto3.client("sts", region_name=settings.aws_region).assume_role(
            RoleArn=settings.chat_role_arn, RoleSessionName="pricepulse-chat", DurationSeconds=900
        )["Credentials"]
    except (BotoCoreError, ClientError) as e:
        logger.warning("Could not switch to the chat role: %s", e)
        raise QueryError("The chat's read-only login is not available") from None  # AWS's message holds the account ID
    return RedshiftDataClient(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    )


def _run_tool(name: str | None, args: dict[str, Any], tables_touched: list[str]) -> str:
    if name != "run_redshift_query":
        result: Any = {"error": f"Unknown tool: {name}"}
    else:
        try:
            safe_sql = validate_readonly_sql(str(args.get("sql") or ""))
            for tbl in _extract_tables_used(safe_sql):
                if tbl not in tables_touched:
                    tables_touched.append(tbl)
            rows = _chat_db().execute_sql(safe_sql, timeout_seconds=30.0, max_rows=CHAT_MAX_ROWS)
            result = {"row_count": len(rows), "rows": rows[:50]}
        except Exception as sql_exc:
            result = {"error": str(sql_exc)}
    return json.dumps(result, ensure_ascii=False, default=str)


def _call_bedrock_with_tools(
    model_id: str,
    base_messages: list[dict[str, Any]],
    deadline: float,
) -> tuple[str, list[str]]:
    system = [{"text": m["content"]} for m in base_messages if m["role"] == "system"]
    messages: list[dict[str, Any]] = []
    for m in base_messages:
        if m["role"] == "system" or not m["content"].strip():
            continue
        # Bedrock wants the chat to start with the user and the two sides to take turns
        if messages and messages[-1]["role"] == m["role"]:
            messages[-1]["content"].append({"text": m["content"]})
        elif messages or m["role"] == "user":
            messages.append({"role": m["role"], "content": [{"text": m["content"]}]})

    fn = TOOLS[0]["function"]
    tool_config = {"tools": [{"toolSpec": {
        "name": fn["name"], "description": fn["description"], "inputSchema": {"json": fn["parameters"]},
    }}]}
    tables_touched: list[str] = []

    for _ in range(6):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Chat time limit reached.")
        client = boto3.client("bedrock-runtime", region_name=settings.aws_region, config=Config(
            connect_timeout=5,
            read_timeout=min(settings.llm_timeout_seconds, remaining),
            retries={"total_max_attempts": 1},
        ))
        reply = client.converse(
            modelId=model_id,
            system=system,
            messages=messages,
            toolConfig=tool_config,
            inferenceConfig={"maxTokens": settings.llm_max_tokens, "temperature": settings.llm_temperature},
        )["output"]["message"]
        calls = [block["toolUse"] for block in reply["content"] if "toolUse" in block]

        if not calls:
            text = "".join(block.get("text", "") for block in reply["content"])
            # Some Nova models write their reasoning into the answer
            text = re.sub(r"<thinking>.*?</thinking>", "", text, flags=re.DOTALL).strip()
            if not text:
                raise RuntimeError(f"Amazon Bedrock model {model_id} returned empty content.")
            return text, tables_touched

        messages.append(reply)
        messages.append({"role": "user", "content": [
            {"toolResult": {
                "toolUseId": call["toolUseId"],
                "content": [{"text": _run_tool(call["name"], call["input"], tables_touched)}],
            }}
            for call in calls
        ]})

    raise RuntimeError("Amazon Bedrock exceeded maximum tool-call iterations.")


def _call_model_with_tools(
    client: httpx.Client,
    spec: ProviderSpec,
    model_id: str,
    base_messages: list[dict[str, Any]],
    deadline: float,
) -> tuple[str, list[str]]:
    messages = list(base_messages)
    tables_touched: list[str] = []
    use_tools = True

    for step in range(6):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Chat time limit reached.")
        body: dict[str, Any] = {
            "model": model_id,
            "messages": messages,
            "temperature": settings.llm_temperature,
            "max_tokens": settings.llm_max_tokens,
        }
        if use_tools and step < 5:
            body["tools"] = TOOLS
            body["tool_choice"] = "auto"

        resp = client.post(
            spec.endpoint,
            headers=spec.headers,
            json=body,
            timeout=min(settings.llm_timeout_seconds, remaining),
        )
        if resp.status_code == 400 and use_tools:
            use_tools = False
            continue
        if resp.status_code >= 400:
            raise RuntimeError(f"{spec.display_name} HTTP {resp.status_code}: {resp.text[:200]}")

        data = resp.json()
        choice = data["choices"][0]["message"]
        tool_calls = choice.get("tool_calls") or []

        if not tool_calls:
            answer_text = (choice.get("content") or "").strip()
            if not answer_text:
                raise RuntimeError(f"{spec.display_name} model {model_id} returned empty content.")
            return answer_text, tables_touched

        messages.append(
            {
                "role": "assistant",
                "content": choice.get("content") or "",
                "tool_calls": tool_calls,
            }
        )
        for tc in tool_calls:
            fn_name = tc.get("function", {}).get("name")
            raw_args = tc.get("function", {}).get("arguments") or "{}"
            try:
                args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
            except json.JSONDecodeError:
                args = {}

            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tc["id"],
                    "content": _run_tool(fn_name, args, tables_touched),
                }
            )

    raise RuntimeError(f"{spec.display_name} exceeded maximum tool-call iterations.")


def answer_llm_chat(
    aws_service: AwsStoreService,
    store_id: str,
    question: str,
    history: list[ChatMessageInput],
) -> ChatResponse:
    ctx = aws_service.build_chat_context(store_id)
    store = ctx["store"]
    store_sk, _ = aws_service._get_store(store_id)

    system_prompt = (
        "You are PricePulse Store Assistant, an analytical copilot for a retail store manager.\n"
        "You have direct read-only query access to Amazon Redshift `pricepulse_dw.gold` via the `run_redshift_query` tool.\n"
        "When the manager asks a question requiring deeper detail (e.g., specific products, suppliers, channels, returns, "
        "promotions, price changes, or date comparisons beyond the summary below), call `run_redshift_query` to fetch "
        "exact figures from Redshift, then analyze the rows and give a concise, actionable answer in plain English with ₹ amounts.\n"
        "Never fabricate numbers; cite only figures observed in the context or returned by `run_redshift_query`.\n\n"
        f"Active store: store_id='{store['store_id']}', store_sk={store_sk}, name='{store['name']}', city='{store['city']}'.\n"
        f"Latest warehouse date: {ctx['latest_warehouse_date']}.\n\n"
        f"{REDSHIFT_SCHEMA_DOC}\n\n"
        f"Pre-loaded store summary JSON:\n{json.dumps(ctx, ensure_ascii=False)}"
    )

    base_messages: list[dict[str, Any]] = [{"role": "system", "content": system_prompt}]
    for msg in history[-6:]:
        base_messages.append({"role": msg.role, "content": msg.content})
    base_messages.append({"role": "user", "content": question})

    specs = _build_provider_specs()
    failures: list[str] = []

    deadline = time.monotonic() + CHAT_TOTAL_SECONDS
    with httpx.Client() as client:
        for idx, spec in enumerate(specs):
            if not spec.api_key:
                failures.append(f"{spec.display_name}: API key not set in .env")
                continue

            for model_id in spec.models:
                if time.monotonic() >= deadline:
                    failures.append("Chat time limit reached")
                    break
                try:
                    if spec.name == "bedrock":
                        answer_text, tables_touched = _call_bedrock_with_tools(
                            model_id, base_messages, deadline
                        )
                    else:
                        answer_text, tables_touched = _call_model_with_tools(
                            client, spec, model_id, base_messages, deadline
                        )
                    aws_service.llm_connected = True
                    aws_service.llm_provider = spec.display_name if idx == 0 else f"{spec.display_name} (fallback)"
                    src_tables = " · ".join(tables_touched) if tables_touched else "pricepulse_dw.gold summary"
                    fallback_note = f" (fallback from {specs[0].display_name})" if idx > 0 else ""
                    return ChatResponse(
                        answer=answer_text,
                        context_sources=f"{spec.display_name} ({model_id}){fallback_note} · {src_tables}",
                        mode="aws",
                    )
                except Exception as exc:
                    err_str = str(exc)
                    failures.append(f"{spec.display_name}/{model_id}: {err_str[:90]}")
                    if "free-models-per-day" in err_str:
                        break
                    continue

    aws_service.llm_connected = False
    aws_service.llm_provider = "Redshift Fallback"
    return _build_live_warehouse_fallback(
        ctx,
        question,
        " · ".join(failures[:2]) if failures else "LLM providers unavailable",
    )
