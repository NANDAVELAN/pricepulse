import importlib.util
import io
from datetime import datetime, timezone
from decimal import Decimal
import json
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from types import SimpleNamespace

import boto3
import httpx
import jwt
import pytest
from botocore.exceptions import ClientError, NoCredentialsError
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient

# Allow running pytest from repo root or store-console
STORE_CONSOLE_DIR = Path(__file__).resolve().parents[2]
if str(STORE_CONSOLE_DIR) not in sys.path:
    sys.path.insert(0, str(STORE_CONSOLE_DIR))

from backend import auth, main  # noqa: E402
from backend.config import settings  # noqa: E402
from backend.main import app, mock_service  # noqa: E402
from backend.services import llm_chat_service, price_crawler, price_sync, redshift_client  # noqa: E402
from backend.services.llm_chat_service import _build_provider_specs, validate_readonly_sql  # noqa: E402


client = TestClient(app)
REAL_CRAWL = price_crawler.crawl


def setup_function():
    settings.data_mode = "mock"
    settings.cognito_user_pool_id = settings.cognito_client_id = settings.bedrock_model_id = ""
    mock_service.reset()


def test_health_and_stores():
    r = client.get("/api/health")
    assert r.status_code == 200
    assert r.json()["data_mode"] == "mock"

    r = client.get("/api/stores")
    assert r.status_code == 200
    data = r.json()
    assert data["mode"] == "mock"
    assert [s["store_id"] for s in data["stores"]] == ["S001", "S002", "S003", "S004"]


def test_overview_and_inventory_and_sales():
    ov = client.get("/api/stores/S001/overview")
    assert ov.status_code == 200
    ov_data = ov.json()
    assert ov_data["store"]["name"] == "Anna Nagar"
    assert len(ov_data["hourly_sales"]) == 15
    assert ov_data["hourly_sales"][9]["today"] is not None
    assert ov_data["hourly_sales"][10]["today"] is None
    assert len(ov_data["top_sold"]) == 6

    inv = client.get("/api/stores/S001/inventory")
    assert inv.status_code == 200
    inv_data = inv.json()
    assert inv_data["kpis"]["active_skus"] == 18
    assert len(inv_data["items"]) == 18

    inv_low = client.get("/api/stores/S001/inventory", params={"status": "Low"})
    assert inv_low.status_code == 200
    assert all(item["stock_status"] in ("Low", "Out") for item in inv_low.json()["items"])

    for period in ("week", "month", "quarter", "year"):
        s = client.get("/api/stores/S001/sales", params={"period": period})
        assert s.status_code == 200
        s_data = s.json()
        assert s_data["period"] == period
        assert len(s_data["bars"]) > 0
        assert len(s_data["products_sold"]) > 0


def test_bill_checkout_reconciliation_and_stock_effect():
    inv_before = client.get("/api/stores/S001/inventory").json()
    by_id = {i["product_id"]: i for i in inv_before["items"]}
    # Pick 3 items: p5 (Curd, stock 12, reorder 25 -> Low), p1 (Bananas), p10 (Sunflower Oil, stock 8 -> let's buy all 8 to trigger Out!)
    p1_prev = by_id["p1"]["stock_qty"]
    p5_prev = by_id["p5"]["stock_qty"]
    p10_prev = by_id["p10"]["stock_qty"]

    payload = {
        "event_id": "11111111-2222-4333-8444-555555555555",
        "event_ts": "not a date",
        "payment_mode": "Card",
        "discount_pct": 13,
        "lines": [
            {"product_id": "p1", "qty": 3},
            {"product_id": "p5", "qty": 2},
            {"product_id": "p10", "qty": p10_prev},
        ],
    }
    resp = client.post("/api/stores/S001/bills", json=payload)
    assert resp.status_code == 200
    body = resp.json()
    ev = body["event"]

    assert ev["event_type"] == "POS_BILL_COMPLETED"
    assert ev["event_id"] == payload["event_id"]
    # The server clock is used, never the browser's
    assert abs((datetime.now(timezone.utc) - datetime.fromisoformat(ev["event_ts"])).total_seconds()) < 60
    assert ev["payment_status"] == "PAID"
    assert {l["gst_rate_pct"] for l in ev["lines"]} == {5.0}
    assert ev["line_count"] == 3
    assert ev["item_count"] == 3 + 2 + p10_prev
    assert round(ev["subtotal_amt"] - ev["discount_amt"], 2) == ev["taxable_amt"]

    lines = ev["lines"]
    assert [l["line_item_seq"] for l in lines] == [1, 2, 3]
    assert round(sum(l["line_subtotal_amt"] for l in lines), 2) == ev["subtotal_amt"]
    assert round(sum(l["line_discount_amt"] for l in lines), 2) == ev["discount_amt"]
    assert round(sum(l["line_taxable_amt"] for l in lines), 2) == ev["taxable_amt"]
    assert round(sum(l["line_gst_amt"] for l in lines), 2) == ev["gst_amt"]
    assert round(sum(l["line_round_off_amt"] for l in lines), 2) == ev["round_off_amt"]
    assert round(sum(l["line_net_amt"] for l in lines), 2) == ev["total_amt"]

    assert lines[0]["inventory_effect"]["prev_stock_qty"] == p1_prev
    assert lines[0]["inventory_effect"]["new_stock_qty"] == p1_prev - 3
    assert lines[1]["inventory_effect"]["prev_stock_qty"] == p5_prev
    assert lines[1]["inventory_effect"]["new_stock_qty"] == p5_prev - 2
    assert lines[2]["inventory_effect"]["new_stock_qty"] == 0
    assert lines[2]["inventory_effect"]["stock_status"] == "Out"

    # Attempting to buy p10 again fails with 400
    fail_resp = client.post(
        "/api/stores/S001/bills",
        json={"payment_mode": "UPI", "discount_pct": 0, "lines": [{"product_id": "p10", "qty": 1}]},
    )
    assert fail_resp.status_code == 400


def test_chat_endpoint():
    r = client.post("/api/chat", json={"store_id": "S001", "question": "What should I reorder?"})
    assert r.status_code == 200
    data = r.json()
    assert data["mode"] == "mock"
    assert "reorder" in data["answer"].lower() or "out of stock" in data["answer"].lower()


def test_readonly_sql_validator():
    ok_sql = validate_readonly_sql("SELECT store_id, COUNT(*) FROM gold.gold_fact_orders GROUP BY 1;")
    assert "LIMIT 100" in ok_sql

    with_sql = validate_readonly_sql("WITH x AS (SELECT 1) SELECT * FROM x LIMIT 5")
    assert with_sql.endswith("LIMIT 5")

    for bad in [
        "DELETE FROM gold.gold_fact_orders",
        "SELECT 1; DROP TABLE gold.gold_dim_stores",
        "UPDATE gold.gold_dim_products SET list_price = 0",
        "COPY gold.gold_fact_sales FROM 's3://x'",
        "SELECT pg_terminate_backend(123)",
        "SELECT * FROM pg_user",
        "SELECT * FROM svv_tables LIMIT 5",
    ]:
        with pytest.raises(ValueError):
            validate_readonly_sql(bad)


@pytest.mark.parametrize("bad", [
    "SELECT customer_name FROM gold.gold_dim_customers",
    'SELECT c."Customer_Name" FROM gold.gold_dim_customers c',
    "SELECT * FROM gold.gold_dim_customers",
    "SELECT DISTINCT * FROM gold.gold_dim_customers LIMIT 5",
    "SELECT TOP 5 * FROM gold.gold_dim_customers",
    "SELECT c.* FROM gold.gold_dim_customers c",
    "SELECT o.order_id, c . * FROM gold.gold_fact_orders o JOIN gold.gold_dim_customers c ON c.customer_sk = o.customer_sk",
    "SELECT 1, * FROM gold.gold_dim_customers",
    "WITH c AS (SELECT * FROM gold.gold_dim_customers) SELECT customer_id FROM c",
    "SELECT x.c3 FROM gold.gold_dim_customers AS x (c1, c2, c3)",
])
def test_chat_cannot_read_customer_names(bad):
    with pytest.raises(ValueError, match="customer"):
        validate_readonly_sql(bad)


def test_chat_can_still_analyse_customers():
    for ok in [
        "SELECT customer_segment, COUNT(*) FROM gold.gold_dim_customers GROUP BY 1",
        "SELECT c.city, SUM(s.quantity * s.unit_price) FROM gold.gold_fact_sales s JOIN gold.gold_dim_customers c USING (customer_sk) GROUP BY 1",
        "SELECT * FROM gold.gold_fact_orders",
    ]:
        assert validate_readonly_sql(ok)
    assert "customer_name" not in llm_chat_service.REDSHIFT_SCHEMA_DOC


def test_provider_order_hf_primary_openrouter_fallback():
    specs = _build_provider_specs()
    assert [s.name for s in specs] == ["huggingface", "openrouter"]
    assert "router.huggingface.co" in specs[0].endpoint
    assert "openrouter.ai" in specs[1].endpoint


class FakeRedshift:
    """Answers the store, inventory, order-count and category queries; every other query returns no rows."""

    def __init__(self):
        self.queries, self.parameters, self.cancelled = [], [], []
        self.status = "FINISHED"

    def execute_statement(self, Sql, Parameters=(), **_):
        self.queries.append(Sql)
        self.parameters.append({p["name"]: p["value"] for p in Parameters})
        return {"Id": Sql}

    def describe_statement(self, Id):
        return {"Status": self.status, "HasResultSet": True, "Error": "ERROR: permission denied for relation gold_dim_stores"}

    def cancel_statement(self, Id):
        self.cancelled.append(Id)
        raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "no"}}, "CancelStatement")

    def get_statement_result(self, Id):
        rows = []
        if "gold_dim_stores" in Id:
            rows = [{"store_sk": 1, "store_id": "S001", "store_name": "PricePulse Anna Nagar", "city": "Chennai"}]
        elif "latest_comp" in Id:
            base = {"category": "Dairy", "supplier_name": "Sup", "reorder_point": 5, "competitor_price": "50.00"}
            rows = [
                {**base, "product_id": "A", "product_name": "Milk", "sku": "SKU-A", "stock_qty": 7, "unit_cost": "20.10", "list_price": "33.33", "tax_rate": "0.1800"},
                {**base, "product_id": "B", "product_name": "Curd", "sku": "SKU-B", "stock_qty": 100, "unit_cost": "10.00", "list_price": "19.99", "tax_rate": "0.0500"},
                {**base, "product_id": "C", "product_name": "Ghee", "sku": "SKU-C", "stock_qty": 0, "unit_cost": "90.00", "list_price": "99.00", "tax_rate": "0.0000"},
            ]
        elif "AS total_orders" in Id:
            rows = [{"total_orders": 123}]
        elif "AS products_cnt" in Id:
            rows = [
                {"category": "Dairy", "units": 90, "rev": "900.00", "products_cnt": 40},
                {"category": "Bakery", "units": 10, "rev": "100.00", "products_cnt": 11},
            ]
        cols = list(rows[0]) if rows else []
        return {
            "ColumnMetadata": [{"name": c} for c in cols],
            "Records": [[{"longValue" if isinstance(r[c], int) else "stringValue": r[c]} for c in cols] for r in rows],
        }


class FakeSts:
    def __init__(self):
        self.fail = False

    def assume_role(self, **_):
        if self.fail:
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "arn:aws:iam::<account>:role/x"}}, "AssumeRole")
        return {"Credentials": {"AccessKeyId": "chat", "SecretAccessKey": "s", "SessionToken": "t"}}


class FakeFirehose:
    def __init__(self):
        self.records = []
        self.fail = False

    def put_record(self, **kwargs):
        if self.fail:
            raise ClientError({"Error": {"Code": "ServiceUnavailableException", "Message": "slow down"}}, "PutRecord")
        self.records.append(kwargs)
        return {"RecordId": "r1", "Encrypted": False}


@pytest.fixture
def aws_fake(monkeypatch):
    fake = FakeFirehose()
    fake.redshift = FakeRedshift()
    fake.chat_redshift, fake.sts = FakeRedshift(), FakeSts()
    fake.services = {"redshift-data": fake.redshift, "firehose": fake, "sts": fake.sts}

    def make_client(name, aws_access_key_id=None, **_):
        return fake.chat_redshift if aws_access_key_id == "chat" else fake.services[name]

    monkeypatch.setattr(boto3, "client", make_client)
    monkeypatch.setattr(settings, "chat_role_arn", "test-chat-role")
    monkeypatch.setattr(main, "aws_service", None)
    monkeypatch.setattr(settings, "data_mode", "aws")
    monkeypatch.setattr(settings, "firehose_stream_name", "test-stream")
    return fake


def test_aws_bill_is_sent_to_firehose(aws_fake):
    browser_id = "11111111-2222-4333-8444-555555555555"
    payload = {
        "event_id": browser_id,
        "payment_mode": "UPI",
        "discount_pct": 10,
        "lines": [{"product_id": "A", "qty": 2}, {"product_id": "B", "qty": 3}, {"product_id": "A", "qty": 1}],
    }
    r = client.post("/api/stores/S001/bills", json=payload)
    assert r.status_code == 200
    body = r.json()
    ev = body["event"]

    # Milk: 99.99 less 10.00 = 89.99, 18% GST = 16.20. Curd: 59.97 less 6.00 = 53.97, 5% GST = 2.70
    assert (ev["subtotal_amt"], ev["discount_amt"], ev["taxable_amt"]) == (159.96, 16.0, 143.96)
    assert [(l["gst_rate_pct"], l["line_gst_amt"]) for l in ev["lines"]] == [(18.0, 16.2), (5.0, 2.7)]
    assert (ev["gst_amt"], ev["round_off_amt"], ev["total_amt"]) == (18.9, 0.14, 163.0)
    assert round(sum(l["line_net_amt"] for l in ev["lines"]), 2) == 163.0
    assert [(l["product_id"], l["qty"], l["unit_cost"]) for l in ev["lines"]] == [("A", 3, 20.1), ("B", 3, 10.0)]
    assert ev["lines"][0]["inventory_effect"] == {
        "qty_deducted": 3, "prev_stock_qty": 7, "new_stock_qty": 4, "reorder_level": 5, "stock_status": "Low",
    }

    assert ev["event_id"] == browser_id
    assert ev["invoice_id"] == "INV-S001-000124-111111"
    assert body["next_invoice_id"] == "INV-S001-000124"
    assert body["low_stock_count"] == 2  # Ghee was already out, Milk is now low

    (rec,) = aws_fake.records
    assert rec["DeliveryStreamName"] == "test-stream"
    data = rec["Record"]["Data"]
    assert data.endswith(b"\n") and data.count(b"\n") == 1  # exactly one bill per line
    assert json.loads(data) == ev

    # A retry of the same cart keeps its id, so the loader stores it once
    retry = client.post("/api/stores/S001/bills", json=payload).json()["event"]
    assert (retry["event_id"], retry["invoice_id"]) == (ev["event_id"], ev["invoice_id"])

    # Redshift's order count has not moved, but a different bill still gets its own invoice number
    other = client.post("/api/stores/S001/bills", json={**payload, "event_id": None}).json()["event"]
    assert uuid.UUID(other["event_id"]).version == 4
    assert other["invoice_id"] != ev["invoice_id"]

    # Anything that is not a UUID is refused
    assert client.post("/api/stores/S001/bills", json={**payload, "event_id": "../x"}).status_code == 422


def test_aws_inventory_and_low_stock_skip_inactive_products(aws_fake):
    client.get("/api/stores/S001/overview")
    client.get("/api/stores/S001/inventory")
    stock_queries = [q for q in aws_fake.redshift.queries if "latest_inv" in q]
    assert len(stock_queries) == 2
    assert all("p.is_active" in q for q in stock_queries)


def test_aws_screens_include_pos_bills(aws_fake):
    for path in ("overview", "inventory", "sales"):
        assert client.get(f"/api/stores/S001/{path}").status_code == 200
    queries = [q for q in aws_fake.redshift.queries if "gold_fact_orders" in q or "gold_fact_inventory" in q]
    assert len(queries) == 11
    assert all("gold_fact_pos_bill" in q for q in queries)
    assert all("b.event_ts > i.snapshot_timestamp" in q for q in queries if "latest_inv" in q)

    # The bill count behind invoice numbers must not move, or a retried bill would get a second invoice number
    (kpis,) = [q for q in queries if "AS total_orders" in q]
    seq = kpis[kpis.index("COUNT(*) AS total_orders"):]
    assert "gold_fact_pos_bills" not in seq


def test_aws_sales_counts_every_product_sold(aws_fake):
    kpis = client.get("/api/stores/S001/sales").json()["kpis"]
    assert kpis["products_sold_count"] == 51
    assert kpis["units_sold"] == 100


def test_aws_connection_error_tells_user_to_log_in(aws_fake, monkeypatch):
    def expired(**_):
        raise NoCredentialsError()

    monkeypatch.setattr(aws_fake.redshift, "execute_statement", expired)
    r = client.get("/api/stores")
    assert r.status_code == 503
    assert "aws login" in r.json()["detail"]


def _fake_llm(monkeypatch, handler):
    real_client = httpx.Client
    monkeypatch.setattr(
        llm_chat_service.httpx, "Client", lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw)
    )
    monkeypatch.setattr(settings, "hf_token", "test-key")
    monkeypatch.setattr(settings, "openrouter_api_key", "")


def test_aws_chat_runs_query_and_caps_rows(aws_fake, monkeypatch):
    many = [[{"longValue": n}] for n in range(1000)]
    real_result = aws_fake.chat_redshift.get_statement_result
    pages = []

    def result(Id, **kw):
        if "gold_fact_returns LIMIT 300000" not in Id:
            return real_result(Id)
        pages.append(kw)
        return {"ColumnMetadata": [{"name": "n"}], "Records": many, "NextToken": "more" if len(pages) < 3 else None}

    monkeypatch.setattr(aws_fake.chat_redshift, "get_statement_result", result)
    sent = []

    def handler(request):
        sent.append(json.loads(request.content))
        if len(sent) == 1:
            sql = "SELECT n FROM gold.gold_fact_returns LIMIT 300000"
            call = {"id": "1", "type": "function", "function": {"name": "run_redshift_query", "arguments": json.dumps({"sql": sql})}}
            return httpx.Response(200, json={"choices": [{"message": {"content": "", "tool_calls": [call]}}]})
        return httpx.Response(200, json={"choices": [{"message": {"content": "Done."}}]})

    _fake_llm(monkeypatch, handler)
    r = client.post("/api/chat", json={"store_id": "S001", "question": "Returns?"}).json()
    assert r["answer"] == "Done."
    assert json.loads(sent[1]["messages"][-1]["content"])["row_count"] == 100
    assert len(pages) == 1


class FakeBedrock:
    def __init__(self, replies):
        self.replies, self.sent = list(replies), []

    def converse(self, **kw):
        self.sent.append(json.loads(json.dumps(kw)))
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return {"output": {"message": {"role": "assistant", "content": reply}}}


def _use_bedrock(monkeypatch, aws_fake, replies):
    bedrock = FakeBedrock(replies)
    aws_fake.services["bedrock-runtime"] = bedrock
    monkeypatch.setattr(settings, "bedrock_model_id", "test-model")
    monkeypatch.setattr(settings, "llm_provider_order", "bedrock,huggingface,openrouter")
    return bedrock


def test_aws_chat_uses_bedrock_and_blocks_writes(aws_fake, monkeypatch):
    def call(n, sql):
        return [{"toolUse": {"toolUseId": n, "name": "run_redshift_query", "input": {"sql": sql}}}]

    bedrock = _use_bedrock(monkeypatch, aws_fake, [
        call("1", "DELETE FROM gold.gold_dim_stores"),
        call("2", "SELECT store_id FROM gold.gold_dim_stores LIMIT 5"),
        [{"text": "<thinking>secret</thinking>\nDone."}],
    ])
    _fake_llm(monkeypatch, lambda request: pytest.fail("Hugging Face must not be called"))
    history = [{"role": r, "content": c} for r, c in [("assistant", "Hi"), ("user", "A"), ("user", "B"), ("assistant", "C")]]
    r = client.post("/api/chat", json={"store_id": "S001", "question": "Stores?", "history": history}).json()

    assert r["answer"] == "Done."
    assert r["context_sources"].startswith("Amazon Bedrock (test-model)")
    assert [m["role"] for m in bedrock.sent[0]["messages"]] == ["user", "assistant", "user"]
    assert "Only read-only" in bedrock.sent[1]["messages"][-1]["content"][0]["toolResult"]["content"][0]["text"]
    assert "row_count" in bedrock.sent[2]["messages"][-1]["content"][0]["toolResult"]["content"][0]["text"]
    assert not any("DELETE" in q for q in aws_fake.redshift.queries + aws_fake.chat_redshift.queries)


CHAT_SQL = "SELECT store_id FROM gold.gold_dim_stores LIMIT 5"


def _ask_chat_to_run_sql(monkeypatch, aws_fake):
    """Returns what the LLM got back for its query."""
    bedrock = _use_bedrock(monkeypatch, aws_fake, [
        [{"toolUse": {"toolUseId": "1", "name": "run_redshift_query", "input": {"sql": CHAT_SQL}}}],
        [{"text": "Done."}],
    ])
    assert client.post("/api/chat", json={"store_id": "S001", "question": "Stores?"}).json()["answer"] == "Done."
    return json.loads(bedrock.sent[1]["messages"][-1]["content"][0]["toolResult"]["content"][0]["text"])


def test_chat_sql_runs_with_the_read_only_login(aws_fake, monkeypatch):
    assert _ask_chat_to_run_sql(monkeypatch, aws_fake)["row_count"] == 1
    assert aws_fake.chat_redshift.queries == [CHAT_SQL]
    assert CHAT_SQL not in aws_fake.redshift.queries


@pytest.mark.parametrize("problem", ["not set", "refused"])
def test_chat_sql_never_falls_back_to_the_app_login(aws_fake, monkeypatch, problem):
    if problem == "not set":
        monkeypatch.setattr(settings, "chat_role_arn", "")
    else:
        aws_fake.sts.fail = True
    error = _ask_chat_to_run_sql(monkeypatch, aws_fake)["error"]
    assert "read-only login" in error and "arn:" not in error  # the LLM is outside the project
    assert CHAT_SQL not in aws_fake.redshift.queries


def test_aws_chat_falls_back_when_bedrock_fails(aws_fake, monkeypatch):
    _use_bedrock(monkeypatch, aws_fake, [RuntimeError("AccessDenied")])
    _fake_llm(monkeypatch, lambda request: httpx.Response(200, json={"choices": [{"message": {"content": "From HF."}}]}))
    r = client.post("/api/chat", json={"store_id": "S001", "question": "Hi?"}).json()
    assert r["answer"] == "From HF."


def test_aws_chat_stops_at_total_time_limit(aws_fake, monkeypatch):
    calls = []

    def handler(request):
        calls.append(request)
        raise httpx.ReadTimeout("slow")

    _fake_llm(monkeypatch, handler)
    monkeypatch.setattr(settings, "hf_fallback_models", "m2,m3")
    monkeypatch.setattr(llm_chat_service, "CHAT_TOTAL_SECONDS", 0, raising=False)
    r = client.post("/api/chat", json={"store_id": "S001", "question": "How is the store doing?"})
    assert r.status_code == 200
    assert calls == []
    assert "Anna Nagar" in r.json()["answer"]


@pytest.mark.parametrize("line", [{"product_id": "A", "qty": 8}, {"product_id": "NOPE", "qty": 1}])
def test_aws_bill_rejected_without_publishing(aws_fake, line):
    r = client.post("/api/stores/S001/bills", json={"lines": [line]})
    assert r.status_code == 400
    assert aws_fake.records == []


def test_aws_bill_without_stream_returns_503(aws_fake, monkeypatch):
    monkeypatch.setattr(settings, "firehose_stream_name", "")
    r = client.post("/api/stores/S001/bills", json={"lines": [{"product_id": "A", "qty": 1}]})
    assert r.status_code == 503
    assert "FIREHOSE_STREAM_NAME" in r.json()["detail"]
    assert aws_fake.records == []


def test_aws_bill_publish_failure_returns_502(aws_fake):
    aws_fake.fail = True
    r = client.post("/api/stores/S001/bills", json={"lines": [{"product_id": "A", "qty": 1}]})
    assert r.status_code == 502


def test_a_failed_query_does_not_ask_for_a_new_login(aws_fake):
    aws_fake.redshift.status = "FAILED"
    r = client.get("/api/stores")
    assert r.status_code == 503
    assert "database" in r.json()["detail"] and "login" not in r.json()["detail"]
    assert "permission denied" not in r.text  # the details are only in the log


def test_a_slow_query_is_cancelled_and_says_so(aws_fake, monkeypatch):
    aws_fake.redshift.status = "STARTED"
    clock = iter(range(0, 10_000, 50))
    monkeypatch.setattr(redshift_client, "time", SimpleNamespace(monotonic=lambda: next(clock), sleep=lambda _: None))
    r = client.get("/api/stores")
    assert r.status_code == 504  # also when the cancel itself fails, as in this fake
    assert "too long" in r.json()["detail"] and "login" not in r.json()["detail"]
    assert aws_fake.redshift.cancelled == aws_fake.redshift.queries


def test_an_expired_login_still_says_so(aws_fake, monkeypatch):
    def expired(**_):
        raise NoCredentialsError()

    monkeypatch.setattr(aws_fake.redshift, "execute_statement", expired)
    r = client.get("/api/stores")
    assert r.status_code == 503 and "aws login" in r.json()["detail"]


class FakeS3:
    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self):
        self.files = {}

    def put_object(self, Key, Body, **_):
        self.files[Key] = Body

    def get_object(self, Key, **_):
        if Key not in self.files:
            raise self.exceptions.NoSuchKey()
        return {"Body": io.BytesIO(self.files[Key])}


@pytest.fixture
def price_sync_aws(aws_fake, monkeypatch):
    aws_fake.s3, aws_fake.sent = FakeS3(), []
    fake_sqs = type("FakeSqs", (), {"send_message": lambda _, **kw: aws_fake.sent.append(kw)})()
    fakes = {"redshift-data": aws_fake.redshift, "s3": aws_fake.s3, "sqs": fake_sqs}
    monkeypatch.setattr(boto3, "client", lambda name, **_: fakes[name])
    monkeypatch.setattr(settings, "price_sync_queue_url", "https://sqs.test/pricepulse-price-sync-q")
    monkeypatch.setattr(price_crawler, "crawl", lambda links, on_progress: on_progress(len(links)) or {"PRD000001": Decimal("97")})
    return aws_fake


def test_price_sync_starts_once_then_can_be_undone_once(price_sync_aws):
    url = "/api/stores/S001/price-sync"
    assert client.get(url).json() is None
    assert client.post("/api/stores/NOPE/price-sync").status_code == 404

    started = client.post(url)
    assert started.status_code == 202
    assert price_sync_aws.sent[0]["QueueUrl"] == "https://sqs.test/pricepulse-price-sync-q"
    sent = json.loads(price_sync_aws.sent[0]["MessageBody"])
    assert sent["sync_id"] == started.json()["sync_id"] and sent["prices"] == {"PRD000001": "97"}
    assert client.get(url).json()["checked"] == 50
    assert client.post(url).status_code == 409
    assert client.post(url + "/undo").status_code == 409
    assert len(price_sync_aws.sent) == 1

    (key,) = price_sync_aws.s3.files
    price_sync_aws.s3.files[key] = json.dumps({**started.json(), "status": "DONE", "changed": 2}).encode()
    assert client.get(url).json()["status"] == "DONE"
    assert client.post(url + "/undo").json()["undone"] is True
    assert "UNDO-" in price_sync_aws.redshift.queries[-1]
    assert client.post(url + "/undo").status_code == 409


EIGHT_PM_UTC = datetime(2026, 12, 14, 20, 0, tzinfo=timezone.utc)  # the next day in India


def test_undo_uses_the_indian_date(price_sync_aws, monkeypatch):
    url = "/api/stores/S001/price-sync"
    started = client.post(url).json()
    (key,) = price_sync_aws.s3.files
    price_sync_aws.s3.files[key] = json.dumps({**started, "status": "DONE", "changed": 2}).encode()
    monkeypatch.setattr(price_sync, "datetime", type("Clock", (datetime,), {"now": classmethod(lambda cls, tz=None: EIGHT_PM_UTC.astimezone(tz))}))
    client.post(url + "/undo")
    sent = price_sync_aws.redshift.parameters[-1]
    assert (sent.get("date_sk"), sent.get("day")) == ("20261215", "2026-12-15")


def test_price_sync_that_never_finished_can_be_restarted(price_sync_aws):
    url = "/api/stores/S001/price-sync"
    started = client.post(url).json()
    (key,) = price_sync_aws.s3.files
    price_sync_aws.s3.files[key] = json.dumps({**started, "started_at": "2026-01-01T00:00:00Z"}).encode()
    assert client.get(url).json()["status"] == "FAILED"
    assert client.post(url).status_code == 202


def test_refused_crawl_fails_the_sync_and_never_reaches_the_queue(price_sync_aws, monkeypatch):
    def refuse(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 403, "Forbidden", {}, None)

    monkeypatch.setattr(price_crawler, "crawl", REAL_CRAWL)
    monkeypatch.setattr(urllib.request, "urlopen", refuse)
    with pytest.raises(RuntimeError):  # the test client re-raises what the server would only log
        client.post("/api/stores/S001/price-sync")
    status = client.get("/api/stores/S001/price-sync").json()
    assert status["status"] == "FAILED" and "403" in status["error"]
    assert price_sync_aws.sent == []


def test_price_sync_without_a_queue_url_is_refused_before_the_crawl(price_sync_aws, monkeypatch):
    monkeypatch.setattr(settings, "price_sync_queue_url", "")
    assert client.post("/api/stores/S001/price-sync").status_code == 503
    assert price_sync_aws.s3.files == {} and price_sync_aws.sent == []


def test_price_sync_needs_aws_mode():
    assert client.get("/api/stores/S001/price-sync").json() is None
    assert client.post("/api/stores/S001/price-sync").status_code == 400


@pytest.fixture
def sync_lambda(monkeypatch):
    for name in ("BRONZE_BUCKET", "REDSHIFT_WORKGROUP", "REDSHIFT_DATABASE"):
        monkeypatch.setenv(name, "test")
    monkeypatch.setattr(boto3, "client", lambda name, **_: None)
    path = STORE_CONSOLE_DIR.parent / "lambda_functions" / "pricepulse-price-sync" / "lambda_function.py"
    spec = importlib.util.spec_from_file_location("price_sync_lambda", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_sync_uses_the_indian_date_and_the_utc_time(sync_lambda, monkeypatch):
    sent = []
    monkeypatch.setattr(sync_lambda, "redshift", SimpleNamespace(batch_execute_statement=lambda Sqls, **_: sent.extend(Sqls) or {"Id": "1"}))
    monkeypatch.setattr(sync_lambda, "wait_for", lambda _: None)
    item = {"product_id": "P1", "competitor_price": 97, "old_price": 100, "new_price": 97, "reason": "Matched competitor"}
    sync_lambda.write_prices("S1-1", [item], {"P1": {"product_sk": 1, "store_sk": 2}}, EIGHT_PM_UTC)
    assert len(sent) == 2
    for sql in sent:
        assert "20261215, 1, 2" in sql and "'2026-12-14 20:00:00.000000', '2026-12-15'" in sql


@pytest.mark.parametrize(
    "price, opening, cost, competitor, expected, reason",
    [
        ("100", "100", "80", "98", "98.00", "Matched competitor"),
        ("100", "100", "80", "60", "95.00", "5% daily limit reached"),
        ("100", "100", "80", "150", "105.00", "5% daily limit reached"),
        ("95", "100", "80", "60", "95.00", "Already at the right price"),  # a second click cannot drop it again
        ("100", "100", "94", "60", "98.70", "Kept minimum margin"),
        ("33.33", "33.33", "20", "1", "31.67", "5% daily limit reached"),  # 31.6635 rounds up, so it stays within 5%
    ],
)
def test_price_rules(sync_lambda, price, opening, cost, competitor, expected, reason):
    new, why = sync_lambda.decide_price(*map(Decimal, (price, opening, cost, competitor)))
    assert (str(new), why) == (expected, reason)


@pytest.mark.parametrize(
    "best, competitor, expected, reason",
    [
        ("103", "100", "103.00", "Best profit price"),
        ("107", "99", "103.95", "Kept within 5% of competitor"),
        ("107", "110", "105.00", "5% daily limit reached"),
        ("107", "70", "95.00", "5% daily limit reached"),  # the competitor is far cheaper, so move down one step
        (None, "98", "98.00", "Matched competitor"),
    ],
)
def test_model_price_stays_inside_the_limits(sync_lambda, best, competitor, expected, reason):
    best = best and Decimal(best)
    new, why = sync_lambda.decide_price(Decimal("100"), Decimal("100"), Decimal("80"), Decimal(competitor), best)
    assert (str(new), why) == (expected, reason)


def test_model_price_has_the_most_profit_and_stays_in_the_range_seen(sync_lambda, monkeypatch):
    model = {"low": Decimal("0.9"), "high": Decimal("1.08"), "elasticity": {"A": Decimal("-5"), "B": Decimal("-2"), "C": Decimal("-0.5")}}
    monkeypatch.setattr(sync_lambda, "MODEL", model)
    prices = [sync_lambda.model_price(p, Decimal("100"), Decimal("80")) for p in "ABCD"]
    assert prices == [100, 108, 108, None]


def test_deployed_model_covers_every_product(sync_lambda):
    assert set(sync_lambda.MODEL["elasticity"]) == {link["product_id"] for link in price_crawler.read_links()}


def _competitor_page(**article):
    data = json.dumps({"articles": [{"id": "1", "productId": "P", "priceInPaisa": 3050, "limits": {"maxQty": 3}, **article}]}, separators=(",", ":"))
    return f"<script>self.__next_f.push([1,{json.dumps(data)}])</script>"


def test_read_price_only_accepts_the_exact_item():
    assert price_crawler.read_price(_competitor_page(), "P", "1") == Decimal("30.5")
    assert price_crawler.read_price(_competitor_page(), "P", "2") is None
    assert price_crawler.read_price(_competitor_page(limits={"maxQty": 0}), "P", "1") is None
    assert price_crawler.read_price("<html>new design</html>", "P", "1") is None


class FakeSyncWorld:
    """The S3 bucket, Redshift Data API and SNS topic as the price sync Lambda sees them."""

    def __init__(self, sync_lambda, monkeypatch):
        self.s3, self.sqls, self.statements, self.emails = FakeS3(), [], [], []
        self.fail_saving_done = False
        self.email_error = None
        world = self

        class Redshift:
            def batch_execute_statement(self, Sqls, StatementName, **_):
                world.sqls.extend(Sqls)
                world.statements.append({"Id": str(len(world.statements)), "StatementName": StatementName, "Status": "FINISHED"})
                return {"Id": world.statements[-1]["Id"]}

            def list_statements(self, StatementName, **_):
                return {"Statements": [st for st in world.statements if st["StatementName"].startswith(StatementName)]}

        class Sns:
            def publish(self, Subject, **_):
                if world.email_error:
                    raise world.email_error
                world.emails.append(Subject)

        real_put = self.s3.put_object

        def put_object(Key, Body, **kw):
            if self.fail_saving_done and json.loads(Body)["status"] == "DONE":
                self.fail_saving_done = False
                raise RuntimeError("Lambda stopped")
            real_put(Key=Key, Body=Body, **kw)

        self.s3.put_object = put_object
        self.rows = [
            {"product_id": f"PRD00000{n}", "product_sk": n, "store_sk": 9, "unit_cost": "80", "price": "100.00", "opening_price": "100.00", "list_price": "100"}
            for n in (1, 2)
        ]
        monkeypatch.setattr(sync_lambda, "query", lambda *_, **__: self.rows)
        monkeypatch.setitem(sync_lambda.MODEL, "elasticity", {})  # no model, so it matches the competitor
        monkeypatch.setattr(sync_lambda, "wait_for", lambda _: None)
        monkeypatch.setattr(sync_lambda, "s3", self.s3)
        monkeypatch.setattr(sync_lambda, "redshift", Redshift())
        monkeypatch.setattr(sync_lambda, "sns", Sns())
        monkeypatch.setattr(sync_lambda, "TOPIC_ARN", "arn:aws:sns:us-east-1:111122223333:pricepulse-price-sync-events")
        self.run = lambda message, tries=1: sync_lambda.lambda_handler(
            {"Records": [{"body": json.dumps(message), "attributes": {"ApproximateReceiveCount": str(tries)}}]}, None)

    def status(self, store_id="S001"):
        return json.loads(self.s3.files[f"pricepulse/price_sync/latest/{store_id}.json"])

    def app_started(self, message):
        """What the app saves before it sends the message."""
        self.s3.files[f"pricepulse/price_sync/latest/{message['store_id']}.json"] = json.dumps(
            {"store_id": message["store_id"], "sync_id": message["sync_id"], "status": "RUNNING", "started_at": message["started_at"]}).encode()


SYNC_MESSAGE = {"store_id": "S001", "sync_id": "S001-20261214120000", "started_at": "2026-12-14T12:00:00+00:00",
                "prices": {"PRD000001": "97", "OTHER": "5"}}


@pytest.fixture
def world(sync_lambda, monkeypatch):
    world = FakeSyncWorld(sync_lambda, monkeypatch)
    world.app_started(SYNC_MESSAGE)
    return world


def test_sync_keeps_price_when_product_is_missing_and_saves_the_rest(world):
    assert world.run(SYNC_MESSAGE) == {"changed": 1, "found": 1}
    status = world.status()
    assert [(i["new_price"], i["competitor_price"]) for i in status["items"]] == [(97.0, 97.0), (100.0, None)]
    assert status["status"] == "DONE" and "writing" not in status
    assert json.loads(world.s3.files["pricepulse/price_sync/runs/S001-20261214120000.json"]) == status
    assert len(world.sqls) == 2 and all("PRD000001" in q and "PRD000002" not in q for q in world.sqls)
    assert world.emails == ["PricePulse: prices synced for S001"]


def test_the_same_message_twice_is_stored_once(world):
    world.run(SYNC_MESSAGE)
    assert world.run(SYNC_MESSAGE) == {"skipped": "already finished"}
    assert len(world.sqls) == 2 and len(world.emails) == 1


def test_an_old_message_is_skipped_when_a_newer_sync_has_started(world):
    world.app_started({**SYNC_MESSAGE, "sync_id": "S001-20261214130000"})
    assert world.run(SYNC_MESSAGE) == {"skipped": "newer sync"}
    assert world.sqls == [] and world.status()["sync_id"] == "S001-20261214130000"


def test_a_retry_after_writing_does_not_insert_again_and_keeps_the_items_for_undo(world):
    world.fail_saving_done = True
    with pytest.raises(RuntimeError):
        world.run(SYNC_MESSAGE, tries=1)
    assert world.status()["status"] == "RUNNING" and len(world.sqls) == 2

    world.rows = []  # the prices in Redshift have moved, so deciding again would give different items
    assert world.run(SYNC_MESSAGE, tries=2) == {"changed": 1, "found": 1}
    status = world.status()
    assert status["status"] == "DONE" and status["changed"] == 1 and len(status["items"]) == 2
    assert len(world.sqls) == 2


@pytest.mark.parametrize("prices", [{}, {"PRD000001": "0"}, {"PRD000001": "NaN"}, {"PRD000001": "abc"}])
def test_unusable_prices_fail_at_once_without_a_retry(world, prices):
    assert "failed" in world.run({**SYNC_MESSAGE, "prices": prices})  # returning deletes the message
    status = world.status()
    assert status["status"] == "FAILED" and "No usable competitor prices" in status["error"]
    assert world.sqls == [] and world.emails == ["PricePulse: price sync failed for S001"]


def test_a_message_that_is_not_a_price_sync_is_dropped(world):
    assert world.run({**SYNC_MESSAGE, "sync_id": "S002-20261214120000"}) == {"skipped": "bad message"}
    assert world.status()["status"] == "RUNNING" and world.sqls == []


def test_a_temporary_error_is_retried_and_fails_only_on_the_last_try(world, sync_lambda, monkeypatch):
    def redshift_down(*_, **__):
        raise RuntimeError("Redshift: connection reset")

    monkeypatch.setattr(sync_lambda, "query", redshift_down)
    for tries in (1, 2):
        with pytest.raises(RuntimeError):
            world.run(SYNC_MESSAGE, tries=tries)
        assert world.status()["status"] == "RUNNING" and world.emails == []
    with pytest.raises(RuntimeError):  # SQS now moves the message to the dead-letter queue
        world.run(SYNC_MESSAGE, tries=3)
    assert world.status()["status"] == "FAILED" and "connection reset" in world.status()["error"]
    assert world.emails == ["PricePulse: price sync failed for S001"]


def test_a_failed_email_does_not_fail_the_sync(world):
    world.email_error = RuntimeError("SNS is down")
    assert world.run(SYNC_MESSAGE) == {"changed": 1, "found": 1}
    assert world.status()["status"] == "DONE"


def test_login_is_required_on_every_route_but_health(monkeypatch):
    monkeypatch.setattr(settings, "cognito_user_pool_id", "us-east-1_test")
    monkeypatch.setattr(settings, "cognito_client_id", "our-app")
    issuer = f"https://cognito-idp.{settings.aws_region}.amazonaws.com/us-east-1_test"
    ours, stranger = (rsa.generate_private_key(public_exponent=65537, key_size=2048) for _ in range(2))

    class Keys:
        def get_signing_key_from_jwt(self, token):
            jwt.get_unverified_header(token)  # fails on text that is not a token, like the real client
            return jwt.PyJWK.from_json(jwt.algorithms.RSAAlgorithm.to_jwk(ours.public_key()), algorithm="RS256")

    monkeypatch.setattr(auth, "_keys", lambda issuer: Keys())

    def status(key=ours, **changes):
        claims = {"iss": issuer, "client_id": "our-app", "token_use": "access", "exp": datetime.now(timezone.utc).timestamp() + 60}
        token = jwt.encode({**claims, **changes}, key, algorithm="RS256")
        return client.get("/api/stores", headers={"Authorization": f"Bearer {token}"}).status_code

    assert status() == 200
    assert status(key=stranger) == 401
    assert status(exp=1) == 401
    assert status(iss="https://example.com") == 401
    assert status(client_id="another-app") == 401
    assert status(token_use="id") == 401
    for header in ({}, {"Authorization": "Bearer"}, {"Authorization": "Bearer junk"}, {"Authorization": "Basic abc"}):
        assert client.get("/api/stores", headers=header).status_code == 401

    for route in app.routes:
        if route.path.startswith("/api/") and route.path != "/api/health":
            for method in route.methods:
                assert client.request(method, route.path.replace("{store_id}", "S001")).status_code == 401, route.path
    assert client.get("/api/health").json()["cognito_client_id"] == "our-app"
