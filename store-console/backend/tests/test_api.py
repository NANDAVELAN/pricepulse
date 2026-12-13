import json
import sys
import uuid
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

# Allow running pytest from repo root or store-console
STORE_CONSOLE_DIR = Path(__file__).resolve().parents[2]
if str(STORE_CONSOLE_DIR) not in sys.path:
    sys.path.insert(0, str(STORE_CONSOLE_DIR))

from backend import main  # noqa: E402
from backend.config import settings  # noqa: E402
from backend.main import app, mock_service  # noqa: E402
from backend.services.llm_chat_service import _build_provider_specs, validate_readonly_sql  # noqa: E402


client = TestClient(app)


def setup_function():
    settings.data_mode = "mock"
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
        "event_ts": "2026-12-06T01:55:00.000Z",
        "billed_at_local": "2026-12-06T07:25:00+05:30",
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
    assert ev["event_ts"] == payload["event_ts"]
    assert ev["billed_at_local"] == payload["billed_at_local"]
    assert ev["payment_status"] == "PAID"
    assert ev["gst_rate_pct"] == 5.0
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
    ]:
        with pytest.raises(ValueError):
            validate_readonly_sql(bad)


def test_provider_order_hf_primary_openrouter_fallback():
    specs = _build_provider_specs()
    assert [s.name for s in specs] == ["huggingface", "openrouter"]
    assert "router.huggingface.co" in specs[0].endpoint
    assert "openrouter.ai" in specs[1].endpoint


class FakeRedshift:
    """Answers the store, inventory and order-count queries; every other query returns no rows."""

    def execute_statement(self, Sql, **_):
        return {"Id": Sql}

    def describe_statement(self, Id):
        return {"Status": "FINISHED", "HasResultSet": True}

    def get_statement_result(self, Id):
        rows = []
        if "gold_dim_stores" in Id:
            rows = [{"store_sk": 1, "store_id": "S001", "store_name": "PricePulse Anna Nagar", "city": "Chennai"}]
        elif "latest_comp" in Id:
            base = {"category": "Dairy", "supplier_name": "Sup", "reorder_point": 5, "competitor_price": "50.00"}
            rows = [
                {**base, "product_id": "A", "product_name": "Milk", "sku": "SKU-A", "stock_qty": 7, "unit_cost": "20.10", "list_price": "33.33"},
                {**base, "product_id": "B", "product_name": "Curd", "sku": "SKU-B", "stock_qty": 100, "unit_cost": "10.00", "list_price": "19.99"},
                {**base, "product_id": "C", "product_name": "Ghee", "sku": "SKU-C", "stock_qty": 0, "unit_cost": "90.00", "list_price": "99.00"},
            ]
        elif "AS total_orders" in Id:
            rows = [{"total_orders": 123}]
        cols = list(rows[0]) if rows else []
        return {
            "ColumnMetadata": [{"name": c} for c in cols],
            "Records": [[{"longValue" if isinstance(r[c], int) else "stringValue": r[c]} for c in cols] for r in rows],
        }


class FakeSns:
    def __init__(self):
        self.published = []
        self.fail = False

    def publish(self, **kwargs):
        if self.fail:
            raise ClientError({"Error": {"Code": "AuthorizationError", "Message": "denied"}}, "Publish")
        self.published.append(kwargs)
        return {"MessageId": "m1"}


@pytest.fixture
def aws_sns(monkeypatch):
    sns = FakeSns()
    fakes = {"redshift-data": FakeRedshift(), "sns": sns}
    monkeypatch.setattr(boto3, "client", lambda name, **_: fakes[name])
    monkeypatch.setattr(main, "aws_service", None)
    monkeypatch.setattr(settings, "data_mode", "aws")
    monkeypatch.setattr(settings, "sns_topic_arn", "arn:aws:sns:us-east-1:000000000000:test-topic")
    return sns


def test_aws_bill_is_published_to_sns(aws_sns):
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

    # 3 x 33.33 + 3 x 19.99 = 159.96; less 10% = 143.96; plus 5% GST = 151.16; rounds to 151
    assert (ev["subtotal_amt"], ev["discount_amt"], ev["taxable_amt"]) == (159.96, 16.0, 143.96)
    assert (ev["gst_amt"], ev["round_off_amt"], ev["total_amt"]) == (7.2, -0.16, 151.0)
    assert round(sum(l["line_net_amt"] for l in ev["lines"]), 2) == 151.0
    assert [(l["product_id"], l["qty"], l["unit_cost"]) for l in ev["lines"]] == [("A", 3, 20.1), ("B", 3, 10.0)]
    assert ev["lines"][0]["inventory_effect"] == {
        "qty_deducted": 3, "prev_stock_qty": 7, "new_stock_qty": 4, "reorder_level": 5, "stock_status": "Low",
    }

    assert ev["event_id"] != browser_id
    assert uuid.UUID(ev["event_id"]).version == 4
    assert ev["invoice_id"] == f"INV-S001-000124-{ev['event_id'][:6].upper()}"
    assert body["next_invoice_id"] == "INV-S001-000124"
    assert body["low_stock_count"] == 2  # Ghee was already out, Milk is now low

    (msg,) = aws_sns.published
    assert msg["TopicArn"] == settings.sns_topic_arn
    assert json.loads(msg["Message"]) == ev
    assert msg["MessageAttributes"] == {
        "event_type": {"DataType": "String", "StringValue": "POS_BILL_COMPLETED"},
        "store_id": {"DataType": "String", "StringValue": "S001"},
        "low_stock_count": {"DataType": "Number", "StringValue": "1"},
    }

    # Redshift's order count has not moved, but the next bill must still get its own invoice number
    again = client.post("/api/stores/S001/bills", json=payload).json()
    assert again["event"]["invoice_id"] != ev["invoice_id"]


@pytest.mark.parametrize("line", [{"product_id": "A", "qty": 8}, {"product_id": "NOPE", "qty": 1}])
def test_aws_bill_rejected_without_publishing(aws_sns, line):
    r = client.post("/api/stores/S001/bills", json={"lines": [line]})
    assert r.status_code == 400
    assert aws_sns.published == []


def test_aws_bill_without_topic_returns_503(aws_sns, monkeypatch):
    monkeypatch.setattr(settings, "sns_topic_arn", "")
    r = client.post("/api/stores/S001/bills", json={"lines": [{"product_id": "A", "qty": 1}]})
    assert r.status_code == 503
    assert "SNS_TOPIC_ARN" in r.json()["detail"]


def test_aws_bill_publish_failure_returns_502(aws_sns):
    aws_sns.fail = True
    r = client.post("/api/stores/S001/bills", json={"lines": [{"product_id": "A", "qty": 1}]})
    assert r.status_code == 502
