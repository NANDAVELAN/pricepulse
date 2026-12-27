"""The Silver to Gold job on the Silver tables that the first job builds from small CSVs."""


def test_guests_and_returns_with_no_product_reach_gold(lake):
    lake.to_silver()
    lake.s2g.run_tables("all")
    assert {r.order_id for r in lake.gold("gold_fact_orders") if r.customer_sk == -1} == {"O2"}
    returns = {r.return_id: r.product_sk for r in lake.gold("gold_fact_returns")}
    assert returns["R2"] is not None  # one product in the order, so that product came back
    assert returns["R3"] is None  # two products in the order: the source does not say which one
    assert sum(r.line_amount for r in lake.gold("gold_fact_sales")) == 800
