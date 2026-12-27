"""The Silver to Gold job on the Silver tables that the first job builds from small CSVs."""

import pytest


def test_guests_and_returns_with_no_product_reach_gold(lake):
    lake.to_silver()
    lake.to_gold()
    assert {r.order_id for r in lake.gold("gold_fact_orders") if r.customer_sk == -1} == {"O2"}
    returns = {r.return_id: r.product_sk for r in lake.gold("gold_fact_returns")}
    assert returns["R2"] is not None  # one product in the order, so that product came back
    assert returns["R3"] is None  # two products in the order: the source does not say which one
    assert sum(r.line_amount for r in lake.gold("gold_fact_sales")) == 800


@pytest.mark.parametrize("tables", ["gold_fact_sale", "gold_dim_date,dim", ""])
def test_an_unknown_table_name_stops_the_job(lake, tables):
    with pytest.raises(ValueError, match="--tables"):
        lake.s2g.resolve_tables(tables)


def test_table_groups(lake):
    names = lake.s2g.resolve_tables
    assert names("all") == names("dims") + names("facts") and len(names("all")) == 13
    assert names("gold_fact_sales, gold_dim_date") == ["gold_dim_date", "gold_fact_sales"]  # dimensions first
