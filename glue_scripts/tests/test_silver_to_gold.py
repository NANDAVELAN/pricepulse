"""The Silver to Gold job on the Silver tables that the first job builds from small CSVs."""

import pytest
from pyspark.sql import functions as F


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


def test_each_table_is_computed_once(lake):
    lake.connect_redshift()
    lake.to_silver()
    computed = lake.spark.sparkContext.accumulator(0)

    @F.udf("string")
    def counted(value):
        computed.add(1)
        return value

    real = lake.s2g.read_silver_table
    lake.s2g.read_silver_table = lambda name: real(name).withColumn("provider", counted("provider")) if name == "payments" else real(name)
    lake.to_gold()
    assert computed.value == 1  # there is one payment


def test_a_repeated_or_missing_key_stops_the_job_before_it_writes(lake):
    lake.to_silver()
    real = lake.s2g.read_silver_table
    bad = {"payments": lambda df: df.unionByName(df), "returns": lambda df: df.withColumn("return_id", F.lit(None).cast("string"))}
    lake.s2g.read_silver_table = lambda name: bad.get(name, lambda df: df)(real(name))
    with pytest.raises(ValueError) as error:
        lake.to_gold()
    assert "gold_fact_payments: 0 rows without payment_id, 1 duplicates" in str(error.value)
    assert "gold_fact_returns: 2 rows without return_id" in str(error.value)
    assert not (lake.root / "gold").exists()
