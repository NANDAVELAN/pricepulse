"""The Silver to Gold job on the Silver tables that the first job builds from small CSVs."""

import pytest
from conftest import ROWS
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


def many(table, count=20):
    """The first clean row of a table, copied under new IDs."""
    row = ROWS[table][0]
    return [{**row, next(iter(row)): f"{table}-{n}"} for n in range(count)]


def test_rows_gone_from_the_source_leave_redshift_but_rows_of_the_app_stay(lake):
    redshift = lake.connect_redshift()
    for table in ("price_changes", "competitor_prices"):
        lake.write(table, many(table))
    lake.to_silver("stores,suppliers,products,price_changes,competitor_prices")
    lake.to_gold("gold_dim_stores,gold_dim_suppliers,gold_dim_products,gold_fact_price_changes,gold_fact_competitor")
    redshift.db.execute("INSERT INTO gold_fact_price_changes (price_change_id) VALUES ('SYNC-ST1-P1'), ('UNDO-ST1-P1')")
    redshift.db.execute("INSERT INTO gold_fact_competitor (observation_id) VALUES ('WEB-ST1-P1')")
    for table in ("price_changes", "competitor_prices"):
        lake.write(table, many(table)[1:])
    lake.to_silver("price_changes,competitor_prices")
    lake.to_gold("gold_fact_price_changes,gold_fact_competitor")
    for table, key, app_rows in (("gold_fact_price_changes", "price_change_id", ["SYNC-ST1-P1", "UNDO-ST1-P1"]),
                                 ("gold_fact_competitor", "observation_id", ["WEB-ST1-P1"])):
        in_s3 = [r[key] for r in lake.gold(table)]
        assert len(in_s3) == 19
        assert redshift.column(table, key) == sorted(in_s3 + app_rows)


def test_a_product_gone_from_the_source_becomes_inactive_everywhere(lake):
    redshift = lake.connect_redshift()
    lake.write("products", ROWS["products"] + many("products"))
    lake.to_silver("suppliers,products")
    lake.to_gold("gold_dim_suppliers,gold_dim_products")
    lake.write("products", ROWS["products"] + many("products")[1:])
    for _ in range(2):  # it must survive the next run too
        lake.to_silver("products")
        lake.to_gold("gold_dim_products")
        assert [r.product_id for r in lake.gold("gold_dim_products") if not r.is_active] == ["products-0"]
        assert redshift.db.execute("SELECT product_id FROM gold_dim_products WHERE NOT is_active").fetchall() == [("products-0",)]
        assert len(redshift.column("gold_dim_products", "product_id")) == 22


def test_a_load_that_deletes_too_much_changes_nothing_unless_allowed(lake):
    redshift = lake.connect_redshift()
    lake.write("payments", many("payments"))
    lake.to_silver("customers,stores,orders,payments")
    lake.to_gold("gold_dim_customers,gold_dim_stores,gold_fact_payments")
    lake.write("payments", many("payments")[3:])
    lake.change("stores", city="Madurai")
    lake.to_silver("stores,payments")
    with pytest.raises(ValueError, match="gold_fact_payments: 3 of 20 rows would be deleted"):
        lake.to_gold("gold_dim_customers,gold_dim_stores,gold_fact_payments")
    assert len(lake.gold("gold_fact_payments")) == len(redshift.column("gold_fact_payments", "payment_id")) == 20
    assert redshift.column("gold_dim_stores", "city") == [r.city for r in lake.gold("gold_dim_stores")] == ["Chennai"]
    lake.s2g.allow_large_delete = True
    lake.to_gold("gold_dim_customers,gold_dim_stores,gold_fact_payments")
    assert len(lake.gold("gold_fact_payments")) == len(redshift.column("gold_fact_payments", "payment_id")) == 17


def test_redshift_refuses_when_it_holds_rows_that_s3_never_had(lake):
    redshift = lake.connect_redshift()
    lake.to_silver("customers,stores,orders,payments")
    lake.to_gold("gold_dim_customers,gold_dim_stores,gold_fact_payments")
    redshift.db.execute("INSERT INTO gold_fact_payments (payment_id) VALUES ('old-1')")
    with pytest.raises(Exception):
        lake.to_gold("gold_fact_payments")
    assert redshift.column("gold_fact_payments", "payment_id") == ["PAY1", "old-1"]


def test_an_empty_table_is_refused(lake):
    lake.to_silver("customers,stores,orders,payments")
    real = lake.s2g.read_silver_table
    lake.s2g.read_silver_table = lambda name: real(name).limit(0) if name == "payments" else real(name)
    with pytest.raises(ValueError, match="gold_fact_payments: no rows to load"):
        lake.to_gold("gold_dim_customers,gold_dim_stores,gold_fact_payments")
    lake.s2g.allow_large_delete = True
    lake.to_gold("gold_dim_customers,gold_dim_stores,gold_fact_payments")
    assert lake.gold("gold_fact_payments") == []


def test_unknown_ids_stop_the_job_and_never_look_like_a_guest_or_no_promotion(lake):
    lake.change("products", supplier_id="SUP9")
    lake.change("orders", customer_id="C9", store_id="ST9", promotion_id="PR9")
    lake.change("order_lines", product_id="P9", promotion_id="PR9")
    lake.change("payments", order_id="O9")
    lake.to_silver()
    with pytest.raises(ValueError) as error:
        lake.to_gold()
    for problem in ("gold_dim_products: 1 of 2 rows have an unknown supplier", "gold_fact_orders: 1 of 3 rows have an unknown customer",
                    "gold_fact_sales: 1 of 4 rows have an unknown product", "gold_fact_payments: 1 of 1 rows have an unknown store"):
        assert problem in str(error.value)
    assert "returns" not in str(error.value)  # R3 has no product, which is allowed

    lake.s2g.max_unknown_pct = lake.s2g.max_unknown_pct_reference = 100
    lake.to_gold()
    orders = {r.order_id: (r.customer_sk, r.store_sk, r.promotion_sk) for r in lake.gold("gold_fact_orders")}
    assert orders["O1"] == (None, None, None)
    assert orders["O2"][0] == -1 and orders["O2"][2] == 0  # a real guest, and really no promotion
    sales = {r.order_line_id: (r.customer_sk, r.product_sk, r.store_sk, r.promotion_sk) for r in lake.gold("gold_fact_sales")}
    assert sales["L1"] == (None, None, None, None)
    assert sales["L2"][0] == -1 and sales["L2"][3] == 0
    assert [r.customer_sk for r in lake.gold("gold_fact_payments")] == [None]
    assert {r.product_id: r.supplier_sk for r in lake.gold("gold_dim_products")}["P1"] is None


def test_gold_must_have_the_rows_and_totals_of_silver(lake):
    lake.to_silver()
    tables = lake.s2g.GOLD_TABLES
    broken = {
        "gold_dim_customers": lambda df: df.filter("customer_id <> 'GUEST'"),
        "gold_fact_sales": lambda df: df.filter("order_line_id <> 'L1'"),
        "gold_fact_payments": lambda df: df.withColumn("payment_amount", F.lit(1)),
    }
    for name, change in broken.items():
        build, *rest = tables[name]
        tables[name] = (lambda build=build, change=change: change(build()), *rest)
    with pytest.raises(ValueError) as error:
        lake.to_gold()
    for problem in ("gold_dim_customers: rows is 1, but Silver has 2", "gold_fact_sales: rows is 3, but Silver has 4",
                    "gold_fact_sales: line_amount is 600.00, but Silver has 800.00", "gold_fact_payments: payment_amount is 1, but Silver has 210.00"):
        assert problem in str(error.value)
    assert not (lake.root / "gold").exists()
