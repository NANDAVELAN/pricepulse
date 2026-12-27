"""The Bronze to Silver job on small CSVs, with a local Spark of the same version as Glue 6.0."""

from decimal import Decimal

import pytest
from conftest import ROWS


def test_clean_rows_reach_silver_and_guests_are_kept(lake_in_both_modes):
    lake = lake_in_both_modes
    lake.to_silver()
    for table, rows in ROWS.items():
        assert len(lake.silver(table)) == len(rows), table
    assert {r.order_id: r.is_guest_checkout for r in lake.silver("orders")} == {"O1": False, "O2": True, "O3": False}
    assert {r.return_id: r.is_guest_return for r in lake.silver("returns")} == {"R2": True, "R3": False}


def test_a_repeated_id_keeps_the_newest_row(lake):
    old = ROWS["order_lines"][0]
    lake.write("order_lines", [{**old, "quantity": "3", "source_updated_at": "2026-01-06T05:00:00+00:00"}, old])
    lake.to_silver("orders,order_lines")
    assert [r.quantity for r in lake.silver("order_lines")] == [3]


def test_a_row_with_too_few_columns_is_rejected_and_not_lost(lake):
    lake.b2s.max_reject_pct = 100
    lake.write("payments", ROWS["payments"], extra="PAY9,O2,UPI\n")
    lake.to_silver("payments")
    assert [r.payment_id for r in lake.silver("payments")] == ["PAY1"]
    assert lake.rejects("payments") == {"PAY9": "corrupt_csv_row"}


def test_unused_columns_do_not_hide_a_broken_row(lake):
    """Spark normally reads only the columns a query needs, and then never notices that a row is too short."""
    lake.write("payments", ROWS["payments"], extra="PAY9,O2,UPI\n")
    raw = lake.b2s.read_bronze_csv("payments", [])
    assert raw.filter("_corrupt_record IS NOT NULL OR payment_id IS NULL").limit(1).count() == 1


BAD_VALUES = {
    "order_lines": [("quantity", "two", "invalid_quantity"), ("quantity", "2.5", "invalid_quantity"), ("quantity", "-5", "negative_quantity"),
                    ("quantity", "", "null_or_empty_quantity"), ("unit_price", "abc", "invalid_unit_price"),
                    ("line_amount", "99999999999999", "invalid_line_amount")],
    "orders": [("order_timestamp", "2026-13-45", "invalid_order_timestamp"), ("order_timestamp", "10:30", "invalid_order_timestamp"),
               ("order_timestamp", "2099-01-01T00:00:00+00:00", "out_of_range_order_timestamp")],
    "customers": [("signup_date", "31/12/2025", "invalid_signup_date"), ("signup_date", "2025", "invalid_signup_date")],
    "products": [("list_price", "-100", "negative_list_price"), ("is_active", "maybe", "invalid_is_active")],
}


@pytest.mark.parametrize("table", BAD_VALUES)
def test_bad_values_are_rejected_with_a_reason(lake_in_both_modes, table):
    lake = lake_in_both_modes
    lake.b2s.max_reject_pct = lake.b2s.max_reject_pct_reference = 100
    good = ROWS[table][0]
    key = next(iter(good))
    bad = [{**good, key: f"BAD{n}", column: value} for n, (column, value, _) in enumerate(BAD_VALUES[table])]
    lake.write(table, [good, *bad])
    lake.to_silver("orders,order_lines" if table == "order_lines" else table)
    assert lake.rejects(table) == {f"BAD{n}": reason for n, (_, _, reason) in enumerate(BAD_VALUES[table])}
    assert [r[key] for r in lake.silver(table)] == [good[key]]


def test_empty_optional_values_are_kept(lake):
    lake.change("customers", signup_date="")
    lake.change("orders", promotion_id="", updated_at="")
    lake.to_silver("customers,orders")
    assert lake.rejects("customers") == lake.rejects("orders") == {}


def test_a_bad_newer_row_does_not_replace_a_good_older_one(lake):
    lake.b2s.max_reject_pct = 100
    old = ROWS["order_lines"][0]
    lake.write("order_lines", [{**old, "quantity": "two", "source_updated_at": "2026-01-06T05:00:00+00:00"}, old])
    lake.to_silver("orders,order_lines")
    assert [r.quantity for r in lake.silver("order_lines")] == [2]


def payments(bad):
    """100 payments, some of them with a bad amount."""
    return [{**ROWS["payments"][0], "payment_id": f"PAY{n}", "amount": "abc" if n < bad else "210"} for n in range(100)]


def test_a_transaction_table_may_lose_one_percent(lake):
    lake.write("payments", payments(bad=1))
    lake.to_silver("payments")
    assert len(lake.silver("payments")) == 99
    lake.write("payments", payments(bad=2))
    with pytest.raises(ValueError, match="payments: 2 of 100 rows rejected"):
        lake.to_silver("payments")
    assert len(lake.rejects("payments")) == 2  # kept, so you can see why it failed
    lake.b2s.max_reject_pct = 2
    lake.to_silver("payments")
    assert len(lake.silver("payments")) == 98


def test_a_reference_table_may_lose_nothing(lake):
    good = ROWS["suppliers"][0]
    lake.write("suppliers", [{**good, "supplier_id": f"SUP{n}", "active": "maybe" if n == 0 else "true"} for n in range(200)])
    with pytest.raises(ValueError, match="suppliers: 1 of 200 rows rejected"):
        lake.to_silver("suppliers")
    lake.b2s.max_reject_pct_reference = 1
    lake.to_silver("suppliers")
    assert len(lake.silver("suppliers")) == 199


def test_row_counts_are_logged(lake, capsys):
    lake.b2s.max_reject_pct = 100
    lines = ROWS["order_lines"]
    lake.write("order_lines", [*lines, lines[0], {**lines[0], "order_line_id": "L9", "quantity": "two"}])
    lake.to_silver("orders,order_lines")
    assert "[order_lines] read 6, written 4, rejected 1, deduplicated 1" in capsys.readouterr().out


def test_one_bad_table_leaves_all_of_silver_as_it_was(lake):
    lake.to_silver()
    lake.change("stores", city="Madurai")
    lake.change("products", list_price="abc")
    lake.change("payments", amount="abc")
    with pytest.raises(ValueError) as error:
        lake.to_silver()
    assert "products: 1 of 2 rows" in str(error.value) and "payments: 1 of 1 rows" in str(error.value)  # both, not only the first
    assert [r.city for r in lake.silver("stores")] == ["Chennai"]
    assert len(lake.silver("products")) == 2 and len(lake.silver("payments")) == 1


def test_an_error_in_the_last_step_of_a_table_also_leaves_silver_as_it_was(lake):
    lake.to_silver("stores,suppliers")
    lake.change("stores", city="Madurai")
    real = lake.b2s.PROCESS["suppliers"]
    lake.b2s.PROCESS["suppliers"] = lambda root: real(root).withColumn("boom", lake.b2s.F.expr("raise_error('boom')"))
    with pytest.raises(Exception, match="boom"):
        lake.to_silver("stores,suppliers")
    assert [r.city for r in lake.silver("stores")] == ["Chennai"]


def test_a_clean_run_clears_the_rejects_of_the_run_before(lake):
    lake.b2s.max_reject_pct = 100
    lake.write("payments", [ROWS["payments"][0], {**ROWS["payments"][0], "payment_id": ""}])
    lake.to_silver("payments")
    assert list(lake.rejects("payments").values()) == ["null_or_empty_payment_id"]
    lake.write("payments", ROWS["payments"])
    lake.to_silver("payments")
    assert lake.rejects("payments") == {}


@pytest.mark.parametrize("tables", ["order_line", "orders,Stores", " , "])
def test_an_unknown_table_name_stops_the_job(lake, tables):
    with pytest.raises(ValueError, match="--tables"):
        lake.b2s.resolve_tables(tables)


def test_every_run_has_its_own_run_id(lake):
    run_id = lake.b2s.get_run_id({"JOB_NAME": "bronze-job", "JOB_RUN_ID": "jr_123"})
    assert run_id == "jr_123"
    assert lake.b2s.get_run_id({"JOB_NAME": "bronze-job", "JOB_RUN_ID": None}).startswith("bronze-job-20")  # not started by Glue


def test_an_empty_source_file_does_not_empty_a_silver_table(lake):
    lake.to_silver("payments")
    lake.write("payments", [])
    with pytest.raises(ValueError, match="payments: no rows to write"):
        lake.to_silver("payments")
    assert len(lake.silver("payments")) == 1
    lake.b2s.allow_large_delete = True
    lake.to_silver("payments")
    assert lake.silver("payments") == []


def test_a_margin_that_redshift_cannot_store_is_rejected(lake_in_both_modes):
    lake = lake_in_both_modes
    lake.b2s.max_reject_pct_reference = 100
    rows = [{**ROWS["products"][0], "product_id": p, "unit_cost": cost, "list_price": price}
            for p, cost, price in (("lowest", "1099.99", "100"), ("too low", "1100", "100"), ("far too low", "9999999999", "0.01"), ("free", "70", "0"))]
    lake.write("products", rows)
    lake.to_silver("products")
    assert lake.rejects("products") == {"too low": "margin_too_low", "far too low": "margin_too_low"}
    assert {r.product_id: r.margin_pct for r in lake.silver("products")} == {"lowest": Decimal("-999.99"), "free": None}
