"""The Bronze to Silver job on small CSVs, with a local Spark of the same version as Glue 6.0."""

from conftest import ROWS


def test_clean_rows_reach_silver_and_guests_are_kept(lake):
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
    lake.write("payments", ROWS["payments"], extra="PAY9,O2,UPI\n")
    lake.to_silver("payments")
    assert [r.payment_id for r in lake.silver("payments")] == ["PAY1"]
    assert lake.rejects("payments") == {"PAY9": "corrupt_csv_row"}


def test_unused_columns_do_not_hide_a_broken_row(lake):
    """Spark normally reads only the columns a query needs, and then never notices that a row is too short."""
    lake.write("payments", ROWS["payments"], extra="PAY9,O2,UPI\n")
    raw = lake.b2s.read_bronze_csv("payments", [])
    assert raw.filter("_corrupt_record IS NOT NULL OR payment_id IS NULL").limit(1).count() == 1
