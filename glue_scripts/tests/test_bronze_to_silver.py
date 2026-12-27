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
