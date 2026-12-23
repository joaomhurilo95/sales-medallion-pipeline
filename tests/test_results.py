"""The file of rejected orders: only the orders that were not published, with every reason."""
import csv

from pipeline import results


def test_rejected_orders_file(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(results, "RESULTS_PATH", tmp_path)
    columns = "order_id string, order_date string, customer_id string, product_sku string, quantity int, unit_price double, order_status string, _is_valid boolean, _dq_errors array<string>"
    orders = spark.createDataFrame([
        ("O-2", "2026-01-02", None, "SKU-1", 0, 10.0, "shipped", False, ["no customer", "no quantity"]),
        ("O-1", "2026-01-01", "C0001", "SKU-1", 1, 10.0, "shipped", True, []),
    ], columns)
    results.export_rejected_orders(orders)
    with open(tmp_path / "rejected_orders.csv", encoding="utf-8", newline="") as csv_file:
        rows = list(csv.DictReader(csv_file))
    assert [row["order_id"] for row in rows] == ["O-2"]
    assert rows[0]["customer_id"] == "" and rows[0]["quantity"] == "0" and rows[0]["reasons"] == "no customer; no quantity"
