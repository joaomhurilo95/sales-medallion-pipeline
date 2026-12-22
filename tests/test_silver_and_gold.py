from datetime import datetime
from decimal import Decimal

from pipeline.contracts import contract_column_names
from pipeline.gold import build_customer_sales_summary, build_fact_orders
from pipeline.silver import build_silver_customers, build_silver_orders


def bronze_dataframe(spark, contract, rows):
    """Builds a bronze-shaped DataFrame: contract columns as text + the technical columns."""
    column_names = contract_column_names(contract)
    full_rows = []
    for row_number, row_values in enumerate(rows):
        business_values = [row_values.get(name) for name in column_names]
        full_rows.append(business_values + ["test.csv", row_number, datetime(2026, 12, 20, 10, 0), "2026-12-20"])
    schema = ", ".join(f"{name} string" for name in column_names) + \
        ", _source_file string, _source_row_number long, _ingested_at timestamp, _batch_id string"
    return spark.createDataFrame(full_rows, schema)


def sample_order(**overrides):
    order = {
        "order_id": "ORD-1", "order_date": "2026-10-01", "customer_id": "C0001", "product_sku": "SKU-1",
        "product_name": "Mouse", "category": "Electronics", "quantity": "2", "unit_price": "100.00",
        "discount_pct": "0.1", "payment_method": "pix", "status": "delivered", "channel": "web", "shipping_city": "Recife",
    }
    order.update(overrides)
    return order


def sample_customer(**overrides):
    customer = {
        "customer_id": "C0001", "full_name": "Ana Silva", "email": "ana@example.com", "phone": "(11) 90000-0001",
        "birth_date": "1990-01-01", "city": "Recife", "state": "PE", "signup_date": "2024-01-01",
        "segment": "Retail", "is_active": "Y",
    }
    customer.update(overrides)
    return customer


def test_silver_keeps_the_latest_version_of_a_duplicated_key(spark, customers_contract):
    bronze = bronze_dataframe(spark, customers_contract, [sample_customer(city="Recife"), sample_customer(city="Olinda")])
    silver = build_silver_customers(bronze, customers_contract).collect()
    assert len(silver) == 1
    assert silver[0]["city"] == "Olinda"


def test_silver_flags_invalid_rows_instead_of_dropping_them(spark, orders_contract):
    bronze = bronze_dataframe(spark, orders_contract, [sample_order(), sample_order(order_id="ORD-2", quantity="two")])
    silver_rows = {row["order_id"]: row for row in build_silver_orders(bronze, orders_contract).collect()}
    assert silver_rows["ORD-1"]["_is_valid"]
    assert not silver_rows["ORD-2"]["_is_valid"]
    assert "quantity must be a positive integer" in silver_rows["ORD-2"]["_dq_errors"]


def test_bad_email_is_only_a_warning_and_the_customer_stays_usable(spark, customers_contract):
    bronze = bronze_dataframe(spark, customers_contract, [sample_customer(email="ana.example.com", birth_date="2031-02-30")])
    customer = build_silver_customers(bronze, customers_contract).collect()[0]
    assert customer["_is_valid"]
    assert customer["_dq_errors"] == []
    assert customer["_dq_warnings"] == ["email is not a valid address", "birth_date is not a valid date"]


def test_gold_calculates_amounts_and_keeps_orders_of_unknown_customers(spark, orders_contract, customers_contract):
    silver_orders = build_silver_orders(
        bronze_dataframe(spark, orders_contract, [sample_order(), sample_order(order_id="ORD-2", customer_id="C9999")]),
        orders_contract,
    )
    silver_customers = build_silver_customers(bronze_dataframe(spark, customers_contract, [sample_customer()]), customers_contract)

    fact_rows = {row["order_id"]: row for row in build_fact_orders(silver_orders, silver_customers).collect()}

    assert fact_rows["ORD-1"]["gross_amount"] == Decimal("200.00")
    assert fact_rows["ORD-1"]["discount_amount"] == Decimal("20.00")
    assert fact_rows["ORD-1"]["net_amount"] == Decimal("180.00")
    assert fact_rows["ORD-1"]["customer_name"] == "Ana Silva"
    assert fact_rows["ORD-1"]["has_known_customer"]
    assert not fact_rows["ORD-2"]["has_known_customer"]


def test_customer_summary_picks_the_product_with_most_units(spark, orders_contract, customers_contract):
    silver_orders = build_silver_orders(
        bronze_dataframe(spark, orders_contract, [
            sample_order(order_id="ORD-1", product_sku="SKU-1", product_name="Mouse", quantity="1"),
            sample_order(order_id="ORD-2", product_sku="SKU-2", product_name="Keyboard", quantity="3"),
            sample_order(order_id="ORD-3", product_sku="SKU-1", product_name="Mouse", quantity="1"),
            sample_order(order_id="ORD-4", product_sku="SKU-3", product_name="Desk", quantity="9", status="cancelled"),
        ]),
        orders_contract,
    )
    silver_customers = build_silver_customers(bronze_dataframe(spark, customers_contract, [sample_customer()]), customers_contract)

    summary = build_customer_sales_summary(build_fact_orders(silver_orders, silver_customers)).collect()[0]

    assert summary["total_orders"] == 3              # cancelled order does not count
    assert summary["most_purchased_product"] == "Keyboard"
    assert summary["most_purchased_product_units"] == 3
