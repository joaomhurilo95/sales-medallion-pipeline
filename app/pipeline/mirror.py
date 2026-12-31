"""Gold -> mirror: the exact tables the product reads, kept in the lake for reconciliation.

The mirror has the same columns and types as the serving tables in PostgreSQL. After every
publication we compare both sides (row count and a control sum); any difference stops the swap.
"""
from pyspark.sql import DataFrame

MIRROR_TABLE_DEFINITIONS = {
    "sales_orders": {
        "source_gold_table": "fact_orders",
        "primary_key": "order_id",
        "control_sum_column": "net_amount",
        "columns": [
            "order_id", "order_date", "order_month", "customer_id", "customer_name", "customer_segment",
            "customer_state_code", "customer_city", "customer_age_at_order", "has_known_customer",
            "product_sku", "product_name", "product_category", "quantity", "unit_price", "discount_rate",
            "gross_amount", "discount_amount", "net_amount", "payment_method", "order_status",
            "counts_as_revenue", "sales_channel", "shipping_city",
        ],
    },
    "customer_sales_summary": {
        "source_gold_table": "customer_sales_summary",
        "primary_key": "customer_id",
        "control_sum_column": "total_net_revenue",
        "columns": [
            "customer_id", "customer_name", "customer_segment", "customer_state_code", "total_orders",
            "total_units", "total_net_revenue", "average_ticket", "first_order_date", "last_order_date",
            "most_purchased_product", "most_purchased_product_units", "favourite_category",
        ],
    },
}


def build_mirror_table(gold_table: DataFrame, mirror_table_name: str) -> DataFrame:
    """Projects the gold table onto the serving contract (no technical columns, fixed column order)."""
    definition = MIRROR_TABLE_DEFINITIONS[mirror_table_name]
    return gold_table.select(*definition["columns"]).orderBy(definition["primary_key"])
