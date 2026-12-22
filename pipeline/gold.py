"""Silver -> gold: business rules. This is the only layer that joins entities and calculates metrics."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipeline.settings import REVENUE_ORDER_STATUSES


def build_fact_orders(silver_orders: DataFrame, silver_customers: DataFrame) -> DataFrame:
    """One row per valid order, enriched with customer attributes and calculated amounts.

    Orders whose customer is unknown are kept (customer columns NULL, `has_known_customer` false),
    so revenue is never lost because of a late customer file.
    """
    valid_orders = silver_orders.filter("_is_valid")
    valid_customers = silver_customers.filter("_is_valid").select(
        "customer_id", "full_name", "customer_segment", "state_code", "city", "birth_date",
        F.lit(True).alias("_customer_found"),
    )

    orders_with_customers = valid_orders.alias("order").join(
        valid_customers.alias("customer"), on="customer_id", how="left"
    )

    gross_amount = F.col("quantity") * F.col("unit_price")
    discount_amount = F.round(gross_amount * F.col("discount_rate"), 2)

    return orders_with_customers.select(
        "order_id",
        "order_date",
        F.date_format("order_date", "yyyy-MM").alias("order_month"),
        "customer_id",
        F.col("customer.full_name").alias("customer_name"),
        "customer_segment",
        F.col("customer.state_code").alias("customer_state_code"),
        F.col("customer.city").alias("customer_city"),
        F.floor(F.months_between("order_date", "customer.birth_date") / 12).cast("int").alias("customer_age_at_order"),
        F.coalesce(F.col("_customer_found"), F.lit(False)).alias("has_known_customer"),
        "product_sku",
        "product_name",
        "product_category",
        "quantity",
        "unit_price",
        "discount_rate",
        gross_amount.cast("decimal(14,2)").alias("gross_amount"),
        discount_amount.cast("decimal(14,2)").alias("discount_amount"),
        (gross_amount - discount_amount).cast("decimal(14,2)").alias("net_amount"),
        "payment_method",
        "order_status",
        F.col("order_status").isin(*REVENUE_ORDER_STATUSES).alias("counts_as_revenue"),
        "sales_channel",
        "shipping_city",
        F.current_timestamp().alias("_processed_at"),
    )


def build_customer_sales_summary(fact_orders: DataFrame) -> DataFrame:
    """One row per customer: totals, average ticket, favourite product and category.

    Favourite product = most units bought (ties broken by revenue, then SKU, so the result is stable).
    """
    revenue_orders = fact_orders.filter("counts_as_revenue AND has_known_customer")

    totals_per_customer = revenue_orders.groupBy("customer_id").agg(
        F.first("customer_name").alias("customer_name"),
        F.first("customer_segment").alias("customer_segment"),
        F.first("customer_state_code").alias("customer_state_code"),
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("total_units"),
        F.sum("net_amount").cast("decimal(14,2)").alias("total_net_revenue"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
    ).withColumn(
        "average_ticket", (F.col("total_net_revenue") / F.col("total_orders")).cast("decimal(14,2)")
    )

    favourite_product = pick_top_item_per_customer(revenue_orders, ["product_sku", "product_name"]).select(
        "customer_id",
        F.col("product_name").alias("most_purchased_product"),
        F.col("units").alias("most_purchased_product_units"),
    )
    favourite_category = pick_top_item_per_customer(revenue_orders, ["product_category"]).select(
        "customer_id", F.col("product_category").alias("favourite_category"),
    )

    return (
        totals_per_customer
        .join(favourite_product, "customer_id", "left")
        .join(favourite_category, "customer_id", "left")
        .withColumn("_processed_at", F.current_timestamp())
    )


def pick_top_item_per_customer(revenue_orders: DataFrame, item_columns: list) -> DataFrame:
    units_and_revenue_per_item = revenue_orders.groupBy("customer_id", *item_columns).agg(
        F.sum("quantity").alias("units"), F.sum("net_amount").alias("revenue"),
    )
    best_item_first = Window.partitionBy("customer_id").orderBy(
        F.col("units").desc(), F.col("revenue").desc(), *[F.col(name).asc() for name in item_columns]
    )
    return (
        units_and_revenue_per_item
        .withColumn("_item_rank", F.row_number().over(best_item_first))
        .filter(F.col("_item_rank") == 1)
        .drop("_item_rank")
    )
