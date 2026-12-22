"""Bronze -> silver: technical cleaning only (names, types, domains, duplicates, technical columns).

No business rules here: joins and calculated metrics belong to the gold layer.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipeline import cleaning
from pipeline.contracts import contract_column_definition
from pipeline.data_quality import add_data_quality_columns, row_hash, value_was_sent_but_not_parsed

TECHNICAL_COLUMNS_FROM_BRONZE = ["_source_file", "_batch_id", "_ingested_at"]

ORDER_STATUS_MISSPELLINGS = {"shiped": "shipped", "canceled": "cancelled", "deliverd": "delivered"}


def keep_latest_version_per_key(dataframe: DataFrame, key_column: str) -> DataFrame:
    """Removes duplicates: for each key, keeps the most recently received row.

    "Most recent" = latest ingestion, then the row that came later in the file.
    """
    latest_first = Window.partitionBy(key_column).orderBy(
        F.col("_ingested_at").desc(), F.col("_source_row_number").desc()
    )
    return (
        dataframe
        .withColumn("_version_rank", F.row_number().over(latest_first))
        .filter(F.col("_version_rank") == 1)
        .drop("_version_rank")
    )


def build_silver_customers(bronze_customers: DataFrame, contract: dict) -> DataFrame:
    allowed_segments = contract_column_definition(contract, "segment")["allowed_values"]

    typed_customers = bronze_customers.select(
        F.upper(cleaning.clean_text(F.col("customer_id"))).alias("customer_id"),
        cleaning.clean_person_name(F.col("full_name")).alias("full_name"),
        cleaning.clean_lowercase_code(F.col("email")).alias("email"),
        cleaning.clean_text(F.col("phone")).alias("phone"),
        cleaning.parse_flexible_date(F.col("birth_date")).alias("birth_date"),
        cleaning.clean_text(F.col("city")).alias("city"),
        cleaning.normalize_brazilian_state(F.col("state")).alias("state_code"),
        cleaning.parse_flexible_date(F.col("signup_date")).alias("signup_date"),
        cleaning.normalize_to_allowed_values(F.col("segment"), allowed_segments).alias("customer_segment"),
        cleaning.parse_boolean_flag(F.col("is_active")).alias("is_active"),
        # raw values kept only to explain quality errors; dropped below
        F.col("birth_date").alias("_raw_birth_date"),
        F.col("state").alias("_raw_state"),
        F.col("segment").alias("_raw_segment"),
        F.col("is_active").alias("_raw_is_active"),
        F.col("_source_row_number"),
        *TECHNICAL_COLUMNS_FROM_BRONZE,
    )

    deduplicated_customers = keep_latest_version_per_key(typed_customers, "customer_id")

    customers_with_quality_flags = add_data_quality_columns(
        deduplicated_customers,
        error_checks={
            "customer_id is missing or not in format C0000": ~F.coalesce(F.col("customer_id").rlike(r"^C\d{4}$"), F.lit(False)),
            "full_name is missing": F.col("full_name").isNull(),
        },
        warning_checks={
            "email is not a valid address": F.col("email").isNotNull() & ~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"),
            "birth_date is not a valid date": value_was_sent_but_not_parsed(F.col("_raw_birth_date"), F.col("birth_date")),
            "birth_date is in the future": F.col("birth_date") > F.current_date(),
            "signup_date is missing or invalid": F.col("signup_date").isNull(),
            "state is not a Brazilian state": value_was_sent_but_not_parsed(F.col("_raw_state"), F.col("state_code")),
            "segment is not an allowed value": value_was_sent_but_not_parsed(F.col("_raw_segment"), F.col("customer_segment")),
            "is_active is not a recognizable boolean": value_was_sent_but_not_parsed(F.col("_raw_is_active"), F.col("is_active")),
        },
    )

    business_columns = [
        "customer_id", "full_name", "email", "phone", "birth_date", "city",
        "state_code", "signup_date", "customer_segment", "is_active",
    ]
    return customers_with_quality_flags.select(
        *business_columns,
        row_hash(business_columns).alias("_row_hash"),
        "_is_valid",
        "_dq_errors",
        "_dq_warnings",
        *TECHNICAL_COLUMNS_FROM_BRONZE,
        F.current_timestamp().alias("_processed_at"),
    )


def build_silver_orders(bronze_orders: DataFrame, contract: dict) -> DataFrame:
    allowed_payment_methods = contract_column_definition(contract, "payment_method")["allowed_values"]
    allowed_statuses = contract_column_definition(contract, "status")["allowed_values"]
    allowed_channels = contract_column_definition(contract, "channel")["allowed_values"]

    typed_orders = bronze_orders.select(
        F.upper(cleaning.clean_text(F.col("order_id"))).alias("order_id"),
        cleaning.parse_flexible_date(F.col("order_date")).alias("order_date"),
        F.upper(cleaning.clean_text(F.col("customer_id"))).alias("customer_id"),
        F.upper(cleaning.clean_text(F.col("product_sku"))).alias("product_sku"),
        cleaning.clean_text(F.col("product_name")).alias("product_name"),
        cleaning.clean_text(F.col("category")).alias("product_category"),
        cleaning.parse_whole_number(F.col("quantity")).alias("quantity"),
        cleaning.parse_money_amount(F.col("unit_price")).alias("unit_price"),
        F.coalesce(cleaning.parse_rate_between_zero_and_one(F.col("discount_pct")), F.lit(0).cast("decimal(5,4)")).alias("discount_rate"),
        cleaning.normalize_to_allowed_values(F.col("payment_method"), allowed_payment_methods).alias("payment_method"),
        cleaning.normalize_to_allowed_values(F.col("status"), allowed_statuses, ORDER_STATUS_MISSPELLINGS).alias("order_status"),
        cleaning.normalize_to_allowed_values(F.col("channel"), allowed_channels).alias("sales_channel"),
        cleaning.clean_text(F.col("shipping_city")).alias("shipping_city"),
        F.col("discount_pct").alias("_raw_discount_pct"),
        F.col("payment_method").alias("_raw_payment_method"),
        F.col("_source_row_number"),
        *TECHNICAL_COLUMNS_FROM_BRONZE,
    )

    deduplicated_orders = keep_latest_version_per_key(typed_orders, "order_id")

    orders_with_quality_flags = add_data_quality_columns(
        deduplicated_orders,
        error_checks={
            "order_date is missing or invalid": F.col("order_date").isNull(),
            "customer_id is missing or not in format C0000": ~F.coalesce(F.col("customer_id").rlike(r"^C\d{4}$"), F.lit(False)),
            "quantity must be a positive integer": F.coalesce(F.col("quantity") <= 0, F.lit(True)),
            "unit_price is missing or not a number": F.col("unit_price").isNull(),
            "discount must be between 0 and 1 (or 0% to 100%)": value_was_sent_but_not_parsed(
                F.col("_raw_discount_pct"), cleaning.parse_rate_between_zero_and_one(F.col("_raw_discount_pct"))
            ),
            "status is not an allowed value": F.col("order_status").isNull(),
        },
        warning_checks={
            "payment_method is not an allowed value": value_was_sent_but_not_parsed(F.col("_raw_payment_method"), F.col("payment_method")),
        },
    )

    business_columns = [
        "order_id", "order_date", "customer_id", "product_sku", "product_name", "product_category",
        "quantity", "unit_price", "discount_rate", "payment_method", "order_status", "sales_channel", "shipping_city",
    ]
    return orders_with_quality_flags.select(
        *business_columns,
        row_hash(business_columns).alias("_row_hash"),
        "_is_valid",
        "_dq_errors",
        "_dq_warnings",
        *TECHNICAL_COLUMNS_FROM_BRONZE,
        F.current_timestamp().alias("_processed_at"),
    )


SILVER_BUILDERS_BY_ENTITY = {
    "customers": build_silver_customers,
    "orders": build_silver_orders,
}
