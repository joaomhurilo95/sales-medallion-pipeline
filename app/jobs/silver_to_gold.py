"""Job silver -> gold: joins orders with customers and calculates business metrics.

    python -m jobs.silver_to_gold

Outputs:
- gold/fact_orders              one row per valid order, with customer attributes and amounts
- gold/customer_sales_summary   one row per customer: totals, average ticket, favourite product
"""
import logging

from pyspark.sql import SparkSession

from pipeline.gold import build_customer_sales_summary, build_fact_orders
from pipeline.job_runtime import configure_logging, parse_job_arguments
from pipeline.settings import lake_table_path
from pipeline.spark_session import build_spark_session

logger = logging.getLogger("jobs.silver_to_gold")


def save_gold_table(gold_table, table_name: str) -> None:
    gold_table.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(lake_table_path("gold", table_name))


def run_silver_to_gold(spark: SparkSession) -> dict:
    silver_orders = spark.read.format("delta").load(lake_table_path("silver", "orders"))
    silver_customers = spark.read.format("delta").load(lake_table_path("silver", "customers"))

    fact_orders = build_fact_orders(silver_orders, silver_customers).cache()
    save_gold_table(fact_orders, "fact_orders")

    customer_sales_summary = build_customer_sales_summary(fact_orders)
    save_gold_table(customer_sales_summary, "customer_sales_summary")

    summary = {
        "fact_orders_rows": fact_orders.count(),
        "orders_without_known_customer": fact_orders.filter("NOT has_known_customer").count(),
        "customer_sales_summary_rows": spark.read.format("delta").load(lake_table_path("gold", "customer_sales_summary")).count(),
    }
    logger.info("silver -> gold finished: %s", summary)
    fact_orders.unpersist()
    return summary


def main() -> None:
    configure_logging()
    parse_job_arguments("Build gold tables from silver.", needs_entity=False)
    spark = build_spark_session("silver_to_gold")
    try:
        run_silver_to_gold(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
