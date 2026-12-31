"""Job mirror -> PostgreSQL serving, with blue-green swap and reconciliation.

    python -m jobs.publish_to_serving

If the loaded copy does not match the mirror (row count or control sum), the job fails and the
product keeps reading the previous version. After the publication, CSV copies go to output_data/.
"""
import logging

from pyspark.sql import SparkSession

from pipeline.job_runtime import configure_logging, parse_job_arguments
from pipeline.mirror import MIRROR_TABLE_DEFINITIONS
from pipeline.results import export_published_tables, export_rejected_orders
from pipeline.serving import publish_blue_green
from pipeline.settings import lake_table_path
from pipeline.spark_session import build_spark_session

logger = logging.getLogger("jobs.publish_to_serving")


def run_publish_to_serving(spark: SparkSession) -> dict:
    live_color_per_table = {}
    for mirror_table_name, definition in MIRROR_TABLE_DEFINITIONS.items():
        mirror_table = spark.read.format("delta").load(lake_table_path("mirror", mirror_table_name))
        live_color_per_table[mirror_table_name] = publish_blue_green(
            mirror_table_name, mirror_table, definition["control_sum_column"]
        )
    logger.info("publication finished, live copies: %s", live_color_per_table)
    return live_color_per_table


def main() -> None:
    configure_logging()
    parse_job_arguments("Publish mirror tables to PostgreSQL with a blue-green swap.", needs_entity=False)
    spark = build_spark_session("publish_to_serving")
    try:
        run_publish_to_serving(spark)
        export_published_tables()
        export_rejected_orders(spark.read.format("delta").load(lake_table_path("silver", "orders")))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
