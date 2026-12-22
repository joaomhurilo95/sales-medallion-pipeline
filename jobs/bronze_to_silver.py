"""Job bronze -> silver: types, standard names and domains, duplicates, technical columns.

    python -m jobs.bronze_to_silver --entity customers

Silver is rebuilt from the full bronze history on every run, so a late or corrected file is
picked up automatically and the latest version of each key wins.
"""
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.contracts import load_contract
from pipeline.job_runtime import configure_logging, parse_job_arguments
from pipeline.settings import lake_table_path
from pipeline.silver import SILVER_BUILDERS_BY_ENTITY
from pipeline.spark_session import build_spark_session

logger = logging.getLogger("jobs.bronze_to_silver")


def count_rows_per_message(silver_table: DataFrame, messages_column: str) -> dict:
    rows_per_message = silver_table.select(F.explode(messages_column).alias("message")).groupBy("message").count()
    return {row["message"]: row["count"] for row in rows_per_message.orderBy(F.col("count").desc()).collect()}


def run_bronze_to_silver(spark: SparkSession, entity_name: str) -> dict:
    contract = load_contract(entity_name)
    bronze_table = spark.read.format("delta").load(lake_table_path("bronze", entity_name))

    build_silver_table = SILVER_BUILDERS_BY_ENTITY[entity_name]
    silver_table = build_silver_table(bronze_table, contract).cache()

    (
        silver_table.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .save(lake_table_path("silver", entity_name))
    )

    quality_counts = silver_table.groupBy("_is_valid").count().collect()
    rows_by_validity = {row["_is_valid"]: row["count"] for row in quality_counts}
    summary = {
        "entity": entity_name,
        "bronze_rows": bronze_table.count(),
        "silver_rows_after_deduplication": silver_table.count(),
        "valid_rows": rows_by_validity.get(True, 0),
        "rows_with_quality_errors": rows_by_validity.get(False, 0),
        "errors": count_rows_per_message(silver_table, "_dq_errors"),
        "warnings": count_rows_per_message(silver_table, "_dq_warnings"),
    }
    logger.info("bronze -> silver finished: %s", summary)
    silver_table.unpersist()
    return summary


def main() -> None:
    configure_logging()
    arguments = parse_job_arguments("Clean and type bronze data into silver.", needs_entity=True)
    spark = build_spark_session(f"bronze_to_silver_{arguments.entity}")
    try:
        run_bronze_to_silver(spark, arguments.entity)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
