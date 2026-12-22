"""Job gold -> mirror: writes, in the lake, an exact copy of what the product will read.

    python -m jobs.gold_to_mirror

The mirror is the reference used to reconcile the serving database after each publication.
"""
import logging

from pyspark.sql import SparkSession

from pipeline.job_runtime import configure_logging, parse_job_arguments
from pipeline.mirror import MIRROR_TABLE_DEFINITIONS, build_mirror_table
from pipeline.settings import lake_table_path
from pipeline.spark_session import build_spark_session

logger = logging.getLogger("jobs.gold_to_mirror")


def run_gold_to_mirror(spark: SparkSession) -> dict:
    rows_per_mirror_table = {}
    for mirror_table_name, definition in MIRROR_TABLE_DEFINITIONS.items():
        gold_table = spark.read.format("delta").load(lake_table_path("gold", definition["source_gold_table"]))
        mirror_table = build_mirror_table(gold_table, mirror_table_name)
        (
            mirror_table.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            .save(lake_table_path("mirror", mirror_table_name))
        )
        rows_per_mirror_table[mirror_table_name] = mirror_table.count()
    logger.info("gold -> mirror finished: %s", rows_per_mirror_table)
    return rows_per_mirror_table


def main() -> None:
    configure_logging()
    parse_job_arguments("Build the mirror tables that the product reads.", needs_entity=False)
    spark = build_spark_session("gold_to_mirror")
    try:
        run_gold_to_mirror(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
