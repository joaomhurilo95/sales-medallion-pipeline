"""Creates the SparkSession used by every job, with Delta Lake enabled."""
import os

from pyspark.sql import SparkSession


def build_spark_session(application_name: str) -> SparkSession:
    """Local Spark (all cores) by default; set SPARK_MASTER to point to a cluster instead."""
    return (
        SparkSession.builder.appName(application_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        # Unparseable dates become NULL instead of raising (the silver layer flags them).
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
