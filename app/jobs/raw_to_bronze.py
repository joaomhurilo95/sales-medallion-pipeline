"""Job raw -> bronze: validates each received file against the entity's data contract.

    python -m jobs.raw_to_bronze --entity orders --batch-date 2026-12-20

- A file in a format the contract does not accept, or missing a required column, goes to
  quarantine/<entity>/<batch>/ together with a JSON explaining why. It never reaches bronze.
- Accepted files get standardized column names (snake_case), contract column order, NULL for
  missing optional columns, and technical columns (_source_file, _ingested_at, _batch_id...).
- Values are NOT changed here: bronze is a faithful, queryable copy of what was received.
- Re-running the same batch replaces that batch's partition (idempotent).
"""
import json
import logging
import shutil
from functools import reduce
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.contracts import contract_column_names, load_contract, validate_file_format, validate_received_columns
from pipeline.job_runtime import configure_logging, parse_job_arguments
from pipeline.naming import standardize_column_name
from pipeline.raw_files import file_extension, find_raw_files_for_batch, read_raw_file_as_text
from pipeline.settings import QUARANTINE_PATH, lake_table_path
from pipeline.spark_session import build_spark_session

logger = logging.getLogger("jobs.raw_to_bronze")


def send_file_to_quarantine(raw_file: Path, entity_name: str, batch_date: str, failure_reasons: list) -> None:
    quarantine_folder = QUARANTINE_PATH / entity_name / batch_date
    quarantine_folder.mkdir(parents=True, exist_ok=True)
    shutil.copy2(raw_file, quarantine_folder / raw_file.name)
    rejection_report = {"file": raw_file.name, "entity": entity_name, "batch_date": batch_date, "reasons": failure_reasons}
    (quarantine_folder / f"{raw_file.name}.rejection.json").write_text(json.dumps(rejection_report, indent=2), encoding="utf-8")
    logger.warning("Quarantined %s: %s", raw_file.name, "; ".join(failure_reasons))


def conform_file_to_contract(raw_dataframe: DataFrame, contract: dict, raw_file: Path, batch_date: str) -> DataFrame:
    standardized_dataframe = raw_dataframe.toDF(*[standardize_column_name(name) for name in raw_dataframe.columns])
    received_columns = set(standardized_dataframe.columns)

    contract_columns_as_text = [
        F.col(column_name) if column_name in received_columns else F.lit(None).cast("string").alias(column_name)
        for column_name in contract_column_names(contract)
    ]
    return standardized_dataframe.select(
        *contract_columns_as_text,
        F.lit(raw_file.name).alias("_source_file"),
        F.lit(file_extension(raw_file)).alias("_source_format"),
        F.monotonically_increasing_id().alias("_source_row_number"),
        F.current_timestamp().alias("_ingested_at"),
        F.lit(batch_date).alias("_batch_id"),
    )


def write_bronze_batch(spark: SparkSession, bronze_batch: DataFrame, entity_name: str, batch_date: str) -> None:
    bronze_table_path = lake_table_path("bronze", entity_name)
    writer = bronze_batch.write.format("delta").partitionBy("_batch_id")
    if DeltaTable.isDeltaTable(spark, bronze_table_path):
        writer = writer.mode("overwrite").option("replaceWhere", f"_batch_id = '{batch_date}'")
    else:
        writer = writer.mode("overwrite")
    writer.save(bronze_table_path)


def run_raw_to_bronze(spark: SparkSession, entity_name: str, batch_date: str) -> dict:
    contract = load_contract(entity_name)
    raw_files = find_raw_files_for_batch(contract, batch_date)
    if not raw_files:
        raise FileNotFoundError(f"No raw files for entity '{entity_name}' and batch {batch_date}")

    accepted_batches, quarantined_file_names = [], []
    for raw_file in raw_files:
        format_problems = validate_file_format(contract, file_extension(raw_file))
        if format_problems:
            send_file_to_quarantine(raw_file, entity_name, batch_date, format_problems)
            quarantined_file_names.append(raw_file.name)
            continue

        raw_dataframe = read_raw_file_as_text(spark, raw_file, contract)
        validation = validate_received_columns(contract, raw_dataframe.columns)
        if not validation.is_valid:
            send_file_to_quarantine(raw_file, entity_name, batch_date, validation.failure_reasons)
            quarantined_file_names.append(raw_file.name)
            continue

        if validation.extra_columns:
            logger.info("%s: ignoring columns not in the contract: %s", raw_file.name, ", ".join(validation.extra_columns))
        if validation.missing_optional_columns:
            logger.info("%s: optional columns not sent (filled with NULL): %s", raw_file.name, ", ".join(validation.missing_optional_columns))

        accepted_batches.append(conform_file_to_contract(raw_dataframe, contract, raw_file, batch_date))

    if not accepted_batches:
        raise ValueError(f"All {len(raw_files)} file(s) of {entity_name}/{batch_date} were quarantined")

    bronze_batch = reduce(DataFrame.unionByName, accepted_batches)
    write_bronze_batch(spark, bronze_batch, entity_name, batch_date)

    summary = {
        "entity": entity_name,
        "batch_date": batch_date,
        "accepted_files": len(accepted_batches),
        "quarantined_files": quarantined_file_names,
        "bronze_rows_written": bronze_batch.count(),
    }
    logger.info("raw -> bronze finished: %s", summary)
    return summary


def main() -> None:
    configure_logging()
    arguments = parse_job_arguments("Validate raw files against the data contract and load bronze.", needs_entity=True)
    spark = build_spark_session(f"raw_to_bronze_{arguments.entity}")
    try:
        run_raw_to_bronze(spark, arguments.entity, arguments.batch_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
