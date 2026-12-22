"""Finding and reading raw files in any accepted format. Everything is read as text:
typing is the silver layer's job, so bronze never loses a value because of a bad cast."""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.settings import RAW_PATH


def find_raw_files_for_batch(contract: dict, batch_date: str, raw_root: Path = RAW_PATH) -> list:
    """Files of the entity's folder whose name contains the batch date, e.g. orders_2026-12-20.csv."""
    entity_folder = Path(raw_root) / contract["source"]["folder"]
    return sorted(
        file_path for file_path in entity_folder.glob(f"*{batch_date}*")
        if file_path.is_file() and not file_path.name.startswith(".")
    )


def file_extension(file_path: Path) -> str:
    return file_path.suffix.lstrip(".").lower()


def read_raw_file_as_text(spark: SparkSession, file_path: Path, contract: dict) -> DataFrame:
    extension = file_extension(file_path)
    source_settings = contract["source"]

    if extension == "csv":
        raw_dataframe = (
            spark.read.option("header", True).option("inferSchema", False)
            .option("delimiter", source_settings.get("csv_delimiter", ","))
            .option("encoding", "UTF-8").csv(str(file_path))
        )
    elif extension == "txt":
        raw_dataframe = (
            spark.read.option("header", True).option("inferSchema", False)
            .option("delimiter", source_settings.get("txt_delimiter", "|"))
            .option("encoding", "UTF-8").csv(str(file_path))
        )
    elif extension == "json":
        raw_dataframe = spark.read.option("multiLine", True).json(str(file_path))
    elif extension == "parquet":
        raw_dataframe = spark.read.parquet(str(file_path))
    else:
        raise ValueError(f"Unsupported file format: {extension}")

    return raw_dataframe.select(
        [F.col(f"`{column_name}`").cast("string").alias(column_name) for column_name in raw_dataframe.columns]
    )
