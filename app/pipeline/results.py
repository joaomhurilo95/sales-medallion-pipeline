"""CSV copies of what was published, so the result can be seen without connecting to the database."""
import csv
import logging

from psycopg2 import sql
from pyspark.sql import DataFrame

from pipeline.mirror import MIRROR_TABLE_DEFINITIONS
from pipeline.serving import SERVING_SCHEMA, open_serving_connection
from pipeline.settings import RESULTS_PATH

logger = logging.getLogger(__name__)

REJECTED_ORDER_COLUMNS = ("order_id", "order_date", "customer_id", "product_sku", "quantity", "unit_price", "order_status")


def export_published_tables() -> None:
    """Reads the public views, exactly as a report would, and writes one file per table."""
    RESULTS_PATH.mkdir(parents=True, exist_ok=True)
    connection = open_serving_connection()
    try:
        with connection.cursor() as cursor:
            for table_name, definition in MIRROR_TABLE_DEFINITIONS.items():
                query = sql.SQL("COPY (SELECT * FROM {} ORDER BY {}) TO STDOUT WITH CSV HEADER").format(
                    sql.Identifier(SERVING_SCHEMA, table_name), sql.Identifier(definition["primary_key"])
                )
                with open(RESULTS_PATH / f"{table_name}.csv", "w", encoding="utf-8", newline="") as csv_file:
                    cursor.copy_expert(query, csv_file)
                logger.info("output_data/%s.csv written", table_name)
    finally:
        connection.close()


def export_rejected_orders(silver_orders: DataFrame) -> None:
    """The orders that were not published, with the reasons, for the team that sent them."""
    RESULTS_PATH.mkdir(parents=True, exist_ok=True)
    rejected_orders = silver_orders.filter("NOT _is_valid").select(*REJECTED_ORDER_COLUMNS, "_dq_errors").orderBy("order_id")
    with open(RESULTS_PATH / "rejected_orders.csv", "w", encoding="utf-8", newline="") as csv_file:
        writer = csv.writer(csv_file, lineterminator="\n")
        writer.writerow([*REJECTED_ORDER_COLUMNS, "reasons"])
        for row in rejected_orders.collect():
            writer.writerow([*(row[name] for name in REJECTED_ORDER_COLUMNS), "; ".join(row["_dq_errors"])])
    logger.info("output_data/rejected_orders.csv written")
