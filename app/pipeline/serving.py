"""Blue-green publication of mirror tables into the PostgreSQL "serving" database.

For each published table there are two physical copies and one public view:

    serving.sales_orders_blue      serving.sales_orders_green      serving.sales_orders  (view)

1. Load the mirror into the copy that is NOT live.
2. Reconcile: row count and control sum must match the mirror in the lake.
3. In a single transaction, point the view to the freshly loaded copy.

The product always queries the view, so it never sees a half-loaded table and has no downtime.
This is the same idea as swapping an Elasticsearch alias or a ClickHouse partition.
"""
import logging
from decimal import Decimal

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline.settings import SERVING_DB_URL

logger = logging.getLogger(__name__)

SERVING_SCHEMA = "serving"
BLUE, GREEN = "blue", "green"

SPARK_TO_POSTGRES_TYPES = {
    T.StringType: "text",
    T.IntegerType: "integer",
    T.LongType: "bigint",
    T.DoubleType: "double precision",
    T.BooleanType: "boolean",
    T.DateType: "date",
    T.TimestampType: "timestamptz",
}


class ReconciliationError(RuntimeError):
    """Raised when the loaded copy does not match the mirror; the live view is left untouched."""


def postgres_column_type(spark_data_type: T.DataType) -> str:
    if isinstance(spark_data_type, T.DecimalType):
        return f"numeric({spark_data_type.precision},{spark_data_type.scale})"
    return SPARK_TO_POSTGRES_TYPES[type(spark_data_type)]


def open_serving_connection():
    return psycopg2.connect(SERVING_DB_URL)


def ensure_serving_metadata(connection) -> None:
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SERVING_SCHEMA)))
        cursor.execute(sql.SQL("""
            CREATE TABLE IF NOT EXISTS {}.publication_log (
                table_name     text        NOT NULL,
                live_color     text        NOT NULL,
                row_count      bigint      NOT NULL,
                control_sum    numeric     NOT NULL,
                published_at   timestamptz NOT NULL DEFAULT now()
            )""").format(sql.Identifier(SERVING_SCHEMA)))
    connection.commit()


def current_live_color(connection, table_name: str):
    with connection.cursor() as cursor:
        cursor.execute(
            sql.SQL("SELECT live_color FROM {}.publication_log WHERE table_name = %s ORDER BY published_at DESC LIMIT 1")
            .format(sql.Identifier(SERVING_SCHEMA)),
            (table_name,),
        )
        latest_publication = cursor.fetchone()
    return latest_publication[0] if latest_publication else None


def load_inactive_copy(connection, table_name: str, target_color: str, mirror_table: DataFrame) -> None:
    """Recreates <table>_<color> with the mirror's schema and inserts all rows.

    Fine for a demo-sized table; at scale this would be a bulk COPY or Spark's JDBC writer.
    """
    physical_table = sql.Identifier(SERVING_SCHEMA, f"{table_name}_{target_color}")
    column_definitions = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(field.name), sql.SQL(postgres_column_type(field.dataType)))
        for field in mirror_table.schema.fields
    )
    column_names = sql.SQL(", ").join(sql.Identifier(field.name) for field in mirror_table.schema.fields)
    rows_to_insert = [tuple(row) for row in mirror_table.collect()]

    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(physical_table))
        cursor.execute(sql.SQL("CREATE TABLE {} ({})").format(physical_table, column_definitions))
        if rows_to_insert:
            insert_statement = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(physical_table, column_names)
            execute_values(cursor, insert_statement.as_string(connection), rows_to_insert, page_size=1000)
    connection.commit()
    logger.info("Loaded %s rows into %s.%s_%s", len(rows_to_insert), SERVING_SCHEMA, table_name, target_color)


def mirror_totals(mirror_table: DataFrame, control_sum_column: str):
    totals = mirror_table.agg(
        F.count(F.lit(1)).alias("row_count"),
        F.coalesce(F.sum(control_sum_column), F.lit(0)).alias("control_sum"),
    ).first()
    return int(totals["row_count"]), Decimal(str(totals["control_sum"]))


def serving_copy_totals(connection, table_name: str, color: str, control_sum_column: str):
    with connection.cursor() as cursor:
        cursor.execute(
            sql.SQL("SELECT count(*), coalesce(sum({}), 0) FROM {}").format(
                sql.Identifier(control_sum_column), sql.Identifier(SERVING_SCHEMA, f"{table_name}_{color}")
            )
        )
        row_count, control_sum = cursor.fetchone()
    return int(row_count), Decimal(str(control_sum))


def switch_live_view(connection, table_name: str, new_live_color: str, row_count: int, control_sum: Decimal) -> None:
    """Points the public view to the new copy. DDL is transactional in PostgreSQL, so this is atomic."""
    public_view = sql.Identifier(SERVING_SCHEMA, table_name)
    new_live_table = sql.Identifier(SERVING_SCHEMA, f"{table_name}_{new_live_color}")
    with connection.cursor() as cursor:
        cursor.execute(sql.SQL("DROP VIEW IF EXISTS {}").format(public_view))
        cursor.execute(sql.SQL("CREATE VIEW {} AS SELECT * FROM {}").format(public_view, new_live_table))
        cursor.execute(
            sql.SQL("INSERT INTO {}.publication_log (table_name, live_color, row_count, control_sum) VALUES (%s, %s, %s, %s)")
            .format(sql.Identifier(SERVING_SCHEMA)),
            (table_name, new_live_color, row_count, control_sum),
        )
    connection.commit()


def publish_blue_green(table_name: str, mirror_table: DataFrame, control_sum_column: str) -> str:
    """Full blue-green cycle for one table. Returns the color that is live after the publication."""
    connection = open_serving_connection()
    try:
        ensure_serving_metadata(connection)
        live_color = current_live_color(connection, table_name)
        target_color = GREEN if live_color == BLUE else BLUE
        logger.info("%s: live copy is %s, loading %s", table_name, live_color or "none", target_color)

        load_inactive_copy(connection, table_name, target_color, mirror_table)

        expected_rows, expected_sum = mirror_totals(mirror_table, control_sum_column)
        loaded_rows, loaded_sum = serving_copy_totals(connection, table_name, target_color, control_sum_column)
        if (expected_rows, expected_sum) != (loaded_rows, loaded_sum):
            raise ReconciliationError(
                f"{table_name}: mirror has {expected_rows} rows / {expected_sum}, "
                f"{target_color} copy has {loaded_rows} rows / {loaded_sum}. Live view not switched."
            )

        switch_live_view(connection, table_name, target_color, loaded_rows, loaded_sum)
        logger.info("%s: view now points to %s (%s rows, %s=%s)", table_name, target_color, loaded_rows, control_sum_column, loaded_sum)
        return target_color
    finally:
        connection.close()
