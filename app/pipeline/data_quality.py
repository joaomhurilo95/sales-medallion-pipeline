"""Row-level data-quality flags for the silver layer.

Nothing is silently dropped. Each problem found in a row is one of two kinds:

- error   (`_dq_errors`):   the row cannot be trusted (no key, no price...). `_is_valid` becomes
                            false and the gold layer does not read it.
- warning (`_dq_warnings`): a secondary attribute is bad (e-mail, birth date...). The row is still
                            used; the problem is recorded so it can be reported to the source team.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def collect_failed_checks(checks: dict) -> Column:
    """Array with the messages of the checks that failed. Each check is true when there IS a problem."""
    messages_or_nulls = [F.when(has_problem, F.lit(message)) for message, has_problem in checks.items()]
    return F.filter(F.array(*messages_or_nulls), lambda message: message.isNotNull())


def add_data_quality_columns(dataframe: DataFrame, error_checks: dict, warning_checks: dict) -> DataFrame:
    """Both arguments map a message to a boolean Column that is true when the row has that problem.

    Example: {"quantity must be a positive integer": F.col("quantity").isNull() | (F.col("quantity") <= 0)}
    """
    return (
        dataframe
        .withColumn("_dq_errors", collect_failed_checks(error_checks))
        .withColumn("_dq_warnings", collect_failed_checks(warning_checks))
        .withColumn("_is_valid", F.size("_dq_errors") == 0)
    )


def value_was_sent_but_not_parsed(raw_text_column: Column, parsed_column: Column) -> Column:
    """True when the source had a non-empty value that the cleaning step could not interpret."""
    return (F.trim(raw_text_column) != "") & raw_text_column.isNotNull() & parsed_column.isNull()


def row_hash(column_names: list) -> Column:
    """Stable fingerprint of the business columns, used to detect changed rows between batches."""
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(name).cast("string"), F.lit("<null>")) for name in column_names]), 256)
