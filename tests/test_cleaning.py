from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from pipeline import cleaning


def apply_to_values(spark, column_function, raw_values):
    """Runs a cleaning function over a list of raw strings and returns the results in order."""
    input_rows = [(position, raw_value) for position, raw_value in enumerate(raw_values)]
    result = (
        spark.createDataFrame(input_rows, "position int, raw_value string")
        .select("position", column_function(F.col("raw_value")).alias("clean_value"))
        .orderBy("position")
        .collect()
    )
    return [row["clean_value"] for row in result]


def test_dates_in_all_source_formats_are_parsed(spark):
    raw_dates = ["2026-09-09", "09/09/2026", "2026/09/09", "09-09-26", "2026-09-09 00:00:00"]
    assert apply_to_values(spark, cleaning.parse_flexible_date, raw_dates) == [date(2026, 9, 9)] * 5


def test_impossible_or_empty_dates_become_null(spark):
    assert apply_to_values(spark, cleaning.parse_flexible_date, ["2031-02-30", "", None, "yesterday"]) == [None] * 4


def test_brazilian_and_plain_money_formats_are_parsed(spark):
    parsed_amounts = apply_to_values(spark, cleaning.parse_money_amount, ["1234.56", "R$ 1.234,56", "R$ 89,90", "abc"])
    assert parsed_amounts == [Decimal("1234.56"), Decimal("1234.56"), Decimal("89.90"), None]


@pytest.mark.parametrize("raw_text, expected_number", [("3", 3), ("-1", -1), ("two", None), ("", None), ("1.5", None)])
def test_whole_numbers(spark, raw_text, expected_number):
    assert apply_to_values(spark, cleaning.parse_whole_number, [raw_text]) == [expected_number]


def test_discount_rate_accepts_fraction_and_percentage(spark):
    parsed_rates = apply_to_values(spark, cleaning.parse_rate_between_zero_and_one, ["0.1", "10%", "1.5", ""])
    assert parsed_rates == [Decimal("0.1000"), Decimal("0.1000"), None, None]


def test_boolean_flags_in_many_spellings(spark):
    parsed_flags = apply_to_values(spark, cleaning.parse_boolean_flag, ["Y", "1", "yes", "TRUE", "N", "0", "false", "", "maybe"])
    assert parsed_flags == [True, True, True, True, False, False, False, None, None]


def test_brazilian_states_are_normalized_to_codes(spark):
    parsed_states = apply_to_values(spark, cleaning.normalize_brazilian_state, [" sp", "São Paulo", "rj", "N/A", "XX"])
    assert parsed_states == ["SP", "SP", "RJ", None, None]


def test_person_names_are_trimmed_and_capitalized(spark):
    assert apply_to_values(spark, cleaning.clean_person_name, ["  BRUNO  NASCIMENTO "]) == ["Bruno Nascimento"]


def test_known_misspellings_are_fixed_and_unknown_values_rejected(spark):
    def normalize_status(column):
        return cleaning.normalize_to_allowed_values(column, ["shipped", "cancelled", "delivered"], {"shiped": "shipped", "canceled": "cancelled"})

    assert apply_to_values(spark, normalize_status, ["shiped", "Canceled", "DELIVERED ", "lost"]) == ["shipped", "cancelled", "delivered", None]
