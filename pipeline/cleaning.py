"""Reusable column-level cleaning functions for the silver layer.

Each function receives a Spark Column with raw text and returns a typed Column.
Values that cannot be parsed become NULL; the silver builders then record why in `_dq_errors`.
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

ACCEPTED_DATE_PATTERNS = ("yyyy-MM-dd", "dd/MM/yyyy", "yyyy/MM/dd", "dd-MM-yy")

TRUE_TEXT_VALUES = ("true", "t", "1", "y", "yes", "sim", "s")
FALSE_TEXT_VALUES = ("false", "f", "0", "n", "no", "nao", "não")

BRAZILIAN_STATE_CODES = (
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
    "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
)
BRAZILIAN_STATE_NAMES_TO_CODES = {
    "SAO PAULO": "SP", "RIO DE JANEIRO": "RJ", "MINAS GERAIS": "MG", "PARANA": "PR",
    "RIO GRANDE DO SUL": "RS", "PERNAMBUCO": "PE", "BAHIA": "BA", "SANTA CATARINA": "SC",
}


def clean_text(text_column: Column) -> Column:
    """Trims, collapses repeated spaces and turns empty strings into NULL."""
    collapsed_text = F.regexp_replace(F.trim(text_column), r"\s+", " ")
    return F.when(collapsed_text == "", F.lit(None)).otherwise(collapsed_text)


def clean_lowercase_code(text_column: Column) -> Column:
    """For domain codes such as status or payment method: clean text in lower case."""
    return F.lower(clean_text(text_column))


def clean_person_name(text_column: Column) -> Column:
    """"  BRUNO NASCIMENTO " -> "Bruno Nascimento"."""
    return F.initcap(F.lower(clean_text(text_column)))


def parse_flexible_date(text_column: Column) -> Column:
    """Accepts the date formats seen in the sources, plus ISO timestamps ("2026-09-09 00:00:00").

    Impossible dates such as 2031-02-30 return NULL.
    """
    first_ten_characters = F.substring(clean_text(text_column), 1, 10)
    return F.coalesce(*[F.to_date(first_ten_characters, pattern) for pattern in ACCEPTED_DATE_PATTERNS])


def parse_money_amount(text_column: Column) -> Column:
    """Accepts "1234.56" and Brazilian format "R$ 1.234,56". Returns decimal(12,2)."""
    without_currency = F.regexp_replace(clean_text(text_column), r"(?i)r\$|\s", "")
    uses_comma_as_decimal_separator = without_currency.contains(",")
    normalized_number = F.when(
        uses_comma_as_decimal_separator,
        F.regexp_replace(F.regexp_replace(without_currency, r"\.", ""), ",", "."),
    ).otherwise(without_currency)
    return F.when(normalized_number.rlike(r"^-?\d+(\.\d+)?$"), normalized_number.cast("decimal(12,2)"))


def parse_whole_number(text_column: Column) -> Column:
    """"3" -> 3; "two", "" or "1.5" -> NULL."""
    cleaned_text = clean_text(text_column)
    return F.when(cleaned_text.rlike(r"^-?\d+$"), cleaned_text.cast("int"))


def parse_rate_between_zero_and_one(text_column: Column) -> Column:
    """Discount rate: "0.1" -> 0.1, "10%" -> 0.1. Values outside [0, 1] return NULL."""
    cleaned_text = F.regexp_replace(clean_text(text_column), ",", ".")
    is_percentage_text = cleaned_text.endswith("%")
    number_text = F.regexp_replace(cleaned_text, "%", "")
    numeric_value = F.when(number_text.rlike(r"^\d+(\.\d+)?$"), number_text.cast("decimal(9,4)"))
    rate_value = F.when(is_percentage_text, numeric_value / 100).otherwise(numeric_value)
    return F.when((rate_value >= 0) & (rate_value <= 1), rate_value.cast("decimal(5,4)"))


def parse_boolean_flag(text_column: Column) -> Column:
    """"Y", "1", "yes", "TRUE" -> true; "N", "0", "no" -> false; anything else -> NULL."""
    normalized_text = F.lower(clean_text(text_column))
    return (
        F.when(normalized_text.isin(*TRUE_TEXT_VALUES), F.lit(True))
        .when(normalized_text.isin(*FALSE_TEXT_VALUES), F.lit(False))
    )


def normalize_brazilian_state(text_column: Column) -> Column:
    """" sp", "São Paulo" -> "SP"; "N/A" or unknown values -> NULL."""
    upper_text = F.upper(clean_text(text_column))
    without_accents = F.translate(upper_text, "ÁÀÂÃÉÊÍÓÔÕÚÇ", "AAAAEEIOOOUC")
    state_from_full_name = F.create_map(
        *[F.lit(value) for pair in BRAZILIAN_STATE_NAMES_TO_CODES.items() for value in pair]
    )[without_accents]
    return F.coalesce(
        F.when(without_accents.isin(*BRAZILIAN_STATE_CODES), without_accents),
        state_from_full_name,
    )


def normalize_to_allowed_values(text_column: Column, allowed_values: list, known_misspellings: dict = None) -> Column:
    """Lower-cases, fixes known misspellings ("shiped" -> "shipped") and keeps only allowed values."""
    normalized_text = clean_lowercase_code(text_column)
    if known_misspellings:
        misspelling_map = F.create_map(*[F.lit(value) for pair in known_misspellings.items() for value in pair])
        normalized_text = F.coalesce(misspelling_map[normalized_text], normalized_text)
    return F.when(normalized_text.isin(*allowed_values), normalized_text)
