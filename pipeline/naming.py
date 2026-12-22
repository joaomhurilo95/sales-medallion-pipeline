"""Column-name standardization applied when a file enters bronze."""
import re
import unicodedata


def standardize_column_name(raw_column_name: str) -> str:
    """Turns any header into snake_case ASCII.

    "Customer ID" -> "customer_id", "  Order-Date " -> "order_date", "preçoUnitário" -> "preco_unitario".
    """
    without_accents = unicodedata.normalize("NFKD", raw_column_name).encode("ascii", "ignore").decode("ascii")
    with_word_breaks = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", without_accents.strip())
    only_safe_characters = re.sub(r"[^0-9a-zA-Z]+", "_", with_word_breaks)
    return only_safe_characters.strip("_").lower()
