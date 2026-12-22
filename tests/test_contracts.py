"""Contract validation is plain Python, so these tests do not need Spark."""
from pipeline.contracts import contract_column_names, validate_file_format, validate_received_columns
from pipeline.naming import standardize_column_name


def test_column_names_are_standardized_to_snake_case():
    assert standardize_column_name("Customer ID") == "customer_id"
    assert standardize_column_name("  Order-Date ") == "order_date"
    assert standardize_column_name("unitPrice") == "unit_price"
    assert standardize_column_name("preçoUnitário") == "preco_unitario"


def test_columns_in_any_order_are_accepted(orders_contract):
    columns_in_reverse_order = list(reversed(contract_column_names(orders_contract)))
    assert validate_received_columns(orders_contract, columns_in_reverse_order).is_valid


def test_headers_with_different_spelling_are_matched_after_standardization(orders_contract):
    headers_as_a_person_would_type = [name.replace("_", " ").title() for name in contract_column_names(orders_contract)]
    assert validate_received_columns(orders_contract, headers_as_a_person_would_type).is_valid


def test_missing_required_column_rejects_the_file(orders_contract):
    columns_without_order_id = [name for name in contract_column_names(orders_contract) if name != "order_id"]
    validation = validate_received_columns(orders_contract, columns_without_order_id)
    assert not validation.is_valid
    assert validation.missing_required_columns == ["order_id"]


def test_missing_optional_column_is_accepted_and_reported(orders_contract):
    columns_without_discount = [name for name in contract_column_names(orders_contract) if name != "discount_pct"]
    validation = validate_received_columns(orders_contract, columns_without_discount)
    assert validation.is_valid
    assert validation.missing_optional_columns == ["discount_pct"]


def test_extra_columns_are_ignored_and_reported(orders_contract):
    validation = validate_received_columns(orders_contract, contract_column_names(orders_contract) + ["partner_ref"])
    assert validation.is_valid
    assert validation.extra_columns == ["partner_ref"]


def test_duplicated_columns_reject_the_file(orders_contract):
    validation = validate_received_columns(orders_contract, contract_column_names(orders_contract) + ["Order ID"])
    assert not validation.is_valid


def test_unaccepted_file_format_is_rejected(orders_contract):
    assert validate_file_format(orders_contract, "xlsx")
    assert not validate_file_format(orders_contract, "CSV")
