"""Loading data contracts (contracts/*.yaml) and checking a file's columns against them."""
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from pipeline.naming import standardize_column_name
from pipeline.settings import CONTRACTS_PATH


@dataclass(frozen=True)
class ContractValidationResult:
    """Outcome of comparing the columns of one received file with its contract."""

    is_valid: bool
    missing_required_columns: list = field(default_factory=list)
    missing_optional_columns: list = field(default_factory=list)
    extra_columns: list = field(default_factory=list)
    failure_reasons: list = field(default_factory=list)


def load_contract(entity_name: str, contracts_folder: Path = CONTRACTS_PATH) -> dict:
    contract_file = Path(contracts_folder) / f"{entity_name}.yaml"
    if not contract_file.exists():
        raise FileNotFoundError(f"No data contract found for entity '{entity_name}' at {contract_file}")
    with open(contract_file, encoding="utf-8") as contract_stream:
        return yaml.safe_load(contract_stream)


def contract_column_names(contract: dict) -> list:
    return [column["name"] for column in contract["columns"]]


def contract_column_definition(contract: dict, column_name: str) -> dict:
    return next(column for column in contract["columns"] if column["name"] == column_name)


def validate_file_format(contract: dict, file_extension: str) -> list:
    accepted_formats = contract["source"]["accepted_formats"]
    if file_extension.lower() not in accepted_formats:
        return [f"format '{file_extension}' is not accepted (accepted: {', '.join(accepted_formats)})"]
    return []


def validate_received_columns(contract: dict, received_column_names: list) -> ContractValidationResult:
    """Compares received headers with the contract. Column order does not matter.

    Headers are standardized to snake_case before the comparison, so "Order ID" matches "order_id".
    """
    standardized_received_columns = [standardize_column_name(name) for name in received_column_names]
    received_column_set = set(standardized_received_columns)

    duplicated_columns = sorted(
        {name for name in standardized_received_columns if standardized_received_columns.count(name) > 1}
    )
    missing_required_columns = [
        column["name"] for column in contract["columns"]
        if column.get("required", False) and column["name"] not in received_column_set
    ]
    missing_optional_columns = [
        column["name"] for column in contract["columns"]
        if not column.get("required", False) and column["name"] not in received_column_set
    ]
    expected_column_set = set(contract_column_names(contract))
    extra_columns = sorted(received_column_set - expected_column_set)

    failure_reasons = []
    if missing_required_columns:
        failure_reasons.append(f"missing required columns: {', '.join(missing_required_columns)}")
    if duplicated_columns:
        failure_reasons.append(f"duplicated columns after standardization: {', '.join(duplicated_columns)}")
    if extra_columns and contract["source"].get("on_extra_columns") == "reject":
        failure_reasons.append(f"unexpected columns: {', '.join(extra_columns)}")

    return ContractValidationResult(
        is_valid=not failure_reasons,
        missing_required_columns=missing_required_columns,
        missing_optional_columns=missing_optional_columns,
        extra_columns=extra_columns,
        failure_reasons=failure_reasons,
    )
