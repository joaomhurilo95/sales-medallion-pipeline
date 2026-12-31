"""Paths and connection settings, read from environment variables with local defaults.

Inside Docker the values come from docker-compose.yml; running on the host, the defaults
point to the folders of this repository.
"""
import os
from pathlib import Path

APP_FOLDER = Path(__file__).resolve().parents[1]
PROJECT_ROOT = APP_FOLDER.parent

RAW_PATH = Path(os.environ.get("RAW_PATH", PROJECT_ROOT / "input_data"))
LAKE_PATH = Path(os.environ.get("LAKE_PATH", PROJECT_ROOT / "output_data" / "lake"))
RESULTS_PATH = Path(os.environ.get("RESULTS_PATH", PROJECT_ROOT / "output_data"))
CONTRACTS_PATH = Path(os.environ.get("CONTRACTS_PATH", APP_FOLDER / "contracts"))
QUARANTINE_PATH = LAKE_PATH / "quarantine"

SERVING_DB_URL = os.environ.get(
    "SERVING_DB_URL", "postgresql://pipeline:change-me-local-only@localhost:5432/serving"
)

ENTITIES = ("customers", "orders")

# Statuses that count as revenue in the gold layer.
REVENUE_ORDER_STATUSES = ("processing", "shipped", "delivered")


def lake_table_path(layer_name: str, table_name: str) -> str:
    """Location of a Delta table in the lake, e.g. lake_table_path("silver", "orders")."""
    return str(LAKE_PATH / layer_name / table_name)
