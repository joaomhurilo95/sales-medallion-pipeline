"""Paths and connection settings, read from environment variables with local defaults.

Inside Docker the values come from docker-compose.yml; running on the host, the defaults
point to the folders of this repository.
"""
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

RAW_PATH = Path(os.environ.get("RAW_PATH", PROJECT_ROOT / "data" / "raw"))
LAKE_PATH = Path(os.environ.get("LAKE_PATH", PROJECT_ROOT / "data" / "lake"))
RESULTS_PATH = Path(os.environ.get("RESULTS_PATH", PROJECT_ROOT / "results"))
CONTRACTS_PATH = Path(os.environ.get("CONTRACTS_PATH", PROJECT_ROOT / "contracts"))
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
