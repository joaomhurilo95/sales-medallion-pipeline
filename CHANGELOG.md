# Changelog

All notable changes to this project. Dates are YYYY-MM-DD.

## [Unreleased]

### Added
- Data contracts for customers and orders, with quarantine for files that break them.
- Medallion layers in Delta Lake (bronze, silver, gold) and mirror tables for reconciliation.
- Blue-green publication to PostgreSQL, blocked when totals do not match the mirror.
- Four chained Airflow DAGs, one per layer transition.
- EMR-local and Airflow Docker images, unit tests and a sample data generator.
- Reusable DAG library (`dags/common/dag_library.py`) and DAG tests.
- `run_next_dag` checkbox in the trigger form, to re-run a single layer.
- `results/` folder with CSV copies of the published tables and of the rejected orders.
- Executive README with diagram and narrated video, step-by-step example with real tables, and technical notes.
