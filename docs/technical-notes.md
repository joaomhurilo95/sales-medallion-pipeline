# Technical notes

For engineers: how the pipeline is built and why. For the short version, see the [README](../README.md);
to follow real rows through each step, see the [step-by-step example](step-by-step.md).

## Why it is built this way

| Decision | Reason |
|---|---|
| Data contract per entity (`app/contracts/*.yaml`) | The source team and the data team agree on what is sent. Files that break it are stopped before they pollute the lake, with a readable reason. |
| Bronze keeps everything as text | A bad value never makes a load fail or disappear; bronze is a faithful, queryable copy of what was received. |
| Silver flags instead of dropping | Errors (no price, no key) keep a row out of gold; warnings (bad e-mail) do not. Both stay visible in silver, so problems can be reported back to the source. |
| Business rules only in gold | Cleaning and business logic change for different reasons and are owned by different people. |
| One DAG per layer | A failure is fixed and re-run in its own layer; each layer has its own time limit and, in production, its own cluster size. The run id is shared, so a batch can be followed across the chain. |
| Mirror table | The lake keeps an exact copy of what the product serves, so both sides can be compared after every load. |
| Blue-green publication | The product reads a view; a new version is loaded aside, reconciled, then the view is switched in one transaction. No downtime, instant rollback. |
| "EMR-local" image | Same Spark / Java / Delta versions as Amazon EMR 7.x, so code tested on a laptop behaves the same on the cluster. |

## Repository layout

```
app/contracts/        data contracts (expected columns, types, allowed values, accepted formats)
app/pipeline/         shared library: contracts, readers, cleaning, data quality, silver, gold, mirror, serving
app/jobs/             one entry point per layer transition (python -m jobs.<name>)
app/dags/             four chained Airflow DAGs, one per layer transition
app/dags/common/      dag_library.py (reusable in any pipeline) and sales_settings.py (sales defaults)
tests/            unit tests for contracts, cleaning rules, silver and gold
app/docker/           EMR-local image, Airflow image, Postgres init
input_data/         sample input files (fictional)
app/scripts/          sample data generator
docs/             list of the data issues planted in the sample files
```

## The layers

**raw → bronze** (`app/jobs/raw_to_bronze.py`). Finds the batch's files in any accepted format, standardizes
headers to snake_case and validates them against the contract: required columns present (any order),
no duplicated columns, extra columns ignored and logged. Rejected files are copied to
`output_data/lake/quarantine/<entity>/<batch>/` with a `.rejection.json`. Accepted rows get `_source_file`,
`_source_format`, `_ingested_at` and `_batch_id`. Re-running a batch replaces only that batch.

**bronze → silver** (`app/jobs/bronze_to_silver.py`, rules in `app/pipeline/silver.py` and `app/pipeline/cleaning.py`).
Types every column, normalizes domains (status, payment method, state code), fixes known misspellings,
keeps the latest version of each key, adds `_row_hash`, `_is_valid`, `_dq_errors` and `_dq_warnings`.
See [data-issues.md](data-issues.md) for every problem in the sample files and where it is fixed.

**silver → gold** (`app/jobs/silver_to_gold.py`, rules in `app/pipeline/gold.py`).
- `fact_orders`: one row per valid order with customer attributes, gross / discount / net amounts and a revenue flag.
- `customer_sales_summary`: per customer, total orders, units, net revenue, average ticket, first and last order,
  most purchased product and favourite category.

**gold → mirror → serving** (`app/jobs/gold_to_mirror.py`, `app/jobs/publish_to_serving.py`, `app/pipeline/serving.py`).
The mirror is projected onto the serving schema. Publication loads the inactive copy
(`serving.<table>_blue` or `_green`), compares row count and a control sum with the mirror, and only then
points the view `serving.<table>` to it, logging the swap in `serving.publication_log`.

## From local to production

| Here | In production |
|---|---|
| Local folder `output_data/lake` | S3 (`s3a://...`), same Delta tables |
| Spark `local[*]` inside the task | `EmrAddStepsOperator` / EMR Serverless, same job code |
| Manual trigger | S3 sensor or schedule |
| PostgreSQL view swap | Elasticsearch alias swap or ClickHouse `REPLACE PARTITION`, same blue-green idea |
| `.env` with demo credentials | Secrets Manager / Airflow connections |

## Tests and manual runs

```bash
docker compose --profile tools run --rm emr-local python3 -m pytest -q tests                # data rules
docker compose exec airflow python -m pytest -q /opt/project/tests/test_dags.py             # Airflow DAGs
docker compose --profile tools run --rm emr-local python3 -m jobs.raw_to_bronze --entity orders --batch-date 2026-12-20
make pipeline                              # whole pipeline without Airflow (Linux/macOS)
```
