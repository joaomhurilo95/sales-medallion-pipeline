"""Names and defaults of the sales pipeline, on top of the reusable functions in dag_library.py.

The DAGs form a chain. Each one triggers the next when all of its tasks succeed:

    sales_01_raw_to_bronze -> sales_02_bronze_to_silver -> sales_03_silver_to_gold -> sales_04_gold_to_serving

Why one DAG per layer instead of a single long DAG:
- a failure in one layer is fixed and re-run there, without touching the layers already loaded;
- each layer has its own timeout, retries and (in production) its own cluster size;
- a layer can be re-run alone, by turning off "run_next_dag" in the trigger form.
"""
from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator

from common.dag_library import (
    RUN_NEXT_DAG_FIELD,
    checkbox_field,
    create_dag,
    date_field,
    run_python_module,
    trigger_next_dag,
)

ENTITIES = ("customers", "orders")
BATCH_DATE_TEMPLATE = "{{ params.batch_date }}"


def create_sales_dag(
    dag_id: str,
    description: str,
    documentation: str,
    maximum_duration: timedelta,
    is_last_dag: bool = False,
) -> DAG:
    """DAG of the sales chain. The last one has no "run_next_dag" field, since nothing follows it."""
    form_fields = {
        "batch_date": date_field("2026-12-20", "Date in the raw file names (YYYY-MM-DD)"),
    }
    if not is_last_dag:
        form_fields[RUN_NEXT_DAG_FIELD] = checkbox_field(
            True, "Turn off to run only this layer, without starting the next DAG"
        )
    return create_dag(
        dag_id=dag_id,
        description=description,
        documentation=documentation,
        maximum_duration=maximum_duration,
        form_fields=form_fields,
        tags=["sales", "medallion"],
    )


def run_sales_job(job_name: str, entity_name: str = None) -> BashOperator:
    """Task that runs one PySpark job of the sales pipeline for the chosen batch date."""
    task_id = f"{job_name}_{entity_name}" if entity_name else job_name
    entity_argument = f"--entity {entity_name} " if entity_name else ""
    return run_python_module(
        task_id=task_id,
        module_name=f"jobs.{job_name}",
        arguments=f"{entity_argument}--batch-date {BATCH_DATE_TEMPLATE}",
    )


def trigger_next_sales_dag(next_dag_id: str) -> ShortCircuitOperator:
    """Starts the next DAG of the sales chain with the same batch date."""
    return trigger_next_dag(next_dag_id, values_to_pass={"batch_date": BATCH_DATE_TEMPLATE})
