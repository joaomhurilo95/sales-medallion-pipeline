"""Reusable functions to create Airflow DAGs. Nothing here knows about a specific pipeline.

A new pipeline reuses this file as it is and keeps its own names and defaults in a small
settings module (see sales_settings.py).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

PROJECT_FOLDER = "/opt/project/app"
RUN_NEXT_DAG_FIELD = "run_next_dag"


def date_field(default_date: str, description: str) -> Param:
    """Date picker in the "Trigger DAG" form."""
    return Param(default_date, type="string", format="date", description=description)


def checkbox_field(default_value: bool, description: str) -> Param:
    """On/off switch in the "Trigger DAG" form."""
    return Param(default_value, type="boolean", description=description)


def create_dag(
    dag_id: str,
    description: str,
    documentation: str,
    maximum_duration: timedelta,
    form_fields: dict[str, Param],
    tags: list[str],
    schedule=None,
) -> DAG:
    """DAG with the team's defaults. `schedule=None` means it only starts by hand or by another DAG."""
    return DAG(
        dag_id=dag_id,
        description=description,
        doc_md=documentation,
        schedule=schedule,
        start_date=datetime(2026, 12, 1),
        catchup=False,                    # do not run the past dates that were missed
        max_active_runs=1,                # two runs never write to the same tables at once
        is_paused_upon_creation=False,    # a paused DAG would silently hold the chain
        dagrun_timeout=maximum_duration,
        default_args={
            "owner": "data-engineering",
            "retries": 1,
            "retry_delay": timedelta(minutes=1),
        },
        params=form_fields,
        tags=tags,
    )


def run_python_module(task_id: str, module_name: str, arguments: str = "") -> BashOperator:
    """Task that runs a Python module, with the same command a person would type."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT_FOLDER} && python -m {module_name} {arguments}".strip(),
    )


def should_run_next_dag(params: dict) -> bool:
    """Reads the checkbox of the form. Airflow fills in `params` when the task runs."""
    return params[RUN_NEXT_DAG_FIELD]


def trigger_next_dag(next_dag_id: str, values_to_pass: dict[str, str]) -> ShortCircuitOperator:
    """Starts the next DAG of the chain, unless the checkbox was turned off in the form.

    The next DAG gets the same run id, which makes one batch easy to follow across the chain.
    If this task is re-run, the existing run of the next DAG is restarted instead of failing
    as a duplicate.
    """
    check_form = ShortCircuitOperator(
        task_id="check_run_next_dag",
        python_callable=should_run_next_dag,
    )
    trigger = TriggerDagRunOperator(
        task_id=f"trigger_{next_dag_id}",
        trigger_dag_id=next_dag_id,
        trigger_run_id="{{ run_id }}",
        conf=values_to_pass,
        reset_dag_run=True,
        wait_for_completion=False,
    )
    check_form >> trigger
    return check_form
