"""DAG structure tests. They need Airflow, so they are skipped in the EMR-local image."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag

DAGS_FOLDER = Path(__file__).parent.parent / "app" / "dags"
NEXT_DAG_BY_DAG = {
    "sales_01_raw_to_bronze": "sales_02_bronze_to_silver",
    "sales_02_bronze_to_silver": "sales_03_silver_to_gold",
    "sales_03_silver_to_gold": "sales_04_gold_to_serving",
}
LAST_DAG = "sales_04_gold_to_serving"


@pytest.fixture(scope="module")
def loaded_dags():
    dag_bag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
    assert dag_bag.import_errors == {}
    return dag_bag.dags


def test_airflow_finds_the_four_dags(loaded_dags):
    assert set(loaded_dags) == {*NEXT_DAG_BY_DAG, LAST_DAG}


@pytest.mark.parametrize("dag_id, next_dag_id", NEXT_DAG_BY_DAG.items())
def test_each_dag_triggers_the_next_after_checking_the_form(loaded_dags, dag_id, next_dag_id):
    trigger_task = loaded_dags[dag_id].get_task(f"trigger_{next_dag_id}")
    assert trigger_task.trigger_dag_id == next_dag_id
    assert trigger_task.upstream_task_ids == {"check_run_next_dag"}


@pytest.mark.parametrize("dag_id", NEXT_DAG_BY_DAG)
def test_jobs_finish_before_the_next_dag_is_checked(loaded_dags, dag_id):
    dag = loaded_dags[dag_id]
    job_task_ids = {task.task_id for task in dag.tasks if task.task_type == "BashOperator"}
    assert job_task_ids
    assert dag.get_task("check_run_next_dag").upstream_task_ids == job_task_ids


def test_only_the_last_dag_has_no_run_next_dag_field(loaded_dags):
    assert all("run_next_dag" in loaded_dags[dag_id].params for dag_id in NEXT_DAG_BY_DAG)
    assert set(loaded_dags[LAST_DAG].params) == {"batch_date"}


def test_every_task_uses_the_default_retries(loaded_dags):
    assert all(task.retries == 1 for dag in loaded_dags.values() for task in dag.tasks)
