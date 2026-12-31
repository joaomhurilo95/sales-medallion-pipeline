"""Step 1 of 4: validates the received files against their data contracts and loads bronze.

This is the DAG to start by hand. Files that break the contract go to quarantine.
"""
from datetime import timedelta

from common.sales_settings import ENTITIES, create_sales_dag, run_sales_job, trigger_next_sales_dag

with create_sales_dag(
    dag_id="sales_01_raw_to_bronze",
    description="Data contract validation and bronze load",
    documentation=__doc__,
    maximum_duration=timedelta(minutes=30),
):
    bronze_loads = [run_sales_job("raw_to_bronze", entity_name) for entity_name in ENTITIES]

    bronze_loads >> trigger_next_sales_dag("sales_02_bronze_to_silver")
