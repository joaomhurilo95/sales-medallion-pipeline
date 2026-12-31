"""Step 2 of 4: types, cleans and deduplicates each entity. Invalid rows are flagged, not dropped."""
from datetime import timedelta

from common.sales_settings import ENTITIES, create_sales_dag, run_sales_job, trigger_next_sales_dag

with create_sales_dag(
    dag_id="sales_02_bronze_to_silver",
    description="Cleaning, typing, deduplication and quality flags",
    documentation=__doc__,
    maximum_duration=timedelta(minutes=30),
):
    silver_loads = [run_sales_job("bronze_to_silver", entity_name) for entity_name in ENTITIES]

    silver_loads >> trigger_next_sales_dag("sales_03_silver_to_gold")
