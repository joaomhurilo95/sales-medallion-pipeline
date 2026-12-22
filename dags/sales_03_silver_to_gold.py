"""Step 3 of 4: joins orders with customers and calculates the business metrics."""
from datetime import timedelta

from common.sales_settings import create_sales_dag, run_sales_job, trigger_next_sales_dag

with create_sales_dag(
    dag_id="sales_03_silver_to_gold",
    description="Business rules: joins, calculated amounts and customer summary",
    documentation=__doc__,
    maximum_duration=timedelta(minutes=45),
):
    run_sales_job("silver_to_gold") >> trigger_next_sales_dag("sales_04_gold_to_serving")
