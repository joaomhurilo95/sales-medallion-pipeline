"""Step 4 of 4: writes the mirror tables and publishes them to PostgreSQL with a blue-green swap.

If the loaded copy does not match the mirror, the publication fails and the product keeps
reading the previous version.
"""
from datetime import timedelta

from common.sales_settings import create_sales_dag, run_sales_job

with create_sales_dag(
    dag_id="sales_04_gold_to_serving",
    description="Mirror tables, reconciliation and blue-green publication",
    documentation=__doc__,
    maximum_duration=timedelta(minutes=30),
    is_last_dag=True,
):
    run_sales_job("gold_to_mirror") >> run_sales_job("publish_to_serving")
