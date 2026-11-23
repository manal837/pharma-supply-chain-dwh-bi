
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

from pharma_common import DEFAULT_ARGS, DUCKDB_POOL, log_failure


with DAG(
    "pharma_04_warehouse_build",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"cycle": 1},
    tags=["pharma", "warehouse"],
    on_failure_callback=log_failure
) as dag:

    @task(pool=DUCKDB_POOL, sla=timedelta(minutes=20))
    def build_dimensions_and_facts():
        from transformations import build_warehouse

        return build_warehouse.build(marts=False)

    build_dimensions_and_facts()
