from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

from pharma_common import DEFAULT_ARGS, DUCKDB_POOL, log_failure


with DAG(
    "pharma_00_cti_refresh",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    tags=["pharma", "cold-chain", "streaming"],
    on_failure_callback=log_failure
) as dag:

    @task(
        pool=DUCKDB_POOL,
        sla=timedelta(minutes=5)
    )
    def refresh_cold_chain(**context):

        from transformations.cti_refresh import refresh

        conf = context["dag_run"].conf or {}

        return refresh(
            cycle=int(conf.get("cycle", 0)),
            mode=conf.get("mode", "auto")
        )

    refresh_cold_chain()
