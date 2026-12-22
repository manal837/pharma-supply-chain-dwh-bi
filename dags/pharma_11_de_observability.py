from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

with DAG(
    "pharma_11_de_observability",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["pharma", "monitoring"],
) as dag:

    @task
    def export_evidence():
        from analytics.eci_observability_export import export
        result = export(include_airflow=True)
        return {name: len(rows) for name, rows in result.items()}

    export_evidence()
