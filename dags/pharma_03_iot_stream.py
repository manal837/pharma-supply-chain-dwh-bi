
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

from pharma_common import DEFAULT_ARGS, log_failure


with DAG(
    "pharma_03_iot_stream",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"cycle": 1, "micro_batches": 24},
    tags=["pharma", "streaming"],
    on_failure_callback=log_failure
) as dag:

    @task(sla=timedelta(minutes=10))
    def replay(**context):
        from config import settings
        from ingestion import stream_sim

        cycle = int(context["dag_run"].conf.get("cycle", 1))

        folder = settings.GENERATED_DIR / f"cycle_{cycle:02d}"
        files = folder.glob("07_iot_streaming_data_cycle*.csv")
        file = next(files)

        batch_count = int(context["params"]["micro_batches"])

        return stream_sim.replay(
            file,
            micro_batches=batch_count,
            tag=f"c{cycle:02d}"
        )

    replay()
