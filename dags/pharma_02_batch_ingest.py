
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.sensors.python import PythonSensor

from pharma_common import DEFAULT_ARGS, log_failure


def files_present(**context):
    from config import settings

    cycle = int(context["dag_run"].conf.get("cycle", 1))
    folder = settings.LANDING_DIR / f"cycle_{cycle:02d}"

    csv_files = list(folder.glob("*.csv"))
    excel_files = list(folder.glob("*.xlsx"))

    return bool(csv_files or excel_files)


with DAG(
    "pharma_02_batch_ingest",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"cycle": 1},
    tags=["pharma", "ingestion"],
    on_failure_callback=log_failure
) as dag:

    wait_for_files = PythonSensor(
        task_id="wait_for_landing_files",
        python_callable=files_present,
        mode="reschedule",
        poke_interval=30,
        timeout=3600
    )

    @task(sla=timedelta(minutes=15))
    def scan_and_load(**context):
        from config import settings
        from ingestion import file_watcher

        cycle = int(context["dag_run"].conf.get("cycle", 1))
        folder = settings.LANDING_DIR / f"cycle_{cycle:02d}"

        results = file_watcher.scan_once(folder)
        failed_files = []

        for result in results:
            if result["status"] not in ("SUCCESS", "SKIPPED_DUPLICATE_FILE"):
                failed_files.append(result)

        if failed_files:
            raise RuntimeError(f"ingestion failures: {failed_files}")

        summary = []

        for result in results:
            summary.append({
                "file": result["file"],
                "status": result["status"],
                "valid": result.get("valid"),
                "rejected": result.get("rejected")
            })

        return summary

    @task
    def dq_gate(load_results):
        from config import settings

        minimum_quality = settings.RULES["dq_min_quality_pct"]

        for result in load_results:
            valid = result["valid"] or 0
            rejected = result["rejected"] or 0

            total = valid + rejected

            if total == 0:
                continue

            quality = 100.0 * valid / total

            if quality < minimum_quality:
                raise ValueError(
                    f"quality below {minimum_quality}% for "
                    f"{result['file']}: "
                    f"valid={valid}, rejected={rejected} "
                    f"-> quarantined rows need review"
                )

    load_results = scan_and_load()
    quality_check = dq_gate(load_results)

    wait_for_files >> load_results >> quality_check
