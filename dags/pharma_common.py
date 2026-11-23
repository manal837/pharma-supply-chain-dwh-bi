
import os
import sys
from datetime import timedelta

project_path = os.environ.get(
    "PHARMA_HOME",
    os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
)

sys.path.insert(0, project_path)

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=45)
}

DUCKDB_POOL = "duckdb_writer"


def log_failure(context):
    from ingestion import db

    task = context["task_instance"]
    params = context.get("params") or {}
    cycle = params.get("cycle", 0)
    stage = f"{task.dag_id}.{task.task_id}"
    error = str(context.get("exception"))[:900]

    pg = db.connect(autocommit=True)

    try:
        cursor = pg.cursor()
        cursor.execute(
            """
            INSERT INTO meta.refresh_log
                (cycle_no, stage, finished_at, status, detail)
            VALUES (%s, %s, now(), 'FAILED', %s)
            """,
            (cycle, stage, error)
        )
    finally:
        pg.close()


def cycle_of(context_params):
    return int(context_params.get("cycle", 1))
