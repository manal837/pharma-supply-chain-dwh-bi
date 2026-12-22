from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.sensors.python import PythonSensor

from pharma_common import DEFAULT_ARGS, DUCKDB_POOL


def requested(context):
    return (context["dag_run"].conf or {}).get("cycle")


def check_sources(**context):
    from transformations.eci_master import source_ready
    return source_ready(int(context["ti"].xcom_pull(task_ids="select_cycle")))


def check_marts(**context):
    from transformations.eci_master import mart_readiness
    result = mart_readiness(int(context["ti"].xcom_pull(task_ids="select_cycle")))
    print(result)
    return result["ready"]


args = dict(DEFAULT_ARGS)
args.update(retry_delay=timedelta(seconds=30),
            max_retry_delay=timedelta(minutes=2))

with DAG(
    "pharma_00_enterprise_refresh",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=args,
    tags=["pharma", "enterprise", "simulation", "observability"],
) as dag:

    @task.short_circuit
    def run_enabled(**context):
        from transformations.eci_master import enabled
        return enabled(requested(context))

    @task
    def select_cycle(**context):
        from transformations.eci_master import choose_cycle
        return choose_cycle(requested(context))

    @task(sla=timedelta(minutes=10))
    def generate(cycle, **context):
        from data_generation.enterprise_sim import generate as generate_data
        from transformations.eci_master import measured
        measured(cycle, "generate", lambda: generate_data(cycle), context, 180)

    @task
    def stage_sources(cycle, **context):
        from transformations.eci_master import measured, prepare_sources
        measured(cycle, "stage_sources", lambda: prepare_sources(cycle), context, 60)

    source_sensor = PythonSensor(
        task_id="source_readiness_sensor",
        python_callable=check_sources,
        mode="reschedule", poke_interval=10, timeout=120,
    )

    @task(sla=timedelta(minutes=15))
    def batch(cycle, **context):
        from transformations.eci_master import measured, batch_ingest
        measured(cycle, "batch", lambda: batch_ingest(cycle), context, 120)

    @task(sla=timedelta(minutes=15))
    def telemetry(cycle, **context):
        from transformations.eci_master import measured, iot_ingest
        measured(cycle, "telemetry", lambda: iot_ingest(cycle), context, 120)

    @task(pool=DUCKDB_POOL)
    def warehouse_build(cycle, **context):
        from transformations.eci_master import measured, warehouse
        measured(cycle, "warehouse_build", warehouse, context, 120)

    @task(pool=DUCKDB_POOL)
    def sdi(cycle, **context):
        from transformations.eci_master import measured, mart_group
        measured(cycle, "sdi", lambda: mart_group("sdi"), context, 60)

    @task(pool=DUCKDB_POOL)
    def iri(cycle, **context):
        from transformations.eci_master import measured, mart_group
        measured(cycle, "iri", lambda: mart_group("iri"), context, 60)

    @task(pool=DUCKDB_POOL)
    def cti(cycle, **context):
        from transformations.eci_master import measured, mart_group
        measured(cycle, "cti", lambda: mart_group("cti"), context, 60)

    marts_sensor = PythonSensor(
        task_id="cross_mart_readiness_sensor",
        python_callable=check_marts,
        mode="reschedule", poke_interval=15, timeout=180,
        pool=DUCKDB_POOL,
    )

    @task(pool=DUCKDB_POOL, sla=timedelta(minutes=25))
    def enterprise(cycle, **context):
        from transformations.eci_master import measured, build_enterprise
        measured(cycle, "enterprise", lambda: build_enterprise(cycle), context, 60)

    @task(pool=DUCKDB_POOL)
    def publish(cycle, **context):
        from transformations.eci_master import measured, publish_all
        measured(cycle, "publish", publish_all, context, 120)

    @task(pool=DUCKDB_POOL)
    def observability(cycle, **context):
        from transformations.eci_master import measured, collect_observability
        measured(cycle, "observability", collect_observability, context, 60)

    @task
    def finish(cycle, **context):
        from transformations.eci_master import finalize
        return finalize(cycle, context)

    gate = run_enabled()
    cycle = select_cycle()
    gate >> cycle
    cycle >> generate(cycle) >> stage_sources(cycle) >> source_sensor >> batch(cycle) >> telemetry(cycle) >> warehouse_build(cycle) >> sdi(cycle) >> iri(cycle) >> cti(cycle) >> marts_sensor >> enterprise(cycle) >> publish(cycle) >> observability(cycle) >> finish(cycle)
