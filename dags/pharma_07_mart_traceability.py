"""Phase 3 mart: cold chain, excursions, batch traceability, carrier OTIF"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from pharma_common import DEFAULT_ARGS, DUCKDB_POOL, log_failure

with DAG("pharma_07_mart_traceability", start_date=datetime(2026, 1, 1), schedule=None, catchup=False, default_args=DEFAULT_ARGS, params={"cycle": 1},
         tags=["pharma", "mart"], on_failure_callback=log_failure) as dag:

    @task(pool=DUCKDB_POOL, sla=timedelta(minutes=10))
    def build_mart():
        from transformations import build_warehouse
        files = ["00_common.sql", "30_coldchain.sql"]
        return build_warehouse.build_marts(files=files)

    @task
    def validate_mart(_):
        import duckdb
        from config import settings
        con = duckdb.connect(str(settings.DUCKDB_PATH), read_only=True)
        empty = [t for t in "mart.agg_iot_hourly,mart.shipment_cold_chain,mart.carrier_performance_monthly".split(",") if con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] == 0]
        con.close()
        if empty:
            raise ValueError(f"mart tables are empty: {empty}")

    validate_mart(build_mart())
