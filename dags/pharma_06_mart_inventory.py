from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

from pharma_common import DEFAULT_ARGS, DUCKDB_POOL, log_failure


with DAG(
    "pharma_06_mart_inventory",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"cycle": 1},
    tags=["pharma", "inventory", "mart"],
    on_failure_callback=log_failure
) as dag:

    @task(pool=DUCKDB_POOL, sla=timedelta(minutes=10))
    def build_mart():
        from transformations import build_warehouse

        files = [
            "00_common.sql",
            "20_inventory.sql",
            "21_inventory_serving.sql"
        ]

        return build_warehouse.build_marts(files=files)

    @task(pool=DUCKDB_POOL)
    def validate_mart(_):
        import duckdb
        from config import settings

        tables = [
            "agg_inventory_position",
            "inventory_current",
            "stock_health",
            "warehouse_utilization_daily",
            "fefo_check_monthly",
            "supply_flow_monthly",
            "plant_performance_monthly",
            "iri_stock_health",
            "iri_expiry",
            "iri_fefo",
            "iri_inventory_history",
            "iri_warehouse_capacity",
            "iri_supply_flow"
        ]

        con = duckdb.connect(
            str(settings.DUCKDB_PATH),
            read_only=True
        )

        try:
            counts = {}

            for table in tables:
                count = con.execute(
                    f"SELECT COUNT(*) FROM mart.{table}"
                ).fetchone()[0]

                if count == 0:
                    raise ValueError(f"{table} is empty")

                counts[table] = count

            # i reconcile the latest inventory value
            fact_value = con.execute("""
                SELECT SUM(closing_value_cost_usd)
                FROM dwh.fact_inventory_snapshot
                WHERE snapshot_date = (
                    SELECT as_of_inventory
                    FROM mart.params
                )
            """).fetchone()[0]

            stock_value = con.execute("""
                SELECT SUM(value_cost_usd)
                FROM mart.iri_stock_health
            """).fetchone()[0]

            expiry_value = con.execute("""
                SELECT SUM(value_cost_usd)
                FROM mart.iri_expiry
            """).fetchone()[0]

            if abs(fact_value - stock_value) > 0.01:
                raise ValueError("stock value mismatch")

            if abs(fact_value - expiry_value) > 0.01:
                raise ValueError("expiry value mismatch")

            invalid_fefo = con.execute("""
                SELECT COUNT(*)
                FROM mart.iri_fefo
                WHERE proxy_violation_lot_days > eligible_lot_days
                   OR eligible_lot_days > shipping_lot_days
                   OR proxy_compliant_lot_days < 0
            """).fetchone()[0]

            if invalid_fefo:
                raise ValueError("invalid FEFO calculations")

            invalid_expiry = con.execute("""
                SELECT COUNT(*)
                FROM mart.iri_expiry
                WHERE expiry_value_30d > expiry_value_60d
                   OR expiry_value_60d > expiry_value_90d
                   OR (
                       days_to_expiry < 0
                       AND expiry_value_90d <> 0
                   )
            """).fetchone()[0]

            if invalid_expiry:
                raise ValueError("invalid expiry exposure")

            invalid_replenishment = con.execute("""
                SELECT COUNT(*)
                FROM mart.iri_stock_health
                WHERE replenishment_qty_packs < 0
                   OR replenishment_value_cost_usd < 0
            """).fetchone()[0]

            if invalid_replenishment:
                raise ValueError("invalid replenishment")

            return {
                "tables": counts,
                "inventory_value": round(fact_value, 2),
                "validation": "passed"
            }

        finally:
            con.close()

    @task(pool=DUCKDB_POOL)
    def publish_serving(validation):
        from bi import refresh_serving

        result = refresh_serving.publish()

        return {
            "validation": validation,
            "publication": result
        }

    publish_serving(validate_mart(build_mart()))