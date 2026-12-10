
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

from pharma_common import DEFAULT_ARGS, DUCKDB_POOL, log_failure


with DAG(
    "pharma_05_mart_sales_demand",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"cycle": 1},
    tags=["pharma", "mart"],
    on_failure_callback=log_failure
) as dag:

    @task(pool=DUCKDB_POOL, sla=timedelta(minutes=10))
    def build_mart():
        from transformations import build_warehouse

        files = [
            "00_common_phase1.sql",
            "10_sales_demand.sql",
            "11_sdi_serving.sql"
        ]

        return build_warehouse.build_marts(files=files)

    @task
    def validate_mart(_):
        import duckdb
        from config import settings

        tables = [
            "mart.sales_monthly",
            "mart.hospital_demand_monthly",
            "mart.medicine_velocity",
            "mart.sdi_sales",
            "mart.sdi_demand"
        ]

        connection = duckdb.connect(
            str(settings.DUCKDB_PATH),
            read_only=True
        )

        try:
            empty_tables = []

            for table in tables:
                count = connection.execute(
                    f"SELECT COUNT(*) FROM {table}"
                ).fetchone()[0]

                if count == 0:
                    empty_tables.append(table)

            if empty_tables:
                raise ValueError(
                    f"mart tables are empty: {empty_tables}"
                )
        finally:
            connection.close()

        return True

    @task
    def reconcile_sales(_):
        import duckdb
        from config import settings

        connection = duckdb.connect(
            str(settings.DUCKDB_PATH),
            read_only=True
        )

        try:
            fact_revenue = connection.execute(
                """
                SELECT COALESCE(SUM(net_sales_realized_usd), 0)
                FROM dwh.fact_pharmacy_sales
                """
            ).fetchone()[0]

            mart_revenue = connection.execute(
                """
                SELECT COALESCE(SUM(net_sales_realized_usd), 0)
                FROM mart.sales_monthly
                """
            ).fetchone()[0]

            difference = abs(fact_revenue - mart_revenue)

            if difference > 0.01:
                raise ValueError(
                    f"sales revenue mismatch: "
                    f"warehouse={fact_revenue:.2f}, "
                    f"mart={mart_revenue:.2f}"
                )

            print(f"Sales revenue reconciled: ${mart_revenue:,.2f}")
        finally:
            connection.close()

        return True

    @task
    def generate_kpi_summary(_):
        import duckdb
        from config import settings

        connection = duckdb.connect(
            str(settings.DUCKDB_PATH),
            read_only=True
        )

        try:
            sales = connection.execute(
                """
                SELECT
                    COUNT(*) AS transactions,
                    SUM(qty_sold_packs) AS packs_sold,
                    SUM(net_sales_realized_usd) AS revenue
                FROM dwh.fact_pharmacy_sales
                """
            ).fetchone()

            demand = connection.execute(
                """
                SELECT
                    SUM(requested_qty_packs),
                    SUM(unfulfilled_demand_packs)
                FROM mart.hospital_demand_monthly
                """
            ).fetchone()

            requested = demand[0] or 0
            unfulfilled = demand[1] or 0

            unfulfilled_percentage = 0

            if requested > 0:
                unfulfilled_percentage = (
                    unfulfilled / requested
                ) * 100

            summary = {
                "sales_transactions": sales[0],
                "packs_sold": sales[1],
                "sales_revenue_usd": round(sales[2] or 0, 2),
                "unfulfilled_demand_percentage": round(
                    unfulfilled_percentage, 2
                )
            }

            print("Sales and Demand KPI Summary")
            for name, value in summary.items():
                print(f"{name}: {value}")

            return summary
        finally:
            connection.close()

    built = build_mart()
    validated = validate_mart(built)
    reconciled = reconcile_sales(validated)
    generate_kpi_summary(reconciled)
