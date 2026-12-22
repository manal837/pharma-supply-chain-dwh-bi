import os
from pathlib import Path
from uuid import uuid4

import duckdb

from config import settings
from analytics.eci_build import TABLES


def publish():
    source = Path(settings.DUCKDB_PATH).resolve()

    target = source.with_name(
        "pharma_eci_serving.duckdb"
    )

    temp = source.with_name(
        f"pharma_eci_{uuid4().hex}.tmp.duckdb"
    )

    con = duckdb.connect(str(temp))

    try:
        escaped = str(source).replace("'", "''")

        con.execute(
            f"ATTACH '{escaped}' AS wh (READ_ONLY)"
        )

        con.execute(
            "CREATE SCHEMA IF NOT EXISTS mart"
        )

        for table in TABLES:
            con.execute(f"""
                CREATE TABLE mart.{table} AS
                SELECT *
                FROM wh.mart.{table}
            """)

        columns = {
            row[0]
            for row in con.execute(
                "DESCRIBE wh.dwh.dim_medicine"
            ).fetchall()
        }

        priority = "medicine_key DESC"

        if "is_current" in columns:
            priority = """
                CASE
                    WHEN LOWER(CAST(is_current AS VARCHAR))
                        IN ('true', 'y', '1', 'yes')
                    THEN 0 ELSE 1
                END,
                medicine_key DESC
            """

        con.execute(f"""
            CREATE TABLE mart.eci_dim_product AS

            WITH keys AS (
                SELECT medicine_id
                FROM mart.eci_monthly_performance

                UNION

                SELECT medicine_id
                FROM mart.eci_current_position

                UNION

                SELECT medicine_id
                FROM mart.eci_supply_flow
            ),

            medicine AS (
                SELECT
                    medicine_id,
                    generic_name,
                    therapeutic_class,
                    cold_chain_flag,
                    ROW_NUMBER() OVER (
                        PARTITION BY medicine_id
                        ORDER BY {priority}
                    ) AS rn
                FROM wh.dwh.dim_medicine
            )

            SELECT
                k.medicine_id,
                COALESCE(
                    m.generic_name,
                    k.medicine_id
                ) AS generic_name,
                m.therapeutic_class,
                m.cold_chain_flag
            FROM keys k
            LEFT JOIN medicine m
                ON k.medicine_id = m.medicine_id
                AND m.rn = 1
            WHERE k.medicine_id IS NOT NULL
        """)

        con.execute("""
            CREATE TABLE mart.eci_dim_warehouse AS

            WITH keys AS (
                SELECT warehouse_id
                FROM mart.eci_monthly_performance

                UNION

                SELECT warehouse_id
                FROM mart.eci_current_position
            ),

            warehouse AS (
                SELECT
                    warehouse_id,
                    warehouse_name,
                    state,
                    city,
                    ROW_NUMBER() OVER (
                        PARTITION BY warehouse_id
                        ORDER BY warehouse_key DESC
                    ) AS rn
                FROM wh.dwh.dim_warehouse
            )

            SELECT
                k.warehouse_id,
                COALESCE(
                    w.warehouse_name,
                    k.warehouse_id
                ) AS warehouse_name,
                w.state,
                w.city
            FROM keys k
            LEFT JOIN warehouse w
                ON k.warehouse_id = w.warehouse_id
                AND w.rn = 1
            WHERE k.warehouse_id IS NOT NULL
        """)

        con.execute("""
            CREATE TABLE mart.eci_dim_month AS

            WITH months AS (
                SELECT month_start
                FROM mart.eci_monthly_performance

                UNION

                SELECT month_start
                FROM mart.eci_supply_flow
            )

            SELECT
                month_start,
                YEAR(month_start) AS calendar_year,
                QUARTER(month_start) AS calendar_quarter,
                MONTH(month_start) AS month_number,
                STRFTIME(
                    month_start, '%b %Y'
                ) AS month_label,
                YEAR(month_start) * 100
                    + MONTH(month_start) AS month_sort
            FROM months
            WHERE month_start IS NOT NULL
        """)

        con.execute("""
            CREATE TABLE mart.eci_dim_source_warehouse AS
            SELECT *
            FROM mart.eci_dim_warehouse
        """)

        con.execute("""
            CREATE TABLE mart.eci_dim_destination_warehouse AS
            SELECT *
            FROM mart.eci_dim_warehouse
        """)

        tables = con.execute("""
            SELECT table_name
            FROM information_schema.tables
            WHERE table_catalog = current_database()
              AND table_schema = 'mart'
            ORDER BY table_name
        """).fetchall()

        for (table,) in tables:
            count = con.execute(
                f"SELECT COUNT(*) FROM mart.{table}"
            ).fetchone()[0]

            print(f"{table}: {count:,} rows")

    except Exception:
        con.close()
        temp.unlink(missing_ok=True)
        raise

    else:
        con.close()

    try:
        os.replace(temp, target)

    except Exception:
        temp.unlink(missing_ok=True)
        raise

    print(f"\nServing database published: {target}")

    return str(target)


if __name__ == "__main__":
    publish()
