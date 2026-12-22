"""Build and reconcile the enterprise serving tables in one transaction."""
from pathlib import Path
import json
from datetime import datetime, timezone
from time import perf_counter

import duckdb
from config import settings

ROOT = Path(__file__).resolve().parents[1]
TABLES = (
    "eci_reporting_period", "eci_monthly_performance", "eci_lot_risk",
    "eci_current_position", "eci_replenishment_priority",
    "eci_redistribution_opportunity", "eci_supply_flow",
)


def scalar(con, sql):
    return con.execute(sql).fetchone()[0]


def check_equal(con, name, left, right, tolerance=0):
    a, b = scalar(con, left), scalar(con, right)
    if a is None or b is None or abs(float(a) - float(b)) > tolerance:
        raise ValueError(f"{name}: {a} != {b}")
    return {"check": name, "status": "PASS", "source": a, "enterprise": b}


def validate(con):
    checks = []
    for table, key in {
        "eci_monthly_performance": "month_start, medicine_id, warehouse_id",
        "eci_current_position": "medicine_id, warehouse_id",
        "eci_lot_risk": "warehouse_id, medicine_id, warehouse_lot_id",
        "eci_replenishment_priority": "warehouse_id, medicine_id",
        "eci_redistribution_opportunity": "medicine_id, source_warehouse_id, destination_warehouse_id",
    }.items():
        checks.append(check_equal(
            con, f"{table} unique grain", "SELECT 0",
            f"SELECT count(*) FROM (SELECT {key} FROM mart.{table} GROUP BY {key} HAVING count(*) > 1)",
        ))
    for table, keys in {
        "eci_monthly_performance": "month_start IS NULL OR medicine_id IS NULL OR warehouse_id IS NULL",
        "eci_current_position": "medicine_id IS NULL OR warehouse_id IS NULL",
        "eci_lot_risk": "warehouse_id IS NULL OR medicine_id IS NULL OR warehouse_lot_id IS NULL",
    }.items():
        checks.append(check_equal(
            con, f"{table} known grain keys", "SELECT 0",
            f"SELECT count(*) FROM mart.{table} WHERE {keys}",
        ))
    for name, source, target, tol in [
        ("Hospital demand quantity", "SELECT sum(requested_qty_packs) FROM mart.hospital_demand_monthly", "SELECT sum(hospital_requested_packs) FROM mart.eci_monthly_performance", 0),
        ("Hospital unfulfilled quantity", "SELECT sum(unfulfilled_demand_packs) FROM mart.hospital_demand_monthly", "SELECT sum(hospital_unfulfilled_packs) FROM mart.eci_monthly_performance", 0),
        ("Hospital consumption", "SELECT sum(consumed_qty_packs) FROM mart.hospital_demand_monthly", "SELECT sum(hospital_consumed_packs) FROM mart.eci_monthly_performance", 0),
        ("Sales quantity", "SELECT sum(qty_sold_packs) FROM dwh.fact_pharmacy_sales", "SELECT sum(sales_packs) FROM mart.eci_monthly_performance", 0),
        ("Sales revenue", "SELECT sum(net_sales_realized_usd) FROM dwh.fact_pharmacy_sales", "SELECT sum(sales_revenue_usd) FROM mart.eci_monthly_performance", 0.01),
        ("Current inventory positions", "SELECT count(*) FROM mart.iri_stock_health", "SELECT sum(has_inventory_position) FROM mart.eci_current_position", 0),
        ("Current inventory value", "SELECT sum(value_cost_usd) FROM mart.iri_stock_health", "SELECT sum(inventory_value_usd) FROM mart.eci_current_position", 0.01),
        ("Current inventory lots", "SELECT count(*) FROM mart.iri_expiry", "SELECT count(*) FROM mart.eci_lot_risk", 0),
        ("Expiry exposure within 90 days", "SELECT coalesce(sum(expiry_value_90d), 0) FROM mart.iri_expiry", "SELECT sum(expiry_value_90d_usd) FROM mart.eci_current_position", 0.01),
        ("Historical exposure lot value", """SELECT coalesce(sum(i.value_cost_usd), 0) FROM mart.iri_expiry i WHERE EXISTS (
                SELECT 1 FROM mart.cti_exposure_events e
                WHERE e.warehouse_id=i.warehouse_id AND e.medicine_id=i.medicine_id
                AND e.warehouse_lot_id=i.warehouse_lot_id AND e.exposure_date<=i.as_of_date)""",
         "SELECT sum(historically_exposed_stock_value_usd) FROM mart.eci_current_position", 0.01),
        ("Latest observed inventory value", """SELECT sum(value_cost_usd) FROM mart.iri_inventory_history
            WHERE snapshot_date=(SELECT max(snapshot_date) FROM mart.iri_inventory_history)""",
         """SELECT sum(inventory_value_eom) FROM mart.eci_monthly_performance
            WHERE month_start=(SELECT max(date_trunc('month', snapshot_date)) FROM mart.iri_inventory_history)""", 0.01),
        ("Redistribution pair constraints", "SELECT 0", """SELECT count(*) FROM mart.eci_redistribution_opportunity
            WHERE source_warehouse_id=destination_warehouse_id OR candidate_transfer_packs<=0
            OR candidate_transfer_packs>screening_surplus_packs OR candidate_transfer_packs>destination_replenishment_packs""", 0),
    ]:
        checks.append(check_equal(con, name, source, target, tol))
    for source, target in [
        ("SELECT max(month_start)::DATE FROM mart.hospital_demand_monthly",
         "SELECT max(month_start) FROM mart.eci_monthly_performance WHERE has_hospital_demand=1"),
        ("SELECT max(date_trunc('month', sales_ts))::DATE FROM dwh.fact_pharmacy_sales",
         "SELECT max(month_start) FROM mart.eci_monthly_performance WHERE sales_packs<>0"),
        ("SELECT max(snapshot_date) FROM mart.iri_inventory_history",
         "SELECT max(snapshot_as_of) FROM mart.eci_monthly_performance WHERE eom_position_rows>0"),
    ]:
        a, b = scalar(con, source), scalar(con, target)
        if a is None or a != b:
            raise ValueError(f"Coverage mismatch: {a} != {b}")
        checks.append({"check": "Source coverage", "status": "PASS", "source": str(a), "enterprise": str(b)})
    return checks


def build():
    start = perf_counter()
    con = duckdb.connect(str(settings.DUCKDB_PATH))
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute((ROOT / "marts" / "41_eci_serving.sql").read_text(encoding="utf-8"))
        checks = validate(con)
        rows = {table: scalar(con, f"SELECT count(*) FROM mart.{table}") for table in TABLES}
        period = con.execute("SELECT * FROM mart.eci_reporting_period").fetchdf().to_dict("records")[0]
        kpis = con.execute("""
            SELECT sum(inventory_value_usd) AS inventory_value_usd,
                   sum(active_position_flag) AS active_positions,
                   sum(risk_position_flag) AS risk_positions,
                   sum(replenishment_value_cost_usd) AS replenishment_cost_usd,
                   sum(historically_exposed_lots) AS exposed_lots_still_in_stock,
                   sum(historically_exposed_stock_value_usd) AS exposed_stock_value_usd,
                   sum(expiry_value_90d_usd) AS expiry_value_90d_usd
            FROM mart.eci_current_position
        """).fetchdf().to_dict("records")[0]
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    result = {"status": "PASS", "execution_utc": datetime.now(timezone.utc).isoformat(),
              "seconds": round(perf_counter() - start, 3),
              "period": period, "tables": rows, "checks": checks, "kpis": kpis}
    evidence = ROOT / "documentation" / "enterprise_evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    path = evidence / "eci_validation_latest.json"
    path.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    print(json.dumps(result, indent=2, default=str))
    return result


if __name__ == "__main__":
    build()
