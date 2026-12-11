import duckdb
from config import settings

con = duckdb.connect(
    str(settings.DUCKDB_PATH),
    read_only=True
)

print("\n--- INVENTORY SNAPSHOT COVERAGE ---")

print(con.execute("""
    SELECT
        MIN(snapshot_date) AS first_snapshot,
        MAX(snapshot_date) AS latest_snapshot,
        COUNT(DISTINCT snapshot_date) AS snapshot_days,
        COUNT(*) AS total_records
    FROM dwh.fact_inventory_snapshot
""").fetchdf().to_string(index=False))

print("\n--- INVENTORY HEALTH ---")

print(con.execute("""
    SELECT
        MAX(as_of_date) AS reporting_date,
        ROUND(SUM(value_cost_usd), 2) AS inventory_value,
        SUM(active_position_flag) AS active_positions,
        SUM(risk_position_flag) AS risk_positions,
        ROUND(
            100.0 * SUM(risk_position_flag)
            / NULLIF(SUM(active_position_flag), 0), 2
        ) AS risk_rate_pct,
        SUM(stockout_position_flag) AS stockouts,
        ROUND(SUM(overstock_value_usd), 2) AS overstock_value,
        SUM(replenishment_qty_packs) AS replenishment_packs,
        ROUND(SUM(replenishment_value_cost_usd), 2)
            AS replenishment_cost
    FROM mart.iri_stock_health
""").fetchdf().to_string(index=False))

print("\n--- EXPIRY EXPOSURE ---")

print(con.execute("""
    SELECT
        ROUND(SUM(expiry_value_30d), 2) AS exposure_30d,
        ROUND(SUM(expiry_value_60d), 2) AS exposure_60d,
        ROUND(SUM(expiry_value_90d), 2) AS exposure_90d,
        SUM(expiry_packs_90d) AS packs_at_risk,
        SUM(shelf_life_violation_flag) AS shelf_life_violations
    FROM mart.iri_expiry
""").fetchdf().to_string(index=False))

print("\n--- FEFO PERFORMANCE ---")

print(con.execute("""
    SELECT
        SUM(eligible_lot_days) AS eligible_lot_days,
        SUM(proxy_compliant_lot_days) AS compliant_lot_days,
        ROUND(
            100.0 * SUM(proxy_compliant_lot_days)
            / NULLIF(SUM(eligible_lot_days), 0), 2
        ) AS fefo_compliance_proxy
    FROM mart.iri_fefo
""").fetchdf().to_string(index=False))

con.close()