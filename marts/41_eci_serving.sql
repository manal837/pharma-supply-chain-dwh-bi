-- enterprise views are materialized at their declared grain for bi
-- stock is a point-in-time measure; sales and movement are period flows

CREATE OR REPLACE TABLE mart.eci_reporting_period AS
SELECT
    (SELECT max(as_of_date) FROM mart.iri_stock_health) AS inventory_as_of,
    (SELECT max(month_start) FROM mart.hospital_demand_monthly) AS latest_demand_month,
    (SELECT max(sales_ts) FROM dwh.fact_pharmacy_sales) AS latest_sale_ts,
    (SELECT max(event_ts) FROM dwh.fact_iot_reading) AS latest_iot_ts,
    current_timestamp AS built_at;

CREATE OR REPLACE TABLE mart.eci_monthly_performance AS
WITH hospital AS (
    SELECT month_start::DATE AS month_start,
           coalesce(medicine_id, 'UNKNOWN') AS medicine_id,
           coalesce(serving_warehouse_id, 'UNKNOWN') AS warehouse_id,
           sum(consumed_qty_packs) AS hospital_consumed_packs,
           sum(forecast_demand_packs) AS hospital_forecast_packs,
           sum(requested_qty_packs) AS hospital_requested_packs,
           sum(unfulfilled_demand_packs) AS hospital_unfulfilled_packs
    FROM mart.hospital_demand_monthly
    GROUP BY 1, 2, 3
), history AS (
    SELECT *, date_trunc('month', snapshot_date)::DATE AS month_start
    FROM mart.iri_inventory_history
), snapshot_dates AS (
    SELECT month_start, max(snapshot_date) AS snapshot_as_of
    FROM history GROUP BY 1
), inventory AS (
    SELECT h.month_start, coalesce(h.medicine_id, 'UNKNOWN') AS medicine_id,
           coalesce(h.warehouse_id, 'UNKNOWN') AS warehouse_id,
           sum(h.available_qty) FILTER (WHERE h.snapshot_date = d.snapshot_as_of) AS available_eom,
           sum(h.value_cost_usd) FILTER (WHERE h.snapshot_date = d.snapshot_as_of) AS inventory_value_eom,
           sum(h.outbound_qty) AS warehouse_outbound_packs,
           sum(h.received_qty) AS warehouse_received_packs,
           sum(h.expired_qty) AS warehouse_expired_packs,
           sum(h.stockout_day_flag) AS stockout_position_days,
           sum(h.active_position_day_flag) AS active_position_days,
           count(*) FILTER (WHERE h.snapshot_date = d.snapshot_as_of) AS eom_position_rows
    FROM history h JOIN snapshot_dates d USING (month_start)
    GROUP BY 1, 2, 3
), sales AS (
    SELECT date_trunc('month', f.sales_ts)::DATE AS month_start,
           coalesce(m.medicine_id, 'UNKNOWN') AS medicine_id,
           coalesce(w.warehouse_id, 'UNKNOWN') AS warehouse_id,
           sum(f.qty_sold_packs) AS sales_packs,
           sum(f.net_sales_realized_usd) AS sales_revenue_usd
    FROM dwh.fact_pharmacy_sales f
    LEFT JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
    LEFT JOIN dwh.dim_lot l ON l.lot_key = f.lot_key
    LEFT JOIN dwh.dim_warehouse w ON w.warehouse_key = l.warehouse_key
    WHERE f.sales_ts IS NOT NULL
    GROUP BY 1, 2, 3
), keys AS (
    SELECT month_start, medicine_id, warehouse_id FROM hospital
    UNION
    SELECT month_start, medicine_id, warehouse_id FROM inventory
    UNION
    SELECT month_start, medicine_id, warehouse_id FROM sales
)
SELECT k.*, d.snapshot_as_of,
       (h.month_start IS NOT NULL)::INTEGER AS has_hospital_demand,
       coalesce(h.hospital_consumed_packs, 0) AS hospital_consumed_packs,
       coalesce(h.hospital_forecast_packs, 0) AS hospital_forecast_packs,
       coalesce(h.hospital_requested_packs, 0) AS hospital_requested_packs,
       coalesce(h.hospital_unfulfilled_packs, 0) AS hospital_unfulfilled_packs,
       coalesce(i.eom_position_rows, 0) AS eom_position_rows,
       i.available_eom, i.inventory_value_eom,
       coalesce(i.warehouse_outbound_packs, 0) AS warehouse_outbound_packs,
       coalesce(i.warehouse_received_packs, 0) AS warehouse_received_packs,
       coalesce(i.warehouse_expired_packs, 0) AS warehouse_expired_packs,
       coalesce(i.stockout_position_days, 0) AS stockout_position_days,
       coalesce(i.active_position_days, 0) AS active_position_days,
       coalesce(s.sales_packs, 0) AS sales_packs,
       coalesce(s.sales_revenue_usd, 0) AS sales_revenue_usd
FROM keys k
LEFT JOIN hospital h USING (month_start, medicine_id, warehouse_id)
LEFT JOIN inventory i USING (month_start, medicine_id, warehouse_id)
LEFT JOIN sales s USING (month_start, medicine_id, warehouse_id)
LEFT JOIN snapshot_dates d USING (month_start);

-- one current row per inventory lot. exposure means historical association,
-- not confirmed damage or the value of an actual write-off
CREATE OR REPLACE TABLE mart.eci_lot_risk AS
WITH exposure AS (
    SELECT e.warehouse_id, e.medicine_id, e.warehouse_lot_id,
           count(DISTINCT e.excursion_id) AS historical_excursions,
           count(DISTINCT e.excursion_id) FILTER (WHERE lower(e.severity) = 'critical') AS critical_excursions,
           count(DISTINCT e.excursion_id) FILTER (WHERE e.product_temp_breach_flag = 1) AS product_temp_breach_excursions,
           max(e.exposure_date) AS last_exposure_date
    FROM mart.cti_exposure_events e
    WHERE e.exposure_date <= (SELECT inventory_as_of FROM mart.eci_reporting_period)
      AND e.warehouse_lot_id IS NOT NULL
    GROUP BY 1, 2, 3
)
SELECT i.*,
       coalesce(e.historical_excursions, 0) AS historical_excursions,
       coalesce(e.critical_excursions, 0) AS critical_excursions,
       coalesce(e.product_temp_breach_excursions, 0) AS product_temp_breach_excursions,
       e.last_exposure_date,
       (coalesce(e.historical_excursions, 0) > 0)::INTEGER AS historical_exposure_flag,
       CASE WHEN coalesce(e.historical_excursions, 0) > 0 THEN i.value_cost_usd ELSE 0 END AS historically_exposed_stock_value_usd,
       CASE WHEN coalesce(e.historical_excursions, 0) > 0 THEN i.closing_qty_packs ELSE 0 END AS historically_exposed_stock_packs,
       CASE WHEN coalesce(e.historical_excursions, 0) = 0
                  AND i.days_to_expiry > 90
                  AND i.below_min_remaining_shelf_life = false
                  AND coalesce(i.quarantine_qty_packs, 0) = 0
            THEN greatest(coalesce(i.available_qty_packs, 0), 0) ELSE 0 END AS screening_candidate_available_packs
FROM mart.iri_expiry i
LEFT JOIN exposure e USING (warehouse_id, medicine_id, warehouse_lot_id);

CREATE OR REPLACE TABLE mart.eci_current_position AS
WITH bounds AS (
    SELECT inventory_as_of,
           least(date_trunc('month', inventory_as_of)::DATE, latest_demand_month) AS demand_end_month
    FROM mart.eci_reporting_period
), recent AS (
    SELECT m.medicine_id, m.warehouse_id,
           sum(hospital_consumed_packs) AS hospital_consumed_3m,
           sum(hospital_requested_packs) AS hospital_requested_3m,
           sum(hospital_unfulfilled_packs) AS hospital_unfulfilled_3m,
           sum(hospital_forecast_packs) AS hospital_forecast_3m,
           sum(has_hospital_demand) AS observed_demand_months,
           sum(sales_packs) AS sales_packs_3m,
           sum(sales_revenue_usd) AS sales_revenue_3m_usd
    FROM mart.eci_monthly_performance m CROSS JOIN bounds b
    WHERE m.month_start BETWEEN b.demand_end_month - INTERVAL 2 MONTH AND b.demand_end_month
    GROUP BY 1, 2
), lots AS (
    SELECT medicine_id, warehouse_id,
           sum(expiry_value_90d) AS expiry_value_90d_usd,
           sum(historical_exposure_flag) AS historically_exposed_lots,
           sum(historically_exposed_stock_value_usd) AS historically_exposed_stock_value_usd,
           sum(historically_exposed_stock_packs) AS historically_exposed_stock_packs,
           sum(screening_candidate_available_packs) AS screening_candidate_available_packs
    FROM mart.eci_lot_risk GROUP BY 1, 2
), keys AS (
    SELECT medicine_id, warehouse_id FROM mart.iri_stock_health
    UNION
    SELECT medicine_id, warehouse_id FROM recent
    UNION
    SELECT medicine_id, warehouse_id FROM lots
)
SELECT k.*, b.inventory_as_of AS as_of_date, b.demand_end_month,
       coalesce(s.generic_name, k.medicine_id) AS generic_name,
       s.therapeutic_class, s.cold_chain_flag, s.warehouse_name, s.warehouse_state,
       (s.medicine_id IS NOT NULL)::INTEGER AS has_inventory_position,
       s.available_qty, s.quarantine_qty, s.value_cost_usd AS inventory_value_usd,
       s.avg_daily_outbound, s.days_of_inventory, s.target_coverage_days,
       coalesce(s.stock_status, 'No inventory position') AS stock_status,
       s.active_position_flag, s.risk_position_flag, s.stockout_position_flag, s.overstock_position_flag,
       s.overstock_value_usd, s.replenishment_qty_packs, s.replenishment_value_cost_usd,
       s.stockout_days_90d,
       coalesce(r.observed_demand_months, 0) AS observed_demand_months,
       coalesce(r.hospital_consumed_3m, 0) AS hospital_consumed_3m,
       coalesce(r.hospital_requested_3m, 0) AS hospital_requested_3m,
       coalesce(r.hospital_unfulfilled_3m, 0) AS hospital_unfulfilled_3m,
       coalesce(r.hospital_forecast_3m, 0) AS hospital_forecast_3m,
       coalesce(r.sales_packs_3m, 0) AS sales_packs_3m,
       coalesce(r.sales_revenue_3m_usd, 0) AS sales_revenue_3m_usd,
       r.hospital_consumed_3m::DOUBLE / nullif(r.observed_demand_months, 0) AS avg_monthly_hospital_consumption,
       s.available_qty / nullif(r.hospital_consumed_3m::DOUBLE / nullif(r.observed_demand_months, 0), 0) AS months_hospital_cover,
       coalesce(l.expiry_value_90d_usd, 0) AS expiry_value_90d_usd,
       coalesce(l.historically_exposed_lots, 0) AS historically_exposed_lots,
       coalesce(l.historically_exposed_stock_value_usd, 0) AS historically_exposed_stock_value_usd,
       coalesce(l.historically_exposed_stock_packs, 0) AS historically_exposed_stock_packs,
       coalesce(l.screening_candidate_available_packs, 0) AS screening_candidate_available_packs
FROM keys k CROSS JOIN bounds b
LEFT JOIN mart.iri_stock_health s USING (medicine_id, warehouse_id)
LEFT JOIN recent r USING (medicine_id, warehouse_id)
LEFT JOIN lots l USING (medicine_id, warehouse_id);

CREATE OR REPLACE TABLE mart.eci_replenishment_priority AS
SELECT row_number() OVER (
           ORDER BY stockout_position_flag DESC, hospital_unfulfilled_3m DESC,
                    replenishment_value_cost_usd DESC, warehouse_id, medicine_id
       ) AS enterprise_priority_rank,
       p.*
FROM mart.eci_current_position p
WHERE has_inventory_position = 1 AND active_position_flag = 1
  AND risk_position_flag = 1 AND replenishment_qty_packs > 0;

-- pairwise opportunities only: not an allocation plan; quantities are
-- non-additive across pairs. quality release/transport checks are still required
CREATE OR REPLACE TABLE mart.eci_redistribution_opportunity AS
WITH surplus AS (
    SELECT *, least(
        screening_candidate_available_packs,
        greatest(0, floor(available_qty - ceil(avg_daily_outbound * target_coverage_days)))
    )::BIGINT AS screening_surplus_packs
    FROM mart.eci_current_position
    WHERE overstock_position_flag = 1
      AND avg_daily_outbound IS NOT NULL AND target_coverage_days IS NOT NULL
      AND warehouse_id <> 'UNKNOWN'
)
SELECT s.as_of_date, s.medicine_id, s.generic_name,
       s.warehouse_id AS source_warehouse_id,
       d.warehouse_id AS destination_warehouse_id,
       s.screening_surplus_packs,
       d.replenishment_qty_packs AS destination_replenishment_packs,
       least(s.screening_surplus_packs, d.replenishment_qty_packs)::BIGINT AS candidate_transfer_packs,
       d.hospital_unfulfilled_3m AS destination_hospital_unfulfilled_3m,
       s.cold_chain_flag
FROM surplus s JOIN mart.eci_replenishment_priority d ON d.medicine_id = s.medicine_id
WHERE s.warehouse_id <> d.warehouse_id
  AND d.warehouse_id <> 'UNKNOWN'
  AND s.screening_surplus_packs > 0;

CREATE OR REPLACE TABLE mart.eci_supply_flow AS
SELECT * FROM mart.iri_supply_flow;
