-- ============ PHASE 4: ENTERPRISE FACT CONSTELLATION (drill-across) ============
-- Rule: every fact is first aggregated to the SAME grain in its own CTE, then joined on conformed keys. No fact-to-fact joins at detail grain.
-- grain: month x medicine x warehouse. Hospital demand is attributed to the warehouse that serves the hospital's state (ASSUMPTION A3, ref.state_warehouse).
CREATE OR REPLACE TABLE mart.enterprise_supply_demand AS
WITH hosp AS (SELECT month_start, medicine_id, serving_warehouse_id AS warehouse_id, sum(consumed_qty_packs) AS hospital_consumed_packs, sum(forecast_demand_packs) AS hospital_forecast_packs,
                sum(unfulfilled_demand_packs) AS hospital_unfulfilled_packs, sum(requested_qty_packs) AS hospital_requested_packs FROM mart.hospital_demand_monthly GROUP BY 1, 2, 3),
inv AS (SELECT date_trunc('month', snapshot_date)::DATE AS month_start, medicine_id, warehouse_id, arg_max(available_qty, snapshot_date) AS available_eom, arg_max(value_cost_usd, snapshot_date) AS value_cost_eom,
          sum(outbound_qty) AS wh_outbound_packs, sum(received_qty) AS wh_received_packs, sum(is_stockout_day::INT) AS stockout_days, sum(expired_qty) AS expired_packs
        FROM mart.agg_inventory_position GROUP BY 1, 2, 3),
sal AS (SELECT d.month_start, m.medicine_id, w.warehouse_id, sum(f.qty_sold_packs) AS sales_units, sum(f.net_sales_realized_usd) AS sales_revenue_usd
        FROM dwh.fact_pharmacy_sales f JOIN dwh.dim_date d ON d.date_key = f.sales_date_key JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key
        JOIN dwh.dim_lot l ON l.lot_key = f.lot_key JOIN dwh.dim_warehouse w ON w.warehouse_key = l.warehouse_key GROUP BY 1, 2, 3)
SELECT * FROM hosp FULL JOIN inv USING (month_start, medicine_id, warehouse_id) FULL JOIN sal USING (month_start, medicine_id, warehouse_id);

-- Q: which medicines have high hospital demand but insufficient warehouse inventory?  (latest state; cover in months of average hospital consumption)
CREATE OR REPLACE TABLE mart.enterprise_demand_vs_stock AS
WITH h3 AS (SELECT medicine_id, serving_warehouse_id AS warehouse_id, sum(consumed_qty_packs) / 3.0 AS avg_monthly_consumed, sum(unfulfilled_demand_packs) AS unfulfilled_3m
            FROM mart.hospital_demand_monthly WHERE month_start > (SELECT as_of_hospital_month FROM mart.params) - INTERVAL 3 MONTH GROUP BY 1, 2)
SELECT h3.warehouse_id, h3.medicine_id, v.generic_name, h3.avg_monthly_consumed, h3.unfulfilled_3m, coalesce(s.available_qty, 0) AS warehouse_available_qty,
  coalesce(s.available_qty, 0) / NULLIF(h3.avg_monthly_consumed, 0) AS months_of_hospital_cover, s.stock_status
FROM h3 LEFT JOIN mart.stock_health s ON s.medicine_id = h3.medicine_id AND s.warehouse_id = h3.warehouse_id
JOIN (SELECT DISTINCT medicine_id, generic_name FROM mart.v_medicine) v ON v.medicine_id = h3.medicine_id;

-- Q: which lots will not sell before expiry? FEFO projection using trailing outbound as the demand proxy. ESTIMATE, not an actual write-off.
CREATE OR REPLACE TABLE mart.enterprise_expiry_exposure AS
WITH l AS (SELECT ic.*, sh.avg_daily_outbound FROM mart.inventory_current ic LEFT JOIN mart.stock_health sh ON sh.medicine_id = ic.medicine_id AND sh.warehouse_id = ic.warehouse_id),
c AS (SELECT *, sum(closing_qty_packs) OVER (PARTITION BY warehouse_id, medicine_id ORDER BY expiry_date, warehouse_lot_id) AS cum_qty FROM l)
SELECT as_of_date, warehouse_id, medicine_id, generic_name, warehouse_lot_id, expiry_date, days_to_expiry, closing_qty_packs, coalesce(avg_daily_outbound, 0) AS avg_daily_outbound,
  least(closing_qty_packs, greatest(0, cum_qty - coalesce(avg_daily_outbound, 0) * days_to_expiry)) AS projected_unsold_at_expiry_packs,
  least(closing_qty_packs, greatest(0, cum_qty - coalesce(avg_daily_outbound, 0) * days_to_expiry)) * value_cost_usd / closing_qty_packs AS projected_expiry_loss_cost_usd,
  expiry_bucket, below_min_remaining_shelf_life
FROM c;

-- Q: medicines approaching expiry while hospital demand is declining
CREATE OR REPLACE TABLE mart.enterprise_expiry_vs_demand_trend AS
WITH t AS (SELECT medicine_id, serving_warehouse_id AS warehouse_id,
             sum(consumed_qty_packs) FILTER (WHERE month_start > (SELECT as_of_hospital_month FROM mart.params) - INTERVAL 3 MONTH) AS last3,
             sum(consumed_qty_packs) FILTER (WHERE month_start <= (SELECT as_of_hospital_month FROM mart.params) - INTERVAL 3 MONTH
                                              AND month_start > (SELECT as_of_hospital_month FROM mart.params) - INTERVAL 6 MONTH) AS prior3
           FROM mart.hospital_demand_monthly GROUP BY 1, 2),
x AS (SELECT warehouse_id, medicine_id, any_value(generic_name) AS generic_name, sum(closing_qty_packs) FILTER (WHERE days_to_expiry <= 90) AS qty_expiring_90d,
        sum(value_cost_usd) FILTER (WHERE days_to_expiry <= 90) AS value_expiring_90d_cost_usd FROM mart.inventory_current GROUP BY 1, 2)
SELECT x.*, t.last3, t.prior3, (t.last3 - t.prior3) / NULLIF(t.prior3, 0) AS hospital_demand_trend_pct, (t.last3 < t.prior3) AS demand_declining
FROM x LEFT JOIN t ON t.medicine_id = x.medicine_id AND t.warehouse_id = x.warehouse_id WHERE coalesce(x.qty_expiring_90d, 0) > 0;

-- Q: what is the financial exposure of compromised (excursion-exposed) inventory still on hand?
CREATE OR REPLACE TABLE mart.enterprise_compromised_inventory AS
SELECT ic.warehouse_id, ic.medicine_id, ic.generic_name, ic.warehouse_lot_id, ic.production_batch_id, ic.closing_qty_packs, ic.value_cost_usd, ic.expiry_date,
  s.excursions, s.critical_excursions, s.first_exposure_ts, s.max_temp_deviation_c
FROM mart.inventory_current ic JOIN mart.batch_cold_chain_summary s ON s.production_batch_id = ic.production_batch_id;

-- Q: which products should be replenished first?
CREATE OR REPLACE TABLE mart.enterprise_replenishment_priority AS
WITH u AS (SELECT medicine_id, serving_warehouse_id AS warehouse_id, sum(unfulfilled_demand_packs) AS hospital_unfulfilled_3m FROM mart.hospital_demand_monthly
           WHERE month_start > (SELECT as_of_hospital_month FROM mart.params) - INTERVAL 3 MONTH GROUP BY 1, 2)
SELECT row_number() OVER (ORDER BY CASE s.stock_status WHEN 'Stockout' THEN 1 WHEN 'Critical' THEN 2 ELSE 3 END, coalesce(u.hospital_unfulfilled_3m, 0) DESC, s.replenishment_value_cost_usd DESC) AS priority_rank,
  s.warehouse_id, s.medicine_id, s.generic_name, s.cold_chain_flag, s.stock_status, s.available_qty, s.avg_daily_outbound, s.days_of_inventory, s.stockout_days_90d,
  s.replenishment_qty_packs, s.replenishment_value_cost_usd, coalesce(u.hospital_unfulfilled_3m, 0) AS hospital_unfulfilled_3m
FROM mart.stock_health s LEFT JOIN u ON u.medicine_id = s.medicine_id AND u.warehouse_id = s.warehouse_id WHERE s.stock_status IN ('Stockout', 'Critical', 'At risk') AND s.replenishment_qty_packs > 0;

-- Q: which manufacturers have production or delivery delays? (plant x month: each source aggregated separately, then joined)
CREATE OR REPLACE TABLE mart.enterprise_plant_delays AS
WITH m AS (SELECT month_start, plant_id, plant_name, batches, delayed_batches, delayed_batch_rate, avg_completion_variance_days, avg_yield_pct FROM mart.plant_performance_monthly),
d AS (SELECT date_trunc('month', s.dispatch_date)::DATE AS month_start, s.plant_id, count(*) AS shipments, avg((NOT s.on_time)::INT) AS late_shipment_rate, avg(s.days_late) AS avg_days_late
      FROM mart.shipment_cold_chain s GROUP BY 1, 2)
SELECT * FROM m FULL JOIN d USING (month_start, plant_id);
