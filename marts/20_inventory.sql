-- ============ PHASE 2: INVENTORY, EXPIRY & REPLENISHMENT ============
-- grain: date x medicine x warehouse, ZERO-FILLED from the first date the pair held stock (WMS has no rows for depleted lots).
-- This is what makes TRUE stockout days measurable; the source StockoutFlag is lot-level only.
CREATE OR REPLACE TABLE mart.agg_inventory_position AS
WITH pd AS (
  SELECT f.snapshot_date, m.medicine_id, w.warehouse_id,
    count(*) FILTER (WHERE f.closing_qty_packs > 0) AS lots_with_stock, sum(f.closing_qty_packs) AS closing_qty, sum(f.available_qty_packs) AS available_qty,
    sum(f.reserved_qty_packs) AS reserved_qty, sum(f.quarantine_qty_packs) AS quarantine_qty, sum(f.shipped_qty_packs) AS outbound_qty,
    sum(f.received_qty_packs) AS received_qty, sum(f.expired_qty_packs) AS expired_qty, sum(f.damaged_qty_packs) AS damaged_qty,
    sum(f.closing_value_cost_usd) AS value_cost_usd, sum(f.closing_value_wholesale_usd) AS value_wholesale_usd,
    sum(f.closing_qty_packs) FILTER (WHERE f.days_to_expiry BETWEEN 0 AND 90) AS qty_expiring_90d
  FROM dwh.fact_inventory_snapshot f JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key JOIN dwh.dim_warehouse w ON w.warehouse_key = f.warehouse_key GROUP BY ALL),
pairs AS (SELECT medicine_id, warehouse_id, min(snapshot_date) AS first_day FROM pd GROUP BY 1, 2),
spine AS (SELECT dd.full_date AS snapshot_date, p.medicine_id, p.warehouse_id FROM pairs p
          JOIN dwh.dim_date dd ON dd.full_date BETWEEN p.first_day AND (SELECT as_of_inventory FROM mart.params)),
j AS (SELECT s.*, coalesce(pd.lots_with_stock,0) AS lots_with_stock, coalesce(pd.closing_qty,0) AS closing_qty, coalesce(pd.available_qty,0) AS available_qty,
        coalesce(pd.reserved_qty,0) AS reserved_qty, coalesce(pd.quarantine_qty,0) AS quarantine_qty, coalesce(pd.outbound_qty,0) AS outbound_qty,
        coalesce(pd.received_qty,0) AS received_qty, coalesce(pd.expired_qty,0) AS expired_qty, coalesce(pd.damaged_qty,0) AS damaged_qty,
        coalesce(pd.value_cost_usd,0) AS value_cost_usd, coalesce(pd.value_wholesale_usd,0) AS value_wholesale_usd, coalesce(pd.qty_expiring_90d,0) AS qty_expiring_90d
      FROM spine s LEFT JOIN pd USING (snapshot_date, medicine_id, warehouse_id))
SELECT j.*, avg(outbound_qty) OVER w30 AS avg_daily_outbound_${doi_window}d,
  available_qty / NULLIF(avg(outbound_qty) OVER w30, 0) AS days_of_inventory,
  coalesce(sum(outbound_qty) OVER wprior, 0) AS prior_outbound_${active_window}d,
  -- ASSUMPTION A9: a pair is 'active' for ${active_window} days after its last outbound shipment; zero sellable stock on an active pair = stockout day
  (available_qty = 0 AND coalesce(sum(outbound_qty) OVER wprior, 0) > 0) AS is_stockout_day
FROM j WINDOW w30 AS (PARTITION BY medicine_id, warehouse_id ORDER BY snapshot_date ROWS BETWEEN ${doi_window_m1} PRECEDING AND CURRENT ROW),
              wprior AS (PARTITION BY medicine_id, warehouse_id ORDER BY snapshot_date ROWS BETWEEN ${active_window} PRECEDING AND 1 PRECEDING);

-- grain: lot on the latest snapshot date (what is physically on hand now)
CREATE OR REPLACE TABLE mart.inventory_current AS
SELECT p.as_of_inventory AS as_of_date, w.warehouse_id, w.warehouse_name, w.state AS warehouse_state, m.medicine_id, m.generic_name, m.therapeutic_class,
  m.cold_chain_flag, l.warehouse_lot_id, b.production_batch_id, l.expiry_date, f.days_to_expiry, f.closing_qty_packs, f.available_qty_packs, f.quarantine_qty_packs,
  CASE WHEN f.days_to_expiry IS NULL THEN 'Unknown'
     WHEN f.days_to_expiry < 0 THEN 'Expired'
     WHEN f.days_to_expiry <= ${b1} THEN '0-${b1}d' WHEN f.days_to_expiry <= ${b2} THEN '${b1_1}-${b2}d' WHEN f.days_to_expiry <= ${b3} THEN '${b2_1}-${b3}d'
       WHEN f.days_to_expiry <= ${b4} THEN '${b3_1}-${b4}d' ELSE '>${b4}d' END AS expiry_bucket,
  (f.days_to_expiry < m.min_remaining_shelf_life_days) AS below_min_remaining_shelf_life,   -- cannot be sold under the medicine's own shelf-life rule
  date_diff('day', l.first_snapshot_date, p.as_of_inventory) AS age_days_in_warehouse,
  f.closing_value_cost_usd AS value_cost_usd, f.closing_value_wholesale_usd AS value_wholesale_usd, fl.inventory_status
FROM dwh.fact_inventory_snapshot f CROSS JOIN mart.params p
JOIN dwh.dim_lot l ON l.lot_key = f.lot_key JOIN dwh.dim_batch b ON b.batch_key = f.batch_key
JOIN dwh.dim_warehouse w ON w.warehouse_key = f.warehouse_key JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key
JOIN dwh.dim_inventory_flags fl ON fl.flags_key = f.flags_key
WHERE f.snapshot_date = p.as_of_inventory AND f.closing_qty_packs > 0;

-- grain: medicine x warehouse (latest day): stockout / overstock risk and replenishment requirement
CREATE OR REPLACE TABLE mart.stock_health AS
WITH cur AS (SELECT a.* FROM mart.agg_inventory_position a, mart.params p WHERE a.snapshot_date = p.as_of_inventory),
so AS (SELECT medicine_id, warehouse_id, count(*) FILTER (WHERE is_stockout_day AND snapshot_date > (SELECT as_of_inventory FROM mart.params) - INTERVAL 90 DAY) AS stockout_days_90d
       FROM mart.agg_inventory_position GROUP BY 1, 2)
SELECT cur.snapshot_date AS as_of_date, cur.warehouse_id, cur.medicine_id, m.generic_name, m.therapeutic_class, m.cold_chain_flag, cur.available_qty, cur.quarantine_qty,
  cur.avg_daily_outbound_${doi_window}d AS avg_daily_outbound, cur.days_of_inventory, m.safety_stock_days, m.lead_time_days, so.stockout_days_90d,
  CASE WHEN cur.available_qty = 0 AND cur.prior_outbound_${active_window}d > 0 THEN 'Stockout'
       WHEN cur.available_qty = 0 THEN 'Inactive (no recent demand)'
       WHEN cur.avg_daily_outbound_${doi_window}d IS NULL OR cur.avg_daily_outbound_${doi_window}d = 0 THEN 'No recent outbound'
       WHEN cur.days_of_inventory < ${crit} * m.safety_stock_days THEN 'Critical'
       WHEN cur.days_of_inventory < ${atrisk} * m.safety_stock_days THEN 'At risk'
       WHEN cur.days_of_inventory > ${over} * m.safety_stock_days THEN 'Overstock' ELSE 'Healthy' END AS stock_status,
  -- replenishment need = (lead time + safety stock) of demand minus sellable stock; ASSUMPTION: outbound shipments are the demand proxy
  greatest(0, ceil((m.lead_time_days + m.safety_stock_days) * coalesce(cur.avg_daily_outbound_${doi_window}d, 0) - cur.available_qty))::BIGINT AS replenishment_qty_packs,
  greatest(0, ceil((m.lead_time_days + m.safety_stock_days) * coalesce(cur.avg_daily_outbound_${doi_window}d, 0) - cur.available_qty)) * m.unit_cost_usd AS replenishment_value_cost_usd,
  cur.value_cost_usd, cur.qty_expiring_90d
FROM cur JOIN so USING (medicine_id, warehouse_id) JOIN (SELECT DISTINCT medicine_id, generic_name, therapeutic_class, cold_chain_flag, safety_stock_days, lead_time_days, unit_cost_usd FROM mart.v_medicine) m USING (medicine_id);

-- grain: warehouse x date: utilisation = on-hand packs / warehouse capacity
CREATE OR REPLACE TABLE mart.warehouse_utilization_daily AS
SELECT f.snapshot_date, w.warehouse_id, w.warehouse_name, w.total_capacity_packs, sum(f.closing_qty_packs) AS on_hand_packs,
  sum(f.closing_qty_packs) / w.total_capacity_packs AS utilization_pct, sum(f.closing_value_cost_usd) AS value_cost_usd
FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_warehouse w ON w.warehouse_key = f.warehouse_key GROUP BY f.snapshot_date, w.warehouse_id, w.warehouse_name, w.total_capacity_packs;

-- FEFO: SOURCE flag vs an OBSERVABLE-ALLOCATION PROXY. The WMS has no pick sequence, so this is NOT verified FEFO compliance.
-- proxy violation = a lot shipped on a day while an earlier-expiry lot of the same medicine+warehouse also held sellable stock.
CREATE OR REPLACE TABLE mart.fefo_check_monthly AS
WITH s AS (SELECT f.snapshot_date, w.warehouse_id, m.medicine_id, f.lot_key, l.expiry_date, f.opening_qty_packs, f.available_qty_packs, f.shipped_qty_packs, fl.fefo_flag_reported
           FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_lot l ON l.lot_key = f.lot_key JOIN dwh.dim_warehouse w ON w.warehouse_key = f.warehouse_key
           JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key JOIN dwh.dim_inventory_flags fl ON fl.flags_key = f.flags_key),
shipping AS (SELECT a.*, EXISTS (SELECT 1 FROM s b WHERE b.snapshot_date = a.snapshot_date AND b.warehouse_id = a.warehouse_id AND b.medicine_id = a.medicine_id
                                  AND b.lot_key <> a.lot_key AND b.opening_qty_packs > 0 AND b.available_qty_packs > 0) AS had_other_lot,
                      EXISTS (SELECT 1 FROM s b WHERE b.snapshot_date = a.snapshot_date AND b.warehouse_id = a.warehouse_id AND b.medicine_id = a.medicine_id
                                  AND b.expiry_date < a.expiry_date AND b.opening_qty_packs > 0 AND b.available_qty_packs > 0) AS earlier_expiry_had_stock
             FROM s a WHERE a.shipped_qty_packs > 0)
SELECT date_trunc('month', snapshot_date)::DATE AS month_start, warehouse_id, count(*) AS shipping_lot_days,
  count(*) FILTER (WHERE had_other_lot) AS eligible_lot_days,
  count(*) FILTER (WHERE earlier_expiry_had_stock) AS proxy_violation_lot_days,
  count(*) FILTER (WHERE earlier_expiry_had_stock) / NULLIF(count(*) FILTER (WHERE had_other_lot), 0) AS proxy_violation_rate,
  count(*) FILTER (WHERE fefo_flag_reported = 'N') AS source_reported_N_lot_days,
  count(*) FILTER (WHERE fefo_flag_reported = 'N') / count(*)::DOUBLE AS source_reported_N_rate
FROM shipping GROUP BY 1, 2;

-- grain: month x medicine: manufacturing-to-warehouse flow (medicine-level: production is not warehouse-specific)
CREATE OR REPLACE TABLE mart.supply_flow_monthly AS
WITH rel AS (SELECT d.month_start, m.medicine_id, sum(f.released_qty_packs) AS released_qty FROM dwh.fact_manufacturing f JOIN dwh.dim_date d ON d.date_key = f.release_date_key
             JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key GROUP BY 1, 2),
disp AS (SELECT d.month_start, m.medicine_id, sum(f.shipped_qty_packs) AS dispatched_qty FROM dwh.fact_manufacturer_delivery f JOIN dwh.dim_date d ON d.date_key = f.dispatch_date_key
             JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key GROUP BY 1, 2),
recv AS (SELECT d.month_start, m.medicine_id, sum(f.received_qty_packs) AS received_qty, sum(f.damaged_qty_packs) AS damaged_in_transit_qty
             FROM dwh.fact_manufacturer_delivery f JOIN dwh.dim_date d ON d.date_key = f.actual_date_key JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key GROUP BY 1, 2),
outb AS (SELECT date_trunc('month', snapshot_date)::DATE AS month_start, medicine_id, sum(outbound_qty) AS outbound_qty, sum(expired_qty) AS expired_qty
             FROM mart.agg_inventory_position GROUP BY 1, 2)
SELECT coalesce(rel.month_start, disp.month_start, recv.month_start, outb.month_start) AS month_start, coalesce(rel.medicine_id, disp.medicine_id, recv.medicine_id, outb.medicine_id) AS medicine_id,
  rel.released_qty, disp.dispatched_qty, recv.received_qty, recv.damaged_in_transit_qty, outb.outbound_qty, outb.expired_qty
FROM rel FULL JOIN disp USING (month_start, medicine_id) FULL JOIN recv USING (month_start, medicine_id) FULL JOIN outb USING (month_start, medicine_id);

-- grain: plant x month: manufacturer delays and quality
CREATE OR REPLACE TABLE mart.plant_performance_monthly AS
SELECT d.month_start, pl.plant_id, pl.plant_name, count(*) AS batches, sum(f.released_qty_packs) AS released_qty, avg(f.yield_pct) AS avg_yield_pct,
  count(*) FILTER (WHERE f.completion_variance_days > 0) AS delayed_batches, count(*) FILTER (WHERE f.completion_variance_days > 0) / count(*)::DOUBLE AS delayed_batch_rate,
  avg(f.completion_variance_days) AS avg_completion_variance_days, avg(f.order_to_release_days) AS avg_order_to_release_days,
  count(*) FILTER (WHERE f.deviation_flag = 'Y') AS deviation_batches, sum(f.total_cost_usd) AS total_cost_usd
FROM dwh.fact_manufacturing f JOIN dwh.dim_date d ON d.date_key = f.release_date_key JOIN dwh.dim_plant pl ON pl.plant_key = f.plant_key GROUP BY ALL;
