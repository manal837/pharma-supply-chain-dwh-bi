-- ============ PHASE 1: SALES & DEMAND INTELLIGENCE ============
-- grain: month x medicine x channel
CREATE OR REPLACE TABLE mart.sales_monthly AS
SELECT d.month_start, d.year_month, m.medicine_id, ch.channel_name, ch.channel_group, count(*) AS sales_lines, sum(f.qty_sold_packs) AS qty_sold_packs,
  sum(f.gross_sales_usd) AS gross_sales_usd, sum(f.discount_usd) AS discount_usd, sum(f.net_sales_usd) AS net_sales_usd,
  sum(f.net_sales_realized_usd) AS net_sales_realized_usd, sum(f.gross_margin_usd) AS gross_margin_usd, sum(f.returned_qty_packs) AS returned_qty_packs
FROM dwh.fact_pharmacy_sales f JOIN dwh.dim_date d ON d.date_key = f.sales_date_key JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key
JOIN dwh.dim_channel ch ON ch.channel_key = f.channel_key GROUP BY ALL;

-- grain: hospital x medicine x month (forecast vs actual consumption; both measured in the hospital file => comparable)
CREATE OR REPLACE TABLE mart.hospital_demand_monthly AS
SELECT d.month_start, h.hospital_id, h.hospital_name, h.state, h.serving_warehouse_id, m.medicine_id,
  f.forecast_demand_packs, f.consumed_qty_packs, f.requested_qty_packs, f.approved_qty_packs, f.received_qty_packs, f.emergency_qty_packs,
  f.unfulfilled_demand_packs, f.stockout_days, f.closing_stock_packs, f.wastage_qty_packs, f.service_level_pct_reported,
  abs(f.consumed_qty_packs - f.forecast_demand_packs) AS abs_forecast_error_packs,
  f.consumed_qty_packs - f.forecast_demand_packs AS forecast_bias_packs,        -- >0 = under-forecast
  greatest(f.approved_qty_packs - f.received_qty_packs, 0) AS approved_not_received_packs
FROM dwh.fact_hospital_demand f JOIN dwh.dim_date d ON d.date_key = f.month_date_key
JOIN mart.v_hospital h ON h.hospital_key = f.hospital_key JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key;

-- grain: medicine (trailing 12 months ending at last sales date). Velocity by units; ABC by realised revenue.
CREATE OR REPLACE TABLE mart.medicine_velocity AS
WITH t AS (
  SELECT m.medicine_id, any_value(m.generic_name) AS generic_name, any_value(m.therapeutic_class) AS therapeutic_class, any_value(m.disease_category) AS disease_category,
         sum(f.qty_sold_packs) AS units_sold_12m, sum(f.net_sales_realized_usd) AS revenue_12m
  FROM dwh.fact_pharmacy_sales f JOIN dwh.dim_date d ON d.date_key = f.sales_date_key JOIN mart.v_medicine m ON m.medicine_key = f.medicine_key
  WHERE d.full_date > (SELECT as_of_sales FROM mart.params) - INTERVAL 12 MONTH GROUP BY m.medicine_id),
r AS (SELECT *, percent_rank() OVER (ORDER BY units_sold_12m) AS pr, sum(revenue_12m) OVER (ORDER BY revenue_12m DESC) / sum(revenue_12m) OVER () AS cum_rev_share FROM t)
SELECT *, CASE WHEN pr >= ${fast_pct} THEN 'Fast mover' WHEN pr <= ${slow_pct} THEN 'Slow mover' ELSE 'Medium mover' END AS velocity_class,
          CASE WHEN cum_rev_share <= 0.8 THEN 'A' WHEN cum_rev_share <= 0.95 THEN 'B' ELSE 'C' END AS abc_class
FROM r;

-- grain: medicine x calendar month number: seasonality index on HOSPITAL consumption (sales volumes carry a generator artifact, see docs)
CREATE OR REPLACE TABLE mart.hospital_seasonality AS
WITH m AS (SELECT medicine_id, month_start, sum(consumed_qty_packs) AS q FROM mart.hospital_demand_monthly GROUP BY 1, 2),
a AS (SELECT medicine_id, avg(q) AS avg_q FROM m GROUP BY 1)
SELECT m.medicine_id, month(m.month_start) AS month_no, avg(m.q / a.avg_q) AS seasonality_index, count(*) AS months_observed
FROM m JOIN a USING (medicine_id) GROUP BY 1, 2;
