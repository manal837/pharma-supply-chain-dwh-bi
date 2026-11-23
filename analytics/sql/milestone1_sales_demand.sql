-- 1. total sales revenue
SELECT ROUND(SUM(net_sales_realized_usd), 2) AS total_revenue_usd FROM mart.sales_monthly;
-- 2. total sales transactions
SELECT SUM(sales_lines) AS total_transactions FROM mart.sales_monthly;
-- 3. total medicine packs sold
SELECT SUM(qty_sold_packs) AS total_packs_sold FROM mart.sales_monthly;
-- 4. average sales transaction value
SELECT ROUND(SUM(net_sales_realized_usd) / NULLIF(SUM(sales_lines), 0),2) AS average_transaction_value_usd FROM mart.sales_monthly;
-- 5. sales performance by year
SELECT YEAR(month_start) AS sales_year, SUM(sales_lines) AS total_transactions, SUM(qty_sold_packs) AS packs_sold, ROUND(SUM(net_sales_realized_usd), 2) AS revenue_usd FROM mart.sales_monthly GROUP BY YEAR(month_start) ORDER BY sales_year;
-- 6. month over month revenue growth
WITH monthly_revenue AS ( SELECT month_start, SUM(net_sales_realized_usd) AS revenue FROM mart.sales_monthly GROUP BY month_start), revenue_comparison AS ( SELECT month_start, revenue, LAG(revenue) OVER (ORDER BY month_start) AS previous_revenue FROM monthly_revenue)SELECT month_start, ROUND(revenue, 2) AS revenue_usd, ROUND(previous_revenue, 2) AS previous_revenue_usd, ROUND(100.0 * (revenue - previous_revenue)/ NULLIF(previous_revenue, 0),2) AS growth_percentage FROM revenue_comparison ORDER BY month_start;
-- 8. hospitals ranked by demand
SELECT hospital_id,hospital_name, SUM(requested_qty_packs) AS requested_packs, SUM(consumed_qty_packs) AS consumed_packs FROM mart.hospital_demand_monthly GROUP BY hospital_id, hospital_name ORDER BY requested_packs DESC;
-- 9. overall unfulfilled hospital demand
SELECT SUM(requested_qty_packs) AS requested_packs, SUM(unfulfilled_demand_packs) AS unfulfilled_packs, ROUND( 100.0 * SUM(unfulfilled_demand_packs) / NULLIF(SUM(requested_qty_packs), 0),2) AS unfulfilled_percentage FROM mart.hospital_demand_monthly;
-- 11. Sales trend monthly
SELECT month_start, sum(net_sales_usd) AS net_sales_usd, sum(net_sales_realized_usd) AS net_sales_realized_usd, sum(gross_margin_usd) AS gross_margin_usd, sum(qty_sold_packs) AS packs FROM mart.sales_monthly GROUP BY 1 ORDER BY 1;
-- 12. sales revenue by channel
SELECT channel_name, sum(net_sales_usd) AS net_sales_usd, sum(net_sales_realized_usd) AS net_sales_realized_usd, 1 - sum(net_sales_realized_usd) / sum(net_sales_usd) AS unrealised_share FROM mart.sales_monthly GROUP BY 1 ORDER BY 2 DESC;
-- 13. sales top medicines
SELECT m.generic_name, v.velocity_class, v.abc_class, v.units_sold_12m, v.revenue_12m FROM mart.medicine_velocity v JOIN (SELECT DISTINCT medicine_id, generic_name FROM dwh.dim_medicine WHERE is_current) m USING (medicine_id) ORDER BY revenue_12m DESC LIMIT 15;
-- 14. sales forecast vs actual_monthly
SELECT month_start, sum(forecast_demand_packs) AS forecast, sum(consumed_qty_packs) AS consumed, sum(abs_forecast_error_packs) * 1.0 / sum(consumed_qty_packs) AS wape FROM mart.hospital_demand_monthly GROUP BY 1 ORDER BY 1;
-- 15. sales unfulfilled by hospital
SELECT hospital_name, sum(unfulfilled_demand_packs) AS unfulfilled_packs, sum(stockout_days) AS stockout_days, sum(unfulfilled_demand_packs) * 1.0 / sum(requested_qty_packs) AS unfulfilled_rate FROM mart.hospital_demand_monthly WHERE month_start > (SELECT max(month_start) FROM mart.hospital_demand_monthly) - INTERVAL 12 MONTH GROUP BY 1 ORDER BY 2 DESC;
-- 16. sales therapeutic class
SELECT m.therapeutic_class, sum(s.net_sales_realized_usd) AS revenue, sum(s.qty_sold_packs) AS packs FROM mart.sales_monthly s JOIN (SELECT DISTINCT medicine_id, therapeutic_class FROM dwh.dim_medicine WHERE is_current) m USING (medicine_id) GROUP BY 1 ORDER BY 2 DESC LIMIT 15;
