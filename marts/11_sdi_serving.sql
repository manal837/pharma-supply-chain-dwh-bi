CREATE SCHEMA IF NOT EXISTS mart;

CREATE OR REPLACE VIEW mart.sdi_sales AS
SELECT
    s.*,
    s.net_sales_usd - s.net_sales_realized_usd
        AS return_adjustment_usd,
    s.gross_sales_usd - s.net_sales_realized_usd
        AS revenue_leakage_usd
FROM dwh.fact_pharmacy_sales s;


CREATE OR REPLACE VIEW mart.sdi_demand AS
SELECT
    d.*,
    ABS(
        d.consumed_qty_packs - d.forecast_demand_packs
    ) AS absolute_forecast_error_packs,
    d.consumed_qty_packs - d.forecast_demand_packs
        AS forecast_bias_packs,
    GREATEST(
        0,
        d.approved_qty_packs - d.received_qty_packs
    ) AS approved_not_received_packs
FROM dwh.fact_hospital_demand d;