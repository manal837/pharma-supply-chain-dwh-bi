CREATE SCHEMA IF NOT EXISTS mart;

CREATE OR REPLACE VIEW mart.iri_stock_health AS
SELECT
    s.*,
    w.warehouse_name,
    w.state AS warehouse_state,

    CASE
        WHEN s.stock_status = 'Inactive (no recent demand)'
        THEN 0 ELSE 1
    END AS active_position_flag,

    CASE
        WHEN s.stock_status IN ('Stockout', 'Critical', 'At risk')
        THEN 1 ELSE 0
    END AS risk_position_flag,

    CASE
        WHEN s.stock_status = 'Stockout'
        THEN 1 ELSE 0
    END AS stockout_position_flag,

    CASE
        WHEN s.stock_status = 'Overstock'
        THEN 1 ELSE 0
    END AS overstock_position_flag,

    CASE
        WHEN s.stock_status = 'Overstock'
        THEN s.value_cost_usd ELSE 0
    END AS overstock_value_usd,

    CASE
        WHEN s.stock_status IN ('Stockout', 'Critical', 'At risk')
        THEN s.replenishment_value_cost_usd ELSE 0
    END AS priority_replenishment_cost_usd,

    s.safety_stock_days + s.lead_time_days
        AS target_coverage_days,

    s.days_of_inventory - s.safety_stock_days
        AS safety_stock_gap_days,

    CASE
        WHEN s.stock_status = 'Stockout' THEN 1
        WHEN s.stock_status = 'Critical' THEN 2
        WHEN s.stock_status = 'At risk' THEN 3
        WHEN s.stock_status = 'Healthy' THEN 4
        WHEN s.stock_status = 'Overstock' THEN 5
        WHEN s.stock_status = 'No recent outbound' THEN 6
        ELSE 7
    END AS priority_rank

FROM mart.stock_health s
JOIN dwh.dim_warehouse w
    ON s.warehouse_id = w.warehouse_id;


CREATE OR REPLACE VIEW mart.iri_expiry AS
SELECT
    i.*,

    CASE
        WHEN days_to_expiry IS NULL THEN 'Unknown'
        WHEN days_to_expiry < 0 THEN 'Expired'
        WHEN days_to_expiry <= 30 THEN '0-30 days'
        WHEN days_to_expiry <= 60 THEN '31-60 days'
        WHEN days_to_expiry <= 90 THEN '61-90 days'
        WHEN days_to_expiry <= 180 THEN '91-180 days'
        ELSE 'Above 180 days'
    END AS expiry_window,

    CASE
        WHEN days_to_expiry IS NULL THEN 7
        WHEN days_to_expiry < 0 THEN 1
        WHEN days_to_expiry <= 30 THEN 2
        WHEN days_to_expiry <= 60 THEN 3
        WHEN days_to_expiry <= 90 THEN 4
        WHEN days_to_expiry <= 180 THEN 5
        ELSE 6
    END AS expiry_window_sort,

    CASE
        WHEN days_to_expiry BETWEEN 0 AND 30
        THEN value_cost_usd ELSE 0
    END AS expiry_value_30d,

    CASE
        WHEN days_to_expiry BETWEEN 0 AND 60
        THEN value_cost_usd ELSE 0
    END AS expiry_value_60d,

    CASE
        WHEN days_to_expiry BETWEEN 0 AND 90
        THEN value_cost_usd ELSE 0
    END AS expiry_value_90d,

    CASE
        WHEN days_to_expiry BETWEEN 0 AND 90
        THEN closing_qty_packs ELSE 0
    END AS expiry_packs_90d,

    CASE
        WHEN days_to_expiry < 0
        THEN value_cost_usd ELSE 0
    END AS expired_inventory_value_usd,

    CASE
        WHEN below_min_remaining_shelf_life
        THEN 1 ELSE 0
    END AS shelf_life_violation_flag,

    CASE
        WHEN below_min_remaining_shelf_life
        THEN value_cost_usd ELSE 0
    END AS shelf_life_violation_value_usd,

    CASE
        WHEN days_to_expiry IS NULL
            THEN 'Verify expiry date'
        WHEN days_to_expiry < 0
            THEN 'Quarantine and review'
        WHEN below_min_remaining_shelf_life
            THEN 'Quality review'
        WHEN available_qty_packs <= 0
            THEN 'Review stock availability'
        WHEN days_to_expiry <= 30
            THEN 'Urgent dispatch review'
        WHEN days_to_expiry <= 90
            THEN 'Prioritise allocation'
        ELSE 'Routine monitoring'
    END AS recommended_action

FROM mart.inventory_current i;


CREATE OR REPLACE VIEW mart.iri_fefo AS
SELECT
    f.*,
    w.warehouse_name,
    w.state AS warehouse_state,

    eligible_lot_days - proxy_violation_lot_days
        AS proxy_compliant_lot_days,

    shipping_lot_days - eligible_lot_days
        AS non_eligible_lot_days

FROM mart.fefo_check_monthly f
JOIN dwh.dim_warehouse w
    ON f.warehouse_id = w.warehouse_id;


CREATE OR REPLACE VIEW mart.iri_inventory_history AS
SELECT
    a.*,
    w.warehouse_name,
    w.state AS warehouse_state,

    CASE
        WHEN a.is_stockout_day THEN 1 ELSE 0
    END AS stockout_day_flag,

    CASE
        WHEN a.prior_outbound_90d > 0
          OR a.outbound_qty > 0
          OR a.available_qty > 0
        THEN 1 ELSE 0
    END AS active_position_day_flag

FROM mart.agg_inventory_position a
JOIN dwh.dim_warehouse w
    ON a.warehouse_id = w.warehouse_id;


CREATE OR REPLACE VIEW mart.iri_warehouse_capacity AS
SELECT
    u.*,
    w.state AS warehouse_state,

    u.total_capacity_packs - u.on_hand_packs
        AS remaining_capacity_packs,

    CASE
        WHEN u.utilization_pct > 1 THEN 'Over capacity'
        WHEN u.utilization_pct >= 0.85 THEN 'High utilisation'
        WHEN u.utilization_pct >= 0.50 THEN 'Moderate utilisation'
        ELSE 'Low utilisation'
    END AS capacity_status

FROM mart.warehouse_utilization_daily u
JOIN dwh.dim_warehouse w
    ON u.warehouse_id = w.warehouse_id;
    


CREATE OR REPLACE VIEW mart.iri_supply_flow AS
SELECT
    month_start,
    medicine_id,
    COALESCE(released_qty, 0) AS released_qty,
    COALESCE(dispatched_qty, 0) AS dispatched_qty,
    COALESCE(received_qty, 0) AS received_qty,
    COALESCE(damaged_in_transit_qty, 0) AS damaged_in_transit_qty,
    COALESCE(outbound_qty, 0) AS outbound_qty,
    COALESCE(expired_qty, 0) AS expired_qty,

    COALESCE(received_qty, 0) - COALESCE(outbound_qty, 0)
        AS net_supply_flow_packs

FROM mart.supply_flow_monthly;