
-- grain: one row per potentially exposed lot
CREATE OR REPLACE VIEW mart.cti_lot_exposure AS
SELECT
    lot_key,
    count(DISTINCT excursion_id) AS excursion_count,
    count(DISTINCT exposure_type) AS environment_count,
    count(*) AS exposure_record_count,

    sum(qty_exposed_packs) AS gross_exposed_packs,
    max(qty_exposed_packs) AS estimated_unique_exposed_packs,

    sum(exposed_value_cost_usd) AS gross_exposure_value_usd,
    max(exposed_value_cost_usd) AS estimated_unique_exposure_usd,

    sum(exposed_value_cost_usd)
        - max(exposed_value_cost_usd)
        AS repeated_exposure_value_usd,

    count(DISTINCT excursion_id) FILTER (
        WHERE exposure_type = 'WAREHOUSE_ZONE'
    ) AS warehouse_excursions,

    count(DISTINCT excursion_id) FILTER (
        WHERE exposure_type = 'TRANSIT'
    ) AS transit_excursions,

    CASE
        WHEN count(DISTINCT excursion_id) > 1
        THEN 1 ELSE 0
    END AS repeated_exposure_flag,

    CASE
        WHEN count(DISTINCT exposure_type) > 1
        THEN 1 ELSE 0
    END AS multi_environment_flag,

    CASE
        WHEN count(DISTINCT exposure_type) > 1
            THEN 'Warehouse and Transit'
        WHEN bool_or(exposure_type = 'TRANSIT')
            THEN 'Transit Only'
        ELSE 'Warehouse Only'
    END AS exposure_environment

FROM mart.batch_excursion_exposure
WHERE lot_key IS NOT NULL
  AND lot_key > 0
GROUP BY lot_key;


-- grain: existing excursion exposure record
CREATE OR REPLACE VIEW mart.cti_product_exposure AS
WITH product_rules AS (
    SELECT
        medicine_key,
        medicine_id,
        generic_name,
        therapeutic_class,
        cold_chain_flag,
        thermal_profile,

        CASE thermal_profile
            WHEN '2-8C' THEN 2.0
            WHEN '15-25C' THEN 15.0
        END AS allowed_temp_min_c,

        CASE thermal_profile
            WHEN '2-8C' THEN 8.0
            WHEN '15-25C' THEN 25.0
        END AS allowed_temp_max_c

    FROM mart.v_medicine
),
exposure AS (
    SELECT
        e.*,
        e.start_ts::DATE AS exposure_date,

        p.medicine_id,
        p.generic_name,
        p.therapeutic_class,
        p.cold_chain_flag,
        p.thermal_profile,
        p.allowed_temp_min_c,
        p.allowed_temp_max_c,

        l.warehouse_lot_id,
        l.inbound_shipment_id,
        l.inbound_line_no,

        x.device_key,
        x.zone_key,
        x.shipment_key,
        x.duration_observed_min,
        x.duration_estimated_min,

        x.min_temp_c AS observed_min_temp_c,
        x.peak_temp_c AS observed_max_temp_c,

        CASE
            WHEN p.allowed_temp_min_c IS NULL
              OR p.allowed_temp_max_c IS NULL
              OR x.min_temp_c IS NULL
              OR x.peak_temp_c IS NULL
                THEN NULL

            ELSE greatest(
                p.allowed_temp_min_c - x.min_temp_c,
                x.peak_temp_c - p.allowed_temp_max_c,
                0
            )
        END AS product_temp_deviation_c

    FROM mart.batch_excursion_exposure e

    LEFT JOIN product_rules p
        ON e.medicine_key = p.medicine_key

    LEFT JOIN mart.fact_excursion x
        ON e.excursion_id = x.excursion_id

    LEFT JOIN dwh.dim_lot l
        ON e.lot_key = l.lot_key
)
SELECT
    *,

    CASE
        WHEN product_temp_deviation_c IS NULL THEN NULL
        WHEN product_temp_deviation_c > 0 THEN 1
        ELSE 0
    END AS product_temp_breach_flag,

    CASE
        WHEN product_temp_deviation_c IS NULL
            THEN 'Not Assessed'

        WHEN observed_min_temp_c < allowed_temp_min_c
         AND observed_max_temp_c > allowed_temp_max_c
            THEN 'Both Limits Breached'

        WHEN observed_min_temp_c < allowed_temp_min_c
            THEN 'Below Minimum'

        WHEN observed_max_temp_c > allowed_temp_max_c
            THEN 'Above Maximum'

        ELSE 'Within Temperature Range'
    END AS product_temp_status,

    CASE
        WHEN product_temp_deviation_c IS NULL THEN NULL
        WHEN product_temp_deviation_c > 0
            THEN exposed_value_cost_usd
        ELSE 0
    END AS temp_breach_exposure_value_usd

FROM exposure;


-- grain: one row per medicine dimension key
CREATE OR REPLACE VIEW mart.cti_medicine_thermal_rules AS
SELECT
    medicine_key,
    medicine_id,
    generic_name,
    therapeutic_class,
    cold_chain_flag,
    thermal_profile,
    temp_min_c::DOUBLE AS allowed_temp_min_c,
    temp_max_c::DOUBLE AS allowed_temp_max_c
FROM dwh.dim_medicine
WHERE medicine_key > 0;


-- grain: excursion x potentially exposed lot
CREATE OR REPLACE VIEW mart.cti_exposure_events AS
WITH assessed AS (
    SELECT
        e.*,
        e.start_ts::DATE AS exposure_date,
        l.warehouse_lot_id,
        l.inbound_shipment_id,
        l.inbound_line_no,
        b.production_batch_id,
        m.medicine_id,
        m.generic_name,
        m.therapeutic_class,
        m.cold_chain_flag,
        m.thermal_profile,
        m.allowed_temp_min_c,
        m.allowed_temp_max_c,
        w.warehouse_id,
        x.device_key,
        x.zone_key,
        x.shipment_key,
        x.min_temp_c AS observed_min_temp_c,
        x.peak_temp_c AS observed_max_temp_c,
        x.peak_humidity_pct,
        x.peak_shock_g,
        x.duration_observed_min,
        x.duration_estimated_min,

        CASE
            WHEN m.allowed_temp_min_c IS NULL
              OR m.allowed_temp_max_c IS NULL
              OR x.min_temp_c IS NULL
              OR x.peak_temp_c IS NULL
                THEN NULL
            ELSE greatest(
                m.allowed_temp_min_c - x.min_temp_c,
                x.peak_temp_c - m.allowed_temp_max_c,
                0
            )
        END AS product_temp_deviation_c

    FROM mart.batch_excursion_exposure e

    JOIN mart.fact_excursion x
        ON x.excursion_id = e.excursion_id

    LEFT JOIN mart.cti_medicine_thermal_rules m
        ON m.medicine_key = e.medicine_key

    LEFT JOIN dwh.dim_lot l
        ON l.lot_key = e.lot_key

    LEFT JOIN dwh.dim_batch b
        ON b.batch_key = e.batch_key

    LEFT JOIN dwh.dim_warehouse w
        ON w.warehouse_key = e.warehouse_key
)
SELECT
    *,
    CASE
        WHEN product_temp_deviation_c IS NULL
            THEN 'Unknown'
        WHEN product_temp_deviation_c > 0
            THEN 'Outside Product Range'
        ELSE 'Within Product Range'
    END AS product_thermal_status,

    CASE
        WHEN product_temp_deviation_c IS NULL THEN NULL
        WHEN product_temp_deviation_c > 0 THEN 1
        ELSE 0
    END AS product_temp_breach_flag,

    CASE
        WHEN product_temp_deviation_c IS NULL
            THEN 'Unknown'
        WHEN product_temp_deviation_c >= 3
            THEN 'Critical'
        WHEN product_temp_deviation_c >= 1
            THEN 'Major'
        WHEN product_temp_deviation_c > 0
            THEN 'Minor'
        ELSE 'No Temperature Breach'
    END AS product_thermal_severity

FROM assessed;


-- grain: sensor reading x medicine
CREATE OR REPLACE VIEW mart.cti_product_readings AS
WITH warehouse_products AS (
    SELECT DISTINCT
        snapshot_date,
        warehouse_key,
        zone_key,
        medicine_key
    FROM dwh.fact_inventory_snapshot
    WHERE closing_qty_packs > 0
),
shipment_products AS (
    SELECT DISTINCT
        shipment_key,
        medicine_key
    FROM dwh.fact_manufacturer_delivery
    WHERE shipped_qty_packs > 0
),
associations AS (
    SELECT
        f.sensor_reading_id,
        f.event_ts,
        f.device_key,
        f.warehouse_key,
        f.zone_key,
        f.shipment_key,
        p.medicine_key,
        f.temperature_c,
        f.temp_breach_calc,
        f.confirmed_breach,
        'WAREHOUSE' AS location_type
    FROM dwh.fact_iot_reading f
    JOIN dwh.dim_device d
        ON d.device_key = f.device_key
    JOIN warehouse_products p
        ON p.snapshot_date = f.event_ts::DATE
       AND p.zone_key = f.zone_key
       AND p.warehouse_key = f.warehouse_key
    WHERE d.asset_type = 'WarehouseZone'

    UNION ALL

    SELECT
        f.sensor_reading_id,
        f.event_ts,
        f.device_key,
        f.warehouse_key,
        f.zone_key,
        f.shipment_key,
        p.medicine_key,
        f.temperature_c,
        f.temp_breach_calc,
        f.confirmed_breach,
        'TRANSIT' AS location_type
    FROM dwh.fact_iot_reading f
    JOIN dwh.dim_device d
        ON d.device_key = f.device_key
    JOIN shipment_products p
        ON p.shipment_key = f.shipment_key
    WHERE d.asset_type = 'Shipment'
),
assessed AS (
    SELECT
        a.*,
        m.medicine_id,
        m.thermal_profile,
        m.allowed_temp_min_c,
        m.allowed_temp_max_c,
        CASE
            WHEN a.temperature_c IS NULL
              OR m.allowed_temp_min_c IS NULL
              OR m.allowed_temp_max_c IS NULL
                THEN NULL
            ELSE greatest(
                m.allowed_temp_min_c - a.temperature_c,
                a.temperature_c - m.allowed_temp_max_c,
                0
            )
        END AS product_temp_deviation_c
    FROM associations a
    LEFT JOIN mart.cti_medicine_thermal_rules m
        ON m.medicine_key = a.medicine_key
)
SELECT
    *,
    CASE
        WHEN product_temp_deviation_c IS NULL THEN NULL
        WHEN product_temp_deviation_c > 0 THEN 1
        ELSE 0
    END AS product_temp_breach_flag,

    CASE
        WHEN product_temp_deviation_c IS NULL THEN NULL
        WHEN product_temp_deviation_c > 0
         AND temp_breach_calc IS FALSE THEN 1
        ELSE 0
    END AS additional_product_breach_flag
FROM assessed;


-- grain: day x medicine x monitoring location
CREATE OR REPLACE VIEW mart.cti_product_thermal_daily AS
SELECT
    event_ts::DATE AS reading_date,
    medicine_key,
    medicine_id,
    thermal_profile,
    location_type,
    warehouse_key,
    zone_key,
    shipment_key,

    count(*) AS product_reading_count,

    count(product_temp_breach_flag)
        AS assessed_reading_count,

    count(*) FILTER (
        WHERE product_temp_breach_flag = 1
    ) AS product_breach_readings,

    count(*) FILTER (
        WHERE product_temp_breach_flag = 0
    ) AS compliant_product_readings,

    count(*) FILTER (
        WHERE product_temp_breach_flag IS NULL
    ) AS unknown_product_readings,

    count(*) FILTER (
        WHERE additional_product_breach_flag = 1
    ) AS additional_product_breach_readings,

    min(temperature_c) AS min_temp_c,
    max(temperature_c) AS max_temp_c,
    sum(temperature_c) AS temperature_sum_c,
    count(temperature_c) AS temperature_reading_count,
    max(product_temp_deviation_c) AS peak_deviation_c

FROM mart.cti_product_readings
GROUP BY ALL;
