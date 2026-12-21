
CREATE OR REPLACE VIEW mart.cti_reporting_period AS
SELECT
    min(event_ts)::DATE AS first_reporting_date,
    max(event_ts)::DATE AS last_reporting_date,
    max(event_ts) AS latest_reading_timestamp
FROM dwh.fact_iot_reading;

CREATE OR REPLACE VIEW mart.cti_hourly_telemetry AS
WITH associated AS (
    SELECT DISTINCT sensor_reading_id
    FROM mart.cti_product_readings
),
readings AS (
    SELECT
        f.*,
        d.device_id,
        d.asset_type,
        s.carrier_key,
        CASE
            WHEN d.asset_type = 'Shipment'
                THEN 'TRANSIT'
            WHEN d.asset_type = 'WarehouseZone'
                THEN 'WAREHOUSE'
            ELSE 'UNKNOWN'
        END AS location_type,
        CASE
            WHEN d.asset_type = 'Shipment'
                THEN coalesce(s.warehouse_key, f.warehouse_key)
            ELSE f.warehouse_key
        END AS reporting_warehouse_key,
        coalesce(rs.reading_quality = 'Valid', false) AS quality_valid,
        a.sensor_reading_id IS NOT NULL AS product_associated
    FROM dwh.fact_iot_reading f
    LEFT JOIN dwh.dim_device d
        ON d.device_key = f.device_key
    LEFT JOIN dwh.dim_reading_status rs
        ON rs.status_key = f.status_key
    LEFT JOIN dwh.dim_shipment s
        ON s.shipment_key = f.shipment_key
    LEFT JOIN associated a
        ON a.sensor_reading_id = f.sensor_reading_id
)
SELECT
    event_ts::DATE AS reporting_date,
    date_trunc('hour', event_ts) AS reporting_hour,
    event_hour AS hour_of_day,
    device_key,
    device_id,
    location_type,
    zone_key,
    shipment_key,
    carrier_key,
    reporting_warehouse_key,

    count(*) AS total_readings,

    count(*) FILTER (
        WHERE quality_valid
    ) AS valid_readings,

    count(*) FILTER (
        WHERE NOT quality_valid
    ) AS suspect_readings,

    count(*) FILTER (
        WHERE product_associated
    ) AS associated_readings,

    count(*) FILTER (
        WHERE quality_valid
          AND temp_breach_calc IS NOT NULL
    ) AS temperature_assessed_readings,

    count(*) FILTER (
        WHERE quality_valid AND temp_breach_calc
    ) AS temperature_breach_readings,

    count(*) FILTER (
        WHERE quality_valid
          AND humidity_breach_calc IS NOT NULL
    ) AS humidity_assessed_readings,

    count(*) FILTER (
        WHERE quality_valid AND humidity_breach_calc
    ) AS humidity_breach_readings,

    count(*) FILTER (
        WHERE quality_valid AND shock_breach_calc
    ) AS shock_breach_readings,

    count(*) FILTER (
        WHERE confirmed_breach
    ) AS confirmed_breach_readings,

    sum(temperature_c) FILTER (
        WHERE quality_valid
    ) AS temperature_sum,

    count(temperature_c) FILTER (
        WHERE quality_valid
    ) AS temperature_count,

    min(temperature_c) FILTER (
        WHERE quality_valid
    ) AS minimum_temperature_c,

    max(temperature_c) FILTER (
        WHERE quality_valid
    ) AS maximum_temperature_c,

    sum(humidity_pct) FILTER (
        WHERE quality_valid
    ) AS humidity_sum,

    count(humidity_pct) FILTER (
        WHERE quality_valid
    ) AS humidity_count,

    max(humidity_pct) FILTER (
        WHERE quality_valid
    ) AS maximum_humidity_pct,

    max(shock_g) FILTER (
        WHERE quality_valid
    ) AS maximum_shock_g

FROM readings
GROUP BY ALL;

CREATE OR REPLACE VIEW mart.cti_excursions AS
SELECT
    x.*,
    x.start_ts::DATE AS reporting_date,
    s.carrier_key,
    CASE
        WHEN x.location_type = 'TRANSIT'
            THEN coalesce(s.warehouse_key, x.warehouse_key)
        ELSE x.warehouse_key
    END AS reporting_warehouse_key,
    CASE
        WHEN x.location_type = 'TRANSIT'
            THEN s.shipment_id
        ELSE z.storage_zone_id
    END AS location_id
FROM mart.fact_excursion x
LEFT JOIN dwh.dim_shipment s
    ON s.shipment_key = x.shipment_key
LEFT JOIN dwh.dim_storage_zone z
    ON z.zone_key = x.zone_key;

CREATE OR REPLACE VIEW mart.cti_shipments AS
SELECT
    x.*,
    x.dispatch_date AS reporting_date,
    s.carrier_key,
    s.warehouse_key AS reporting_warehouse_key,
    s.plant_key,
    s.monitoring_required,

    1 AS shipment_flag,
    x.on_time::INTEGER AS on_time_flag,
    x.in_full::INTEGER AS in_full_flag,
    x.otif::INTEGER AS otif_flag,

    CASE
        WHEN coalesce(x.sensor_readings, 0) > 0
        THEN 1 ELSE 0
    END AS monitored_flag,

    CASE
        WHEN s.monitoring_required = 'Y'
        THEN 1 ELSE 0
    END AS monitoring_required_flag,

    CASE
        WHEN s.monitoring_required = 'Y'
         AND coalesce(x.sensor_readings, 0) > 0
        THEN 1 ELSE 0
    END AS required_monitored_flag,

    CASE
        WHEN x.confirmed_breach_readings > 0
        THEN 1 ELSE 0
    END AS excursion_shipment_flag

FROM mart.shipment_cold_chain x
JOIN dwh.dim_shipment s
    ON s.shipment_key = x.shipment_key
WHERE x.shipment_key > 0
  AND x.actual_date IS NOT NULL
  AND x.dispatch_date IS NOT NULL
  AND x.actual_date <= (
      SELECT last_reporting_date
      FROM mart.cti_reporting_period
  );
