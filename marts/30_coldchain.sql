-- ============ PHASE 3: TRACEABILITY & COLD CHAIN ============
-- grain: device x date x hour. Sensor events are aggregated here BEFORE any batch/shipment-level reasoning.
CREATE OR REPLACE TABLE mart.agg_iot_hourly AS
SELECT d.full_date, f.event_hour, f.device_key, dv.device_id, dv.asset_type, f.zone_key, f.shipment_key, f.warehouse_key,
  count(*) AS readings, avg(f.temperature_c) AS avg_temp_c, min(f.temperature_c) AS min_temp_c, max(f.temperature_c) AS max_temp_c,
  avg(f.humidity_pct) AS avg_humidity_pct, max(f.humidity_pct) AS max_humidity_pct, max(f.shock_g) AS max_shock_g,
  count(*) FILTER (WHERE f.temp_breach_calc) AS temp_breach_readings, count(*) FILTER (WHERE f.humidity_breach_calc) AS humidity_breach_readings,
  count(*) FILTER (WHERE f.shock_breach_calc) AS shock_breach_readings, count(*) FILTER (WHERE f.confirmed_breach) AS confirmed_breach_readings,
  count(*) FILTER (WHERE f.breach_calc AND NOT f.confirmed_breach) AS suspect_breach_readings, max(f.temp_deviation_c) AS max_temp_deviation_c,
  -- exposure minutes are an ESTIMATE: breaching readings x sampling interval (180 min warehouse, 30 min transit)
  count(*) FILTER (WHERE f.confirmed_breach) * CASE WHEN dv.asset_type = 'Shipment' THEN ${int_ship} ELSE ${int_wh} END AS est_breach_minutes,
  count(*) FILTER (WHERE f.latency_s > 300) AS late_readings, avg(f.latency_s) AS avg_latency_s
FROM dwh.fact_iot_reading f JOIN dwh.dim_date d ON d.date_key = f.event_date_key JOIN dwh.dim_device dv ON dv.device_key = f.device_key GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;

-- grain: one excursion EPISODE = consecutive CONFIRMED breaching readings of the same device (gaps-and-islands).
-- A sensor event is not a batch incident: episodes are the bridge between the two.

CREATE OR REPLACE TABLE mart.fact_excursion AS
WITH readings AS (
    SELECT
        f.*,
        dv.asset_type,
        CASE
            WHEN dv.asset_type = 'Shipment'
                THEN ${int_ship}
            ELSE ${int_wh}
        END AS interval_min,
        lag(f.event_ts) OVER w AS previous_ts,
        lag(f.confirmed_breach) OVER w AS previous_breach,
        lag(f.zone_key) OVER w AS previous_zone,
        lag(f.shipment_key) OVER w AS previous_shipment,
        lag(f.warehouse_key) OVER w AS previous_warehouse
    FROM dwh.fact_iot_reading f
    JOIN dwh.dim_device dv
        ON dv.device_key = f.device_key
    WINDOW w AS (
        PARTITION BY f.device_key
        ORDER BY f.event_ts, f.sensor_reading_id
    )
),
boundaries AS (
    SELECT *,
        CASE
            WHEN confirmed_breach IS NOT TRUE THEN 0
            WHEN previous_breach IS NOT TRUE THEN 1
            WHEN event_ts >
                previous_ts + interval_min * INTERVAL '1 minute'
                THEN 1
            WHEN zone_key IS DISTINCT FROM previous_zone THEN 1
            WHEN shipment_key IS DISTINCT FROM previous_shipment THEN 1
            WHEN warehouse_key IS DISTINCT FROM previous_warehouse THEN 1
            ELSE 0
        END AS new_episode
    FROM readings
),
numbered AS (
    SELECT *,
        sum(new_episode) OVER (
            PARTITION BY device_key
            ORDER BY event_ts, sensor_reading_id
            ROWS UNBOUNDED PRECEDING
        ) AS episode_no
    FROM boundaries
),
episodes AS (
    SELECT
        device_key,
        episode_no,
        asset_type,
        zone_key,
        shipment_key,
        warehouse_key,
        interval_min,
        min(sensor_reading_id) AS episode_identifier,
        min(event_ts) AS start_ts,
        max(event_ts) AS end_ts,
        count(*) AS readings,
        bool_or(temp_breach_calc) AS has_temp,
        bool_or(humidity_breach_calc) AS has_humidity,
        bool_or(shock_breach_calc) AS has_shock,
        max(temp_deviation_c) AS peak_temp_deviation_c,
        max(temperature_c) AS peak_temp_c,
        min(temperature_c) AS min_temp_c,
        max(humidity_pct) AS peak_humidity_pct,
        max(shock_g) AS peak_shock_g,
        max(
            greatest(
                humidity_pct - thr_humidity_max_pct,
                0
            )
        ) AS peak_humidity_deviation_pct
    FROM numbered
    WHERE confirmed_breach
    GROUP BY
        device_key,
        episode_no,
        asset_type,
        zone_key,
        shipment_key,
        warehouse_key,
        interval_min
)
SELECT
    dv.device_id || '#' || e.episode_identifier AS excursion_id,
    e.device_key,
    e.asset_type,
    CASE
        WHEN e.asset_type = 'Shipment' THEN 'TRANSIT'
        ELSE 'WAREHOUSE'
    END AS location_type,
    e.zone_key,
    e.shipment_key,
    e.warehouse_key,
    e.start_ts,
    e.end_ts,
    strftime(e.start_ts, '%Y%m%d')::INTEGER AS start_date_key,
    e.readings,
    date_diff('minute', e.start_ts, e.end_ts)
        AS duration_observed_min,
    date_diff('minute', e.start_ts, e.end_ts) + e.interval_min
        AS duration_estimated_min,
    CASE
        WHEN coalesce(e.has_temp::INT, 0)
           + coalesce(e.has_humidity::INT, 0)
           + coalesce(e.has_shock::INT, 0) > 1 THEN 'Mixed'
        WHEN e.has_temp THEN 'Temperature'
        WHEN e.has_humidity THEN 'Humidity'
        WHEN e.has_shock THEN 'Shock'
        ELSE 'Unknown'
    END AS excursion_type,
    CASE
        WHEN e.peak_temp_deviation_c >= 3
          OR e.peak_shock_g >= 4
          OR e.peak_humidity_deviation_pct >= 10
            THEN 'Critical'
        WHEN e.peak_temp_deviation_c >= 1
          OR e.peak_shock_g >= 3
          OR e.peak_humidity_deviation_pct >= 5
            THEN 'Major'
        ELSE 'Minor'
    END AS severity,
    e.peak_temp_deviation_c,
    e.peak_temp_c,
    e.min_temp_c,
    e.peak_humidity_pct,
    e.peak_shock_g,
    e.peak_humidity_deviation_pct
FROM episodes e
JOIN dwh.dim_device dv
    ON dv.device_key = e.device_key;

-- grain: excursion x potentially exposed lot or shipment line
CREATE OR REPLACE TABLE mart.batch_excursion_exposure AS
SELECT x.excursion_id, 'WAREHOUSE_ZONE' AS exposure_type, f.lot_key, f.batch_key, f.medicine_key, f.warehouse_key, x.start_ts, x.end_ts, x.excursion_type, x.severity,
  x.peak_temp_deviation_c, max(f.closing_qty_packs) AS qty_exposed_packs, max(f.closing_value_cost_usd) AS exposed_value_cost_usd
FROM mart.fact_excursion x JOIN dwh.fact_inventory_snapshot f ON f.zone_key = x.zone_key AND f.snapshot_date BETWEEN x.start_ts::DATE AND x.end_ts::DATE AND f.closing_qty_packs > 0
WHERE x.location_type = 'WAREHOUSE' GROUP BY ALL
UNION ALL
SELECT x.excursion_id, 'TRANSIT', l.lot_key, d.batch_key, d.medicine_key, d.warehouse_key, x.start_ts, x.end_ts, x.excursion_type, x.severity, x.peak_temp_deviation_c,
  d.shipped_qty_packs, d.shipped_qty_packs * coalesce(b.cost_per_pack_usd, 0)
FROM mart.fact_excursion x JOIN dwh.fact_manufacturer_delivery d ON d.shipment_key = x.shipment_key
JOIN dwh.dim_shipment s ON s.shipment_key = d.shipment_key JOIN dwh.dim_batch b ON b.batch_key = d.batch_key
LEFT JOIN dwh.dim_lot l ON l.inbound_shipment_id = s.shipment_id AND l.inbound_line_no = d.line_no
WHERE x.location_type = 'TRANSIT';

-- grain: production batch. Exposure -> what happened downstream afterwards (POTENTIALLY affected: sensors are zone/shipment level, not lot level)
CREATE OR REPLACE TABLE mart.batch_cold_chain_summary AS
WITH bx AS (SELECT batch_key, count(DISTINCT excursion_id) AS excursions, count(DISTINCT excursion_id) FILTER (WHERE exposure_type = 'TRANSIT') AS transit_excursions,
              count(DISTINCT excursion_id) FILTER (WHERE exposure_type = 'WAREHOUSE_ZONE') AS warehouse_excursions, min(start_ts) AS first_exposure_ts,
              max(peak_temp_deviation_c) AS max_temp_deviation_c, count(DISTINCT excursion_id) FILTER (WHERE severity = 'Critical') AS critical_excursions
            FROM mart.batch_excursion_exposure GROUP BY 1),
lx AS (SELECT batch_key, sum(q) AS qty_exposed_packs, sum(v) AS exposed_value_cost_usd FROM
         (SELECT batch_key, lot_key, max(qty_exposed_packs) AS q, max(exposed_value_cost_usd) AS v FROM mart.batch_excursion_exposure GROUP BY 1, 2) GROUP BY 1),
dl AS (SELECT f.batch_key, count(*) AS pharmacy_deliveries_after, sum(f.delivery_qty_packs) AS packs_delivered_after FROM dwh.fact_pharmacy_delivery f
       JOIN bx ON bx.batch_key = f.batch_key JOIN dwh.dim_date d ON d.date_key = f.date_key WHERE d.full_date >= bx.first_exposure_ts::DATE GROUP BY 1),
sl AS (SELECT f.batch_key, sum(f.qty_sold_packs) AS packs_sold_after, sum(f.net_sales_realized_usd) AS revenue_after_usd FROM dwh.fact_pharmacy_sales f
       JOIN bx ON bx.batch_key = f.batch_key JOIN dwh.dim_date d ON d.date_key = f.sales_date_key WHERE d.full_date >= bx.first_exposure_ts::DATE GROUP BY 1)
SELECT b.production_batch_id, m.medicine_id, m.generic_name, m.cold_chain_flag, b.expiry_date, bx.excursions, bx.transit_excursions, bx.warehouse_excursions, bx.critical_excursions,
  bx.first_exposure_ts, bx.max_temp_deviation_c, lx.qty_exposed_packs, lx.exposed_value_cost_usd,
  coalesce(dl.pharmacy_deliveries_after, 0) AS pharmacy_deliveries_after_exposure, coalesce(dl.packs_delivered_after, 0) AS packs_delivered_after_exposure,
  coalesce(sl.packs_sold_after, 0) AS packs_sold_after_exposure, coalesce(sl.revenue_after_usd, 0) AS revenue_after_exposure_usd
FROM bx JOIN dwh.dim_batch b ON b.batch_key = bx.batch_key JOIN mart.v_medicine m ON m.medicine_key = b.medicine_key
LEFT JOIN lx ON lx.batch_key = bx.batch_key LEFT JOIN dl ON dl.batch_key = bx.batch_key LEFT JOIN sl ON sl.batch_key = bx.batch_key;

-- grain: shipment. Line outcomes are rolled up to shipment level (OTIF at shipment level = on time AND every line in full).
CREATE OR REPLACE TABLE mart.shipment_cold_chain AS
WITH ln AS (SELECT f.shipment_key, count(*) AS lines, sum(f.shipped_qty_packs) AS shipped_qty, sum(f.received_qty_packs) AS received_qty, sum(f.damaged_qty_packs) AS damaged_qty,
              sum(f.short_qty_packs) AS short_qty, sum(f.freight_cost_usd) AS freight_cost_usd, bool_and(o.on_time_flag = 'Y') AS on_time, bool_and(o.in_full_flag = 'Y') AS in_full,
              bool_and(o.otif_flag = 'Y') AS otif, max(f.days_late) AS days_late FROM dwh.fact_manufacturer_delivery f JOIN dwh.dim_delivery_outcome o ON o.outcome_key = f.outcome_key GROUP BY 1),
sx AS (SELECT shipment_key, count(*) AS sensor_readings, count(*) FILTER (WHERE confirmed_breach) AS confirmed_breach_readings,
         count(*) FILTER (WHERE temp_breach_calc AND confirmed_breach) AS temp_breach_readings, count(*) FILTER (WHERE shock_breach_calc AND confirmed_breach) AS shock_events,
         min(temperature_c) AS min_temp_c, max(temperature_c) AS max_temp_c, max(temp_deviation_c) AS max_temp_deviation_c, max(shock_g) AS max_shock_g
       FROM dwh.fact_iot_reading WHERE shipment_key > 0 GROUP BY 1)
SELECT s.shipment_id, s.sscc18, c.carrier_name, s.transport_mode, w.warehouse_id, pl.plant_id, s.cold_chain_required, s.dispatch_date, s.promised_date, s.actual_date, s.transit_hours,
  s.distance_miles, ln.*, sx.sensor_readings, coalesce(sx.confirmed_breach_readings, 0) AS confirmed_breach_readings, coalesce(sx.temp_breach_readings, 0) AS temp_breach_readings,
  coalesce(sx.shock_events, 0) AS shock_events, sx.min_temp_c, sx.max_temp_c, sx.max_temp_deviation_c, sx.max_shock_g, (sx.sensor_readings IS NULL) AS no_sensor_data
FROM dwh.dim_shipment s JOIN ln ON ln.shipment_key = s.shipment_key JOIN dwh.dim_carrier c ON c.carrier_key = s.carrier_key
JOIN dwh.dim_warehouse w ON w.warehouse_key = s.warehouse_key JOIN dwh.dim_plant pl ON pl.plant_key = s.plant_key LEFT JOIN sx ON sx.shipment_key = s.shipment_key;

-- grain: carrier x month (by dispatch month). Shipment-level rates: never average line-level flags across multi-line shipments.
CREATE OR REPLACE TABLE mart.carrier_performance_monthly AS
SELECT date_trunc('month', dispatch_date)::DATE AS month_start, carrier_name, transport_mode, count(*) AS shipments, sum(shipped_qty) AS shipped_qty,
  avg(on_time::INT) AS on_time_rate, avg(in_full::INT) AS in_full_rate, avg(otif::INT) AS otif_rate, avg(days_late) AS avg_days_late_vs_promise,
  sum(freight_cost_usd) / NULLIF(sum(shipped_qty), 0) AS freight_cost_per_pack_usd, sum(damaged_qty) / NULLIF(sum(shipped_qty), 0)::DOUBLE AS damage_rate,
  count(*) FILTER (WHERE shock_events > 0) AS shipments_with_shock
FROM mart.shipment_cold_chain GROUP BY ALL;

-- grain: storage zone x day
CREATE OR REPLACE TABLE mart.zone_environment_daily AS
SELECT h.full_date, z.storage_zone_id, w.warehouse_id, z.zone_type, sum(h.readings) AS readings, sum(h.avg_temp_c * h.readings) / sum(h.readings) AS avg_temp_c,
  min(h.min_temp_c) AS min_temp_c, max(h.max_temp_c) AS max_temp_c, max(h.max_humidity_pct) AS max_humidity_pct, sum(h.confirmed_breach_readings) AS breach_readings,
  1 - sum(h.temp_breach_readings) / sum(h.readings)::DOUBLE AS pct_readings_in_temp_range, sum(h.est_breach_minutes) AS est_breach_minutes
FROM mart.agg_iot_hourly h JOIN dwh.dim_storage_zone z ON z.zone_key = h.zone_key JOIN dwh.dim_warehouse w ON w.warehouse_key = h.warehouse_key
WHERE h.asset_type = 'WarehouseZone' GROUP BY ALL;
