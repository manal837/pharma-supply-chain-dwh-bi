CREATE SCHEMA IF NOT EXISTS dwh; CREATE SCHEMA IF NOT EXISTS etl; CREATE SCHEMA IF NOT EXISTS mart; CREATE SCHEMA IF NOT EXISTS ref;
CREATE TABLE IF NOT EXISTS etl.watermark(domain VARCHAR PRIMARY KEY, last_batch_id INTEGER);

-- ============ reference seeds (ASSUMPTIONS, documented) ============
CREATE OR REPLACE TABLE ref.state_warehouse AS SELECT * FROM (VALUES
 ('PA','WH001'),('NY','WH001'),('IL','WH002'),('MI','WH002'),('TX','WH003'),('CA','WH004'),('NV','WH004'),
 ('GA','WH005'),('FL','WH005'),('MA','WH006')) t(state, serving_warehouse_id);

-- ============ dimensions ============
CREATE SEQUENCE IF NOT EXISTS dwh.seq_medicine; CREATE SEQUENCE IF NOT EXISTS dwh.seq_hospital;
CREATE SEQUENCE IF NOT EXISTS dwh.seq_plant; CREATE SEQUENCE IF NOT EXISTS dwh.seq_warehouse;
CREATE SEQUENCE IF NOT EXISTS dwh.seq_zone; CREATE SEQUENCE IF NOT EXISTS dwh.seq_carrier;
CREATE SEQUENCE IF NOT EXISTS dwh.seq_pharmacy; CREATE SEQUENCE IF NOT EXISTS dwh.seq_batch;
CREATE SEQUENCE IF NOT EXISTS dwh.seq_lot; CREATE SEQUENCE IF NOT EXISTS dwh.seq_shipment;
CREATE SEQUENCE IF NOT EXISTS dwh.seq_device; CREATE SEQUENCE IF NOT EXISTS dwh.seq_junk;

CREATE TABLE IF NOT EXISTS dwh.dim_medicine(
  medicine_key INTEGER PRIMARY KEY, medicine_id VARCHAR NOT NULL, internal_sku VARCHAR, gtin14 VARCHAR,
  generic_name VARCHAR, brand_name VARCHAR, disease_category VARCHAR, icd10_category VARCHAR, atc_code VARCHAR,
  therapeutic_class VARCHAR, dosage_form VARCHAR, strength VARCHAR, route VARCHAR, pack_size INTEGER, base_uom VARCHAR,
  prescription_class VARCHAR, controlled_flag VARCHAR, cold_chain_flag VARCHAR, thermal_profile VARCHAR,
  temp_min_c INTEGER, temp_max_c INTEGER, humidity_max_pct INTEGER, shelf_life_months INTEGER,
  min_remaining_shelf_life_days INTEGER, primary_supplier_id VARCHAR, primary_plant_id VARCHAR, lead_time_days INTEGER,
  standard_batch_size INTEGER, safety_stock_days INTEGER, unit_cost_usd DOUBLE, wholesale_price_usd DOUBLE,
  retail_price_usd DOUBLE, product_status VARCHAR, effective_from_source DATE,
  valid_from DATE NOT NULL, valid_to DATE, is_current BOOLEAN NOT NULL, row_hash VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_hospital(
  hospital_key INTEGER PRIMARY KEY, hospital_id VARCHAR NOT NULL, hospital_name VARCHAR, gln VARCHAR, hospital_type VARCHAR,
  pharmacy_id VARCHAR, city VARCHAR, state VARCHAR, serving_warehouse_id VARCHAR, licensed_beds INTEGER, icu_beds INTEGER,
  avg_occupancy_pct INTEGER, trauma_level VARCHAR, catchment_population BIGINT,
  valid_from DATE NOT NULL, valid_to DATE, is_current BOOLEAN NOT NULL, row_hash VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_plant(plant_key INTEGER PRIMARY KEY, plant_id VARCHAR UNIQUE, plant_name VARCHAR, gln VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_warehouse(warehouse_key INTEGER PRIMARY KEY, warehouse_id VARCHAR UNIQUE, warehouse_name VARCHAR,
  gln VARCHAR, city VARCHAR, state VARCHAR, total_capacity_packs BIGINT);
CREATE TABLE IF NOT EXISTS dwh.dim_storage_zone(zone_key INTEGER PRIMARY KEY, storage_zone_id VARCHAR UNIQUE, warehouse_key INTEGER,
  zone_type VARCHAR, temp_min_c INTEGER, temp_max_c INTEGER, humidity_max_pct INTEGER, latitude DOUBLE, longitude DOUBLE,
  in_wms BOOLEAN, in_iot BOOLEAN);
CREATE TABLE IF NOT EXISTS dwh.dim_carrier(carrier_key INTEGER PRIMARY KEY, carrier_id VARCHAR UNIQUE, carrier_name VARCHAR, transport_mode VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_pharmacy(pharmacy_key INTEGER PRIMARY KEY, pharmacy_id VARCHAR UNIQUE, pharmacy_name VARCHAR, gln VARCHAR,
  pharmacy_type VARCHAR, city VARCHAR, state VARCHAR, hospital_id VARCHAR, hospital_key INTEGER);
CREATE TABLE IF NOT EXISTS dwh.dim_channel(channel_key INTEGER PRIMARY KEY, channel_name VARCHAR UNIQUE, channel_group VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_batch(batch_key INTEGER PRIMARY KEY, production_batch_id VARCHAR UNIQUE, manufacturing_order_id VARCHAR,
  medicine_key INTEGER, plant_key INTEGER, release_date DATE, expiry_date DATE, batch_status VARCHAR, quality_status VARCHAR, cost_per_pack_usd DOUBLE);
CREATE TABLE IF NOT EXISTS dwh.dim_lot(lot_key INTEGER PRIMARY KEY, warehouse_lot_id VARCHAR UNIQUE, batch_key INTEGER, medicine_key INTEGER,
  warehouse_key INTEGER, zone_key INTEGER, inbound_shipment_id VARCHAR, inbound_line_no INTEGER, expiry_date DATE, first_snapshot_date DATE);
CREATE TABLE IF NOT EXISTS dwh.dim_shipment(shipment_key INTEGER PRIMARY KEY, shipment_id VARCHAR UNIQUE, sscc18 VARCHAR, carrier_key INTEGER,
  plant_key INTEGER, warehouse_key INTEGER, transport_mode VARCHAR, cold_chain_required VARCHAR, monitoring_required VARCHAR,
  excursion_flag_reported VARCHAR, distance_miles INTEGER, transit_hours INTEGER, seal_number VARCHAR, dispatch_date DATE,
  promised_date DATE, actual_date DATE, thr_temp_min_c INTEGER, thr_temp_max_c INTEGER, thr_humidity_max_pct INTEGER, line_count INTEGER);
CREATE TABLE IF NOT EXISTS dwh.dim_device(device_key INTEGER PRIMARY KEY, device_id VARCHAR UNIQUE, device_type VARCHAR, asset_type VARCHAR);
-- junk dimensions
CREATE TABLE IF NOT EXISTS dwh.dim_sales_profile(profile_key INTEGER PRIMARY KEY, profile_hash VARCHAR UNIQUE, customer_segment VARCHAR, payer_type VARCHAR,
  payment_method VARCHAR, promotion_code VARCHAR, prescription_required VARCHAR, ecommerce_delivery_status VARCHAR, return_flag VARCHAR, sale_status VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_inventory_flags(flags_key INTEGER PRIMARY KEY, flags_hash VARCHAR UNIQUE, inventory_status VARCHAR,
  stockout_flag_reported VARCHAR, near_expiry_flag_reported VARCHAR, fefo_flag_reported VARCHAR, cycle_count_performed VARCHAR, activity_status VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_delivery_outcome(outcome_key INTEGER PRIMARY KEY, outcome_hash VARCHAR UNIQUE, on_time_flag VARCHAR, in_full_flag VARCHAR,
  otif_flag VARCHAR, exception_reason VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_reading_status(status_key INTEGER PRIMARY KEY, status_hash VARCHAR UNIQUE, alert_severity VARCHAR, reading_quality VARCHAR,
  late_arrival_flag VARCHAR, door_open_flag VARCHAR, temp_breach_reported VARCHAR, humidity_breach_reported VARCHAR, threshold_breach_reported VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_mfg_context(context_key INTEGER PRIMARY KEY, context_hash VARCHAR UNIQUE, demand_signal_source VARCHAR,
  planning_run_type VARCHAR, manufacturing_priority VARCHAR);
CREATE TABLE IF NOT EXISTS dwh.dim_demand_status(status_key INTEGER PRIMARY KEY, status_hash VARCHAR UNIQUE, request_status VARCHAR, formulary_status VARCHAR);

-- ============ facts ============
CREATE TABLE IF NOT EXISTS dwh.fact_pharmacy_sales(
  sales_transaction_id VARCHAR PRIMARY KEY, sales_date_key INTEGER, sales_ts TIMESTAMP, medicine_key INTEGER, pharmacy_key INTEGER, channel_key INTEGER,
  batch_key INTEGER, lot_key INTEGER, sales_profile_key INTEGER, pharmacy_order_id VARCHAR, pharmacy_delivery_id VARCHAR,
  qty_sold_packs INTEGER, unit_retail_price_usd DOUBLE, gross_sales_usd DOUBLE, discount_usd DOUBLE, net_sales_usd DOUBLE, sales_tax_usd DOUBLE,
  cogs_usd DOUBLE, gross_margin_usd DOUBLE, returned_qty_packs INTEGER, days_to_expiry_at_sale INTEGER, net_sales_realized_usd DOUBLE, etl_batch_id INTEGER);
CREATE TABLE IF NOT EXISTS dwh.fact_pharmacy_delivery(
  pharmacy_delivery_id VARCHAR PRIMARY KEY, date_key INTEGER, pharmacy_key INTEGER, lot_key INTEGER, batch_key INTEGER, medicine_key INTEGER,
  warehouse_key INTEGER, pharmacy_order_id VARCHAR, delivery_qty_packs INTEGER, otif_flag TINYINT, etl_batch_id INTEGER);
CREATE TABLE IF NOT EXISTS dwh.fact_hospital_demand(
  hospital_demand_record_id VARCHAR PRIMARY KEY, month_date_key INTEGER, hospital_key INTEGER, medicine_key INTEGER, demand_status_key INTEGER,
  forecast_demand_packs INTEGER, requested_qty_packs INTEGER, approved_qty_packs INTEGER, received_qty_packs INTEGER, emergency_qty_packs INTEGER,
  opening_stock_packs INTEGER, dispensed_qty_packs INTEGER, consumed_qty_packs INTEGER, wastage_qty_packs INTEGER, closing_stock_packs INTEGER,
  unfulfilled_demand_packs INTEGER, stockout_days INTEGER, avg_lead_time_days INTEGER, service_level_pct_reported DOUBLE,
  est_disease_cases INTEGER, disease_admissions INTEGER, outpatient_encounters INTEGER, demand_trend_index DOUBLE, etl_batch_id INTEGER);
CREATE TABLE IF NOT EXISTS dwh.fact_manufacturing(
  manufacturing_order_id VARCHAR PRIMARY KEY, batch_key INTEGER, medicine_key INTEGER, plant_key INTEGER, context_key INTEGER,
  order_date_key INTEGER, planned_start_date_key INTEGER, planned_completion_date_key INTEGER, actual_start_date_key INTEGER,
  actual_completion_date_key INTEGER, qc_sample_date_key INTEGER, release_date_key INTEGER, expiry_date_key INTEGER,
  planned_qty_packs INTEGER, actual_qty_packs INTEGER, rejected_qty_packs INTEGER, released_qty_packs INTEGER, yield_pct DOUBLE,
  setup_hours DOUBLE, run_hours DOUBLE, downtime_hours DOUBLE, delay_days INTEGER, delay_reason VARCHAR, labor_cost_usd DOUBLE,
  material_cost_usd DOUBLE, overhead_cost_usd DOUBLE, total_cost_usd DOUBLE, deviation_flag VARCHAR, deviation_category VARCHAR,
  order_to_release_days INTEGER, completion_variance_days INTEGER, etl_batch_id INTEGER);
CREATE TABLE IF NOT EXISTS dwh.fact_manufacturer_delivery(
  delivery_line_id VARCHAR PRIMARY KEY, shipment_key INTEGER, batch_key INTEGER, medicine_key INTEGER, plant_key INTEGER, warehouse_key INTEGER,
  carrier_key INTEGER, outcome_key INTEGER, dispatch_date_key INTEGER, promised_date_key INTEGER, actual_date_key INTEGER, line_no INTEGER,
  shipped_qty_packs INTEGER, received_qty_packs INTEGER, damaged_qty_packs INTEGER, short_qty_packs INTEGER, freight_cost_usd DOUBLE,
  freight_cost_per_pack_usd DOUBLE, days_late INTEGER, etl_batch_id INTEGER);
CREATE TABLE IF NOT EXISTS dwh.fact_inventory_snapshot(
  inventory_snapshot_id VARCHAR PRIMARY KEY, snapshot_date_key INTEGER, snapshot_date DATE, lot_key INTEGER, batch_key INTEGER, medicine_key INTEGER,
  warehouse_key INTEGER, zone_key INTEGER, flags_key INTEGER,
  opening_qty_packs INTEGER, received_qty_packs INTEGER, putaway_qty_packs INTEGER, quarantine_qty_packs INTEGER, available_qty_packs INTEGER,
  reserved_qty_packs INTEGER, picked_qty_packs INTEGER, shipped_qty_packs INTEGER, transfer_in_qty_packs INTEGER, transfer_out_qty_packs INTEGER,
  damaged_qty_packs INTEGER, expired_qty_packs INTEGER, adjustment_qty_packs INTEGER, closing_qty_packs INTEGER, cycle_count_variance_packs INTEGER,
  dock_to_stock_hours DOUBLE, picking_accuracy_pct DOUBLE, bin_capacity_packs INTEGER, days_to_expiry INTEGER,
  closing_value_cost_usd DOUBLE, closing_value_wholesale_usd DOUBLE, etl_batch_id INTEGER);
CREATE TABLE IF NOT EXISTS dwh.fact_iot_reading(
  sensor_reading_id VARCHAR PRIMARY KEY, event_ts TIMESTAMP, event_date_key INTEGER, event_hour TINYINT, device_key INTEGER, zone_key INTEGER,
  shipment_key INTEGER, warehouse_key INTEGER, status_key INTEGER, temperature_c DOUBLE, humidity_pct DOUBLE, latitude DOUBLE, longitude DOUBLE,
  shock_g DOUBLE, battery_pct DOUBLE, latency_s INTEGER, ingestion_ts TIMESTAMP,
  thr_temp_min_c INTEGER, thr_temp_max_c INTEGER, thr_humidity_max_pct INTEGER,
  temp_breach_calc BOOLEAN, humidity_breach_calc BOOLEAN, shock_breach_calc BOOLEAN, breach_calc BOOLEAN, confirmed_breach BOOLEAN,
  temp_deviation_c DOUBLE, etl_batch_id INTEGER);
