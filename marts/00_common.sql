-- Shared helpers. Derived mart tables are rebuilt from the append-only facts on every refresh (cheap at this scale, always consistent).
CREATE OR REPLACE VIEW mart.v_medicine AS      -- fact medicine_key (SCD2 version) -> medicine_id + CURRENT labels
SELECT v.medicine_key, c.medicine_id, c.generic_name, c.brand_name, c.disease_category, c.therapeutic_class, c.dosage_form, c.prescription_class,
       c.cold_chain_flag, c.controlled_flag, c.safety_stock_days, c.lead_time_days, c.min_remaining_shelf_life_days, c.unit_cost_usd, c.wholesale_price_usd, c.thermal_profile
FROM dwh.dim_medicine v JOIN dwh.dim_medicine c ON c.medicine_id = v.medicine_id AND c.is_current;
CREATE OR REPLACE VIEW mart.v_hospital AS
SELECT v.hospital_key, c.hospital_id, c.hospital_name, c.hospital_type, c.state, c.city, c.serving_warehouse_id, c.licensed_beds
FROM dwh.dim_hospital v JOIN dwh.dim_hospital c ON c.hospital_id = v.hospital_id AND c.is_current;

CREATE OR REPLACE TABLE mart.params AS SELECT
  (SELECT max(snapshot_date) FROM dwh.fact_inventory_snapshot) AS as_of_inventory,
  (SELECT max(d.full_date) FROM dwh.fact_pharmacy_sales f JOIN dwh.dim_date d ON d.date_key = f.sales_date_key) AS as_of_sales,
  (SELECT max(d.full_date) FROM dwh.fact_hospital_demand f JOIN dwh.dim_date d ON d.date_key = f.month_date_key) AS as_of_hospital_month,
  (SELECT max(event_ts) FROM dwh.fact_iot_reading) AS as_of_iot;
