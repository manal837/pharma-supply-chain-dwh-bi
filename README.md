# PharmaLens - Milestone 3

## Inventory, Expiry & Replenishment Intelligence

### Group Members

- Manal Fatima (29018)
- Hamna Hammad (29003)

## Project Overview

In this milestone, we extended our pharmaceutical data warehouse to
focus on inventory management, expiry prevention and replenishment
planning.

We designed our inventory mart to help warehouse and procurement
managers identify stock shortages, excessive inventory, medicines
approaching expiry and weaknesses in inventory rotation.

## Business Objectives

- Identify medicines and warehouses facing stockout risk.
- Monitor overstocking and inventory allocation.
- Calculate recommended replenishment quantities and costs.
- Identify inventory approaching expiry within 30, 60 and 90 days.
- Monitor warehouse capacity utilisation.
- Evaluate First Expiry First Out (FEFO) compliance using a proxy.
- Support inventory and procurement decisions through Power BI.

## Data Sources

We used the following source datasets for our inventory analysis:

- Manufacturing data
- Manufacturer delivery data
- Warehouse inventory data
- Medicine master data

We reused the shared dimensions and ingestion infrastructure
implemented in our previous milestones.

## Data Warehouse Implementation

We used PostgreSQL for operational data storage and DuckDB for
our analytical data warehouse.

We implemented inventory transformations to calculate:

- Available inventory and inventory value
- Average daily outbound movement
- Days of inventory coverage
- Stockout risk and stock health
- Overstock inventory value
- Recommended replenishment quantities and costs
- Remaining shelf life and expiry exposure
- Warehouse capacity utilisation
- FEFO compliance proxy

## Inventory Serving Tables

| Table | Purpose |
|---|---|
| iri_stock_health | Stock availability, risk and replenishment |
| iri_expiry | Lot-level expiry and financial exposure |
| iri_fefo | Monthly warehouse FEFO compliance proxy |
| iri_inventory_history | Historical inventory positions |
| iri_warehouse_capacity | Warehouse storage utilisation |
| iri_supply_flow | Monthly supply and outbound movement |

## Incremental Refresh Cycles

We successfully completed two additional incremental refresh cycles
for March and April 2026.

We processed the new records through the ingestion and warehouse
pipeline, rebuilt the inventory mart and refreshed the Power BI
serving layer.

| Indicator | February | March | April |
|---|---:|---:|---:|
| Inventory value (USD) | 2,471,025.08 | 2,360,712.81 | 2,631,767.37 |
| Active inventory positions | 201 | 195 | 195 |
| Stockout risk positions | 87 | 89 | 79 |
| Stockout risk rate | 43.28% | 45.64% | 40.51% |
| Stockout positions | 60 | 49 | 47 |
| Overstock value (USD) | 1,417,796.95 | 1,237,092.13 | 1,137,743.33 |
| Replenishment cost (USD) | 497,553.66 | 574,015.55 | 554,140.93 |
| 90-day expiry exposure (USD) | 7,189.41 | 17,592.92 | 13,058.45 |
| Cumulative FEFO proxy | 48.91% | 48.98% | 48.80% |

The refresh evidence is available in documentation/inventory_evidence/.

## Power BI Dashboard

We created a single-page Inventory, Expiry and Replenishment
Intelligence dashboard.

The dashboard combines inventory performance indicators with
warehouse-level analysis and operational decision support.

We used conditional formatting to highlight risk levels,
inventory shortages, expiry exposure and warehouse performance.

The final Power BI file is available in the bi/ directory.

## Airflow Pipeline

We executed the following DAGs sequentially for both refresh cycles:

1. pharma_01_generate_data
2. pharma_02_batch_ingest
3. pharma_04_warehouse_build
4. pharma_05_mart_sales_demand
5. pharma_06_mart_inventory

The inventory DAG builds the inventory mart, validates its results
and publishes the serving tables for Power BI.

## Main Inventory Implementation Files

- marts/00_common.sql
- marts/20_inventory.sql
- marts/21_inventory_serving.sql
- dags/pharma_06_mart_inventory.py
- analytics/inventory_refresh_evidence.py
- documentation/inventory_evidence/

## Data Quality

We validated inventory value reconciliation, expiry exposure,
FEFO calculations, replenishment quantities and the uniqueness
of inventory records at their intended grain.

## Assumptions and Limitations

- FEFO compliance is calculated using available lot-level inventory
  and movement records rather than actual picking sequences.
- Replenishment recommendations use historical outbound movement,
  lead time and safety stock requirements.
- Inventory health indicators represent the latest available
  inventory snapshot.
- Incremental refreshes were executed through sequential DAG runs.
- Automatic daily scheduling and physical snapshot partitioning
  remain outside the completed implementation.

## Technologies

Python, PostgreSQL, DuckDB, Apache Airflow, SQL, Power BI,
DAX, TMDL, Git and Git LFS.
