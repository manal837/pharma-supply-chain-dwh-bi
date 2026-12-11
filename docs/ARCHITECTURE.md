# PharmaLens - Inventory, Expiry and Replenishment Intelligence

## Milestone 3 scope

This milestone extends the existing pharmaceutical data warehouse to support inventory management, stockout prevention, expiry monitoring and replenishment planning.

The implementation includes:
- Daily-grain warehouse inventory snapshots.
- Medicine and warehouse-level stock health classification.
- Inventory valuation and stockout risk calculations.
- Recommended replenishment quantities and costs.
- Near-expiry financial exposure.
- Warehouse capacity utilisation.
- Monthly FEFO compliance proxy.
- Power BI inventory dashboard.
- March and April 2026 incremental refresh demonstrations.

The sales and demand infrastructure from previous milestones is retained as a shared pipeline dependency. Cold-chain excursion analytics and enterprise drill-across are outside this submission's analytical scope.

## Architecture

```mermaid
flowchart TD
    A[Pharmaceutical source CSV files] --> B[Landing zone]
    B --> C[PostgreSQL raw layer]
    C --> D[Validated staging layer]
    C --> E[Quarantine and audit records]
    D --> F[DuckDB dimensional warehouse]
    F --> G[Inventory data mart]
    G --> H[Inventory BI serving tables]
    H --> I[Read-only DuckDB serving database]
    I --> J[Power BI inventory dashboard]
    K[Apache Airflow] -. Orchestrates .-> B
    K -. Orchestrates .-> F
    K -. Orchestrates .-> G
    K -. Orchestrates .-> H
```

## Data layers

| Layer | Responsibility |
|---|---|
| Landing | Preserve incoming source files and file-level metadata |
| Raw | Store original records with ingestion metadata |
| Staging | Type, clean and validate source records |
| Quarantine | Retain rejected records and validation reasons |
| Warehouse | Store conformed dimensions and facts |
| Inventory mart | Calculate inventory, expiry and replenishment measures |
| Serving | Publish a separate read-only database for BI consumption |
| Power BI | Present managerial KPIs and interactive analytical visuals |

## Inventory source lineage

| Source | Warehouse destination |
|---|---|
| Medicine master | dim_medicine |
| Manufacturing data | fact_manufacturing, dim_batch |
| Manufacturer delivery data | fact_manufacturer_delivery, dim_shipment |
| Warehouse data | fact_inventory_snapshot, dim_lot, dim_warehouse, dim_inventory_flags |

## Fact grains

| Fact | Grain | Fact type |
|---|---|---|
| fact_manufacturing | Production batch or order | Accumulating snapshot |
| fact_manufacturer_delivery | Shipment line | Transaction |
| fact_inventory_snapshot | Warehouse lot per snapshot date | Periodic snapshot |

Inventory balances are semi-additive. They can be aggregated across medicines, lots and warehouses on the same date but must not be summed across historical snapshot dates.

## Inventory mart

Implemented in marts/20_inventory.sql.

| Table | Grain | Purpose |
|---|---|---|
| agg_inventory_position | Date, medicine, warehouse | Historical stock positions and outbound demand |
| inventory_current | Latest warehouse lot | Current inventory and expiry exposure |
| stock_health | Latest medicine and warehouse | Stock status and replenishment |
| warehouse_utilization_daily | Date and warehouse | Storage capacity utilisation |
| fefo_check_monthly | Month and warehouse | FEFO proxy performance |
| supply_flow_monthly | Month and medicine | Production, delivery and warehouse movement |
| plant_performance_monthly | Month and plant | Manufacturing performance |

## BI serving layer

Implemented in marts/21_inventory_serving.sql.

| Serving table | Purpose |
|---|---|
| iri_stock_health | Stock health, risk and replenishment |
| iri_expiry | Lot-level expiry and shelf-life exposure |
| iri_fefo | Monthly warehouse FEFO performance |
| iri_inventory_history | Historical inventory positions |
| iri_warehouse_capacity | Warehouse capacity and utilisation |
| iri_supply_flow | Monthly supply movement |

The serving database is published through bi/refresh_serving.py and consumed by Power BI through a read-only DuckDB ODBC connection.

## Airflow execution

The March and April refreshes were executed sequentially:

1. pharma_01_generate_data
2. pharma_02_batch_ingest
3. pharma_04_build_warehouse
4. pharma_05_mart_sales_demand
5. pharma_06_mart_inventory

The inventory DAG builds the inventory mart, validates its outputs and publishes the BI serving database.

Sequential execution prevents concurrent DuckDB writers.

Daily snapshot grain is implemented. Automatic daily scheduling and physical snapshot-date partitioning remain future engineering improvements.
