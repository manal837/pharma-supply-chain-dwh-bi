# Architecture, grains, lineage

## Milestone 1 implementation scope

This document describes the architecture of the full pharmaceutical supply-chain DWH project.

The Milestone 1 submission includes:
- Synthetic pharmaceutical data generation and ingestion.
- Batch ingestion and simulated IoT streaming.
- Data quality validation, quarantine, and staging.
- PostgreSQL ODS and DuckDB dimensional warehouse construction.
- Sales and hospital demand data mart.
- Milestone 1 analytics SQL queries and validation tests.
- Airflow orchestration through DAGs pharma_01_generate_data to pharma_05_mart_sales_demand.

Inventory, cold-chain, enterprise drill-across, additional monitoring DAGs, and BI dashboard implementation are outside the Milestone 1 submission scope. Their descriptions in this document represent the wider project architecture, not additional Milestone 1 deliverables.


## Layers (what each is responsible for)
```mermaid
flowchart LR
  A[Source files<br/>CSV / XLSX / API / IoT stream] --> B[Landing zone<br/>immutable files + sha256]
  B --> C[(PostgreSQL ODS)]
  subgraph C[PostgreSQL ODS]
    C1[raw.* verbatim TEXT + audit metadata] --> C2[stg.* typed VALID rows]
    C1 --> C3[quarantine.rejected_records]
    C4[meta.* batch_log, dq_results, stream_log, query_log, refresh_log, kpi_history]
  end
  C2 -->|watermark COPY| D[(DuckDB warehouse)]
  subgraph D[DuckDB]
    D1[dwh.dim_* conformed + SCD2 + junk] --> D2[dwh.fact_* fixed grains]
    D2 --> D3[mart.* Phase 1-3 marts]
    D3 --> D4[mart.enterprise_* drill-across]
  end
  D --> E[serving copy atomic swap] --> F[BI: Superset / Grafana]
  C4 --> G[Observability dashboard]
  H[Airflow DAGs] -.orchestrates.-> B & C & D & E
```
| Layer | Responsibility | Never does |
|---|---|---|
| Landing | Hold files exactly as received; dedupe by sha256 | Modify files |
| raw | Every source row verbatim (all TEXT) + file, batch, row number, ingest time, md5 record hash | Clean or type data |
| stg | Typed, validated rows; analytic columns only (decision K/X/Q in the data dictionary) | Hold rejected rows |
| quarantine | Rejected rows + all rule names + raw JSON; statuses OPEN/RESOLVED with audit note | Delete anything |
| dwh | Conformed dimensions (SCD2 for medicine, hospital), facts at the true source grain, junk dims | Join facts to facts |
| mart | Pre-aggregated, rebuilt from append-only facts each refresh | Hold the only copy of any data |
| serving | Read-only copy for BI (DuckDB has one writer) swapped atomically | Accept writes |

## Fact grains (declared before columns)
| Fact | Grain | Type | Rows |
|---|---|---|---|
| fact_pharmacy_sales | one sales line (SalesTransactionID) | transaction | 518,976 |
| fact_pharmacy_delivery | one PharmacyDeliveryID | transaction | 3,929 (de-duplicated from the sales feed: **delivery attributes repeat on every sales line in the source, 132x**) |
| fact_hospital_demand | hospital x medicine x month | periodic snapshot (stock semi-additive) | 28,728 |
| fact_manufacturing | one production batch / order | accumulating snapshot (order→start→complete→QC→release) | 596 |
| fact_manufacturer_delivery | shipment line | transaction with 3 dates | 1,061 |
| fact_inventory_snapshot | lot x day | periodic snapshot (closing = semi-additive) | 121,469 |
| fact_iot_reading | one device reading | transaction | 310,553 |
| mart.agg_inventory_position *(derived)* | date x medicine x warehouse, zero-filled | periodic snapshot | 279,358 |
| mart.fact_excursion *(derived)* | consecutive confirmed-breach readings of one device | event | |
| mart.batch_excursion_exposure *(derived)* | excursion x lot/batch | bridge (ESTIMATE) | |

## Conformed dimensions used across marts
| Dimension | Sales | Hospital | Mfg | Delivery | Inventory | IoT |
|---|---|---|---|---|---|---|
| dim_date (role-playing) | sale | demand month | 7 dates | 3 dates | snapshot | event |
| dim_medicine (SCD2) | x | x | x | x | x | via shipment/zone thresholds |
| dim_batch / dim_lot | x | | batch | | x | via bridge |
| dim_warehouse / dim_storage_zone | via lot | via state→warehouse seed | | x | x | x |
| dim_hospital (SCD2) | via pharmacy | x | | | | |
| dim_shipment / dim_carrier / dim_plant | | | plant | x | via lot | x |
Junk dimensions: sales_profile, inventory_flags, delivery_outcome, reading_status, mfg_context, demand_status.
Not built (no evidence in the data): Dim_Vehicle, Dim_Customer, Dim_Supplier, separate Dim_TherapeuticClass (hierarchy inside dim_medicine).

## Lineage (source → target)
| Source | Lands in | Feeds |
|---|---|---|
| 01 master | raw/stg.master | dim_medicine (SCD2) |
| 02 manufacturing | raw/stg.manufacturing | dim_batch, fact_manufacturing, dim_mfg_context |
| 03 delivery | raw/stg.delivery | dim_plant, dim_warehouse, dim_carrier, dim_shipment, fact_manufacturer_delivery, dim_delivery_outcome |
| 04 warehouse | raw/stg.warehouse | dim_lot, dim_storage_zone, fact_inventory_snapshot, dim_inventory_flags |
| 05 sales | raw/stg.sales | dim_pharmacy (+GLN from reference), dim_channel (derived), fact_pharmacy_sales, **fact_pharmacy_delivery**, dim_sales_profile |
| 06 hospital | raw/stg.hospital | dim_hospital (SCD2), fact_hospital_demand, dim_demand_status |
| 07 IoT | raw/stg.iot | dim_device, fact_iot_reading, dim_reading_status, dim_storage_zone coordinates |
| Pharma_Supply_Chain_Source_Data.xlsx | (reference only) | data/reference/pharmacy_gln.csv |

## Cross-mart (drill-across) rule
Each fact is aggregated to the shared grain in its own CTE, then joined on conformed keys. `tests/test_warehouse.py` proves the enterprise table totals equal the fact totals (no multiplication).
