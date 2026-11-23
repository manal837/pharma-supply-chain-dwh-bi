# Refresh evidence (generated from the audit tables - not hand-written)

Two refresh cycles were run through `python -m transformations.refresh --cycle N` after a clean baseline load. Raw files were appended; nothing was emptied or overwritten.

## 1. Same dashboard KPIs after each refresh
| kpi                                    |   Baseline (source data) |   Refresh 1 (Jan 2026) |   Refresh 2 (Feb 2026) |
|:---------------------------------------|-------------------------:|-----------------------:|-----------------------:|
| dim_hospital_versions                  |                  12.0000 |                12.0000 |                13.0000 |
| dim_medicine_versions                  |                  63.0000 |                63.0000 |                65.0000 |
| excursions_last_30d                    |                  29.0000 |                27.0000 |                44.0000 |
| expiring_90d_value_cost_usd            |              11,267.4676 |             6,575.8082 |             7,189.4060 |
| fact_rows_inventory                    |             112,184.0000 |           116,808.0000 |           121,469.0000 |
| fact_rows_iot                          |             293,425.0000 |           302,269.0000 |           310,553.0000 |
| fact_rows_sales                        |             500,000.0000 |           509,456.0000 |           518,976.0000 |
| hospital_unfulfilled_rate_latest_month |                   0.0002 |                 0.0032 |                 0.0034 |
| inventory_value_cost_usd               |           1,408,726.2401 |         2,126,421.5502 |         2,471,025.0842 |
| latest_sales_date_yyyymmdd             |          20,251,231.0000 |        20,260,131.0000 |        20,260,228.0000 |
| net_sales_realized_latest_month_usd    |             166,424.1933 |           104,736.7900 |           104,350.3350 |
| net_sales_realized_total_usd           |           5,658,028.3733 |         5,762,765.1633 |         5,867,115.4983 |
| shipment_otif_last_90d                 |                   0.8941 |                 0.8889 |                 0.9138 |
| stockout_medicine_warehouse_pairs      |                  51.0000 |                57.0000 |                60.0000 |
| stockout_share_of_active_pairs         |                   0.3054 |                 0.2923 |                 0.2985 |
| transit_temperature_excursions         |                   0.0000 |                 0.0000 |                 1.0000 |

## 2. Volumes generated per cycle (synthetic, seeded)

| cycle | period | manufacturing | delivery | warehouse | hospital | sales | iot | master |
|---|---|---|---|---|---|---|---|---|
| 1 | 2026-01-01 to 2026-01-31 | 16 | 29 | 4,624 | 756 | 9,456 | 8,844 | 0 |
| 2 | 2026-02-01 to 2026-02-28 | 19 | 33 | 4,661 | 756 | 9,520 | 8,284 | 2 |

Injected scenarios (all flagged synthetic): price_change; injected_transit_temperature_excursion; hospital_expansion

## 3. Ingestion audit (meta.batch_log)
| domain        | trigger   |   loads |   rows_read |   valid |   rejected |   duplicate |   avg_seconds |
|:--------------|:----------|--------:|------------:|--------:|-----------:|------------:|--------------:|
| delivery      | baseline  |       1 |         999 |     999 |          0 |           0 |          0.16 |
| delivery      | watcher   |       2 |          62 |      62 |          0 |           0 |          0.06 |
| hospital      | baseline  |       1 |       27216 |   27216 |          0 |           0 |          3.08 |
| hospital      | watcher   |       2 |        1512 |    1512 |          0 |           0 |          0.29 |
| iot           | baseline  |       1 |      293425 |  293425 |          0 |           0 |         29.14 |
| iot           | stream    |      48 |       17128 |   17128 |          0 |           0 |          0.29 |
| manufacturing | baseline  |       1 |         561 |     561 |          0 |           0 |          0.11 |
| manufacturing | watcher   |       2 |          35 |      35 |          0 |           0 |          0.05 |
| master        | baseline  |       1 |          63 |      63 |          0 |           0 |          0.1  |
| master        | watcher   |       1 |           2 |       2 |          0 |           0 |          0.04 |
| sales         | baseline  |       1 |      500000 |  500000 |          0 |           0 |         65.01 |
| sales         | watcher   |       2 |       18976 |   18976 |          0 |           0 |          1.61 |
| warehouse     | baseline  |       1 |      112184 |  112184 |          0 |           0 |         11.59 |
| warehouse     | watcher   |       2 |        9285 |    9285 |          0 |           0 |          0.69 |

## 4. Simulated IoT streaming (meta.stream_log)
|   run_id |   micro_batches |   events_in |   events_loaded |   events_rejected |   events_per_s |   avg_batch_latency_s |   max_batch_latency_s |
|---------:|----------------:|------------:|----------------:|------------------:|---------------:|----------------------:|----------------------:|
|        1 |              24 |        8844 |            8844 |                 0 |           1124 |                 0.324 |                 0.482 |
|        2 |              24 |        8284 |            8284 |                 0 |           1200 |                 0.284 |                 0.38  |

## 5. Orchestrated stages (meta.refresh_log)
|   cycle_no | stage                                | status   |   seconds |
|-----------:|:-------------------------------------|:---------|----------:|
|          0 | ingest_master                        | SUCCESS  |       0.1 |
|          0 | ingest_manufacturing                 | SUCCESS  |       0.1 |
|          0 | ingest_delivery                      | SUCCESS  |       0.2 |
|          0 | ingest_warehouse                     | SUCCESS  |      11.6 |
|          0 | ingest_hospital                      | SUCCESS  |       3.1 |
|          0 | ingest_sales                         | SUCCESS  |      65.1 |
|          0 | ingest_iot                           | SUCCESS  |      29.2 |
|          0 | build_warehouse (dims, facts, marts) | SUCCESS  |      11.3 |
|          0 | publish_serving_copy                 | SUCCESS  |       1.6 |
|          0 | validate_dashboard_queries           | SUCCESS  |       0.1 |
|          0 | collect_metrics                      | SUCCESS  |       0.8 |
|          0 | kpi_snapshot                         | SUCCESS  |       0   |
|          1 | generate_data                        | SUCCESS  |      30.8 |
|          1 | batch_ingest (file watcher scan)     | SUCCESS  |       3.6 |
|          1 | stream_ingest_iot (micro-batches)    | FAILED   |       0   |
|          2 | generate_data                        | FAILED   |       5.6 |
|          1 | batch_ingest (file watcher scan)     | SUCCESS  |       1.1 |
|          1 | stream_ingest_iot (micro-batches)    | SUCCESS  |       8   |
|          1 | build_warehouse (dims, facts, marts) | SUCCESS  |       2.7 |
|          1 | publish_serving_copy                 | SUCCESS  |       2   |
|          1 | validate_dashboard_queries           | SUCCESS  |       0.1 |
|          1 | collect_metrics                      | SUCCESS  |       0.4 |
|          1 | kpi_snapshot                         | SUCCESS  |       0.1 |
|          2 | generate_data                        | FAILED   |       5.8 |
|          2 | batch_ingest (file watcher scan)     | SUCCESS  |       0   |
|          2 | stream_ingest_iot (micro-batches)    | FAILED   |       0   |
|          2 | generate_data                        | SUCCESS  |      30.2 |
|          2 | batch_ingest (file watcher scan)     | SUCCESS  |       4.2 |
|          2 | stream_ingest_iot (micro-batches)    | SUCCESS  |       7   |
|          2 | build_warehouse (dims, facts, marts) | SUCCESS  |       2.3 |
|          2 | publish_serving_copy                 | SUCCESS  |       1.5 |
|          2 | validate_dashboard_queries           | SUCCESS  |       0.1 |
|          2 | collect_metrics                      | SUCCESS  |       0.4 |
|          2 | kpi_snapshot                         | SUCCESS  |       0   |

## 6. Dashboard query validation (meta.query_log)
| dashboard    |   queries |   avg_ms |   max_ms |   errors |
|:-------------|----------:|---------:|---------:|---------:|
| d1_exec      |         3 |      4.5 |      8.9 |        0 |
| d2_sales     |         6 |      2.9 |     12.7 |        0 |
| d3_inventory |         8 |      2.6 |     12.6 |        0 |
| d4_coldchain |         9 |      2.3 |      8   |        0 |
| enterprise   |         3 |      1.7 |      2.9 |        0 |

## 7. SCD Type 2 demonstrated (synthetic price change and hospital expansion)
| medicine_id   | generic_name     |   retail_price_usd | valid_from          | valid_to            | is_current   |
|:--------------|:-----------------|-------------------:|:--------------------|:--------------------|:-------------|
| MED007        | Insulin Glargine |              50.16 | 1900-01-01 00:00:00 | 2026-02-01 00:00:00 | False        |
| MED007        | Insulin Glargine |              52.17 | 2026-02-01 00:00:00 | NaT                 | True         |
| MED017        | Clopidogrel      |               7.13 | 1900-01-01 00:00:00 | 2026-02-01 00:00:00 | False        |
| MED017        | Clopidogrel      |               7.42 | 2026-02-01 00:00:00 | NaT                 | True         |

| hospital_id   |   licensed_beds |   icu_beds | valid_from          | valid_to            | is_current   |
|:--------------|----------------:|-----------:|:--------------------|:--------------------|:-------------|
| HOSP006       |             610 |         68 | 1900-01-01 00:00:00 | 2026-02-01 00:00:00 | False        |
| HOSP006       |             640 |         72 | 2026-02-01 00:00:00 | NaT                 | True         |

## 8. Injected in-transit temperature excursion traced to batches (synthetic)
| shipment_id     | cold_chain_required   | carrier_name         |   temp_breach_readings |   max_temp_c |   deviation_c |
|:----------------|:----------------------|:---------------------|-----------------------:|-------------:|--------------:|
| MFG-SHP-0000924 | Y                     | MedExpress Air Cargo |                      8 |         12.8 |           4.8 |

| production_batch_id   | generic_name           |   excursions |   qty_exposed_packs |   exposed_value_usd |   packs_delivered_after_exposure |   packs_sold_after_exposure |
|:----------------------|:-----------------------|-------------:|--------------------:|--------------------:|---------------------------------:|----------------------------:|
| B26-PLT01-000578      | Insulin Aspart         |            1 |                9894 |              141626 |                             2219 |                           7 |
| B26-PLT02-000596      | Tiotropium             |            1 |                9662 |               80211 |                             5702 |                          43 |
| B26-PLT04-000593      | Fluticasone Propionate |            2 |                9796 |               49791 |                                0 |                           0 |