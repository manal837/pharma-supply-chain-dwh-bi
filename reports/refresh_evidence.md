# Inventory incremental refresh evidence

## Milestone 3 refresh demonstration

The inventory milestone uses February 2026 as its starting baseline.

Two additional generated monthly refresh cycles were executed through the existing Airflow pipeline:

- Cycle 3: March 2026
- Cycle 4: April 2026

The original warehouse history was retained and new monthly data was ingested. Inventory calculations and BI serving tables were rebuilt from the accumulated warehouse facts.

## Execution sequence

| Stage | March | April |
|---|---|---|
| Generate monthly data | SUCCESS | SUCCESS |
| Batch ingestion | SUCCESS | SUCCESS |
| Build dimensional warehouse | SUCCESS | SUCCESS |
| Build shared sales and demand mart | SUCCESS | SUCCESS |
| Build inventory mart and publish serving database | SUCCESS | SUCCESS |

The successful refreshes used sequential DAG execution to avoid concurrent DuckDB writers.

## Inventory KPI comparison

| Metric | February 28 | March 31 | April 30 |
|---|---:|---:|---:|
| Snapshot days | 1,133 | 1,164 | 1,194 |
| Inventory fact records | 121,469 | 126,819 | 132,225 |
| Inventory value USD | 2,471,025.08 | 2,360,712.81 | 2,631,767.37 |
| Active positions | 201 | 195 | 195 |
| Risk positions | 87 | 89 | 79 |
| Stockout risk rate | 43.28% | 45.64% | 40.51% |
| Stockout positions | 60 | 49 | 47 |
| Overstock value USD | 1,417,796.95 | 1,237,092.13 | 1,137,743.33 |
| Recommended replenishment packs | 258,938 | 311,796 | 307,207 |
| Replenishment cost USD | 497,553.66 | 574,015.55 | 554,140.93 |
| Expiry exposure 30 days USD | 204.99 | 2,233.95 | 0.00 |
| Expiry exposure 60 days USD | 4,355.11 | 2,233.95 | 9,646.35 |
| Expiry exposure 90 days USD | 7,189.41 | 17,592.92 | 13,058.45 |
| Packs expiring within 90 days | 1,414 | 1,533 | 3,045 |
| Shelf-life violations | 9 | 7 | 6 |
| Cumulative FEFO eligible lot-days | 29,783 | 31,215 | 32,868 |
| Cumulative FEFO compliant lot-days | 14,567 | 15,290 | 16,040 |
| Cumulative FEFO proxy | 48.91% | 48.98% | 48.80% |

## Monthly FEFO performance

| Metric | March | April |
|---|---:|---:|
| Eligible lot-days | 1,432 | 1,653 |
| Compliant lot-days | 723 | 750 |
| Monthly FEFO proxy | 50.49% | 45.37% |

Monthly FEFO performance decreased by approximately 5.12 percentage points in April.

## Managerial interpretation

- Inventory history increased by 61 days and 10,756 fact records across both refreshes.
- Inventory value increased by 11.48% between March and April.
- Stockout risk decreased from 45.64% to 40.51%.
- Overstock inventory value decreased by approximately 8.03%.
- Recommended replenishment requirements remained substantial.
- Financial exposure within 90 days of expiry decreased by approximately 25.77%.
- Monthly FEFO performance deteriorated despite improvements in stock availability.

These results demonstrate that inventory KPIs respond to newly ingested data rather than remaining fixed to the original baseline.

## Original evidence files

The detailed numerical outputs are retained in:

- documentation/inventory_evidence/00_baseline.txt
- documentation/inventory_evidence/01_march_refresh.txt
- documentation/inventory_evidence/02_april_refresh.txt

Evidence collection script:

analytics/inventory_refresh_evidence.py

This document is a summary of the recorded refresh results, not an automatically generated execution log.

## Remaining engineering work

The demonstrated refresh cycles completed successfully. Automatic daily scheduling and physical snapshot-date partitioning remain future improvements.
