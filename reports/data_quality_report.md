# Inventory data quality and validation report

## Validation approach

Inventory data passes through the existing raw, staging and quarantine architecture before dimensional warehouse construction.

The inventory implementation adds reconciliation and consistency checks across the warehouse facts, inventory mart and BI serving layer.

## Inventory validation results

The following checks passed during inventory implementation validation.

| Check | Expected result | Status |
|---|---|---|
| Inventory value reconciliation | Latest inventory fact and stock health values agree | PASS |
| Expiry value reconciliation | Current lot and inventory exposure values reconcile | PASS |
| FEFO denominator validation | Eligible lot-days reconcile with compliant and violation lot-days | PASS |
| Replenishment quantity validation | Recommended quantities are non-negative | PASS |
| Stock health grain uniqueness | One record per medicine and warehouse | PASS |
| Historical inventory grain uniqueness | One record per date, medicine and warehouse | PASS |
| Expiry exposure monotonicity | 30-day exposure <= 60-day exposure <= 90-day exposure | PASS |
| Expired inventory exclusion | Already expired lots excluded from upcoming expiry exposure | PASS |

## April 2026 inventory reconciliation

| Metric | Validated result |
|---|---:|
| Inventory fact records | 132,225 |
| Latest inventory value | $2,631,767.37 |
| Active positions | 195 |
| Risk positions | 79 |
| Stockout positions | 47 |
| Recommended replenishment packs | 307,207 |
| Recommended replenishment cost | $554,140.93 |
| Cumulative FEFO eligible lot-days | 32,868 |
| Cumulative FEFO compliant lot-days | 16,040 |
| Cumulative FEFO compliance proxy | 48.80% |
| April FEFO compliance proxy | 45.37% |
| Warehouse on-hand packs | 975,653 |
| Warehouse capacity packs | 4,030,000 |
| Overall warehouse utilisation | 24.21% |

## Expiry reconciliation

| Non-overlapping expiry window | Financial exposure |
|---|---:|
| 0-30 days | $0.00 |
| 31-60 days | $9,646.35 |
| 61-90 days | $3,412.09 |
| Total within 90 days | $13,058.45 |

Minor differences of one cent may occur when separately rounded expiry windows are added.

## Historical source quality

The earlier February source-quality report recorded 121,469 valid warehouse rows, with no rejected warehouse rows in that report.

This historical result must not be interpreted as a newly measured April ingestion-quality percentage.

## Evidence

- analytics/inventory_refresh_evidence.py
- documentation/inventory_evidence/00_baseline.txt
- documentation/inventory_evidence/01_march_refresh.txt
- documentation/inventory_evidence/02_april_refresh.txt
- dags/pharma_06_mart_inventory.py

The checks above summarize the demonstrated inventory validation. They do not imply that every possible data defect or operational inventory issue has been eliminated.
