# Phase 1 Data Quality Findings

## Datasets
- 01_master_data.csv
- 05_pharmacy_sales_data.csv
- 06_hospital_demand_data.csv

## Primary Key Integrity
All three datasets passed primary key uniqueness and null checks.

## Referential Integrity
All 500,000 pharmacy sales records and 27,216 hospital demand records reference valid MedicineIDs.

## GTIN14 Data Quality Issue
The master dataset contains 63 unique GTIN14 identifiers.

All 500,000 pharmacy sales records contain the same GTIN14 value: 9.506E+12.

Resolution:
- Preserve the original sales GTIN14 in raw and staging data.
- Join sales to master data using MedicineID.
- Retrieve the correct GTIN14 from the master dataset during transformation.
- Record the source defect in data quality monitoring.

All 500,000 sales records successfully matched master data.

## Missing Values
- HospitalID: Expected missing values for non-hospital pharmacies.
- PrescriptionID: Missing only when a prescription is not required.
- PromotionCode: Missing when no discount is applied.
- TraumaLevel: Missing for six hospitals; requires documentation.

## Financial Validation
All sales records passed gross sales, net sales, and gross margin reconciliation checks using floating-point tolerance.

## Hospital Demand Validation
All 27,216 records passed quantity ordering checks:
- Approved quantity does not exceed requested quantity.
- Received quantity does not exceed approved quantity.
- Received quantity does not exceed requested quantity.

## Pharmacy Delivery Date
495,014 sales records have a delivery date before their sales date.
4,986 records have matching dates.
No records have a delivery date after their sales date.

Working assumption:
PharmacyDeliveryDate represents stock delivery to the pharmacy rather than customer delivery.

This assumption is not confirmed by the source documentation.

Both dates will be preserved without modification.

## Conclusion
Phase 1 data can proceed to staging with documented data quality controls and assumptions.
