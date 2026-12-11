# Assumptions and limitations

## Data scope

The project uses the supplied pharmaceutical dataset and reproducible generated refresh data. February 2026 is the inventory milestone baseline. March and April 2026 are incremental refresh periods.

The refresh generator uses a fixed seed for reproducibility.

## Business assumptions

| ID | Assumption |
|---|---|
| A1 | Warehouse outbound quantities represent observed demand for inventory planning. |
| A2 | Average daily outbound demand is calculated over a trailing 30-day window. |
| A3 | Stockout detection considers outbound activity during the preceding 90 days. |
| A4 | Available inventory is used when assessing stock coverage and replenishment. |
| A5 | Inventory valuation uses the applicable production cost, with master standard cost as a fallback. |
| A6 | Stock health thresholds are configurable business rules rather than universal pharmaceutical standards. |
| A7 | Target replenishment coverage includes manufacturing lead time and safety stock days. |
| A8 | Replenishment recommendations are rounded up to whole packs and cannot be negative. |
| A9 | Near-expiry exposure represents inventory cost at risk, not confirmed financial loss. |
| A10 | FEFO is evaluated using observable lot availability, expiry dates and outbound movement. |

## Stock health classification

- Stockout: zero available stock with relevant prior outbound activity.
- Critical: coverage below half the safety stock target.
- At risk: coverage below the safety stock target.
- Healthy: coverage within the configured acceptable range.
- Overstock: coverage above four times the safety stock target.
- No recent outbound: stock exists but recent outbound demand is zero.
- Inactive: no available stock and no relevant prior outbound activity.

## Analytical limitations

- Warehouse outbound movement is a demand proxy rather than direct customer demand.
- Zero-filled inventory positions assume missing position dates represent zero activity or stock rather than missing source extracts.
- Replenishment recommendations do not fully incorporate outstanding purchase orders, supplier constraints or in-transit inventory.
- Overstock value represents the total inventory value of positions classified as overstock, not only the value of excess units.
- Expiry exposure represents stock value within an expiry window, not a forecast of actual write-offs.
- FEFO compliance is a proxy because the source does not provide the actual order-picking sequence.
- Source-reported inventory flags are retained separately from calculated indicators.
- Warehouse capacity is measured in packs rather than physical volume.
- Inventory balances must not be summed across snapshot dates.
- Monthly FEFO results are distinct from cumulative FEFO results across all historical months.
- Warehouse-level FEFO and capacity tables do not contain medicine-level detail.
- Latest-snapshot stock health and expiry tables do not provide historical as-of-date analysis through a date slicer.

## Engineering limitations

DuckDB supports one writer at a time. Warehouse construction, mart calculation and serving publication are therefore executed sequentially.

The inventory mart is rebuilt from accumulated warehouse facts after ingestion.

March and April refreshes were successfully demonstrated using sequential Airflow DAG execution. A fully automated daily schedule and physical snapshot-date partitioning have not been completed.

## Regulatory interpretation

The model supports inventory traceability and operational monitoring. It does not establish regulatory compliance or independently verify pharmaceutical handling procedures.
