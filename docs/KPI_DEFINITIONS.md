# Inventory KPI definitions

## Main dashboard KPIs

| KPI | Calculation | Serving table | Interpretation |
|---|---|---|---|
| Total Inventory Value | SUM(value_cost_usd) | iri_stock_health | Inventory capital held at cost |
| Stockout Risk Rate | SUM(risk_position_flag) / SUM(active_position_flag) | iri_stock_health | Share of active positions classified as Stockout, Critical or At risk |
| Recommended Replenishment Cost | SUM(replenishment_value_cost_usd) | iri_stock_health | Estimated cost of recommended replenishment |
| Overstock Inventory Value | SUM(overstock_value_usd) | iri_stock_health | Inventory value held in overstock positions |
| Monthly FEFO Compliance | Monthly compliant eligible lot-days / monthly eligible lot-days | iri_fefo | Observable FEFO compliance proxy |

## Supporting measures

| Measure | Calculation |
|---|---|
| Available Packs | SUM(available_qty) |
| Active Positions | SUM(active_position_flag) |
| Risk Positions | SUM(risk_position_flag) |
| Stockout Positions | SUM(stockout_position_flag) |
| Overstock Positions | SUM(overstock_position_flag) |
| Overstock Share | Overstock inventory value / total inventory value |
| Daily Outbound | SUM(avg_daily_outbound) |
| Days of Coverage | Available packs / average daily outbound |
| Target Coverage Days | Lead time days + safety stock days |
| Coverage to Target Ratio | Available packs / SUM(daily outbound x target coverage days) |
| Replenishment Packs | MAX(0, CEILING(target coverage days x daily outbound - available packs)) at position grain |
| Replenishment Cost | Recommended packs x applicable unit cost |
| Priority Replenishment Cost | Replenishment cost for risk positions only |
| Warehouse Capacity Utilisation | On-hand packs / total warehouse capacity |
| Remaining Capacity | Total warehouse capacity - on-hand packs |
| FEFO Compliance Proxy | Compliant eligible lot-days / eligible lot-days |
| FEFO Violation Rate | Violation lot-days / eligible lot-days |
| Shelf Life Violations | SUM(shelf_life_violation_flag) |
| Shelf Life Violation Value | SUM(shelf_life_violation_value_usd) |
| Net Supply Flow | Received packs - outbound packs |

## Expiry exposure

Expiry exposure is calculated using the cost value of inventory within the applicable non-negative days-to-expiry window.

| Measure | Calculation |
|---|---|
| 0-30 day exposure | Cumulative 30-day exposure |
| 31-60 day exposure | Cumulative 60-day exposure minus cumulative 30-day exposure |
| 61-90 day exposure | Cumulative 90-day exposure minus cumulative 60-day exposure |
| Packs Expiring Within 90 Days | SUM(expiry_packs_90d) |
| Expired Inventory Value | Cost value of already expired inventory |

The dashboard matrix uses non-overlapping expiry windows to prevent double counting.

## Period comparisons

Inventory Value MoM = (current month inventory value - previous month inventory value) / previous month inventory value.

FEFO Monthly Change = (current monthly FEFO proxy - previous monthly FEFO proxy) x 100 percentage points.

The latest inventory snapshot is compared with the previous month-end snapshot. FEFO comparisons use individual monthly observations rather than cumulative historical values.

## April 2026 reference results

| KPI | Result |
|---|---:|
| Inventory value | $2,631,767.37 |
| Stockout risk rate | 40.51% |
| Active positions | 195 |
| Risk positions | 79 |
| Replenishment packs | 307,207 |
| Replenishment cost | $554,140.93 |
| Overstock value | $1,137,743.33 |
| Monthly FEFO proxy | 45.37% |
| Inventory value MoM | +11.48% |
| Monthly FEFO change | -5.12 percentage points |

## Aggregation rules

- Use the latest applicable snapshot for inventory balances.
- Calculate ratios from their aggregated numerators and denominators.
- Do not average individual warehouse percentages to calculate overall performance.
- Do not sum cumulative expiry windows.
- Do not interpret FEFO proxy results as verified picking compliance.

The calculations are implemented in the inventory SQL marts, serving tables and Power BI IRI measures.
