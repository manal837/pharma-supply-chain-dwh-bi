# Power BI dashboard design

## Inventory Health and Replenishment

The implemented Milestone 3 dashboard is a single-page Power BI report designed for warehouse managers, inventory planners and procurement teams.

Its objective is to identify stock availability risks, excessive inventory, replenishment requirements, expiry exposure and warehouse operational performance.

## KPI cards

1. Total Inventory Value
2. Stockout Risk Rate
3. Recommended Replenishment Cost
4. Overstock Inventory Value
5. Monthly FEFO Compliance

The cards combine headline values with supporting calculation context. Inventory value and monthly FEFO also include previous-month comparisons.

## Implemented analytical visuals

| Visual | Chart type | Management question |
|---|---|---|
| Warehouse Stock Health Distribution | 100% stacked bar | Which warehouses have the highest proportion of unhealthy stock positions? |
| Stock Coverage vs Outbound Demand | Scatter plot | Which medicines have insufficient or excessive coverage relative to demand? |
| Warehouse FEFO Performance | Horizontal bar | Which warehouses require improvements in expiry-based stock rotation? |
| Warehouse Capacity Utilisation | Horizontal bar | Which warehouses have relatively high or low capacity utilisation? |
| Replenishment Priority Queue | Conditionally formatted table | Which medicine and warehouse combinations require urgent replenishment? |
| Warehouse Expiry Risk Exposure | Matrix | Where is inventory value exposed to upcoming expiry? |

## Dashboard layout

```text
+------------------------------------------------------------+
| PharmaLens - Inventory Health and Replenishment            |
| Therapeutic Class | Medicine | Reporting Period           |
+------------------------------------------------------------+
| Inventory | Risk | Replenishment | Overstock | FEFO        |
+------------------------------+-----------------------------+
| Warehouse Stock Health       | Coverage vs Outbound Demand |
+------------------------------+-----------------------------+
| Warehouse FEFO Performance   | Warehouse Capacity          |
+------------------------------+-----------------------------+
| Replenishment Priority Queue | Expiry Risk Exposure        |
+------------------------------+-----------------------------+
```

The diagram is a conceptual representation of the implemented dashboard rather than a pixel-exact screenshot.

## Visual design

- Teal represents healthy or favourable performance.
- Blue distinguishes overstock and other comparative inventory categories.
- Gold highlights developing risks or intermediate performance.
- Coral and red highlight critical inventory exceptions.
- Conditional formatting helps managers identify priority actions without reading every individual value.
- Data bars in the replenishment table communicate the relative magnitude of requirements.
- The expiry matrix uses non-overlapping 30-day windows to avoid duplicate exposure.

## Filter behaviour

Therapeutic class and medicine filters support product-level inventory investigation.

Reporting-period filters apply to date-related historical tables. Latest-snapshot inventory tables retain their latest available snapshot.

Warehouse-level FEFO and capacity tables do not contain medicine-level detail and should not be interpreted as medicine-specific results.

## Implementation

The dashboard uses the six inventory serving tables published from DuckDB and inventory-specific DAX measures organized under IRI measure folders.

The final Power BI report is available in the bi directory.

FEFO is presented as an analytical proxy rather than verified picking compliance.
