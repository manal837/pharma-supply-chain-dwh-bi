# Data quality report

Quality % = valid rows / new (non-duplicate) raw rows. Alert threshold: 99.0%.

## Load summary
| domain        |   loads |   rows_processed |   valid_rows |   rejected_rows |   duplicate_rows |   warning_rows |   quality_pct |
|:--------------|--------:|-----------------:|-------------:|----------------:|-----------------:|---------------:|--------------:|
| delivery      |       3 |             1061 |         1061 |               0 |                0 |              0 |           100 |
| hospital      |       3 |            28728 |        28728 |               0 |                0 |              0 |           100 |
| iot           |      49 |           310553 |       310553 |               0 |                0 |              0 |           100 |
| manufacturing |       3 |              596 |          596 |               0 |                0 |              0 |           100 |
| master        |       2 |               65 |           65 |               0 |                0 |              0 |           100 |
| sales         |       3 |           518976 |       518976 |               0 |                0 |              0 |           100 |
| warehouse     |       3 |           121469 |       121469 |               0 |                0 |              0 |           100 |

## Rules evaluated per domain
| domain        |   rules_evaluated |
|:--------------|------------------:|
| delivery      |                20 |
| hospital      |                12 |
| iot           |                13 |
| manufacturing |                17 |
| master        |                13 |
| sales         |                21 |
| warehouse     |                17 |

## Top rejection reasons (quarantine)
_No rejected records._

## Rules with failures (reject + warning)
_No rule produced a failure._

## Missing values (columns with nulls)
| domain        | column_name             |   null_count |   rows_checked |   null_pct |
|:--------------|:------------------------|-------------:|---------------:|-----------:|
| sales         | HospitalID              |       405534 |         518976 |      78.14 |
| iot           | ShipmentID              |       221760 |         310553 |      71.41 |
| warehouse     | DockToStockHours        |       120409 |         121469 |      99.13 |
| iot           | WarehouseID             |        88793 |         310553 |      28.59 |
| iot           | StorageZoneID           |        88793 |         310553 |      28.59 |
| warehouse     | OrderPickingAccuracyPct |         2202 |         121469 |       1.81 |
| manufacturing | CostPerReleasedPackUSD  |            6 |            596 |       1.01 |

_Note: 'None' text values are legitimate categories and are not counted as missing._