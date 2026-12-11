# Standards and inventory design practices

The inventory data warehouse incorporates pharmaceutical inventory management and data integrity principles.

| Practice | Design application |
|---|---|
| First Expiry First Out (FEFO) | Lot expiry dates and outbound movement are used to calculate an observable FEFO proxy. |
| Batch and lot traceability | Production batches and warehouse lots retain their identifiers and relationships. |
| Expiry monitoring | Inventory is classified into expiry windows and associated financial exposure is calculated. |
| Minimum remaining shelf life | Medicine-specific shelf-life requirements support violation monitoring. |
| Inventory availability | Available, reserved and quarantined stock are distinguished. |
| Storage capacity monitoring | Warehouse on-hand packs are compared with recorded storage capacity. |
| GS1 identifiers | Relevant GTIN, SSCC and GLN identifiers are retained as text to preserve leading zeros. |
| Data integrity | Raw records, ingestion metadata, validation results and quarantine records support auditability. |
| Controlled reporting | A separate read-only serving database isolates BI consumption from warehouse writes. |

## Reference framework

The original project design draws on:

- WHO Technical Report Series No. 961 (2011), Annex 9: Model guidance for the storage and transport of time- and temperature-sensitive pharmaceutical products.
- WHO Technical Report Series No. 957 (2010), Annex 5: Good distribution practices for pharmaceutical products.
- GS1 identification principles for trade items, logistics units and locations.

These references provide design context. This milestone does not establish formal regulatory certification or claim that the analytical FEFO proxy verifies operational compliance.

Cold-chain excursion detection and detailed regulatory clause mapping are outside the current milestone scope.
