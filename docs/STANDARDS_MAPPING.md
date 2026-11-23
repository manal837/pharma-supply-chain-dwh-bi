# Standards and how they influenced the design
Verified references: WHO Technical Report Series No. 961 (2011), Annex 9 *Model guidance for the storage and transport of time- and temperature-sensitive pharmaceutical products* (defines TTSPPs; storage-capacity, temperature/humidity monitoring in storage, transport and calibration sections; cites WHO GDP, TRS 957 (2010) Annex 5). Technical supplements in TRS 992 (2015). GS1 identifiers (GTIN, SSCC, GLN) and EPCIS events are the data model of the source files (columns GTIN14, SSCC18, *GLN, EPCISEventType).
**Not yet verified against the primary documents (cite only after reading them): GS1 General Specifications section numbers; EU GDP Guidelines 2013/C 343/01; US DSCSA lot-level traceability requirements; ISO 9001 clause mapping.**
| Practice | Category | Influence on this project |
|---|---|---|
| Medicine-specific storage conditions (label range) | Regulatory guidance (WHO) | Thresholds come from dim_medicine / zone, never one universal range |
| Temperature AND humidity monitoring in storage and transit | WHO TRS 961 | fact_iot_reading carries both; thresholds per medicine |
| Excursion handling by magnitude and duration | Best practice | Episodes (duration + severity), not raw counts |
| Batch/lot/expiry traceability | GDP / traceability principle | dim_batch, dim_lot, SSCC-linked dim_shipment, batch exposure bridge |
| FEFO | Best practice | Expiry in dim_lot; indicator only (no pick sequence) |
| GS1 GTIN/SSCC/GLN kept as TEXT with check digits (generator validates SSCC mod-10) | GS1 standard | Leading zeros preserved (CSV import corrupts them) |
| Immutable raw + audit trail | ALCOA-style data integrity (best practice) | raw verbatim + hash + quarantine; nothing deleted |
Distinction: *required by law* (varies by jurisdiction) vs *best practice* vs *needed by this assignment*. This project demonstrates evidence capture; it does not assert compliance.
