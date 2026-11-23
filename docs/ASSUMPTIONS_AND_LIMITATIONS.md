# Assumptions, limitations, and what is real vs synthetic
## Real data vs synthetic data
Baseline = the 7 supplied CSVs (themselves synthetic as a dataset, but treated as "source"). Refresh cycles 1 (Jan 2026) and 2 (Feb 2026) are **generator output** (`data_generation/generator.py`, seed 42). Injected scenarios, all listed in `data/generated/cycle_NN/manifest.json` and `meta.synthetic_manifest`: **price_change** (2 medicines, +4% from 2026-02-01, exercises SCD2), **hospital_expansion** (HOSP006 beds +30, ICU +4), **injected_transit_temperature_excursion** (one cold shipment, 8 consecutive readings above 8C).
## Assumptions (every one is configurable or isolated in one SQL place)
| ID | Assumption | Where |
|---|---|---|
| A2 | E-commerce "Returned to sender" is not realised revenue; returned packs netted proportionally | warehouse/load_facts.sql |
| A3 | Hospital demand is attributed to the warehouse serving the hospital's state | ref.state_warehouse (warehouse/ddl.sql) |
| A4 | Source FEFO / stockout / near-expiry flags are kept as "source-reported", never as verified | dim_inventory_flags |
| A5 | 2026-dated base rows retained; the 35 base delivery lines delivered in 2026 are received into the warehouse in refresh 1 | generator |
| A6 | Warehouse outbound shipments are the demand proxy for days of inventory | marts/20_inventory.sql |
| A7 | Shock threshold 2.5 g (inferred from the source flag) | config/business_rules.yaml |
| A8 | Dec/Jan sales spikes are a generator artifact, not seasonality | docs, velocity caveat |
| A9 | A medicine x warehouse pair is "active" for 90 days after its last outbound shipment; stockout = zero sellable stock on an active pair | config/business_rules.yaml |
| A10 | Excursion severity bands (Critical >=3C beyond limit or >=4 g; Major >=1C or >=3 g) are analytical, not regulatory | marts/30_coldchain.sql |
## Limitations (be ready to state these in the viva)
- Sales (594,774 packs) is a sample; it cannot be reconciled with warehouse outbound (8.63M) or pharmacy deliveries (7.49M). No sell-through KPI.
- FEFO: no pick sequence exists. The indicator is a proxy; the source flag is statistically unrelated to observable allocation.
- Only 3 of 63 medicines are cold-chain; thresholds are medicine-specific but only two profiles exist. Only WH006 has cold zones in the WMS.
- Warehouse IoT is sampled every 3 h; excursion durations are estimates. Sensors are zone/shipment level: batch exposure is potential, not measured.
- Source history has zero in-transit temperature excursions; transit excursion analytics are demonstrated only on the injected synthetic incident.
- No vehicle entity: Dim_Vehicle is not built. Transfers have no counterpart warehouse and do not balance.
- SCD2 history in the supplied data is single-version; multi-version behaviour is demonstrated on synthetic changes only.
- DuckDB has one writer: marts and the serving copy are built sequentially (Airflow pool `duckdb_writer`, size 1).
- Marts are rebuilt from the append-only facts on every refresh. Fine at ~0.5M fact rows (marts take ~3 s); at 100x scale move them to incremental partitions.
- Superset/Grafana dashboards are designed (docs/DASHBOARD_WIREFRAMES.md) but not implemented/tested here. docker-compose.yml is a starting point and was not run here.
- Not claimed: regulatory compliance. The model keeps GS1 identifiers (GTIN-14, SSCC-18, GLN), batch/lot/expiry traceability and an auditable quarantine trail, which *support* GDP evidence; compliance is an organisational/QMS matter.
## Testing status (what was actually executed)
39 pytest tests pass (DQ rules fire on injected defects; loader idempotency, duplicate-key, atomic failure and reprocess against real PostgreSQL 16; generator invariants; warehouse reconciliation to the source CSVs). Real Apache Airflow 2.10.5: all 11 DAGs import with no errors; DAGs 01, 04-10 were executed with `airflow dags test`. DAGs 00 (master trigger chain), 02 (file sensor) and 03 (stream) were not executed under Airflow (their underlying functions are exercised by `transformations/refresh.py`, which ran both refresh cycles).
