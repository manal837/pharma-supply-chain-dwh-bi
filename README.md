# Pharmaceutical Supply Chain Data Warehouse, Automated Pipeline & BI Platform

## Group Members

| Name | Student ID |
|---|---|
| Manal Fatima | 29018 |
| Hamna Hammad | 29003 |

**Course:** Intelligent Data Architectures (IDA)  
**Submission:** Milestone 1 - Sales and Demand Intelligence (SDI) Data Warehouse

## Milestone 1 — Completed implementation

This submission covers the first phase of the pharmaceutical supply-chain data warehouse and BI project.

**Implemented components:**
- Synthetic pharmaceutical supply-chain data generation.
- Batch ingestion of CSV/XLSX datasets.
- Simulated IoT data streaming.
- Data quality checks, rejection quarantine, and staging.
- PostgreSQL operational data store (ODS).
- DuckDB dimensional warehouse with conformed dimensions and fact tables.
- Sales and hospital demand data mart.
- 14 validated Milestone 1 analytics SQL queries.
- Airflow orchestration using DAGs 01 through 05.

**Validation:** All 14 Milestone 1 SQL queries executed successfully against DuckDB. Airflow DAGs 01–05 were registered and validated.

**Not included in this milestone:** Inventory marts, cold-chain analytics, enterprise drill-across, DAGs 06–10 (including DAG 09 monitoring), and completed BI dashboards.

The remaining sections describe the broader project architecture and planned or later-phase capabilities.

Intelligent Data Architectures (IDA) project. Stack: **Python · Apache Airflow · PostgreSQL (ODS) · DuckDB (marts) · SQL · Superset/Grafana · GitHub**.

## What it does
Ingests 7 pharma supply-chain datasets (master, manufacturing, delivery, warehouse, sales, hospital demand, IoT) through batch files (CSV/XLSX), a REST endpoint and a simulated IoT stream → validates every record (rejects are quarantined, never dropped) → loads a typed staging layer → builds conformed dimensions, fact tables at their true grain, three data marts and an enterprise drill-across layer → publishes a read-only copy for BI. A seeded generator appends new months of realistic data so the whole pipeline and dashboards can be refreshed repeatedly without ever overwriting history.

Read first: `docs/ARCHITECTURE.md` (layers, grains, lineage) · `docs/KPI_DEFINITIONS.md` · `docs/ASSUMPTIONS_AND_LIMITATIONS.md` · `reports/refresh_evidence.md` · `docs/source_to_target_data_dictionary.xlsx`.

## Repository map
| Path | Purpose |
|---|---|
| `config/` | `data_dictionary.py` (single source of truth for all 272 source columns: keep/transform/raw-only/exclude + reason), `business_rules.yaml` (thresholds), `settings.py` (env-driven; no credentials in code) |
| `ingestion/` | `loader.py` (raw→validate→stg/quarantine, one transaction per file), `dq.py` (rules), `file_watcher.py`, `api.py` (FastAPI), `stream_sim.py` (IoT micro-batches), `reprocess.py` (auditable quarantine fix), `db.py` (ODS DDL) |
| `warehouse/` | DuckDB DDL (`ddl.sql`), dimension loads incl. SCD2 (`load_dims.sql`), fact loads (`load_facts.sql`) |
| `marts/` | `10_sales_demand` (Phase 1) · `20_inventory` (Phase 2) · `30_coldchain` (Phase 3) · `40_enterprise` (Phase 4) |
| `transformations/` | `build_warehouse.py` (incremental, watermarks, reconciliation gate), `refresh.py` (end-to-end cycle), `reset_dev.py` |
| `data_generation/` | `generator.py` (deterministic, stateful, relationship-preserving) |
| `analytics/sql/` | 29 named dashboard queries |
| `monitoring/` | `dq_report.py`, `collect_metrics.py`, `query_runner.py` |
| `bi/` | `refresh_serving.py` (atomic serving-copy swap) |
| `dags/` | 11 Airflow DAGs (master + 10 modular) |
| `tests/` | 39 pytest tests |
| `sql/` | Schema and load SQL, consolidated for reading |
| `docs/`, `reports/` | Documentation; generated DQ + refresh evidence |
| `data/` | `raw/` (put source CSVs here), `landing/`, `generated/`, `reference/pharmacy_gln.csv` (recovered from the Excel workbook) |

## Setup
```bash
python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
cp .env.example .env          # set PG_DSN etc. - never commit .env
docker compose up -d postgres  # or use any PostgreSQL 14+
export $(grep -v '^#' .env | xargs); export PYTHONPATH=$PWD RAW_DIR=$PWD/data/raw
cp /path/to/01_master_data.csv ... 07_iot_streaming_data.csv data/raw/    # the 7 CSVs
```
## Run
```bash
python -m transformations.refresh --baseline      # source files -> ODS -> warehouse -> marts -> serving copy -> dashboard validation (~2 min)
python -m transformations.refresh --cycle 1       # generate Jan-2026 data, ingest (files + IoT stream), rebuild, validate
python -m transformations.refresh --cycle 2       # Feb-2026 (hospital arrives as .xlsx; SCD2 + cold-chain scenarios)
python -m monitoring.dq_report                    # reports/data_quality_report.md
python docs/make_evidence.py                      # reports/refresh_evidence.md
pytest -q                                          # 39 tests (needs PG_DSN + built warehouse for the db/dwh groups)
```
Ingestion paths: `python -m ingestion.file_watcher 10` · `uvicorn ingestion.api:app` (POST `/ingest/{domain}`) · `python -m ingestion.cli load FILE`.
## Airflow
```bash
pip install "apache-airflow==2.10.5" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags PHARMA_HOME=$PWD
airflow pools set duckdb_writer 1 "single DuckDB writer"     # REQUIRED: DuckDB allows one writer
airflow dags trigger pharma_00_refresh_cycle --conf '{"cycle": 1}'
```
## Dashboards
Pages 1-4 read the DuckDB serving copy `data/warehouse/pharma_serving.duckdb` (Superset + `duckdb-engine`, read-only); page 5 reads PostgreSQL `meta.*` (Grafana or Superset). Layouts and the query behind every tile are in `docs/DASHBOARD_WIREFRAMES.md`. **The BI tool dashboards are designed, not built or tested here.**
## Known limitations
See `docs/ASSUMPTIONS_AND_LIMITATIONS.md` (sales is a sample; FEFO unverifiable; only 3 cold-chain medicines; no vehicle entity; generator output is synthetic and labelled).
