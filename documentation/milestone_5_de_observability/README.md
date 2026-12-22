# PharmaLens — Milestone 5: Data Engineering Observability

Operational monitoring layer and standalone Power BI engineering report (**`PharmaLens_DE_Observability.pbix`**) for the **PharmaLens — Pharmaceutical Supply Chain Intelligence** data warehouse project.

* **Dashboard title:** Keep the pipeline healthy
* **Brand eyebrow:** `PHARMALENS | DATA ENGINEERING`
* **Subtitle:** End-to-end refresh health, data quality and serving performance.
* **Branch:** `milestone-5-enterprise-constellation`
* **Latest verified export (UTC):** `2026-12-22T15:34:07.709161+00:00`

---

## 1. Report Separation & Purpose

Milestone 5 delivers **two separate Power BI reports** serving distinct audiences:

| Report | Audience | Scope |
|---|---|---|
| **Enterprise Inventory Intelligence** (`bi/IDA_PharmaProject_ManalFatima_HamnaHammad_ Inventory& Replenishment Intelligence.pbix`) | Management / business stakeholders | 3 pages: **Enterprise Overview** (inventory imbalance and stockout risk), **Redistribution Intelligence** (replenishment and redistribution opportunities), **Quality Review** (inventory requiring quality review) |
| **Data Engineering Observability** (`PharmaLens_DE_Observability.pbix`) | Technical / data engineering team | Separate operational report monitoring actual execution health, task durations vs. SLA budgets, retries, data-quality checks, ingestion volumes, IoT throughput, and serving query latency |

The observability layer is **strictly read-only** against Airflow metadata and recorded JSON execution evidence. It never writes to the enterprise warehouse or invents missing history.

---

## 2. End-to-End Architecture & Monitoring Flow

The master pipeline (`pharma_00_enterprise_refresh`, `schedule="*/5 * * * *"`, `catchup=False`, `max_active_runs=1`) executes 16 ordered stages. Scheduled idle gate checks are filtered out by the exporter so only real business refreshes appear in reporting.

1. **Control (`01`–`02`):** `run_enabled` and `select_cycle` (`transformations/eci_master.py`) gate execution and enforce the next sequential unfinished cycle.
2. **Source (`03`–`05`):** `generate` (budget `180 s`), `stage_sources` (`60 s`), and `source_readiness_sensor` (`mode="reschedule"`, `poke_interval=10`, `timeout=120`).
3. **Ingestion (`06`–`07`):** `batch` (`120 s`) and `telemetry` (`120 s`, IoT micro-batches).
4. **Warehouse (`08`):** `warehouse_build` (`120 s`).
5. **Data Marts (`09`–`13`):** `sdi` (`60 s`), `iri` (`60 s`), `cti` (`60 s`), `cross_mart_readiness_sensor` (`mode="reschedule"`, `poke_interval=15`, `timeout=180`), and `enterprise` (`60 s`).
6. **Serving & Finalization (`14`–`16`):** `publish` (`120 s`), `observability` query/storage/fact probes (`60 s`), and `finish`.
7. **Read-Only Observability Export:** `dags/pharma_11_de_observability.py` (`schedule="*/5 * * * *"`, `catchup=False`, `max_active_runs=1`, `is_paused_upon_creation=True`) invokes `export(include_airflow=True)` from `analytics/eci_observability_export.py`. It reads Airflow's `DagRun` and `TaskInstance` tables plus `documentation/enterprise_evidence/` JSON files, then atomically writes nine UTF-8-BOM (`utf-8-sig`) CSV files to `data/observability/` via temporary files and `os.replace`.
8. **Power BI Import:** `PharmaLens_DE_Observability.pbix` imports the nine CSVs after the export completes.

---

## 3. Repository & Asset Layout

| Path | Role |
|---|---|
| [`../../analytics/eci_observability_export.py`](../../analytics/eci_observability_export.py) | Canonical read-only exporter merging JSON evidence with native Airflow metadata (`--airflow`) |
| [`../../dags/pharma_11_de_observability.py`](../../dags/pharma_11_de_observability.py) | Dedicated 5-minute Airflow monitoring DAG (`retries=1`, `retry_delay=30 s`) |
| [`../../dags/pharma_00_enterprise_refresh.py`](../../dags/pharma_00_enterprise_refresh.py) | Master 16-stage enterprise refresh DAG with instrumented SLA budgets and readiness sensors |
| [`../../transformations/eci_master.py`](../../transformations/eci_master.py) | Cycle gating (`enabled`, `choose_cycle`, `last_completed_cycle`) and run evidence helpers |
| [`../../data/observability/`](../../data/observability/) | Nine atomically published CSV tables consumed by `PharmaLens_DE_Observability.pbix` |
| [`../enterprise_evidence/`](../enterprise_evidence/) | Raw cycle summary JSONs and per-task attempt evidence JSONs |
| [`../de_build_pack/DE_Dashboard_Measures.cs`](../de_build_pack/DE_Dashboard_Measures.cs) | Tabular Editor 2 C# script creating all 40 DAX measures in `de_runs` display folders |
| [`../de_build_pack/START_HERE.md`](../de_build_pack/START_HERE.md) | Detailed Power BI setup, coordinates, and demo runbook |
| [`../de_build_pack/assets/`](../de_build_pack/assets/) | Blank `1600 x 1200` canvas (`DE_Background_1600x1200.png`), placement wireframe (`DE_Wireframe_1600x1200.png`), header hero (`06_pipeline_hero.png`), and five transparent KPI icons (`01_publication_status.png` through `05_iot_throughput.png`) |

*Duplicate copies of `analytics/eci_observability_export.py` and `dags/pharma_11_de_observability.py` inside `documentation/de_build_pack/` are excluded via `.gitignore`; the root `analytics/` and `dags/` files are the single source of truth.*

---

## 4. Observability CSV Schemas & Power BI Data Model

### Exact Export Schemas (`data/observability/`)

All CSVs are UTF-8 (`65001`) comma-delimited files with `run_id` typed as **Text**. Disable **Auto date/time** in Power BI Desktop for the current file before applying queries.

| File | Exact Columns | Power Query Types & Notes |
|---|---|---|
| `de_runs.csv` | `run_id`, `cycle`, `cycle_label`, `run_label`, `status`, `airflow_state`, `started_utc`, `completed_utc`, `measured_span_seconds`, `airflow_elapsed_seconds`, `exported_utc`, `source` | `cycle` Whole Number; `measured_span_seconds` / `airflow_elapsed_seconds` Decimal; keep `started_utc`, `completed_utc`, and `exported_utc` as **Text** so Windows local time (`+05:00`) never shifts UTC labels. `status` is `"Validated"` or `"No completed summary"`; `airflow_state` holds the native DAG state. |
| `de_attempts.csv` | `run_id`, `task`, `stage_order`, `stage_label`, `stage_group`, `attempt`, `status`, `started_utc`, `ended_utc`, `duration_seconds`, `sla_target_seconds`, `sla_exceeded`, `error` | `stage_order`, `attempt`, `sla_exceeded` Whole Number (`0`/`1`/blank); `duration_seconds`, `sla_target_seconds` Decimal; timestamps and text columns Text. |
| `de_task_states.csv` | `run_id`, `task`, `stage_order`, `stage_label`, `stage_group`, `status`, `duration_seconds`, `state_source` | `stage_order` Whole Number; `duration_seconds` Decimal; remaining Text. Covers all 16 stages per run (`state_source` = `"Airflow metadata"`, `"Instrumented evidence"`, or `"Not available"`). |
| `de_ingestion.csv` | `run_id`, `domain`, `source_file`, `rows_read`, `rows_valid`, `rows_rejected`, `rows_duplicate` | All `rows_*` Whole Number. On `iot` rows, `source_file`, `rows_valid`, and `rows_duplicate` are intentionally blank (do not replace with `0`). |
| `de_checks.csv` | `run_id`, `check_id`, `check_name`, `status`, `source_value`, `enterprise_value` | `check_id` Whole Number; **`source_value` and `enterprise_value` must be Text** because rows 21–23 (`Source coverage`) hold ISO dates (`2026-05-01`, `2026-06-30`). |
| `de_iot.csv` | `run_id`, `source_readings`, `loaded`, `rejected`, `remaining`, `micro_batches`, `throughput_eps`, `avg_ingest_latency_s`, `max_ingest_latency_s` | Counts Whole Number; throughput and latencies Decimal. |
| `de_queries.csv` | `run_id`, `query_name`, `status`, `rows_returned`, `duration_ms` | `rows_returned` Whole Number; `duration_ms` Decimal. Populated only when latest `observability` task attempt succeeds. |
| `de_storage.csv` | `run_id`, `warehouse_size_bytes`, `serving_size_bytes` | Both Whole Number (bytes). |
| `de_facts.csv` | `run_id`, `fact_name`, `rows` | `rows` Whole Number. |

### Run-Centric Star Relationships & Sort Rules

* **8 active relationships:** `de_runs[run_id]` (one side) → `[run_id]` (many side) in each of `de_attempts`, `de_task_states`, `de_ingestion`, `de_checks`, `de_iot`, `de_queries`, `de_storage`, and `de_facts`.
* **Cardinality & filter direction:** **One-to-many (`1:*`)**, **Single** direction (explicitly override any auto-detected `1:1` Both relationship on `de_iot` or `de_storage`). No fact-to-fact relationships.
* **Sort by column:** `de_attempts[stage_label]` → `stage_order`, `de_task_states[stage_label]` → `stage_order`, `de_runs[cycle_label]` → `cycle`, `de_runs[run_label]` → `cycle`.

---

## 5. Power BI Report Specification (`PharmaLens_DE_Observability.pbix`)

* **Canvas:** Custom **`1600 x 1200 px`**, blank background image `DE_Background_1600x1200.png` (Fit, `0%` transparency), visual backgrounds/borders/shadows **Off** (panels are drawn on the background canvas).
* **Header:** Eyebrow (`X=47, Y=22`), hero title `Keep the pipeline healthy` (`X=47, Y=55`, `#173E37`), subtitle (`X=49, Y=108`), hero illustration `06_pipeline_hero.png` (`X=1140, Y=9, W=435, H=141`).
* **Top controls:** Single-select dropdown slicer `de_runs[run_label]` (`X=36, Y=185, W=1005, H=57`) + `[DE Exported UTC]` timestamp card (`X=1053, Y=185, W=510, H=57`). No business medicine, warehouse, or hospital slicers belong on this report.
* **Interaction rule (`Edit interactions`):** The run slicer filters all five KPI cards and all four analytical visuals. Set interactions **among Charts A–D and back onto KPIs to `None`** so clicking a single domain or query probe cannot cross-filter unrelated operational grains.

### Engineering Colour Palette

| Semantic Role | Hex | Usage |
|---|---|---|
| Healthy / Validated / `SUCCESS` | `#28685F` | Status & validation conditional font colours, healthy state |
| Deep teal (title / neutral KPI) | `#173E37` | Hero title, static KPI values (`Run elapsed`, `IoT throughput`) |
| Primary data / actual bar | `#569A8A` / `#77AFA2` | Task actual duration bars (Chart A), query latency bars (Chart D) |
| Task SLA budget bar | `#C8DDD4` | Configured per-attempt SLA budget (Chart A) |
| In progress (`RUNNING`) | `#437C94` | Conditional state colour in Chart C |
| Warning / Retry / Unconfirmed | `#806138` (text) / `#DAB878` (fill) | Darkened amber text maintains readable contrast on light cards |
| Failure (`FAILED` / `UPSTREAM_FAILED`) | `#9D493F` | Reserved exclusively for actual failures and failed checks |
| Neutral (`NOT OBSERVED` / muted text) | `#526A65` | Unavailable metadata, subtitles, secondary labels |
| Canvas background / panels | `#EFF5F0` / `#FCFEFC` | Blank template palette |

### Measures (`DE_Dashboard_Measures.cs` — 40 Measures in `de_runs`)

Execute in **Tabular Editor 2 → Advanced Scripting (C# Script)** once all nine tables are imported, save (`Ctrl+S`), and return to Power BI Desktop:

* **`DE | KPIs` (5):** `DE Run Status`, `DE Run Duration Minutes`, `DE Validation Pass Rate`, `DE Failed Attempts`, `DE IoT Throughput`.
* **`DE | Charts` (25):** `DE Checks Executed`, `DE Checks Passed`, `DE Observed Attempts`, `DE Retry Attempts`, `DE SLA Budget Overruns`, `DE Task Duration Seconds`, `DE Task Budget Seconds`, `DE Rows Read`, `DE Rows Rejected`, `DE Rejection Rate`, `DE Rows Duplicate`, `DE IoT Source Readings`, `DE IoT Loaded`, `DE IoT Micro Batches`, `DE IoT Average Latency`, `DE IoT Maximum Latency`, `DE Query Duration MS`, `DE Query Rows Returned`, `DE Query Samples`, `DE Native Task Duration`, `DE Native Stage Status`, `DE Native Stage Source`, `DE Warehouse MB`, `DE Serving MB`, `DE Fact Rows`.
* **`DE | Context` (10):** `DE Run Context`, `DE Duration Context`, `DE Check Context`, `DE Attempt Context`, `DE IoT Context`, `DE Exported UTC`, `DE Status Colour`, `DE Stage State Colour`, `DE Validation Colour`, `DE Failed Colour`.

*Formula caveat:* `DE Task Budget Seconds` sums `sla_target_seconds` over all non-blank attempt rows. While each task has one recorded row per run (`1,020 s` combined budget), if future runs export multiple attempt JSONs for the same task, that measure will double-count the retried task's budget unless deduplicated per task.

### KPI Row (`Y=279`, each `272 x 123 px`) & Four Analytical Panels (Golden-Ratio `936 : 552` Grid)

| Visual | Coordinates (X, Y, W, H) | Type & Core Fields |
|---|---|---|
| **KPI 1 — Publication** | `36, 279, 272, 123` | New Card: `[DE Run Status]` / `[DE Run Context]`, colour `[DE Status Colour]`, icon `01_publication_status.png` |
| **KPI 2 — Run elapsed** | `350, 279, 272, 123` | New Card: `[DE Run Duration Minutes]` / `[DE Duration Context]`, colour `#173E37`, icon `02_runtime.png` |
| **KPI 3 — Validation** | `664, 279, 272, 123` | New Card: `[DE Validation Pass Rate]` / `[DE Check Context]`, colour `[DE Validation Colour]`, icon `03_validation.png` |
| **KPI 4 — Failed attempts** | `978, 279, 272, 123` | New Card: `[DE Failed Attempts]` / `[DE Attempt Context]`, colour `[DE Failed Colour]`, icon `04_failed_attempts.png` |
| **KPI 5 — IoT throughput** | `1292, 279, 272, 123` | New Card: `[DE IoT Throughput]` / `[DE IoT Context]`, colour `#173E37`, icon `05_iot_throughput.png` |
| **Chart A — Where is processing time spent?** | `36, 444, 936, 340` | Clustered bar: Y `de_attempts[stage_label]` (sort asc); X `[DE Task Duration Seconds]` (`#569A8A`), `[DE Task Budget Seconds]` (`#C8DDD4`); tooltips `[DE Observed Attempts]`, `[DE Failed Attempts]`, `[DE Retry Attempts]`, `[DE SLA Budget Overruns]` |
| **Chart B — What enters the pipeline?** | `1012, 444, 552, 340` | Treemap (`Source records by domain`): Category `de_ingestion[domain]`; Values `[DE Rows Read]`; tooltips `[DE Rows Rejected]`, `[DE Rejection Rate]`, `[DE Rows Duplicate]`; muted palette (`#8EBDB0`, `#75AFA2`, `#C2DAD0`, `#9EBFD0`, `#C6C9AC`, `#B9D7CD`, `#D5E4DE`) |
| **Chart C — Which component needs attention?** | `36, 824, 936, 338` | Table (Totals Off): `de_task_states[stage_label]` (`Workflow component`, sort asc), `[DE Native Stage Status]` (`State`, font colour `[DE Stage State Colour]`), `[DE Native Task Duration]` (`Seconds`), `[DE Native Stage Source]` (`Evidence`) |
| **Chart D — Are BI queries responsive?** | `1012, 824, 552, 338` | Clustered bar: Y `de_queries[query_name]`; X `[DE Query Duration MS]` (sort desc, `#77AFA2`, data labels on); tooltips `[DE Query Rows Returned]`, `de_queries[status]` — optional report-page tooltip `TT_Capacity` (`320 x 240 px`) displaying `[DE Warehouse MB]`, `[DE Serving MB]`, `[DE Fact Rows]`, and `de_facts` breakdown |

---

## 6. Reproduction & Live Monitoring Commands (Windows PowerShell)

All commands assume your repo root `C:\Users\manal\Projects\pharma-project-review\pharma-supply-chain-dwh` with Docker container `pharma-supply-chain-dwh-airflow-1` running.

### Verify DAGs & Run Full Airflow-Backed Export

docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list-import-errors
docker exec pharma-supply-chain-dwh-airflow-1 bash -lc "cd /opt/pharma && python -m analytics.eci_observability_export --airflow"
Get-Content -Encoding utf8 data\observability\de_runs.csv

*Use `--airflow` inside Docker for complete native metadata across all 16 stages. Running `python -m analytics.eci_observability_export` locally in `.venv` exports JSON evidence only and marks uninstrumented stages as `NOT OBSERVED`.*

### Manage the Automated Monitoring DAG (`pharma_11_de_observability`)

docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list | Select-String "pharma_11"
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list-runs --dag-id pharma_11_de_observability
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags unpause pharma_11_de_observability
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags trigger pharma_11_de_observability
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags pause pharma_11_de_observability

### Triggering a New Master Cycle Safely (Next Unfinished Cycle Only)

docker exec -i pharma-supply-chain-dwh-airflow-1 bash -lc "cd /opt/pharma && python -c 'from transformations.eci_master import last_completed_cycle; print(last_completed_cycle())'"
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list-runs -d pharma_00_enterprise_refresh | Select-String "eci_|state|==="
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags trigger pharma_00_enterprise_refresh --run-id eci_june_2026 --conf '{\"cycle\":6}'

*Verified monitoring DAG test runs:* `scheduled__2026-12-22T15:10:00+00:00` (`success`, `15:18:24`–`15:18:31Z`) and `manual__2026-12-22T15:18:30+00:00` (`success`, `15:18:32`–`15:18:38Z`), updating `exported_utc` automatically.

---

## 7. Verified Execution Evidence — May 2026 vs. June 2026

Source: `data/observability/*.csv`, exported at `2026-12-22T15:34:07.709161+00:00` (`source = Airflow + evidence` for both runs).

### Headline Comparison

| Metric | May 2026 (`eci_may_2026`) | June 2026 (`eci_june_2026`) | Delta (Jun vs. May) |
|---|---|---|---|
| **Cycle / Run label** | `5` · `May 2026 \| eci_may_2026` | `6` · `Jun 2026 \| eci_june_2026` | `+1` reporting month |
| **Started / Completed (UTC)** | `2026-12-21T21:55:12Z` – `22:01:16Z` | `2026-12-22T15:29:40Z` – `15:33:51Z` | — |
| **Status / Airflow state** | `Validated` · `SUCCESS` | `Validated` · `SUCCESS` | Consistent |
| **Airflow elapsed time** | `363.38 s` (`6.1 min`) | `254.16 s` (`4.2 min`) | **`-109.22 s` (`-30.1%`)** |
| **Measured evidence span** | `338.22 s` (`5.6 min`) | `231.73 s` (`3.9 min`) | **`-106.49 s` (`-31.5%`)** |
| **Sum of 11 instrumented attempts** | `196.72 s` (`19.3%` of `1,020 s` budget) | `130.23 s` (`12.8%` of `1,020 s` budget) | **`-66.49 s` (`-33.8%`)** |
| **Sum of 16 Airflow stage durations** | `238.38 s` | `157.96 s` | **`-80.42 s` (`-33.7%`)** |
| **Airflow scheduling/transition overhead** | `125.00 s` (`8.3 s` / transition) | `96.20 s` (`6.4 s` / transition) | **`-28.80 s` (`-23.0%`)** |
| **Failed / Retried / SLA overruns** | `0` failed · `4` retries · `0` overruns | `0` failed · `0` retries · `0` overruns | **`-4` retries** |
| **Validation checks (`de_checks`)** | `23 / 23 PASS` (`100.0%`) | `23 / 23 PASS` (`100.0%`) | `100.0%` held |
| **Source rows read (`de_ingestion`)** | `23,701` (`0` rejected, `0` batch dupes) | `23,848` (`0` rejected, `0` batch dupes) | **`+147` (`+0.6%`)** |
| **IoT throughput (`de_iot`)** | `126.86 eps` (`2.62 s` avg, `4.74 s` max) | `190.81 eps` (`1.86 s` avg, `3.87 s` max) | **`+63.95 eps` (`+50.4%`)** |
| **Avg serving query latency (`de_queries`)** | `11.11 ms` (`5 / 5 OK`, `123` rows) | `10.72 ms` (`5 / 5 OK`, `121` rows) | **`-0.39 ms` (`-3.5%`)** |
| **Warehouse / Serving size (`de_storage`)** | `146.5 MiB` / `3.3 MiB` | `150.0 MiB` / `3.3 MiB` | **`+3.50 MiB` (`+2.4%`)** / `0 B` |
| **Total warehouse fact rows (`de_facts`)** | `1,057,590` | `1,081,520` | **`+23,930` (`+2.3%`)** |

*May 2026 recorded four tasks at `attempt = 2` (`batch`, `telemetry`, `warehouse_build`, `cti`) with no retained `FAILED` attempt-1 JSON files; June 2026 cleared all 11 instrumented tasks on `attempt = 1`.*

### Stage Durations vs. Instrumented Budgets (`de_attempts` & Sensors)

| Stage | Budget (s) | May (s) / Att. | June (s) / Att. | Delta (s) |
|---|---|---|---|---|
| `03 · Generate data` | `180` | `79.74` / `#1` | `50.05` / `#1` | `-29.69` (`-37.2%`) |
| `04 · Stage sources` | `60` | `1.15` / `#1` | `1.34` / `#1` | `+0.19` (`+16.3%`) |
| `05 · Source gate` *(sensor, `de_task_states`)* | — | `1.61` (Airflow) | `1.18` (Airflow) | `-0.43` |
| `06 · Batch ingest` | `120` | `20.01` / `#2` | `10.94` / `#1` | `-9.07` (`-45.3%`) |
| `07 · IoT ingest` | `120` | `61.56` / `#2` | `43.69` / `#1` | `-17.86` (`-29.0%`) |
| `08 · Warehouse` | `120` | `6.54` / `#2` | `4.87` / `#1` | `-1.67` (`-25.6%`) |
| `09 · SDI mart` | `60` | `1.41` / `#1` | `1.12` / `#1` | `-0.29` (`-20.8%`) |
| `10 · IRI mart` | `60` | `3.21` / `#1` | `1.83` / `#1` | `-1.38` (`-43.1%`) |
| `11 · CTI mart` | `60` | `3.87` / `#2` | `2.04` / `#1` | `-1.82` (`-47.2%`) |
| `12 · Cross-mart gate` *(sensor, `de_task_states`)* | — | `2.88` (Airflow) | `1.94` (Airflow) | `-0.94` |
| `13 · Enterprise mart` | `60` | `2.41` / `#1` | `2.00` / `#1` | `-0.41` (`-17.0%`) |
| `14 · Serving publish` | `120` | `16.04` / `#1` | `11.75` / `#1` | `-4.29` (`-26.7%`) |
| `15 · Query probes` | `60` | `0.81` / `#1` | `0.61` / `#1` | `-0.20` (`-24.2%`) |

*Primary bottlenecks:* `03 · Generate data` and `07 · IoT ingest` account for **`71.8%`** of instrumented task runtime in May and **`72.0%`** in June.

### Source Ingestion & Exact Fact-Table Reconciliation

| Domain | May Read | June Read | June Share | Matching `de_facts` Table & Increment |
|---|---|---|---|---|
| `sales` | `9,379` | `8,997` | `37.7%` | `fact_pharmacy_sales`: `546,524` → `555,521` (`+8,997`) |
| `iot` | `8,200` | `8,777` | `36.8%` | `fact_iot_reading`: `336,547` → `345,324` (`+8,777`) |
| `warehouse` | `5,314` | `5,270` | `22.1%` | `fact_inventory_snapshot`: `137,539` → `142,809` (`+5,270`) |
| `hospital` | `756` | `756` | `3.2%` | `fact_hospital_demand`: `30,996` → `31,752` (`+756`) |
| `delivery` | `32` | `29` | `0.1%` | `fact_manufacturer_delivery`: `1,155` → `1,184` (`+29`) |
| `manufacturing` | `18` | `17` | `0.1%` | `fact_manufacturing`: `650` → `667` (`+17`) |
| `master` | `2` | `2` | `0.0%` | Dimension data (excluded from fact counts) |
| *(Derived)* | — | — | — | `fact_pharmacy_delivery`: `4,179` → `4,263` (`+84`) |

*Reconciliation proof:* `23,848` (June read) `− 2` (`master` dimension rows) `+ 84` (`fact_pharmacy_delivery` derived rows) **`= 23,930`**, matching `1,081,520 − 1,057,590` exactly. Both runs show `0` rejected rows and `0` batch duplicates (`sales` + `iot` + `warehouse` = `96.6%` of volume in both months).

### Serving Query Latency (`de_queries`, All `OK`)

| Query Probe | May Latency / Rows | June Latency / Rows | Delta |
|---|---|---|---|
| `inventory_kpis` | `6.71 ms` / `1` | `7.28 ms` / `1` | `+0.57 ms` (`+8.5%`) |
| `monthly_supply_demand` | `13.56 ms` / `41` | `14.95 ms` / `42` | `+1.40 ms` (`+10.3%`) |
| `lot_risk` | `11.55 ms` / `61` | `8.27 ms` / `58` | `-3.27 ms` (`-28.4%`) |
| `priority` | `15.51 ms` / `10` | `13.95 ms` / `10` | `-1.56 ms` (`-10.0%`) |
| `redistribution_candidates` | `8.24 ms` / `10` | `9.15 ms` / `10` | `+0.91 ms` (`+11.0%`) |

*Warehouse storage grew by `3,670,016` bytes (`+3.50 MiB`: `153,628,672` → `157,298,688`), while serving storage held steady at `3,420,160` bytes (`3.3 MiB`).*

### Key Enterprise Reconciliation Checks (`de_checks`, 23 / 23 `PASS` Both Runs)

All 8 grain/uniqueness/key checks (`#1`–`#8`) and redistribution pair constraints (`#20`) held at `0 / 0`. Source coverage rolled from `2026-05-01`–`2026-05-31` to `2026-06-01`–`2026-06-30`.

| Check | May 2026 | June 2026 | Delta |
|---|---|---|---|
| Hospital demand quantity (`#9`) | `7,142,704` | `7,322,135` | `+179,431` (`+2.5%`) |
| Hospital unfulfilled quantity (`#10`) | `5,313` | `5,651` | `+338` (`+6.4%`) |
| Hospital consumption (`#11`) | `6,478,439` | `6,639,265` | `+160,826` (`+2.5%`) |
| Sales quantity (`#12`) | `650,092` | `660,836` | `+10,744` (`+1.7%`) |
| Sales revenue (`#13`) | `6,173,576.04` | `6,281,744.59` | `+108,168.55` (`+1.8%`) |
| Current inventory positions / lots (`#14`, `#16`) | `353` / `172` | `354` / `179` | `+1` / `+7` (`+4.1%`) |
| Current inventory value (`#15`, `#19`) | `2,679,055.40` | `2,733,423.08` | `+54,367.68` (`+2.0%`) |
| Expiry exposure within 90 days (`#17`) | `1,720.83` | `184.96` | **`-1,535.87` (`-89.3%`)** |
| Historical exposure lot value (`#18`) | `1,096,496.38` | `1,176,631.57` | `+80,135.19` (`+7.3%`) |

*Sub-cent variances on floating-point sums (`#13`, `#15`, `#18`, `#19`) remain below `3e-7`.*

---

## 8. Assumptions & Measurement Honesty

* **Synthetic operations:** Historical pharmaceutical supply-chain and IoT data are generated by the project simulator (`data_generation/enterprise_sim.py`), while pipeline execution timings, states, and counts are recorded from real Airflow runs.
* **Source rows vs. unique business transactions:** `de_ingestion` counts successful source-file rows (batch) and source readings (IoT), not deduplicated business entities. Blank `rows_duplicate` on IoT means unrecorded at that grain, not zero.
* **Instrumented budgets vs. native Airflow SLA:** `sla_target_seconds` in Chart A is an instrumented per-attempt runtime budget, not Airflow's native DAG SLA miss table. Native task state and duration appear in Chart C (`state_source = "Airflow metadata"`).
* **Validation status vs. DAG state:** `status = "Validated"` reflects passing enterprise reconciliation checks (`de_checks`); `airflow_state = "SUCCESS"` reflects the Airflow DAG execution state. Both are tracked independently.
* **UTC execution vs. simulated business month:** `started_utc`, `completed_utc`, and `exported_utc` are real UTC timestamps; `May 2026` (`cycle 5`) and `Jun 2026` (`cycle 6`) are simulated business reporting months.
* **Serving probe timing:** `de_queries` measures backend serving database query latency in milliseconds, not Power BI visual rendering time.
* **Refresh model:** Power BI Desktop Import mode is not live streaming; the 5-minute `pharma_11_de_observability` Airflow DAG plus manual Power BI refresh delivers verifiable updated snapshots (automated cloud refresh would require Power BI Service and an on-premises data gateway).
* **Missing evidence:** Blanks remain blank rather than being converted to zero.

---

## 9. Milestone 5 Validation Status

* **Completed:** Observability exporter (`--airflow`), `pharma_11_de_observability` DAG registered with zero import errors, automated monitoring run verified, live Cycle 6 (`eci_june_2026`) completed, and both May 2026 and June 2026 CSV snapshots reconciled in `data/observability/`.
* **Pending local completion:** Build/refresh `PharmaLens_DE_Observability.pbix`, confirm June 2026 refresh inside the 3-page enterprise report, verify `last_completed_cycle()` reports `6`, capture side-by-side May and June screenshots into `documentation/milestone_5_de_observability/screenshots/`, finalize `.gitignore` audit, and push selective commits to `milestone-5-enterprise-constellation`.