# PharmaLens | Data Engineering Observability
Separate report for Milestone 5 — Keep the pipeline healthy.

## 1. Install the patch (Windows PowerShell)
Use the existing milestone-5-enterprise-constellation branch in your repository.
The ZIP contains a read-only exporter, a separate monitoring DAG, a Tabular Editor
measure script, and visual design assets. It does not change the master DAG or warehouse.
Extract the archive to the project root. If an older eci_observability_export.py
already exists, back it up before replacing it. Do not overwrite unrelated files.

```powershell
cd "$env:USERPROFILE\Projects\pharma-project-review\pharma-supply-chain-dwh"
.\.venv\Scripts\Activate.ps1
git branch --show-current
Test-Path analytics\eci_observability_export.py
Test-Path dags\pharma_11_de_observability.py
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list-import-errors
docker exec -i pharma-supply-chain-dwh-airflow-1 bash -lc "cd /opt/pharma && python -m analytics.eci_observability_export --airflow"
Get-ChildItem data\observability\*.csv
Import-Csv data\observability\de_runs.csv | Format-Table cycle_label,status,airflow_state,airflow_elapsed_seconds
Import-Csv data\observability\de_task_states.csv | Format-Table stage_label,status,state_source
```

If the Docker container is unavailable, `python -m analytics.eci_observability_export`
exports JSON-only evidence; native states for otherwise uninstrumented tasks become
NOT OBSERVED rather than being invented. For the final demo use --airflow.
Expected: nine CSVs, a run record for each observed master refresh (including failed runs),
and 16 workflow rows per record. No-op scheduled gate runs excluded. Missing data stays blank.
Read the master run logs if a row is absent; do not create fake history.

## 2. Start a separate Power BI Desktop file
Name: PharmaLens_DE_Observability.pbix. Import CSVs from data\observability
using Get data > Text/CSV, one at a time, retaining the file stem as query/table name.
Do not import the wireframe, evidence JSON, main warehouse, or prior business model.
Use Transform Data to check types. Automatically detected types may be wrong
if a CSV is empty or contains blanks. Ensure:

- All tables: run_id Text.
- de_runs: cycle Whole number, cycle_label/run_label/status/airflow_state/source Text;
  started_utc/completed_utc/exported_utc Text (ISO UTC), measured_span_seconds
  and airflow_elapsed_seconds Decimal number.
- de_attempts: task/stage_label/stage_group/status/error and UTC dates Text;
  stage_order/attempt/sla_exceeded Whole number; duration_seconds/sla_target_seconds Decimal.
- de_task_states: task/stage_label/stage_group/status/state_source Text;
  stage_order Whole number, duration_seconds Decimal.
- de_ingestion: domain/source_file Text, all rows_* Whole number.
- de_checks: check_id Whole number; check_name/status/source_value/enterprise_value Text.
- de_iot: source_readings/loaded/rejected/remaining/micro_batches Whole number;
  throughput_eps/avg_ingest_latency_s/max_ingest_latency_s Decimal.
- de_queries: query_name/status Text; rows_returned Whole number; duration_ms Decimal.
- de_storage: both size columns Whole number.
- de_facts: fact_name Text, rows Whole number.
Turn off auto-date/time for the current file. Apply changes.

## 3. Model
Remove only automatically created relationships among these nine new tables if incorrect.
Create eight active relationships (one-to-many, single direction) from de_runs[run_id]
to run_id in each other table: de_attempts, de_task_states, de_ingestion, de_checks,
de_iot, de_queries, de_storage, de_facts. Do not create fact-to-fact relationships.
This is an operational run-centric model, separate from enterprise inventory facts.
Use de_runs[run_label] as the slicer and not its child run IDs.

Open External tools > Tabular Editor 2 > Advanced Scripting (C# Script).
Paste the contents of DE_Dashboard_Measures.cs (not DAX Query or TMDL view). Run (green triangle).
Save in Tabular Editor, return to Power BI and save PBIX.
The script creates measures in de_runs display folders without replacing existing measures.
Do not run the script before all nine tables are imported.

## 4. Layout
Canvas settings: Custom 1600 x 1200. Canvas background: browse to
assets\DE_Background_1600x1200.png, Image fit = Fit, transparency 0%.
Use the blank image, not the annotated wireframe. All visuals background off, border off,
shadow off (panels already drawn). Enter X/Y/width/height in General > Properties.
Title: "Keep the pipeline healthy"; subtitle "End-to-end refresh health, data quality and serving performance".
Use deep teal #173E37, Segoe UI Semibold or Georgia for the hero title, Segoe UI for charts.
Header brand x47 y22; title x47 y55; subtitle x49 y108; hero image x1140 y9 w435 h141.
Use separate transparent icons. Position them in each KPI toward the upper-right.

| Object | X | Y | Width | Height |
|---|---:|---:|---:|---:|
| Run dropdown slicer | 36 | 185 | 1005 | 57 |
| Refresh timestamp card | 1053 | 185 | 510 | 57 |
| KPI 1 | 36 | 279 | 272 | 123 |
| KPI 2 | 350 | 279 | 272 | 123 |
| KPI 3 | 664 | 279 | 272 | 123 |
| KPI 4 | 978 | 279 | 272 | 123 |
| KPI 5 | 1292 | 279 | 272 | 123 |
| Stage duration chart | 36 | 444 | 936 | 340 |
| Source treemap | 1012 | 444 | 552 | 340 |
| Workflow health matrix | 36 | 824 | 936 | 338 |
| Query latency chart | 1012 | 824 | 552 | 338 |

Slicer: de_runs[run_label], dropdown, single select on, select latest actual run.
One run filter refreshes the five cards and four visuals. Do not add business product,
geography or date filters to this operational model.
Use DE Exported UTC in a small card, label off, text sized to fit; this is export time
rather than the simulated business month. Hide redundant titles/field names.

KPI cards (new Card, value + reference label):
| Title | Value | Reference | icon |
|---|---|---|---|
| Publication | DE Run Status | DE Run Context | 01_publication_status.png |
| Run elapsed | DE Run Duration Minutes | DE Duration Context | 02_runtime.png |
| Validation | DE Validation Pass Rate | DE Check Context | 03_validation.png |
| Failed attempts | DE Failed Attempts | DE Attempt Context | 04_failed_attempts.png |
| IoT throughput | DE IoT Throughput | DE IoT Context | 05_iot_throughput.png |

Reference label size 11–12 pt, value ~28–30 pt, reduce text if needed, title 14–16 pt.
Publication and failed attempts use field-value conditional font color
(DE Status Colour, DE Failed Colour). Validation uses DE Validation Colour.
Other cards use neutral deep teal. Icons 60–70px wide; place in empty right zone
without covering values or reference labels. Blank means unavailable; do not convert to zero.
Throughput eps = events per second. Validation is ECI checks, not a regulatory claim.
Native full elapsed time when available; fallback is observed evidence span.

### Chart A — Where is processing time spent?
Clustered bar chart. Y-axis de_attempts[stage_label]; X-axis
DE Task Duration Seconds and DE Task Budget Seconds. Sort by stage_label ascending
(number prefix is workflow order). Actual color #569A8A; budget #C8DDD4.
Legend on, labels on if legible. Tooltips: DE Observed Attempts, DE Failed Attempts,
DE SLA Budget Overruns, DE Retry Attempts. Seconds are summed over completed measured
attempts. The budget is an instrumented per-attempt threshold, not the Airflow native
DAG SLA miss record. Control tasks and sensors appear in Chart C instead.
Do not color all lengthy stages red. Only over-budget counts or failed states are exceptions.

### Chart B — What enters the pipeline?
Treemap. Category de_ingestion[domain]; Values DE Rows Read.
Tooltips DE Rows Rejected, DE Rejection Rate, DE Rows Duplicate.
Use muted categorical colors #8EBDB0, #75AFA2, #C2DAD0, #9EBFD0, #C6C9AC, #B9D7CD.
Turn on labels, title as above, subtitle "Source records by domain".
Batch counts describe successful source-file processing; IoT counts describe source readings.
These are source workload counts, not unique business transactions or newly inserted rows.
Duplicates in the IoT source may be unrecorded; don't replace blanks.

### Chart C — Which component needs attention?
Table (or matrix). Rows de_task_states[stage_label]; Values DE Native Stage Status,
DE Native Task Duration, DE Native Stage Source. Sort ascending by prefixed stage.
For a native table use the same stage_label plus the measures. Rename display labels to
"Workflow component", "State", "Seconds", "Evidence". Turn off totals. Use conditional
formatting on state (Font color > Field value > DE Stage State Colour).
Green success, muted blue running, amber waiting/retry, red failed/upstream failed,
neutral not observed/skipped/not started. If all 16 rows cannot fit, use natural vertical
scroll and keep row text readable. Native metadata and evidence fallback are labeled separately.

### Chart D — Are BI queries responsive?
Clustered bar chart. Y-axis de_queries[query_name], X-axis DE Query Duration MS;
sort duration descending. Color #77AFA2. No legend, data labels on (ms).
Tooltips DE Query Rows Returned and de_queries[status].
Optional report page tooltip: add DE Warehouse MB, DE Serving MB, DE Fact Rows and
a small de_facts[fact_name] by DE Fact Rows table to expose backend capacity.
The five query probes are measured against the serving database, not Power BI
visual latency or guaranteed customer response time. Missing probes are not zero.

## 5. Interactions and storytelling
Format > Edit interactions. The run slicer must filter all cards and charts.
Select each analytical chart and switch its interaction with the other visuals/cards
to None: different operational grains can misleadingly filter components when
a user clicks only one source domain or query. Select run first, then inspect stages,
source mix, detailed states and query probes. To examine retries or individual checks,
use drill-through or a tooltip page; do not add redundant slicers.
With multiple runs, choose one run at a time to keep denominators and timing comparable.
An optional trend chart on a tooltip/second page can use de_runs[cycle_label] or
run_label on X and DE Run Duration Minutes on Y (one run per plotted point).

## 6. Live monitoring, safely
After the first successful manual export, list/import the monitoring DAG:
```powershell
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list | Select-String "pharma_11_de_observability"
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags unpause pharma_11_de_observability
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list-runs -d pharma_11_de_observability
```
This separate DAG refreshes the CSV export every five minutes. It reads metadata and
JSON evidence only; it does not write to the warehouse. Do not start a second scheduler.

For the live demo, capture baseline (latest actual completed run such as May).
Verify the next unfinished cycle before triggering the master.
```powershell
docker exec -i pharma-supply-chain-dwh-airflow-1 bash -lc "cd /opt/pharma && python -c 'from transformations.eci_master import last_completed_cycle; print(last_completed_cycle())'"
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags list-runs -d pharma_00_enterprise_refresh
```
If last_completed_cycle prints 5, the next cycle is 6 (June); if it prints a different
number, use the next integer. Only trigger when master is idle; do not rerun prior cycles.
Check for automatic master streaming flag to avoid duplicate concurrent requests.
For example, ONLY if cycle 6 is next and no other master refresh is queued/running:
```powershell
docker exec pharma-supply-chain-dwh-airflow-1 airflow dags trigger pharma_00_enterprise_refresh --run-id eci_june_2026 --conf '{\"cycle\":6}'
```
Wait for master success and then monitor DAG success/export completion. Alternatively,
pause monitoring DAG and run the explicit --airflow exporter yourself when master is
finished, to avoid competing exports. Refresh the engineering PBIX after the CSV export
is complete (don't refresh during replacement), and select newly added run label.
Refresh the enterprise PBIX separately and verify inventory reporting month advances.
Compare real values, capture screenshots, run/task evidence, and Git submission.
Power BI Desktop Import is not continuously streaming: the five-minute export plus
manual BI refresh demonstrates changed data honestly. Automated Power BI Service
refresh would need appropriate gateway and refresh scheduling.

## 7. Validation and submission
Exporter syntax and a temporary test fixture covering successful and failed runs,
missing data, retry, native sensor and source count reconciliation passed.
Fixture is not packaged. A real Airflow metadata/Power BI test is still required
on your local environment. Save screenshots of two runs showing actual differences.
Document assumptions: synthetic historical operations; source rows vs unique records;
instrumented time budgets vs native Airflow SLA; summary validation vs DAG state;
UTC execution vs simulated business date; missing evidence vs genuine zero.
Commit the new analytics exporter, monitoring DAG, measure script, final dashboard
and relevant documentation selectively. Do not add all generated data/credentials.
