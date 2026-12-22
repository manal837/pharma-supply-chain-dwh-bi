"""Read master DAG evidence and Airflow metadata; publish BI-ready CSVs."""
import argparse
import csv
import json
import os
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "documentation" / "enterprise_evidence"
OUTPUT = ROOT / "data" / "observability"
DAG_ID = "pharma_00_enterprise_refresh"
STAGES = (
    ("run_enabled", "01 · Run enabled", "Control"),
    ("select_cycle", "02 · Select cycle", "Control"),
    ("generate", "03 · Generate data", "Source"),
    ("stage_sources", "04 · Stage sources", "Source"),
    ("source_readiness_sensor", "05 · Source gate", "Source"),
    ("batch", "06 · Batch ingest", "Ingestion"),
    ("telemetry", "07 · IoT ingest", "Ingestion"),
    ("warehouse_build", "08 · Warehouse", "Warehouse"),
    ("sdi", "09 · SDI mart", "Marts"),
    ("iri", "10 · IRI mart", "Marts"),
    ("cti", "11 · CTI mart", "Marts"),
    ("cross_mart_readiness_sensor", "12 · Cross-mart gate", "Marts"),
    ("enterprise", "13 · Enterprise mart", "Marts"),
    ("publish", "14 · Serving publish", "Serving"),
    ("observability", "15 · Query probes", "Serving"),
    ("finish", "16 · Finalize", "Control"),
)
ORDER = {task: (i, label, group) for i, (task, label, group) in enumerate(STAGES, 1)}
SCHEMAS = {
    "de_runs": "run_id cycle cycle_label run_label status airflow_state started_utc completed_utc measured_span_seconds airflow_elapsed_seconds exported_utc source",
    "de_attempts": "run_id task stage_order stage_label stage_group attempt status started_utc ended_utc duration_seconds sla_target_seconds sla_exceeded error",
    "de_task_states": "run_id task stage_order stage_label stage_group status duration_seconds state_source",
    "de_ingestion": "run_id domain source_file rows_read rows_valid rows_rejected rows_duplicate",
    "de_checks": "run_id check_id check_name status source_value enterprise_value",
    "de_iot": "run_id source_readings loaded rejected remaining micro_batches throughput_eps avg_ingest_latency_s max_ingest_latency_s",
    "de_queries": "run_id query_name status rows_returned duration_ms",
    "de_storage": "run_id warehouse_size_bytes serving_size_bytes",
    "de_facts": "run_id fact_name rows",
}


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def dt(value):
    if not value:
        return None
    value = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def elapsed(start, end):
    return max(0, (dt(end) - dt(start)).total_seconds()) if start and end else None


def state(value):
    return str(getattr(value, "value", value)).upper() if value else "NOT STARTED"


def airflow_metadata():
    # read the scheduler's own metadata; no task or run state is modified
    from airflow.models import DagRun, TaskInstance
    from airflow.settings import Session
    session = Session()
    try:
        runs = {}
        for r in session.query(DagRun).filter(DagRun.dag_id == DAG_ID):
            runs[r.run_id] = dict(state=state(r.state), cycle=(r.conf or {}).get("cycle"),
                                  started=r.start_date, ended=r.end_date)
        tasks = {}
        for t in session.query(TaskInstance).filter(TaskInstance.dag_id == DAG_ID):
            if t.map_index != -1:
                continue
            tasks[(t.run_id, t.task_id)] = dict(status=state(t.state),
                duration_seconds=t.duration)
        return runs, tasks
    finally:
        session.close()


def cycle_label(cycle):
    if cycle is None:
        return "Cycle unknown"
    year, month = divmod(int(cycle) - 1, 12)
    return datetime(2026 + year, month + 1, 1).strftime("%b %Y")


def write_all(directory, records):
    directory.mkdir(parents=True, exist_ok=True)
    temps = {}
    try:
        for name, rows in records.items():
            path = directory / (name + ".csv")
            temp = directory / (name + "." + uuid4().hex + ".tmp")
            temps[path] = temp
            with temp.open("w", newline="", encoding="utf-8-sig") as f:
                writer = csv.DictWriter(f, fieldnames=SCHEMAS[name].split(), extrasaction="ignore")
                writer.writeheader()
                writer.writerows(rows)
        # each file is atomically replaced; refresh BI only after exporter finishes
        for path, temp in temps.items():
            os.replace(temp, path)
    finally:
        for temp in temps.values():
            temp.unlink(missing_ok=True)


def export(evidence=EVIDENCE, output=OUTPUT, include_airflow=False, native=None):
    records = {k: [] for k in SCHEMAS}
    events, summaries = {}, {}
    for p in sorted(evidence.glob("cycle_*_summary.json")):
        obj = load(p)
        run_id = obj["run_id"]
        summaries[run_id] = obj
        for event in obj.get("tasks", []):
            events[(run_id, event["task"], event["attempt"])] = event
    for p in sorted(evidence.glob("runs/*/*.json")):
        event = load(p)
        if all(k in event for k in ("run_id", "task", "attempt")):
            events[(event["run_id"], event["task"], event["attempt"])] = event
    grouped = defaultdict(list)
    for event in events.values():
        grouped[event["run_id"]].append(event)
    runs, native_tasks = native if native is not None else (airflow_metadata() if include_airflow else ({}, {}))
    # don't report successful scheduled no-op gate runs as business refreshes
    ids = sorted(set(grouped) | set(summaries) | {
        rid for rid, r in runs.items()
        if r["state"] == "FAILED" or r.get("cycle") is not None
        or native_tasks.get((rid, "generate"), {}).get("status") in
           ("RUNNING", "SUCCESS", "FAILED", "UP_FOR_RETRY")
    })
    if not ids:
        raise RuntimeError("No enterprise master refresh evidence found.")
    exported = datetime.now(timezone.utc).isoformat()
    for rid in ids:
        summary = summaries.get(rid, {})
        attempts = grouped[rid]
        run = runs.get(rid, {})
        cycle = summary.get("cycle") or (attempts[0].get("cycle") if attempts else None) or run.get("cycle")
        if cycle is not None:
            cycle = int(cycle)
        label = cycle_label(cycle)
        starts = [dt(a["started_utc"]) for a in attempts if a.get("started_utc")]
        ends = [dt(a["ended_utc"]) for a in attempts if a.get("ended_utc")]
        completed = summary.get("completed_utc")
        span = elapsed(min(starts), completed or max(ends)) if starts and (completed or ends) else None
        status = "Validated" if summary.get("status") == "PASS" else "No completed summary"
        run_start = run.get("started") or (min(starts) if starts else None)
        # full run elapsed exists only when Airflow records both endpoints
        records["de_runs"].append(dict(run_id=rid, cycle=cycle, cycle_label=label,
            run_label=label + " | " + rid, status=status,
            airflow_state=run.get("state", "NOT AVAILABLE"),
            started_utc=dt(run_start).isoformat() if run_start else None,
            completed_utc=completed, measured_span_seconds=span,
            airflow_elapsed_seconds=elapsed(run.get("started"), run.get("ended")),
            exported_utc=exported, source="Airflow + evidence" if rid in runs else "Evidence only"))
        latest = {}
        for a in sorted(attempts, key=lambda x: (ORDER.get(x["task"], (999, "", ""))[0], int(x["attempt"]))):
            i, stage_label, group = ORDER.get(a["task"], (999, a["task"], "Other"))
            records["de_attempts"].append(dict(a, stage_order=i, stage_label=stage_label, stage_group=group,
                sla_exceeded=int(bool(a["sla_exceeded"])) if a.get("sla_exceeded") is not None else None))
            latest[a["task"]] = a
        for task, (i, stage_label, group) in ORDER.items():
            t = native_tasks.get((rid, task))
            a = latest.get(task)
            if t is not None:
                status, duration, source = t["status"], t.get("duration_seconds"), "Airflow metadata"
            elif a is not None:
                status, duration, source = a["status"], a.get("duration_seconds"), "Instrumented evidence"
            else:
                status, duration, source = "NOT OBSERVED", None, "Not available"
            records["de_task_states"].append(dict(run_id=rid, task=task, stage_order=i,
                stage_label=stage_label, stage_group=group, status=status,
                duration_seconds=duration, state_source=source))
        # results only from successful latest attempts; don't mark missing as zero
        results = {task: a.get("result") or {} for task, a in latest.items() if a.get("status") == "SUCCESS"}
        for f in results.get("batch", {}).get("files", []):
            records["de_ingestion"].append(dict(run_id=rid, domain=f["domain"], source_file=f.get("file"),
                rows_read=f.get("read"), rows_valid=f.get("valid"), rows_rejected=f.get("rejected"),
                rows_duplicate=f.get("duplicate")))
        iot = results.get("telemetry", {})
        if iot:
            records["de_iot"].append(dict(iot, run_id=rid))
            records["de_ingestion"].append(dict(run_id=rid, domain="iot", rows_read=iot.get("source_readings"),
                rows_rejected=iot.get("rejected")))
        validation = summary.get("enterprise") or results.get("enterprise") or {}
        for n, check in enumerate(validation.get("checks", []), 1):
            records["de_checks"].append(dict(run_id=rid, check_id=n, check_name=check.get("check"),
                status=check.get("status"), source_value=check.get("source"), enterprise_value=check.get("enterprise")))
        obs = results.get("observability", {})
        for q in obs.get("queries", []):
            records["de_queries"].append(dict(run_id=rid, query_name=q.get("query"), status=q.get("status"),
                rows_returned=q.get("rows"), duration_ms=q.get("duration_ms")))
        if obs:
            records["de_storage"].append(dict(obs, run_id=rid))
            for name, rows in obs.get("fact_rows", {}).items():
                records["de_facts"].append(dict(run_id=rid, fact_name=name, rows=rows))
    write_all(output, records)
    for name, rows in records.items():
        print(f"{name}.csv: {len(rows)} rows")
    print(f"Published actual evidence to {output}")
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--airflow", action="store_true", help="include native Airflow metadata")
    export(include_airflow=parser.parse_args().airflow)
