"""Orchestration functions reused by the enterprise Airflow DAG."""
import hashlib
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

import duckdb

from config import settings
from config.data_dictionary import DICT
from data_generation.generator import month_bounds

EVIDENCE = settings.ROOT / "documentation" / "enterprise_evidence"
ENABLE = settings.GENERATED_DIR / "eci_stream_enabled.flag"


def now():
    return datetime.now(timezone.utc).isoformat()


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, indent=2, default=str), encoding="utf-8")
    os.replace(temp, path)


def last_completed_cycle():
    baseline = read_json(EVIDENCE / "00_baseline.json")
    date = datetime.fromisoformat(str(baseline["period"]["inventory_as_of"])[:10])
    number = (date.year - 2026) * 12 + date.month
    for file in EVIDENCE.glob("cycle_*_summary.json"):
        data = read_json(file)
        if data.get("status") == "PASS":
            number = max(number, int(data["cycle"]))
    return number


def choose_cycle(requested=None):
    next_cycle = last_completed_cycle() + 1
    if requested is not None and int(requested) != next_cycle:
        raise ValueError(f"Expected next unfinished cycle {next_cycle}, received {requested}")
    return next_cycle


def enabled(requested=None):
    if requested is not None:
        return True
    if not ENABLE.exists():
        return False
    limit = int(ENABLE.read_text(encoding="utf-8-sig").strip() or "0")
    return limit == 0 or last_completed_cycle() < limit


def run_folder(run_id):
    token = hashlib.sha256(str(run_id).encode()).hexdigest()[:16]
    return EVIDENCE / "runs" / token


def measured(cycle, name, fn, context, sla_seconds=300):
    # task-level evidence, one file per attempt, plus existing PostgreSQL metadata
    from transformations.refresh import stage
    ti = context["ti"]
    run_id = context["run_id"]
    path = run_folder(run_id) / f"{name}_attempt_{ti.try_number:02d}.json"
    event = {"cycle": cycle, "run_id": run_id, "task": name,
             "attempt": ti.try_number, "started_utc": now(),
             "sla_target_seconds": sla_seconds, "status": "RUNNING"}
    write_json(path, event)
    t = perf_counter()
    try:
        result = stage(cycle, f"eci.{name}", fn)
        event.update(status="SUCCESS", result=result)
        return result
    except Exception as exc:
        event.update(status="FAILED", error=str(exc)[:500])
        raise
    finally:
        elapsed = round(perf_counter() - t, 3)
        event.update(ended_utc=now(), duration_seconds=elapsed, sla_exceeded=elapsed > sla_seconds)
        write_json(path, event)


def source_folder(cycle):
    return settings.GENERATED_DIR / f"cycle_{cycle:02d}"


def landing_folder(cycle):
    return settings.LANDING_DIR / f"eci_cycle_{cycle:02d}"


def file_for(cycle, domain):
    return source_folder(cycle) / f"{Path(DICT[domain]['file']).stem}_cycle{cycle:02d}.csv"


def sha256(path):
    with open(path, "rb") as file:
        h = hashlib.sha256()
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            h.update(chunk)
        return h.hexdigest()


def prepare_sources(cycle):
    from ingestion import db
    manifest = read_json(source_folder(cycle) / "manifest.json")
    expected = {"manufacturing", "delivery", "warehouse", "hospital", "sales", "iot"}
    if not expected.issubset(manifest["rows"]):
        raise ValueError("Incomplete source manifest")
    destination = landing_folder(cycle)
    destination.mkdir(parents=True, exist_ok=True)
    files = {}
    for domain, rows in manifest["rows"].items():
        src = file_for(cycle, domain)
        if not src.is_file():
            raise FileNotFoundError(src)
        digest = sha256(src)
        files[domain] = {"file": src.name, "sha256": digest, "rows": rows}
        if domain == "iot":
            continue
        dst = destination / src.name
        if not dst.exists() or sha256(dst) != digest:
            tmp = dst.with_suffix(".part")
            shutil.copyfile(src, tmp)
            os.replace(tmp, dst)
    pg = db.connect()
    try:
        cur = pg.cursor()
        cur.execute("DELETE FROM meta.synthetic_manifest WHERE cycle_no=%s", (cycle,))
        for domain, rows in manifest["rows"].items():
            scenarios = json.dumps(manifest["scenarios"]) if domain in ("master", "iot") else None
            cur.execute("""INSERT INTO meta.synthetic_manifest
                (cycle_no,domain,rows_generated,scenario,seed)
                VALUES (%s,%s,%s,%s,%s)""",
                (cycle, domain, rows, scenarios, manifest["seed"]))
        pg.commit()
    finally:
        pg.close()
    ready = {"cycle": cycle, "period": manifest["period"], "files": files}
    write_json(destination / "source_ready.json", ready)
    return ready


def source_ready(cycle):
    marker = landing_folder(cycle) / "source_ready.json"
    if not marker.exists():
        return False
    ready = read_json(marker)
    if ready["cycle"] != cycle:
        return False
    for domain, record in ready["files"].items():
        file = file_for(cycle, domain) if domain == "iot" else landing_folder(cycle) / record["file"]
        if not file.exists() or sha256(file) != record["sha256"]:
            return False
    return True


def batch_ingest(cycle):
    from ingestion import file_watcher, db
    ready = read_json(landing_folder(cycle) / "source_ready.json")
    results = file_watcher.scan_once(landing_folder(cycle), move=False)
    bad = [r for r in results if r["status"] not in ("SUCCESS", "SKIPPED_DUPLICATE_FILE")]
    if bad:
        raise RuntimeError(f"Batch ingestion failed: {bad}")
    pg = db.connect()
    counts = []
    try:
        cur = pg.cursor()
        cur.execute("""SELECT column_name FROM information_schema.columns
                       WHERE table_schema='meta' AND table_name='batch_log'""")
        fields = {r[0] for r in cur.fetchall()}
        end_col = next((c for c in ("finished_at", "ended_at", "completed_at") if c in fields), None)
        dt_expr = f"EXTRACT(EPOCH FROM ({end_col}-started_at))" if end_col and "started_at" in fields else "NULL"
        for domain, record in ready["files"].items():
            if domain == "iot":
                continue
            cur.execute(f"""SELECT rows_read,rows_valid,rows_rejected,rows_duplicate,
                                  {dt_expr}
                           FROM meta.batch_log
                           WHERE source_file=%s AND status='SUCCESS'
                           ORDER BY batch_id DESC LIMIT 1""", (record["file"],))
            row = cur.fetchone()
            if row is None:
                raise ValueError(f"No successful batch metadata for {record['file']}")
            read, valid, rejected, duplicates, seconds = row
            if read != record["rows"]:
                raise ValueError(f"Manifest and ingested count differ: {record['file']}")
            quality = 100.0 * (read - (rejected or 0)) / max(read, 1)
            if quality < settings.RULES["dq_min_quality_pct"]:
                raise ValueError(f"Quality gate failed for {record['file']}: {quality}")
            counts.append({"domain": domain, "file": record["file"], "read": read,
                           "valid": valid, "rejected": rejected, "duplicate": duplicates,
                           "quality_pct": quality, "load_seconds": seconds})
    finally:
        pg.close()
    return {"files": counts, "rows_read": sum(x["read"] for x in counts),
            "rejected": sum(x["rejected"] or 0 for x in counts)}


def iot_ingest(cycle):
    from transformations.cti_refresh import ingest_cycle
    from ingestion import db
    t0 = now()
    result = ingest_cycle(cycle)
    if result["remaining"] != 0 or result["rejected"] != 0:
        raise ValueError(f"IoT reconciliation failed: {result}")
    pg = db.connect()
    try:
        cur = pg.cursor()
        cur.execute("""SELECT throughput_eps,avg_ingest_latency_s,max_ingest_latency_s
                       FROM meta.stream_log WHERE started_at >= %s::timestamptz
                       ORDER BY started_at DESC LIMIT 1""", (t0,))
        row = cur.fetchone()
        if row:
            result.update(throughput_eps=row[0], avg_ingest_latency_s=row[1], max_ingest_latency_s=row[2])
    finally:
        pg.close()
    return result


def warehouse():
    from transformations import build_warehouse
    return build_warehouse.build(marts=False)


def mart_group(name):
    from transformations import build_warehouse
    files = {
        "sdi": ["00_common_phase1.sql", "10_sales_demand.sql", "11_sdi_serving.sql"],
        "iri": ["00_common.sql", "20_inventory.sql", "21_inventory_serving.sql"],
        "cti": ["00_common.sql", "30_coldchain.sql", "31_cti_serving.sql", "32_cti_reporting.sql"],
    }[name]
    for file in files:
        if not (settings.ROOT / "marts" / file).exists():
            raise FileNotFoundError(file)
    con = duckdb.connect(str(settings.DUCKDB_PATH))
    try:
        con.execute("BEGIN TRANSACTION")
        result = build_warehouse.build_marts(con=con, files=files)
        con.execute("COMMIT")
        return result
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()


def mart_readiness(cycle):
    start, end = month_bounds(cycle)
    con = duckdb.connect(str(settings.DUCKDB_PATH), read_only=True)
    try:
        actual = con.execute("""SELECT
            (SELECT max(sales_ts)::DATE FROM mart.sdi_sales),
            (SELECT max(month_start) FROM mart.hospital_demand_monthly),
            (SELECT max(as_of_date) FROM mart.iri_stock_health),
            (SELECT max(event_ts)::DATE FROM dwh.fact_iot_reading)
        """).fetchone()
        checks = con.execute("""SELECT
            (SELECT count(*) FROM mart.sdi_sales) = (SELECT count(*) FROM dwh.fact_pharmacy_sales),
            (SELECT count(*) FROM mart.sdi_demand) = (SELECT count(*) FROM dwh.fact_hospital_demand),
            abs((SELECT sum(value_cost_usd) FROM mart.iri_stock_health)
              - (SELECT sum(closing_value_cost_usd) FROM dwh.fact_inventory_snapshot
                 WHERE snapshot_date=(SELECT max(as_of_date) FROM mart.iri_stock_health))) < 0.01,
            (SELECT sum(total_readings) FROM mart.cti_hourly_telemetry) = (SELECT count(*) FROM dwh.fact_iot_reading),
            (SELECT count(*) FROM mart.cti_shipments) = (SELECT count(DISTINCT shipment_key) FROM mart.cti_shipments),
            (SELECT count(*) FROM mart.cti_hourly_telemetry WHERE
                 temperature_breach_readings>temperature_assessed_readings OR
                 humidity_breach_readings>humidity_assessed_readings OR
                 total_readings<>valid_readings+suspect_readings)=0
        """).fetchone()
        stage_iot = con.execute("SELECT count(*) FROM dwh.fact_iot_reading").fetchone()[0]
    finally:
        con.close()
    from transformations.cti_refresh import stage_count
    coverage_ok = actual[0] is not None and start <= actual[0] <= end and actual[1] == start and actual[2] == end and actual[3] == end
    return {"ready": bool(coverage_ok and all(checks) and stage_iot == stage_count()),
            "coverage": [str(x) for x in actual], "checks": list(checks),
            "expected_period": [str(start), str(end)]}


def build_enterprise(cycle):
    from analytics.eci_build import build
    quality = mart_readiness(cycle)
    if not quality["ready"]:
        raise ValueError(f"Cross-mart gate failed: {quality}")
    return build()


def publish_all():
    from bi import eci_publish, refresh_serving
    from transformations.cti_refresh import publish_cti
    # Publish enterprise last; the previous serving copy remains until swap.
    general = refresh_serving.publish()
    cti = publish_cti()
    enterprise = eci_publish.publish()
    return {"general": general, "cti": cti, "enterprise": enterprise}


def query_metrics():
    from ingestion import db
    path = settings.DUCKDB_PATH.with_name("pharma_eci_serving.duckdb")
    queries = {
        "inventory_kpis": "SELECT sum(inventory_value_usd),sum(risk_position_flag) FROM mart.eci_current_position",
        "monthly_supply_demand": "SELECT month_start,sum(hospital_consumed_packs),sum(warehouse_received_packs) FROM mart.eci_monthly_performance GROUP BY 1 ORDER BY 1",
        "lot_risk": "SELECT medicine_id,sum(historically_exposed_stock_value_usd) FROM mart.eci_lot_risk GROUP BY 1 ORDER BY 2 DESC",
        "priority": "SELECT * FROM mart.eci_replenishment_priority ORDER BY enterprise_priority_rank LIMIT 10",
        "redistribution_candidates": "SELECT * FROM mart.eci_redistribution_opportunity ORDER BY candidate_transfer_packs DESC LIMIT 10",
    }
    results = []
    con = duckdb.connect(str(path), read_only=True)
    pg = db.connect(autocommit=True)
    try:
        cur = pg.cursor()
        for name, sql in queries.items():
            t = perf_counter()
            error = None
            try:
                count = len(con.execute(sql).fetchall())
                status = "OK"
            except Exception as exc:
                status, count, error = "ERROR", 0, str(exc)[:400]
            ms = round((perf_counter() - t) * 1000, 3)
            cur.execute("""INSERT INTO meta.query_log
                 (dashboard,query_name,duration_ms,rows_returned,status,error)
                 VALUES (%s,%s,%s,%s,%s,%s)""", ("enterprise_eci",name,ms,count,status,error))
            results.append({"query": name, "status": status, "rows": count, "duration_ms": ms})
            if error:
                raise RuntimeError(error)
        return results
    finally:
        con.close()
        pg.close()


def collect_observability():
    con = duckdb.connect(str(settings.DUCKDB_PATH), read_only=True)
    try:
        facts = {name: con.execute(f"SELECT count(*) FROM dwh.{name}").fetchone()[0]
                 for (name,) in con.execute("""SELECT table_name FROM information_schema.tables
                     WHERE table_schema='dwh' AND table_name LIKE 'fact_%'""").fetchall()}
    finally:
        con.close()
    return {"fact_rows": facts, "warehouse_size_bytes": settings.DUCKDB_PATH.stat().st_size,
            "serving_size_bytes": settings.DUCKDB_PATH.with_name("pharma_eci_serving.duckdb").stat().st_size,
            "queries": query_metrics()}


def finalize(cycle, context):
    # Summary is the commit marker for schedule advancement, written only
    # after successful publication and query validation.
    validation = read_json(EVIDENCE / "eci_validation_latest.json")
    manifest = read_json(source_folder(cycle) / "manifest.json")
    tasks = [read_json(path) for path in sorted(run_folder(context["run_id"]).glob("*.json"))]
    summary = {"status": "PASS", "cycle": cycle, "run_id": context["run_id"],
               "completed_utc": now(), "manifest": manifest, "tasks": tasks,
               "enterprise": validation}
    write_json(EVIDENCE / f"cycle_{cycle:02d}_summary.json", summary)
    return {"cycle": cycle, "status": "PASS", "period": validation["period"], "kpis": validation["kpis"]}
