"""End-to-end refresh orchestration (the same steps the Airflow DAGs run, callable from the CLI).

  python -m transformations.refresh --baseline          # load the original 7 source files
  python -m transformations.refresh --cycle 1           # generate -> ingest -> warehouse -> marts -> serving -> validate
Every stage is logged to meta.refresh_log. Nothing is ever truncated: facts are append-only and every step is idempotent.
"""
import argparse, json, shutil, time
from pathlib import Path
import duckdb
import pandas as pd
from config import settings
from config.data_dictionary import DICT, LOAD_ORDER
from ingestion import db, loader, file_watcher, stream_sim
from transformations import build_warehouse
from bi import refresh_serving
from monitoring import collect_metrics, query_runner


def _log(cycle, stage):
    pg = db.connect(autocommit=True); cur = pg.cursor()
    cur.execute("INSERT INTO meta.refresh_log(cycle_no,stage,status) VALUES(%s,%s,'RUNNING') RETURNING refresh_id", (cycle, stage))
    rid = cur.fetchone()[0]
    def done(status="SUCCESS", detail=""):
        cur.execute("UPDATE meta.refresh_log SET finished_at=now(),status=%s,detail=%s WHERE refresh_id=%s", (status, str(detail)[:1000], rid)); pg.close()
    return done


def stage(cycle, name, fn):
    done = _log(cycle, name); t0 = time.time()
    try:
        r = fn(); done("SUCCESS", json.dumps(r, default=str)[:900] if r is not None else "")
        print(f"[cycle {cycle}] {name}: OK ({time.time() - t0:.1f}s)"); return r
    except Exception as e:
        done("FAILED", repr(e)); raise


def kpi_snapshot(cycle):
    con = duckdb.connect(str(settings.DUCKDB_PATH), read_only=True)
    q = query_runner.parse_queries()["d1_exec.kpi_cards"]
    row = con.execute(q).fetchdf().iloc[0].to_dict()
    extra = {
        "fact_rows_sales": con.execute("SELECT count(*) FROM dwh.fact_pharmacy_sales").fetchone()[0],
        "fact_rows_inventory": con.execute("SELECT count(*) FROM dwh.fact_inventory_snapshot").fetchone()[0],
        "fact_rows_iot": con.execute("SELECT count(*) FROM dwh.fact_iot_reading").fetchone()[0],
        "latest_sales_date_yyyymmdd": con.execute("SELECT max(sales_date_key) FROM dwh.fact_pharmacy_sales").fetchone()[0],
        "net_sales_realized_total_usd": con.execute("SELECT sum(net_sales_realized_usd) FROM dwh.fact_pharmacy_sales").fetchone()[0],
        "transit_temperature_excursions": con.execute("SELECT count(*) FROM mart.fact_excursion WHERE location_type='TRANSIT' AND excursion_type IN ('Temperature','Mixed')").fetchone()[0],
        "dim_medicine_versions": con.execute("SELECT count(*) FROM dwh.dim_medicine").fetchone()[0],
        "dim_hospital_versions": con.execute("SELECT count(*) FROM dwh.dim_hospital WHERE hospital_key>0").fetchone()[0],
    }
    con.close()
    pg = db.connect(autocommit=True); cur = pg.cursor()
    for k, v in {**row, **extra}.items():
        cur.execute("INSERT INTO meta.kpi_history(cycle_no,kpi,value) VALUES(%s,%s,%s) ON CONFLICT (cycle_no,kpi) DO UPDATE SET value=EXCLUDED.value,captured_at=now()", (cycle, k, None if pd.isna(v) else float(v)))
    pg.close()
    return {k: (None if pd.isna(v) else float(v)) for k, v in {**row, **extra}.items()}


def downstream(cycle):
    stage(cycle, "build_warehouse (dims, facts, marts)", build_warehouse.build)
    stage(cycle, "publish_serving_copy", refresh_serving.publish)
    res, errs = stage(cycle, "validate_dashboard_queries", lambda: query_runner.run_all())
    if errs:
        raise RuntimeError(f"dashboard queries failed: {errs}")
    stage(cycle, "collect_metrics", collect_metrics.collect)
    return stage(cycle, "kpi_snapshot", lambda: kpi_snapshot(cycle))


def baseline():
    db.init_db()
    files = [Path(settings.RAW_DIR) / DICT[d]["file"] for d in LOAD_ORDER]
    for f in files:
        r = stage(0, f"ingest_{loader.detect_domain(f)}", lambda f=f: loader.load_file(f, trigger="baseline"))
        if r["status"] not in ("SUCCESS", "SKIPPED_DUPLICATE_FILE"):
            raise RuntimeError(r)
    return downstream(0)


def cycle(n, excel_domains=("hospital",)):
    from data_generation.generator import Gen
    gdir = settings.GENERATED_DIR / f"cycle_{n:02d}"
    if not (gdir / "manifest.json").exists():          # manifest is written last: a partial directory is regenerated
        stage(n, "generate_data", lambda: Gen(n).run())
    land = settings.LANDING_DIR / f"cycle_{n:02d}"; land.mkdir(parents=True, exist_ok=True)
    iot_file = None
    for f in sorted(gdir.glob("*.csv")):
        d = loader.detect_domain(f)
        if d == "iot":
            iot_file = f; continue                                   # IoT goes through the streaming path, not the batch watcher
        if d in excel_domains and n == 2:                            # demonstrate Excel batch ingestion
            pd.read_csv(f, dtype=str, keep_default_na=False).to_excel(land / (f.stem + ".xlsx"), index=False, engine="openpyxl")
        else:
            shutil.copy(f, land / f.name)
    res = stage(n, "batch_ingest (file watcher scan)", lambda: file_watcher.scan_once(land))
    bad = [r for r in res if r["status"] not in ("SUCCESS", "SKIPPED_DUPLICATE_FILE")]
    if bad:
        raise RuntimeError(bad)
    stage(n, "stream_ingest_iot (micro-batches)", lambda: stream_sim.replay(iot_file, micro_batches=24, tag=f"c{n:02d}"))
    return downstream(n)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--baseline", action="store_true"); ap.add_argument("--cycle", type=int)
    a = ap.parse_args()
    out = baseline() if a.baseline else cycle(a.cycle)
    print(json.dumps(out, indent=1, default=str))
