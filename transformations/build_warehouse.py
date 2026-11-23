"""Incremental PostgreSQL stg -> DuckDB warehouse build (dimensions + facts).

 1. For each domain, copy only stg rows with _batch_id > watermark into DuckDB etl.<domain> (via COPY, no pandas)
 2. Run dimension then fact SQL (idempotent: NOT EXISTS / INSERT OR IGNORE)
 3. Reconcile: every etl row must exist in its fact (inner joins must not silently drop rows)
 4. Advance watermarks only after steps 2-3 succeed
"""
import tempfile, os, time
import duckdb
from config import settings
from config.data_dictionary import DICT, LOAD_ORDER, stg_columns
from ingestion import db

DUCK_T = {"T": "VARCHAR", "I": "BIGINT", "F": "DOUBLE", "D": "DATE", "DM": "DATE", "TS": "TIMESTAMP"}
FACT_BK = {  # domain -> (etl key expr, fact table, fact key col)
    "sales": ("SalesTransactionID", "dwh.fact_pharmacy_sales", "sales_transaction_id"),
    "hospital": ("HospitalDemandRecordID", "dwh.fact_hospital_demand", "hospital_demand_record_id"),
    "manufacturing": ("ManufacturingOrderID", "dwh.fact_manufacturing", "manufacturing_order_id"),
    "delivery": ("ShipmentID || '-' || ShipmentLineNumber", "dwh.fact_manufacturer_delivery", "delivery_line_id"),
    "warehouse": ("InventorySnapshotID", "dwh.fact_inventory_snapshot", "inventory_snapshot_id"),
    "iot": ("SensorReadingID", "dwh.fact_iot_reading", "sensor_reading_id"),
}


def duck():
    settings.DUCKDB_PATH.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(settings.DUCKDB_PATH))


def run_sql_file(con, path, params=None):
    text = path.read_text()
    for k, v in (params or {}).items():
        text = text.replace("${%s}" % k, str(v))
    stmts, cur = [], []
    for line in text.splitlines():
        if line.strip().startswith("--") and not cur:
            continue
        cur.append(line)
        if line.rstrip().endswith(";"):
            stmts.append("\n".join(cur)); cur = []
    for s in stmts:
        try:
            con.execute(s)
        except Exception as e:
            raise RuntimeError(f"{path.name}: {e}\n--- statement ---\n{s[:400]}") from e


def mart_params():
    r = settings.RULES
    b1, b2, b3, b4 = r["expiry_buckets_days"]
    return {"shock_g": r["shock_threshold_g"], "fast_pct": r["fast_mover_percentile"], "slow_pct": r["slow_mover_percentile"],
            "doi_window": r["doi_window_days"], "active_window": r["active_pair_window_days"], "doi_window_m1": r["doi_window_days"] - 1, "crit": r["stockout_doi_critical_factor"],
            "atrisk": r["stockout_doi_at_risk_factor"], "over": r["overstock_doi_factor"], "b1": b1, "b2": b2, "b3": b3, "b4": b4,
            "int_ship": r["iot_interval_minutes"]["Shipment"], "int_wh": r["iot_interval_minutes"]["WarehouseZone"], "b1_1": b1 + 1, "b2_1": b2 + 1, "b3_1": b3 + 1}


MART_FILES = ["00_common.sql", "10_sales_demand.sql", "20_inventory.sql", "30_coldchain.sql", "40_enterprise.sql"]


def build_marts(con=None, files=None):
    own = con is None
    con = con or duck()
    t = {}
    for f in (files or MART_FILES):
        p = settings.ROOT / "marts" / f
        if p.exists():
            t0 = time.time(); run_sql_file(con, p, mart_params()); t[f] = round(time.time() - t0, 2)
    if own:
        con.close()
    return t


def extract(con, pg, domains):
    """Copy new stg rows to DuckDB etl.<domain>. Returns {domain: max_batch_id or None}."""
    cur = pg.cursor()
    out = {}
    con.execute("CREATE SCHEMA IF NOT EXISTS etl")
    for d in domains:
        wm = con.execute("SELECT coalesce(max(last_batch_id),0) FROM etl.watermark WHERE domain=?", [d]).fetchone()[0]
        cols = stg_columns(d)
        collist = ", ".join(f'"{c["column"]}"' for c in cols) + ", _batch_id"
        with tempfile.NamedTemporaryFile("wb+", suffix=".csv", delete=False) as tf:
            cur.copy_expert(f"COPY (SELECT {collist} FROM stg.{d} WHERE _batch_id > {wm}) TO STDOUT WITH (FORMAT csv, HEADER true)", tf)
            path = tf.name
        types = ", ".join(f"'{c['column']}': '{DUCK_T[c['type']]}'" for c in cols) + ", '_batch_id': 'INTEGER'"
        con.execute(f"CREATE OR REPLACE TABLE etl.{d} AS SELECT * FROM read_csv('{path}', header=true, columns={{{types}}}, nullstr='')")
        os.unlink(path)
        out[d] = con.execute(f"SELECT max(_batch_id) FROM etl.{d}").fetchone()[0]
    return out


def build(domains=None, full=False, marts=True):
    domains = domains or LOAD_ORDER
    t0 = time.time()
    pg = db.connect()
    con = duck()
    run_sql_file(con, settings.WH_SQL_DIR / "ddl.sql")
    if full:
        con.execute("DELETE FROM etl.watermark")
    con.execute("CREATE SCHEMA IF NOT EXISTS ref")
    gln = settings.REFERENCE_DIR / "pharmacy_gln.csv"
    con.execute(f"CREATE OR REPLACE TABLE ref.pharmacy_gln AS SELECT * FROM read_csv('{gln}', header=true, all_varchar=true)")
    wm = extract(con, pg, domains)
    pg.close()
    rows_new = {d: con.execute(f"SELECT count(*) FROM etl.{d}").fetchone()[0] for d in domains}
    params = {"shock_g": settings.RULES["shock_threshold_g"]}
    run_sql_file(con, settings.WH_SQL_DIR / "load_dims.sql", params)
    run_sql_file(con, settings.WH_SQL_DIR / "load_facts.sql", params)
    # reconciliation: nothing silently dropped by joins
    problems = []
    for d, (key, fact, fkey) in FACT_BK.items():
        if d in domains:
            miss = con.execute(f"SELECT count(*) FROM etl.{d} e WHERE NOT EXISTS (SELECT 1 FROM {fact} f WHERE f.{fkey} = ({key}))").fetchone()[0]
            if miss:
                problems.append(f"{d}: {miss} staged rows missing from {fact}")
    if problems:
        raise RuntimeError("Reconciliation failed: " + "; ".join(problems))
    for d, b in wm.items():
        if b is not None:
            con.execute("INSERT OR REPLACE INTO etl.watermark VALUES (?,?)", [d, int(b)])
    mart_t = build_marts(con) if marts else {}
    con.close()
    return dict(rows_staged=rows_new, mart_seconds=mart_t, seconds=round(time.time() - t0, 1))


if __name__ == "__main__":
    import json, sys
    print(json.dumps(build(full="--full" in sys.argv), indent=1))
