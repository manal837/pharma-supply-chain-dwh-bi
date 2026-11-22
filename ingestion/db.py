"""PostgreSQL ODS: connection helper and DDL generated from the data dictionary."""
import psycopg2
from config import settings
from config.data_dictionary import DOMAINS, DICT, columns, stg_columns, TYPE_MAP


def connect(autocommit=False):
    if not settings.PG_DSN:
        raise RuntimeError("PG_DSN environment variable is not set (see .env.example)")
    c = psycopg2.connect(settings.PG_DSN)
    c.autocommit = autocommit
    return c


META_DDL = """
CREATE SCHEMA IF NOT EXISTS raw; CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS quarantine; CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.batch_log(
  batch_id SERIAL PRIMARY KEY, domain TEXT NOT NULL, source_file TEXT, file_sha256 TEXT,
  trigger TEXT, started_at TIMESTAMPTZ DEFAULT now(), finished_at TIMESTAMPTZ, duration_s DOUBLE PRECISION,
  rows_read BIGINT DEFAULT 0, rows_raw_new BIGINT DEFAULT 0, rows_duplicate BIGINT DEFAULT 0,
  rows_valid BIGINT DEFAULT 0, rows_rejected BIGINT DEFAULT 0, rows_warned BIGINT DEFAULT 0,
  status TEXT DEFAULT 'RUNNING', error TEXT);
CREATE TABLE IF NOT EXISTS meta.file_registry(
  domain TEXT, file_sha256 TEXT, source_file TEXT, batch_id INT, loaded_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY(domain, file_sha256));
CREATE TABLE IF NOT EXISTS meta.dq_results(
  batch_id INT, domain TEXT, rule TEXT, severity TEXT, rows_checked BIGINT, rows_failed BIGINT,
  PRIMARY KEY(batch_id, rule));
CREATE TABLE IF NOT EXISTS meta.dq_missing(
  batch_id INT, domain TEXT, column_name TEXT, rows_checked BIGINT, null_count BIGINT,
  PRIMARY KEY(batch_id, column_name));
CREATE TABLE IF NOT EXISTS meta.stream_log(
  run_id SERIAL PRIMARY KEY, started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, micro_batches INT,
  events_in BIGINT, events_loaded BIGINT, events_rejected BIGINT, events_duplicate BIGINT,
  throughput_eps DOUBLE PRECISION, avg_ingest_latency_s DOUBLE PRECISION, max_ingest_latency_s DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS meta.query_log(
  query_id SERIAL PRIMARY KEY, executed_at TIMESTAMPTZ DEFAULT now(), dashboard TEXT, query_name TEXT,
  duration_ms DOUBLE PRECISION, rows_returned BIGINT, status TEXT, error TEXT);
CREATE TABLE IF NOT EXISTS meta.table_stats(
  captured_at TIMESTAMPTZ DEFAULT now(), engine TEXT, schema_name TEXT, table_name TEXT,
  row_count BIGINT, min_date DATE, max_date DATE, size_bytes BIGINT);
CREATE TABLE IF NOT EXISTS meta.refresh_log(
  refresh_id SERIAL PRIMARY KEY, cycle_no INT, stage TEXT, started_at TIMESTAMPTZ DEFAULT now(),
  finished_at TIMESTAMPTZ, status TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS meta.synthetic_manifest(
  cycle_no INT, domain TEXT, record_ids_sample TEXT, rows_generated BIGINT, scenario TEXT,
  generated_at TIMESTAMPTZ DEFAULT now(), seed BIGINT);
CREATE TABLE IF NOT EXISTS meta.kpi_history(cycle_no INT, captured_at TIMESTAMPTZ DEFAULT now(), kpi TEXT, value DOUBLE PRECISION, PRIMARY KEY(cycle_no, kpi));
CREATE TABLE IF NOT EXISTS quarantine.rejected_records(
  id BIGSERIAL PRIMARY KEY, domain TEXT, batch_id INT, record_hash TEXT, business_key TEXT,
  primary_reason TEXT, reasons TEXT[], raw_row JSONB, status TEXT DEFAULT 'OPEN',
  created_at TIMESTAMPTZ DEFAULT now(), resolved_at TIMESTAMPTZ, resolution_note TEXT);
CREATE INDEX IF NOT EXISTS ix_rej_status ON quarantine.rejected_records(domain, status);
"""


def init_db(conn=None):
    own = conn is None
    conn = conn or connect()
    cur = conn.cursor()
    cur.execute(META_DDL)
    for d in DOMAINS:
        cols = columns(d)
        raw = ", ".join(f'"{c["column"]}" TEXT' for c in cols)
        cur.execute(f"""CREATE TABLE IF NOT EXISTS raw.{d}(
            {raw}, _batch_id INT, _source_file TEXT, _source_system TEXT, _row_num BIGINT,
            _ingested_at TIMESTAMPTZ DEFAULT now(), _record_hash TEXT NOT NULL);
            CREATE UNIQUE INDEX IF NOT EXISTS ux_raw_{d}_hash ON raw.{d}(_record_hash);""")
        s = ", ".join(f'"{c["column"]}" {TYPE_MAP[c["type"]]}' for c in stg_columns(d))
        bk = ", ".join(f'"{b}"' for b in DICT[d]["bk"])
        cur.execute(f"""CREATE TABLE IF NOT EXISTS stg.{d}(
            {s}, _batch_id INT, _record_hash TEXT, _dq_status TEXT DEFAULT 'VALID',
            _processed_at TIMESTAMPTZ DEFAULT now());
            CREATE UNIQUE INDEX IF NOT EXISTS ux_stg_{d}_bk ON stg.{d}({bk});
            CREATE INDEX IF NOT EXISTS ix_stg_{d}_batch ON stg.{d}(_batch_id);""")
    conn.commit()
    if own:
        conn.close()
