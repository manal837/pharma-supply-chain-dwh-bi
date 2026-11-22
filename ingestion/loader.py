"""Batch ingestion: file -> raw (verbatim, hashed) -> validate -> stg (typed, valid) / quarantine (rejected).

Guarantees
 * raw keeps every source row exactly as received (all TEXT) - nothing is cleaned in place
 * one transaction per file: either everything lands or nothing does (batch_log records FAILED)
 * idempotent: same file (sha256) is skipped; same row (md5) is never inserted twice into raw;
   a business key already in stg is quarantined as DUPLICATE_BUSINESS_KEY
"""
import hashlib, io, json, time, traceback
from pathlib import Path
import numpy as np
import pandas as pd
from psycopg2.extras import execute_values
from config.data_dictionary import DICT, raw_columns, stg_columns
from ingestion import db, dq

CHUNK = 100_000
NA = r"\N"


class SchemaError(Exception):
    pass


def detect_domain(path):
    name = Path(path).name.lower()
    for d, v in DICT.items():
        if Path(v["file"]).stem.lower() in name:
            return d
    raise ValueError(f"Cannot detect domain from file name: {name}")


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def _xlsx_frame(path, domain):
    from python_calamine import CalamineWorkbook
    wb = CalamineWorkbook.from_path(str(path))
    stem = Path(DICT[domain]["file"]).stem
    sheet = next((s for s in wb.sheet_names if s.strip() == stem), wb.sheet_names[0])
    rows = wb.get_sheet_by_name(sheet).to_python()

    def cell(v):
        if v is None:
            return ""
        if hasattr(v, "isoformat"):
            return v.isoformat()
        if isinstance(v, float) and v.is_integer():
            return str(int(v))
        return str(v)
    return pd.DataFrame([[cell(v) for v in r] for r in rows[1:]], columns=[str(c) for c in rows[0]])


def read_chunks(path, domain):
    p = Path(path)
    if p.suffix.lower() == ".csv":
        yield from pd.read_csv(p, dtype=str, keep_default_na=False, chunksize=CHUNK)
    elif p.suffix.lower() in (".xlsx", ".xlsm"):
        yield _xlsx_frame(p, domain)
    else:
        raise ValueError(f"Unsupported file type {p.suffix}")


def _copy(cur, table, cols, df):
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False, na_rep=NA)
    buf.seek(0)
    collist = ", ".join(f'"{c}"' for c in cols)
    cur.copy_expert(f"COPY {table}({collist}) FROM STDIN WITH (FORMAT csv, NULL '{NA}')", buf)


def _hashes(df, cols):
    joined = df[cols].agg("\x1f".join, axis=1)
    return joined.map(lambda s: hashlib.md5(s.encode("utf-8")).hexdigest())


def build_ctx(cur, domain):
    q = lambda sql: {r[0] for r in (cur.execute(sql) or cur.fetchall())}
    ctx = {}
    if domain != "master":
        ctx["medicines"] = q('SELECT "MedicineID" FROM stg.master')
    if domain in ("delivery", "warehouse", "sales"):
        ctx["batches"] = q('SELECT "ProductionBatchID" FROM stg.manufacturing')
    if domain == "warehouse":
        ctx["delivery_lines"] = q('SELECT "ShipmentID"||\'|\'||"ShipmentLineNumber" FROM stg.delivery')
    if domain == "sales":
        ctx["lots"] = q('SELECT DISTINCT "WarehouseLotID" FROM stg.warehouse')
    if domain == "iot":
        ctx["shipments"] = q('SELECT DISTINCT "ShipmentID" FROM stg.delivery')
    bk = DICT[domain]["bk"]
    expr = "||'|'||".join(f'"{b}"::text' for b in bk)   # dates cast to ISO yyyy-mm-dd: matches dq.business_key
    ctx["existing_bk"] = q(f"SELECT {expr} FROM stg.{domain}")
    return ctx


def load_file(path, domain=None, trigger="manual"):
    path = Path(path)
    domain = domain or detect_domain(path)
    t0 = time.time()
    sha = sha256_file(path)
    log = db.connect(autocommit=True)
    lc = log.cursor()
    lc.execute("SELECT batch_id FROM meta.file_registry WHERE domain=%s AND file_sha256=%s", (domain, sha))
    prev = lc.fetchone()
    lc.execute("INSERT INTO meta.batch_log(domain,source_file,file_sha256,trigger) VALUES(%s,%s,%s,%s) RETURNING batch_id",
               (domain, path.name, sha, trigger))
    batch_id = lc.fetchone()[0]
    if prev:
        lc.execute("UPDATE meta.batch_log SET status='SKIPPED_DUPLICATE_FILE',finished_at=now(),duration_s=%s WHERE batch_id=%s",
                   (time.time() - t0, batch_id))
        log.close()
        return dict(batch_id=batch_id, domain=domain, status="SKIPPED_DUPLICATE_FILE", file=path.name)

    work = db.connect()
    cur = work.cursor()
    rcols, scols = raw_columns(domain), [c["column"] for c in stg_columns(domain)]
    tot = dict(read=0, raw_new=0, dup=0, valid=0, rejected=0, warned=0)
    rule_tot, null_tot = {}, {c: 0 for c in rcols}
    try:
        ctx = build_ctx(cur, domain)
        row_offset = 0
        for chunk in read_chunks(path, domain):
            missing = set(rcols) - set(chunk.columns)
            if missing:
                raise SchemaError(f"Missing columns in {path.name}: {sorted(missing)[:5]}")
            chunk = chunk[rcols].reset_index(drop=True)
            n = len(chunk)
            chunk["_record_hash"] = _hashes(chunk, rcols)
            chunk["_row_num"] = np.arange(row_offset + 1, row_offset + n + 1)
            row_offset += n
            chunk["_batch_id"], chunk["_source_file"], chunk["_source_system"] = batch_id, path.name, f"FILE:{path.suffix[1:].upper()}"
            cur.execute(f"CREATE TEMP TABLE tmp_raw (LIKE raw.{domain} INCLUDING DEFAULTS) ON COMMIT DROP")
            allcols = rcols + ["_batch_id", "_source_file", "_source_system", "_row_num", "_record_hash"]
            _copy(cur, "tmp_raw", allcols, chunk)
            cur.execute(f"""INSERT INTO raw.{domain}({','.join(chr(34)+c+chr(34) for c in allcols)})
                            SELECT {','.join(chr(34)+c+chr(34) for c in allcols)} FROM tmp_raw
                            ON CONFLICT (_record_hash) DO NOTHING RETURNING _record_hash""")
            new_hashes = {r[0] for r in cur.fetchall()}
            cur.execute("DROP TABLE tmp_raw")
            is_new = chunk["_record_hash"].isin(new_hashes) & ~chunk["_record_hash"].duplicated()
            tot["read"] += n
            tot["raw_new"] += int(is_new.sum())
            tot["dup"] += int(n - is_new.sum())
            new = chunk[is_new].reset_index(drop=True)
            if new.empty:
                continue
            typed, reject, reasons, stats, nulls, key = dq.validate(new, domain, ctx)
            for rule, sev, chk, failed in stats:
                a = rule_tot.setdefault(rule, [sev, 0, 0]); a[1] += chk; a[2] += failed
            for c, v in nulls.items():
                null_tot[c] += v
            warned = np.zeros(len(new), dtype=bool)
            for rule, sev, chk, failed in stats:
                pass
            ok = typed[~reject].copy()
            ok["_batch_id"], ok["_record_hash"], ok["_dq_status"] = batch_id, new.loc[~reject, "_record_hash"].values, "VALID"
            if len(ok):
                _copy(cur, f"stg.{domain}", scols + ["_batch_id", "_record_hash", "_dq_status"], ok)
                ctx["existing_bk"].update(key[~reject].tolist())
            if reject.any():
                idx = np.flatnonzero(reject)
                rej = new.iloc[idx]
                rows = [(domain, batch_id, str(h), str(key.iloc[i]), list(reasons[i])[0], list(reasons[i]), json.dumps(r, default=str))
                        for i, h, r in zip(idx, rej["_record_hash"], rej[rcols].to_dict("records"))]
                execute_values(cur, """INSERT INTO quarantine.rejected_records
                    (domain,batch_id,record_hash,business_key,primary_reason,reasons,raw_row) VALUES %s""", rows,
                               template="(%s,%s,%s,%s,%s,%s,%s::jsonb)")
            tot["valid"] += int((~reject).sum())
            tot["rejected"] += int(reject.sum())
        for rule, (sev, chk, failed) in rule_tot.items():
            cur.execute("INSERT INTO meta.dq_results VALUES(%s,%s,%s,%s,%s,%s)", (batch_id, domain, rule, sev, chk, failed))
            if sev == "WARN":
                tot["warned"] += failed
        for c in scols:
            cur.execute("INSERT INTO meta.dq_missing VALUES(%s,%s,%s,%s,%s)", (batch_id, domain, c, tot["raw_new"], null_tot[c]))
        cur.execute("INSERT INTO meta.file_registry(domain,file_sha256,source_file,batch_id) VALUES(%s,%s,%s,%s)",
                    (domain, sha, path.name, batch_id))
        work.commit()
        status, err = "SUCCESS", None
    except Exception as e:
        work.rollback()
        status, err = "FAILED", f"{type(e).__name__}: {e}"
        traceback.print_exc()
    finally:
        work.close()
    dur = time.time() - t0
    lc.execute("""UPDATE meta.batch_log SET finished_at=now(),duration_s=%s,rows_read=%s,rows_raw_new=%s,rows_duplicate=%s,
                  rows_valid=%s,rows_rejected=%s,rows_warned=%s,status=%s,error=%s WHERE batch_id=%s""",
               (dur, tot["read"], tot["raw_new"], tot["dup"], tot["valid"], tot["rejected"], tot["warned"], status, err, batch_id))
    log.close()
    return dict(batch_id=batch_id, domain=domain, status=status, file=path.name, seconds=round(dur, 1), error=err, **tot)
