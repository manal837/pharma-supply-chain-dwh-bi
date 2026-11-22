"""Auditable quarantine reprocessing.

Rejected rows are never deleted. When the cause is fixed (e.g. a missing parent record has since arrived) run reprocess(domain):
open quarantined rows are re-validated from their preserved raw JSON; those that now pass are loaded to stg under a new
'reprocess' batch and marked RESOLVED (with batch id + timestamp); the rest stay OPEN. Manual corrections can be supplied as
{record_hash: {column: new_value}} and are written to resolution_note for the audit trail.
"""
import json
import pandas as pd
from ingestion import db, dq, loader
from ingestion.loader import _copy
from config.data_dictionary import raw_columns, stg_columns


def reprocess(domain, corrections=None):
    corrections = corrections or {}
    conn = db.connect(); cur = conn.cursor()
    cur.execute("SELECT id, record_hash, raw_row FROM quarantine.rejected_records WHERE domain=%s AND status='OPEN' ORDER BY id", (domain,))
    rows = cur.fetchall()
    if not rows:
        conn.close(); return dict(domain=domain, reprocessed=0, resolved=0, still_open=0)
    cols = raw_columns(domain)
    recs = []
    for _id, h, raw in rows:
        r = dict(raw) if isinstance(raw, dict) else json.loads(raw)
        r.update(corrections.get(h, {}))
        recs.append({c: ("" if r.get(c) is None else str(r.get(c))) for c in cols})
    df = pd.DataFrame(recs)
    ctx = loader.build_ctx(cur, domain)
    typed, reject, reasons, stats, nulls, key = dq.validate(df, domain, ctx)
    cur.execute("INSERT INTO meta.batch_log(domain,source_file,trigger,status) VALUES(%s,'quarantine_reprocess','reprocess','RUNNING') RETURNING batch_id", (domain,))
    bid = cur.fetchone()[0]
    ok = typed[~reject].copy()
    resolved = 0
    if len(ok):
        hashes = [rows[i][1] for i in range(len(rows)) if not reject[i]]
        ok["_batch_id"], ok["_record_hash"], ok["_dq_status"] = bid, hashes, "VALID_AFTER_REPROCESS"
        _copy(cur, f"stg.{domain}", [c["column"] for c in stg_columns(domain)] + ["_batch_id", "_record_hash", "_dq_status"], ok)
        for i in range(len(rows)):
            if not reject[i]:
                note = "revalidated OK" + (f"; corrected {json.dumps(corrections[rows[i][1]])}" if rows[i][1] in corrections else "")
                cur.execute("UPDATE quarantine.rejected_records SET status='RESOLVED', resolved_at=now(), resolution_note=%s WHERE id=%s", (f"{note}; batch {bid}", rows[i][0]))
                resolved += 1
    cur.execute("UPDATE meta.batch_log SET status='SUCCESS', finished_at=now(), rows_read=%s, rows_valid=%s, rows_rejected=%s WHERE batch_id=%s", (len(rows), resolved, len(rows) - resolved, bid))
    conn.commit(); conn.close()
    return dict(domain=domain, reprocessed=len(rows), resolved=resolved, still_open=len(rows) - resolved, batch_id=bid)
