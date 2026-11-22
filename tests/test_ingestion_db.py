"""Integration tests for the ODS loader against a REAL PostgreSQL (PG_DSN). Uses unique synthetic keys; cleans up after itself."""
import json, os, shutil
from pathlib import Path
import pandas as pd
import pytest
from ingestion import db, loader, reprocess

pytestmark = [pytest.mark.db, pytest.mark.skipif(not os.environ.get("PG_DSN"), reason="PG_DSN not set")]


@pytest.fixture(scope="module")
def pg():
    db.init_db()
    c = db.connect(autocommit=True)
    yield c
    c.close()


def q(c, sql, *a):
    cur = c.cursor(); cur.execute(sql, a or None); return cur.fetchall()


def test_reload_same_file_is_skipped_and_new_rows_rejected_and_quarantined(pg, tmp_path, raw_dir):
    base = pd.read_csv(raw_dir / "06_hospital_demand_data.csv", dtype=str, keep_default_na=False, nrows=6)
    base["HospitalDemandRecordID"] = [f"HDEM-T{i:07d}" for i in range(6)]
    base.loc[0, "MedicineID"] = "MED999"                 # unknown medicine  -> quarantine
    base.loc[1, "ConsumedQuantityPacks"] = "-9"           # negative quantity -> quarantine
    f = tmp_path / "06_hospital_demand_data_test.csv"; base.to_csv(f, index=False)
    for t in ("raw", "stg"):
        pg.cursor().execute(f"DELETE FROM {t}.hospital WHERE \"HospitalDemandRecordID\" LIKE 'HDEM-T%'")
    r1 = loader.load_file(f, "hospital", "test")
    assert r1["status"] == "SUCCESS" and r1["valid"] + r1["rejected"] == 6 and r1["rejected"] == 2
    assert q(pg, "SELECT count(*) FROM raw.hospital WHERE \"HospitalDemandRecordID\" LIKE 'HDEM-T%'")[0][0] == 6      # raw keeps EVERYTHING
    assert q(pg, "SELECT count(*) FROM stg.hospital WHERE \"HospitalDemandRecordID\" LIKE 'HDEM-T%'")[0][0] == 4
    reasons = {r[0] for r in q(pg, "SELECT primary_reason FROM quarantine.rejected_records WHERE business_key LIKE 'HDEM-T%'")}
    assert {"UNKNOWN_MEDICINE", "NEGATIVE_QUANTITY"} <= reasons
    r2 = loader.load_file(f, "hospital", "test")                                                                        # same file again
    assert r2["status"] == "SKIPPED_DUPLICATE_FILE"
    assert q(pg, "SELECT count(*) FROM stg.hospital WHERE \"HospitalDemandRecordID\" LIKE 'HDEM-T%'")[0][0] == 4


def test_changed_record_with_same_key_is_quarantined_as_duplicate_key(pg, tmp_path, raw_dir):
    d = pd.read_csv(raw_dir / "06_hospital_demand_data.csv", dtype=str, keep_default_na=False, nrows=1)
    d["HospitalDemandRecordID"] = "HDEM-T0000002"                    # already loaded (valid) by the previous test
    d["ConsumedQuantityPacks"] = "12345"                              # different content, same business key
    f = tmp_path / "06_hospital_demand_data_test2.csv"; d.to_csv(f, index=False)
    r = loader.load_file(f, "hospital", "test")
    assert r["rejected"] == 1 and q(pg, "SELECT primary_reason FROM quarantine.rejected_records WHERE business_key='HDEM-T0000002'")[0][0] == "DUPLICATE_BUSINESS_KEY"


def test_schema_mismatch_fails_atomically(pg, tmp_path):
    f = tmp_path / "06_hospital_demand_data_bad.csv"
    pd.DataFrame({"foo": [1], "bar": [2]}).to_csv(f, index=False)
    before = q(pg, "SELECT count(*) FROM raw.hospital")[0][0]
    r = loader.load_file(f, "hospital", "test")
    assert r["status"] == "FAILED" and "Missing columns" in r["error"]
    assert q(pg, "SELECT count(*) FROM raw.hospital")[0][0] == before             # nothing persisted
    assert q(pg, "SELECT status FROM meta.batch_log WHERE batch_id=%s", r["batch_id"])[0][0] == "FAILED"


def test_reprocess_resolves_after_cause_is_fixed(pg):
    rows = q(pg, "SELECT record_hash FROM quarantine.rejected_records WHERE business_key='HDEM-T0000000' AND status='OPEN'")
    assert rows
    h = rows[0][0]
    out = reprocess.reprocess("hospital", corrections={h: {"MedicineID": "MED001"}})                         # documented manual correction
    assert out["resolved"] >= 1
    st, note = q(pg, "SELECT status, resolution_note FROM quarantine.rejected_records WHERE business_key='HDEM-T0000000'")[0]
    assert st == "RESOLVED" and "MED001" in note
    assert q(pg, "SELECT count(*) FROM stg.hospital WHERE \"HospitalDemandRecordID\"='HDEM-T0000000'")[0][0] == 1


def test_cleanup(pg):
    for t in ("raw", "stg"):
        pg.cursor().execute(f"DELETE FROM {t}.hospital WHERE \"HospitalDemandRecordID\" LIKE 'HDEM-T%'")
    pg.cursor().execute("DELETE FROM quarantine.rejected_records WHERE business_key LIKE 'HDEM-T%'")
    cur = pg.cursor()
    cur.execute("SELECT batch_id FROM meta.batch_log WHERE trigger IN ('test','reprocess')")
    ids = [r[0] for r in cur.fetchall()] or [-1]
    for t in ("meta.dq_results", "meta.dq_missing"):
        cur.execute(f"DELETE FROM {t} WHERE batch_id = ANY(%s)", (ids,))
    cur.execute("DELETE FROM meta.batch_log WHERE batch_id = ANY(%s)", (ids,))
    pg.cursor().execute("DELETE FROM meta.file_registry WHERE source_file LIKE '06_hospital_demand_data_test%' OR source_file LIKE '06_hospital_demand_data_bad%'")
