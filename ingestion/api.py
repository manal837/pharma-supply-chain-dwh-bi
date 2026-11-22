"""REST ingestion endpoint (API-based ingestion). Run: uvicorn ingestion.api:app --port 8000

POST /ingest/{domain}   body: JSON list of records using the source column names
Records are written to the landing zone as a CSV (audit trail) and loaded through the same validated loader as files.
"""
import time
from fastapi import FastAPI, HTTPException
import pandas as pd
from config import settings
from config.data_dictionary import DICT, raw_columns
from ingestion import loader

app = FastAPI(title="Pharma supply-chain ingestion API")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/ingest/{domain}")
def ingest(domain: str, records: list[dict]):
    if domain not in DICT:
        raise HTTPException(404, f"unknown domain {domain}")
    if not records:
        raise HTTPException(422, "empty payload")
    cols = raw_columns(domain)
    df = pd.DataFrame(records).astype(str).replace({"None": "", "nan": ""})
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise HTTPException(422, f"missing columns: {missing[:6]}")
    d = settings.LANDING_DIR / "api"; d.mkdir(parents=True, exist_ok=True)
    f = d / f"{Path_stem(domain)}_api_{int(time.time() * 1000)}.csv"
    df[cols].to_csv(f, index=False)
    r = loader.load_file(f, domain, trigger="api")
    return {k: r.get(k) for k in ("batch_id", "status", "read", "raw_new", "dup", "valid", "rejected", "error")}


def Path_stem(domain):
    from pathlib import Path
    return Path(DICT[domain]["file"]).stem
