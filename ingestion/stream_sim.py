"""Simulated IoT streaming: replay a day/month of readings as time-ordered micro-batches.

Each micro-batch is validated and loaded like any other file (trigger='stream'); per-run throughput and
ingestion latency are written to meta.stream_log for the observability dashboard.
"""
import time
from pathlib import Path
import numpy as np
import pandas as pd
from config import settings
from ingestion import db, loader


def replay(csv_path, micro_batches=24, sleep_s=0.0, tag=None):
    df = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    df["_ing"] = pd.to_datetime(df.IngestionTimestampUTC.str.replace("Z", "", regex=False))
    df = df.sort_values("_ing").reset_index(drop=True)
    parts = [df.iloc[ix] for ix in np.array_split(np.arange(len(df)), micro_batches)]
    tag = tag or str(int(time.time()))
    outdir = settings.LANDING_DIR / "stream"; outdir.mkdir(parents=True, exist_ok=True)
    t_start = time.time(); started = pd.Timestamp.now(tz="UTC")
    tot = dict(loaded=0, rejected=0, dup=0, read=0, failed=0)
    lat = []
    for i, p in enumerate(parts):
        if p.empty:
            continue
        f = outdir / f"07_iot_streaming_data_stream_{tag}_{i:03d}.csv"
        p.drop(columns="_ing").to_csv(f, index=False)
        t0 = time.time()
        r = loader.load_file(f, "iot", trigger="stream")
        lat.append(time.time() - t0)                          # arrival -> queryable in the ODS (pipeline latency)
        if r["status"] != "SUCCESS":
            tot["failed"] += 1; continue
        tot["loaded"] += r["valid"]; tot["rejected"] += r["rejected"]; tot["dup"] += r["dup"]; tot["read"] += r["read"]
        f.unlink()
        if sleep_s:
            time.sleep(sleep_s)
    dur = time.time() - t_start
    src_lat = pd.to_numeric(df.DataLatencySeconds, errors="coerce")
    c = db.connect(autocommit=True); cur = c.cursor()
    cur.execute("""INSERT INTO meta.stream_log(started_at,ended_at,micro_batches,events_in,events_loaded,events_rejected,events_duplicate,
                   throughput_eps,avg_ingest_latency_s,max_ingest_latency_s) VALUES(%s,now(),%s,%s,%s,%s,%s,%s,%s,%s)""",
                (started.to_pydatetime(), micro_batches, len(df), tot["loaded"], tot["rejected"], tot["dup"], tot["read"] / max(dur, 1e-6),
                 float(np.mean(lat)) if lat else None, float(np.max(lat)) if lat else None))
    c.close()
    return dict(events=len(df), seconds=round(dur, 2), throughput_eps=round(len(df) / max(dur, 1e-6)), source_latency_p50_s=float(src_lat.median()),
                source_latency_max_s=float(src_lat.max()), **tot)
