"""Publish a read-only serving copy of the warehouse for BI tools (DuckDB allows one writer; BI reads this copy).
The copy is written to a temp file and swapped in with os.replace, so dashboards never see a half-written database."""
import os, shutil, time
import duckdb
from config import settings


def publish():
    src, dst = settings.DUCKDB_PATH, settings.SERVING_DUCKDB_PATH
    tmp = dst.with_suffix(".tmp")
    if tmp.exists():
        tmp.unlink()
    t0 = time.time()
    con = duckdb.connect()
    con.execute(f"ATTACH '{src}' AS src (READ_ONLY)")
    con.execute(f"ATTACH '{tmp}' AS serving")
    for sch in ("dwh", "mart", "ref"):
        con.execute(f"CREATE SCHEMA IF NOT EXISTS serving.{sch}")
        for (t,) in con.execute("SELECT table_name FROM information_schema.tables WHERE table_catalog='src' AND table_schema=? AND table_type IN ('BASE TABLE','VIEW')", [sch]).fetchall():
            con.execute(f"CREATE TABLE serving.{sch}.{t} AS SELECT * FROM src.{sch}.{t}")
    con.execute("DETACH serving")
    con.close()
    os.replace(tmp, dst)
    return dict(path=str(dst), size_mb=round(dst.stat().st_size / 1e6, 1), seconds=round(time.time() - t0, 1))


if __name__ == "__main__":
    print(publish())
