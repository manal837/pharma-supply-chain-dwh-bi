import json
import os
import time
from datetime import datetime, timezone

import duckdb
import numpy as np
import pandas as pd

from config import settings
from ingestion import db, loader
from transformations import build_warehouse

CTI_PATH = settings.SERVING_DUCKDB_PATH.with_name(
    "pharma_cti_serving.duckdb"
)

MART_FILES = [
    "00_common.sql",
    "30_coldchain.sql",
    "31_cti_serving.sql",
    "32_cti_reporting.sql"
]


def staged_ids(ids):
    con = db.connect()
    try:
        cur = con.cursor()
        cur.execute(
            'SELECT "SensorReadingID" FROM stg.iot '
            'WHERE "SensorReadingID" = ANY(%s)',
            (list(ids),)
        )
        return {row[0] for row in cur.fetchall()}
    finally:
        con.close()


def ingest_cycle(cycle, max_batches=None):
    folder = settings.GENERATED_DIR / f"cycle_{cycle:02d}"
    files = sorted(folder.glob("07_iot_streaming_data_cycle*.csv"))

    if len(files) != 1:
        raise ValueError(f"Expected one IoT source file in {folder}")

    source = pd.read_csv(
        files[0], dtype=str, keep_default_na=False
    )

    source["_ing"] = pd.to_datetime(
        source.IngestionTimestampUTC.str.replace(
            "Z", "", regex=False
        )
    )

    source = source.sort_values(
        ["_ing", "SensorReadingID"]
    ).reset_index(drop=True)

    ids = source.SensorReadingID.tolist()

    if len(ids) != len(set(ids)):
        raise ValueError("Duplicate source reading IDs")

    present = staged_ids(ids)

    outdir = settings.LANDING_DIR / "stream"
    outdir.mkdir(parents=True, exist_ok=True)

    started = datetime.now(timezone.utc)
    t0 = time.time()
    processed = loaded = rejected = duplicates = events = 0
    latencies = []

    for i, ix in enumerate(
        np.array_split(np.arange(len(source)), 24)
    ):
        part = source.iloc[ix]
        part = part[
            ~part.SensorReadingID.isin(present)
        ]

        if part.empty:
            continue

        if max_batches is not None and processed >= max_batches:
            break

        path = outdir / (
            f"07_iot_streaming_data_stream_cti"
            f"_c{cycle:02d}_{i:03d}.csv"
        )

        part.drop(columns="_ing").to_csv(path, index=False)

        batch_start = time.time()

        result = loader.load_file(
            path, "iot", trigger="stream"
        )

        if result["status"] not in (
            "SUCCESS", "SKIPPED_DUPLICATE_FILE"
        ):
            raise RuntimeError(result)

        batch_ids = set(part.SensorReadingID)
        matched = staged_ids(batch_ids)

        if matched != batch_ids:
            raise RuntimeError(
                f"IoT reconciliation failed for {path.name}"
            )

        present.update(matched)

        processed += 1
        events += len(part)
        loaded += result.get("valid", 0)
        rejected += result.get("rejected", 0)
        duplicates += result.get("dup", 0)

        latencies.append(time.time() - batch_start)

        path.unlink()

    if processed:
        con = db.connect(autocommit=True)

        try:
            cur = con.cursor()

            cur.execute("""
                INSERT INTO meta.stream_log (
                    started_at, ended_at, micro_batches,
                    events_in, events_loaded, events_rejected,
                    events_duplicate, throughput_eps,
                    avg_ingest_latency_s, max_ingest_latency_s
                )
                VALUES (
                    %s, now(), %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
            """, (
                started,
                processed,
                events,
                loaded,
                rejected,
                duplicates,
                events / max(time.time() - t0, 0.001),
                float(np.mean(latencies)),
                max(latencies)
            ))

        finally:
            con.close()

    return {
        "cycle": cycle,
        "source_readings": len(ids),
        "micro_batches": processed,
        "loaded": loaded,
        "rejected": rejected,
        "remaining": len(set(ids) - staged_ids(ids))
    }


def stage_count():
    pg = db.connect()

    try:
        cur = pg.cursor()
        cur.execute("SELECT count(*) FROM stg.iot")
        return cur.fetchone()[0]

    finally:
        pg.close()


def validate_and_build():
    build_result = build_warehouse.build(marts=False)

    con = duckdb.connect(str(settings.DUCKDB_PATH))

    try:
        con.execute("BEGIN TRANSACTION")

        for name in MART_FILES:
            build_warehouse.run_sql_file(
                con,
                settings.ROOT / "marts" / name,
                build_warehouse.mart_params()
            )

        checks = {
            "warehouse_reconciliation": """
                SELECT count(*)
                FROM dwh.fact_iot_reading
            """,
            "hourly_reconciliation": """
                SELECT sum(total_readings)
                FROM mart.cti_hourly_telemetry
            """,
            "excursion_count": """
                SELECT count(*)
                FROM mart.cti_excursions
            """
        }

        results = {
            name: con.execute(sql).fetchone()[0]
            for name, sql in checks.items()
        }

        expected = stage_count()

        assert results["warehouse_reconciliation"] == expected
        assert results["hourly_reconciliation"] == expected

        duplicates = con.execute("""
            SELECT count(*) - count(DISTINCT shipment_key)
            FROM mart.cti_shipments
        """).fetchone()[0]

        assert duplicates == 0

        invalid = con.execute("""
            SELECT count(*)
            FROM mart.cti_hourly_telemetry
            WHERE temperature_breach_readings
                    > temperature_assessed_readings
               OR humidity_breach_readings
                    > humidity_assessed_readings
               OR total_readings
                    <> valid_readings + suspect_readings
        """).fetchone()[0]

        assert invalid == 0

        results["latest_reading"] = str(con.execute("""
            SELECT max(event_ts)
            FROM dwh.fact_iot_reading
        """).fetchone()[0])

        results["exposed_lots"] = con.execute("""
            SELECT count(DISTINCT lot_key)
            FROM mart.cti_exposure_events
            WHERE lot_key > 0
        """).fetchone()[0]

        con.execute("COMMIT")

        results["validation"] = "PASS"

        return results

    except Exception:
        con.execute("ROLLBACK")
        raise

    finally:
        con.close()


def publish_cti():
    tmp = CTI_PATH.with_suffix(".tmp")

    if tmp.exists():
        tmp.unlink()

    tables = {
        "dwh": [
            "dim_date",
            "dim_warehouse",
            "dim_storage_zone",
            "dim_carrier",
            "dim_shipment",
            "dim_device"
        ],
        "mart": [
            "cti_reporting_period",
            "cti_hourly_telemetry",
            "cti_excursions",
            "cti_shipments",
            "cti_medicine_thermal_rules",
            "cti_exposure_events",
            "cti_product_thermal_daily"
        ]
    }

    con = duckdb.connect(str(tmp))

    try:
        src = str(settings.DUCKDB_PATH).replace("'", "''")

        con.execute(
            f"ATTACH '{src}' AS warehouse (READ_ONLY)"
        )

        for schema, names in tables.items():
            con.execute(
                f"CREATE SCHEMA IF NOT EXISTS {schema}"
            )

            for name in names:
                con.execute(f"""
                    CREATE TABLE {schema}.{name} AS
                    SELECT *
                    FROM warehouse.{schema}.{name}
                """)

    finally:
        con.close()

    os.replace(tmp, CTI_PATH)

    return str(CTI_PATH)


def serving_count():
    if not CTI_PATH.exists():
        return -1

    con = duckdb.connect(str(CTI_PATH), read_only=True)

    try:
        return con.execute("""
            SELECT sum(total_readings)
            FROM mart.cti_hourly_telemetry
        """).fetchone()[0]

    finally:
        con.close()


def refresh(cycle=0, mode="auto"):
    ingestion = None

    if mode == "full":
        ingestion = ingest_cycle(cycle)

        if ingestion["remaining"]:
            raise ValueError("Monthly IoT refresh incomplete")

    elif mode == "auto":
        enable = (
            settings.GENERATED_DIR
            / "cti_stream_enabled.flag"
        )

        if not enable.exists():
            return {"status": "scheduled replay disabled"}

        folders = sorted(
            settings.GENERATED_DIR.glob("cycle_*")
        )

        for folder in folders:
            if not list(folder.glob(
                "07_iot_streaming_data_cycle*.csv"
            )):
                continue

            n = int(folder.name.split("_")[1])
            result = ingest_cycle(n, max_batches=1)

            if result["micro_batches"] > 0:
                ingestion = result
                cycle = n
                break

        if ingestion is None and serving_count() == stage_count():
            return {"status": "no pending telemetry"}

    else:
        raise ValueError(f"Unsupported refresh mode: {mode}")

    validation = validate_and_build()
    serving_path = publish_cti()

    evidence = {
        "cycle": cycle,
        "mode": mode,
        "execution_time": datetime.now(timezone.utc).isoformat(),
        "ingestion": ingestion,
        "warehouse": validation,
        "serving": serving_path
    }

    folder = (
        settings.ROOT
        / "documentation"
        / "cold_chain_evidence"
    )

    folder.mkdir(parents=True, exist_ok=True)

    stamp = datetime.now(timezone.utc).strftime(
        "%Y%m%d_%H%M%S"
    )

    path = folder / f"cycle_{cycle:02d}_{stamp}.json"

    path.write_text(
        json.dumps(evidence, indent=2, default=str),
        encoding="utf-8"
    )

    print(json.dumps(evidence, indent=2, default=str))

    return evidence
