"""Accelerated calendar-month simulation with a dependency-safe parallel phase."""
import copy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from threading import current_thread
from time import perf_counter
import json
import shutil
import tempfile

import numpy as np

from config import settings
from config.data_dictionary import DICT, raw_columns
from data_generation.generator import Gen


def _stamp():
    return datetime.now(timezone.utc).isoformat()


def _measure(domain, fn):
    started, t = _stamp(), perf_counter()
    frame = fn()
    return frame, {
        "domain": domain, "thread": current_thread().name,
        "started_utc": started, "finished_utc": _stamp(),
        "seconds": round(perf_counter() - t, 3),
        "rows": 0 if frame is None else len(frame),
    }


def _independent_branch(parent, domain, branch_id):
    worker = copy.copy(parent)
    worker.rng = np.random.default_rng(
        np.random.SeedSequence([parent.manifest["seed"], parent.cycle, branch_id])
    )
    worker.ctr = parent.ctr.copy()
    worker.manifest = copy.deepcopy(parent.manifest)
    scenario_count = len(worker.manifest["scenarios"])
    if domain == "iot":
        # IoT mutates the history frame; isolate it from the other threads.
        worker.iot = parent.iot.copy(deep=True)
        if getattr(parent, "incident_ship", None):
            worker.incident_manifest = next(
                s for s in worker.manifest["scenarios"]
                if s.get("shipment") == parent.incident_ship
                and s.get("type") == "injected_transit_temperature_excursion"
            )
    frame, metrics = _measure(domain, getattr(worker, f"gen_{domain}"))
    return domain, frame, metrics, worker.manifest["scenarios"][scenario_count:], (
        getattr(worker, "incident_manifest", None) if domain == "iot" else None
    )


def generate(cycle, seed=42):
    cycle = int(cycle)
    out = settings.GENERATED_DIR / f"cycle_{cycle:02d}"
    manifest_file = out / "manifest.json"
    if manifest_file.exists():
        return json.loads(manifest_file.read_text(encoding="utf-8-sig"))
    if out.exists():
        raise RuntimeError(f"Incomplete existing cycle: {out}. Inspect before retry.")
    for earlier in range(1, cycle):
        if not (settings.GENERATED_DIR / f"cycle_{earlier:02d}" / "manifest.json").exists():
            raise RuntimeError(f"Missing earlier generated cycle {earlier}")
    settings.GENERATED_DIR.mkdir(parents=True, exist_ok=True)
    initial = Gen(cycle, seed=seed)
    frames, metrics = {}, []
    # These domains share batch and lot identifiers, so order matters.
    for domain in ("master", "manufacturing", "delivery", "warehouse"):
        frame, info = _measure(domain, getattr(initial, f"gen_{domain}"))
        if frame is not None:
            frames[domain] = frame
        metrics.append(info)
    # The terminal branches read the completed parents. Random states and
    # counters are separate, so thread timing cannot alter the generated data.
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="pharma-source") as executor:
        futures = [
            executor.submit(_independent_branch, initial, domain, i)
            for i, domain in enumerate(("hospital", "sales", "iot"), start=1)
        ]
        completed = [future.result() for future in futures]
    for domain, frame, info, scenarios, incident in completed:
        frames[domain] = frame
        metrics.append(info)
        initial.manifest["scenarios"].extend(scenarios)
        if incident:
            for scenario in initial.manifest["scenarios"]:
                if scenario.get("type") == incident.get("type") and scenario.get("shipment") == incident.get("shipment"):
                    scenario.update(incident)
    manifest = initial.manifest
    manifest["generator_mode"] = "dependency_ordered_then_parallel_synthesis"
    manifest["simulation"] = "accelerated_calendar_month"
    manifest["max_parallel_workers"] = 3
    manifest["workers"] = metrics
    temp = Path(tempfile.mkdtemp(prefix=f".eci_cycle_{cycle:02d}_", dir=settings.GENERATED_DIR))
    try:
        for domain, frame in frames.items():
            stem = Path(DICT[domain]["file"]).stem
            frame[raw_columns(domain)].to_csv(temp / f"{stem}_cycle{cycle:02d}.csv", index=False)
            manifest["rows"][domain] = int(len(frame))
        (temp / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
        temp.rename(out)
    except Exception:
        shutil.rmtree(temp, ignore_errors=True)
        raise
    return manifest


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--cycle", type=int, required=True)
    args = parser.parse_args()
    print(json.dumps(generate(args.cycle), indent=2, default=str))
