"""Landing-zone file watcher (polling; no OS-specific dependencies).

scan_once(): find new files, wait until their size is stable, load parents before children, then move them to
_processed/ (or _failed/). Re-dropping an identical file is harmless (sha256 registry) -> SKIPPED_DUPLICATE_FILE.
"""
import shutil, sys, time
from pathlib import Path
from config import settings
from config.data_dictionary import LOAD_ORDER
from ingestion import loader

IGNORE_DIRS = {"_processed", "_failed"}


def _stable(p, wait=0.2):
    s1 = p.stat().st_size; time.sleep(wait); return s1 == p.stat().st_size


def scan_once(landing=None, move=True):
    landing = Path(landing or settings.LANDING_DIR)
    files = [p for p in landing.rglob("*") if p.is_file() and p.suffix.lower() in (".csv", ".xlsx")
             and not (set(p.relative_to(landing).parts) & IGNORE_DIRS)]
    order = {d: i for i, d in enumerate(LOAD_ORDER)}
    results = []
    for p in sorted(files, key=lambda f: (order.get(loader.detect_domain(f), 99), f.name)):
        if not _stable(p):
            continue
        r = loader.load_file(p, trigger="watcher")
        results.append(r)
        if move:
            dest = landing / ("_processed" if r["status"] in ("SUCCESS", "SKIPPED_DUPLICATE_FILE") else "_failed")
            dest.mkdir(exist_ok=True)
            shutil.move(str(p), str(dest / f"{r['batch_id']:06d}_{p.name}"))
    return results


def watch(interval=10):
    print(f"watching {settings.LANDING_DIR} every {interval}s (Ctrl-C to stop)")
    while True:
        for r in scan_once():
            print({k: r.get(k) for k in ("domain", "file", "status", "read", "valid", "rejected")})
        time.sleep(interval)


if __name__ == "__main__":
    watch(int(sys.argv[1]) if len(sys.argv) > 1 else 10)
