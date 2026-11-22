"""CLI: python -m ingestion.cli init | load FILE [--domain D] | load-dir DIR"""
import argparse, json
from pathlib import Path
from config.data_dictionary import LOAD_ORDER, DICT
from ingestion import db, loader


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["init", "load", "load-dir"])
    ap.add_argument("target", nargs="?")
    ap.add_argument("--domain")
    a = ap.parse_args()
    if a.cmd == "init":
        db.init_db(); print("ODS schemas and tables ready")
    elif a.cmd == "load":
        print(json.dumps(loader.load_file(a.target, a.domain, "cli"), indent=1, default=str))
    else:
        files = sorted(Path(a.target).glob("*"))
        order = {d: i for i, d in enumerate(LOAD_ORDER)}
        files = [f for f in files if f.suffix.lower() in (".csv", ".xlsx")]
        files.sort(key=lambda f: order[loader.detect_domain(f)])   # parents before children
        for f in files:
            r = loader.load_file(f, trigger="cli")
            print({k: r.get(k) for k in ("domain", "file", "status", "read", "valid", "rejected", "dup", "seconds")})


if __name__ == "__main__":
    main()
