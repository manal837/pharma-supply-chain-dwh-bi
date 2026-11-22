"""Environment-driven settings. No credentials are hard-coded."""
import os
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]


def _p(name, default):
    p = Path(os.environ.get(name, default))
    return p if p.is_absolute() else (ROOT / p).resolve()

PG_DSN = os.environ.get("PG_DSN", "")
DUCKDB_PATH = _p("DUCKDB_PATH", "data/warehouse/pharma_dw.duckdb")
SERVING_DUCKDB_PATH = _p("SERVING_DUCKDB_PATH", "data/warehouse/pharma_serving.duckdb")
LANDING_DIR = _p("LANDING_DIR", "data/landing")
GENERATED_DIR = _p("GENERATED_DIR", "data/generated")
REFERENCE_DIR = _p("REFERENCE_DIR", "data/reference")
RAW_DIR = _p("RAW_DIR", "data/raw")
SQL_DIR = ROOT / "analytics" / "sql"
WH_SQL_DIR = ROOT / "warehouse"

with open(ROOT / "config" / "business_rules.yaml") as f:
    RULES = yaml.safe_load(f)
