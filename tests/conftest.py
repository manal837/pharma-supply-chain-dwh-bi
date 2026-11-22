import os, sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
RAW = Path(os.environ.get("RAW_DIR", "/mnt/user-data/uploads"))


def pytest_configure(config):
    config.addinivalue_line("markers", "db: needs PostgreSQL (PG_DSN) - uses an isolated test schema set")
    config.addinivalue_line("markers", "dwh: needs a built DuckDB warehouse")


@pytest.fixture(scope="session")
def raw_dir():
    if not (RAW / "01_master_data.csv").exists():
        pytest.skip("source CSVs not available")
    return RAW
