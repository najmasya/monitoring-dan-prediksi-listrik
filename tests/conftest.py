import sys
from pathlib import Path

import pytest

# Pastikan root repository masuk sys.path
ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


@pytest.fixture(autouse=True)
def disable_api_auth_by_default(monkeypatch):
    monkeypatch.setenv("API_AUTH_ENABLED", "false")
