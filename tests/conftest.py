import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


@pytest.fixture(autouse=True)
def _isolated_state(tmp_path, monkeypatch):
    """Each test gets its own downstream ledger so tests cannot interfere."""
    monkeypatch.setenv("DEMO_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("DEMO_CRASH_MODE", "raise")
    yield
