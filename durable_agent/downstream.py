"""A simulated downstream system (think: a change-management or ticketing API)
plus a small idempotency ledger.

Real downstream APIs that support idempotency keys (payments, provisioning,
ticketing) behave like this: if the same key arrives twice, the second call
returns the original result instead of performing the action again.

The ledger is a JSON file on disk so it survives a worker crash, just as a
real downstream system's database would. It can be pointed elsewhere with the
``DEMO_STATE_DIR`` environment variable (tests use a temporary directory).
"""

import json
import os
import tempfile
from pathlib import Path
from typing import Dict, Tuple


def state_dir() -> Path:
    d = Path(os.environ.get("DEMO_STATE_DIR", ".demo-state"))
    d.mkdir(parents=True, exist_ok=True)
    return d


def _ledger_path() -> Path:
    return state_dir() / "downstream_ledger.json"


def _read() -> Dict[str, str]:
    p = _ledger_path()
    if not p.exists():
        return {}
    return json.loads(p.read_text() or "{}")


def _write(data: Dict[str, str]) -> None:
    # Atomic replace so a crash mid-write cannot corrupt the ledger.
    p = _ledger_path()
    fd, tmp = tempfile.mkstemp(dir=str(p.parent), prefix=".ledger-", suffix=".tmp")
    with os.fdopen(fd, "w") as f:
        json.dump(data, f, indent=2, sort_keys=True)
    os.replace(tmp, p)


def apply_change(idempotency_key: str, action: str) -> Tuple[str, bool]:
    """Apply ``action`` exactly once per ``idempotency_key``.

    Returns ``(downstream_reference, deduplicated)``.
    """
    ledger = _read()
    if idempotency_key in ledger:
        return ledger[idempotency_key], True
    reference = f"CHG-{len(ledger) + 1:04d}"
    ledger[idempotency_key] = reference
    _write(ledger)
    return reference, False


def ledger_entries() -> Dict[str, str]:
    return _read()


def _crash_marker(idempotency_key: str) -> Path:
    safe = idempotency_key.replace("/", "_").replace(":", "_")
    return state_dir() / f"crash-simulated-{safe}.marker"


def should_simulate_crash_once(idempotency_key: str) -> bool:
    """Return True only the first time it is called for a key (persisted)."""
    m = _crash_marker(idempotency_key)
    if m.exists():
        return False
    m.write_text("crashed once\n")
    return True


def reset_state() -> None:
    for p in state_dir().glob("*"):
        if p.is_file():
            p.unlink()


def attempts(name: str) -> list:
    p = state_dir() / f"attempts-{name}.log"
    if not p.exists():
        return []
    return [int(x) for x in p.read_text().split() if x.strip()]
