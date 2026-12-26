"""Production MA calls may only decrease outside the mux driver boundary."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
# The host extraction moves every Managed Agents call into the mux drivers.
MAX_OUTSIDE_DRIVERS = 0
SPEC = importlib.util.spec_from_file_location("ma_inventory", ROOT / "scripts/ma_inventory.py")
assert SPEC is not None and SPEC.loader is not None
inventory = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(inventory)


def test_ma_call_ratchet() -> None:
    # The ratchet reads production calls only, and a call spells `.beta.`: parse just those files.
    current = inventory.scan(ROOT, categories={"production"}, prefilter=True)
    assert not current["parse_errors"], f"MA inventory has parse errors: {current['parse_errors']}"
    baseline = json.loads(inventory.BASELINE.read_text())
    assert inventory.BASELINE.stat().st_size <= 500 * 1024, (
        "The complete MA baseline must fit the shared 500 KiB new-file gate. "
        "Regenerate with: uv run python scripts/ma_inventory.py --output scripts/ma_inventory.json."
    )
    assert not baseline["parse_errors"]
    ceiling = len(inventory.outside_driver_calls(baseline))
    assert ceiling <= MAX_OUTSIDE_DRIVERS, (
        f"Checked-in MA baseline grew above its fixed ceiling: {ceiling} > {MAX_OUTSIDE_DRIVERS}. "
        "Regenerating JSON must never raise the ceiling. Lower the literal alongside extraction."
    )
    calls = inventory.outside_driver_calls(current)
    assert len(calls) <= ceiling, (
        f"Production MA calls outside packages/mux/mux/drivers grew: {len(calls)} > {ceiling}. "
        "Move calls into a driver. After removing calls, regenerate and commit the LOWER baseline "
        "with: uv run python scripts/ma_inventory.py --output scripts/ma_inventory.json. "
        "Never raise the count.\n"
        + "\n".join(f"{call['file']}:{call['line']} {call['resource']}" for call in calls)
    )


def test_inventory_boundaries(tmp_path: Path) -> None:
    paths = {
        "packages/core/daimon/core/turn.py": "client.beta.sessions.events.list(session_id)",
        "packages/mux/mux/drivers/anthropic/turn.py": "client.beta.sessions.create()",
        "packages/core/tests/test_turn.py": "client.beta.sessions.create()",
        "packages/testing/daimon/testing/ma.py": "client.beta.agents.create()",
        "scripts/probe.py": "client.beta.environments.create()",
        "probes/read/agents.py": "client.beta.agents.list()",
        "packages/core/daimon/core/thread_naming.py": "client.messages.create()",
        ".venv/vendor.py": "client.beta.sessions.create()",
        "defaults/plugin-seed/vendor.py": "client.beta.sessions.create()",
    }
    for name, source in paths.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source + "\n")
    result = inventory.scan(tmp_path)
    assert result["files_scanned"] == 7
    assert len(result["calls"]) == 6
    assert [call["file"] for call in inventory.outside_driver_calls(result)] == [
        "packages/core/daimon/core/turn.py"
    ]
    assert inventory.serialize(result) == inventory.serialize(inventory.scan(tmp_path))


def test_inventory_reports_unparseable_source(tmp_path: Path) -> None:
    (tmp_path / "broken.py").write_text("async def broken(:\n")
    result = inventory.scan(tmp_path)
    assert result["parse_errors"][0][0] == "broken.py"


def test_production_only_scan_matches_the_full_scan_and_still_reports_parse_errors(
    tmp_path: Path,
) -> None:
    files = {
        "packages/core/daimon/core/turn.py": "client.beta.sessions.events.list(session_id)\n",
        "packages/core/daimon/core/plain.py": "x = 1\n",
        "packages/core/daimon/core/imports.py": "from anthropic import AsyncAnthropic\n",
        "packages/mux/mux/drivers/anthropic/turn.py": "client.beta.sessions.create()\n",
        "packages/core/tests/test_turn.py": "client.beta.sessions.create()\n",
        "scripts/probe.py": "client.beta.environments.create()\n",
        # Syntax errors: the one that mentions `beta` must still surface, in production only.
        "packages/core/daimon/core/broken_beta.py": "client.beta.agents.create(:\n",
        "packages/core/tests/test_broken.py": "client.beta.agents.create(:\n",
    }
    for name, source in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source)
    full = inventory.scan(tmp_path)
    fast = inventory.scan(tmp_path, categories={"production"}, prefilter=True)
    production = [call for call in full["calls"] if call["category"] == "production"]
    assert fast["calls"] == production and len(production) == 2
    assert inventory.outside_driver_calls(fast) == inventory.outside_driver_calls(full)
    assert [name for name, _ in fast["parse_errors"]] == [
        "packages/core/daimon/core/broken_beta.py"
    ]


@pytest.mark.parametrize("resource", sorted(inventory.RESOURCES))
def test_inventory_managed_agent_resources(tmp_path: Path, resource: str) -> None:
    (tmp_path / "caller.py").write_text(f"await client.beta.{resource}.retrieve('id')\n")
    result = inventory.scan(tmp_path)
    assert len(inventory.outside_driver_calls(result)) == 1
