"""Inventory every managed-session read that can be mistaken for a reuse decision.

Only three entry points start a new turn on an existing conversation. Other
reads below inspect, gate, or resume a turn that already started. A new read
must be classified before it can silently become another continuation path.
"""

from __future__ import annotations

import ast
from pathlib import Path

from daimon.core.session_compat import stale_memory_session

ROOT = Path(__file__).resolve().parents[3]
# File -> decision at this point. "through" means the caller entered one of
# the three turn-start paths before reaching this read.
READS = {
    "packages/core/daimon/core/session_preparation.py": "chat thread: replace",
    "packages/core/daimon/core/headless_runner.py": "workflow/routine: replace",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py": "MCP known owner: replace; unknown owner: refuse",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/hub.py": "inspect only",
    "packages/core/daimon/core/session_seal.py": "inspect inherited seals through chat",
    "packages/core/daimon/core/session_preparation_stages.py": "inspect through chat",
    "packages/core/daimon/core/turn/prepare.py": "enter chat turn-start",
    "packages/core/daimon/core/turn/unattended.py": "gate already-started turn",
    "packages/core/daimon/core/turn/run.py": "gate already-started turn",
    "packages/core/daimon/core/door_routine.py": "authorize already-started step",
    "packages/core/daimon/core/workspace_transfer.py": "transfer inspection",
    "packages/core/daimon/core/door_private_execution.py": "execution inspection",
    "packages/core/daimon/core/thread_handoff.py": "handoff inspection through chat",
    "packages/core/daimon/core/usage_sweep.py": "billing inspection",
    "packages/core/daimon/core/long_jobs_ma.py": "job inspection",
    "packages/core/daimon/core/door_decision.py": "decision inspection",
    "packages/core/daimon/core/session_update_ops.py": "update within chat turn-start",
}
TURN_STARTS = {
    "packages/core/daimon/core/session_preparation.py",
    "packages/core/daimon/core/headless_runner.py",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
}


def _calls(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    return {
        node.func.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }


def test_every_session_read_is_classified_and_turn_starts_check_memory() -> None:
    roots = (ROOT / "packages/core/daimon", ROOT / "packages/adapters/mcp/daimon")
    found = {
        str(path.relative_to(ROOT))
        for root in roots
        for path in root.rglob("*.py")
        if _calls(path)
        & {"retrieve_session_record", "_verify_agent_owns_session", "prepare_session_for_turn"}
    }
    assert found == READS.keys()
    assert all("stale_memory_session" in _calls(ROOT / path) for path in TURN_STARTS)


def test_memory_reuse_decision_table() -> None:
    # Unreadable records are conservative; an MCP handle without known owner
    # refuses before this decision can be called.
    cases = [
        ("store, off", "s", True, False, True),
        ("unreadable, off", None, False, False, True),
        ("empty, off", None, True, False, False),
        ("store, on", "s", True, True, False),
    ]
    for _, store, readable, memory_on, replace in cases:
        assert (
            stale_memory_session(
                shared_store_id=store,
                personal_store_id=None,
                readable=readable,
                shared_memory_on=memory_on,
                personal_memory_on=memory_on,
            )
            is replace
        )
