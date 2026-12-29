"""Executable record: where a turn's helpers are not drawn, and why.

The Helpers section of the progress card (`daimon.core.turn.status_lines.format_helper_lines`)
is drawn on Discord, Slack, Teams and the web app (`test_helper_lines_platforms.py`). Left
out on purpose:

- MCP agent chat, the CLI and routines draw no progress card, so no module of those
  adapters builds one.
- Claude's own subagents are not helpers: no helper ask of ours stands behind them and
  they have no title. The card's lines come only from `TurnObservation.helpers`, which the
  turn's reducers never write.
- A self-hosted agent's copies are workers that its harness runs through `delegate`, and
  the turn state keeps no record of a worker, so no line says "Copy" for one.
"""

from __future__ import annotations

import ast
import dataclasses
from pathlib import Path

from daimon.core.turn.state import TurnState

_ROOT = Path(__file__).resolve().parents[2] / "packages"
_CARD_NAMES = {"card_state", "update_activity", "activity_lines", "format_helper_lines"}


def _card_modules(adapter: str) -> list[str]:
    """The modules of an adapter that import anything that builds a progress card."""
    found: list[str] = []
    for path in sorted((_ROOT / "adapters" / adapter / "daimon").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if not (isinstance(node, ast.ImportFrom) and node.module):
                continue
            names = {node.module.rsplit(".", 1)[-1], *(a.name for a in node.names)}
            if names & _CARD_NAMES:
                found.append(str(path.relative_to(_ROOT)))
    return found


def test_the_adapters_without_a_progress_card_build_none() -> None:
    assert {a: _card_modules(a) for a in ("mcp", "cli", "scheduler")} == {
        "mcp": [],
        "cli": [],
        "scheduler": [],
    }


def test_nothing_in_a_turn_but_the_helper_desk_writes_the_helpers() -> None:
    reducers = (_ROOT / "core/daimon/core/turn/reducers.py").read_text()
    assert "helpers" not in reducers, "a subagent's events never become a helper line"


def test_the_turn_state_keeps_no_worker_of_a_self_hosted_agent() -> None:
    fields = {field.name for field in dataclasses.fields(TurnState)}
    assert not {name for name in fields if "worker" in name or "thread" in name}
