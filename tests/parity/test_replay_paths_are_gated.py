"""A path that handles something from a workspace without an inbound event takes the gate.

Live events pass one check at the way in. Start-up replays, reclaims and Graph catch-ups
do not arrive as events, so each asks the same question itself (`serves_now`,
`_refused_now`, `_workspace_refused`). This finds them in the adapter source: a function
that replays or reclaims must call the check, or be listed here with the reason it need not.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path

from daimon.testing.source_scan import REPO_ROOT

_ADAPTERS = ("discord", "slack", "teams")
_CHECKS = {"serves_now", "_refused_now", "refused_now", "_workspace_refused"}

type _PathKey = tuple[str, str, str]

# Functions that must call a check, by adapter, file stem and name.
_GATED = {
    ("discord", "bot", "_replay_missed_messages"),
    ("discord", "bot", "_remember_served_channels"),
    ("discord", "bot", "_list_served_guilds"),
    ("discord", "bot", "_may_send"),
    ("teams", "app", "catch_up_graph_messages"),
    ("teams", "app", "handle_graph_message"),
    ("teams", "app", "_reclaim"),
    ("teams", "app", "_retry_unfenced"),
    ("teams", "message_lifecycle", "may_scan"),
    ("teams", "message_lifecycle", "replay"),
    ("slack", "app", "on_request"),
}

# What starts a replay: a call to one of these names, or `on_message(..., startup_replay=...)`.
_TRIGGERS = {"reclaim", "_replay", "_start_replay"}

# A function that triggers a replay and need not check, with why.
_NEED_NOT_CHECK = {
    ("discord", "bot", "_archive_when_idle"): (
        "hands back a mention that already passed the way-in gate"
    ),
    ("discord", "bot", "_resumer"): "the same, where messages are recorded",
    ("discord", "bot", "resume"): "the same, where messages are recorded",
    ("discord", "bot", "admit_again"): "the same, where messages are recorded",
    ("discord", "bot", "dispatch"): "the way-in gate itself",
    ("teams", "app", "_reclaim_rows"): "called by `_reclaim`, after its check",
    ("teams", "app", "_recover"): "its replay entry points (_reclaim, catch-up) check",
}


def _functions(path: Path) -> list[ast.AsyncFunctionDef | ast.FunctionDef]:
    tree = ast.parse(path.read_text())
    return [n for n in ast.walk(tree) if isinstance(n, (ast.AsyncFunctionDef, ast.FunctionDef))]


def _called(fn: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(fn):
        if isinstance(node, ast.Call):
            target = node.func
            names.add(
                target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", "")
            )
    return names


def _starts_replay(fn: ast.AST) -> bool:
    if _called(fn) & _TRIGGERS:
        return True
    return any(
        isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == "on_message"
        and any(k.arg in {"startup_replay", "resume_admitted"} for k in n.keywords)
        for n in ast.walk(fn)
    )


def _adapter_functions() -> Iterator[tuple[_PathKey, ast.AsyncFunctionDef | ast.FunctionDef]]:
    for adapter in _ADAPTERS:
        source = REPO_ROOT / "packages" / "adapters" / adapter / "daimon"
        for path in source.rglob("*.py"):
            for fn in _functions(path):
                yield (adapter, path.stem, fn.name), fn


def test_every_gated_path_calls_the_check() -> None:
    found: set[_PathKey] = set()
    missing: list[_PathKey] = []
    for key, fn in _adapter_functions():
        if key in _GATED:
            found.add(key)
            if not _called(fn) & _CHECKS:
                missing.append(key)
    assert found == _GATED, f"a listed path moved or was renamed: {sorted(_GATED - found)}"
    assert missing == [], f"these paths no longer ask the gate: {missing}"


def test_a_new_replay_path_cannot_skip_the_gate() -> None:
    ungated: list[_PathKey] = []
    for key, fn in _adapter_functions():
        if _starts_replay(fn) and key not in _GATED and key not in _NEED_NOT_CHECK:
            ungated.append(key)
    assert ungated == [], (
        "these start a replay or reclaim without the way-in check; call `serves_now` "
        f"(Discord), `_refused_now` (Teams) or `_workspace_refused` (Slack): {ungated}"
    )
