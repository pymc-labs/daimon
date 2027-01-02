"""A path that handles something from a workspace without an inbound event takes the gate.

Live events pass one check at the way in. Start-up replays, reclaims and Graph catch-ups
do not arrive as events, so each asks the same question itself (`serves_now`,
`_refused_now`, `_workspace_refused`). This finds them in the adapter source: a function
that replays or reclaims must call the check, or be listed here with the reason it need not.
"""

from __future__ import annotations

import ast
from pathlib import Path

from daimon.testing.source_scan import REPO_ROOT

_ADAPTERS = ("discord", "slack", "teams")
_CHECKS = {"serves_now", "_refused_now", "refused_now", "_workspace_refused"}

# Functions that must call a check, by file stem and name.
_GATED = {
    ("bot", "_replay_missed_messages"),
    ("bot", "_remember_served_channels"),
    ("bot", "_list_served_guilds"),
    ("bot", "_may_send"),
    ("app", "catch_up_graph_messages"),
    ("app", "handle_graph_message"),
    ("app", "_reclaim"),
    ("app", "_retry_unfenced"),
    ("message_lifecycle", "may_scan"),
    ("message_lifecycle", "replay"),
    ("app", "on_request"),
}

# Functions of the same file stem and name in another adapter, and why they need no check.
_SAME_NAME_ONLY = {
    ("discord", "message_lifecycle", "may_scan"): "sends nothing; each notice asks `_may_send`",
    ("discord", "message_lifecycle", "replay"): "replays nothing; `_replay_missed_messages` does",
}

# What starts a replay: a call to one of these names, or `on_message(..., startup_replay=...)`.
_TRIGGERS = {"reclaim", "_replay", "_start_replay"}

# A function that triggers a replay and need not check, with why.
_NEED_NOT_CHECK = {
    ("bot", "_archive_when_idle"): "hands back a mention that already passed the way-in gate",
    ("bot", "_resumer"): "the same, where messages are recorded",
    ("bot", "resume"): "the same, where messages are recorded",
    ("bot", "admit_again"): "the same, where messages are recorded",
    ("bot", "dispatch"): "the way-in gate itself",
    ("app", "_reclaim_rows"): "called by `_reclaim`, after its check",
    ("app", "_recover"): "its replay entry points (_reclaim, catch-up) check",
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


def _adapter_files() -> list[Path]:
    return [
        p
        for name in _ADAPTERS
        for p in (REPO_ROOT / "packages" / "adapters" / name / "daimon").rglob("*.py")
    ]


def test_every_gated_path_calls_the_check() -> None:
    found: set[tuple[str, str]] = set()
    missing: list[str] = []
    for path in _adapter_files():
        for fn in _functions(path):
            key = (path.stem, fn.name)
            app = path.relative_to(REPO_ROOT / "packages" / "adapters").parts[0]
            if key in _GATED and (app, *key) not in _SAME_NAME_ONLY:
                found.add(key)
                if not _called(fn) & _CHECKS:
                    missing.append(f"{path.name}:{fn.name}")
    assert found == _GATED, f"a listed path moved or was renamed: {sorted(_GATED - found)}"
    assert missing == [], f"these paths no longer ask the gate: {missing}"


def test_a_new_replay_path_cannot_skip_the_gate() -> None:
    ungated: list[str] = []
    for path in _adapter_files():
        for fn in _functions(path):
            key = (path.stem, fn.name)
            if _starts_replay(fn) and key not in _GATED and key not in _NEED_NOT_CHECK:
                ungated.append(f"{path.name}:{fn.name}")
    assert ungated == [], (
        "these start a replay or reclaim without the way-in check; call `serves_now` "
        f"(Discord), `_refused_now` (Teams) or `_workspace_refused` (Slack): {ungated}"
    )
