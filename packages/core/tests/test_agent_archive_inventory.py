"""Every application archive reaches approval retirement or whole-workspace erasure."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

_PACKAGES = Path(__file__).resolve().parents[2]

# These are raw transport calls or paths whose resources cannot own approvals here.
_RAW_CALLS = {
    ("core/daimon/core/mux_compat.py", "archive_agent"): "Transport for audited callers",
    (
        "core/daimon/core/tenant_retirement.py",
        "agents",
    ): "Workspace rows purged before provider cleanup",
    ("core/daimon/core/defaults/preflight.py", "check_model_accepted"): "Unowned API probe",
    (
        "core/daimon/core/ma.py",
        "delete_entire_workspace_for_testing",
    ): "Sentinel-gated test workspace",
    (
        "core/daimon/core/workspace_move_copy.py",
        "archive_agent",
    ): "Transport for the inactive destination",
    (
        "core/daimon/core/workspace_move_copy.py",
        "retire_dropped_copies",
    ): "Destination copies before database rewrite",
    ("core/daimon/core/evals/runner/openai.py", "delete"): "Unowned evaluation agent",
    (
        "mux/mux/drivers/anthropic/resources/agents.py",
        "archive",
    ): "Provider driver without application records",
    (
        "mux/mux/drivers/anthropic/resources/workspace_copy.py",
        "archive_agent",
    ): "Provider driver without application records",
}


def _archive_calls(tree: ast.Module) -> tuple[Counter[str], Counter[str]]:
    names = {"archive_agent"}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            names.update(
                alias.asname or alias.name for alias in node.names if alias.name == "archive_agent"
            )
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    archives: Counter[str] = Counter()
    retirements: Counter[str] = Counter()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        fn = ast.unparse(node.func)
        owner = parents[node]
        while not isinstance(owner, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Module)):
            owner = parents[owner]
        name = owner.name if not isinstance(owner, ast.Module) else "<module>"
        if (
            fn in names
            or fn.endswith(
                (".archive_agent", ".agents.archive", ".agents.delete", "._agents().delete")
            )
            or (
                fn.endswith((".archive", ".delete"))
                and any(
                    isinstance(arg, ast.Call)
                    and isinstance(arg.func, ast.Attribute)
                    and arg.func.attr == "record_ref"
                    for arg in node.args
                )
            )
        ):
            archives[name] += 1
        if fn.rsplit(".", 1)[-1] in {
            "retire_agent",
            "retire_agent_after",
            "retire_agent_best_effort",
            "forget_archived_agent",
        }:
            retirements[name] += 1
    return archives, retirements


def test_agent_archive_sites_retire_unused_approvals() -> None:
    uncovered: set[tuple[str, str]] = set()
    for root in (
        _PACKAGES / "core/daimon",
        _PACKAGES / "mux/mux",
        *_PACKAGES.glob("adapters/*/daimon"),
    ):
        for path in root.rglob("*.py"):
            source = path.read_text()
            if (
                "archive_agent" not in source
                and ".archive(" not in source
                and ".delete(" not in source
            ):
                continue
            archives, retirements = _archive_calls(ast.parse(source))
            relative = path.relative_to(_PACKAGES).as_posix()
            for name, count in (archives - retirements).items():
                key = (relative, name)
                if key not in _RAW_CALLS or count != 1:
                    uncovered.add(key)
    assert not uncovered, sorted(uncovered)
