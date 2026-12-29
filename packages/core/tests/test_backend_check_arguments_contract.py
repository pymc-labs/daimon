"""The switch check passes stored facts to the decisions it asks."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

DECISIONS: dict[str, tuple[str, ...]] = {
    "routine_subject": ("row",),
    "is_routine_parent_unknown": ("row",),
    "routine_fire_provider": ("session", "row", "platform", "home"),
    "private_job_save_allowed": ("session", "row"),
    "agent_may_hold_private_job": ("session", "tenant_id", "agent_id", "agent_name"),
    "signed_pairs_for_agent": ("rt", "tenant", "agent", "session", "revisions"),
    "revision_view": ("session", "revision"),
    "provider_dm_binding_enabled": ("provider", "settings", "profile"),
    "wake_profile_supported": ("profile", "reason"),
    "watch_report_supported": ("profile",),
    "provider_pin_matches_provider": ("pin", "provider"),
    "revision_selection": ("revision",),
    "plan_revision": (
        "session",
        "agent",
        "backend",
        "expected_revision",
        "operation",
        "model",
        "settings",
        "captured",
        "preview_out",
    ),
}

# These parameters are documented optional inputs that the check deliberately omits.
OMITTED: dict[str, frozenset[str]] = {
    "plan_revision": frozenset({"settings", "captured", "preview_out"}),
    "signed_pairs_for_agent": frozenset({"revisions"}),
}


def _read_value(node: ast.expr) -> bool:
    if isinstance(node, ast.Name):
        return True
    return isinstance(node, ast.Attribute) and _read_value(node.value)


def decision_calls(
    source: str,
    *,
    decisions: dict[str, tuple[str, ...]] = DECISIONS,
    function: str | None = None,
) -> list[tuple[str, ast.Call]]:
    tree = ast.parse(source)
    if function is not None:
        matches = [
            node
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function
        ]
        assert len(matches) == 1, function
        tree = matches[0]
    found: list[tuple[str, ast.Call]] = []
    for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
        name = (
            call.func.id
            if isinstance(call.func, ast.Name)
            else (call.func.attr if isinstance(call.func, ast.Attribute) else None)
        )
        if name not in decisions:
            continue
        found.append((name, call))
    return found


def argument_violations(
    source: str,
    *,
    decisions: dict[str, tuple[str, ...]] = DECISIONS,
    omitted: dict[str, frozenset[str]] = OMITTED,
    function: str | None = None,
) -> list[str]:
    problems: list[str] = []
    for name, call in decision_calls(source, decisions=decisions, function=function):
        params = decisions[name]
        supplied = set(params[: len(call.args)]) | {kw.arg for kw in call.keywords if kw.arg}
        for value in (*call.args, *(kw.value for kw in call.keywords)):
            if not _read_value(value):
                problems.append(f"{name}:{call.lineno}: argument is built in the check")
        for missing in set(params) - supplied - omitted.get(name, frozenset()):
            problems.append(f"{name}:{call.lineno}: missing {missing}")
    return problems


def test_check_decision_arguments_are_read_values() -> None:
    core = ROOT / "packages/core/daimon/core/backend_check.py"
    cli = ROOT / "packages/adapters/cli/daimon/adapters/cli/commands/agents.py"
    core_source = core.read_text()
    cli_source = cli.read_text()
    assert argument_violations(core_source) == []
    assert argument_violations(cli_source, function="agents_backend_check_command") == []
    assert sum(name == "agent_may_hold_private_job" for name, _ in decision_calls(core_source)) == 1


def test_argument_scan_rejects_built_values_and_missing_defaults() -> None:
    decisions = {"decide": ("value", "mode")}
    cases = (
        "decide(value, mode=True)",
        "decide(value, mode=mode or fallback)",
        "decide(value, mode=settings.get('mode'))",
        "decide(value)",
    )
    for call in cases:
        assert argument_violations(
            f"def check():\n    {call}\n",
            decisions=decisions,
            omitted={},
        ), call
    defaulted = (
        "def decide(value, mode='default'):\n    return value\ndef check():\n    decide(value)\n"
    )
    assert argument_violations(defaulted, decisions=decisions, omitted={}, function="check") == [
        "decide:4: missing mode"
    ]


def test_shared_reader_calls_reject_built_arguments() -> None:
    for call in (
        "private_job_save_allowed(session, row or other)",
        "agent_may_hold_private_job(session, tenant_id=tenant_id or other, agent_id=agent_id, agent_name=agent_name)",
        "signed_pairs_for_agent(rt, tenant, agent, session=session or other)",
    ):
        assert any(
            "argument is built" in problem
            for problem in argument_violations(f"def check():\n    {call}\n")
        ), call
