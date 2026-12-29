"""The switch admission decisions remain wired into the live paths."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]

LIVE_CALLERS = (
    ("packages/core/daimon/core/direct_messages.py", "require_private_job_provider"),
    ("packages/core/daimon/core/direct_messages.py", "dm_turn_profile_supported"),
    ("packages/core/daimon/core/continuity/timers.py", "wake_profile_supported"),
    ("packages/core/daimon/core/routine_sandbox.py", "provider_pin_matches_provider"),
    ("packages/core/daimon/core/turn/unattended.py", "automatic_native_tools_refused"),
    ("packages/core/daimon/core/turn/unattended_capabilities.py", "session_skills_allowed"),
    ("packages/core/daimon/core/stores/routines.py", "private_job_provider_allowed"),
    ("packages/core/daimon/core/provider_routine.py", "require_routine_sandbox"),
    ("packages/core/daimon/core/turn/run.py", "require_unattended_work"),
    ("packages/core/daimon/core/turn/run.py", "wake_profile_supported"),
    ("packages/core/daimon/core/turn/prepare.py", "require_shared_agent_thread"),
    ("packages/core/daimon/core/turn/prepare.py", "provider_dm_binding_enabled"),
    ("packages/core/daimon/core/turn/gemini_prepare.py", "require_shared_agent_thread"),
    ("packages/core/daimon/core/fire/run.py", "routine_uses_dm_fire"),
    ("packages/adapters/discord/daimon/adapters/discord/bot.py", "timer_dispatch_scope"),
    ("packages/adapters/discord/daimon/adapters/discord/bot.py", "watch_delivery_scope"),
    (
        "packages/adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
        "code_worker_available",
    ),
)

# Every public decision in the switch-rule module is either called by a live
# path or called by another decision that is itself checked above.
EXPORTED_PREDICATE_CALLERS = {
    "private_job_provider_allowed": "packages/core/daimon/core/stores/routines.py",
    "require_private_job_provider": "packages/core/daimon/core/direct_messages.py",
    "watch_report_supported": "packages/core/daimon/core/provider_switch_rules.py",
    "job_wake_supported": "packages/core/daimon/core/provider_switch_rules.py",
    "wake_profile_supported": "packages/core/daimon/core/turn/unattended.py",
    "dm_turn_profile_supported": "packages/core/daimon/core/direct_messages.py",
    "code_worker_available": "packages/adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
    "provider_dm_binding_enabled": "packages/core/daimon/core/turn/prepare.py",
}


def test_every_exported_switch_decision_has_a_live_caller() -> None:
    rules_path = "packages/core/daimon/core/provider_switch_rules.py"
    rules = ROOT / rules_path
    tree = ast.parse(rules.read_text())
    exported = {
        node.name
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and not node.name.startswith("_")
    }
    assert exported == EXPORTED_PREDICATE_CALLERS.keys()
    externally_called = {
        decision for decision, path in EXPORTED_PREDICATE_CALLERS.items() if path != rules_path
    }
    for decision, path in EXPORTED_PREDICATE_CALLERS.items():
        caller = ast.parse((ROOT / path).read_text())
        if path == rules_path:
            assert any(
                isinstance(function, ast.FunctionDef)
                and function.name in externally_called
                and any(
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Name)
                    and node.func.id == decision
                    for node in ast.walk(function)
                )
                for function in caller.body
            ), f"{decision} has no path to a live caller"
        else:
            assert any(
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == decision
                for node in ast.walk(caller)
            ), f"{decision} has no live caller in {path}"


@pytest.mark.parametrize("path,decision", LIVE_CALLERS)
def test_live_path_calls_shared_switch_decision(path: str, decision: str) -> None:
    tree = ast.parse((ROOT / path).read_text())
    assert any(
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == decision
        for node in ast.walk(tree)
    ), f"{path} does not call {decision}"
