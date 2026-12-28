"""Executable record: every self-hosted model request for an agent carries its host rule.

Read from the code: each place that builds a request, or the options one is built from, says who
may run it. The harness's own half is in `apps/harness/tests/test_relay.py`.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
# What a request is built from: the argument that carries the rule, by position or name.
BUILDERS = {
    "TurnOptions": "hosts",
    "SelfHostedHostRuntime": "hosts",
    "SelfHostedCompletions": "hosts",
    "load_turn_setup": "agent_id",
    "load_side_calls": "agent_id",
    "open_side_calls": "agent_id",
}
POSITIONAL = {"SelfHostedCompletions": 2}
# Built from the wire module only: `wire.TurnRequest` is not the evals' own `TurnRequest`.
WIRE = {"TurnRequest", "CompleteRequest"}


def test_every_self_hosted_request_says_who_may_run_it() -> None:
    seen: set[str] = set()
    silent: list[str] = []
    roots = [ROOT / "packages/core/daimon", ROOT / "packages/mux/mux/drivers"]
    roots += sorted((ROOT / "packages/adapters").glob("*/daimon"))
    for path in (path for root in roots for path in sorted(root.rglob("*.py"))):
        for call in ast.walk(ast.parse(path.read_text(), str(path))):
            if not isinstance(call, ast.Call):
                continue
            func = call.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
            on_wire = isinstance(func, ast.Attribute) and getattr(func.value, "id", "") == "wire"
            argument = "hosts" if on_wire and name in WIRE else BUILDERS.get(name)
            if argument is None or (name == "TurnOptions" and not call.keywords):
                continue  # The driver's own empty default, for a caller with no agent.
            seen.add(name)
            named = argument in {keyword.arg for keyword in call.keywords}
            if not named and len(call.args) < POSITIONAL.get(name, 99):
                silent.append(f"{path.relative_to(ROOT)}:{call.lineno} {name}")
    assert silent == [], f"these requests don't carry the agent's host rule: {silent}"
    assert seen == BUILDERS.keys() | WIRE, f"a builder is gone or renamed: {seen}"
