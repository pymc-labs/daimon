"""Every reader of usage cost that reaches a person carries the estimate mark.

A request priced before its usage was read is an estimate, and a spend summed from usage
that holds one says so (`docs/billing.md`). The readers are the public cost functions of
`stores/usage_events.py` that return bare amounts, found from the code. One that returns a
record (`channel_cost_totals`) carries its marks in it. A function that calls one must also handle
`estimated`: pass it on, read it, or carry it to the view. One that only gates, or shows
nothing a person reads as spend, is listed here with its reason.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
STORE = ROOT / "packages/core/daimon/core/stores/usage_events.py"

# "module path:function" -> why it carries no mark.
UNMARKED = {
    "packages/core/daimon/core/stores/spend_allowances.py:used_since": (
        "the allowance gate counts billed dollars; the amount shown is marked by used_estimated_since"
    ),
    "packages/core/daimon/core/evals/runner/item.py:_costs": (
        "an eval item's own budget hold, billed to the run"
    ),
    "packages/core/daimon/core/stores/long_jobs.py:session_cost": (
        "a long job's cost, stored when it ends: its mark is the owner's choice"
    ),
}


def _readers() -> set[str]:
    tree = ast.parse(STORE.read_text())
    return {
        node.name
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef)
        and not node.name.startswith("_")
        and "cost" in node.name
        and "float" in ast.unparse(node.returns or ast.Constant(None))
    }


def _calls() -> dict[str, str]:
    """`path:function` of each non-test function calling a reader, with the function's source."""
    readers = _readers()
    found: dict[str, str] = {}
    for path in sorted(ROOT.glob("packages/*/daimon/**/*.py")) + sorted(
        ROOT.glob("packages/adapters/*/daimon/**/*.py")
    ):
        if path == STORE or "tests" in path.parts:
            continue
        source = path.read_text()
        if not any(name in source for name in readers):
            continue
        for fn in ast.walk(ast.parse(source)):
            if not isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            if any(
                isinstance(n, ast.Call)
                and (
                    (isinstance(n.func, ast.Attribute) and n.func.attr in readers)
                    or (isinstance(n.func, ast.Name) and n.func.id in readers)
                )
                for n in ast.walk(fn)
            ):
                found[f"{path.relative_to(ROOT)}:{fn.name}"] = ast.unparse(fn)
    return found


def test_the_readers_are_found_from_the_store() -> None:
    assert {"cost_for_tenant_since", "costs_by_agent_in_tenant_since"} <= _readers()


def test_every_function_reading_usage_cost_handles_the_estimate_mark() -> None:
    calls = _calls()
    forgot = sorted(
        key for key, source in calls.items() if "estimated" not in source and key not in UNMARKED
    )
    assert not forgot, f"these read usage cost and never handle `estimated`: {forgot}"
    assert not sorted(set(UNMARKED) - set(calls)), "an UNMARKED entry no longer reads usage cost"
