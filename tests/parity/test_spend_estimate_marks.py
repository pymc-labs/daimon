"""Every reader of an amount that may hold an estimate reaches its mark.

A request priced before its usage was read is an estimate, and an amount that holds one says
so (`docs/billing.md`). The readers are found from the code, each with the way its mark is
reached, checked at every call:

- a public cost function of `stores/usage_events.py` with an `estimated` argument: the call
  passes it;
- one that returns a bare amount without it: the caller also reads `estimated_in_tenant_since`;
- one that returns `(amount, mark)`: the caller keeps the mark under a name;
- `stores/turn_usage.turn_cost()`: the query also counts `marked_calls(UsageEvent.estimated)`;
- a record that holds a cost (a long job's or a workflow's stored cost, a reply's, a
  conversation's, a view's): it declares a mark beside it.

A caller or record that only gates, or holds nothing a person reads as spend, is listed with its
reason.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from functools import cache
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
STORE = ROOT / "packages/core/daimon/core/stores/usage_events.py"
MARK_READER = "estimated_in_tenant_since"
TURN_MARK = "marked_calls(UsageEvent.estimated)"
TURN_COST = "from daimon.core.stores.turn_usage import"
COST_FIELDS = {"cost_usd", "known_cost_usd", "usd"}

# "module path:function" -> why it reaches no mark.
UNMARKED = {
    "packages/core/daimon/core/stores/spend_allowances.py:used_since": (
        "the allowance gate counts billed dollars; the amount shown is marked by "
        "used_estimated_since"
    ),
    "packages/core/daimon/core/evals/runner/item.py:_costs": (
        "an eval item's own budget hold, billed to the run"
    ),
    "packages/core/daimon/core/stores/turn_usage.py:turn_unpriced": (
        "counts the turns no price covers, never an amount"
    ),
}

# "module path:class" -> why the cost it holds carries no mark of its own.
UNMARKED_RECORDS = {
    "packages/core/daimon/core/_models.py:TurnOutcome": (
        "a turn's cost is read through turn_usage.turn_cost, which counts its marks"
    ),
    "packages/core/daimon/core/_models.py:WebMessage": (
        "a reply's cost is read through web_chat.priced into WebMessageRow, which is marked"
    ),
    "packages/core/daimon/core/_models.py:WorkflowStep": (
        "a step's cost is shown from its attempts (list_attempt_costs), which are marked"
    ),
    "packages/core/daimon/core/_models.py:AgentChatConversation": (
        "read as AgentChatConversationRow, whose cost_estimated reads turn_costs"
    ),
    "packages/core/daimon/core/stores/workflow_runs.py:StepRow": (
        "a step's cost is shown from its attempts (list_attempt_costs), which are marked"
    ),
    "packages/core/daimon/core/stores/turn_outcomes.py:OutcomeRecord": (
        "written at a turn's end; read through turn_usage.turn_cost"
    ),
    "packages/core/daimon/core/stores/agent_chat_conversations.py:TurnCost": (
        "its open requests are the marks (pending), summed by cost_since into CostSince"
    ),
    "packages/core/daimon/core/credit_views.py:LedgerLine": (
        "a ledger debit, as billed: not marked on purpose"
    ),
    "packages/core/daimon/core/pricing.py:WebSearchPrice": "a listed rate, not spend",
    "packages/core/daimon/core/evals/format.py:Usage": "an eval item's own budget, not spend",
    "packages/core/daimon/core/evals/format.py:Score": "an eval item's own budget, not spend",
    "packages/core/daimon/core/evals/scoring/summary.py:ArmSummary": (
        "an eval arm's own budget, not spend"
    ),
    "packages/core/daimon/core/usage_sweep.py:BacklogTotal": (
        "the operator's sweep totals: not marked on purpose"
    ),
    "packages/core/daimon/core/usage_sweep.py:ChildThreadSpend": (
        "the usage Claude reported at list price, or None: never an estimate"
    ),
}


@cache
def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text())


def _sources() -> list[Path]:
    return [
        path
        for path in sorted(ROOT.glob("packages/**/daimon/**/*.py"))
        if "tests" not in path.parts and "alembic" not in path.parts
    ]


def _readers() -> dict[str, set[str]]:
    """The public cost functions of the store, by how their mark is reached."""
    found: dict[str, set[str]] = {"argument": set(), "bare": set(), "pair": set()}
    for node in _tree(STORE).body:
        if not isinstance(node, ast.AsyncFunctionDef) or node.name.startswith("_"):
            continue
        if "cost" not in node.name:
            continue
        returns = ast.unparse(node.returns or ast.Constant(None))
        arguments = {a.arg for a in node.args.args + node.args.kwonlyargs}
        if "estimated" in arguments:
            found["argument"].add(node.name)
        elif returns == "float":
            found["bare"].add(node.name)
        elif returns.startswith("tuple[") and returns.endswith(", bool]"):
            found["pair"].add(node.name)
    return found


def _calls(path: Path) -> Iterator[tuple[str, ast.AST, ast.Call, ast.AST | None]]:
    """Each call in `path` with its function's key and node, and the statement it is the
    value of (through `await`)."""

    def visit(node: ast.AST, fn: ast.AST, owner: ast.AST | None) -> Iterator[Any]:
        for child in ast.iter_child_nodes(node):
            inner = child if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) else fn
            held = (
                child
                if isinstance(child, ast.Assign)
                else owner
                if isinstance(child, ast.Await)
                else None
            )
            if isinstance(child, ast.Call):
                name = getattr(inner, "name", "<module>")
                yield f"{path.relative_to(ROOT)}:{name}", inner, child, owner
            yield from visit(child, inner, held)

    yield from visit(_tree(path), _tree(path), None)


def _name(call: ast.Call) -> str | None:
    func = call.func
    return func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)


@cache
def _source(fn: ast.AST) -> str:
    return ast.unparse(fn)


def _dropped() -> dict[str, str]:
    """`path:function` -> the reader whose mark it drops."""
    readers = _readers()
    names = {"turn_cost", *(name for found in readers.values() for name in found)}
    dropped: dict[str, str] = {}
    for path in _sources():
        source = path.read_text()
        if path == STORE or not any(name in source for name in names):
            continue
        for key, fn, call, owner in _calls(path):
            name = _name(call)
            if name in readers["argument"]:
                kept = any(k.arg == "estimated" for k in call.keywords)
            elif name in readers["bare"]:
                kept = MARK_READER in _source(fn)
            elif name in readers["pair"]:
                target = owner.targets[0] if isinstance(owner, ast.Assign) else None
                last = target.elts[-1] if isinstance(target, ast.Tuple) else None
                kept = isinstance(last, ast.Name) and not last.id.startswith("_")
            elif name == "turn_cost" and (path.name == "turn_usage.py" or TURN_COST in source):
                kept = TURN_MARK in _source(fn)
            else:
                continue
            if not kept:
                dropped.setdefault(key, name)
    return dropped


def test_the_readers_are_found_from_the_store() -> None:
    readers = _readers()
    assert {"cost_by_request", "cost_for_session"} <= readers["argument"]
    assert "cost_for_tenant_since" in readers["bare"]
    assert "cost_of_events" in readers["pair"]


def test_every_reader_of_an_amount_reaches_its_mark() -> None:
    dropped = _dropped()
    forgot = sorted(f"{key} ({name})" for key, name in dropped.items() if key not in UNMARKED)
    assert not forgot, f"these read an amount and drop its estimate mark: {forgot}"
    assert not sorted(set(UNMARKED) - set(dropped)), "an UNMARKED entry now reaches its mark"


def _records() -> dict[str, bool]:
    """`path:class` of each class declaring a cost -> whether it declares a mark beside it."""
    found: dict[str, bool] = {}
    for path in _sources():
        if "usd" not in path.read_text():
            continue
        for node in ast.walk(_tree(path)):
            if not isinstance(node, ast.ClassDef):
                continue
            names = {
                getattr(item, "name", None) or getattr(getattr(item, "target", None), "id", None)
                for item in node.body
            }
            if names & COST_FIELDS:
                found[f"{path.relative_to(ROOT)}:{node.name}"] = any(
                    isinstance(name, str) and "estimate" in name for name in names
                )
    return found


def test_every_record_holding_a_cost_declares_its_mark() -> None:
    records = _records()
    assert records["packages/core/daimon/core/long_job_models.py:LongJob"]
    assert records["packages/core/daimon/core/stores/workflow_runs.py:RunRow"]
    forgot = sorted(
        key for key, marked in records.items() if not marked and key not in UNMARKED_RECORDS
    )
    assert not forgot, f"these hold a cost with no estimate mark beside it: {forgot}"
    stale = sorted(key for key in UNMARKED_RECORDS if records.get(key, True))
    assert not stale, f"these UNMARKED_RECORDS entries now carry a mark or are gone: {stale}"
