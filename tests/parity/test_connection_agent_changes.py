"""Giving an agent a connection, or sharing an agent, changes that agent, so every adapter
decides first whether the asker may change it.

The core cannot make that decision: who may change an agent depends on the channel a chat
tool is called from, or on the web caller. So each adapter function that calls one of the
core's agent changes must first call its adapter's own decision, or a function that does.
The callers are found from the code. An adapter with no decision here may call none.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path

import pytest

ADAPTERS = Path(__file__).resolve().parents[2] / "packages" / "adapters"
#: The core's changes and reads of an agent's connections and shares, as adapters call them.
GUARDED = frozenset(
    {
        ("agents", "give"),
        ("agents", "take"),
        ("requests", "share_agent"),
        ("requests", "unshare_agent"),
        ("views", "agent_shares"),
    }
)
#: Each adapter's decision on who may change an agent's settings.
DECISION = {"mcp": "require_pin_write_access", "web": "load_editable_agent"}

Function = ast.FunctionDef | ast.AsyncFunctionDef


def _functions(adapter: str) -> Iterator[tuple[Path, Function]]:
    for path in sorted((ADAPTERS / adapter / "daimon").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, Function):
                yield path, node


def _own_calls(function: Function) -> Iterator[ast.Call]:
    """The calls a function makes itself, not those of a function nested in it."""
    stack: list[ast.AST] = list(ast.iter_child_nodes(function))
    while stack:
        node = stack.pop()
        if isinstance(node, Function | ast.Lambda):
            continue
        if isinstance(node, ast.Call):
            yield node
        stack.extend(ast.iter_child_nodes(node))


def _name(call: ast.Call) -> str:
    func = call.func
    return func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")


def _guarded(call: ast.Call) -> bool:
    func = call.func
    return (
        isinstance(func, ast.Attribute)
        and isinstance(func.value, ast.Name)
        and (func.value.id, func.attr) in GUARDED
    )


def _deciders(adapter: str) -> set[str]:
    """The adapter's decision and every function of the adapter that calls it, however far."""
    names = {DECISION[adapter]}
    calls = {
        function.name: {_name(c) for c in _own_calls(function)}
        for _, function in _functions(adapter)
    }
    while found := {name for name, called in calls.items() if called & names} - names:
        names |= found
    return names


@pytest.mark.parametrize("adapter", sorted(DECISION))
def test_every_agent_change_follows_the_adapters_decision(adapter: str) -> None:
    deciders = _deciders(adapter)
    seen: set[str] = set()
    for path, function in _functions(adapter):
        calls = list(_own_calls(function))
        decided = [c.lineno for c in calls if _name(c) in deciders and not _guarded(c)]
        for call in filter(_guarded, calls):
            seen.add(_name(call))
            assert any(line < call.lineno for line in decided), (
                f"{path.name}:{call.lineno}: {function.name} calls {_name(call)} before it "
                f"decides whether the asker may change the agent ({DECISION[adapter]})"
            )
    assert seen == {name for _, name in GUARDED}, f"{adapter} offers {sorted(seen)}"


def test_no_other_adapter_changes_an_agents_connections_or_shares() -> None:
    others = sorted(p.name for p in ADAPTERS.iterdir() if p.is_dir() and p.name not in DECISION)
    assert others, "the adapters are found"
    for adapter in others:
        for path, function in _functions(adapter):
            found = [c for c in _own_calls(function) if _guarded(c)]
            assert not found, (
                f"{path}: {function.name} changes an agent. Give {adapter} its decision in "
                "DECISION first."
            )


#: The generic paths that change an agent's servers and tool settings, by file and function.
GENERIC_PATHS = (
    (
        Path("adapters/mcp/daimon/adapters/mcp/tools/agent_removal.py"),
        "_detach_mcp_server_impl",
    ),
    (Path("core/daimon/core/agent_editing.py"), "write_agent_patch"),
)


@pytest.mark.parametrize(("path", "name"), GENERIC_PATHS)
def test_every_generic_server_edit_asks_whether_the_agent_holds_it_as_a_connection(
    path: Path, name: str
) -> None:
    """A server the agent holds as a connection changes only by taking the connection."""
    tree = ast.parse((ADAPTERS.parent / path).read_text(encoding="utf-8"))
    (function,) = (
        node for node in ast.walk(tree) if isinstance(node, Function) and node.name == name
    )
    assert any(_name(c) == "held_refusal" for c in _own_calls(function)), (
        f"{name} must refuse a server the agent holds as a connection (`held_refusal`)"
    )
