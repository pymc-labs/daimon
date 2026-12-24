"""One gate, every path: only `connections/calls.py` turns a connection into a live session for
a person, and every way it does so decides first. Found from the code, so a new path that
skips the gate fails here."""

from __future__ import annotations

import ast
from pathlib import Path

import daimon.core.connections.calls as calls_module
import daimon.core.connections.move_sweep as sweep_module

PACKAGES = Path(__file__).resolve().parents[3]
CALLS = Path(calls_module.__file__)
#: Lists the servers agents already had, for review; it answers nobody and calls no tool.
SWEEP = Path(sweep_module.__file__)
#: What opens a session to an outside server for a person.
DIALS = frozenset({"open_upstream", "open_channel"})
#: What decides whether a person may use a connection, a tool, a skill or knowledge.
GATES = frozenset({"decide_call", "decide_read"})


def _product_files() -> list[Path]:
    return [path for path in PACKAGES.glob("**/daimon/**/*.py") if "tests" not in path.parts]


def _names(tree: ast.AST) -> set[str]:
    return {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)} | {
        node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)
    }


def test_only_the_calls_module_dials_a_connection_for_a_person() -> None:
    dialling = {
        path
        for path in _product_files()
        if DIALS & _names(ast.parse(path.read_text(encoding="utf-8")))
    }

    assert dialling == {CALLS, SWEEP}, (
        "a connection is dialled for a person only through connections/calls.py, which decides "
        f"first; also found in {sorted(str(p.relative_to(PACKAGES)) for p in dialling - {CALLS, SWEEP})}"
    )


def test_the_sweep_calls_no_tool() -> None:
    used = _names(ast.parse(SWEEP.read_text(encoding="utf-8")))
    assert not used & {"call_tool", "call_tool_result"}, "it only lists"


def test_every_way_to_use_a_connection_decides() -> None:
    functions = {
        node.name: node
        for node in ast.parse(CALLS.read_text(encoding="utf-8")).body
        if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef)
    }

    def reaches(name: str, targets: frozenset[str], seen: frozenset[str] = frozenset()) -> bool:
        used = _names(functions[name])
        if targets & used:
            return True
        return any(
            reaches(other, targets, seen | {name})
            for other in used & functions.keys() - seen - {name}
        )

    public = [name for name in functions if not name.startswith("_")]
    dialling = [name for name in public if reaches(name, DIALS)]
    ungated = [name for name in dialling if not reaches(name, GATES)]

    assert {"call", "list_tools", "read_skill", "read_knowledge"} <= set(dialling), (
        f"the check found the known paths, got {dialling}"
    )
    assert not ungated, f"these reach an outside server without the gate: {ungated}"
