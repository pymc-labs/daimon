"""The gate's list of person-only tools, against the tools whose code asks the rule."""

from __future__ import annotations

import ast
from pathlib import Path

import daimon.adapters.mcp
from daimon.adapters.mcp.confirmed_call import (
    CONDITIONAL_PERSON_CALL_TOOLS,
    PERSON_CALL_TOOLS,
    persons_own_call,
)

_PACKAGE = "daimon.adapters.mcp"
#: A name where it is defined: its module and what it is called there.
Defined = tuple[str, str]


def _modules() -> dict[str, ast.Module]:
    root = Path(daimon.adapters.mcp.__path__[0])
    return {
        ".".join((_PACKAGE, *path.relative_to(root).with_suffix("").parts)).removesuffix(
            ".__init__"
        ): ast.parse(path.read_text())
        for path in root.rglob("*.py")
    }


def _uses(module: str, tree: ast.Module) -> tuple[dict[Defined, set[Defined]], dict[Defined, str]]:
    """What each function of `module` names, and which of them are registered as tools."""
    imported: dict[str, Defined] = {
        alias.asname or alias.name: (node.module, alias.name)
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
        for alias in node.names
    }
    uses: dict[Defined, set[Defined]] = {}
    tools: dict[Defined, str] = {}
    for function in ast.walk(tree):
        if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        used = uses.setdefault((module, function.name), set())
        for node in ast.walk(function):
            if isinstance(node, ast.Name):
                used.add(imported.get(node.id, (module, node.id)))
            elif (
                isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id in imported
            ):
                used.add((".".join(imported[node.value.id]), node.attr))
        for decorator in function.decorator_list:
            if (
                isinstance(decorator, ast.Call)
                and isinstance(decorator.func, ast.Attribute)
                and decorator.func.attr == "tool"
            ):
                named = [k.value for k in decorator.keywords if k.arg == "name"]
                tools[(module, function.name)] = (
                    str(named[0].value)
                    if named and isinstance(named[0], ast.Constant)
                    else function.name
                )
        for node in ast.walk(function):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in {"tool", "from_function"}
                and node.args
                and isinstance(node.args[0], ast.Name)
            ):
                tools[(module, node.args[0].id)] = node.args[0].id
            elif isinstance(node, ast.For) and "Tool.from_function(" in ast.unparse(node):
                # Registered in a loop: the functions that the loop goes over.
                for name in ast.walk(node.iter):
                    if isinstance(name, ast.Name) and name.id.islower():
                        tools[(module, name.id)] = name.id
    return uses, tools


def test_the_gate_lists_every_tool_that_asks_whether_a_person_calls() -> None:
    """A tool that reaches `persons_own_call`, in any file and through any helper, is one the
    gate must not card in a turn no person started; a listed tool that no longer asks is
    refused for nothing."""
    uses: dict[Defined, set[Defined]] = {}
    tools: dict[Defined, str] = {}
    for module, tree in _modules().items():
        found, registered = _uses(module, tree)
        uses |= found
        tools |= registered
    asks: set[Defined] = {(persons_own_call.__module__, persons_own_call.__name__)}
    while more := {name for name, used in uses.items() if used & asks} - asks:
        asks |= more

    by_file = {f"{module}: {tools[module, name]}" for module, name in asks & tools.keys()}
    asking = {tools[name] for name in asks & tools.keys()}

    assert len(tools) > 100, "the tools were found in the code"
    saves_jobs = {"create_routine", "update_routine", "schedule", "schedules"}
    assert saves_jobs <= set(tools.values()), "and those that are registered as a made `Tool`"
    assert asking == PERSON_CALL_TOOLS | CONDITIONAL_PERSON_CALL_TOOLS.keys(), sorted(by_file)
