"""Every commit a deadline call can reach, and how it stands to that call's deadline.

A call of a Server history tool or an add-on's tool has one deadline (`Deadline`), checked once,
by `Deadline.last_check`, just before the commit that carries its receipt. That covers every
answer that shows stored content and every change to it. Ruling 418 names the commits that do
not pass that check, as stated exceptions:

- A notebook's take-down behind `undo_change` commits its claim and its settlement itself
  (`take_down.press`, `settle_and_deliver`), and the scheduler can finish a claim after the
  call ended. It shows no stored company data, and finishing late is the safe direction: a
  take-down removes a published notebook. Its receipt is best effort (`receipted.Kept`).
- The change runner's record of a failed rename or restore (a target that moved meanwhile)
  commits only a journal note: no title changes and no content is let out.
- The receipt of a call that ended without one is committed alone, with no item.

The scan finds the modules from the code: those that call `receipted`, then what they import
within the packages that hold copied content and the changes made to it. In them it finds each
function that commits (an `async with ... .begin()` or a `.commit()` call, and a caller in the
same module of a function listed as a helper). Each must be listed in `COMMITS`, so a new one
fails until it is; an entry the code no longer has fails too. A function listed as checked
must call the check, directly or through the one commit that runs it.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path
from typing import Literal

ROOT = Path(__file__).resolve().parents[4]
SOURCES = (
    ROOT / "packages/core",
    ROOT / "packages/data",
    *sorted(path for path in (ROOT / "packages/adapters").iterdir() if path.is_dir()),
)
#: Where the walk from the tools goes: the copied content's packages, the change runner, the
#: notebooks' take-down, and the MCP tools' own modules.
FOLLOWED = (
    "daimon.data",
    "daimon.core.changes",
    "daimon.core.notebooks",
    "daimon.adapters.mcp.tools",
    "daimon.adapters.mcp.demo_ports",
)
#: A call of one of these is the deadline's check, or the commit that runs it first.
CHECKS = frozenset({"last_check", "commit_with_receipt", "record_and_commit"})

Kind = Literal["checked", "exception", "helper", "reads", "outside"]
"""How a commit stands to the deadline. ``checked``: only after ``last_check``. ``exception``:
a deadline call commits it without the check, for the reason given. ``helper``: it commits
only for its callers in the module, each listed. ``reads``: the transaction writes nothing.
``outside``: no deadline call runs it."""

COMMITS: dict[str, tuple[Kind, str]] = {
    "daimon.data.store.receipts:_commit": (
        "helper",
        "the commit of a receipt's transaction, for `commit_with_receipt` and "
        "`write_unwritten_receipt`",
    ),
    "daimon.data.store.receipts:commit_with_receipt": (
        "checked",
        "the one commit of what a call decided: `Deadline.last_check` runs just before it",
    ),
    "daimon.data.store.receipts:write_unwritten_receipt": (
        "exception",
        "the receipt of a call that ended without one, committed alone with no item: it lets "
        "nothing out and changes nothing, late or not",
    ),
    "daimon.core.changes.run:run_change": (
        "exception",
        "a rename commits through `record_and_commit`, after the check; a day that moved "
        "meanwhile commits only the failed attempt's journal note (no title changed, nothing "
        "let out), and a refusal commits a transaction that wrote nothing",
    ),
    "daimon.core.changes.run:undo_change": (
        "exception",
        "a restore commits through `record_and_commit`, after the check; a day changed since "
        "commits only the failed attempt's journal note (no title changed, nothing let out), "
        "and a refusal commits a transaction that wrote nothing",
    ),
    "daimon.core.notebooks.take_down:press": (
        "exception",
        "a notebook's take-down behind `undo_change` commits its claim itself; it shows no "
        "stored company data, and the scheduler may finish the claim after the call, the safe "
        "direction for removing a published notebook",
    ),
    "daimon.core.notebooks.take_down:settle_and_deliver": (
        "exception",
        "a take-down's answer and settlement, for `press` within the call or for the "
        "scheduler after it: no stored company data, and finishing late is safe",
    ),
    "daimon.core.notebooks.take_down:record_publication": (
        "outside",
        "a notebook's publish journals its link; no deadline call publishes",
    ),
    "daimon.core.notebooks.take_down:redrive": (
        "outside",
        "the scheduler's pass over open take-downs",
    ),
    "daimon.data.live_read:asker_at": (
        "reads",
        "an add-on read loads the asker's identity facts; its release commits through "
        "`commit_with_receipt`",
    ),
    "daimon.data.store.read:check_directory": (
        "reads",
        "checks that the directory holds main's facts as they stand",
    ),
    "daimon.data.store.embeddings:embed_pending": (
        "outside",
        "the copy worker fills embeddings; no deadline call writes them",
    ),
    "daimon.data.store.search_setup:_transaction": (
        "outside",
        "the search setup's migration step",
    ),
    "daimon.adapters.mcp.tools._channel_policy:ChannelReadPolicy.record_reach": (
        "outside",
        "a live channel read latches the turn in main's database; no deadline call reads live",
    ),
}


def _path(module: str) -> Path | None:
    rel = Path(*module.split("."))
    for base in SOURCES:
        for found in (base / rel.with_suffix(".py"), base / rel / "__init__.py"):
            if found.exists():
                return found
    return None


def _module(path: Path) -> str:
    for base in SOURCES:
        if path.is_relative_to(base):
            return ".".join(path.relative_to(base).with_suffix("").parts)
    raise AssertionError(path)


def _imports(module: str, path: Path) -> Iterator[str]:
    package = module if path.name == "__init__.py" else module.rsplit(".", 1)[0]
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                parts = package.split(".")[: len(package.split(".")) - node.level + 1]
                base = ".".join([*parts, base] if base else parts)
            yield base
            yield from (f"{base}.{alias.name}" for alias in node.names)


def _calls_receipted(path: Path) -> bool:
    return any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "receipted"
        for node in ast.walk(ast.parse(path.read_text()))
    )


def _reached() -> dict[str, Path]:
    tools = ROOT / "packages/adapters/mcp/daimon"
    todo = [_module(path) for path in sorted(tools.rglob("*.py")) if _calls_receipted(path)]
    assert todo, "no tool calls `receipted`"
    reached: dict[str, Path] = {}
    while todo:
        module = todo.pop()
        if module in reached or (path := _path(module)) is None:
            continue
        reached[module] = path
        todo += [name for name in _imports(module, path) if name.startswith(FOLLOWED)]
    return reached


def _functions(tree: ast.AST, prefix: str = "") -> Iterator[tuple[str, ast.AST]]:
    for node in ast.iter_child_nodes(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield f"{prefix}{node.name}", node
            yield from _functions(node, f"{prefix}{node.name}.")
        elif isinstance(node, ast.ClassDef):
            yield from _functions(node, f"{prefix}{node.name}.")


def _own(function: ast.AST) -> Iterator[ast.AST]:
    """The nodes of `function`'s own body, not of a function defined inside it."""
    for node in ast.iter_child_nodes(function):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            yield node
            yield from _own(node)


def _called(function: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in _own(function):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name):
                names.add(node.func.id)
            elif isinstance(node.func, ast.Attribute):
                names.add(node.func.attr)
    return names


def _commits(function: ast.AST) -> bool:
    for node in _own(function):
        if isinstance(node, (ast.With, ast.AsyncWith)) and any(
            isinstance(item.context_expr, ast.Call)
            and isinstance(item.context_expr.func, ast.Attribute)
            and item.context_expr.func.attr == "begin"
            for item in node.items
        ):
            return True
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "commit"
        ):
            return True
    return False


def _found() -> tuple[set[str], dict[str, set[str]]]:
    """Each function that commits, and what each function found calls."""
    found: set[str] = set()
    calls: dict[str, set[str]] = {}
    for module, path in _reached().items():
        functions = dict(_functions(ast.parse(path.read_text())))
        helpers = {
            key.split(":", 1)[1]
            for key, (kind, _) in COMMITS.items()
            if kind == "helper" and key.startswith(f"{module}:")
        }
        for name, function in functions.items():
            called = _called(function)
            if _commits(function) or called & helpers:
                found.add(f"{module}:{name}")
                calls[f"{module}:{name}"] = called
    return found, calls


def test_every_commit_a_deadline_call_reaches_is_listed_with_how_it_stands() -> None:
    found, calls = _found()
    assert sorted(found - COMMITS.keys()) == [], "a new commit: list it in COMMITS, with why"
    assert sorted(COMMITS.keys() - found) == [], "listed, but no longer in the code"
    unchecked = [
        key for key, (kind, _) in COMMITS.items() if kind == "checked" and not calls[key] & CHECKS
    ]
    assert unchecked == [], "listed as checked, but it calls no check"
    assert all(why.strip() for _, why in COMMITS.values())


def test_a_commit_without_the_check_is_one_of_the_stated_exceptions() -> None:
    """A deadline call commits without the check only where this module's docstring says why;
    a new one is a design question, not a line to add here."""
    exceptions = {key for key, (kind, _) in COMMITS.items() if kind == "exception"}
    assert exceptions == {
        "daimon.data.store.receipts:write_unwritten_receipt",
        "daimon.core.changes.run:run_change",
        "daimon.core.changes.run:undo_change",
        "daimon.core.notebooks.take_down:press",
        "daimon.core.notebooks.take_down:settle_and_deliver",
    }
