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

It lives with the data package's tests: the data suite runs on a change to any package it
reads (core, data, the adapters).

The scan finds the modules from the code: those that call `receipted`, then what they import
within the packages that hold copied content and the changes made to it. In them it finds each
commit site: an `async with ... .begin()` block, a `.commit()` call, or a call of a function
the module lists as a helper. `COMMITS` lists each function's sites in the order they appear,
each with how it stands, so a new site fails until it is listed, even in a listed function,
and a listed site the code no longer has fails too. A site listed as checked needs a check
of its own: a call of the check after the site before it and before its own commit (the end
of a `begin` block, or the call).
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path
from typing import Literal

ROOT = Path(__file__).resolve().parents[3]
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

#: Each function's commit sites, in the order they appear in it, with how each stands.
COMMITS: dict[str, tuple[tuple[Kind, str], ...]] = {
    "daimon.data.store.receipts:_commit": (
        (
            "helper",
            "the commit of a receipt's transaction, for `commit_with_receipt` and "
            "`write_unwritten_receipt`",
        ),
    ),
    "daimon.data.store.receipts:commit_with_receipt": (
        (
            "checked",
            "the one commit of what a call decided: `Deadline.last_check` runs just before it",
        ),
    ),
    "daimon.data.store.receipts:write_unwritten_receipt": (
        (
            "exception",
            "the receipt of a call that ended without one, committed alone with no item: it "
            "lets nothing out and changes nothing, late or not",
        ),
    ),
    "daimon.core.changes.run:_run": (
        (
            "exception",
            "`run_change`'s transaction: a rename commits inside it through "
            "`record_and_commit`, after the check; at its end a day that moved meanwhile "
            "commits only the failed attempt's journal note (no title changed, nothing let "
            "out), and a refusal a transaction that wrote nothing. Its lock waits end with the "
            "call's time (`wait_s`, the deadline's `left`); one that ends rolls it all back",
        ),
    ),
    "daimon.core.changes.run:_undo": (
        (
            "exception",
            "`undo_change`'s transaction: a restore commits inside it through "
            "`record_and_commit`, after the check; at its end a day changed since commits only "
            "the failed attempt's journal note (no title changed, nothing let out), and a "
            "refusal a transaction that wrote nothing. Its lock waits end with the call's time "
            "(`wait_s`, the deadline's `left`); one that ends rolls it all back",
        ),
    ),
    "daimon.core.notebooks.take_down:press": (
        (
            "exception",
            "a notebook's take-down behind `undo_change` commits its claim itself; it shows "
            "no stored company data, and the scheduler may finish the claim after the call, "
            "the safe direction for removing a published notebook",
        ),
    ),
    "daimon.core.notebooks.take_down:settle_and_deliver": (
        ("exception", "a take-down keeps the host's first proved answer: no stored company data"),
        (
            "exception",
            "a take-down's settlement, for `press` within the call or for the scheduler after "
            "it: no stored company data, and finishing late is safe",
        ),
    ),
    "daimon.core.notebooks.take_down:record_publication": (
        ("outside", "a notebook's publish journals its link; no deadline call publishes"),
    ),
    "daimon.core.notebooks.take_down:redrive": (
        ("outside", "the scheduler's pass over open take-downs: it reads them"),
        ("outside", "the scheduler's pass over open take-downs: it settles one"),
    ),
    "daimon.data.live_read:asker_at": (
        (
            "reads",
            "an add-on read loads the asker's identity facts; its release commits through "
            "`commit_with_receipt`",
        ),
    ),
    "daimon.data.read_tool:read_demo": (
        (
            "reads",
            "after the receipt's commit, a read that found nothing reads where the asker's "
            "server's copy stands, to say why; it lets out no stored words, and reading it "
            "there keeps the release, the clock and the commit with nothing between",
        ),
    ),
    "daimon.data.store.read:check_directory": (
        ("reads", "checks that the directory holds main's facts as they stand"),
    ),
    "daimon.data.store.embeddings:embed_pending": (
        ("outside", "the copy worker picks the chunks to embed; no deadline call writes them"),
        ("outside", "the copy worker writes their embeddings; no deadline call writes them"),
    ),
    "daimon.data.store.search_setup:_transaction": (
        ("outside", "the search setup's migration step"),
    ),
    "daimon.adapters.mcp.tools._channel_policy:ChannelReadPolicy.record_reach": (
        (
            "outside",
            "a live channel read latches the turn in main's database; no deadline call reads live",
        ),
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


type Position = tuple[int, int]


def _at(node: ast.AST) -> Position:
    return (getattr(node, "lineno", 0), getattr(node, "col_offset", 0))


def _end(node: ast.AST) -> Position:
    return (getattr(node, "end_lineno", 0) or 0, getattr(node, "end_col_offset", 0) or 0)


def _name(call: ast.Call) -> str | None:
    if isinstance(call.func, ast.Name):
        return call.func.id
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return None


def _sites(function: ast.AST, helpers: set[str]) -> list[tuple[Position, Position]]:
    """Each commit site of `function`'s own body, in order: where it starts, and where it
    commits (a `begin` block at its end, a call where it is made)."""
    sites: list[tuple[Position, Position]] = []
    for node in _own(function):
        if isinstance(node, (ast.With, ast.AsyncWith)) and any(
            isinstance(item.context_expr, ast.Call) and _name(item.context_expr) == "begin"
            for item in node.items
        ):
            sites.append((_at(node), _end(node)))
        elif isinstance(node, ast.Call) and _name(node) in {"commit", *helpers}:
            sites.append((_at(node), _at(node)))
    return sorted(sites)


def _checked(function: ast.AST, sites: list[tuple[Position, Position]]) -> list[bool]:
    """Whether each site has a check of its own: after the site before it commits, and before
    this one does."""
    checks = sorted(
        _at(node) for node in _own(function) if isinstance(node, ast.Call) and _name(node) in CHECKS
    )
    ends = [(0, 0), *(commit for _, commit in sites)]
    return [
        any(ends[i] <= check < commit for check in checks) for i, (_, commit) in enumerate(sites)
    ]


def _found() -> dict[str, list[bool]]:
    """Each function that commits, with whether each of its sites, in order, is checked."""
    found: dict[str, list[bool]] = {}
    for module, path in _reached().items():
        functions = dict(_functions(ast.parse(path.read_text())))
        helpers = {
            key.split(":", 1)[1]
            for key, sites in COMMITS.items()
            if key.startswith(f"{module}:") and any(kind == "helper" for kind, _ in sites)
        }
        for name, function in functions.items():
            if sites := _sites(function, helpers):
                found[f"{module}:{name}"] = _checked(function, sites)
    return found


def test_every_commit_a_deadline_call_reaches_is_listed_with_how_it_stands() -> None:
    found = _found()
    assert sorted(found.keys() - COMMITS.keys()) == [], "a new commit: list it in COMMITS, with why"
    assert sorted(COMMITS.keys() - found.keys()) == [], "listed, but no longer in the code"
    counts = {
        key: (len(found[key]), len(COMMITS[key]))
        for key in COMMITS
        if len(found[key]) != len(COMMITS[key])
    }
    assert counts == {}, "found and listed commit sites differ: list each site, with why"
    unchecked = [
        f"{key} #{at + 1}"
        for key, sites in COMMITS.items()
        for at, (kind, _) in enumerate(sites)
        if kind == "checked" and not found[key][at]
    ]
    assert unchecked == [], "listed as checked, but no check of its own runs before it"
    assert all(why.strip() for sites in COMMITS.values() for _, why in sites)


def test_a_commit_without_the_check_is_one_of_the_stated_exceptions() -> None:
    """A deadline call commits without the check only where this module's docstring says why;
    a new one is a design question, not a line to add here."""
    exceptions = {
        f"{key} #{at + 1}"
        for key, sites in COMMITS.items()
        for at, (kind, _) in enumerate(sites)
        if kind == "exception"
    }
    assert exceptions == {
        "daimon.data.store.receipts:write_unwritten_receipt #1",
        "daimon.core.changes.run:_run #1",
        "daimon.core.changes.run:_undo #1",
        "daimon.core.notebooks.take_down:press #1",
        "daimon.core.notebooks.take_down:settle_and_deliver #1",
        "daimon.core.notebooks.take_down:settle_and_deliver #2",
    }
