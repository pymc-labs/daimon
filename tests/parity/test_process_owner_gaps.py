"""Executable record of which chat platforms hold their owner key by the shared rule.

`daimon.core.process_owner.hold_owner_key` keeps a process's owner key, beats, and gives the
key up for good when it cannot. Slack and Teams use it. The others are listed here with the reason;
when one moves to the shared rule, take it off the list rather than delete the record.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import importlib
import inspect
import os
from collections.abc import Coroutine
from pathlib import Path
from typing import Any

import pytest
from daimon.core import process_owner
from daimon.core.stores import discord_gateway_lease
from daimon.core.stores import worker_ownership as times
from daimon.core.stores.domain import CHAT_PLATFORMS

_ROOT = Path(__file__).resolve().parents[2] / "packages/adapters"
_SHARED = "hold_owner_key"

#: Chat platforms that do not use the shared rule: their own function, if any, and why.
_GAPS: dict[str, tuple[set[str], str]] = {
    "discord": (
        {"hold_worker_owner"},
        "gives up a retry budget after a failed beat, not at 140 s: its successor opens the "
        "gateway once the grace has passed, so the old process must be gone by then",
    ),
}


def _names(tree: ast.AST) -> set[str]:
    """Every name used or imported under `tree`, whatever an import calls it."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            names.add(node.attr)
        elif isinstance(node, ast.alias):
            names.add(node.name)
    return names


def _own_holders(tree: ast.AST, *, chat_adapter: bool) -> dict[str, ast.AST]:
    """Find advisory locks in chat adapters and owner-key locks elsewhere."""
    found: dict[str, ast.AST] = {}

    class Holders(ast.NodeVisitor):
        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            owner_arg = any(
                arg.arg == "owner_key" for arg in ast.walk(node.args) if isinstance(arg, ast.arg)
            )
            if (chat_adapter or owner_arg) and any(
                isinstance(part, ast.Constant)
                and isinstance(part.value, str)
                and "advisory_lock(" in part.value
                for part in ast.walk(node)
            ):
                # Count the holder once when its own lock helper is nested inside it.
                found[node.name] = node
                return
            self.generic_visit(node)

        visit_AsyncFunctionDef = visit_FunctionDef

    Holders().visit(tree)
    return found


def _holders(root: Path = _ROOT) -> tuple[set[str], dict[str, dict[str, ast.AST]]]:
    """The adapters that use the shared rule, and those with a holder of their own."""
    shared: set[str] = set()
    own: dict[str, dict[str, ast.AST]] = {}
    for path in root.glob("*/daimon/**/*.py"):
        adapter = path.relative_to(root).parts[0]
        source = path.read_text()
        if "advisory_lock(" not in source and _SHARED not in source:
            continue
        tree = ast.parse(source)
        if _SHARED in _names(tree):
            shared.add(adapter)
        if found := _own_holders(tree, chat_adapter=adapter in CHAT_PLATFORMS):
            own.setdefault(adapter, {}).update(found)
    return shared, own


def test_every_chat_platform_holds_its_owner_key_by_the_shared_rule_or_is_listed() -> None:
    shared, own = _holders()
    assert shared == CHAT_PLATFORMS - _GAPS.keys(), "a platform moved: update `_GAPS`"
    assert {adapter: set(found) for adapter, found in own.items()} == {
        platform: functions for platform, (functions, _why) in _GAPS.items() if functions
    }, "an adapter holds an owner key by a rule of its own"


@pytest.mark.parametrize(
    "caller",
    [
        "from .runtime import take_lock as hold; hold(conn, owner_key)",
        "from .runtime import take_lock; helper = take_lock; helper(conn, owner_key)",
        "from .runtime import take_lock\n"
        "async def start(conn, key):\n"
        "    await take_lock(conn, key)\n",
    ],
    ids=["import-alias", "helper", "other-caller"],
)
def test_teams_cannot_hide_its_own_lock_behind_another_caller(tmp_path: Path, caller: str) -> None:
    package = tmp_path / "teams" / "daimon" / "adapters" / "teams"
    package.mkdir(parents=True)
    (package / "runtime.py").write_text(
        "from daimon.core.process_owner import hold_owner_key as hold\n"
        "async def take_lock(conn, key):\n"
        "    await conn.execute(text('SELECT pg_try_advisory_lock(:key)'), {'key': key})\n"
    )
    (package / "caller.py").write_text(caller)

    shared, own = _holders(tmp_path)

    assert shared == {"teams"}
    assert {adapter: set(found) for adapter, found in own.items()} == {"teams": {"take_lock"}}


def test_discord_is_gone_before_the_grace_ends() -> None:
    """The reason for its own rule: these are the times it runs on, and what they add up to."""
    holder = _holders()[1]["discord"]["hold_worker_owner"]
    assert {name for name in _names(holder) if name.startswith("OWNER_")} == {
        "OWNER_PROBE_INTERVAL_S",
        "OWNER_PROBE_TIMEOUT_S",
        "OWNER_RETRY_BUDGET_S",
        "OWNER_LOSS_GRACE_S",
        "OWNER_HARD_EXIT_S",
    }
    gives_up_s = (
        times.OWNER_PROBE_INTERVAL_S + times.OWNER_PROBE_TIMEOUT_S + times.OWNER_RETRY_BUDGET_S
    )
    assert gives_up_s == 40
    assert gives_up_s + times.OWNER_HARD_EXIT_S < times.OWNER_LOSS_GRACE_S


def test_an_owner_watch_gives_up_through_the_shared_helper() -> None:
    """`_within` cuts the connection. asyncio's own limits only cancel, and a cancelled statement
    waits without a limit for a server that the network hides."""
    watches = {
        **{
            f"{adapter}.{name}": node
            for adapter, own in _holders()[1].items()
            for name, node in own.items()
        },
        **{
            module.__name__: ast.parse(Path(module.__file__).read_text())
            for module in (process_owner, discord_gateway_lease)
        },
    }
    assert {name: _names(tree) & {"timeout", "wait_for"} for name, tree in watches.items()} == {
        name: set[str]() for name in watches
    }
    assert {
        name for name, tree in watches.items() if _names(tree) & {"_within", "within", "alone"}
    } == set(watches)


@pytest.mark.parametrize(
    ("module", "start", "given", "limit_s"),
    [
        ("discord.__main__", "run", "hard_exit", 100),
        ("slack.__main__", "run", "hard_exit", 100),
        ("teams.__main__", "run", "hard_exit", 100),
        # Its closing steps alone may take 150 s.
        ("scheduler.main", "run_sync", "_hard_exit", 200),
    ],
)
def test_every_service_ends_for_certain_once_it_stops(
    module: str, start: str, given: str, limit_s: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only the service's own start hands in the real exit, so that no test can end pytest."""
    handed_in: list[process_owner.HardExit] = []

    def run(main: Coroutine[Any, Any, object]) -> int:
        frame = inspect.getcoroutinelocals(main)
        handed_in.append(frame[given])
        main.close()
        return 0

    monkeypatch.setattr(asyncio, "run", run)
    with contextlib.suppress(SystemExit):
        getattr(importlib.import_module(f"daimon.adapters.{module}"), start)()
    [hard_exit] = handed_in
    assert (hard_exit.exit_process, hard_exit.limit_s) == (os._exit, limit_s)
