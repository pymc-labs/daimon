"""The workspace a server's copy lives in comes from one function, `discord_workspace`: the
one `daimon sources` places and finds a source by, and the one the chat process's mark writer
writes in. Were they two, a copy could sit in a workspace the writer never marks, and its
deleted messages would stay readable.

Found from the code: the functions of core and the data package that the writer
(`store_writer`) and each source command call, through their module's own functions.
"""

from __future__ import annotations

import ast
import inspect
import textwrap
from collections.abc import Callable
from types import ModuleType
from typing import Any

import pytest
from daimon.adapters.cli.commands import sources as source_commands
from daimon.adapters.discord import data_changes

SHARED = "daimon.core.ma_identity.discord_workspace"


def _called(
    module: ModuleType, function: Callable[..., Any], seen: set[str] | None = None
) -> set[str]:
    """The `daimon.core` and `daimon.data` functions `function` calls by name, resolved in
    its module, through the module's own functions it calls."""
    seen = set() if seen is None else seen
    seen.add(function.__name__)
    tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
    names = {
        n.func.id
        for n in ast.walk(tree)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
    }
    found: set[str] = set()
    for name in names - seen:
        target = getattr(module, name, None)
        where = getattr(target, "__module__", "") or ""
        if inspect.isfunction(target) and where == module.__name__:
            found |= _called(module, target, seen)
        elif callable(target) and where.startswith(("daimon.core", "daimon.data")):
            found.add(f"{where}.{getattr(target, '__qualname__', name)}")
    return found


def test_the_writer_finds_a_servers_workspace_by_the_shared_function() -> None:
    assert SHARED in _called(data_changes, data_changes.store_writer)


@pytest.mark.parametrize("command", ["run_start", "run_publish", "run_status"])
def test_each_source_command_places_a_server_by_the_shared_function(command: str) -> None:
    assert SHARED in _called(source_commands, getattr(source_commands, command))
