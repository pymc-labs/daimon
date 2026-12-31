"""A contained decision cannot own a second reader of live connection policy."""

from __future__ import annotations

import ast
import uuid
from collections import Counter
from pathlib import Path
from typing import cast

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.contained_access import decide_contained
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.stores.domain import Role

_CORE = Path(__file__).parents[1] / "daimon/core"
_CONTAINED = (
    _CORE / "contained_run.py",
    _CORE / "stores/contained_run.py",
    Path(__file__).parents[2] / "adapters/mcp/daimon/adapters/mcp/contained_access.py",
)
# These rows belong to the live connection, approval, share, and rule readers.
_LIVE_TABLES = frozenset(
    {
        "Connection",
        "ConnectionApproval",
        "ConnectionConsent",
        "ConnectionShare",
        "ConnectionTool",
        "AgentToolRuleRecord",
    }
)
_SECOND_READERS = frozenset(
    {"connector_allows", "consent_for_server", "connection_for_server", "list_connections"}
)


def test_contained_modules_do_not_query_live_policy_tables() -> None:
    for path in _CONTAINED:
        tree = ast.parse(path.read_text())
        imported = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "daimon.core._models"
            for alias in node.names
            if alias.name in _LIVE_TABLES
        }
        used = {
            node.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Name) and node.id in _LIVE_TABLES | _SECOND_READERS
        }
        assert not imported and not used, (path, sorted(imported | used))


# Every production function that reads what an agent may use | the filter it puts on that read
# for a private job, or why no private job gets there. `_use` is `look`'s own read.
_FILTERED = "private_use"
_READERS = {
    ("mcp/tools/connection_use.py", "look"): _FILTERED,
    ("mcp/contained_access.py", "_live_connections"): _FILTERED,
    ("core/connections/calls.py", "_reach"): _FILTERED,
    ("core/connections/calls.py", "_same_target"): _FILTERED,
    ("core/connections/turn_line.py", "connections_line"): _FILTERED,
    ("mcp/tools/connection_use.py", "copy_connection_skill"): "refuses a private job first",
    ("mcp/tools/connection_use.py", "_stop"): "a person's own turn",
    ("mcp/tools/connection_use.py", "use_my_connections_impl"): "waits for a press",
    ("mcp/tools/connection_forms.py", "_in_use"): "a person asks on a card",
    ("mcp/tools/connections.py", "_theirs"): "a person asks",
    ("mcp/tools/connections.py", "show_connection_impl"): "a person asks",
    ("core/connections/agent_safety.py", "connection_card"): "a card for a person",
    ("core/connections/named_context.py", "__call__"): "`turn.run._connections` skips it",
    ("core/connections/turn_line.py", "app_reads_company_data"): "a person's coding tool",
    ("core/workflows/connected.py", "behind"): "a workflow step",
}


def test_every_reader_of_an_agents_connections_is_listed() -> None:
    """A new one is filtered as `look` is, or says here why no private job gets there. This is
    also how the owner's withdrawn yes closes both kinds of private read: one filter drops it."""
    roots = {"core": _CORE, "mcp": _ADAPTER}
    found: dict[tuple[str, str], bool] = {}
    made: set[str] = set()
    for root, base in roots.items():
        for path in base.rglob("*.py"):
            name = f"{root}/{path.relative_to(base).as_posix()}"
            for function in ast.walk(ast.parse(path.read_text())):
                if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
                    continue
                called = {
                    ast.unparse(node.func).split(".")[-1]
                    for node in ast.walk(function)
                    if isinstance(node, ast.Call)
                }
                if "AgentUse" in called:
                    made.add(name)
                reads = "agent_use" in called or (
                    name == "mcp/tools/connection_use.py" and "_use" in called
                )
                if reads and function.name not in {"_use", "behind_of"}:
                    found[name, function.name] = _FILTERED in called
    assert found == {reader: how == _FILTERED for reader, how in _READERS.items()}
    assert made == {"core/connections/agent_use.py"}


async def test_ordinary_credential_never_builds_a_contained_turn() -> None:
    identity = AuthIdentity(account_id=uuid.uuid4(), tenant_id=uuid.uuid4(), role=Role.USER)
    # A runtime without a session or provider is sufficient: the ordinary branch touches neither.
    assert await decide_contained(cast(McpRuntime, object()), identity) is None


_ADAPTER = _CONTAINED[-1].parent

# Entrance | target used before any network request, or the contained refusal.
# what_can_i_use, find_tools | look's exact workspace Reach
# use_tool, make_change | the exact workspace Reach, refreshed by ID and URL
# connection sign-in and stop | the exact workspace Reach, or refusal before the card
# connection skill copy, declared skill import | no grant for connector resources
# direct connector list and call | the selected declared Connector, bypassing the cache
# nested sender and hosted receiver | the workspace target with the same receiver URL
_DIALS = {
    "tools/connection_use.py": {
        ("call", "self._call_at", "self.reach"),
        ("copy_connection_skill", "copy_skill", "connection"),
    },
    "tools/skill_uploads.py": {
        ("_load_mcp_skill", "fetch_server_skill", "access.endpoint"),
    },
    "connector_relay.py": {
        ("_handle_message", "self._open", "connector.url"),
    },
    "tools/server_skills.py": {("fetch", "fetch_server_skill", "endpoint")},
    # These use separate authorization: a watch worker, the coding tool connection
    # hub or the ordinary connection branch, and the file access route.
    "watch_polling.py": {("call_tool", "calls.call", "self.server.name")},
    "connection_tools.py": {
        ("call", "self._call_at", "self.reach.handle"),
        ("_call_at", "calls.call", "destination"),
    },
    "file_access.py": {("allow", "self._open", "row")},
}
_SINKS = {
    "calls.call": 2,
    "copy_skill": 2,
    "fetch_server_skill": 1,
    "self._open": 0,
    "self._call_at": 0,
}


def _dials(code: str) -> Counter[tuple[str, str, str]]:
    tree = ast.parse(code)
    names: dict[str, str] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Import | ast.ImportFrom):
            continue
        for alias in node.names:
            original = alias.name.split(".")[-1]
            canonical = (
                "calls.call"
                if isinstance(node, ast.ImportFrom)
                and node.module == "daimon.core.connections.calls"
                and alias.name == "call"
                else original
            )
            if alias.asname is not None or isinstance(node, ast.ImportFrom):
                names[alias.asname or original] = canonical

    def name(node: ast.expr) -> str:
        parts = ast.unparse(node).split(".")
        resolved = ".".join((names.get(parts[0], parts[0]), *parts[1:]))
        return "partial" if resolved == "functools.partial" else resolved

    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for dest in node.targets:
                if isinstance(dest, ast.Name):
                    source = name(node.value)
                    if source in _SINKS or source == "partial":
                        names[dest.id] = source

    found: Counter[tuple[str, str, str]] = Counter()
    awaited = {node.value for node in ast.walk(tree) if isinstance(node, ast.Await)}
    for function in ast.walk(tree):
        if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        body: list[ast.AST] = list(reversed(function.body))
        while body:
            node = body.pop()
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                continue
            body.extend(ast.iter_child_nodes(node))
            if not isinstance(node, ast.Call):
                continue
            callee, args = name(node.func), node.args
            if callee == "partial" and args:
                callee, args = name(args[0]), args[1:]
            elif callee == "calls.call" and node not in awaited:
                # The connection call is async. CallLog.call is a context manager.
                continue
            if callee in _SINKS:
                index = _SINKS[callee]
                destination = ast.unparse(args[index]) if len(args) > index else "<keyword>"
                found[function.name, callee, destination] += 1
    return found


def test_contained_dial_sites_are_listed() -> None:
    for path in _ADAPTER.rglob("*.py"):
        relative = path.relative_to(_ADAPTER).as_posix()
        assert _dials(path.read_text()) == Counter(_DIALS.get(relative, set())), relative


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            "from daimon.core.connections import calls as live\n"
            "async def call(): await live.call(deps, caller, unverified, tool, args)",
            ("call", "calls.call", "unverified"),
        ),
        (
            "from daimon.core.connections.calls import call as send\n"
            "async def another(): await send(deps, caller, unverified, tool, args)",
            ("another", "calls.call", "unverified"),
        ),
        (
            "async def helper(url): return await self._open(url, token)\n"
            "async def another(): return await helper(unverified)",
            ("helper", "self._open", "url"),
        ),
        (
            "from functools import partial as bind\n"
            "async def another(): return bind(self._open, unverified, token)",
            ("another", "self._open", "unverified"),
        ),
    ],
)
def test_dial_scan_rejects_unlisted_destinations(
    source: str, expected: tuple[str, str, str]
) -> None:
    assert _dials(source) == Counter({expected: 1})
    for listed in _DIALS.values():
        assert _dials(source) - Counter(listed) == Counter({expected: 1})
