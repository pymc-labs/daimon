"""A contained decision cannot own a second reader of live connection policy."""

from __future__ import annotations

import ast
import uuid
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.contained_access import (
    Offer,
    _route,  # pyright: ignore[reportPrivateUsage]
    decide_contained,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.contained_run import UNDECIDED
from daimon.core.mcp_hold import HELD_TOOL_ALLOWLIST
from daimon.core.stores.domain import Role
from daimon.core.tool_safety import APPROVAL_TOOLS, ToolCall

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
    ("core/workflows/connected.py", "step_server"): "a workflow step",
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


# Each live fact a contained decision reads | the one function that reads it | an ordinary
# route that asks the same function, or None for one of `_INSIDE`. The decision only cuts what
# the function says.
_LIVE_FACTS = {
    "the credential's row": ("get_mcp_token", "mcp/auth/verifier.py"),
    "whether the row ended": ("ended_row", "mcp/auth/verifier.py"),
    "the turn and its place": ("live_asker", "mcp/tools/connection_use.py"),
    "an agent Daimon keeps": ("definition_now", None),
    "an agent its provider keeps": ("read_agent_source", "mcp/connector_relay.py"),
    "the agent's servers and tool levels": ("connectors_of", "mcp/connector_relay.py"),
    "servers moved since the turn began": ("still_served", "mcp/connector_relay.py"),
    "how a server's agent is found": ("finds_agent_by_id", "mcp/connector_relay.py"),
    "servers a run may dial": ("dialled_servers", "core/turn/runtime_manifest.py"),
    "connections, shares and yeses": ("agent_use", "mcp/tools/connection_use.py"),
    "a private job's connections": ("private_use", "mcp/tools/connection_use.py"),
    "a private job's reads": ("attached_reads", "mcp/tools/connection_use.py"),
    "a connection's registered server": ("server_of", "core/connections/upstream.py"),
    "who uses a connection, under which rules": ("caller_of", "mcp/tools/connection_use.py"),
    "what a connection's call would be told": ("reads_let_through", None),
    "what a data server's route would be told": ("hosted_run_reads", None),
    "what the relay tells a call": ("turn_verdict", "mcp/connector_relay.py"),
    "skills the conversation loads": ("session_skills_with_origin", "mcp/tools/skill_loading.py"),
    "a channel's skills": ("list_channel_skills", "core/channel_skills.py"),
    "which of them the agent gets": ("applicable_skills", "core/channel_skills.py"),
    "the agent's names": ("build_agent_ref", "core/turn/admission.py"),
    "Daimon's tools the agent has": ("get_enabled_daimon_tools", "mcp/middleware/mcp_identity.py"),
    "Daimon's tools the place leaves": ("place_toolset", "mcp/tools/_session_gate.py"),
    "whether the agent is isolated": ("is_isolated", "mcp/middleware/isolated_tools.py"),
    "Daimon's tools a run adds": ("run_tools", "mcp/search_transform.py"),
    "Daimon's tools a private job keeps": ("private_names_for", "mcp/search_transform.py"),
    "rules on Daimon's tools": ("unattended_agent_decider", "core/turn/unattended.py"),
    "rules on a watch's reads": ("watch_posture", "core/turn/run.py"),
    "the rules of a watch's turn": ("origin_rule_lookup", "mcp/middleware/host_call_gate.py"),
    "the channel whose rules count": ("channel_for_tool_rules", "core/turn/run.py"),
    "whether the run still stands": ("authority_or_unread", None),
    "whether a turn has memory": ("memory_turn", "mcp/tools/agent_memory.py"),
    "whether Discord is connected": ("_require_bot_token", "mcp/tools/discord/_read.py"),
    "whether a Discord server is served": ("unserved", "core/discord_admission.py"),
    "the Discord server": ("_require_guild_id", "mcp/tools/discord/_read.py"),
    "what the run may read": ("load_read_policy", "mcp/tools/channels.py"),
    "the room it is kept to": ("load_isolation_view", "mcp/tools/here.py"),
    "whether the docs are here": ("docs_installed", "core/self_knowledge.py"),
    "whether the provider's skills can be read": ("anthropic_configured", "core/roster.py"),
}
# Only a contained run asks these: what each reads with | an ordinary route that reads with it.
_INSIDE = {
    ("definition_now", "core/contained_run.py"): {"resolve": "mcp/connector_relay.py"},
    ("reads_let_through", "core/connections/calls.py"): {
        "let_in": "core/connections/calls.py",
        "_listed": "core/connections/calls.py",
        "_planned": "core/connections/calls.py",
        "_ready": "core/connections/calls.py",
    },
    # Whom a signed server lists, by the name its relay asks with, and what goes to the router.
    ("dialled_servers", "core/signed_server_access.py"): {
        "caller_refusal": "mcp/identity_relay.py",
        "routed_through_app": "mcp/connector_relay.py",
    },
    # The credential and the proof a private job's call of a data server is decided by.
    ("_hosted_dm_fire", "mcp/tools/_live_asker.py"): {
        "run_credential": "mcp/connector_relay.py",
        "dm_routine": "core/door_routine.py",
        "prove_dm_routine": "core/door_routine.py",
    },
    ("hosted_run_reads", "core/door_private_execution.py"): {
        "_hosted_connections": "core/door_private_execution.py",
        "_hosted_agent_reads": "core/door_private_execution.py",
        "operator_permits_door_read": "core/door_routine.py",
    },
    ("_private_authority", "core/contained_run.py"): {
        "get_routine": "core/routine_place.py",
        "private_run_authority": None,  # the run's own proof, as `private_run` reads it
    },
    ("_watch_authority", "core/contained_run.py"): {
        "get_session_origin": "mcp/connector_relay.py",
        "live_conversation": "core/continuity/watch_turn.py",
        "watch_delivery_place": "core/continuity/watch_turn.py",
        "watch_runs": "core/caller.py",
    },
}
# Calls that read nothing live: they shape what was read, or check the signed grant.
_PURE = frozenset(
    {
        "AgentIdentity", "ConnectionTarget", "ContainedDecision", "DeclaredTarget", "FeaturePlace.of",
        "Refused", "ToolCall", "ToolError", "admits", "agent_facts", "dataclass", "contained_identity_from_claims", "datetime.now",
        "declares_servers", "derive_agent_uuid", "has_new_own_tools", "is_record", "mark_undecided",
        "parse_contained_claim",
        "replace", "uuid.UUID", "verified_grant",
    }
)  # fmt: skip
_LOCAL = frozenset(
    {
        "_Own", "_Unread", "_agent_kept_elsewhere", "_connection_runs", "_declared_runs", "_let_through", "_live_connections",
        "_live_own", "_live_skills", "_own_opens", "_reaches", "_route", "decide", "decide_contained",
        "lets", "opens", "read", "runs",
    }
)  # fmt: skip
_BUILTINS = frozenset(
    {
        "any",
        "bool",
        "dict",
        "frozenset",
        "isinstance",
        "iter",
        "len",
        "next",
        "set",
        "str",
        "tuple",
    }
)
# What the decision takes from the objects themselves: settings by name, the database and
# provider only to hand on, and of the agent only what goes to a function above.
_TAKEN = {
    "runtime": {
        "client", "connections", "session_factory", "settings.mcp.public_url",
        "settings.mcp_identity", "settings.self_knowledge.docs_root", "settings.tool_safety",
        "settings",
    },
    "agent": {"metadata", "name", "skills"},
    "definition": {"model.provider"},
    "deps": {"upstream.clock", "upstream.sessions"},
    "session": set[str](),
    "read": set[str](),
    "record": set[str](),
}  # fmt: skip


def _live_reads(source: str) -> tuple[set[str], dict[str, set[str]]]:
    """Every function the module calls that is not a method of a value it holds, and every
    attribute it takes from the objects that could be read live."""
    tree = ast.parse(source)
    names: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom | ast.Import):
            for alias in node.names:
                names[alias.asname or alias.name] = alias.name
    inner = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    called: set[str] = set()
    taken: dict[str, set[str]] = {name: set() for name in _TAKEN}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            # `set[str]()` builds a `set`.
            func = node.func.value if isinstance(node.func, ast.Subscript) else node.func
            callee = ast.unparse(func)
            root, _, rest = callee.partition(".")
            if not rest or root in names:
                called.add(names.get(root, root) + ("." + rest if rest else ""))
        if isinstance(node, ast.Attribute) and id(node) not in inner:
            root, _, rest = ast.unparse(node).partition(".")
            if root in taken:
                taken[root].add(rest)
    return called, taken


def _calls_in(path: str, *, inside: str | None = None, but: str | None = None) -> set[str]:
    """What the file calls: only `inside` one function, or anywhere `but` in one."""
    root, _, rest = path.partition("/")
    tree = ast.parse(({"core": _CORE, "mcp": _ADAPTER}[root] / rest).read_text())
    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }
    skipped = set(ast.walk(functions[but])) if but else set[ast.AST]()
    return {
        ast.unparse(node.func).split(".")[-1]
        for node in ast.walk(functions[inside] if inside else tree)
        if isinstance(node, ast.Call) and node not in skipped
    }


def test_a_contained_decision_reads_each_live_fact_as_an_ordinary_route_does() -> None:
    called, taken = _live_reads(_CONTAINED[-1].read_text())
    readers = {reader for reader, _ in _LIVE_FACTS.values()}
    assert called - _PURE - _LOCAL - _BUILTINS == readers
    assert taken == _TAKEN
    for reader, route in _LIVE_FACTS.values():
        assert route is None or reader in _calls_in(route), (reader, route)
    assert {reader for reader, route in _LIVE_FACTS.values() if route is None} == {
        "authority_or_unread", "definition_now", "hosted_run_reads", "reads_let_through",
    }  # fmt: skip
    # Whether the run stands is what its kind's own function reads: each kind's is in `_INSIDE`,
    # and the request check asks the same one.
    runs = ast.parse((_CORE / "contained_run.py").read_text())
    functions = {node.name: node for node in runs.body if isinstance(node, ast.AsyncFunctionDef)}
    asked = {
        name: {
            ast.unparse(node.func)
            for node in ast.walk(functions[name])
            if isinstance(node, ast.Call)
        }
        for name in ("authority", "authority_or_unread")
    }
    assert asked == {
        "authority": {"authority_or_unread"},
        "authority_or_unread": {"_KINDS.get", "kind.authority"},
    }
    kinds = {
        ast.unparse(node.args[0])
        for node in ast.walk(runs)
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "_Kind"
    }
    assert kinds == {name for name, path in _INSIDE if name.endswith("_authority")}
    for (function, path), readers_inside in _INSIDE.items():
        assert readers_inside.keys() <= _calls_in(path, inside=function), function
        for reader, route in readers_inside.items():
            if route is not None:
                others = _calls_in(route, but=function if route == path else None)
                assert reader in others, (reader, route)


@pytest.mark.parametrize(
    ("line", "fresh"),
    [
        ("from daimon.core.stores.skills import list_pins\nlist_pins(session)", "list_pins"),
        ("from daimon.core import authz\nauthz.agent_names(name, {})", "authz.agent_names"),
        ("from daimon.core.authz import agent_names as named\nnamed(name, {})", "agent_names"),
    ],
)
def test_the_live_fact_scan_sees_a_new_reader(line: str, fresh: str) -> None:
    called, _ = _live_reads(line)
    assert called == {fresh}


def test_the_live_fact_scan_sees_a_read_from_an_object() -> None:
    _, taken = _live_reads(
        "session.scalar(query)\nruntime.settings.watches.enabled\ndefinition.name"
    )
    assert (taken["session"], taken["runtime"], taken["definition"]) == (
        {"scalar"}, {"settings.watches.enabled"}, {"name"},
    )  # fmt: skip


# Each kind of thing a contained run is offered | the function that puts it in the decision |
# Daimon's tools a use goes through first | what decides the thing itself.
_OFFERS = {
    "own": (
        "decide_contained", (),
        {
            "unattended_agent_decider": "_live_own", "memory_turn": "_own_opens",
            "docs_installed": "_own_opens", "_require_bot_token": "_own_opens", "unserved": "_own_opens",
            "load_read_policy": "_own_opens", "load_isolation_view": "_own_opens",
        },
    ),
    "declared": (
        "_live_connections", (),
        {"watch_posture": "_declared_runs", "turn_verdict": "_declared_runs"},
    ),
    "connection": (
        "_live_connections", ("use_tool",),
        {"reads_let_through": "_connection_runs", "hosted_run_reads": "_connection_runs"},
    ),
    "skill": (
        "_live_skills", ("load_skill",),
        {"session_skills_with_origin": "_live_skills", "anthropic_configured": "_live_skills"},
    ),
}  # fmt: skip
_ACCESS = "mcp/contained_access.py"
_GATE = "mcp/middleware/capability_gate.py"
_IDENTITY = "mcp/middleware/mcp_identity.py"
_NEVER = "no contained run comes here"
_LATE = "only the call can tell, so the list may show more"
# Where the list is known to show more: it may keep a target whose call is then refused, never
# the other way. The call's own decider | what the list reads in its place | why they can differ.
_REFUSED = "the call refuses; the list may still show it"
_CORRECTED = "the relay, which lists by the call's own way, leaves it out at listing time"
_SHOWS_MORE: dict[str, tuple[tuple[str, str], tuple[str, str], str, str]] = {
    "what the server lists now": (
        ("core/connections/calls.py", "_listed"), (_ACCESS, "_connection_runs"),
        "a granted read that the server has since dropped or calls a change, or that has no stored "
        "row: the call checks the ordinary listing, which asks the server on a cache miss, and the "
        "list takes the grant's word", _REFUSED,
    ),
    "the address of a saved rule": (
        ("mcp/middleware/tool_rule_backstop.py", "tool_rule_refusal"), (_ACCESS, "_live_own"),
        "a deny saved with another spelling of Daimon's address: the call compares addresses, "
        "the list their text", _REFUSED,
    ),
    "where the agent may run": (
        ("core/door_private.py", "require_private_reader"),
        ("core/door_private_execution.py", "hosted_run_reads"),
        "an access policy that keeps the agent out of direct messages", _REFUSED,
    ),
    "whose execution it is": (
        ("core/door_execution.py", "identify_hosted_run"),
        ("core/door_private_execution.py", "hosted_run_reads"),
        "an execution now bound to another provider, or stopped by a person", _REFUSED,
    ),
    "the caller a signed server is told": (
        ("core/caller.py", "thread_wake"), ("core/contained_run.py", "_watch_authority"),
        "a report's turn whose record does not name the thread as its channel", _CORRECTED,
    ),
    "what kind of credential it is": (
        ("mcp/connector_relay.py", "record_connectors"),
        ("core/signed_server_access.py", "dialled_servers"),
        "an agent whose own process asks for approval, called with a credential that expects "
        "approval cards", _CORRECTED,
    ),
}  # fmt: skip
# Every step of a real call that can refuse it, by the function that takes it | what the list
# reads about the same thing, a row of `_SHOWS_MORE`, or why it reads nothing. A new step is given
# its place here. That the two agree is shown only where they are one function (`_LIVE_FACTS`,
# `_INSIDE`) or by a differential test, never by this table.
_CALL_STEPS: dict[tuple[str, str], dict[str, str]] = {
    # Around every tool of Daimon's: the listing asks `_live_own`.
    (_IDENTITY, "_resolve_request"): {
        "operator_denied_key": "unattended_agent_decider",
        "tool_rule_refusal": "the address of a saved rule",
        "own_tool_set_refusal": "get_enabled_daimon_tools",
    },
    (_IDENTITY, "_resolve_isolated"): {
        "isolated_tools": "place_toolset", "_dispatch_for_backend": "a function of this table",
    },
    (_IDENTITY, "_resolve_held"): {
        "held_tool_refusal": "it keeps every tool a use goes through",
        "_dispatch_for_backend": "a function of this table",
    },
    (_IDENTITY, "_dispatch_for_backend"): {
        "_run_backend": _LATE, "_require_host_call_gate": _NEVER, "ask": _NEVER,
        "confirmation_gated_tools": _NEVER, "needs_host_gate": _NEVER, "run_confirmed": _NEVER,
    },
    (_GATE, "on_call_tool"): {
        "admitted_identity": "unattended_agent_decider",
        "step_refusal": _NEVER,
        "routine_privacy": "private_names_for",
        "_after_company_data": _NEVER,
        "_off_here": "place_toolset",
    },
    # Inside `use_tool`: `_live_connections`, then `_connection_runs`.
    ("mcp/tools/connection_use.py", "look"): {
        "decide_contained": "a function of this table",
        "_asks": "live_asker", "_use": "agent_use", "private_use": "private_use",
        "attached_reads": "attached_reads", "caller_of": "caller_of",
        "connection_for": "a function of this table", "find_here": _NEVER,
    },
    ("mcp/tools/connection_use.py", "call"): {
        "routine_privacy": "private_names_for", "attached_reads": "attached_reads",
        "fit": "attached_reads", "require_card_in": _NEVER, "require_older_than_card": _NEVER,
        "_call_at": "a function of this table",
        "call": _NEVER,
    },
    ("core/connections/calls.py", "call"): {
        "_listed": "what the server lists now", "_ready": "reads_let_through",
        "_same_target": "reads_let_through", "_steps_own": _NEVER,
        "open_upstream": _LATE, "sending": _LATE, "call_tool_result": _LATE,
    },
    # Inside a memory tool: `_own_opens`. `test_contained_own_tools.py` calls every tool.
    ("mcp/tools/agent_memory.py", "open_host_memory"): {
        "memory_turn": "memory_turn",
        **dict.fromkeys(
            (
                "HostMemory", "HostMemoryPlace", "audience_memory_read_only",
                "choose_store", "derive_agent_uuid", "get_routine", "mounts_personal_memory",
                "of", "on", "origin_place", "private_chat_shared_memory_read_only",
                "require_turn_origin", "resolve_features", "routine_of_scope", "session_factory",
            ),
            _NEVER,
        ),
    },
    # Inside `load_skill`: `_live_skills`.
    ("mcp/tools/skill_loading.py", "load_skill"): {
        "visible_skills_identity": "session_skills_with_origin",
        "session_skills": "session_skills_with_origin",
        "_find": _LATE, "fetch_skill_files": _LATE,
    },
    # At the relay: `_declared_runs`.
    ("mcp/connector_relay.py", "_call"): {
        "turn_verdict": "turn_verdict",
        "running_step_decider": _NEVER, "_ask": _NEVER, "_run_confirmed": _NEVER,
        "_find": _LATE, "schema_problem": _LATE, "open": _LATE, "call_tool_result": _LATE,
    },
}  # fmt: skip
_SAME = "the relay's own list comes this way too"
_STATE = "the deployment, the process, or what Discord says at that moment"
# The rest of the way, to where the request leaves: each function the list does not call itself |
# how many points it can stop at (`_points`) | what they are, but for those about the run | for
# each of those, what the list reads about the same thing, or a row of `_SHOWS_MORE`. A new refusal
# changes the count: give it its place here, and then count again.
_WALKED: dict[tuple[str, str], tuple[int, str, dict[str, str]]] = {
    # A watch's call of its agent's own signed server.
    ("mcp/connector_relay.py", "_answer"): (6, _SAME, {}),
    ("mcp/connector_relay.py", "_handle_message"): (91, _SAME, {
        # And, with `connection`, a private job's call of a workspace connection.
        "isinstance(run, SignedRefused)": "run_credential",
        "turn.platform == 'discord'": "live_asker",
        "not turn.shared": "live_asker",
        "not turn.held": "live_asker",
        "origin is not None": "live_asker",
        "origin is not None and str(origin.id) == turn.chat_session_id": "live_asker",
        "origin is not None and origin.attended == (run is None)": "prove_dm_routine",
        "isinstance(asker, str) and bool(asker.strip())": "prove_dm_routine",
        "served is not None": "attached_reads",
        "served is not None and served[1].workspaces == workspace": "_hosted_connections",
        "run is not None or not write_call": "attached_reads",
        "connector.url != target.connector.url": "what kind of credential it is",
    }),
    ("mcp/connector_relay.py", "_signed_request"): (2, _SAME, {}),
    ("mcp/provider_signing.py", "provider_caller"): (15, _SAME, {
        "turn.shared": "live_asker", "turn.held": "live_asker",
    }),
    ("mcp/provider_signing.py", "signed_server"): (4, _SAME, {
        "server is None": "dialled_servers", "isinstance(server, DoorServer)": "dialled_servers",
    }),
    ("mcp/provider_signing.py", "check"): (2, _SAME, {}),
    ("mcp/identity_relay.py", "decide"): (18, _SAME, {
        "caller.hold is not None": "live_asker", "unlisted is not None": "caller_refusal",
        "not isinstance(who, Verified)": "the caller a signed server is told",
    }),
    ("mcp/identity_relay.py", "_closed"): (9, _SAME, {}),
    ("mcp/identity_relay.py", "send"): (9, _STATE, {}),
    # A private job's `use_tool`, after `calls.call`.
    ("mcp/door_sender.py", "call_tool_result"): (7, _STATE, {"claims is None": "live_asker"}),
    ("mcp/connector_relay.py", "_session_request"): (19, _STATE, {
        "self._contained_destination(served[1].url)": "server_of",
        "not is_eval_tenant(credential.tenant_id)": "live_asker",
        "served[1].workspaces == frozenset({workspace})": "_hosted_connections",
        "self._calls_declared_write(key, message, claims, room_only=not credential.unattended)":
            "attached_reads",
    }),
    ("mcp/door_relay.py", "handle_door_request"): (48, _STATE, {}),
    ("core/door_routine.py", "decide_private_read"): (55, _STATE, {
        "declaration is None": "attached_reads",
        "declaration.channel_scoped is not False": "attached_reads",
        "unsupported_hosted_run_personal_google(declaration.door, tool_name, hosted_dm_run="
        "credential.provider != MANAGED_AGENTS.provider and claim is not None and "
        "(credential.session_kind == 'private') and deployment_on(settings, "
        "'provider_dm_signing', 'discord'))": "reads_let_through",
        "not (claim is not None and credential.session_kind == 'private' and "
        "run_may_read(declaration.door, tool_name))": "attached_reads",
        "kind is None": "attached_reads",
        "declaration.door.from_apps.get(tool_name) == 'facts'": "attached_reads",
        "kind != 'read'": "attached_reads",
        "platform != 'discord'": "live_asker",
        "not await proven_private_run(db, settings, credential)": "prove_dm_routine",
    }),
    ("core/door_routine.py", "confirm_in"): (43, _STATE, {
        "proof != current_proof": "prove_dm_routine",
        "not operator_permits_door_read(settings.tool_safety, server=registration.name, "
        "tool=tool_name, arguments=arguments)": "operator_permits_door_read",
        "require_private_reader(policy, scope=scope, origin=current, agent=agent, cold_dm=True)":
            "where the agent may run",
    }),
    ("core/door_private_execution.py", "prepare"): (2, _STATE, {"edits": "attached_reads"}),
    ("core/door_private_execution.py", "records"): (5, _STATE, {
        "not _hosted_agent_reads(settings, agent, credential=credential, registration="
        "registration, origin=origin, connections=prepared.connections)": "_hosted_agent_reads",
    }),
    ("core/door_execution.py", "_hosted_run_origin"): (5, _STATE, {
        "str(origin.id) != credential.grant": "live_asker",
        "derive_agent_uuid(tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id)"
        " != credential.agent_id": "_hosted_agent_reads",
        "not is_dm_routine_turn(origin, now=await mux_state.database_clock(session))":
            "prove_dm_routine",
    }),
    ("core/door_execution.py", "identify_hosted_run"): (6, _STATE, {
        "await _require_not_cancelled(session, pin=lease)": "whose execution it is",
    }),
    ("core/door_execution.py", "_hosted_run_binding"): (4, _STATE, {
        "binding.provider != credential.provider": "whose execution it is",
    }),
    ("core/door_execution.py", "lock_hosted_run"): (15, _STATE, {}),
    ("core/door_private.py", "private_read_scope"): (3, _STATE, {}),
    ("core/door_private.py", "private_live"): (6, _STATE, {}),
    ("core/door_private.py", "private_scope_in"): (18, _STATE, {}),
    ("core/door_private.py", "confirm_private_scope"): (3, _STATE, {}),
    ("core/door_private.py", "private_reader_grant"): (2, _STATE, {
        "subject is None": "where the agent may run",
    }),
    ("core/door_private.py", "require_private_reader"): (1, _STATE, {
        "require_run_agent(policy, private_reader_grant(scope=scope, origin=origin, agent=agent, "
        "cold_dm=cold_dm))": "where the agent may run",
    }),
}  # fmt: skip
# Calls on those paths that decide nothing.
_NO_STEP = frozenset(
    {
        "AsyncExitStack", "Found", "NotFoundError", "Refused", "_Approved", "filter", "find",
        "frozenset", "named", "using", "ToolCall", "ToolError", "ValueError", "_access", "_auth",
        "_call_arguments", "_called_tool", "_failure", "_maybe_done", "_scope", "_tool_text", "_turn",
        "call_next", "cast", "disable_components", "enable_components", "files_download", "get",
        "get_state", "getattr", "info", "isinstance", "items", "join", "len", "narrow_to_held_tools",
        "narrow_to_own_tool_set", "operator_refusal", "record_denial", "replace",
        "report_held_refusal", "reset", "servable_text", "set", "set_state", "sorted", "str",
        "timeout", "tuple", "unreached", "used", "uuid4",
    }
)  # fmt: skip
_NOTHING = {
    *(f"return ContainedDecision({{}}, frozenset(), undecided='{why}')" for why in UNDECIDED),
    "return ContainedDecision({}, frozenset())",  # its authority ended
    "names = frozenset[str]()",
}


def _steps(source: str, function: str) -> set[str]:
    """Every call a function makes that could refuse. Of the middleware's one long function,
    only what it does with a tool call."""
    (body,) = (
        node
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == function
    )
    parts: list[ast.AST] = [body]
    if function == "_resolve_request":
        parts = [
            node
            for node in ast.walk(body)
            if isinstance(node, ast.If)
            and ast.unparse(node.test) == "context.method == 'tools/call'"
        ]
        assert len(parts) == 1
    return {
        node.func.attr if isinstance(node.func, ast.Attribute) else ast.unparse(node.func)
        for part in parts
        for node in ast.walk(part)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute | ast.Name)
    } - _NO_STEP


def _source(path: str) -> str:
    root, _, rest = path.partition("/")
    return ({"core": _CORE, "mcp": _ADAPTER}[root] / rest).read_text()


def _tools_that_call(source: str, reaching: str) -> set[str]:
    """The registered tools whose own body calls `reaching`."""
    return {
        node.name
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.AsyncFunctionDef)
        and any(ast.unparse(item).startswith("mcp.tool") for item in node.decorator_list)
        and any(
            isinstance(part, ast.Call) and ast.unparse(part.func) == reaching
            for part in ast.walk(node)
        )
    }


async def _yes(_: ToolCall) -> bool:
    return True


async def _no(_: ToolCall) -> bool:
    return False


def test_a_route_holds_every_step_of_the_call_it_stands_for() -> None:
    for offer, (_, through, _) in _OFFERS.items():
        route = _route(cast(Offer, offer), _yes, _no)
        # One of Daimon's own is called by its name, and then checks for itself.
        ways = (None,) if offer == "own" else through
        assert route == (*((tool, _yes) for tool in ways), (None, _no)), offer
    # The tools of Daimon's that reach a connection or a skill, from the code that does it.
    # Nobody is there to press a card, so `make_change` is never a way.
    reaches = _tools_that_call(_source("mcp/connection_tools.py"), "run") - APPROVAL_TOOLS
    assert reaches == {*_OFFERS["connection"][1]} == {"use_tool"}
    loads = _tools_that_call(_source("mcp/tools/skill_loading.py"), "fetch_skill_files")
    assert loads == {*_OFFERS["skill"][1]} == {"load_skill"}
    # A held run keeps both.
    assert reaches | loads <= HELD_TOOL_ALLOWLIST.keys()


def test_every_step_of_a_contained_call_is_classified() -> None:
    """A reminder to place a new step, as `_CALL_STEPS` says. It proves no agreement."""
    asked = {reader for reader, _ in _LIVE_FACTS.values()}
    reasons = {_NEVER, _LATE, "a function of this table", "it keeps every tool a use goes through"}
    reasons |= _SHOWS_MORE.keys()
    for (path, function), steps in _CALL_STEPS.items():
        assert _steps(_source(path), function) == set(steps), (path, function)
        assert set(steps.values()) <= asked | reasons, (path, function)
        if path in {_GATE, _IDENTITY}:
            own = _calls_in(_ACCESS, inside="_live_own")
            assert set(steps.values()) - reasons <= own, (path, function)
    for _, _, deciders in _OFFERS.values():
        for decider, function in deciders.items():
            assert decider in _calls_in(_ACCESS, inside=function), decider


def _points(source: str, function: str) -> list[str]:
    """Each point at which one function can stop: every term of a condition that ends it, every
    term it answers with, every `raise`, every call made only for what it does, and every named
    check of a table. What a helper raises while it gives a value back is not seen here."""
    found = list[str]()
    body = [
        node
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == function
    ][-1]  # Of a name that a protocol and two classes define, the hosted one is last.

    def own(node: ast.AST) -> Iterator[ast.AST]:
        for child in ast.iter_child_nodes(node):
            yield child
            if not isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
                yield from own(child)

    def terms(test: ast.expr) -> list[str]:
        if isinstance(test, ast.BoolOp):
            return [term for value in test.values for term in terms(value)]
        return [ast.unparse(test)]

    for node in own(body):
        match node:
            case ast.If(test=test, body=then) if any(
                isinstance(part, ast.Raise | ast.Return | ast.Continue)
                for each in then
                for part in (each, *own(each))
            ):
                found += terms(test)
            case ast.Return(value=ast.BoolOp() as said):
                found += terms(said)
            case ast.Raise() | ast.Expr(value=ast.Await() | ast.Call()):
                found.append(ast.unparse(node))
            case ast.Tuple(elts=[check, ast.Constant(value=str()) | ast.IfExp()]) if not isinstance(
                check, ast.Constant | ast.Name
            ):
                found.append(ast.unparse(check))
            case _:
                pass
    return found


def test_every_refusal_further_on_a_calls_way_is_classified() -> None:
    """A reminder: whoever adds a refusal to one of the three ordinary ways says here whether it is
    about the run, and if so what the list reads, or that the list shows more. It does not show
    that the list gives the call's answer."""
    asked = {reader for reader, _ in _LIVE_FACTS.values()} | _SHOWS_MORE.keys()
    asked |= {inner for readers in _INSIDE.values() for inner in readers}
    for (path, function), (count, _, about_the_run) in _WALKED.items():
        points = _points(_source(path), function)
        assert len(points) == count, (path, function)
        assert about_the_run.keys() <= set(points), (path, function)
        assert set(about_the_run.values()) <= asked, (path, function)


def test_each_place_where_the_list_shows_more_is_still_there_and_in_use() -> None:
    used = {value for steps in _CALL_STEPS.values() for value in steps.values()}
    used |= {value for _, _, about_the_run in _WALKED.values() for value in about_the_run.values()}
    for name, (call, listing, _, _) in _SHOWS_MORE.items():
        assert name in used
        for path, function in (call, listing):
            assert f"def {function}(" in _source(path), name
        # Once the list asks the call's own decider, its row goes.
        assert call[1] not in _calls_in(listing[0], inside=listing[1]), name


@pytest.mark.parametrize(
    "line",
    [
        "if paused(run): return refuse(run)",
        "if known and paused(run):\n    raise ReadRefused('access')",
        "await require_running(run)",
        "return fresh and not paused(run)",
        "checks = ((not run.paused, 'paused'),)",
    ],
)
def test_the_walk_sees_a_new_refusal(line: str) -> None:
    source = "async def call(run):\n" + "\n".join(f"    {part}" for part in line.split("\n"))
    assert _points(source, "call") != []


@pytest.mark.parametrize(("path", "function"), _CALL_STEPS)
def test_the_step_scan_sees_a_new_step(path: str, function: str) -> None:
    tree = ast.parse(_source(path))
    (body,) = (
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == function
    )
    new = ast.parse("if paused_tool(tool): raise ToolError(tool)").body
    if function == "_resolve_request":
        for node in ast.walk(body):
            if isinstance(node, ast.If) and ast.unparse(node.test) == (
                "context.method == 'tools/call'"
            ):
                node.body += new
    else:
        body.body += new
    assert _steps(ast.unparse(tree), function) - set(_CALL_STEPS[path, function]) == {"paused_tool"}


def _offered_unasked(source: str) -> list[str]:
    """Each place that puts something in a contained decision without asking its whole route,
    or that treats a kind of run in any way but to offer it nothing."""
    tree, found = ast.parse(source), list[str]()

    def asked(node: ast.expr) -> bool:
        return ast.unparse(node).startswith("await _let_through(route, ")

    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            names = {ast.unparse(target) for target in node.targets}
            if "route" in names and not ast.unparse(node.value).startswith("_route("):
                found.append(ast.unparse(node))
            if names & {"own_tools", "let"} and not asked(node.value):
                found.append(ast.unparse(node))
        if isinstance(node, ast.Call):
            callee = ast.unparse(node.func).split(".")[-1]
            if callee in {"DeclaredTarget", "ConnectionTarget"} and not (
                len(node.args) == 2 and asked(node.args[1])
            ):
                found.append(ast.unparse(node))
            if callee == "replace" and any(word.arg == "tools" for word in node.keywords):
                found.append(ast.unparse(node))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_live_skills":
            found += [
                ast.unparse(part)
                for part in ast.walk(node)
                if isinstance(part, ast.Return)
                and ast.unparse(part)
                not in {
                    "return frozenset()",
                    "return frozenset((pin for pin in live if pin[0] in let))",
                    "return any((skill_id == asked.tool_name for skill_id, _ in live))",
                }
            ]
        if isinstance(node, ast.If | ast.IfExp) and "grant.kind ==" in ast.unparse(node.test):
            body = node.body if isinstance(node.body, list) else [node.body]
            if node.orelse or {ast.unparse(part) for part in body} - _NOTHING:
                found.append(ast.unparse(node.test))
    return found


def test_a_contained_run_is_offered_only_what_its_call_would_run() -> None:
    source = _source(_ACCESS)
    assert _offered_unasked(source) == []
    functions = {
        node.name: node for node in ast.parse(source).body if isinstance(node, ast.AsyncFunctionDef)
    }
    # Each kind asks its own route, in the one place that offers it.
    routes = Counter(
        (name, ast.literal_eval(node.args[0]))
        for name, function in functions.items()
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "_route"
    )
    assert routes == Counter((function, offer) for offer, (function, _, _) in _OFFERS.items())
    # What reaches the decision is what those places made, or nothing.
    offered = {"own_tools", "skills", "declared", "connections"}
    made = {
        ast.unparse(target): ast.unparse(node.value).split("(")[0]
        for node in ast.walk(functions["decide_contained"])
        if isinstance(node, ast.Assign)
        for target in node.targets
        if offered & {ast.unparse(part) for part in ast.walk(target)}
        and ast.unparse(node.value) != "([], [])"
    }
    assert made == {
        "(declared, connections)": "await _live_connections",
        "skills": "await _live_skills",
        "own_tools": "await _let_through",
    }
    (decision,) = (
        [ast.unparse(arg) for arg in node.args]
        for node in ast.walk(functions["decide_contained"])
        if isinstance(node, ast.Call)
        and ast.unparse(node.func) == "ContainedDecision"
        and len(node.args) > 2
    )
    assert decision[:5] == [
        "{DAIMON_SERVER_NAME: own_tools}",
        "skills",
        "grant",
        "tuple((target for target in declared if target.tools))",
        "tuple((target for target in connections if target.tools))",
    ]


@pytest.mark.parametrize(
    "line",
    [
        "targets.append(ConnectionTarget(reach, live))",
        "targets.append(DeclaredTarget(connector, await saved_levels(live)))",
        "targets.append(ConnectionTarget(reach, await reads_let_through(deps, caller, reach, live)))",
        "route = ((None, runs),)",
        "own_tools = names",
        "connections = [replace(target, tools=live) for target in connections]",
        "if grant.kind == 'watch_report':\n    declared = cut(declared)",
        "async def _live_skills():\n    return live",
    ],
)
def test_the_offer_scan_sees_what_no_route_was_asked_about(line: str) -> None:
    assert len(_offered_unasked(line)) == 1
