"""Every construction and update of a session's tools takes the one decision explicitly.

A call the owner's rule decides, with its feature on and a person there, is asked on the
server's stored card where the server can name who asked, and refused where it cannot:
never left for a session's pause to prove (`described.asks`). The lists a session pauses
on only say whether a second card would show, so a tool the server asks for whole is left
off them. Then it runs each builder on its path with made-up tools.

What it covers, read from the product code (`PRODUCT`, `packages/testing` aside):

- Every call of a builder (`BUILDERS`) hands the one decision's answer for its path.
- Every place a session's tools are sent is a sink: a Managed Agents session's create or
  update (`SENDERS`, an `agent_with_overrides`), a native session's create or update on any
  provider (`<x>.sessions.create`, `.sessions.update`: OpenAI, Gemini, the self-hosted
  harness), and the harness's policy (`merge_tool_policy`). Each is in a function that calls
  a builder, sends no Daimon server, or is listed in `SENT_AS_BUILT` with the builder
  function whose tools it sends and why. That a listed sink sends what that builder made
  is recorded, not traced: the spec passes through the turn's manifest
  (`turn.runtime_manifest`), and the test checks only that the manifest calls the builders.
- `packages/mux` receives what core built and sends it to the provider. It imports nothing
  of Daimon's, so it cannot read a feature, the owner's rule or a builder's answer
  (`test_mux_cannot_decide_the_owners_rule`). That it sends the tools unchanged is not
  proven here.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any, Final

from daimon.core.described import asks
from daimon.core.described.asks import (
    NO_ASK_TEXT,
    NO_OWNER_ASKS,
    NO_OWNER_TOOLS,
    PROVIDER_HOST,
    AskPath,
    OwnerAsks,
    asker,
    chat_session_path,
    owner_asks,
    owner_tools_on,
)
from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.extend import NOT_UNDOABLE, OpDecl, OpDestination, ToolDecl
from daimon.core.features.model_input import SessionToolset
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    SessionAsks,
    ToolSafetyPolicy,
    chat_session_tools,
    has_confirmation_gate,
)
from daimon.core.turn.selfhosted_deployment import host_tool_policy

from .test_one_decision import MADE_UP, MADE_UP_FEATURE, MADE_UP_TOOL

ROOT = Path(__file__).resolve().parents[4]
PRODUCT = (
    *(p for p in ROOT.glob("packages/*/daimon") if p.parent.name != "testing"),
    *ROOT.glob("packages/adapters/*/daimon"),
)
"""Daimon's product code; `packages/testing` is test support and its live cases."""
BUILDERS = frozenset(
    {"session_tools", "chat_session_tools", "session_tools_for_policy", "host_tool_policy"}
)
"""What builds a session's tools: Managed Agents' list, and the harness's policy."""

AGENT_CHAT: Final = AskPath(attended=False, server_asks=False)
"""An agent chat: no turn asked, so the server runs its calls as today, as it runs a
person's own client's."""
PLACELESS: Final[dict[tuple[str, str], tuple[AskPath, str]]] = {
    ("packages/core/daimon/core/sessions.py", "project_session_resources"): (
        PROVIDER_HOST,
        "OpenAI and Gemini, and the consent pin's views of them: the server asks every call",
    ),
    ("packages/core/daimon/core/sessions.py", "create_isolated_session"): (
        AGENT_CHAT,
        "an agent chat's isolated session: no turn asked, so its calls run as today",
    ),
}
"""The builders of a session's tools that name no place (`toolset=None`), with the path
the server treats their calls on and why nothing is left off their list."""


def _op(code: str, destination: OpDestination) -> OpDecl:
    return OpDecl("send", code, NOT_UNDOABLE, destination=destination)


def _part(arguments: Args) -> str:
    return "inside" if arguments.get("to") == "inside" else "outside"


SOME = "send_made_up_some"
SOME_TOOL = Described(
    tool=ToolDecl(SOME, "Send a note.", _op("some_outside", "recipients")),
    family="made_up",
    today=Today(),
    owner_feature=MADE_UP_FEATURE,
    parts=(
        Part("inside", _op("some_inside", "target")),
        Part("outside", _op("some_outside", "recipients"), rule="owner"),
    ),
    pick=_part,
)
"""Only one part on the owner's rule: the other keeps today's."""
TABLE: Mapping[str, Described] = {MADE_UP: MADE_UP_TOOL, SOME: SOME_TOOL}
MADE_UP_TOOLS = frozenset({MADE_UP, SOME})
ON = owner_tools_on(frozenset({MADE_UP_FEATURE}), table=TABLE)
TRUSTED = frozenset({DAIMON_SERVER_NAME})
TOOLS: list[dict[str, Any]] = [
    {
        "type": "mcp_toolset",
        "mcp_server_name": DAIMON_SERVER_NAME,
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        "configs": [],
    }
]


def _name(node: ast.expr) -> str:
    if isinstance(node, ast.Name):
        return node.id
    return node.attr if isinstance(node, ast.Attribute) else ""


@dataclass(frozen=True)
class Found:
    where: str
    file: str
    function: str
    """The outermost function the node is in."""
    node: ast.AST


_WORDS: Final = (
    *BUILDERS,
    "agent_with_overrides",
    "_session_record",
    "merge_tool_policy",
    "sessions.create",
    "sessions.update",
    "project_session_resources",
    "host_tools_spec",
)
"""A file naming none of these builds or sends no session's tools."""


@cache
def _walk() -> tuple[Found, ...]:
    """Every node of product code, with the outermost function it is in: read once."""
    return tuple(_nodes())


def _nodes() -> Iterator[Found]:
    for package in PRODUCT:
        for path in sorted(package.rglob("*.py")):
            if "tests" in path.relative_to(package).parts:
                continue
            text = path.read_text()
            if not any(word in text for word in _WORDS):
                continue
            file = path.relative_to(ROOT).as_posix()
            for name, function in _functions(ast.parse(text).body):
                for node in ast.walk(function):
                    yield Found(f"{file}:{getattr(node, 'lineno', 0)}", file, name, node)


def _functions(body: list[ast.stmt], within: str = "") -> Iterator[tuple[str, ast.AST]]:
    """A module's outermost functions and its classes' methods, by name."""
    for stmt in body:
        if isinstance(stmt, ast.FunctionDef | ast.AsyncFunctionDef):
            yield within + stmt.name, stmt
        elif isinstance(stmt, ast.ClassDef):
            yield from _functions(stmt.body, f"{within}{stmt.name}.")


@cache
def _all_calls() -> tuple[tuple[Found, str, ast.Call], ...]:
    return tuple(
        (found, _name(found.node.func), found.node)
        for found in _walk()
        if isinstance(found.node, ast.Call)
    )


def _calls(names: frozenset[str]) -> list[tuple[Found, str, ast.Call]]:
    return [call for call in _all_calls() if call[1] in names]


def _keyword(call: ast.Call, name: str) -> ast.expr | None:
    return next((k.value for k in call.keywords if k.arg == name), None)


def _decision(value: ast.expr | None) -> tuple[tuple[AskPath, ...], bool] | None:
    """The paths and whether a place's tools are handed, read from the decision's answer:
    `owner_asks(<tools>, <PATH>)`, or a session toolset's `.owner_asks`."""
    for node in ast.walk(value) if value is not None else ():
        if isinstance(node, ast.Attribute) and node.attr == "owner_asks":
            both = tuple(chat_session_path(names_conversation=named) for named in (True, False))
            return both, True
        if isinstance(node, ast.Call) and _name(node.func) == "owner_asks":
            tools, path = node.args
            found = getattr(asks, _name(path), None)
            if not isinstance(found, AskPath):
                return None
            return (found,), _name(tools) != "NO_OWNER_TOOLS"
    return None


@dataclass(frozen=True)
class Site:
    where: str
    builder: str
    paths: tuple[AskPath, ...]
    owner_tools: bool
    """It hands the decision a place's tools; False: none."""


def _site(found: Found, builder: str, call: ast.Call) -> Site | str:
    """The site of one builder call, or why it does not take the decision explicitly."""
    if builder == "session_tools_for_policy":
        return "hands the owner's rule nothing: build with `chat_session_tools`"
    if builder == "session_tools":
        toolset = _keyword(call, "toolset")
        if toolset is None:
            return "names no `toolset=`"
        if isinstance(toolset, ast.Constant) and toolset.value is None:
            placed = PLACELESS.get((found.file, found.function))
            if placed is None:
                return "`toolset=None` in a function `PLACELESS` does not list"
            return Site(found.where, builder, (placed[0],), False)
        both = tuple(chat_session_path(names_conversation=named) for named in (True, False))
        return Site(found.where, builder, both, True)
    value = _keyword(call, "owner")
    if builder == "chat_session_tools":
        given = call.args[2] if len(call.args) > 2 else _keyword(call, "asks")
        value = _keyword(given, "owner") if isinstance(given, ast.Call) else None
    read = _decision(value)
    if read is None:
        return "hands no `owner=owner_asks(..., <PATH>)`"
    return Site(found.where, builder, *read)


def found_sites() -> tuple[list[Site], list[str]]:
    """Every builder call in product code, and those that do not take the decision."""
    sites: list[Site] = []
    round_it: list[str] = []
    for found, builder, call in _calls(BUILDERS):
        site = _site(found, builder, call)
        if isinstance(site, str):
            round_it.append(f"{found.where} ({builder}): {site}")
        else:
            sites.append(site)
    return sites, round_it


def _dict_keys(node: ast.Dict) -> dict[str, ast.expr]:
    return {
        key.value: value
        for key, value in zip(node.keys, node.values, strict=True)
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    }


SENDERS: Final = frozenset({"create_session_record", "update_session_record"})
"""What sends a Managed Agents session, or its update, to Anthropic."""
NATIVE: Final = frozenset({"create", "update"})
"""A native session's create and update, called on a provider's `sessions`."""
_CORE = "packages/core/daimon/core"
_MANIFEST = (f"{_CORE}/sessions.py", "project_session_resources")
SENT_AS_BUILT: Final[dict[tuple[str, str], tuple[tuple[tuple[str, str], ...], str]]] = {
    (f"{_CORE}/turn/unattended_capabilities.py", "_update"): (
        ((f"{_CORE}/turn/unattended_capabilities.py", "constrain_capabilities"),),
        "sends the tools `constrain_capabilities` built, or puts the session's own back",
    ),
    (f"{_CORE}/turn/openai_host.py", "_create"): (
        (_MANIFEST, (f"{_CORE}/defaults/owned.py", "host_tools_spec")),
        "an OpenAI session's spec is the turn's manifest; the server asks every call",
    ),
    (f"{_CORE}/turn/gemini_prepare.py", "_prepare_gemini_turn"): (
        (_MANIFEST, (f"{_CORE}/defaults/owned.py", "host_tools_spec")),
        "a Gemini session's spec is the turn's manifest; the server asks every call",
    ),
    (f"{_CORE}/turn/selfhosted_host.py", "_prepare_selfhosted"): (
        ((f"{_CORE}/turn/selfhosted_deployment.py", "build_selfhosted_runtime"),),
        "the harness's session spec and its policy are planned with `host_tool_policy`",
    ),
    (f"{_CORE}/session_ports_compat.py", "create_session_record"): (
        (),
        "the sender itself: each of its callers is a sink here",
    ),
    ("packages/adapters/cli/daimon/adapters/cli/commands/openai.py", "openai_smoke_command"): (
        (),
        "an operator's smoke session: one made-up echo tool and no Daimon server",
    ),
}
"""Sinks handed tools that named builder functions made, or none of Daimon's, with why."""


def _no_daimon_server(node: ast.AST) -> bool:
    """Whether `node` holds an agent whose servers are an empty list: no Daimon server."""
    return any(
        isinstance(found, ast.Dict)
        and isinstance(servers := _dict_keys(found).get("mcp_servers"), ast.List)
        and not servers.elts
        for found in ast.walk(node)
    )


def _sinks() -> list[Found]:
    """Where a Managed Agents session's tools are sent: an `agent_with_overrides` with
    tools, and each create or update of a session."""
    sinks: list[Found] = []
    for found in _walk():
        node = found.node
        if isinstance(node, ast.Dict):
            keys = _dict_keys(node)
            kind = keys.get("type")
            if (
                "tools" in keys
                and isinstance(kind, ast.Constant)
                and kind.value == "agent_with_overrides"
            ):
                sinks.append(found)
        elif isinstance(node, ast.Call) and (
            _name(node.func) in SENDERS
            or (
                isinstance(node.func, ast.Attribute)
                and node.func.attr in NATIVE
                and _name(node.func.value) == "sessions"
            )
        ):
            sinks.append(found)
    return sinks


def _builds(function: str, file: str) -> bool:
    """Whether `function` in `file` calls a builder of a session's tools."""
    return any(f.file == file and f.function == function for f, _, _ in _calls(BUILDERS))


def test_every_session_tools_sink_is_built_by_a_builder() -> None:
    """Each place a session's tools are sent, on create or update, is in a function that
    builds them with a builder, or sends no Daimon server at all. The harness sends its
    policy only beside `host_tool_policy`."""
    sinks = _sinks()
    unbuilt = [
        found.where
        for found in sinks
        if not _builds(found.function, found.file)
        and not _no_daimon_server(found.node)
        and (found.file, found.function) not in SENT_AS_BUILT
    ]
    for sink, (builders, reason) in SENT_AS_BUILT.items():
        assert reason, sink
        for file, function in builders:
            assert _builds(function, file), f"{function} builds with the decision"
    manifest = f"{_CORE}/turn/runtime_manifest.py"
    for _, function in (_MANIFEST, (None, "host_tools_spec")):
        assert any(f.file == manifest for f, _, _ in _calls(frozenset({function}))), function
    native = {f.file for f in sinks if f.file.startswith(f"{_CORE}/turn/")}
    assert {f"{_CORE}/turn/{name}_host.py" for name in ("openai", "selfhosted")} <= native
    assert f"{_CORE}/turn/gemini_prepare.py" in native, "the AST walk lost a native create"
    assert len(sinks) >= 10, f"the AST walk lost the sinks: {[f.where for f in sinks]}"
    assert unbuilt == [], f"session tools sent without a builder: {unbuilt}"
    for found, _, _ in _calls(frozenset({"merge_tool_policy"})):
        assert _builds(found.function, found.file), found.where


def test_every_builder_of_a_sessions_tools_takes_the_one_decision() -> None:
    sites, round_it = found_sites()
    assert round_it == [], "\n".join(round_it)
    assert {site.builder for site in sites} == BUILDERS - {"session_tools_for_policy"}
    assert len(sites) >= 10, f"the AST walk lost the builders: {[s.where for s in sites]}"


def _paused(builder: str, policy: ToolSafetyPolicy, owner: OwnerAsks) -> frozenset[str]:
    """The made-up tools a builder pauses on, both on today's list (a card today)."""
    if builder == "host_tool_policy":
        host = host_tool_policy(
            policy, (), asks_before_publishing=False, rule_tools=MADE_UP_TOOLS, owner=owner
        )
        return frozenset(name for name in MADE_UP_TOOLS if host.get(f"daimon-mcp/{name}") == "ask")
    today = SessionAsks(confirmed_tools=MADE_UP_TOOLS, owner=owner)
    out = chat_session_tools(policy, TOOLS, today, trusted_servers=TRUSTED) or TOOLS
    return frozenset(name for name in MADE_UP_TOOLS if has_confirmation_gate(out, tool_name=name))


def test_each_site_leaves_an_owner_tool_to_the_server_or_refuses_it() -> None:
    """Per site, tool safety on and off: with the feature on and a person there, each
    made-up tool is the server's to ask where it can, and refused where it cannot, never
    neither; only a tool the server asks for whole leaves the pause list, and only where
    the session also pauses. Nobody watching, and with the feature off, the lists are
    today's. A site that hands no place's tools is on a path where nothing would leave."""
    sites, _ = found_sites()
    for safety in (True, False):
        policy = ToolSafetyPolicy(enabled=safety)
        for site in sites:
            builder = "host_tool_policy" if site.builder == "host_tool_policy" else "chat"
            for path in site.paths:
                on = owner_asks(ON, path)
                assert owner_asks(NO_OWNER_TOOLS, path) == NO_OWNER_ASKS, site
                today = _paused(builder, policy, NO_OWNER_ASKS)
                assert today == MADE_UP_TOOLS, "both pause today"
                if not site.owner_tools:
                    assert on.unpaused == frozenset(), f"{site} {path}: would leave one off"
                paused = _paused(builder, policy, on)
                if asker(path) == "today":
                    assert on == NO_OWNER_ASKS and paused == today, f"{site}: today's"
                    continue
                for name in MADE_UP_TOOLS:
                    assert (name in on.server) + (name in on.refused) == 1, (site, path, name)
                assert on.unpaused == (
                    ON.whole if path.server_asks and path.session_pauses else frozenset()
                )
                assert paused == today - on.unpaused, f"{site} {path}"


def test_a_chat_session_on_either_grant_reads_its_own_path() -> None:
    """The session toolset hands the decision its credential's path: naming its
    conversation, the server asks both tools and the whole one leaves the pause list;
    naming none, both are refused and the list is today's."""
    toolset = SessionToolset(owner=ON)
    named = toolset.for_grant("grant").owner_asks
    nameless = toolset.for_grant(None).owner_asks
    assert (named.server, named.unpaused, named.refused) == (MADE_UP_TOOLS, {MADE_UP}, set())
    assert (nameless.server, nameless.unpaused, nameless.refused) == (set(), set(), MADE_UP_TOOLS)
    assert nameless.refusal(MADE_UP) == asks.NEW_CONVERSATION_TEXT
    assert SessionToolset().for_grant("grant") == SessionToolset(), "no owner tool: unchanged"


def test_a_path_that_can_do_neither_refuses_and_runs_nothing() -> None:
    """A made-up site whose server cannot name who asked: the call is refused, the agent is
    told as the tool's error, and the tool's body does not run. The same calls in a chat with
    Daimon are asked on the server's stored card, as the refusal's second line says."""
    neither = AskPath(attended=True, server_asks=False)
    decided = owner_asks(ON, neither)
    ran: list[str] = []

    def made_up_site(name: str) -> str:
        """Runs a call as a site must: the decision's refusal first, then the body."""
        if (refusal := decided.refusal(name)) is not None:
            return refusal
        ran.append(name)
        return f"{name} done"

    assert decided.refused == MADE_UP_TOOLS
    assert decided.server == decided.unpaused == frozenset()
    assert [made_up_site(name) for name in sorted(MADE_UP_TOOLS)] == [NO_ASK_TEXT, NO_ASK_TEXT]
    assert ran == [], "nothing ran"
    assert made_up_site("now") == "now done", "a tool the rule does not decide runs"
    chat = owner_asks(ON, chat_session_path(names_conversation=True))
    assert (chat.server, chat.refused) == (MADE_UP_TOOLS, frozenset())
    assert {chat.refusal(name) for name in MADE_UP_TOOLS} == {None}, "asked, not refused"


def test_mux_cannot_decide_the_owners_rule() -> None:
    """`packages/mux` imports nothing of Daimon's: it sends the specs core built."""
    found = [
        f"{path.relative_to(ROOT)}:{node.lineno}"
        for path in sorted((ROOT / "packages/mux/mux").rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text()))
        if (
            isinstance(node, ast.Import)
            and any(a.name.split(".")[0] == "daimon" for a in node.names)
        )
        or (isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "daimon")
    ]
    assert found == []
