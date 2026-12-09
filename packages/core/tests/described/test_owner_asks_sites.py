"""Every builder of a session's tools is on a known path, and each path asks as it should.

A call the owner's rule decides, with its feature on and a person there, is asked on the
server's stored card where the server can name who asked, and refused with the path's own
words where it cannot: never left for a session's pause to prove (`described.asks`). A
session's pause list only says whether a second card would show, so a tool the server asks
for whole is left off it.

What it covers, read from the product code (`PRODUCT`, `packages/testing` aside):

- Every call of a builder (`BUILDERS`) is in a function `SITES` lists with the paths its
  sessions run on. That a site hands its path's answer is recorded, not traced: a chat site
  passes its toolset's `server_asked`, the others nothing, and the session preparation and
  provider tests run them. Each path is then tested once, on its builder, not once per site.
- Each path (`PATHS`) asks as its row says: today's rule, the server's stored card, or a
  refusal in its own words. That a refused call runs nothing is proven end to end, on the
  server, in `test_stored_card_every_provider` (`REFUSED` in
  `tests/parity/test_stored_card_deliberate_gaps.py`, which also maps each credential to
  its path).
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
    HARNESS,
    HARNESS_TEXT,
    NEW_CONVERSATION_TEXT,
    NO_OWNER_TOOLS,
    NOBODY_WATCHES,
    OWN_CLIENT,
    PROVIDER_HOST,
    Asker,
    AskPath,
    asker,
    chat_session_path,
    owner_tools_on,
    server_asked,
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
BUILDERS = frozenset({"session_tools", "chat_session_tools", "host_tool_policy"})
"""What builds a session's tools: Managed Agents' list, and the harness's policy."""

CHATS: Final = tuple(chat_session_path(names_conversation=named) for named in (True, False))
"""A Managed Agents chat's paths, its credential naming its conversation or not."""
PATHS: Final[dict[str, tuple[AskPath, Asker, str | None]]] = {
    "a person's own MCP client or the CLI": (OWN_CLIENT, "today", None),
    "the scheduler and other runs nobody watches": (NOBODY_WATCHES, "today", None),
    "OpenAI and Gemini": (PROVIDER_HOST, "server", None),
    "a Managed Agents chat naming its conversation": (CHATS[0], "server", None),
    "a Managed Agents chat naming none": (CHATS[1], "refuse", NEW_CONVERSATION_TEXT),
    "the self-hosted harness": (HARNESS, "refuse", HARNESS_TEXT),
}
"""Every path, who asks on it, and what the agent is told where it refuses."""

_CORE = "packages/core/daimon/core"
SITES: Final[dict[tuple[str, str], tuple[AskPath, ...]]] = {
    # A chat's session: each passes its toolset's `server_asked`.
    (f"{_CORE}/session_snapshot.py", "session_tools"): CHATS,
    (f"{_CORE}/session_snapshot.py", "desired_snapshot"): CHATS,
    (f"{_CORE}/session_update_ops.py", "apply_update_ops"): CHATS,
    (f"{_CORE}/sessions.py", "create_session"): CHATS,
    (
        "packages/adapters/mcp/daimon/adapters/mcp/tools/_session_gate.py",
        "_recorded_as_gated_for",
    ): (CHATS),
    # OpenAI and Gemini, a record's template and the consent pin's views of them: the
    # server asks every call, and nothing pauses.
    (f"{_CORE}/defaults/owned.py", "host_tools_spec"): (PROVIDER_HOST,),
    (f"{_CORE}/sessions.py", "project_session_resources"): (PROVIDER_HOST,),
    # An agent chat's isolated session: no turn asked, so its calls run as a person's own
    # client's do.
    (f"{_CORE}/sessions.py", "create_isolated_session"): (OWN_CLIENT,),
    (f"{_CORE}/turn/selfhosted_deployment.py", "build_selfhosted_runtime"): (HARNESS,),
    (f"{_CORE}/turn/unattended_capabilities.py", "constrain_capabilities"): (NOBODY_WATCHES,),
}
"""Each function that calls a builder, by (file, function), with the paths of its sessions."""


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


def test_every_builder_of_a_sessions_tools_is_on_a_listed_path() -> None:
    found = {(f.file, f.function) for f, _, _ in _calls(BUILDERS)}
    assert found - SITES.keys() == set(), "a new builder call: list it in SITES with its paths"
    assert SITES.keys() - found == set(), "a listed site no longer builds a session's tools"
    every = {path for paths in SITES.values() for path in paths}
    assert every <= {path for path, _, _ in PATHS.values()}


def test_every_path_is_listed() -> None:
    """The paths `described.asks` defines, and a chat's two, each have a row."""
    defined = {value for value in vars(asks).values() if isinstance(value, AskPath)}
    assert {path for path, _, _ in PATHS.values()} == defined | set(CHATS)


def _paused(builder: str, policy: ToolSafetyPolicy, path: AskPath) -> frozenset[str]:
    """The made-up tools a builder pauses on, on `path`, both on today's list: the harness's
    `host_tool_policy`, or `chat_session_tools`, which every other builder runs."""
    if builder == "host_tool_policy":
        host = host_tool_policy(policy, (), asks_before_publishing=False, rule_tools=MADE_UP_TOOLS)
        return frozenset(name for name in MADE_UP_TOOLS if host.get(f"daimon-mcp/{name}") == "ask")
    today = SessionAsks(confirmed_tools=MADE_UP_TOOLS, server_asked=server_asked(ON, path))
    out = chat_session_tools(policy, TOOLS, today, trusted_servers=TRUSTED) or TOOLS
    return frozenset(name for name in MADE_UP_TOOLS if has_confirmation_gate(out, tool_name=name))


def test_each_path_asks_on_the_server_keeps_todays_rule_or_refuses_in_its_own_words() -> None:
    """Per path: who asks is its row's, and a refusing path tells the agent its own two
    lines, what happened and what to do. On its builder, tool safety on and off, a session
    leaves a tool off its pause list only where the server asks for it whole and the session
    also pauses; elsewhere, and with the feature off, its list is today's. The harness's
    builder takes nothing of the owner's rule, so its path must leave nothing off."""
    for label, (path, who, refusal) in PATHS.items():
        assert (asker(path), path.refusal) == (who, refusal), label
        assert server_asked(NO_OWNER_TOOLS, path) == frozenset(), label
        left_off = ON.whole if who == "server" and path.session_pauses else frozenset()
        assert server_asked(ON, path) == left_off, label
    refusals = [refusal for _, _, refusal in PATHS.values() if refusal is not None]
    assert len(set(refusals)) == len(refusals) == 2
    assert all(len(refusal.splitlines()) == 2 for refusal in refusals)

    # Every chat builder runs as `chat_session_tools`: each distinct one runs once per path.
    builders = {
        (b if b == "host_tool_policy" else "chat_session_tools", path)
        for f, b, _ in _calls(BUILDERS)
        for path in SITES[(f.file, f.function)]
    }
    for builder, path in builders:
        if builder == "host_tool_policy":
            assert server_asked(ON, path) == frozenset(), "the harness leaves nothing off"
        for safety in (True, False):
            paused = _paused(builder, ToolSafetyPolicy(enabled=safety), path)
            assert paused == MADE_UP_TOOLS - server_asked(ON, path), (builder, path)


def test_a_chat_session_on_either_grant_reads_its_own_path() -> None:
    """The session toolset reads its credential's path: naming its conversation, the whole
    tool leaves the pause list, as the server asks for it; naming none, the server refuses,
    and the list is today's."""
    toolset = SessionToolset(owner=ON)
    assert toolset.for_grant("grant").server_asked == {MADE_UP}
    assert toolset.for_grant(None).server_asked == frozenset()
    assert SessionToolset().for_grant("grant") == SessionToolset(), "no owner tool: unchanged"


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
