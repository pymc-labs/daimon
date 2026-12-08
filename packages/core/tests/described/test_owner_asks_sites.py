"""Every builder of a session's tools asks a tool the owner's rule decides exactly once.

A tool the owner's rule asks on, with its feature on and a person there, is asked by the
server's stored card or by the session's own pause, never neither and never both. One
decision says which (`described.asks.owner_asks`). This finds every product call of a
builder of a session's pause list from the code, reads which path the call hands the
decision, and runs the builder on that path with made-up tools: each is server-asked or
paused, and with the feature off the lists are today's. A call that does not hand the
builder the decision's answer fails here.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from daimon.core.described import asks
from daimon.core.described.asks import (
    NO_ASK_TEXT,
    NO_OWNER_ASKS,
    NO_OWNER_TOOLS,
    AskPath,
    OwnerAsks,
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
PRODUCT = (*ROOT.glob("packages/*/daimon"), *ROOT.glob("packages/adapters/*/daimon"))
BUILDERS = frozenset({"chat_session_tools", "session_tools_for_policy", "host_tool_policy"})
"""What writes a session's pause list: Managed Agents' tools, and the harness's policy."""

SOME = "send_made_up_some"


def _op(code: str, destination: OpDestination) -> OpDecl:
    return OpDecl("send", code, NOT_UNDOABLE, destination=destination)


def _part(arguments: Args) -> str:
    return "inside" if arguments.get("to") == "inside" else "outside"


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
MADE_UP_TOOLS = (MADE_UP, SOME)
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


@dataclass(frozen=True)
class Site:
    """One product call of a builder, and what it hands the one decision."""

    where: str
    builder: str
    paths: tuple[AskPath, ...]
    """The paths the call can be on: one named path, or both of a chat session's."""
    owner_tools: bool
    """It hands the decision the place's tools; False: none (`NO_OWNER_TOOLS`)."""


def _name(node: ast.expr) -> str:
    if isinstance(node, ast.Name):
        return node.id
    return node.attr if isinstance(node, ast.Attribute) else ""


def _owner_value(call: ast.Call, builder: str) -> ast.expr | None:
    """The expression a builder call is handed as the owner's asks."""
    if builder == "chat_session_tools":
        given = call.args[2] if len(call.args) > 2 else None
        given = next((k.value for k in call.keywords if k.arg == "asks"), given)
        if not (isinstance(given, ast.Call) and _name(given.func) == "SessionAsks"):
            return None
        call = given
    return next((k.value for k in call.keywords if k.arg == "owner"), None)


def _read(value: ast.expr) -> tuple[tuple[AskPath, ...], bool] | None:
    """The paths and whether the place's tools are handed, from the decision's answer:
    `owner_asks(<tools>, <path>)`, or a session toolset's `.owner_asks`."""
    for node in ast.walk(value):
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


def _calls() -> Iterator[tuple[str, str, ast.Call]]:
    for package in PRODUCT:
        for file in sorted(package.rglob("*.py")):
            if "tests" in file.relative_to(package).parts:
                continue
            text = file.read_text()
            if not any(builder in text for builder in BUILDERS):
                continue
            where = file.relative_to(ROOT).as_posix()
            for node in ast.walk(ast.parse(text)):
                if isinstance(node, ast.Call) and _name(node.func) in BUILDERS:
                    yield f"{where}:{node.lineno}", _name(node.func), node


def found_sites() -> tuple[list[Site], list[str]]:
    """Every builder call in product code, and those that go round the one decision."""
    sites: list[Site] = []
    round_it: list[str] = []
    for where, builder, call in _calls():
        value = _owner_value(call, builder)
        read = None if value is None else _read(value)
        if read is None:
            round_it.append(f"{where} ({builder})")
            continue
        sites.append(Site(where, builder, *read))
    return sites, round_it


def _paused(builder: str, policy: ToolSafetyPolicy, owner: OwnerAsks) -> frozenset[str]:
    """The made-up tools the builder pauses on, handed `owner`."""
    if builder == "host_tool_policy":
        host = host_tool_policy(
            policy, (), asks_before_publishing=False, rule_tools=frozenset(), owner=owner
        )
        return frozenset(name for name in MADE_UP_TOOLS if host.get(f"daimon-mcp/{name}") == "ask")
    out = chat_session_tools(policy, TOOLS, SessionAsks(owner=owner), trusted_servers=TRUSTED)
    out = out or TOOLS
    return frozenset(name for name in MADE_UP_TOOLS if has_confirmation_gate(out, tool_name=name))


def test_every_builder_of_a_sessions_tools_goes_through_the_one_decision() -> None:
    sites, round_it = found_sites()
    assert round_it == [], (
        "These build a session's pause list without the one decision's answer "
        "(`described.asks.owner_asks`): hand it `owner=owner_asks(..., <path>)`.\n"
        + "\n".join(round_it)
    )
    callers = {site.builder for site in sites}
    assert callers == {"chat_session_tools", "host_tool_policy"}, (
        "`session_tools_for_policy` hands the owner's rule nothing: product code builds with "
        "`chat_session_tools` and the decision's answer"
    )


@pytest.mark.parametrize("safety", [True, False], ids=["safety_on", "safety_off"])
def test_each_site_asks_an_owner_tool_exactly_once(safety: bool) -> None:
    """With a person there, each made-up tool is server-asked or paused, never both and
    never neither; nobody watching, neither, and the lists are today's. A site that hands
    no place's tools is on a path where none would pause. Tool safety on or off."""
    policy = ToolSafetyPolicy(enabled=safety)
    sites, _ = found_sites()
    for site in sites:
        for path in site.paths:
            on = owner_asks(ON, path)
            off = owner_asks(NO_OWNER_TOOLS, path)
            assert off == NO_OWNER_ASKS, site
            assert _paused(site.builder, policy, off) == frozenset(), f"{site}: today's"
            if not site.owner_tools:
                assert on.paused == on.refused == frozenset(), f"{site}: would need to pause"
            paused = _paused(site.builder, policy, on)
            assert on.refused == frozenset(), f"{site} {path}: neither can ask"
            if not path.attended:
                assert on == NO_OWNER_ASKS and paused == frozenset(), f"{site}: nobody asks"
                continue
            for name in MADE_UP_TOOLS:
                asked = (name in on.server) + (name in paused)
                assert asked == 1, f"{site} {path}: {name} asked {asked} times"


def test_a_chat_session_on_either_grant_is_one_of_the_sites_paths() -> None:
    """The session toolset hands the decision its own path: naming its conversation, the
    whole tool is the server's and the part-only one pauses; naming none, both pause."""
    toolset = SessionToolset(owner=ON)
    named = toolset.for_grant("grant").owner_asks
    nameless = toolset.for_grant(None).owner_asks
    assert (named.server, named.paused) == (frozenset({MADE_UP}), frozenset({SOME}))
    assert (nameless.server, nameless.paused) == (frozenset(), frozenset({MADE_UP, SOME}))
    assert SessionToolset().for_grant("grant") == SessionToolset(), "no owner tool: unchanged"


def test_a_path_that_can_do_neither_refuses_and_runs_nothing() -> None:
    """A made-up site whose server cannot ask and whose session cannot pause: the call is
    refused, the agent is told as the tool's error, and the tool's body does not run."""
    neither = AskPath(attended=True, server_asks=False, session_pauses=False)
    decided = owner_asks(ON, neither)
    ran: list[str] = []

    def made_up_site(name: str) -> str:
        """Runs a call as a site must: the decision's refusal first, then the body."""
        if (refusal := decided.refusal(name)) is not None:
            return refusal
        ran.append(name)
        return f"{name} done"

    assert decided.refused == frozenset(MADE_UP_TOOLS)
    assert decided.server == decided.paused == frozenset()
    assert [made_up_site(name) for name in MADE_UP_TOOLS] == [NO_ASK_TEXT, NO_ASK_TEXT]
    assert ran == [], "nothing ran"
    assert made_up_site("now") == "now done", "a tool the rule does not decide runs"
