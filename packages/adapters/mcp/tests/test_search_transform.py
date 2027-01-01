"""The search collapse keeps tools that wait for the person's Approve off `call_tool`.

Managed Agents applies a session's per-tool `always_ask` to the name the model
calls. Through the proxy that name is `call_tool`, which daimon's toolset
allows, so a gated tool reached that way would run without a card.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.held_tools import (
    HELD_PROXY_TOOLS,
    HELD_TOOL_ALLOWLIST,
    narrow_to_held_tools,
)
from daimon.adapters.mcp.search_transform import (
    APPROVAL_TOOLS,
    AgentChatAwareBM25SearchTransform,
    PrivateRoutine,
    RunningStep,
    private_names_for,
)
from daimon.core.capability_tools import WORKFLOW_STEP_TOOLS
from daimon.core.contained_run import ContainedClaim, ContainedGrant, RunIdentity
from daimon.core.lead_intake_execution import DECIDE_STEP_TOOLS
from daimon.core.stores.domain import Role
from daimon.core.turn.unattended_capabilities import ServerTool, StepTools
from daimon.core.turn_hold import TurnHold
from daimon.core.workflows.agent_step import OWN_TOOLS
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext

from .harness import McpError, auth_identity

_GATED = sorted(APPROVAL_TOOLS)
_PROXIES = {"search_tools", "call_tool"}
#: Daimon tools beside the gated and step ones, some of which a step lists.
_OTHERS = [
    "where_am_i",
    "what_can_i_use",
    "find_tools",
    "list_agents",
    "get_long_job",
    "update_plan",
    "lead_intake_get",
]
_DECIDE = StepTools(
    tool_allowlist=frozenset(ServerTool(*k.split("/", 1)) for k in DECIDE_STEP_TOOLS)
)
_DECIDE_NAMES = {k.split("/", 1)[1] for k in DECIDE_STEP_TOOLS}


def _server(
    running_step: RunningStep | None = None, private_routine: PrivateRoutine | None = None
) -> FastMCP:
    mcp = FastMCP("test")
    calls: list[str] = []

    def register(name: str) -> None:
        def tool() -> str:
            calls.append(name)
            return name

        mcp.tool(tool, name=name)

    for name in [*_GATED, *WORKFLOW_STEP_TOOLS, *_OTHERS, *_DECIDE_NAMES]:
        register(name)
    mcp.add_transform(
        AgentChatAwareBM25SearchTransform(
            max_results=5, running_step=running_step, private_routine=private_routine
        )
    )
    mcp.calls = calls  # pyright: ignore[reportAttributeAccessIssue]
    return mcp


async def test_gated_tools_are_listed_directly() -> None:
    async with Client(_server()) as client:
        names = {tool.name for tool in await client.list_tools()}
    assert names == {"search_tools", "call_tool", *_GATED}, (
        "a gated tool must be listed under its own name so its always_ask applies"
    )


async def test_search_still_finds_gated_tools() -> None:
    async with Client(_server()) as client:
        result = await client.call_tool("search_tools", {"query": "add skill"})
    assert "add_skill" in str(result.content), "searching for a gated tool must still find it"


@pytest.mark.parametrize("name", _GATED)
async def test_call_tool_refuses_gated_tool(name: str) -> None:
    mcp = _server()
    async with Client(mcp) as client:
        with pytest.raises(ToolError, match=f"{name} can't run through call_tool"):
            await client.call_tool("call_tool", {"name": name, "arguments": {}})
    assert mcp.calls == [], "a proxied gated call must not reach the tool"  # pyright: ignore[reportAttributeAccessIssue]


async def test_call_tool_still_runs_other_tools() -> None:
    mcp = _server()
    async with Client(mcp) as client:
        await client.call_tool("call_tool", {"name": "list_agents", "arguments": {}})
    assert mcp.calls == ["list_agents"]  # pyright: ignore[reportAttributeAccessIssue]


class _SetAuth(Middleware):
    """Stands in for `IdentityMiddleware`: puts one identity on every request, and narrows a
    held one as it does."""

    def __init__(self, identity: AuthIdentity) -> None:
        self._identity = identity

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        assert context.fastmcp_context is not None
        await context.fastmcp_context.set_state("auth", self._identity, serializable=False)
        if self._identity.hold is not None:
            await narrow_to_held_tools(context.fastmcp_context)
        return await call_next(context)


def _chat_agent(daimon_tools: frozenset[str] | None) -> AuthIdentity:
    return auth_identity(
        uuid.uuid4(),
        uuid.uuid4(),
        role=Role.USER,
        chat_agent_id=uuid.uuid4(),
        daimon_tools=daimon_tools,
    )


async def _listed(identity: AuthIdentity, running: StepTools | None = None) -> set[str]:
    """What `identity` is listed; a step credential's lane runs a step with `running` tools."""
    asked: list[dict[str, Any]] = []

    async def running_step(**lane: Any) -> StepTools | None:
        asked.append(lane)
        return running

    mcp = _server(running_step)
    mcp.add_middleware(_SetAuth(identity))
    async with Client(mcp) as client:
        names = {tool.name for tool in await client.list_tools()}
    if identity.workflow_run_id is None or identity.server_decides_step or identity.content_free:
        assert asked == [], "only a Managed Agents step's credential reads its running step"
    else:
        lane = {"tenant_id": identity.tenant_id, "run_id": identity.workflow_run_id}
        assert asked == [lane | {"execution_id": identity.execution_id}]
    return names


def _step(daimon_tools: frozenset[str] | None = None, /, **fields: Any) -> AuthIdentity:
    """A workflow step's credential: its run and lane, and its agent's recorded toolset."""
    return auth_identity(
        uuid.uuid4(),
        uuid.uuid4(),
        role=Role.USER,
        chat_agent_id=uuid.uuid4(),
        daimon_tools=daimon_tools,
        workflow_run_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        **fields,
    )


async def test_an_allowlisting_agent_sees_its_tools_by_name() -> None:
    enabled = frozenset({"list_agents", _GATED[0], "not_a_tool"})
    assert await _listed(_chat_agent(enabled)) == {"list_agents", _GATED[0]}, (
        "a tool only reachable through call_tool is never enabled by an explicit list"
    )


async def test_an_allowlist_naming_the_proxies_keeps_them() -> None:
    enabled = frozenset({"list_agents", "search_tools", "call_tool"})
    assert await _listed(_chat_agent(enabled)) == {"list_agents", "search_tools", "call_tool"}


async def test_an_agent_without_an_allowlist_keeps_the_search_collapse() -> None:
    assert await _listed(_chat_agent(None)) == {"search_tools", "call_tool", *_GATED}


async def test_a_contained_run_keeps_its_named_tools_for_the_visibility_gate() -> None:
    identity = _chat_agent(None)
    grant = ContainedGrant("private_job", frozenset({"list_agents"}), frozenset(), (), (), ())
    run = RunIdentity(
        "private_job", uuid.uuid4(), identity.tenant_id, identity.account_id, "agent_one"
    )
    claim = ContainedClaim.of(grant, run)
    assert await _listed(replace(identity, contained_claim=claim)) == {
        *_GATED,
        *WORKFLOW_STEP_TOOLS,
        *_OTHERS,
        *_DECIDE_NAMES,
    }


async def test_a_workflow_step_lists_its_step_tools_by_name_beside_the_search_collapse() -> None:
    """With no step running in its lane, a step's credential lists as before. Its brief says
    "call complete_step"; behind the proxies alone a model concluded the step tools were
    missing and its step ended with no result."""
    assert await _listed(_step()) == {*_PROXIES, *_GATED, *WORKFLOW_STEP_TOOLS}, (
        "a step's credential lists the tools that finish its step"
    )
    assert await _listed(_step(frozenset({"list_agents"}))) == {
        "list_agents",
        *WORKFLOW_STEP_TOOLS,
    }, "an allowlist must not hide the tools that finish the step"


#: An allowlist like production's: the proxies and the lead intake tools beside others.
_NAMES_ALL = frozenset({*_PROXIES, *_DECIDE_NAMES, "lead_intake_get", "list_agents"})


@pytest.mark.parametrize("daimon_tools", [None, _NAMES_ALL], ids=["default_on", "allowlist"])
async def test_a_running_step_lists_exactly_what_its_session_enables(
    daimon_tools: frozenset[str] | None,
) -> None:
    """The step's session enables only its own tools and those it lists (`step_daimon_names`).
    A decide step on a default-on agent saw only the proxies, which its session refused; on
    an allowlisting agent its first call went to `call_tool`, refused too."""
    assert await _listed(_step(daimon_tools), _DECIDE) == _DECIDE_NAMES, (
        "a decide step: its two tools, no proxy, no step tool and nothing it does not list"
    )
    listed = frozenset({ServerTool("daimon-mcp", "list_agents")})
    ordinary = StepTools(tool_allowlist=listed, own_tools=OWN_TOOLS)
    assert await _listed(_step(daimon_tools), ordinary) == {"list_agents", *OWN_TOOLS}, (
        "an ordinary step keeps the proxies and its step tools, and nothing it does not list"
    )
    inherit = StepTools(own_tools=OWN_TOOLS)
    before = {*_PROXIES, *_GATED} if daimon_tools is None else set(daimon_tools)
    assert await _listed(_step(daimon_tools), inherit) == before | WORKFLOW_STEP_TOOLS, (
        "a step that keeps its agent's toolset lists as before"
    )


@pytest.mark.parametrize(
    ("daimon_tools", "private", "listed"),
    [
        (None, True, {"where_am_i", "what_can_i_use", "get_long_job"}),
        (
            frozenset({"where_am_i", "list_agents", "call_tool"}),
            True,
            {"where_am_i", "get_long_job"},
        ),
        (frozenset({"list_agents"}), True, {"get_long_job"}),
        (None, False, {*_PROXIES, *_GATED}),
    ],
    ids=["default-on agent", "agent's own list", "agent without them", "shared job"],
)
async def test_a_private_jobs_run_lists_exactly_what_its_session_enables(
    daimon_tools: frozenset[str] | None, private: bool, listed: set[str]
) -> None:
    """Its session enables these by name, so the proxies alone would leave it no tool at all."""
    run = auth_identity(
        uuid.uuid4(), uuid.uuid4(), role=Role.USER, chat_agent_id=uuid.uuid4(),
        daimon_tools=daimon_tools, routine_id=uuid.uuid4(), execution_id=uuid.uuid4(),
    )  # fmt: skip

    async def is_private(auth: AuthIdentity) -> bool:
        assert (auth.tenant_id, auth.routine_id) == (run.tenant_id, run.routine_id)
        return private

    mcp = _server(private_routine=is_private)
    mcp.add_middleware(_SetAuth(run))
    async with Client(mcp) as client:
        assert {tool.name for tool in await client.list_tools()} == listed
    if private:
        catalogue = {*_GATED, *WORKFLOW_STEP_TOOLS, *_OTHERS, *_DECIDE_NAMES}
        live_names = private_names_for(run)
        assert live_names is not None
        assert listed == set(live_names) & catalogue


async def test_a_routine_whose_verified_place_is_gone_lists_nothing() -> None:
    run = auth_identity(
        uuid.uuid4(), uuid.uuid4(), role=Role.USER, chat_agent_id=uuid.uuid4(),
        routine_id=uuid.uuid4(), execution_id=uuid.uuid4(),
    )  # fmt: skip

    async def unavailable(_auth: AuthIdentity) -> None:
        return None

    mcp = _server(private_routine=unavailable)
    mcp.add_middleware(_SetAuth(run))
    async with Client(mcp) as client:
        assert await client.list_tools() == []


async def test_a_private_jobs_run_on_an_isolated_agent_lists_only_what_its_session_enables() -> (
    None
):
    async def is_private(auth: AuthIdentity) -> bool:
        return auth.routine_id == private

    private, shared = uuid.uuid4(), uuid.uuid4()
    listed: dict[uuid.UUID, set[str]] = {}
    for routine_id in (private, shared):
        mcp = _server(private_routine=is_private)
        mcp.add_middleware(
            _SetAuth(
                auth_identity(
                    uuid.uuid4(),
                    uuid.uuid4(),
                    role=Role.USER,
                    isolated=True,
                    chat_agent_id=uuid.uuid4(),
                    routine_id=routine_id,
                    execution_id=uuid.uuid4(),
                )  # fmt: skip
            )
        )
        async with Client(mcp) as client:
            listed[routine_id] = {tool.name for tool in await client.list_tools()}
    assert "find_tools" in listed[shared], "a shared job's list stays"
    assert "what_can_i_use" in listed[private] and "find_tools" not in listed[private]


async def test_a_failed_step_lookup_fails_the_listing() -> None:
    """No guess: a listing wider than the step's session would invite refused calls."""

    async def unreadable(**_lane: Any) -> StepTools | None:
        raise ConnectionError("the database is unreachable")

    mcp = _server(unreadable)
    mcp.add_middleware(_SetAuth(_step()))
    async with Client(mcp) as client:
        with pytest.raises(McpError):
            await client.list_tools()


async def test_a_step_lists_no_named_tool_its_allowlisting_agent_leaves_off() -> None:
    without = frozenset(_NAMES_ALL - {"lead_intake_decide"})
    assert await _listed(_step(without), _DECIDE) == {"lead_intake_read_source"}
    ordinary = StepTools(
        tool_allowlist=frozenset({ServerTool("daimon-mcp", "list_agents")}),
        own_tools=OWN_TOOLS,
    )
    assert "list_agents" not in await _listed(_step(frozenset({"where_am_i"})), ordinary)


@pytest.mark.parametrize("provider_turn", [False, True], ids=["managed", "provider_turn"])
@pytest.mark.parametrize(
    "running",
    [
        _DECIDE,
        None,
        StepTools(
            tool_allowlist=frozenset({ServerTool("daimon-mcp", "where_am_i")}), own_tools=OWN_TOOLS
        ),
        StepTools(own_tools=OWN_TOOLS),
    ],
    ids=["deciding", "none", "ordinary", "inherits"],
)
async def test_a_marked_credential_lists_exactly_the_two_mail_tools_whatever_runs(
    running: StepTools | None, provider_turn: bool
) -> None:
    """They are all it may call (`step_refusal`), also once its step ended or was replaced."""
    for recorded in (None, _NAMES_ALL, frozenset({"where_am_i", "list_agents"})):
        marked = _step(recorded, content_free=True, no_confirmation_surface=provider_turn)
        assert marked.server_decides_step is provider_turn
        assert await _listed(marked, running) == {"lead_intake_read_source", "lead_intake_decide"}


async def test_a_provider_turn_step_keeps_the_listing_its_turn_captured() -> None:
    """A deliberate difference: a provider turn checks this list against the catalogue it
    captured (`template_mcp`), and the server decides its step's calls (`step_refusal`)."""
    for provider in ({"no_confirmation_surface": True}, {"anthropic_disabled": True}):
        assert await _listed(_step(**provider), _DECIDE) == {
            *_PROXIES,
            *_GATED,
            *WORKFLOW_STEP_TOOLS,
        }, provider


async def test_a_held_step_is_listed_no_more_than_its_hold_allows() -> None:
    hold = TurnHold(platform="slack", channel_id="C-SYN-1", client=True)
    kept = StepTools(tool_allowlist=frozenset(), own_tools=OWN_TOOLS)
    listed = await _listed(_step(hold=hold), kept)
    assert listed == OWN_TOOLS & {*HELD_TOOL_ALLOWLIST, *HELD_PROXY_TOOLS}
    assert "ask_human" not in listed, "a held step cannot ask a person"
