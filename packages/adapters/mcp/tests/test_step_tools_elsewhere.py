"""A tool that a company data server keeps for a workflow's contained step, or declares no more: no
ordinary path runs it or shows it, though the server lists it and a row from before gives it full
access."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.personal_access import personal_read_names
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.agent_servers import reached_by, usable_by
from daimon.core.agent_tool_rule_admin import connection_choices
from daimon.core.authz import Subject
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.declared import declared_policy
from daimon.core.connections.model import Actor, Deps, Person
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connections.views import detail
from daimon.core.connector_relay import ToolsCache
from daimon.core.stores import connections
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.approvals import attached_pause
from daimon.core.workflows.catalog import agent_tool_ids

from .test_agent_company_data import ASKER, GUILD, Setup
from .test_company_data_changes import certified_room as certified_room
from .test_company_data_changes import chat as chat
from .test_company_data_changes import evidence_time as evidence_time
from .test_company_data_changes import on as on
from .test_company_data_changes import pinned_identity as pinned_identity
from .test_company_data_changes import prepare, sql
from .test_company_data_changes import sessions as sessions
from .test_confirm_company_data_change import Wire, confirm
from .test_confirm_company_data_change import wire as wire


def _deps(on: Setup) -> CallDeps:
    sessions, settings = on.room.sessions, on.settings

    def clock() -> datetime:
        return datetime.now(UTC)

    client: Any = None
    upstream = UpstreamDeps(sessions, None, settings.mcp_identity, clock=clock)
    changes = Deps(sessions, client, None, settings.mcp_identity, None, clock)
    return CallDeps(upstream, settings, ToolsCache(), None, changes)


async def _an_agents_list(on: Setup, tool: str) -> bool:
    return f"{tool} (" in (await on.call("what_can_i_use", await on.token()))[1]


async def _an_agents_search(on: Setup, tool: str) -> bool:
    return tool in (await on.call("find_tools", await on.token(), query=f"{tool} clicks"))[1]


async def _an_agents_read(on: Setup, tool: str) -> bool:
    refused, _ = await on.read(await on.token(), tool)
    asked = on.seen.count("tools/call")
    on.seen.clear()
    assert asked == (0 if refused else 1)
    return not refused


async def _a_persons_own_app(on: Setup, tool: str) -> bool:
    (server,) = on.settings.mcp_identity.doors
    none = frozenset[str]()
    return tool in personal_read_names(server.door, denied=none, asks=none, operator_writes=none)


async def _a_change_an_agent_prepares(on: Setup, tool: str) -> bool:
    return not (await prepare(on, tool))[0]


async def _a_change_that_waits(on: Setup, tool: str) -> bool:
    """One the person was shown before the operator kept the tool for a step."""
    assert not (await prepare(on, arguments={"title": tool}))[0]
    await sql(
        on, "UPDATE company_data_changes SET tool = :tool WHERE status = 'waiting'", tool=tool
    )
    return not (await confirm(on))[0]


async def _a_call_of_an_attached_server(on: Setup, tool: str) -> bool:
    call = ToolCall(tool_use_id="1", server_name="company", tool_name=tool, input={})
    return attached_pause(call, settings=on.settings, policy=on.settings.tool_safety).allow


async def _the_connections_screen(on: Setup, tool: str) -> bool:
    async with on.room.sessions() as db:
        (conn,) = await connections.list_connections(db, tenant_id=on.room.tenant_id)
        saved = await connections.list_tools(db, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert (tool, "full") in [(row.name, row.level) for row in saved]
    person = Person(on.room.tenant_id, on.person.account_id, "discord", ASKER, GUILD)
    shown = await detail(_deps(on), Actor(person, admin=True), conn.id)
    assert shown is not None
    return tool in [row.name for row in shown.tools]


async def _the_rule_picker(on: Setup, tool: str) -> bool:
    deps = _deps(on)
    edits = AgentEditDeps(deps.changes.client, on.room.sessions, None, on.settings)
    actor = AgentActor(on.room.tenant_id, on.person.account_id, Subject(is_admin=True), "web")
    choices = await connection_choices(edits, actor=actor, calls=deps)
    return f"company/{tool}" in [choice.tool for choice in choices]


async def _the_workflow_editor(on: Setup, tool: str) -> bool:
    agent = on.provider_agent
    reached = await reached_by(
        on.room.sessions, tenant_id=on.room.tenant_id, account_id=on.person.account_id
    )
    async with on.room.sessions() as db:
        policy = await declared_policy(db, on.settings, on.room.tenant_id)
    return f"company/{tool}" in agent_tool_ids(agent, usable_by(agent, reached), policy)


async def _the_editor_by_a_saved_toolset(on: Setup, tool: str) -> bool:
    """An agent still has the server from before it was a connection, with that tool by name."""
    saved = {
        "type": "mcp_toolset", "mcp_server_name": "company",
        "default_config": {"enabled": True, "permission_policy": {"type": "always_ask"}},
        "configs": [{"name": tool, "enabled": True, "permission_policy": {"type": "always_ask"}}],
    }  # fmt: skip
    raw = on.provider_agent.model_dump(mode="json") | {"tools": [saved]}
    agent = BetaManagedAgentsAgent.model_validate(raw)
    async with on.room.sessions() as db:
        policy = await declared_policy(db, on.settings, on.room.tenant_id)
    offered = agent_tool_ids(agent, (), policy)
    assert "company/*" in offered
    return f"company/{tool}" in offered


@pytest.mark.parametrize("chat", ["step-tools"], indirect=True)
@pytest.mark.parametrize(
    ("path", "ordinary", "kept"),
    [
        (_an_agents_list, "summary", "open_item"),
        (_an_agents_list, "edit", "finish"),
        (_an_agents_search, "summary", "open_item"),
        (_an_agents_read, "summary", "open_item"),
        (_a_persons_own_app, "summary", "open_item"),
        (_a_change_an_agent_prepares, "edit", "finish"),
        (_a_change_that_waits, "edit", "finish"),
        (_a_call_of_an_attached_server, "summary", "open_item"),
        (_the_connections_screen, "summary", "open_item"),
        (_the_connections_screen, "summary", "dropped"),
        (_the_rule_picker, "edit", "finish"),
        (_the_rule_picker, "edit", "dropped"),
        (_the_workflow_editor, "edit", "finish"),
        (_the_workflow_editor, "edit", "dropped"),
        (_the_editor_by_a_saved_toolset, "edit", "finish"),
    ],
    ids=lambda value: value.__name__.strip("_") if callable(value) else None,
)
async def test_no_ordinary_path_runs_or_shows_a_steps_tool(
    on: Setup, wire: Wire, path: Callable[[Setup, str], Awaitable[bool]], ordinary: str, kept: str
) -> None:
    """Each path first takes an ordinary tool of the same server and kind."""
    assert await path(on, ordinary) is True
    sent = len(wire.sent)
    assert await path(on, kept) is False
    assert len(wire.sent) == sent and "tools/call" not in on.seen
