"""The connections given to a run's agent, as the run uses them.

A step or an Action names a tool `server/tool`, wherever the server is kept. For a connection
the run's record keeps `address_of` in place of a server's URL, and every call goes through
`connections.calls` for the account the run runs as, so a pause, a review and the call record
hold in a run as they do in chat.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Final, cast

from daimon.core.agent_servers import Agent, named, usable_by
from daimon.core.call_place import CallPlace, of_routine
from daimon.core.config import Settings
from daimon.core.connections.agent_safety import safety_of
from daimon.core.connections.agent_use import AgentTurn, agent_use, pick, routine_turn
from daimon.core.connections.decide import decide_call
from daimon.core.connections.model import Held, Offered, Refused
from daimon.core.mcp_server_url import same_ascii_mcp_url
from daimon.core.stores import connections as store
from daimon.core.stores import identity, tenants, workflows
from daimon.core.stores.connections import ConnectionRow
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy, ToolVerdict
from daimon.core.workflows.place import workflow_subject
from daimon.core.workflows.preflight import homed
from daimon.core.workflows.runs import Sessions, StepWork
from daimon.core.workflows.spec import ActionNode, AgentNode
from sqlalchemy.ext.asyncio import AsyncSession

#: Daimon's tools that show an agent its connections, or read what is not a tool.
CONNECTION_READS: Final = frozenset(
    {"what_can_i_use", "find_tools", "read_skill", "read_knowledge"}
)
#: The two that run a tool of a connection, which a step's rules are about.
CONNECTION_CALLS: Final = frozenset({"use_tool", "make_change"})
#: What a step with a tool list keeps to reach a listed tool of a connection. `make_change`
#: waits for a person's press, so no run has it: `use_tool` runs what a run may.
LISTED_STEP_TOOLS: Final = frozenset({"what_can_i_use", "find_tools", "use_tool"})

_ADDRESS: Final = "connection:"


def address_of(conn: ConnectionRow) -> str:
    """What a run's record keeps for a connection where it keeps a server's URL."""
    return f"{_ADDRESS}{conn.id}"


async def given_address(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent: Agent,
    person: uuid.UUID | None,
    server: str,
) -> str | None:
    """The address of the connection the agent calls `server`."""
    found = await named(session, tenant_id=tenant_id, agent=agent, word=server, person=person)
    return None if found is None or found.connection is None else address_of(found.connection)


async def given_name(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent: Agent,
    person: uuid.UUID | None,
    address: str,
) -> str | None:
    """The agent's name for the connection at `address`: its own (`address_of`), or, for a call
    approved while the server was still in the agent's definition, the server's URL."""
    servers = await usable_by(session, tenant_id=tenant_id, agent=agent, person=person)
    held = [(s.name, s.connection) for s in servers if s.connection is not None]
    names = [name for name, conn in held if address_of(conn) == address] or [
        name for name, conn in held if same_ascii_mcp_url(conn.url, address)
    ]
    return names[0] if len(names) == 1 else None


async def turn_of_run(
    session: AsyncSession, work: StepWork, agent_id: str, *, held: str | None = None
) -> AgentTurn:
    """The run as an agent's turn that nobody attends, for the account it runs as, where the
    step works: an agent step's `at`, an Action's start channel. A step that works nowhere
    answers only its run, as a routine in a private chat does."""
    run = work.run
    place = CallPlace.unknown(run.tenant_id, held=held)
    flow = await workflows.get_workflow(
        session, tenant_id=run.tenant_id, workflow_id=run.workflow_id
    )
    tenant = await tenants.get_tenant(session, run.tenant_id)
    if flow is not None and tenant is not None and isinstance(work.node, AgentNode | ActionNode):
        flow = homed(flow, work.spec)
        account = run.run_as_account_id
        ids = await identity.platform_external_ids(
            session,
            tenant_id=run.tenant_id,
            platform=tenant.platform,
            account_ids=[] if account is None else [account],
        )
        subject = workflow_subject(
            flow,
            work.node,
            home=flow.home_channel_id,
            run_as=None if account is None else ids.get(account),
            agent_name="",
            agent_id=agent_id,
            platform=tenant.platform,
            origin=run.origin,
        )
        place = of_routine(subject, platform=tenant.platform, owner=account, held=held)
        place = replace(place, kind=place.kind or "dm", routine_id=None)
    return await routine_turn(session, place, agent_id)


@dataclass(frozen=True, slots=True)
class Behind:
    """The tool behind `use_tool` or `make_change`: the call as if its server were attached to
    the agent, whether an admin approved it as a read, and what tool safety says of it."""

    call: ToolCall
    reads: bool
    verdict: ToolVerdict


BehindOf = Callable[[ToolCall], Awaitable[Behind | str]]
"""The tool behind a call, or why it cannot be used."""


def behind_of(
    sm: Sessions,
    settings: Settings,
    policy: ToolSafetyPolicy,
    work: StepWork,
    agent_of: Callable[[], Awaitable[str]],
) -> BehindOf:
    """`BehindOf` for a step under its own `policy`. The server is not asked: the call itself
    checks the tool again, as it is listed then."""

    async def behind(call: ToolCall) -> Behind | str:
        agent_id = await agent_of()
        async with sm() as session:
            turn = await turn_of_run(session, work, agent_id)
        use = await agent_use(sm, settings, turn, now=datetime.now(UTC))
        if isinstance(use, Refused):
            return use.text
        reach = pick(use.usable, str(call.input.get("connection") or ""), missing=use.missing)
        if isinstance(reach, Refused):
            return reach.text
        name, sent = str(call.input.get("tool") or ""), call.input.get("arguments")
        arguments = cast("dict[str, object]", sent) if isinstance(sent, dict) else {}
        async with sm() as session:
            rows = await store.list_tools(
                session, tenant_id=turn.place.tenant_id, connection_id=reach.connection.id
            )
        mine = [row for row in rows if row.name == name]
        kinds = {row.kind for row in mine if row.state == "approved" and row.kind is not None}
        tool: Offered | Held | None = None
        if kinds:
            # Worded differently for different people, it is a read only where every wording is.
            tool = Offered(name, "", {}, "read" if kinds == {"read"} else "change")
        elif mine:
            tool = Held(name, "off" if all(row.state == "off" for row in mine) else "waiting")
        decision = decide_call(reach, tool)
        if decision.verdict == "refuse":
            return decision.text
        assert isinstance(tool, Offered), "anything else was refused above"
        inner = call.model_copy(
            update={"server_name": reach.handle, "tool_name": name, "input": arguments}
        )
        verdict = await safety_of(sm, policy, turn, reach, inner, reads=tool.reads)
        return Behind(inner, tool.reads, verdict)

    return behind


__all__ = [
    "CONNECTION_CALLS",
    "CONNECTION_READS",
    "LISTED_STEP_TOOLS",
    "Behind",
    "BehindOf",
    "address_of",
    "behind_of",
    "given_address",
    "given_name",
    "turn_of_run",
]
