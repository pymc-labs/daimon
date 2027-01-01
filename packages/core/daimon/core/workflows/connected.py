"""The connections of the person a run runs as, as the run uses them.

A step or an Action names a tool `server/tool`, wherever the server is kept. For a connection
the run's record keeps `address_of` in place of a server's URL, and every call goes through
`connections.calls` for the account the run runs as, so a pause, a tool's level and the call
record hold in a run as they do in chat.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Final, Literal, cast

from daimon.core.agent_servers import reached_by
from daimon.core.call_place import CallPlace, of_routine
from daimon.core.config import Settings
from daimon.core.connections.agent_safety import (
    inner_verdict,
    runs_alone,
    safety_of,
    step_verdict,
)
from daimon.core.connections.agent_use import LIVE_STEP, AgentTurn, RunStep, agent_use, owner_turn
from daimon.core.connections.calls import (
    ByAgent,
    CallDeps,
    find_here,
    no_answer,
    own_tools,
    step_let_through,
)
from daimon.core.connections.decide import Rule, decide_call
from daimon.core.connections.declared import within
from daimon.core.connections.model import Offered, Reach, Refused, lists_per_person
from daimon.core.connections.review import level_of, tool_kind
from daimon.core.mcp_server_url import same_ascii_mcp_url
from daimon.core.stores import connections as store
from daimon.core.stores import identity, tenants, workflows
from daimon.core.stores.connection_run_asks import TaskKind
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy, ToolVerdict
from daimon.core.workflows.place import workflow_subject
from daimon.core.workflows.preflight import homed
from daimon.core.workflows.runs import Sessions, StepWork
from daimon.core.workflows.signed_step import kept_tools, signed_tools
from daimon.core.workflows.spec import ActionNode, AgentNode
from daimon.core.workflows.taint import reads_company_data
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
NO_END: Final = "None of the tools it may use ends the step."


def address_of(conn: ConnectionRow) -> str:
    """What a run's record keeps for a connection where it keeps a server's URL."""
    return f"{_ADDRESS}{conn.id}"


async def connection_address(sm: Sessions, run: RunRow, agent_id: str, server: str) -> str | None:
    """The address of the connection the agent calls `server` that the person the run runs as
    reaches."""
    held = await reached_by(sm, tenant_id=run.tenant_id, account_id=run.run_as_account_id)
    meant = (s.connection for s in held if s.name_for(agent_id) == server)
    return next((address_of(conn) for conn in meant if conn is not None), None)


async def connection_at(
    sm: Sessions, run: RunRow, agent_id: str, address: str
) -> tuple[str, ConnectionRow] | None:
    """The connection at `address` that the person the run runs as reaches, and the agent's name
    for it: its own address (`address_of`), or, for a call approved while the server was still
    in the agent's definition, the server's URL."""
    servers = await reached_by(sm, tenant_id=run.tenant_id, account_id=run.run_as_account_id)
    held = [(s.name_for(agent_id), s.connection) for s in servers if s.connection is not None]
    found = [it for it in held if address_of(it[1]) == address] or [
        it for it in held if same_ascii_mcp_url(it[1].url, address)
    ]
    return found[0] if len(found) == 1 else None


async def data_server_name(sm: Sessions, run: RunRow, agent_id: str, signed: str) -> str | None:
    """The agent's name for the connection of the company data server declared as `signed`; None
    where the person the run runs as does not reach it."""
    held = await reached_by(sm, tenant_id=run.tenant_id, account_id=run.run_as_account_id)
    meant = (s for s in held if s.connection is not None and s.connection.signed_server == signed)
    return next((s.name_for(agent_id) for s in meant), None)


async def turn_of_run(
    session: AsyncSession, work: StepWork, agent_id: str, *, held: str | None = None
) -> AgentTurn:
    """The run as an agent's turn that nobody attends, for the account it runs as, where the
    step works: an agent step's `at`, an Action's start channel. A step that works nowhere
    answers only its run, as a routine in a private chat does. An Action on an ordinary
    connection has no `step`: it works like a routine's run."""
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
    step: RunStep | None = run.mode if isinstance(work.node, AgentNode) else None
    if step == "live" and signed_tools(work.node):
        step = "closed"
    if reads_company_data(work.node, work.catalog):
        step = "action"
    task: tuple[TaskKind, str] = ("workflow", str(run.workflow_id))
    turn = await owner_turn(session, place, agent_id, task=task, step=step)
    return replace(turn, step_tools=kept_tools(work.node)) if step == "closed" else turn


async def step_server(deps: CallDeps, caller: ByAgent) -> Reach | Refused:
    """The one connection whose tools a contained step lists, by the name its agent calls it now.
    `Refused.again` where its place or its person's Spaces could not be read."""
    turn, up = caller.turn, deps.upstream
    use = await agent_use(up.sessions, deps.settings, turn, now=up.clock())
    if isinstance(use, Refused):
        return use
    found = use.find(next(iter(turn.step_tools), "").partition("/")[0])
    if isinstance(found, Reach):
        return found
    return replace(found, again=use.room.kind == "unreadable" or use.spaces_unread)


async def tools_now(
    deps: CallDeps,
    work: StepWork,
    agent_id: str,
    policy: ToolSafetyPolicy,
    approved: Collection[str],
) -> dict[str, Literal["read", "write"]] | Refused:
    """What a contained step that starts may use of its company server, each tool with its kind: all
    that it lists (`kept_tools`), by the gate that each call then asks, else why not."""
    sessions = deps.upstream.sessions
    async with sessions() as session:
        turn = await turn_of_run(session, work, agent_id)
    caller = ByAgent(turn, step_verdict(sessions, policy, turn, approved))
    reach = await step_server(deps, caller)
    if isinstance(reach, Refused):
        return reach
    listed, refused = await step_let_through(deps, caller, reach)
    if refused is not None:
        return refused
    held: dict[str, Literal["read", "write"]] = {
        f"{reach.handle}/{tool['name']}": "read" if tool_kind(tool) == "read" else "write"
        for tool in listed
    }
    return held if "write" in held.values() else Refused(NO_END)


@dataclass(frozen=True, slots=True)
class Behind:
    """The tool behind `use_tool` or `make_change`: the call as if its server were attached to
    the agent, whether it is a read, what tool safety says of it, whether it works on company
    data, and `asks`: the refusal where its level asks a person first and nobody let it run
    alone."""

    call: ToolCall
    reads: bool
    verdict: ToolVerdict
    company_data: bool
    asks: str | None = None


BehindOf = Callable[[ToolCall], Awaitable[Behind | str]]
"""The tool behind a call, or why it cannot be used."""


def behind_of(
    sm: Sessions,
    settings: Settings,
    policy: ToolSafetyPolicy,
    work: StepWork,
    agent_of: Callable[[], Awaitable[str]],
    calls: CallDeps | None = None,
) -> BehindOf:
    """`BehindOf` for a step under its own `policy`. The server is not asked: the call itself
    checks the tool again, as it is listed then. Only one that lists tools per person is, with
    `calls` and as the run, as nothing else says what a tool of the run's person does, and for
    as long as the call itself waits for it."""

    async def behind(call: ToolCall) -> Behind | str:
        agent_id = await agent_of()
        async with sm() as session:
            turn = await turn_of_run(session, work, agent_id)
        use = await agent_use(sm, settings, turn, now=datetime.now(UTC))
        if isinstance(use, Refused):
            return use.text
        wanted = str(call.input.get("connection") or "")
        reach = await find_here(sm, turn, use, wanted)
        if isinstance(reach, Refused):
            return reach.text
        name, sent = str(call.input.get("tool") or ""), call.input.get("arguments")
        arguments = cast("dict[str, object]", sent) if isinstance(sent, dict) else {}
        if lists_per_person(reach.connection):
            runner = ByAgent(turn, inner_verdict(sm, policy, turn))
            rows = [] if calls is None else await own_tools(calls, runner, reach, patient=True)
            if not rows:
                return no_answer(reach.connection).text
        else:
            async with sm() as session:
                noted = await store.list_tools(
                    session, tenant_id=turn.place.tenant_id, connection_id=reach.connection.id
                )
            rows = within(settings.mcp_identity, reach.connection, noted)
        row = next((row for row in rows if row.name == name), None)
        tool = None if row is None else Offered(name, "", {}, row.kind, level_of(row))
        decision = decide_call(reach, tool, "run", app=False)
        if decision.verdict == "refuse":
            return decision.text
        assert tool is not None, "a missing tool was refused above"
        inner = call.model_copy(
            update={"server_name": reach.handle, "tool_name": name, "input": arguments}
        )
        verdict = await safety_of(sm, policy, turn, reach, inner, reads=tool.reads)
        rule: Rule = "alone" if runs_alone(policy, turn, reach, tool) else "allow"
        step = turn.where in LIVE_STEP
        alone = decide_call(reach, tool, "run", app=False, rule=rule, attended=False, step=step)
        if verdict.outcome != "allow" or alone.verdict == "run":
            return Behind(inner, tool.reads, verdict, reach.connection.kept_to_spaces)
        asks = verdict.model_copy(update={"outcome": "deny", "reason": "agent_rule_ask"})
        return Behind(inner, tool.reads, asks, reach.connection.kept_to_spaces, alone.text)

    return behind


__all__ = [
    "CONNECTION_CALLS",
    "CONNECTION_READS",
    "LISTED_STEP_TOOLS",
    "Behind",
    "BehindOf",
    "address_of",
    "behind_of",
    "connection_address",
    "connection_at",
    "data_server_name",
    "step_server",
    "tools_now",
    "turn_of_run",
]
