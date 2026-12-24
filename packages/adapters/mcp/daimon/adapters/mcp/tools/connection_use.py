"""Connections for an agent in its running turn: what it may use for the person it works for.

The tools are the hub's own (`connection_tools`). This side says who is asking, from
`live_asker`, and adds the two things only a person can do here: say yes to one of their
connections being used in this conversation, and approve each call that asks first. Both are a
press on a card, and both are proven again here before anything runs, whatever the agent says.
Everything else is read afresh for each call, so nothing outlives a share, a setting or a yes
that ended.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.connection_tools import (
    CHANGES,
    NONE,
    Connection,
    Found,
    Lacked,
    overview,
    register_connection_tools,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._card import require_card_in, require_older_than_card
from daimon.adapters.mcp.tools._company_note import agent_note
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._live_asker import Asking, live_asker
from daimon.core.connections import calls, standing
from daimon.core.connections.agent_safety import inner_verdict, runs_alone
from daimon.core.connections.agent_use import (
    AgentUse,
    agent_use,
    for_yes,
    pick,
)
from daimon.core.connections.calls import ByAgent, CallDeps, Result, copy_skill
from daimon.core.connections.decide import Via
from daimon.core.connections.model import Offered, Reach, Refused
from daimon.core.mcp_skills.install import ServerSkill
from daimon.core.stores import connection_consents
from daimon.core.tool_safety import ToolSafetyPolicy
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import JsonValue

NOT_SET_UP = "Connections are not set up on this Daimon yet. Ask whoever runs Daimon."
ANOTHER_AGENT = (
    "An agent adds a connection's skill to itself. Ask that agent in chat to add this skill."
)
NOT_SHARED = (
    "Everyone who talks to an agent reads its skills, so only a skill of a connection that is "
    "shared can be added. Ask an admin to share the connection."
)
NOT_AN_AGENT = "Only an agent in a conversation can use this. Ask Daimon in chat."


@dataclass(frozen=True, slots=True)
class _Lacked(Lacked):
    """A connection the run lacks its owner's yes for."""

    deps: CallDeps
    caller: ByAgent
    reach: Reach

    async def words(self) -> str:
        return await calls.search_words(self.deps, self.reach)

    async def note(self) -> None:
        await calls.note_search(self.deps, self.caller, self.reach)


@dataclass(frozen=True, slots=True, kw_only=True)
class _Approved(Connection):
    """A connection an agent uses. What comes with `make_change` goes on only where the person
    who asks approved this call on its card: `calls` takes that as proven."""

    runtime: McpRuntime
    auth: AuthIdentity
    asking: Asking
    policy: ToolSafetyPolicy

    def _shown(self, tool: Offered) -> Offered:
        """What runs here without a press does not say it asks first: no run has `make_change`."""
        alone = runs_alone(self.policy, self.asking.turn, self.reach, tool)
        return replace(tool, level="full") if alone else tool

    async def call(self, tool: str, arguments: Mapping[str, JsonValue], via: Via) -> Result:
        # With nobody there to approve, `calls` refuses what asks first itself.
        if via == "make_change" and self.asking.turn.asks:
            card = (self.runtime, self.auth, self.asking.origin)
            await require_card_in(*card, tool_name="make_change")
            made = self.reach.connection.created_at
            await require_older_than_card(*card, tool_name="make_change", made=made)
        return await Connection.call(self, tool, arguments, via)


async def _asks(runtime: McpRuntime, auth: AuthIdentity) -> tuple[CallDeps, Asking]:
    if runtime.connections is None:
        raise ToolError(NOT_SET_UP)
    asking = await live_asker(runtime, auth)
    if asking is None:
        raise ToolError(NOT_AN_AGENT)
    return runtime.connections, asking


async def _use(deps: CallDeps, asking: Asking) -> AgentUse:
    now = deps.upstream.clock()
    use = await agent_use(deps.upstream.sessions, deps.settings, asking.turn, now=now)
    if not isinstance(use, AgentUse):
        raise ToolError(use.text)
    return use


async def look(runtime: McpRuntime, auth: AuthIdentity) -> Found:
    """What the calling agent may use now."""
    deps, asking = await _asks(runtime, auth)
    use = await _use(deps, asking)
    policy, listed = runtime.settings.tool_safety, None
    if asking.step is not None:
        policy, listed = asking.step.policy, asking.step.tools.tool_allowlist
    caller = ByAgent(asking.turn, inner_verdict(deps.upstream.sessions, policy, asking.turn))
    sources: list[_Approved] = []
    for reach in use.usable:
        only = None
        if listed is not None:
            only = frozenset(t.tool for t in listed if t.server == reach.handle)
        if only is None or only:
            using = _Approved(
                deps, caller, reach, reach.handle,
                only=only, runtime=runtime, auth=auth, asking=asking, policy=policy,
            )  # fmt: skip
            sources.append(using)
    return Found(
        sources,
        missing=use.missing,
        # Before a yes the closing line alone answers: "none" would be a guess.
        empty="" if use.closed else NONE,
        lacking=[_Lacked(deps, caller, reach) for reach in use.lacking],
        notes=tuple(filter(None, [use.closed, await agent_note(runtime, auth)])),
    )


async def kept_to_spaces(runtime: McpRuntime, auth: AuthIdentity, wanted: str) -> bool:
    """Whether the connection `wanted` names for the calling agent keeps what it says to its
    Spaces; False for a name it cannot use here."""
    try:
        found = await look(runtime, auth)
    except ToolError:
        return False
    picked = pick(found.sources, wanted, missing=found.missing)
    return not isinstance(picked, Refused) and picked.reach.connection.kept_to_spaces


async def copy_connection_skill(
    runtime: McpRuntime, auth: AuthIdentity, *, agent_id: str, connection: str, skill: str
) -> ServerSkill:
    """A skill of a connection the asker reaches, for the calling agent to keep. Never one of
    theirs alone or read with their account: everyone who talks to the agent reads it."""
    deps, asking = await _asks(runtime, auth)
    if asking.turn.agent_id != agent_id:
        raise ToolError(ANOTHER_AGENT)
    reach = (await _use(deps, asking)).find(connection)
    if not isinstance(reach, Reach):
        raise ToolError(reach.text)
    if reach.own_account or not reach.shares:
        raise ToolError(NOT_SHARED)
    verdict = inner_verdict(deps.upstream.sessions, runtime.settings.tool_safety, asking.turn)
    copied = await copy_skill(deps, ByAgent(asking.turn, verdict), connection, skill)
    if not isinstance(copied, ServerSkill):
        raise ToolError(copied.text)
    return copied


async def allow_routine(
    runtime: McpRuntime,
    auth: AuthIdentity,
    deps: CallDeps,
    asking: Asking,
    *,
    connection: str,
    routine: str,
) -> str:
    """Keep the person's yes for one routine to use one connection, once their press on the
    card that named both is proven. The routine and the connection are read again here, from
    this turn, whatever the agent says."""
    found = await standing.routine_yes(
        deps.upstream.sessions, deps.settings, asking.turn,
        connection=connection, routine=routine, now=deps.upstream.clock(),
    )  # fmt: skip
    if isinstance(found, Refused):
        raise ToolError(found.text)
    card = (runtime, auth, asking.origin)
    await require_card_in(*card, tool_name="use_my_connections")
    made = max(found.reach.connection.created_at, found.routine.created_at)
    await require_older_than_card(*card, tool_name="use_my_connections", made=made)
    person = asking.turn.person
    assert person is not None, "a turn nobody asks in is refused above"
    async with runtime.session_factory.begin() as session:
        await standing.allow(
            session, tenant_id=person.tenant_id, account_id=person.account_id,
            agent_id=asking.turn.agent_id, kind="routine", place_id=str(found.routine.id),
            connection_ids=[found.reach.connection.id],
        )  # fmt: skip
    return f"{found.name} can use your {found.reach.connection.name} now."


async def use_my_connections_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, connection: str, routine: str = ""
) -> str:
    """Keep the person's yes for one connection, for this conversation or for one routine, once
    their press on the card is proven."""
    deps, asking = await _asks(runtime, auth)
    if routine:
        return await allow_routine(
            runtime, auth, deps, asking, connection=connection, routine=routine
        )
    use = await _use(deps, asking)
    reach = await for_yes(deps.upstream.sessions, asking.turn, use, connection)
    if isinstance(reach, Refused):
        raise ToolError(reach.text)
    if reach not in use.usable:
        card = (runtime, auth, asking.origin)
        await require_card_in(*card, tool_name="use_my_connections")
        made = reach.connection.created_at
        await require_older_than_card(*card, tool_name="use_my_connections", made=made)
        consent = asking.turn.consent
        assert consent is not None, "refused above in a turn that is not theirs"
        async with runtime.session_factory.begin() as session:
            await connection_consents.allow(
                session, replace(consent, connection_id=reach.connection.id)
            )
    return await overview(await look(runtime, auth), app=False)


def register_connection_use_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    async def found(ctx: Context) -> Found:
        return await look(runtime, await _auth(ctx))

    register_connection_tools(mcp, found, app=False)

    @mcp.tool(annotations=CHANGES)
    async def use_my_connections(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str, connection: str, routine: str = ""
    ) -> str:
        """Ask the person to let you use one of their connections in this conversation, then show
        what you can use. `connection` is its name or its server's address. They answer on a
        card, and their yes is for that connection, here, until tomorrow. Call it when a tool
        says to ask first and the request needs it. Where others read the conversation, call it
        only for a connection the person named. A tool that asks first still asks each time.

        With `routine`, the name of one of their routines, their yes is for that routine instead
        and stands until they stop it. A routine runs with nobody there to ask, so call this
        right after you made one that needs a connection of theirs."""
        # Who asks is read from the running turn, never from the id the agent sends.
        del origin_context_id
        return await use_my_connections_impl(
            runtime, await _auth(ctx), connection=connection, routine=routine
        )


__all__ = [
    "NOT_AN_AGENT",
    "NOT_SET_UP",
    "copy_connection_skill",
    "look",
    "register_connection_use_tools",
    "use_my_connections_impl",
]
