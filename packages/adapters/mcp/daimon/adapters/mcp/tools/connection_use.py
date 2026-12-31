"""Connections for an agent in its running turn: what it may use for the person it works for.

The tools are the hub's own (`connection_tools`). This side says who is asking, from
`live_asker`, and adds the two things only a person can do here: say yes, once, to a connection
somebody else added, and approve each call that asks first. Both are a press on a card, and
both are proven again here before anything runs, whatever the agent says. Everything else is
read afresh for each call, so nothing outlives a share, a setting or a yes that ended.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.connection_tools import (
    CHANGES,
    Connection,
    Found,
    overview,
    register_connection_tools,
)
from daimon.adapters.mcp.contained_access import ContainedDecision, decide_contained
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import routine_privacy
from daimon.adapters.mcp.tools._card import require_card_in, require_older_than_card
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._live_asker import Asking, live_asker
from daimon.core.connections import approval, calls
from daimon.core.connections.agent_safety import inner_verdict, runs_alone
from daimon.core.connections.agent_use import (
    NOT_EVERYONE,
    SPACES_UNREAD,
    AgentUse,
    agent_use,
    for_yes,
    named_for_yes,
)
from daimon.core.connections.calls import ByAgent, CallDeps, Result, Verdict
from daimon.core.connections.decide import Rule, Via
from daimon.core.connections.declared import fit
from daimon.core.connections.model import Offered, Outcome, Person, Reach, Refused
from daimon.core.connections.skills_knowledge import copy_skill
from daimon.core.connections.upstream import NeedsSignIn
from daimon.core.mcp_skills.install import ServerSkill
from daimon.core.private_job import NEEDS_OWNER_YES, ONLY_TO_OWNER, attached_reads, private_use
from daimon.core.private_job_words import (
    PRIVATE_CONNECTION_PROOF_REFUSAL,
    PRIVATE_CONNECTION_TOOL_REFUSAL,
)
from daimon.core.routine_place import RUN_UNAVAILABLE
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolSafetyPolicy
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import JsonValue

NOT_SET_UP = "Connections are not set up on this Daimon yet. Ask whoever runs Daimon."
ANOTHER_AGENT = (
    "An agent adds a connection's skill to itself. Ask that agent in chat to add this skill."
)
NOT_SHARED = (
    "Everyone who talks to an agent reads its skills, so only a skill of a connection shared "
    "with everyone can be added. Ask an admin to share it with everyone."
)
NOT_AN_AGENT = "Only an agent in a conversation can use this. Ask Daimon in chat."


@dataclass(frozen=True, slots=True, kw_only=True)
class _Approved(Connection):
    """A connection an agent uses. What comes with `make_change` goes on only where the person
    who asks approved this call on its card: `calls` takes that as proven."""

    runtime: McpRuntime
    auth: AuthIdentity
    asking: Asking
    policy: ToolSafetyPolicy
    proof_missing: bool = False
    visible_tools: frozenset[str] | None = None

    async def _listed(self) -> list[Offered] | NeedsSignIn | Refused:
        if self.visible_tools is not None and not self.visible_tools:
            return []
        listed = await Connection._listed(self)
        if not isinstance(listed, list):
            return listed
        if self.visible_tools is not None:
            listed = [tool for tool in listed if tool.name in self.visible_tools]
        if not self.proof_missing:
            return listed
        return [
            tool
            for tool in listed
            if fit(self.runtime.settings.mcp_identity, self.reach.connection, tool.name, "run")
            == "runs"
        ]

    def _shown(self, tool: Offered) -> Offered:
        """What runs here without a press does not say it asks first: no run has `make_change`."""
        alone = runs_alone(self.policy, self.asking.turn, self.reach, tool)
        return replace(tool, level="full") if alone else tool

    async def call(self, tool: str, arguments: Mapping[str, JsonValue], via: Via) -> Result:
        resolved = self.reach.connection.signed_server or self.reach.connection.key
        decision = await decide_contained(
            self.runtime,
            self.auth,
            call=ToolCall(
                tool_use_id="contained",
                server_name=resolved,
                tool_name=tool,
                input=dict(arguments),
            ),
        )
        target = decision.connection_for(self.reach) if decision is not None else None
        if decision is not None and (target is None or tool not in target.tools):
            raise ToolError(RUN_UNAVAILABLE)
        # With nobody there to approve, `calls` refuses what asks first itself.
        if self.auth.routine_id is not None:
            live = await routine_privacy(self.runtime, self.auth)
            if live is None or (self.asking.turn.place.private_job and not live):
                raise ToolError(RUN_UNAVAILABLE)
        if (
            self.proof_missing
            and tool
            in attached_reads(self.runtime.settings).get(
                self.reach.connection.signed_server or "", frozenset()
            )
            and fit(self.runtime.settings.mcp_identity, self.reach.connection, tool, "run") == "no"
        ):
            raise ToolError(PRIVATE_CONNECTION_PROOF_REFUSAL)
        if via == "make_change" and self.asking.turn.asks:
            card = (self.runtime, self.auth, self.asking.origin)
            await require_card_in(*card, tool_name="make_change")
            made = self.reach.connection.created_at
            await require_older_than_card(*card, tool_name="make_change", made=made)
        if target is None:
            return await Connection.call(self, tool, arguments, via)
        self._require(tool)
        return await self._call_at(target.reach, tool, arguments, via)


async def _asks(runtime: McpRuntime, auth: AuthIdentity) -> tuple[CallDeps, Asking]:
    if runtime.connections is None:
        raise ToolError(NOT_SET_UP)
    asking = await live_asker(runtime, auth)
    if asking is None:
        raise ToolError(NOT_AN_AGENT)
    if (
        auth.routine_id is not None
        and auth.routine_started_private is not False
        and not asking.turn.place.known
    ):
        raise ToolError(RUN_UNAVAILABLE)
    return runtime.connections, asking


async def _use(deps: CallDeps, asking: Asking) -> AgentUse:
    now = deps.upstream.clock()
    use = await agent_use(deps.upstream.sessions, deps.settings, asking.turn, now=now)
    if not isinstance(use, AgentUse):
        raise ToolError(use.text)
    return use


def _said_yes(verdict: Verdict, approved: frozenset[str]) -> Verdict:
    """A workflow step's approved tools run with no other yes, unless a rule turns them off."""

    async def said(reach: Reach, tool: Offered, arguments: Mapping[str, JsonValue]) -> Rule:
        rule = await verdict(reach, tool, arguments)
        yes = rule != "deny" and f"{reach.handle}/{tool.name}" in approved
        return "alone" if yes else rule

    return said


async def look(runtime: McpRuntime, auth: AuthIdentity) -> Found:
    """What the calling agent may use now."""
    decision: ContainedDecision | None = await decide_contained(runtime, auth)
    deps, asking = await _asks(runtime, auth)
    use = await _use(deps, asking)
    before_private = use
    policy, listed = runtime.settings.tool_safety, None
    # The same verified place decided the run's private fact and its revision.
    private = asking.turn.place.private_job
    proven = asking.turn.place.private_run
    attached: Mapping[str, frozenset[str]] = {}
    if private:
        attached = attached_reads(
            runtime.settings, proven_private_run=asking.turn.place.private_run
        )
        use = private_use(use, attached)
    if asking.step is not None:
        policy, listed = asking.step.policy, asking.step.tools.tool_allowlist
    verdict = inner_verdict(deps.upstream.sessions, policy, asking.turn)
    if asking.step is not None and asking.step.approved:
        verdict = _said_yes(verdict, asking.step.approved)
    caller = ByAgent(asking.turn, verdict, private=private)

    def using(reach: Reach) -> _Approved | None:
        visible = None
        if decision is not None:
            target = decision.connection_for(reach)
            if target is None:
                return None
            reach, visible = target.reach, target.tools
        only = None
        if listed is not None:
            only = frozenset(t.tool for t in listed if t.server == reach.handle)
        elif private:
            only = attached.get(reach.connection.signed_server or "", frozenset())
        if only is not None and not only:
            return None
        if visible is not None:
            only = visible if only is None else only & visible
            if not only:
                return None
        return _Approved(
            deps, caller, reach, reach.handle,
            only=only, runtime=runtime, auth=auth, asking=asking, policy=policy,
            proof_missing=private and not proven, visible_tools=visible,
            **({"refusal": PRIVATE_CONNECTION_TOOL_REFUSAL} if private else {}),
        )  # fmt: skip

    async def by_name(wanted: str) -> Connection | Refused:
        # A private run may refuse a name, but must never leave a first-use ask for anyone.
        if private and decision is None:
            waiting = before_private.named(wanted)
            if (
                isinstance(waiting, Reach)
                and waiting.needs_yes
                and asking.turn.place.kind == "dm"
                and attached.get(waiting.connection.signed_server or "")
            ):
                return Refused(NEEDS_OWNER_YES)
            if (
                not proven
                and isinstance(waiting, Reach)
                and not attached.get(waiting.connection.signed_server or "")
                and attached_reads(runtime.settings).get(waiting.connection.signed_server or "")
            ):
                return Refused(PRIVATE_CONNECTION_PROOF_REFUSAL)
        found = (
            use.find(wanted)
            if private or decision is not None
            else await calls.find_here(deps.upstream.sessions, asking.turn, use, wanted)
        )
        if isinstance(found, Refused):
            return Refused(missing) if private or decision is not None else found
        return using(found) or Refused(missing)

    missing = PRIVATE_CONNECTION_TOOL_REFUSAL if private else use.missing
    # A team room's list also holds what only the asker has, marked.
    sources = [source for reach in use.usable if (source := using(reach))]
    sources += [
        replace(source, mark=NOT_EVERYONE) for reach in use.theirs if (source := using(reach))
    ]
    return Found(
        sources,
        missing=missing,
        describe_listed=private,
        empty=PRIVATE_CONNECTION_PROOF_REFUSAL if private and not proven else "",
        notes=tuple(filter(None, (use.closing, SPACES_UNREAD if use.spaces_unread else None))),
        by_name=by_name,
    )


async def kept_to_spaces(runtime: McpRuntime, auth: AuthIdentity, wanted: str) -> bool:
    """Whether the connection `wanted` names for the calling agent keeps what it says to its
    Spaces; False for a name it cannot use here."""
    try:
        found = await (await look(runtime, auth)).find(wanted)
    except ToolError:
        return False
    return found.reach.connection.kept_to_spaces


async def copy_connection_skill(
    runtime: McpRuntime, auth: AuthIdentity, *, agent_id: str, connection: str, skill: str
) -> ServerSkill:
    """A skill of a connection the asker reaches, for the calling agent to keep. Never one of
    fewer than everyone here, or read with their account: everyone who talks to the agent reads
    it."""
    decision = await decide_contained(runtime, auth)
    if decision is not None:
        # A grant for calls confers no right to copy server resources into an agent.
        raise ToolError(RUN_UNAVAILABLE)
    deps, asking = await _asks(runtime, auth)
    if asking.turn.place.private_job:
        raise ToolError(ONLY_TO_OWNER)
    if asking.turn.agent_id != agent_id:
        raise ToolError(ANOTHER_AGENT)
    reach = (await _use(deps, asking)).find(connection)
    if not isinstance(reach, Reach):
        raise ToolError(reach.text)
    if reach.own_account or all(share.audience != "everyone" for share in reach.shares):
        raise ToolError(NOT_SHARED)
    verdict = inner_verdict(deps.upstream.sessions, runtime.settings.tool_safety, asking.turn)
    copied = await copy_skill(deps, ByAgent(asking.turn, verdict), connection, skill)
    if not isinstance(copied, ServerSkill):
        raise ToolError(copied.text)
    return copied


async def _stop(deps: CallDeps, asking: Asking, connection: str) -> str:
    """End the person's own yes: no card, as nothing opens."""
    use, person = await _use(deps, asking), asking.turn.person
    if person is None or not asking.turn.own:
        raise ToolError(use.closed or use.how)
    found = named_for_yes(use, connection)
    if isinstance(found, Refused):
        raise ToolError(found.text)
    return await _decided(deps, person, found, approval.stop)


async def _decided(
    deps: CallDeps, person: Person, reach: Reach, decide: Callable[..., Awaitable[Outcome]]
) -> str:
    now = deps.upstream.clock()
    done = await decide(deps.upstream.sessions, person, reach.connection.id, now=now)
    if isinstance(done, Refused):
        raise ToolError(done.text)
    return done.text


async def use_my_connections_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, connection: str, stop: bool = False
) -> str:
    """Keep the person's one yes to a connection, once their press on its card is proven, or
    end it."""
    decision = await decide_contained(runtime, auth)
    if decision is not None and not decision.permits(DAIMON_SERVER_NAME, "use_my_connections"):
        raise ToolError(RUN_UNAVAILABLE)
    deps, asking = await _asks(runtime, auth)
    if stop:
        if decision is not None:
            use, person = await _use(deps, asking), asking.turn.person
            found = named_for_yes(use, connection)
            target = decision.connection_for(found) if isinstance(found, Reach) else None
            if person is None or not asking.turn.own or target is None:
                raise ToolError(RUN_UNAVAILABLE)
            return await _decided(deps, person, target.reach, approval.stop)
        return await _stop(deps, asking, connection)
    use = await _use(deps, asking)
    reach = await for_yes(deps.upstream.sessions, asking.turn, use, connection)
    if isinstance(reach, Refused):
        raise ToolError(reach.text)
    if decision is not None:
        target = decision.connection_for(reach)
        if target is None:
            raise ToolError(RUN_UNAVAILABLE)
        reach = target.reach
    if reach.needs_yes:
        card = (runtime, auth, asking.origin)
        await require_card_in(*card, tool_name="use_my_connections")
        made = reach.connection.created_at
        await require_older_than_card(*card, tool_name="use_my_connections", made=made)
        assert asking.turn.person is not None, "refused above in a turn that is not theirs"
        await _decided(deps, asking.turn.person, reach, approval.approve)
    return await overview(await look(runtime, auth), app=False, whole={reach.handle})


def register_connection_use_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    async def found(ctx: Context) -> Found:
        return await look(runtime, await _auth(ctx))

    register_connection_tools(mcp, found, app=False)

    @mcp.tool(annotations=CHANGES)
    async def use_my_connections(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str, connection: str, stop: bool = False
    ) -> str:
        """Ask the person once whether to use a connection somebody else shared with them, then
        show what you can use. `connection` is its name or its server's address. They answer on
        a card. Their yes counts for every agent, chat, task and coding tool of theirs until
        they stop it. Call it when a tool says a connection waits for their yes and the request
        needs it. Where others read the conversation, call it only for one their request is
        about. A tool that asks first still asks each time.

        With `stop`, end their yes when they ask for that: no card, and the next use asks them
        again."""
        # Who asks is read from the running turn, never from the id the agent sends.
        del origin_context_id
        return await use_my_connections_impl(
            runtime, await _auth(ctx), connection=connection, stop=stop
        )


__all__ = [
    "NOT_AN_AGENT",
    "NOT_SET_UP",
    "copy_connection_skill",
    "look",
    "register_connection_use_tools",
    "use_my_connections_impl",
]
