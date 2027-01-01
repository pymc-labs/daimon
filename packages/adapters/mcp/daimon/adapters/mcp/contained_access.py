"""One live containment check for direct tools and relayed connector calls."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

from anthropic import AnthropicError
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.auth.verifier import ended_row
from daimon.adapters.mcp.middleware.listing_mark import mark_undecided
from daimon.core.agent_record_facts import agent_facts
from daimon.core.agent_record_ids import is_record
from daimon.core.connections.model import Reach, Refused
from daimon.core.connector_relay import Connector, connectors_of, finds_agent_by_id
from daimon.core.contained_run import (
    AUTHORITY_UNREAD,
    AgentIdentity,
    ContainedGrant,
    KeptElsewhere,
    Undecided,
    admits,
    authority_or_unread,
    declares_servers,
    definition_now,
    parse_contained_claim,
    verified_grant,
)
from daimon.core.errors import FailedForNow
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import CONTAINED_CLAIM
from daimon.core.mux_compat import read_agent_source
from daimon.core.signed_server_access import dialled_servers
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.tool_safety import APPROVAL_TOOLS, DAIMON_SERVER_NAME, ToolCall, ToolVerdict
from fastmcp.exceptions import AuthorizationError, ToolError
from mux.contracts.resources import Agent, AgentSpec
from mux.errors import ProviderError
from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools._live_asker import Asking
    from daimon.core.connections.calls import CallDeps
    from daimon.core.stores.domain import TurnOriginRow

type Runs = Callable[[ToolCall], Awaitable[bool]]
"""Whether one call runs: what the call itself is decided by."""
type Offer = Literal["own", "declared", "connection", "skill"]
type Step = tuple[str | None, Runs]
"""One decider a use passes, asked about the tool of Daimon's it goes through (None: about the
thing itself)."""


def _route(offer: Offer, own: Runs, decides: Runs) -> tuple[Step, ...]:
    """Every step that can refuse a use of what is offered, in the order the call takes them.
    `own` decides a call of Daimon's tools (`_Own.runs`), `decides` the thing itself."""
    match offer:
        case "own":  # `decides` is whether the tool has anything to reach (`_reaches`).
            return ((None, own), (None, decides))
        case "declared":  # Called by its own name at the relay.
            return ((None, decides),)
        case "connection":
            return (("use_tool", own), (None, decides))
        case "skill":
            return (("load_skill", own), (None, decides))


@dataclass(frozen=True)
class DeclaredTarget:
    connector: Connector
    tools: frozenset[str]


@dataclass(frozen=True)
class ConnectionTarget:
    reach: Reach
    tools: frozenset[str]


@dataclass(frozen=True)
class ContainedDecision:
    own_tools: Mapping[str, frozenset[str]]
    skills: frozenset[tuple[str, str]]
    grant: ContainedGrant | None = None
    declared: tuple[DeclaredTarget, ...] = ()
    connections: tuple[ConnectionTarget, ...] = ()
    # The provider's agent this was decided from; None where Daimon keeps the definition.
    agent: BetaManagedAgentsAgent | None = None
    # Why this is no decision, so it holds nothing. Without it, what is not here is closed, or
    # this process is not set up to serve it.
    undecided: Undecided | None = None

    def permits(self, server: str, tool: str) -> bool:
        return self.grant is not None and admits(self.grant, self.own_tools, server, tool)

    def connection_for(self, reach: Reach) -> ConnectionTarget | None:
        row = reach.connection
        return next(
            (
                target
                for target in self.connections
                if (target.reach.connection.id, target.reach.connection.url) == (row.id, row.url)
            ),
            None,
        )

    def declared_for(self, key: str) -> DeclaredTarget | None:
        return next((target for target in self.declared if target.connector.key == key), None)


@dataclass
class _Unread:
    """Whether a rule or a list this decision rests on could not be read. What it would open is
    refused, which a list must not show as closed."""

    any: bool = False

    def said(self, verdict: ToolVerdict | None) -> None:
        self.any = self.any or (verdict is not None and verdict.unread)


async def _live_connections(
    runtime: McpRuntime,
    identity: AuthIdentity,
    asking: Asking,
    grant: ContainedGrant,
    definition: AgentSpec,
    agent: BetaManagedAgentsAgent,
    own: Runs,
    unread: _Unread,
    *,
    found: Collection[str],
    call: ToolCall | None = None,
) -> tuple[list[DeclaredTarget], list[ConnectionTarget]]:
    """Use the turn's own connection lookup before a listed server is dialled. `found` are the
    agent's own servers whose calls would find this agent (`_agent_kept_elsewhere`)."""
    from daimon.core.connections.agent_use import UNCHECKED, AgentUse, agent_use
    from daimon.core.connections.declared import server_of
    from daimon.core.connections.moved import still_served
    from daimon.core.private_job import attached_reads, private_use

    reads = dict(grant.connector_reads)
    prepared = dict(grant.definition_urls)
    declared_targets: list[DeclaredTarget] = []
    connection_targets: list[ConnectionTarget] = []
    private = asking.turn.place.private_job
    attached: Mapping[str, frozenset[str]] = (
        attached_reads(runtime.settings, proven_private_run=asking.turn.place.private_run)
        if private
        else {}
    )
    declared = connectors_of(definition) if declares_servers(grant.kind) else {}
    public_url = runtime.settings.mcp.public_url
    if declared and public_url and asking.origin is not None and grant.binding is not None:
        agent_id = derive_agent_uuid(tenant_id=grant.binding.tenant_id, ma_agent_id=grant.agent_id)
        async with runtime.session_factory() as session:
            served = await still_served(
                session,
                declared,
                tenant_id=grant.binding.tenant_id,
                agent_id=grant.agent_id,
                since=asking.origin.created_at,
            )
        dialled = await dialled_servers(
            runtime.session_factory,
            runtime.client,
            runtime.settings,
            definition,
            tenant_id=grant.binding.tenant_id,
            workspace=f"{identity.platform}:{identity.external_id}",
            agent_id=agent_id,
            agent_name=asking.origin.responder_name,
            thread_id=grant.binding.channel_id or "",
            public_url=str(public_url),
        )
        declared = {
            key: connector
            for key, connector in declared.items()
            if key in found and key in served and not served[key].moved_to and key in dialled
        }
    else:
        declared = {}
    # The declared route is open only where the run was given the server's own relay address.
    for server, _ in grant.servers:
        connector, origin = declared.get(server), asking.origin
        if connector is None or origin is None or connector.url != prepared[server]:
            continue
        route = _route("declared", own, _declared_runs(runtime, origin, grant, connector))
        declared_targets.append(
            DeclaredTarget(connector, await _let_through(route, server, reads[server], call))
        )
    deps = runtime.connections
    # Where the run may not use a connection at all, no failed read of one is in doubt.
    reached = bool(grant.connection_servers) and await _let_through(
        ((None, own),), DAIMON_SERVER_NAME, {"use_tool"}, call
    )
    if deps is not None and reached:
        use = await agent_use(
            deps.upstream.sessions, runtime.settings, asking.turn, now=deps.upstream.clock()
        )
        if use == Refused(UNCHECKED):
            unread.any = True
        if isinstance(use, AgentUse):
            if private:
                use = private_use(use, attached)
            for server in grant.connection_servers:
                matches = {
                    reach.connection.id: reach
                    for reach in (*use.usable, *use.by_name)
                    if (reach.connection.signed_server or reach.connection.key) == server
                    and use.find(reach.handle) == reach
                    and reach.connection.url == prepared.get(server)
                }
                live = reads.get(server, frozenset())
                if private:
                    live &= attached.get(server, frozenset())
                if not matches and live and use.spaces_failed:
                    unread.any = True
                if len(matches) == 1 and live:
                    reach = next(iter(matches.values()))
                    row = reach.connection
                    signed = server_of(runtime.settings.mcp_identity, row)
                    if row.signed_server is None or (signed is not None and signed.url == row.url):
                        decides = _connection_runs(runtime, deps, asking, reach, agent, unread)
                        route = _route("connection", own, decides)
                        connection_targets.append(
                            ConnectionTarget(reach, await _let_through(route, server, live, call))
                        )
    return declared_targets, connection_targets


async def _live_skills(
    runtime: McpRuntime,
    identity: AuthIdentity,
    asking: Asking,
    grant: ContainedGrant,
    agent: BetaManagedAgentsAgent,
    own: Runs,
    *,
    call: ToolCall | None = None,
) -> frozenset[tuple[str, str]]:
    """Use the caller's live loadable list, then keep only pins still held here."""
    from daimon.adapters.mcp.tools.skill_loading import session_skills_with_origin
    from daimon.core.anthropic_guard import anthropic_configured
    from daimon.core.authz import build_agent_ref
    from daimon.core.channel_skills import applicable_skills
    from daimon.core.stores.channel_skills import list_channel_skills

    binding = grant.binding
    if binding is None or not grant.skills or not anthropic_configured(runtime.client):
        return frozenset()
    caller, origin = await session_skills_with_origin(runtime, identity)
    if origin is None or (asking.origin is not None and origin.id != asking.origin.id):
        return frozenset()
    async with runtime.session_factory() as session:
        rows = await list_channel_skills(
            session,
            tenant_id=binding.tenant_id,
            platform=origin.platform,
            channel_id=origin.parent_channel_id,
        )
    here = applicable_skills(
        rows,
        agent=agent,
        agent_names=build_agent_ref(agent.name, agent.metadata, origin.responder_name).names,
        bodies=None,
    )
    # An unpinned skill was granted at the version it had when the run was prepared.
    held = {
        pin
        for pin in grant.skills
        for skill in agent.skills
        if skill.skill_id == pin[0] and skill.version in (pin[1], "latest")
    } | {(skill.skill_id, skill.version) for skill in here}
    live = frozenset(grant.skills) & frozenset(caller.skills) & held

    async def loads(asked: ToolCall) -> bool:
        return any(skill_id == asked.tool_name for skill_id, _ in live)

    route = _route("skill", own, loads)
    let = await _let_through(route, "skills", {skill_id for skill_id, _ in live}, call)
    return frozenset(pin for pin in live if pin[0] in let)


@dataclass(frozen=True)
class _Own:
    """Daimon's tools a run has now, and `runs`, which decides a call of one. Every way in to a
    connection or a skill asks the same `runs`."""

    names: frozenset[str]
    runs: Runs
    connections_open: bool


async def _live_own(
    runtime: McpRuntime,
    identity: AuthIdentity,
    asking: Asking,
    grant: ContainedGrant,
    agent: BetaManagedAgentsAgent,
    provider: str,
    unread: _Unread,
) -> _Own:
    """The saved allowlist cuts the live place toolset, as it does for a session."""
    from daimon.adapters.mcp.search_transform import private_names_for, run_tools
    from daimon.core.features.model_input import is_isolated
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.features.toolset import place_toolset
    from daimon.core.own_tools import has_new_own_tools
    from daimon.core.stores.agent_daimon_tools import get_enabled_daimon_tools
    from daimon.core.turn.approvals import channel_for_tool_rules
    from daimon.core.turn.unattended import unattended_agent_decider

    binding = grant.binding
    if binding is None:
        return _Own(frozenset(), _never, False)
    place = asking.turn.place
    features = FeaturePlace.of(
        binding.tenant_id,
        place.platform,
        place.room_id,
        place.thread_id,
        agent_id=grant.agent_id,
        backend=provider,
        routine_id=place.routine_id,
    )
    toolset = await place_toolset(runtime.session_factory, runtime.settings, features, agent)
    async with runtime.session_factory() as session:
        saved = await get_enabled_daimon_tools(
            session,
            tenant_id=binding.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=binding.tenant_id, ma_agent_id=grant.agent_id),
        )
    offered = saved if saved is not None else grant.daimon_tools
    effective_identity = replace(
        identity, daimon_tools=saved, new_own_tools=has_new_own_tools(saved)
    )
    names: frozenset[str] = grant.daimon_tools & (
        # A private job keeps its own tools whatever the saved list names, in any run.
        private_names_for(effective_identity) or frozenset()
        if asking.turn.place.private_job
        else offered | run_tools(effective_identity)
    )
    if grant.kind == "watch_report":
        names = frozenset[str]()
    names -= APPROVAL_TOOLS  # Nobody is there to press a card.
    if toolset.hidden_daimon_tools:
        names -= toolset.hidden_daimon_tools
    isolated = is_isolated(agent)
    if isolated or not toolset.daimon_tools:
        names &= toolset.isolated_tools
    public_url = runtime.settings.mcp.public_url
    decide = unattended_agent_decider(
        runtime.settings.tool_safety,
        runtime.session_factory,
        tenant_id=binding.tenant_id,
        agent_id=grant.agent_id,
        server_urls={} if grant.own_url is None else {DAIMON_SERVER_NAME: grant.own_url},
        public_url=None if public_url is None else str(public_url),
        channel_id=channel_for_tool_rules(
            platform=place.platform, channel_id=place.room_id, private_dm_id=None
        ),
    )

    opens = _own_opens(runtime, identity, asking, unread)

    async def runs(asked: ToolCall) -> bool:
        if asked.tool_name not in names:
            return False
        decided = await decide(asked)
        unread.said(decided.verdict)
        return decided.allow and await opens(asked)

    return _Own(names, runs, not isolated or toolset.connections)


def _own_opens(
    runtime: McpRuntime, identity: AuthIdentity, asking: Asking, unread: _Unread
) -> Runs:
    """Whether a tool of Daimon's gets past the checks in its own body that stop it whatever its
    arguments. Best effort: a check this misses refuses at the call, as in an ordinary run. One
    that could not be made now leaves the tool in doubt (`_Unread`); a refusal closes it."""
    from daimon.adapters.mcp.tools._channel_policy import load_read_policy
    from daimon.adapters.mcp.tools._rule_view import load_isolation_view
    from daimon.adapters.mcp.tools.agent_memory import memory_turn
    from daimon.adapters.mcp.tools.discord._client import (
        _require_bot_token,  # pyright: ignore[reportPrivateUsage]
        _require_guild_id,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.discord_admission import unserved
    from daimon.core.routine_place import RUN_UNAVAILABLE
    from daimon.core.self_knowledge import docs_installed

    async def origin_now() -> TurnOriginRow:
        if asking.origin is None:
            raise ToolError(RUN_UNAVAILABLE)
        return asking.origin

    async def opens(asked: ToolCall) -> bool:
        try:
            match asked.tool_name:
                case "memory_view":
                    await memory_turn(runtime, identity, origin_now)
                case "where_am_i":
                    _require_bot_token(runtime)
                    await load_isolation_view(runtime, identity)
                case (
                    "list_channels" | "list_threads" | "read_channel" | "read_thread"
                    | "read_window" | "get_message" | "search_messages"
                ):  # fmt: skip
                    _require_bot_token(runtime)
                    await load_read_policy(runtime, identity, origin_context_id=None)
                case "list_sessions" | "get_session" | "list_session_events":
                    # They show this agent's sessions at Anthropic, where Daimon's has none.
                    if is_record(asking.turn.agent_id):
                        return False
                    await load_read_policy(runtime, identity, origin_context_id=None)
                case "read_daimon_docs" | "search_daimon_docs":
                    return docs_installed(runtime.settings.self_knowledge.docs_root)
                case "use_tool":
                    # Each call of a private job's server is signed for what its owner may read
                    # in Discord now.
                    if unserved(runtime.settings, _require_guild_id(identity)) is not None:
                        return False
                    await load_read_policy(runtime, identity, origin_context_id=None)
                case _:
                    pass
        except (FailedForNow, AnthropicError, ProviderError):
            unread.any = True
            return False
        except ToolError:
            return False
        return True

    return opens


def _reaches(
    connections: Collection[ConnectionTarget], skills: Collection[tuple[str, str]]
) -> Runs:
    """Whether a tool of Daimon's that reaches a connection or a skill has one to reach."""

    async def reaches(asked: ToolCall) -> bool:
        match asked.tool_name:
            case "use_tool":
                return any(target.tools for target in connections)
            case "load_skill" | "list_loadable_skills":
                return bool(skills)
            case _:
                return True

    return reaches


async def _never(_: ToolCall) -> bool:
    return False


def _connection_runs(
    runtime: McpRuntime,
    deps: CallDeps,
    asking: Asking,
    reach: Reach,
    agent: BetaManagedAgentsAgent,
    unread: _Unread,
) -> Runs:
    """Whether a read of a workspace connection runs, decided as its call is, and where Daimon
    signs the call for a private job as its data server's route then decides it. The server is not
    asked what it lists: the call (`calls.call`) and a list of the connection's tools
    (`connection_use._Approved`) check the ordinary listing, which may be cached."""
    from daimon.adapters.mcp.tools._live_asker import caller_of
    from daimon.core.connections.calls import reads_let_through
    from daimon.core.door_private_execution import hosted_run_reads

    caller = caller_of(deps, runtime.settings.tool_safety, asking, said=unread.said)
    signed = reach.connection.signed_server

    async def runs(asked: ToolCall) -> bool:
        name = asked.tool_name
        if not await reads_let_through(deps, caller, reach, [name], ask=False):
            return False
        if signed is None or not caller.private:
            return True
        if asking.fire is None:
            return False
        credential, origin = asking.fire
        async with runtime.session_factory() as session:
            return await hosted_run_reads(
                session,
                settings=runtime.settings,
                credential=credential,
                origin=origin,
                saved=agent,
                server=signed,
                tool=name,
            )

    return runs


def _declared_runs(
    runtime: McpRuntime, origin: TurnOriginRow, grant: ContainedGrant, connector: Connector
) -> Runs:
    """Whether a call to the agent's own server runs in `origin`'s turn: what the run's session
    decides before it calls, then what the relay decides when the call arrives."""
    from daimon.core.connector_relay import turn_verdict
    from daimon.core.continuity.watch_turn import watch_posture
    from daimon.core.turn.approvals import origin_rule_lookup

    policy, sessions = runtime.settings.tool_safety, runtime.session_factory
    urls, also = dict(grant.definition_urls), dict(grant.servers)
    posture = watch_posture(
        policy, rules_for=origin_rule_lookup(sessions, origin, urls, also_urls=also)
    )

    async def runs(asked: ToolCall) -> bool:
        return (await posture.decide(asked)).allow and (
            await turn_verdict(policy, sessions, origin, connector, asked)
        ).verdict == "run"

    return runs


async def _let_through(
    route: tuple[Step, ...], server: str, tools: Collection[str], call: ToolCall | None
) -> frozenset[str]:
    """The tools of `server` that every step of `route` lets run, for a listing and for the one
    `call` alike. What decides the run is asked in full; how this deployment is set up only as far
    as `_own_opens` and `_connection_runs` see it, and the call refuses the rest."""

    async def lets(runs: Runs, server: str, tool: str) -> bool:
        if call is not None and (call.server_name, call.tool_name) == (server, tool):
            return await runs(call)
        return await runs(
            ToolCall(tool_use_id="contained-list", server_name=server, tool_name=tool, input={})
        )

    kept = frozenset(tools)
    for through, runs in route:
        if through is None:
            kept = frozenset([tool for tool in kept if await lets(runs, server, tool)])
        elif kept and not await lets(runs, DAIMON_SERVER_NAME, through):
            return frozenset()
    return kept


async def _agent_kept_elsewhere(
    runtime: McpRuntime, identity: AuthIdentity, asking: Asking, grant: ContainedGrant
) -> tuple[Agent, BetaManagedAgentsAgent, Collection[str]] | None:
    """The agent as its provider has it, and those of its own servers whose calls find it: all
    while the turn's name for it still means it, else those the relay finds it for by its id."""
    servers = dict(grant.servers) if declares_servers(grant.kind) else {}
    by_id = {
        key
        for key in servers
        if finds_agent_by_id(runtime.settings, key, provider_turn=identity.no_confirmation_surface)
    }

    async def read(named: str | None) -> tuple[Agent, BetaManagedAgentsAgent] | None:
        return await read_agent_source(
            runtime.client,
            grant.agent_id,
            tenant_id=identity.tenant_id,
            records=runtime.session_factory,
            named=named,
        )

    if asking.origin is not None and servers.keys() - by_id:
        found = await read(asking.origin.responder_name)
        if found is not None:
            return *found, servers
        if not by_id:
            return None
    found = await read(None)
    return None if found is None else (*found, by_id)


async def decide_contained(
    runtime: McpRuntime, identity: AuthIdentity, *, call: ToolCall | None = None
) -> ContainedDecision | None:
    """The grant intersects with this request's own live turn before discovery. One call is
    decided once (`admitted_identity`)."""
    if identity.contained_claim is None:
        return None
    if identity.contained_decision is not None:
        return identity.contained_decision
    grant = identity.contained_grant
    if grant is None or grant.binding is None:
        return ContainedDecision({}, frozenset(), undecided="grant")
    from daimon.adapters.mcp.tools._live_asker import live_asker

    try:
        if grant.kind == "private_job" and (
            identity.routine_id is None
            or identity.execution_id != grant.binding.id
            or identity.routine_started_private is not True
        ):
            return ContainedDecision({}, frozenset(), undecided="run")
        asking = await live_asker(runtime, identity)
        if asking is None or (grant.kind == "watch_report" and asking.origin is None):
            return ContainedDecision({}, frozenset(), undecided="turn")
        if grant.kind == "private_job" and not asking.turn.place.private_job:
            return ContainedDecision({}, frozenset(), undecided="place")
        async with runtime.session_factory() as session:
            if not await authority_or_unread(
                session,
                runtime.settings,
                grant.binding,
                session_id=identity.chat_session_id,
            ):
                # An answer, not a doubt: the run may use nothing now.
                return ContainedDecision({}, frozenset())
        record = await definition_now(
            runtime.session_factory, AgentIdentity(grant.binding.tenant_id, grant.agent_id)
        )
        if isinstance(record, KeptElsewhere):
            read = await _agent_kept_elsewhere(runtime, identity, asking, grant)
        else:
            read = None
            if record is not None:
                facts = agent_facts(record, tenant_id=str(grant.binding.tenant_id))
                read = record, facts, dict(grant.servers)
        if read is None or read[1].archived_at is not None:
            return ContainedDecision({}, frozenset(), undecided="agent")
        definition, agent, found = read[0].spec, read[1], read[2]
        unread = _Unread()
        own = await _live_own(
            runtime, identity, asking, grant, agent, definition.model.provider, unread
        )
        declared, connections = await _live_connections(
            runtime,
            identity,
            asking,
            grant,
            definition,
            agent,
            own.runs,
            unread,
            found=found,
            call=call,
        )
        if not own.connections_open:
            declared, connections = [], []
        skills = await _live_skills(runtime, identity, asking, grant, agent, own.runs, call=call)
        names = own.names
        if call is not None:  # A decision for one call holds no other tool of Daimon's.
            names &= {call.tool_name} if call.server_name == DAIMON_SERVER_NAME else frozenset()
        route = _route("own", own.runs, _reaches(connections, skills))
        own_tools = await _let_through(route, DAIMON_SERVER_NAME, names, call)
    except (*AUTHORITY_UNREAD, AuthorizationError):
        return ContainedDecision({}, frozenset(), undecided="read")
    if unread.any and call is None:  # A list says what the run may use, or that it can't say.
        return ContainedDecision({}, frozenset(), undecided="read")
    return ContainedDecision(
        {DAIMON_SERVER_NAME: own_tools},
        skills,
        grant,
        tuple(target for target in declared if target.tools),
        tuple(target for target in connections if target.tools),
        agent if isinstance(record, KeptElsewhere) else None,
    )


async def visible_identity(
    runtime: McpRuntime, identity: AuthIdentity, *, server: str
) -> frozenset[str] | None:
    """None means ordinary; a contained run sees one live decision's allowance."""
    decision = await decide_contained(runtime, identity)
    if decision is not None and decision.undecided is not None:
        mark_undecided(decision.undecided)
    return None if decision is None else decision.own_tools.get(server, frozenset())


async def visible_skills_identity(
    runtime: McpRuntime, identity: AuthIdentity
) -> frozenset[tuple[str, str]] | None:
    decision = await decide_contained(runtime, identity)
    return None if decision is None else decision.skills


async def admitted_identity(
    runtime: McpRuntime,
    identity: AuthIdentity,
    *,
    tool: str,
    arguments: Mapping[str, object] | None = None,
) -> AuthIdentity | None:
    """The caller of one own tool, carrying the call's only decision; None when refused."""
    decision = await decide_contained(
        runtime,
        identity,
        call=ToolCall(
            tool_use_id="contained",
            server_name=DAIMON_SERVER_NAME,
            tool_name=tool,
            input=dict(arguments or {}),
        ),
    )
    if decision is None:
        return identity
    if not decision.permits(DAIMON_SERVER_NAME, tool):
        return None
    return replace(identity, contained_decision=decision)


async def decision_claims(
    runtime: McpRuntime | None, claims: Mapping[str, object], *, call: ToolCall | None = None
) -> ContainedDecision | None:
    """A relayed call reloads and verifies the row, then makes its own live decision."""
    if CONTAINED_CLAIM not in claims:
        return None
    if runtime is None:
        return ContainedDecision({}, frozenset())
    claim = parse_contained_claim(claims.get(CONTAINED_CLAIM))
    jti = claims.get("jti")
    if claim is None or not isinstance(jti, str):
        return ContainedDecision({}, frozenset())
    try:
        token_id = uuid.UUID(jti)
        async with runtime.session_factory() as session:
            row = await get_mcp_token(session, jti=token_id)
            if row is None or ended_row(row, datetime.now(UTC)) is not None:
                return ContainedDecision({}, frozenset())
            grant = verified_grant(claim, row)
        if grant is None:
            return ContainedDecision({}, frozenset())
        from daimon.adapters.mcp.auth.resolver import contained_identity_from_claims

        identity = contained_identity_from_claims(claims, grant)
        if identity is None:
            return ContainedDecision({}, frozenset())
        return await decide_contained(runtime, identity, call=call)
    except (SQLAlchemyError, ValueError, AuthorizationError):
        return ContainedDecision({}, frozenset())


__all__ = [
    "ContainedDecision",
    "admitted_identity",
    "decide_contained",
    "decision_claims",
    "visible_identity",
    "visible_skills_identity",
]
