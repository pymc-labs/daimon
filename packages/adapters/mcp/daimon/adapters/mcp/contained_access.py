"""One live containment check for direct tools and relayed connector calls."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.core.connections.model import Reach
from daimon.core.connector_relay import Connector, connectors_of
from daimon.core.contained_run import (
    AgentIdentity,
    ContainedGrant,
    KeptElsewhere,
    admits,
    authority,
    declares_servers,
    definition_now,
    dials_server,
    parse_contained_claim,
    verified_grant,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import CONTAINED_CLAIM
from daimon.core.mux_compat import read_agent_source
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.tool_safety import APPROVAL_TOOLS, DAIMON_SERVER_NAME, ToolCall
from fastmcp.exceptions import AuthorizationError
from mux.contracts.resources import AgentSpec
from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools._live_asker import Asking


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


async def _live_connections(
    runtime: McpRuntime,
    asking: Asking,
    grant: ContainedGrant,
    definition: AgentSpec,
) -> tuple[list[DeclaredTarget], list[ConnectionTarget]]:
    """Use the turn's own connection lookup before a listed server is dialled."""
    from daimon.core.connections.agent_use import AgentUse, agent_use
    from daimon.core.connections.calls import unattended_read_levels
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
        declared = {
            key: connector
            for key, connector in declared.items()
            if key in served
            and not served[key].moved_to
            and dials_server(
                runtime.settings,
                definition,
                connector.url,
                agent_id=agent_id,
                thread_id=grant.binding.channel_id or "",
                public_url=str(public_url),
            )
        }
    else:
        declared = {}
    # The declared route is open only where the run was given the server's own relay address.
    for server, _ in grant.servers:
        connector = declared.get(server)
        if connector is not None and connector.url == prepared[server]:
            live = frozenset(tool for tool in reads[server] if connector.permission(tool) == "auto")
            if live:
                declared_targets.append(DeclaredTarget(connector, live))
    deps = runtime.connections
    if deps is not None:
        use = await agent_use(
            deps.upstream.sessions, runtime.settings, asking.turn, now=deps.upstream.clock()
        )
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
                if len(matches) == 1 and live:
                    reach = next(iter(matches.values()))
                    row = reach.connection
                    signed = server_of(runtime.settings.mcp_identity, row)
                    if row.signed_server is None or (signed is not None and signed.url == row.url):
                        live = await unattended_read_levels(deps, reach, live)
                        connection_targets.append(ConnectionTarget(reach, live))
    return declared_targets, connection_targets


async def _live_skills(
    runtime: McpRuntime,
    identity: AuthIdentity,
    asking: Asking,
    grant: ContainedGrant,
    definition: AgentSpec,
) -> frozenset[tuple[str, str]]:
    """Use the caller's live loadable list, then keep only pins still held here."""
    from daimon.adapters.mcp.tools.skill_loading import session_skills_with_origin
    from daimon.core.channel_skills import channel_pin_applies
    from daimon.core.stores.channel_skills import list_channel_skills

    binding = grant.binding
    if binding is None or not grant.skills:
        return frozenset()
    caller, origin = await session_skills_with_origin(runtime, identity)
    if origin is None or (asking.origin is not None and origin.id != asking.origin.id):
        return frozenset()
    async with runtime.session_factory() as session:
        agent_name = definition.name
        # An unpinned skill was granted at the version it had when the run was prepared.
        agent_pins = {
            pin
            for pin in grant.skills
            for skill in definition.skills or ()
            if skill.id == pin[0] and skill.version in (pin[1], None, "latest")
        }
        channel_pins = {
            (pin.skill_id, pin.version)
            for pin in await list_channel_skills(
                session,
                tenant_id=binding.tenant_id,
                platform=origin.platform,
                channel_id=origin.parent_channel_id,
            )
            if channel_pin_applies(pin, agent_names=(agent_name,))
        }
    return frozenset(grant.skills) & frozenset(caller.skills) & frozenset(agent_pins | channel_pins)


async def _live_own(
    runtime: McpRuntime,
    identity: AuthIdentity,
    asking: Asking,
    grant: ContainedGrant,
    definition: AgentSpec,
) -> tuple[frozenset[str], bool]:
    """The saved allowlist cuts the live place toolset, as it does for a session."""
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.adapters.mcp.search_transform import private_names_for, run_tools
    from daimon.core.agent_record_facts import project_tools
    from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.features.toolset import place_toolset
    from daimon.core.own_tools import has_new_own_tools
    from daimon.core.stores.agent_daimon_tools import get_enabled_daimon_tools
    from mux.drivers.anthropic import agent_payload
    from mux.profiles import MANAGED_AGENTS, backend_profile
    from pydantic import TypeAdapter

    binding = grant.binding
    if binding is None:
        return frozenset(), False
    raw = (
        agent_payload(definition).get("tools")
        if backend_profile(definition.model.provider) == MANAGED_AGENTS.profile_id
        else project_tools(
            definition.tools,
            {},
        )
    )
    # place_toolset reads built-in settings and isolation; connector policy is read by
    # connectors_of above. The provider payload may omit optional connector fields.
    if raw is not None and not isinstance(raw, list):
        raise ValueError("unreadable prepared toolset")
    builtin_raw: list[Mapping[str, object]] = []
    for item in cast(list[object], raw or []):
        if isinstance(item, Mapping):
            tool = cast(Mapping[str, object], item)
            if str(tool.get("type", "")).startswith("agent_toolset"):
                builtin_raw.append(tool)
    tools = cast(
        list[Any],
        TypeAdapter(BetaManagedAgentsAgent.model_fields["tools"].annotation).validate_python(
            builtin_raw
        ),
    )
    agent = BetaManagedAgentsAgent.model_construct(
        tools=tools, metadata=dict(definition.metadata or {})
    )
    place = asking.turn.place
    features = FeaturePlace.of(
        binding.tenant_id,
        place.platform,
        place.room_id,
        place.thread_id,
        agent_id=grant.agent_id,
        backend=definition.model.provider,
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
    names: frozenset[str] = grant.daimon_tools & (offered | run_tools(effective_identity))
    if asking.turn.place.private_job:
        names &= private_names_for(effective_identity) or frozenset()
    if grant.kind == "watch_report":
        names = frozenset[str]()
    names -= APPROVAL_TOOLS  # Nobody is there to press a card.
    if toolset.hidden_daimon_tools:
        names -= toolset.hidden_daimon_tools
    isolated = (agent.metadata or {}).get(MA_METADATA_KEY_ISOLATED) == "true"
    if isolated or not toolset.daimon_tools:
        names &= toolset.isolated_tools
    return names, not isolated or toolset.connections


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
        return ContainedDecision({}, frozenset())
    from daimon.adapters.mcp.tools._live_asker import live_asker

    agent = None
    try:
        if grant.kind == "private_job" and (
            identity.routine_id is None
            or identity.execution_id != grant.binding.id
            or identity.routine_started_private is not True
        ):
            return ContainedDecision({}, frozenset())
        asking = await live_asker(runtime, identity)
        if asking is None or (grant.kind == "watch_report" and asking.origin is None):
            return ContainedDecision({}, frozenset())
        if grant.kind == "private_job" and not asking.turn.place.private_job:
            return ContainedDecision({}, frozenset())
        async with runtime.session_factory() as session:
            if not await authority(
                session,
                runtime.settings,
                grant.binding,
                session_id=identity.chat_session_id,
            ):
                return ContainedDecision({}, frozenset())
            definition = await definition_now(
                session, AgentIdentity(grant.binding.tenant_id, grant.agent_id)
            )
        if isinstance(definition, KeptElsewhere):
            read = await read_agent_source(
                runtime.client,
                grant.agent_id,
                tenant_id=grant.binding.tenant_id,
                records=runtime.session_factory,
                # The relay finds the agent whose own servers a turn may call by its name.
                named=asking.origin.responder_name
                if asking.origin is not None and declares_servers(grant.kind)
                else None,
            )
            definition = None
            if read is not None and read[1].archived_at is None:
                definition, agent = read[0].spec, read[1]
        if definition is None:
            return ContainedDecision({}, frozenset())
        declared, connections = await _live_connections(runtime, asking, grant, definition)
        skills = await _live_skills(runtime, identity, asking, grant, definition)
        own, connections_open = await _live_own(runtime, identity, asking, grant, definition)
        if not connections_open:
            declared, connections = [], []
        if grant.kind == "watch_report":
            from daimon.core.continuity.watch_turn import watch_posture
            from daimon.core.turn.approvals import origin_rule_lookup

            assert asking.origin is not None
            posture = watch_posture(
                runtime.settings.tool_safety,
                rules_for=origin_rule_lookup(
                    runtime.session_factory,
                    asking.origin,
                    dict(grant.definition_urls),
                    also_urls=dict(grant.servers),
                ),
            )

            async def retained_tools(server: str, tools: frozenset[str]) -> frozenset[str]:
                retained = set[str]()
                for tool in tools:
                    candidate = ToolCall(
                        tool_use_id="contained-list",
                        server_name=server,
                        tool_name=tool,
                        input={},
                    )
                    if call is not None and (call.server_name, call.tool_name) == (server, tool):
                        candidate = call
                    if (await posture.decide(candidate)).allow:
                        retained.add(tool)
                return frozenset(retained)

            declared = [
                replace(target, tools=await retained_tools(target.connector.key, target.tools))
                for target in declared
            ]
            connections = [
                replace(
                    target,
                    tools=await retained_tools(
                        target.reach.connection.signed_server or target.reach.connection.key,
                        target.tools,
                    ),
                )
                for target in connections
            ]
        if call is not None and call.server_name == DAIMON_SERVER_NAME and call.tool_name in own:
            from daimon.core.turn.approvals import (
                agent_rule_lookup,
                origin_rule_lookup,
                unattended_decider,
            )

            urls = {DAIMON_SERVER_NAME: grant.own_url} if grant.own_url is not None else {}
            rules = (
                origin_rule_lookup(runtime.session_factory, asking.origin, urls)
                if asking.origin is not None
                else agent_rule_lookup(
                    runtime.session_factory,
                    tenant_id=grant.binding.tenant_id,
                    agent_id=grant.agent_id,
                    server_urls=urls,
                    channel_id=asking.turn.place.room_id,
                )
            )
            verdict = await unattended_decider(
                runtime.settings.tool_safety,
                trusted_servers=frozenset({DAIMON_SERVER_NAME}),
                rules_for=rules,
                daimon_rules=True,
            )(call)
            if not verdict.allow:
                own = own - {call.tool_name}
    except (SQLAlchemyError, ValueError, AuthorizationError):
        return ContainedDecision({}, frozenset())
    return ContainedDecision(
        {DAIMON_SERVER_NAME: own},
        skills,
        grant,
        tuple(target for target in declared if target.tools),
        tuple(target for target in connections if target.tools),
        agent,
    )


async def visible_identity(
    runtime: McpRuntime, identity: AuthIdentity, *, server: str
) -> frozenset[str] | None:
    """None means ordinary; a contained run sees one live decision's allowance."""
    decision = await decide_contained(runtime, identity)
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
            if (
                row is None
                or row.revoked_at is not None
                or (row.expires_at is not None and row.expires_at <= datetime.now(UTC))
            ):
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
