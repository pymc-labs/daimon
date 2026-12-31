"""One live containment check for direct tools and relayed connector calls."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.core.contained_run import (
    AgentIdentity,
    ContainedGrant,
    admits,
    authority,
    definition_now,
    parse_contained_claim,
    verified_grant,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import CONTAINED_CLAIM
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall
from fastmcp.exceptions import AuthorizationError
from mux.contracts.resources import AgentSpec
from sqlalchemy.exc import SQLAlchemyError

if TYPE_CHECKING:
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools._live_asker import Asking


@dataclass(frozen=True)
class ContainedDecision:
    tools: Mapping[str, frozenset[str]]
    skills: frozenset[tuple[str, str]]
    grant: ContainedGrant | None = None

    def permits(self, server: str, tool: str) -> bool:
        return self.grant is not None and admits(self.grant, self.tools, server, tool)


async def _live_connections(
    runtime: McpRuntime,
    asking: Asking,
    grant: ContainedGrant,
    definition: AgentSpec,
) -> dict[str, frozenset[str]]:
    """Use the turn's own connection lookup before a listed server is dialled."""
    from daimon.core.connections.agent_use import AgentUse, agent_use
    from daimon.core.connector_relay import connectors_of
    from daimon.core.private_job import attached_reads, private_use

    reads = dict(grant.connector_reads)
    prepared = dict(grant.definition_urls)
    allowed: dict[str, frozenset[str]] = {}
    private = asking.turn.place.private_job
    attached: Mapping[str, frozenset[str]] = (
        attached_reads(runtime.settings, proven_private_run=asking.turn.place.private_run)
        if private
        else {}
    )
    declared = {} if private else connectors_of(definition)
    for server, connector in declared.items():
        if server in reads and prepared.get(server) == connector.url:
            live = frozenset(tool for tool in reads[server] if connector.permission(tool) == "auto")
            if live:
                allowed[server] = live
    deps = runtime.connections
    if deps is not None:
        use = await agent_use(
            deps.upstream.sessions, runtime.settings, asking.turn, now=deps.upstream.clock()
        )
        if isinstance(use, AgentUse):
            if private:
                use = private_use(use, attached)
            for server in grant.connection_servers:
                if server in declared:
                    continue
                matches = [
                    reach
                    for reach in (*use.usable, *use.by_name)
                    if (reach.connection.signed_server or reach.connection.key) == server
                    and use.find(reach.handle) == reach
                    and reach.connection.url == prepared.get(server)
                ]
                live = reads.get(server, frozenset())
                if private:
                    live &= attached.get(server, frozenset())
                if len(matches) == 1 and live:
                    allowed[server] = live
    return allowed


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
        agent_pins = {
            (skill.id, skill.version)
            for skill in definition.skills or ()
            if skill.version is not None
        }
        if grant.agent_id.startswith("agent_"):
            agent_pins = set(grant.definition_skills)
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
    if toolset.hidden_daimon_tools:
        names -= toolset.hidden_daimon_tools
    isolated = (agent.metadata or {}).get(MA_METADATA_KEY_ISOLATED) == "true"
    if isolated or not toolset.daimon_tools:
        names &= toolset.isolated_tools
    return names, not isolated or toolset.connections


async def decide_contained(
    runtime: McpRuntime, identity: AuthIdentity, *, call: ToolCall | None = None
) -> ContainedDecision | None:
    """The grant intersects with this request's own live turn before discovery."""
    if identity.contained_claim is None:
        return None
    grant = identity.contained_grant
    if grant is None or grant.binding is None:
        return ContainedDecision({}, frozenset())
    from daimon.adapters.mcp.tools._live_asker import live_asker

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
        if definition is None:
            return ContainedDecision({}, frozenset())
        if not isinstance(definition, AgentSpec):
            if grant.prepared_definition is None:
                return ContainedDecision({}, frozenset())
            definition = AgentSpec.model_validate(grant.prepared_definition)
        connections = await _live_connections(runtime, asking, grant, definition)
        skills = await _live_skills(runtime, identity, asking, grant, definition)
        own, connections_open = await _live_own(runtime, identity, asking, grant, definition)
        if not connections_open:
            connections = {}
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
            narrowed: dict[str, frozenset[str]] = {}
            for server, tools in connections.items():
                retained = set[str]()
                for tool in tools:
                    candidate = ToolCall(
                        tool_use_id="contained-list",
                        server_name=server,
                        tool_name=tool,
                        input={},
                    )
                    if (await posture.decide(candidate)).allow:
                        retained.add(tool)
                narrowed[server] = frozenset(retained)
            connections = narrowed
            if call is not None and call.server_name != DAIMON_SERVER_NAME:
                verdict = await posture.decide(call)
                if not verdict.allow:
                    server = call.server_name
                    if server in connections:
                        connections[server] -= {call.tool_name}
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
    return ContainedDecision({DAIMON_SERVER_NAME: own, **connections}, skills, grant)


async def visible_identity(
    runtime: McpRuntime, identity: AuthIdentity, *, server: str
) -> frozenset[str] | None:
    """None means ordinary; a contained run sees one live decision's allowance."""
    decision = await decide_contained(runtime, identity)
    return None if decision is None else decision.tools.get(server, frozenset())


async def visible_skills_identity(
    runtime: McpRuntime, identity: AuthIdentity
) -> frozenset[tuple[str, str]] | None:
    decision = await decide_contained(runtime, identity)
    return None if decision is None else decision.skills


async def admits_identity(
    runtime: McpRuntime,
    identity: AuthIdentity,
    *,
    server: str,
    tool: str | None,
    arguments: Mapping[str, object] | None = None,
) -> bool:
    decision = await decide_contained(
        runtime,
        identity,
        call=ToolCall(
            tool_use_id="contained",
            server_name=server,
            tool_name=tool,
            input=dict(arguments or {}),
        )
        if tool is not None
        else None,
    )
    if decision is None:
        return True
    return decision.permits(server, tool) if tool is not None else bool(decision.tools.get(server))


async def decision_claims(
    runtime: McpRuntime | None, claims: Mapping[str, object], *, call: ToolCall | None = None
) -> ContainedDecision | None:
    """Nested relay calls reload and verify the row, then use the same live decision."""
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
    "admits_identity",
    "decide_contained",
    "decision_claims",
    "visible_identity",
    "visible_skills_identity",
]
