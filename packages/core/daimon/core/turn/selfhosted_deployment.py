"""Explicit self-hosted manifests; only the admitted tenant can resolve credentials."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Collection, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import perf_counter
from typing import TYPE_CHECKING, Literal
from urllib.parse import parse_qsl, urlencode, urlsplit

import httpx
import structlog
from daimon.core.temporary_helpers import HelperRefused, narrowed_target
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.host_spend_cap import SpendGuard, spend_cap_notifier, spend_hearer
from daimon.core.turn.hosted_codec import SELFHOSTED
from daimon.core.turn.isolated_chat import isolated_chat
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.core.turn.selfhosted_host import HOST, SelfHostedHostRuntime, persisted_cursor
from daimon.core.turn.stage_timing import elapsed_ms, stage_timer
from daimon.core.turn.web_search_sources import claude_searches, selfhosted_searches
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ResourceRef, Revision, Scope, SkillRef
from mux.contracts.resources import Agent, AgentSpec, SessionSpec
from mux.drivers.selfhosted import DirectTransport, ModelAbilities, carries_mcp_authorization
from mux.drivers.selfhosted.wire import BUILTIN_TOOLS, Workers
from mux.errors import ProviderError, ScopeViolation
from mux.profiles.anthropic import MANAGED_AGENTS
from pydantic import (
    JsonValue,
)

if TYPE_CHECKING:
    from daimon.core.stores.neutral_catalog import AgentRevision
    from daimon.core.tool_safety import ToolSafetyPolicy
    from mux.drivers.selfhosted import HarnessConfig

PROFILE = SELFHOSTED.profile
log = structlog.get_logger(__name__)
#: All the time an old session's files get to be read (`reading_runtime`).
READING_S = 30


def pins_holder(served: Agent, agent_id: str, version: int) -> Agent:
    """The served agent as the answering agent's own record at its admitted version: the
    record whose pins, through their recorded uploaders, a reply's skills load from."""
    ref = served.ref.model_copy(update={"id": agent_id})
    return served.model_copy(update={"ref": ref, "revision": Revision(local=version)})


def host_tool_policy(
    safety: ToolSafetyPolicy,
    servers: tuple[str, ...],
    *,
    asks_before_publishing: bool,
    rule_tools: frozenset[str],
) -> dict[str, Literal["auto", "ask", "deny"]]:
    """Project host gates so every guarded invocation reaches host approval."""
    from daimon.core.tool_safety import CONFIRMED_DAIMON_TOOLS, PUBLISH_TOOLS

    policy: dict[str, Literal["auto", "ask", "deny"]] = {}
    if safety.enabled:
        policy.update({server + "/*": "ask" for server in servers if server != "daimon-mcp"})
        for key in safety.denied:
            policy[key if "/" in key else key + "/*"] = "deny"
    asked = set(CONFIRMED_DAIMON_TOOLS) | set(rule_tools)
    if asks_before_publishing:
        asked.update(PUBLISH_TOOLS)
        asked.add("artifact_publish")
    # A proxy is gated only when host policy needs to inspect the underlying tool.
    # With default settings, neutral proxy calls retain automatic execution.
    if safety.enabled or rule_tools or asks_before_publishing:
        asked.add("call_tool")
    for name in asked:
        policy.setdefault("daimon-mcp/" + name, "ask")
    return policy


def merge_tool_policy(
    original: JsonValue,
    host: Mapping[str, Literal["auto", "ask", "deny"]],
    *,
    carded: Collection[str] = (),
) -> dict[str, JsonValue]:
    """Combine effective permissions, including wildcard defaults, without widening.

    `carded` names the signed servers, where the relay posts Daimon's own card before a call
    that needs one: the harness asks nothing there, so a person is asked once."""
    if not isinstance(original, dict):
        raise ValueError("invalid driver tool policy")
    rank = {"auto": 0, "ask": 1, "deny": 2}

    def permission(policy: Mapping[str, JsonValue], key: str) -> str:
        value = policy.get(key, policy.get(key.split("/")[0] + "/*", "auto"))
        if not isinstance(value, str) or value not in rank:
            raise ValueError("invalid driver permission")
        return value

    merged = {
        key: max((permission(original, key), permission(host, key)), key=rank.__getitem__)
        for key in original.keys() | host.keys()
    }
    return {
        key: "auto" if each == "ask" and key.partition("/")[0] in carded else each
        for key, each in merged.items()
    }


async def prepare_selfhosted_turn(
    request: ProviderPreparationRequest,
) -> ProviderPreparationRequest:
    """Read the tenant's setup and the turn's offered model, once, before the runtime."""
    from daimon.core.selfhosted_models import load_turn_setup

    revision = request.admission.backend_revision
    if (
        revision is None
        or revision.profile != PROFILE
        or revision.model is None
        or request.selfhosted is not None
    ):
        return request
    async with request.deps.sessionmaker() as session:
        turn = await load_turn_setup(
            session,
            request.tenant_id,
            revision.model,
            agent_id=request.admission.agent.id,
            settings=request.deps.settings,
            now=request.now(),
        )
    from daimon.core.selfhosted_usage import SelfhostedTariff
    from daimon.core.turn.daily_model_cap import check_daily_model_cap

    # No harness call yet: the daily model cap and the deployment's ceiling refuse plainly.
    await check_daily_model_cap(
        request,
        provider="selfhosted",
        model=turn.model.id,
        price=SelfhostedTariff.offered(turn.model, turn.setup).price(request.now().date()),
        cap=request.deps.selfhosted_daily_model_cap_usd,
    )
    return replace(request, selfhosted=turn)


def build_selfhosted_runtime(request: ProviderPreparationRequest) -> SelfHostedHostRuntime:
    from daimon.core.channel_backend import BackendUnsupported, check_backend
    from daimon.core.helpers import MAX_RUNNING, runs_workers

    revision, scope, turn = request.admission.backend_revision, request.scope, request.selfhosted
    if (
        revision is None
        or revision.profile != PROFILE
        or revision.model is None
        or turn is None
        or turn.model.id != revision.model
        or str(turn.setup.tenant_id) != scope.tenant_id
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    try:
        check_backend(revision)
    except BackendUnsupported as error:
        raise AdmissionDenied(reason="backend_unsupported") from error
    setup = turn.setup
    from daimon.core.turn.runtime_manifest import serves_source

    # A turn that runs its agent's source serves that spec on the setup's harness record.
    agent_origin = serves_source(request.admission)
    served = request.target_spec if agent_origin else None
    limits = request.admission.limits
    if agent_origin and served is None:
        raise AdmissionDenied(reason="backend_unsupported")
    if not agent_origin and (
        request.admission.agent.id != setup.agent_id
        or request.admission.environment.id != setup.environment_id
    ):
        raise ScopeViolation(request.thread_id, "self-hosted setup differs from admitted resources")
    from daimon.core.channel_environments import has_unrestricted_network
    from daimon.core.config import load_settings
    from daimon.core.selfhosted_models import harness_matches
    from daimon.core.selfhosted_usage import (
        ChargedTo,
        SelfhostedTariff,
        admit_selfhosted_usage,
        record_selfhosted_usage,
        turn_admission_key,
    )
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
    from mux.drivers.selfhosted import HarnessConfig

    model = revision.model
    settings = load_settings()
    # An isolated agent chat turn runs its isolated target (`prepare_source`), with
    # no skill but its own and no MCP credential.
    isolated = isolated_chat(request.admission)
    if isolated and not agent_origin:
        raise AdmissionDenied(reason="backend_unsupported")
    # Only servers read the reply's MCP credential, so one with none of them mints none.
    serverless = isolated or (limits is not None and DAIMON_SERVER_NAME not in limits.servers)
    tariff = SelfhostedTariff.offered(turn.model, setup)
    searches = tariff.abilities().web_search and claude_searches(
        [tool.model_dump(mode="json") for tool in request.admission.agent.tools],
        request.admission.toolset,
    )
    if limits is not None and limits.bare and "web_search" in limits.builtins and not searches:
        raise HelperRefused("the model it would run on can't search the web here.")
    charged_to = ChargedTo(
        platform_user_id=request.external_user_id,
        channel_id=revision.channel.channel_id,
        agent_id=request.admission.agent.id,
        exempt=request.admission.billing_exempt is not None,
    )
    from daimon.core.mux_backend import owner_turn_scope

    # A shared thread's session is the thread owner's; its grant and credential stay the caller's.
    shared = request.admission.shared_owner
    turn_scope = owner_turn_scope(scope, str(shared) if shared is not None else None)

    class ServedAgents(SelfHostedAgents):
        """Serves the consented agent spec as the harness record's: an agent-origin turn."""

        async def retrieve(self, scope: Scope, ref: ResourceRef) -> Agent:
            live = await super().retrieve(scope, ref)
            if ref != agent_ref:
                return live
            if served is not None:
                return live.model_copy(update={"spec": served})
            # The harness's own agent has no prepared target; a limited helper runs it narrowed.
            narrowed = live.spec if limits is None else narrowed_target(live.spec, limits)
            return live.model_copy(update={"spec": narrowed})

    agents, environments = (
        ServedAgents(request.deps.sessionmaker),
        SelfHostedEnvironments(request.deps.sessionmaker),
    )

    def ref(kind: str, id_: str) -> ResourceRef:
        return ResourceRef(
            id=id_,
            kind=kind,
            provider="selfhosted",
            account_scope_id=scope.tenant_id,
            tenant_id=scope.tenant_id,
            account_id=None,
        )

    agent_ref, environment_ref = (
        ref("agent", setup.agent_id),
        ref("environment", setup.environment_id),
    )
    from daimon.core.turn.selfhosted_tools import MintedMcpAuthorization, TurnTools

    config: HarnessConfig | None = None
    prepared_tools: TurnTools | None = None
    prepared_spec: AgentSpec | None = None
    minted: MintedMcpAuthorization | None = None
    client: httpx.AsyncClient | None = None
    finalized = False  # cleaned up: a later request opens a client of its own and closes it
    transport_impl: DirectTransport | None = None
    environment_pin: Revision | None = None
    active_turn: tuple[str, str] | None = None
    session_bindings: dict[str, str] = {}
    receipt_cursors: dict[str, int] = {}
    transport_high_water: dict[str, int] = {}
    history_floors: dict[tuple[str, str | None], int] = {}
    ended_turns: set[str] = set()
    started, stage_ms = perf_counter(), dict[str, float]()
    mark = stage_timer(stage_ms)
    agent_policy: dict[str, JsonValue] = {}
    host_policy: dict[str, Literal["auto", "ask", "deny"]] = {}
    signed_servers: frozenset[str] = frozenset()

    def left_s() -> float:
        """What is left of the reply's time limit, the one its place sets for every agent."""
        return (request.deadline - request.now()).total_seconds()

    if left_s() <= 0:
        raise ValueError("self-hosted MCP token requires a positive remaining turn deadline")

    def check(configured: ConfigRevision, authorized: Scope) -> None:
        if configured != revision or authorized not in (scope, turn_scope):
            raise ScopeViolation(
                request.thread_id, "self-hosted runtime differs from admitted turn"
            )

    async def plan(preparation: ProviderPreparationRequest) -> SessionSpec:
        nonlocal config, prepared_tools, prepared_spec, environment_pin, host_policy, signed_servers
        if preparation.admission.backend_revision is None:
            raise AdmissionDenied(reason="backend_unsupported")
        check(preparation.admission.backend_revision, preparation.scope)
        agent = await agents.retrieve(scope, agent_ref)
        environment = await environments.retrieve(scope, environment_ref)
        admitted = preparation.admission
        if (
            admitted.source_sealed
            and admitted.environment.id != setup.environment_id
            and not has_unrestricted_network(admitted.environment)
        ):
            # Every reply here runs in the setup's environment, whose network is the host's:
            # a sealed place on another, limited one (even to some hosts) never confirmed it.
            raise AdmissionDenied(
                reason="backend_unsupported", cause="network_limits", provider=revision.backend
            )
        extension = environment.spec.native_config
        if (
            agent.lifecycle != "active"
            or environment.lifecycle != "active"
            or agent.spec.model.provider != "selfhosted"
            or extension is None
            or extension.namespace != "selfhosted.environment"
            or extension.version != 1
        ):
            raise AdmissionDenied(reason="backend_unsupported")
        environment_pin = environment.revision
        config = HarnessConfig.model_validate(extension.value)
        if not harness_matches(config, setup):
            raise AdmissionDenied(reason="backend_unsupported")
        from mux.drivers.selfhosted import agent_tool_policy

        agent_policy.update(agent_tool_policy(agent.spec))
        host_policy = host_tool_policy(
            request.deps.tool_safety,
            tuple(connection.name for connection in agent.spec.mcp_servers or ()),
            asks_before_publishing=preparation.admission.asks_before_publishing,
            rule_tools=preparation.admission.daimon_rule_tools,
        )
        # The place's tool features can only take tools away here: deny never widens.
        toolset = preparation.admission.toolset
        # The harness knows only its own tools; its web search is a switch of the turn.
        host_policy.update(
            {
                name: "deny"
                for name, enabled in toolset.builtins.items()
                if not enabled and name in BUILTIN_TOOLS
            }
        )
        if not toolset.daimon_tools:
            # Of Daimon's tools an agent marked isolated has these alone (`SessionToolset`).
            own = {f"daimon-mcp/{name}" for name in toolset.isolated_tools}
            for key in {*host_policy, "daimon-mcp/*"} - own:
                if key.startswith("daimon-mcp/"):
                    host_policy[key] = "deny"
            for key in own:
                host_policy.setdefault(key, "auto")
        host_policy.update({f"daimon-mcp/{name}": "deny" for name in toolset.hidden_host_tools})
        from daimon.core.channel_skills import feature_skill_refs, platform_skill_refs
        from daimon.core.stores.channel_skills import list_channel_skills
        from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
        from daimon.core.turn.selfhosted_tools import (
            DAIMON_MCP_SERVER,
            build_turn_tools,
            load_turn_skill_bundles,
            switched_skills,
        )

        public_url, signing_secret = request.deps.mcp.public_url, request.deps.mcp.jwt_secret
        if public_url is None or signing_secret is None:
            raise AdmissionDenied(reason="backend_unsupported")
        # An isolated agent chat turn keeps its own skills only.
        platform_authored = (
            ()
            if isolated
            else (
                *platform_skill_refs(
                    preparation.admission.agent, request.platform, request.deps.platform_skills
                ),
                *feature_skill_refs(preparation.admission.features),
            )
        )
        channel_rows = []
        if not isolated:
            async with request.deps.sessionmaker() as session:
                channel_rows = await list_channel_skills(
                    session,
                    tenant_id=request.tenant_id,
                    platform=request.platform,
                    channel_id=revision.channel.channel_id,
                )
        own_refs, platform_refs, channel_rows = switched_skills(
            preparation.admission.identity,
            agent=agent.spec.skills or (),
            platform=tuple(
                SkillRef(
                    id=skill.skill_id,
                    source=MANAGED_AGENTS.provider if skill.type != "custom" else None,
                )
                for skill in platform_authored
            ),
            channel=channel_rows,
        )
        names = tuple(
            dict.fromkeys(
                name for name in (agent.spec.name, preparation.admission.config.agent_name) if name
            )
        )
        refs = own_refs + platform_refs
        held = {skill.id for skill in refs}
        refs += tuple(
            SkillRef(id=row.skill_id, version=row.version)
            for row in channel_rows
            if row.skill_id not in held
            and (row.owner_agent_name is None or row.owner_agent_name in names)
        )
        bundles = await load_turn_skill_bundles(
            request.deps.defaults_root / "skills",
            refs,
            scope=scope,
            catalog=PostgresNeutralCatalog(
                request.deps.sessionmaker, provider="selfhosted", account_scope_id=scope.tenant_id
            ),
            platform=request.platform,
            channel_id=revision.channel.channel_id,
            agent_names=names,
            channel_skills=channel_rows,
            agent=pins_holder(
                agent, preparation.admission.agent.id, preparation.admission.agent.version
            )
            if agent_origin
            else agent,
        )
        from daimon.core.connector_relay import harness_connectors
        from daimon.core.features.snapshot import deployment_on
        from daimon.core.mcp_identity import identity_relay_urls

        relay_on = deployment_on(settings, "mcp_connector_relay", request.platform)
        connectors = harness_connectors(agent.spec) if relay_on else {}
        relayed = frozenset(connectors)
        signed_servers = frozenset(
            name
            for name, connector in connectors.items()
            if identity_relay_urls((connector.url,), public_url=str(public_url))
        )
        prepared_tools = await asyncio.to_thread(
            build_turn_tools,
            daimon_mcp_url=str(public_url),
            tenant_id=request.tenant_id,
            platform=request.platform,
            channel_id=revision.channel.channel_id,
            agent_names=names,
            skill_bundles=bundles,
            mcp_credential_bindings=settings.selfhosted.mcp_credential_bindings,
            single_tenant=settings.selfhosted.single_tenant,
            mcp_allowed_http_hosts=settings.selfhosted.mcp_allowed_http_hosts,
            # An isolated agent keeps the server for its memory; an isolated chat has none.
            daimon_tools=toolset.daimon_tools
            or not isolated
            and (limits is None or DAIMON_SERVER_NAME in limits.servers),
            relayed=relayed,
            # The driver compiles permissions from the original pinned spec;
            # this builder only resolves credential-free connection fields. A Claude
            # agent's Daimon connection is the turn's own, which the builder adds.
            mcp_servers=tuple(
                connection.model_copy(update={"tool_policy": {}})
                for connection in agent.spec.mcp_servers or ()
                if connection.name != DAIMON_MCP_SERVER
            ),
            agent_skills=own_refs,
            platform_skills=platform_refs,
            channel_skills=channel_rows,
        )
        prepared_spec = agent.spec
        return SessionSpec(
            agent=agent_ref,
            agent_revision=agent.revision,
            environment=environment_ref,
            config_revision=revision.local,
        )

    def session_ref(session_id: str) -> ResourceRef:
        return ResourceRef(
            id=session_id,
            kind="session",
            provider="selfhosted",
            account_scope_id=scope.tenant_id,
            tenant_id=scope.tenant_id,
            account_id=turn_scope.account_id,
        )

    async def mint_reply_credential() -> MintedMcpAuthorization:
        """This reply's MCP credential: its limits, valid to its deadline at most."""
        from daimon.core.lead_intake_execution import current_routine_fire
        from daimon.core.turn.runtime_manifest import caller_scope
        from daimon.core.turn.selfhosted_tools import mint_turn_mcp_authorization
        from daimon.core.turn.template_mcp import (
            current_workflow_step,
            host_builtins_allowed,
            origin_read_only,
        )

        signing_secret = request.deps.mcp.jwt_secret
        if signing_secret is None:
            raise AdmissionDenied(reason="backend_unsupported")
        return await mint_turn_mcp_authorization(
            request.deps.sessionmaker,
            scope=caller_scope(request),
            agent=agent_ref,
            agents=agents,
            secret=signing_secret.get_secret_value().encode(),
            now=request.now(),
            deadline_s=left_s(),
            slack_turn_context_id=request.admission.slack_turn_context_id,
            hold=request.admission.hold,
            seal_ids=request.admission.origin_seal_ids,
            memory_read_only=origin_read_only(request.admission),
            requester_account_id=request.admission.account_id if shared is not None else None,
            answering_agent_id=request.admission.agent.id if agent_origin else None,
            host_builtins=host_builtins_allowed(),
            workflow_execution=current_workflow_step(),
            routine_fire=current_routine_fire(),
            isolated=not request.admission.toolset.daimon_tools,
        )

    async def abilities(session: ResourceRef, turn_id: str) -> ModelAbilities:
        """The turn's model abilities from its admission snapshot, the one a retry reads again.

        The snapshot is committed here when the paid send has not yet, with this turn's tariff."""
        from daimon.core.turn.persistence import current_persistence

        active = current_persistence.get()
        if active is None:
            raise AdmissionDenied(reason="backend_unsupported")
        # Built as the paid send builds it, so both name the same session.
        ref = session_ref(session.id)
        active.check_session(turn_scope, ref)
        admitted = await admit_selfhosted_usage(
            sessionmaker=request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            binding_id=active.binding.id,
            session_ref=ref,
            admission_key=turn_admission_key(turn_id),
            tariff=tariff,
            charged_to=charged_to,
        )
        return admitted.tariff.abilities()

    class ConfiguredTransport:
        async def request(
            self,
            method: str,
            path: str,
            *,
            session_id: str,
            after_seq: int,
            body: Mapping[str, JsonValue] | None = None,
            mcp_authorization: str | None = None,
            deadline: datetime | None = None,
        ) -> JsonValue:
            nonlocal minted, client, transport_impl, active_turn
            if config is None:
                raise AdmissionDenied(reason="backend_unsupported")
            environment = await environments.retrieve(scope, environment_ref)
            if environment.lifecycle != "active" or environment.revision != environment_pin:
                raise ScopeViolation(
                    environment_ref.id, "self-hosted environment changed before transport"
                )
            if not harness_matches(config, setup):
                raise AdmissionDenied(reason="backend_unsupported")
            route = urlsplit(path).path
            # The paid send commits the turn's tariff under its durable wire turn id.
            if method == "POST" and route == "/v0/turns":
                if body is not None:
                    body = dict(body)
                    original_policy = body.get("tool_policy", {})
                    if not isinstance(original_policy, dict):
                        raise AdmissionDenied(reason="backend_unsupported")
                    agent_policy.update(original_policy)
                    from daimon.core.turn.mutation_gate import unattended_execution
                    from daimon.core.turn.template_mcp import host_builtins_allowed

                    if not selfhosted_searches(
                        asked=bool(body.get("web_search")),
                        unattended=unattended_execution.get(),
                        builtins=host_builtins_allowed(),
                    ):
                        body.pop("web_search", None)
                    if unattended_execution.get() and body.pop("workers", None) is not None:
                        # As helpers, copies serve only a reply a person asked for.
                        original_policy.pop("delegate", None)
                    effective_host_policy = dict(host_policy)
                    if unattended_execution.get():
                        # Automatic execution must not bypass the unattended decider:
                        # every server tool waits for it (built-ins: `_builtins_allowed`).
                        # Preserve any stronger deny.
                        servers = body.get("mcp_servers")
                        names = list(original_policy)
                        for server in servers if isinstance(servers, list) else ():
                            if isinstance(server, dict) and isinstance(server.get("name"), str):
                                names.append(f"{server['name']}/*")
                        for name in names:
                            if name not in BUILTIN_TOOLS:
                                effective_host_policy.setdefault(name, "ask")
                    body["tool_policy"] = merge_tool_policy(
                        original_policy,
                        effective_host_policy,
                        # Unattended, Daimon's decider answers first and the relay after it.
                        carded=() if unattended_execution.get() else signed_servers,
                    )
                from daimon.core.turn.persistence import current_persistence

                active = current_persistence.get()
                if active is None or body is None or not isinstance(body.get("turn_id"), str):
                    raise AdmissionDenied(reason="backend_unsupported")
                ref = session_ref(session_id)
                active.check_session(turn_scope, ref)
                await admit_selfhosted_usage(
                    sessionmaker=request.deps.sessionmaker,
                    tenant_id=request.tenant_id,
                    binding_id=active.binding.id,
                    session_ref=ref,
                    admission_key=turn_admission_key(str(body["turn_id"])),
                    tariff=tariff,
                    charged_to=charged_to,
                )
                active_turn = session_id, str(body["turn_id"])
                session_bindings[session_id] = active.binding.id
                if minted is None and not serverless:
                    minted = await mint_reply_credential()
            elif (
                carries_mcp_authorization(method, route)
                and minted is None
                and not serverless
                and left_s() > 0
            ):
                # A decision sent by a host request that did not start the turn (one run
                # again after a restart) continues it with this reply's own credential.
                from daimon.core.turn.persistence import current_persistence

                active = current_persistence.get()
                if active is None:
                    raise AdmissionDenied(reason="backend_unsupported")
                active.check_session(turn_scope, session_ref(session_id))
                minted = await mint_reply_credential()

            # Cleanup and reconciliation need a small independent budget after the host deadline.
            limit = (
                request.deadline
                if (method == "POST" and urlsplit(path).path == "/v0/turns")
                or request.deadline > datetime.now(UTC)
                else datetime.now(UTC) + timedelta(seconds=8)
            )
            after_seq = max(
                after_seq, await receipt_cursor(session_id), transport_high_water.get(session_id, 0)
            )
            transport_high_water[session_id] = after_seq
            parsed = urlsplit(path)
            if method == "GET" and parsed.path.endswith("/events"):
                query = dict(parse_qsl(parsed.query, keep_blank_values=True))
                floor = await history_floor(session_id)
                original_cursor = int(query["after_seq"])
                replay_cursor = max(int(query.get("replay_after_seq", original_cursor)), floor)
                fence = max(original_cursor, after_seq, floor)
                query["after_seq"] = str(fence)
                if "replay_after_seq" in query or replay_cursor < fence:
                    query["replay_after_seq"] = str(replay_cursor)
                path = parsed.path + "?" + urlencode(query)
            own, transport = None, transport_impl
            if transport is None:
                token = os.environ.get(setup.auth_ref, "")
                if not token.strip():
                    raise AdmissionDenied(reason="backend_unsupported")
                own = httpx.AsyncClient(timeout=30)
                transport = DirectTransport(
                    own,
                    base_url=config.harness_url,
                    token=token,
                    plain_http=config.allow_insecure_http,
                )
                if not finalized:
                    client, transport_impl, own = own, transport, None
            sends = method == "POST" and route == "/v0/turns"
            if sends:
                mark("prepare")
            try:
                result = await transport.request(
                    method,
                    path,
                    session_id=session_id,
                    after_seq=after_seq,
                    body=body,
                    deadline=min(limit, deadline) if deadline is not None else limit,
                    mcp_authorization=minted.header.get_secret_value()
                    if carries_mcp_authorization(method, route) and minted is not None
                    else None,
                )
            finally:
                if own is not None:
                    await own.aclose()
            if sends:
                mark("send")
            if method == "GET" and "/events?" in path:
                await reconcile_receipts(session_id, result)
            return result

    async def replay_binding(session_id: str) -> str | None:
        from daimon.core.turn.persistence import current_persistence

        active = current_persistence.get()
        binding_id = session_bindings.get(session_id)
        if binding_id is None and active is not None:
            binding_id = active.binding.id
        if binding_id is None:
            # Preparation may reconcile before entering the turn persistence shell.
            from daimon.core.stores.mux_state import PostgresStateStore
            from mux.contracts.ids import ThreadRef
            from mux.state.lease import Slot

            store = request.deps.state_store or PostgresStateStore(request.deps.sessionmaker)
            binding = await store.get_binding(
                Slot(
                    thread=ThreadRef(channel=revision.channel, thread_id=request.thread_id),
                    account_id=None if shared is not None else scope.account_id,
                )
            )
            if binding is None or binding.native_refs.get("session") != session_id:
                return None
            binding_id = binding.id
        session_bindings[session_id] = binding_id
        return binding_id

    async def receipt_cursor(session_id: str) -> int:
        from daimon.core.stores.selfhosted_usage import replay_cursor

        if session_id not in receipt_cursors:
            binding_id = await replay_binding(session_id)
            if binding_id is None:
                return 0
            async with request.deps.sessionmaker() as db:
                receipt_cursors[session_id] = await replay_cursor(
                    db, tenant_id=request.tenant_id, binding_id=binding_id
                )
        return receipt_cursors[session_id]

    async def history_floor(session_id: str) -> int:
        from daimon.core.turn.persistence import current_persistence

        active = current_persistence.get()
        operation = active.operation_key if active is not None else None
        key = (session_id, operation)
        if key not in history_floors:
            # Receipts can commit before the answer projection. Only the
            # saved projection or invocation baseline proves a replay floor.
            from daimon.core.stores.mux_state import PostgresStateStore

            store = request.deps.state_store or PostgresStateStore(request.deps.sessionmaker)
            projection = await store.projection(session_id)
            # A turn an earlier reply lost is still open: its events tell this one to end it.
            lost = projection is not None and projection.active_root_turn is not None
            floor = 0 if lost else await persisted_cursor(store, session_id)
            if active is not None:
                baseline = await active.store.get_operation(
                    active.scope, active.operation_key + ":baseline:0"
                )
                if baseline is not None:
                    saved = baseline.result.get("after")
                    if isinstance(saved, int):
                        floor = saved
            history_floors[key] = floor
        return history_floors[key]

    async def reconcile_receipts(session_id: str, raw: JsonValue) -> None:
        from daimon.core.selfhosted_usage import replay_usage
        from mux.drivers.selfhosted import wire

        binding_id = await replay_binding(session_id)
        if binding_id is None:
            return
        after = await receipt_cursor(session_id)
        events = wire.EventsResponse.model_validate(raw).events
        receipt_cursors[session_id] = await replay_usage(
            request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            binding_id=binding_id,
            native=session_ref(session_id),
            events=events,
            after=after,
            record=lambda value: record(value, binding_id),
            turn_id=None if active_turn is None else active_turn[1],
        )
        fresh = [event for event in events if event.seq > after]
        ended_turns.update(event.turn_id for event in fresh if event.type == "turn_ended")
        types = {event.type for event in fresh}
        if "model_request_started" in types and "model_start" not in stage_ms:
            mark("model_start")
        if types & {"agent_message_delta", "agent_message"} and "first_text" not in stage_ms:
            mark("first_text")
        if "turn_ended" in types:
            mark("end")

    def transport(configured: ConfigRevision, authorized: Scope) -> ConfiguredTransport:
        check(configured, authorized)
        return ConfiguredTransport()

    def authorize(authorized: Scope, kind: str, id_: str | None) -> bool:
        return authorized in (scope, turn_scope) and (
            kind == "session"
            or (kind, id_) in {("agent", setup.agent_id), ("environment", setup.environment_id)}
        )

    async def tools(authorized: Scope, spec: AgentSpec) -> TurnTools:
        if authorized not in (scope, turn_scope) or prepared_tools is None or spec != prepared_spec:
            raise ScopeViolation(agent_ref.id, "self-hosted tools differ from admitted agent")
        return prepared_tools

    from mux.contracts.usage import UsageObservation

    async def record(observation: UsageObservation, binding_id: str) -> bool:
        return await record_selfhosted_usage(
            sessionmaker=request.deps.sessionmaker,
            binding_id=binding_id,
            observation=observation,
            tenant_id=request.tenant_id,
            platform_user_id=request.external_user_id,
            admission_key=turn_admission_key(observation.turn_id)
            if observation.turn_id is not None
            else None,
            markup=request.deps.markup,
            channel_id=revision.channel.channel_id,
            infrastructure_usd=setup.infrastructure_usd,
            agent_id=request.admission.agent.id,
        )

    async def mark_unread(session_id: str) -> None:
        """Requests the harness ran after the reply's last read: the scheduler reads them."""
        from daimon.core.stores.selfhosted_usage import note_unread_tail

        binding_id = await replay_binding(session_id)
        if binding_id is None:
            return
        async with request.deps.sessionmaker() as db, db.begin():
            await note_unread_tail(
                db,
                tenant_id=request.tenant_id,
                binding_id=binding_id,
                native=session_ref(session_id),
                platform_user_id=request.external_user_id,
                channel_id=revision.channel.channel_id,
                at=datetime.now(UTC),
            )

    async def finalize() -> None:
        nonlocal minted, client, transport_impl, finalized
        unread = False
        try:
            if active_turn is not None:
                session_id, turn_id = active_turn
                from mux.drivers.selfhosted.events import segment

                cleanup = ConfiguredTransport()
                async with asyncio.timeout(8):
                    if turn_id not in ended_turns:
                        try:
                            await cleanup.request(
                                "POST",
                                f"/v0/turns/{segment(turn_id)}/cancel",
                                session_id=session_id,
                                after_seq=max(
                                    await receipt_cursor(session_id),
                                    transport_high_water.get(session_id, 0),
                                ),
                            )
                        except Exception:
                            # The turn may run on past this read.
                            unread = True
                            logging.getLogger(__name__).warning(
                                "self-hosted cancellation unconfirmed"
                            )
                    await cleanup.request(
                        "GET",
                        f"/v0/sessions/{segment(session_id)}/events"
                        f"?after_seq={await receipt_cursor(session_id)}",
                        session_id=session_id,
                        after_seq=max(
                            await receipt_cursor(session_id),
                            transport_high_water.get(session_id, 0),
                        ),
                    )
        except Exception:
            unread = True
            logging.getLogger(__name__).warning("self-hosted cleanup pending reconciliation")
        if unread and active_turn is not None:
            try:
                await mark_unread(active_turn[0])
            except Exception:
                logging.getLogger(__name__).exception("self-hosted unread tail unmarked")
        try:
            if minted is not None:
                from daimon.core.turn.template_mcp import end_turn_credential

                await end_turn_credential(request, minted.jti)
                minted = None
        except Exception:
            logging.getLogger(__name__).warning("self-hosted MCP token revocation failed")
        if active_turn is not None and not finalized:
            mark("close")
            log.info(
                "turn.selfhosted_timing",
                session_id=active_turn[0],
                turn_id=active_turn[1],
                total_ms=elapsed_ms(started),
                stage_ms=stage_ms,
            )
        finalized = True
        if client is not None:
            try:
                await client.aclose()
            except Exception:
                logging.getLogger(__name__).warning("self-hosted transport cleanup failed")
        client = transport_impl = None

    def skipped_notice() -> str:
        if prepared_tools is None or not prepared_tools.skipped:
            return ""
        details = ", ".join(
            f"{item.name} ({item.reason.replace('_', ' ')})" for item in prepared_tools.skipped
        )
        return "Daimon: some skills are unavailable in this thread: " + details + "."

    async def counterpart(preparation: ProviderPreparationRequest) -> AgentRevision:
        from daimon.core.stores.neutral_catalog import AgentRevision

        check_admitted = preparation.admission.backend_revision
        if not agent_origin or check_admitted is None:
            raise AdmissionDenied(reason="backend_unsupported")
        check(check_admitted, preparation.scope)
        agent = await agents.retrieve(scope, agent_ref)
        return AgentRevision(
            catalog_id="selfhosted:" + setup.agent_id,
            local_revision=agent.revision.local,
            agent=agent,
            principal_id=scope.principal_id,
        )

    return SelfHostedHostRuntime(
        transport_factory=transport,
        read_agent_counterpart=counterpart if agent_origin else None,
        journal=None,
        usage_store=None,
        account_scope_id=scope.tenant_id,
        record_usage=record,
        finalize=finalize,
        skipped_notice=skipped_notice,
        history_cursor=lambda ref: history_floor(ref.id),
        explicit_ask=lambda name: (
            agent_policy.get(name, agent_policy.get(name.split("/")[0] + "/*", "auto")) == "ask"
        ),
        tools_resolver=tools,
        price=tariff.price(),
        abilities=abilities,
        web_search=searches,
        workers=Workers(max_parallel=MAX_RUNNING)
        if runs_workers(request.admission) and not isolated and limits is None
        else None,
        infrastructure_usd=setup.infrastructure_usd,
        spend_guard=SpendGuard(
            limit_cents=setup.reply_limit_cents,
            price=tariff.price(),
            notify=spend_cap_notifier(request),
            provider="selfhosted",
            infrastructure_usd=setup.infrastructure_usd,
            hear=spend_hearer(request),
        ),
        session_plan=plan,
        agents=agents,
        environments=environments,
        authorization=authorize,
        model=model,
        hosts=turn.hosts,
        max_tool_calls=setup.max_tool_calls,
        deadline_s=left_s(),
    )


async def reading_runtime(
    request: ProviderPreparationRequest, revision: ConfigRevision
) -> SelfHostedHostRuntime:
    """A runtime that only reads an old session here, whatever the turn itself runs on.

    It needs the team's setup, not the old model's offer: no cap or spend check, plan or
    caller credential, and its transport refuses anything but a read.
    """
    from daimon.core.pricing import ProviderPrice
    from daimon.core.selfhosted_models import CatalogRefreshFailed, harness_on, harness_transport
    from daimon.core.stores.selfhosted_catalog import get_setup
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments

    sessions = request.deps.sessionmaker
    async with sessions() as session:
        setup = await get_setup(session, tenant_id=request.tenant_id)
    if setup is None or revision.model is None or not harness_on(request.deps.settings):
        raise AdmissionDenied(
            reason="backend_unsupported", cause="provider_not_configured", provider="selfhosted"
        )
    # The old session's files are a courtesy: a harness that is down never holds the reply.
    until = datetime.now(UTC) + timedelta(seconds=READING_S)

    class ReadingTransport:
        async def request(
            self,
            method: str,
            path: str,
            *,
            session_id: str,
            after_seq: int,
            body: Mapping[str, JsonValue] | None = None,
            mcp_authorization: str | None = None,
            deadline: datetime | None = None,
        ) -> JsonValue:
            if method != "GET":
                raise ProviderError("permission", retryable=False, native_code="read_only")
            async with httpx.AsyncClient(timeout=READING_S) as client:
                try:
                    harness = await harness_transport(sessions, setup, client, os.environ)
                except CatalogRefreshFailed as error:
                    raise ProviderError(
                        "auth", retryable=False, native_code=error.reason
                    ) from error
                return await harness.request(
                    method, path, session_id=session_id, after_seq=after_seq, deadline=until
                )

    async def no_plan(_: ProviderPreparationRequest) -> SessionSpec:
        raise AdmissionDenied(reason="backend_unsupported")

    return SelfHostedHostRuntime(
        transport_factory=lambda _revision, _scope: ReadingTransport(),
        journal=None,
        usage_store=None,
        account_scope_id=request.scope.tenant_id,
        session_plan=no_plan,
        agents=SelfHostedAgents(sessions),
        environments=SelfHostedEnvironments(sessions),
        # The driver looks up the one binding it reads, in its own scope.
        authorization=lambda authorized, kind, _: (
            kind == "session" and authorized.tenant_id == request.scope.tenant_id
        ),
        model=revision.model,
        # Nothing runs, so nothing is billed.
        price=ProviderPrice(
            provider="selfhosted",
            model=revision.model,
            checked_on=request.now().date(),
            input=Decimal(0),
            output=Decimal(0),
            cache_read=Decimal(0),
        ),
        infrastructure_usd=Decimal(0),
        hosts=None,
    )


BACKEND = replace(
    HOST,
    runtime=build_selfhosted_runtime,
    prepare_runtime=prepare_selfhosted_turn,
    reading_runtime=reading_runtime,
    shares_agent_threads=True,
)
