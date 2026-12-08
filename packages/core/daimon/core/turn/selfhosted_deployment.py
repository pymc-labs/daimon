"""Explicit self-hosted manifests; only the admitted tenant can resolve credentials."""

from __future__ import annotations

import asyncio
import logging
import os
import time
import uuid
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Literal
from urllib.parse import parse_qsl, urlencode, urlsplit

import httpx
from daimon.core.described.asks import HARNESS, OwnerAsks, owner_asks
from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE
from daimon.core.features.model_input import owner_tools_at
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.hosted_codec import SELFHOSTED
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.core.turn.selfhosted_host import HOST, SelfHostedHostRuntime
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ResourceRef, Scope, SkillRef
from mux.contracts.resources import Agent, AgentSpec, SessionSpec
from mux.drivers.selfhosted import DirectTransport, FoundryInvocationsTransport
from mux.errors import ProviderError, ScopeViolation
from mux.profiles.anthropic import MANAGED_AGENTS
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
)

if TYPE_CHECKING:
    from daimon.core.config import SelfHostedSettings
    from daimon.core.pricing import ProviderPrice
    from daimon.core.stores.neutral_catalog import AgentRevision
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.admission import Admission
    from mux.drivers.selfhosted import HarnessConfig

PROFILE = SELFHOSTED.profile


class EntraTokenProvider:
    """One credential and expiring token for an admitted deployment transport."""

    def __init__(self, audience: str) -> None:
        from azure.core.credentials import AccessToken
        from azure.identity.aio import DefaultAzureCredential

        self._credential = DefaultAzureCredential()
        audience = audience.rstrip("/")
        self._scope = audience if audience.endswith("/.default") else audience + "/.default"
        self._token: AccessToken | None = None
        self._lock = asyncio.Lock()

    async def __call__(self) -> str:
        async with self._lock:
            try:
                if self._token is None or self._token.expires_on <= time.time() + 60:
                    self._token = await self._credential.get_token(self._scope)
                return self._token.token
            except Exception:
                raise ProviderError(
                    "transient_network", retryable=True, native_code="entra_token"
                ) from None

    async def close(self) -> None:
        await self._credential.close()


def validate_harness_auth(config: HarnessConfig, settings: SelfHostedSettings, tenant: str) -> None:
    """Validate origin, audience and tenant before resolving any credential."""
    bindings = {
        (binding.auth_mode, binding.name): binding for binding in settings.harness_auth_bindings
    }
    binding = bindings.get((config.auth_mode, config.auth_ref))
    parsed = urlsplit(config.project_endpoint or config.harness_url)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    if (
        (
            config.auth_mode == "bearer_env"
            and not config.auth_ref.startswith("DAIMON_SELFHOSTED__HARNESS_TOKEN_")
        )
        or binding is None
        or origin != binding.origin
        or not (
            tenant in tuple(map(str, binding.tenants))
            or (settings.single_tenant and binding.tenants == ("*",))
        )
    ):
        raise AdmissionDenied(reason="backend_unsupported")


def host_tool_policy(
    safety: ToolSafetyPolicy,
    servers: tuple[str, ...],
    *,
    asks_before_publishing: bool,
    rule_tools: frozenset[str],
    owner: OwnerAsks,
) -> dict[str, Literal["auto", "ask", "deny"]]:
    """Project host gates so every guarded invocation reaches host approval.

    `owner` is the one decision for the harness's path (`owner_asks(..., HARNESS)`): the
    server never asks the harness's credential, so the tools the owner's rule decides
    pause here, tool safety on or off, and Daimon's in-turn card asks."""
    from daimon.core.tool_safety import CONFIRMED_DAIMON_TOOLS, PUBLISH_TOOLS

    policy: dict[str, Literal["auto", "ask", "deny"]] = {}
    if safety.enabled:
        policy.update({server + "/*": "ask" for server in servers if server != "daimon-mcp"})
        for key in safety.denied:
            policy[key if "/" in key else key + "/*"] = "deny"
    asked = set(CONFIRMED_DAIMON_TOOLS) | set(rule_tools) | owner.paused
    if asks_before_publishing:
        asked.update(PUBLISH_TOOLS)
    # A proxy is gated only when host policy needs to inspect the underlying tool.
    # With default settings, neutral proxy calls retain automatic execution. The server
    # refuses a tool the owner's rule decides through the proxy, so that adds no gate.
    if safety.enabled or rule_tools or asks_before_publishing:
        asked.add("call_tool")
    for name in asked:
        policy.setdefault("daimon-mcp/" + name, "ask")
    return policy


def turn_host_policy(
    safety: ToolSafetyPolicy,
    servers: tuple[str, ...],
    admission: Admission,
    *,
    table: Mapping[str, Described] = TABLE,
) -> dict[str, Literal["auto", "ask", "deny"]]:
    """The host policy one harness turn sends (`host_tool_policy`), from its admission:
    the owner's rule as the one decision answers on the harness's path (`HARNESS`), then
    the place's tool features, which only take tools away. `table` is where Daimon's own
    tools are described; only a test passes its own."""
    policy = host_tool_policy(
        safety,
        servers,
        asks_before_publishing=admission.asks_before_publishing,
        rule_tools=admission.daimon_rule_tools,
        owner=owner_asks(owner_tools_at(admission.features, table=table), HARNESS),
    )
    toolset = admission.toolset
    policy.update({name: "deny" for name, enabled in toolset.builtins.items() if not enabled})
    if not toolset.daimon_tools:
        policy["daimon-mcp/*"] = "deny"
    policy.update({f"daimon-mcp/{name}": "deny" for name in toolset.hidden_daimon_tools})
    return policy


def merge_tool_policy(
    original: JsonValue,
    host: Mapping[str, Literal["auto", "ask", "deny"]],
) -> dict[str, JsonValue]:
    """Combine effective permissions, including wildcard defaults, without widening."""
    if not isinstance(original, dict):
        raise ValueError("invalid driver tool policy")
    rank = {"auto": 0, "ask": 1, "deny": 2}

    def permission(policy: Mapping[str, JsonValue], key: str) -> str:
        value = policy.get(key, policy.get(key.split("/")[0] + "/*", "auto"))
        if not isinstance(value, str) or value not in rank:
            raise ValueError("invalid driver permission")
        return value

    return {
        key: max((permission(original, key), permission(host, key)), key=rank.__getitem__)
        for key in original.keys() | host.keys()
    }


class SelfHostedDeployment(BaseModel):
    """A credential-free operator grant for one exact channel configuration.

    With `source_agent_id` it grants that agent's own configuration instead: the
    agent's spec runs on the harness as `agent_id`, in `environment_id`, wherever
    the row's platform, channel and account match (`"*"`: any). Never a channel pin.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)
    profile: Literal["selfhosted.loop"] = "selfhosted.loop"
    tenant_id: str = Field(min_length=1)
    platform: str = Field(min_length=1)
    channel_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    config_digest: str = Field(min_length=1)
    agent_id: str = Field(pattern=r"^sh_agent_")
    environment_id: str = Field(pattern=r"^sh_env_")
    infrastructure_usd: Decimal = Field(ge=0, allow_inf_nan=False)
    max_tool_calls: int = Field(default=100, ge=0)
    deadline_s: float = Field(default=300, gt=0, allow_inf_nan=False)
    source_agent_id: uuid.UUID | None = None

    @property
    def project(self) -> str:
        return self.tenant_id

    def grants_agent_turn(
        self, agent_id: uuid.UUID, *, platform: str, channel_id: str, account_id: str
    ) -> bool:
        return (
            self.source_agent_id == agent_id
            and self.platform in ("*", platform)
            and self.channel_id in ("*", channel_id)
            and self.account_id in ("*", account_id)
        )


def authorized_deployments(tenant_id: str) -> tuple[SelfHostedDeployment, ...]:
    """The tenant's channel grants."""
    return tuple(row for row in _all_deployments(tenant_id) if row.source_agent_id is None)


def agent_deployments(tenant_id: str) -> tuple[SelfHostedDeployment, ...]:
    """The tenant's per-agent grants."""
    return tuple(row for row in _all_deployments(tenant_id) if row.source_agent_id is not None)


def _all_deployments(tenant_id: str) -> tuple[SelfHostedDeployment, ...]:
    from daimon.core.turn.runtime_manifest import tenant_deployments

    return tenant_deployments(SelfHostedDeployment, PROFILE, tenant_id)


def build_selfhosted_runtime(request: ProviderPreparationRequest) -> SelfHostedHostRuntime:
    from daimon.core.channel_backend import BackendUnsupported, check_backend
    from daimon.core.ma_identity import derive_agent_uuid

    revision, scope = request.admission.backend_revision, request.scope
    if revision is None or revision.profile != PROFILE or revision.model is None:
        raise AdmissionDenied(reason="backend_unsupported")
    try:
        check_backend(revision)
    except BackendUnsupported as error:
        raise AdmissionDenied(reason="backend_unsupported") from error
    # The agent's own choice runs only on a row granting that agent, never a channel's.
    agent_origin = request.admission.backend_revision_origin == "agent"
    served = request.target_spec if agent_origin else None
    if agent_origin and (served is None or request.admission.shared_owner is not None):
        raise AdmissionDenied(reason="backend_unsupported")
    source_agent_id = (
        derive_agent_uuid(tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id)
        if agent_origin
        else None
    )
    matches = tuple(
        deployment
        for deployment in (
            agent_deployments(scope.tenant_id)
            if agent_origin
            else authorized_deployments(scope.tenant_id)
        )
        if deployment.config_digest == revision.content_digest()
        and (
            deployment.grants_agent_turn(
                source_agent_id,
                platform=request.platform,
                channel_id=revision.channel.channel_id,
                account_id=scope.account_id,
            )
            if source_agent_id is not None
            else deployment.platform == request.platform
            and deployment.channel_id == revision.channel.channel_id
            and deployment.account_id == scope.account_id
        )
    )
    if len(matches) != 1:
        raise AdmissionDenied(reason="backend_unsupported")
    deployment = matches[0]
    if not agent_origin and (
        request.admission.agent.id != deployment.agent_id
        or request.admission.environment.id != deployment.environment_id
    ):
        raise ScopeViolation(
            request.thread_id, "self-hosted manifest differs from admitted resources"
        )
    from daimon.core.config import load_settings
    from daimon.core.selfhosted_usage import (
        admit_selfhosted_usage,
        record_selfhosted_usage,
        require_selfhosted_price,
    )
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents, SelfHostedEnvironments
    from mux.drivers.selfhosted import HarnessConfig

    model = revision.model
    settings = load_settings()
    billing = settings.billing.selfhosted
    price = require_selfhosted_price(billing, revision.model)
    from daimon.core.mux_backend import owner_turn_scope

    # A shared thread's session is the thread owner's; its grant and credential stay the caller's.
    shared = request.admission.shared_owner
    turn_scope = owner_turn_scope(scope, str(shared) if shared is not None else None)

    class ServedAgents(SelfHostedAgents):
        """Serves the consented agent spec as the harness record's: an agent-origin turn."""

        async def retrieve(self, scope: Scope, ref: ResourceRef) -> Agent:
            live = await super().retrieve(scope, ref)
            if ref != agent_ref or served is None:
                return live
            return live.model_copy(update={"spec": served})

    agents, environments = (
        (ServedAgents if agent_origin else SelfHostedAgents)(request.deps.sessionmaker),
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
        ref("agent", deployment.agent_id),
        ref("environment", deployment.environment_id),
    )
    from daimon.core.turn.selfhosted_tools import MintedMcpAuthorization, TurnTools

    config: HarnessConfig | None = None
    prepared_tools: TurnTools | None = None
    prepared_spec: AgentSpec | None = None
    minted: MintedMcpAuthorization | None = None
    client: httpx.AsyncClient | None = None
    from mux.contracts.ids import Revision

    credential: EntraTokenProvider | None = None
    transport_impl: DirectTransport | None = None
    environment_pin: Revision | None = None
    active_turn: tuple[str, str] | None = None
    session_bindings: dict[str, str] = {}
    receipt_cursors: dict[str, int] = {}
    transport_high_water: dict[str, int] = {}
    history_floors: dict[tuple[str, str | None], int] = {}
    ended_turns: set[str] = set()
    agent_policy: dict[str, JsonValue] = {}
    host_policy: dict[str, Literal["auto", "ask", "deny"]] = {}
    token_deadline_s = min(
        deployment.deadline_s, (request.deadline - request.now()).total_seconds()
    )
    if token_deadline_s <= 0:
        raise ValueError("self-hosted MCP token requires a positive remaining turn deadline")

    def check(configured: ConfigRevision, authorized: Scope) -> None:
        if configured != revision or authorized not in (scope, turn_scope):
            raise ScopeViolation(
                request.thread_id, "self-hosted runtime differs from admitted turn"
            )

    async def plan(preparation: ProviderPreparationRequest) -> SessionSpec:
        nonlocal config, prepared_tools, prepared_spec, environment_pin, host_policy
        if preparation.admission.backend_revision is None:
            raise AdmissionDenied(reason="backend_unsupported")
        check(preparation.admission.backend_revision, preparation.scope)
        if source_agent_id is not None:
            await _require_pinned_environment(preparation, source_agent_id, deployment)
        agent = await agents.retrieve(scope, agent_ref)
        environment = await environments.retrieve(scope, environment_ref)
        extension = environment.spec.native_config
        if (
            agent.lifecycle != "active"
            or environment.lifecycle != "active"
            or agent.spec.model.provider != "selfhosted"
            or agent.spec.model.id != revision.model
            or extension is None
            or extension.namespace != "selfhosted.environment"
            or extension.version != 1
        ):
            raise AdmissionDenied(reason="backend_unsupported")
        environment_pin = environment.revision
        config = HarnessConfig.model_validate(extension.value)
        validate_harness_auth(config, settings.selfhosted, scope.tenant_id)
        from mux.drivers.selfhosted import agent_tool_policy

        agent_policy.update(agent_tool_policy(agent.spec))
        # From this message's admission: a session made before a tool needed a yes pauses
        # on it from its next message, as nothing about the pause is kept on the session.
        host_policy = turn_host_policy(
            request.deps.tool_safety,
            tuple(connection.name for connection in agent.spec.mcp_servers or ()),
            preparation.admission,
        )
        from daimon.core.channel_skills import platform_skill_refs
        from daimon.core.stores.channel_skills import list_channel_skills
        from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
        from daimon.core.turn.selfhosted_tools import (
            build_turn_tools,
            load_turn_skill_bundles,
        )

        public_url, signing_secret = request.deps.mcp.public_url, request.deps.mcp.jwt_secret
        if public_url is None or signing_secret is None:
            raise AdmissionDenied(reason="backend_unsupported")
        platform_authored = platform_skill_refs(
            preparation.admission.agent, request.platform, request.deps.platform_skills
        )
        platform_refs = tuple(
            SkillRef(
                id=skill.skill_id,
                source=MANAGED_AGENTS.provider if skill.type != "custom" else None,
            )
            for skill in platform_authored
        )
        async with request.deps.sessionmaker() as session:
            channel_rows = await list_channel_skills(
                session,
                tenant_id=request.tenant_id,
                platform=request.platform,
                channel_id=revision.channel.channel_id,
            )
        names = tuple(
            dict.fromkeys(
                name for name in (agent.spec.name, preparation.admission.config.agent_name) if name
            )
        )
        refs = tuple(agent.spec.skills or ()) + platform_refs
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
            agent=agent,
        )
        from daimon.core.connector_relay import harness_connectors
        from daimon.core.features.snapshot import deployment_on

        relay_on = deployment_on(settings, "mcp_connector_relay", request.platform)
        relayed = frozenset(harness_connectors(agent.spec)) if relay_on else frozenset[str]()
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
            daimon_tools=preparation.admission.toolset.daimon_tools,
            relayed=relayed,
            # The driver compiles permissions from the original pinned spec;
            # this builder only resolves credential-free connection fields.
            mcp_servers=tuple(
                connection.model_copy(update={"tool_policy": {}})
                for connection in agent.spec.mcp_servers or ()
            ),
            agent_skills=agent.spec.skills or (),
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
            nonlocal minted, client, credential, transport_impl, active_turn
            if config is None:
                raise AdmissionDenied(reason="backend_unsupported")
            environment = await environments.retrieve(scope, environment_ref)
            if environment.lifecycle != "active" or environment.revision != environment_pin:
                raise ScopeViolation(
                    environment_ref.id, "self-hosted environment changed before transport"
                )
            validate_harness_auth(config, settings.selfhosted, scope.tenant_id)
            # Check before GET as well as POST. The paid send additionally
            # commits its immutable tariff under the same durable wire turn id.
            require_selfhosted_price(billing, model)
            if method == "POST" and urlsplit(path).path == "/v0/turns":
                if body is not None:
                    body = dict(body)
                    original_policy = body.get("tool_policy", {})
                    if not isinstance(original_policy, dict):
                        raise AdmissionDenied(reason="backend_unsupported")
                    agent_policy.update(original_policy)
                    from daimon.core.turn.mutation_gate import unattended_execution

                    effective_host_policy = dict(host_policy)
                    if unattended_execution.get():
                        # Automatic execution must not bypass the unattended
                        # decider: builtins are off, and writes need explicit
                        # unattended authority. Preserve any stronger deny.
                        for name in original_policy:
                            effective_host_policy.setdefault(name, "ask")
                    body["tool_policy"] = merge_tool_policy(original_policy, effective_host_policy)
                from daimon.core.turn.persistence import current_persistence
                from daimon.core.turn.selfhosted_tools import mint_turn_mcp_authorization
                from daimon.core.turn.template_mcp import origin_read_only
                from mux.contracts.ids import ResourceRef

                active = current_persistence.get()
                if active is None or body is None or not isinstance(body.get("turn_id"), str):
                    raise AdmissionDenied(reason="backend_unsupported")
                ref = ResourceRef(
                    id=session_id,
                    kind="session",
                    provider="selfhosted",
                    account_scope_id=scope.tenant_id,
                    tenant_id=scope.tenant_id,
                    account_id=turn_scope.account_id,
                )
                active.check_session(turn_scope, ref)
                await admit_selfhosted_usage(
                    sessionmaker=request.deps.sessionmaker,
                    tenant_id=request.tenant_id,
                    binding_id=active.binding.id,
                    session_ref=ref,
                    admission_key="selfhosted:turn:" + str(body["turn_id"]),
                    deployment=model,
                    billing=billing,
                )
                active_turn = session_id, str(body["turn_id"])
                session_bindings[session_id] = active.binding.id
                if minted is None:
                    signing_secret = request.deps.mcp.jwt_secret
                    if signing_secret is None:
                        raise AdmissionDenied(reason="backend_unsupported")
                    minted = await mint_turn_mcp_authorization(
                        request.deps.sessionmaker,
                        scope=scope,
                        agent=agent_ref,
                        agents=agents,
                        secret=signing_secret.get_secret_value().encode(),
                        now=request.now(),
                        deadline_s=token_deadline_s,
                        slack_turn_context_id=request.admission.slack_turn_context_id,
                        hold=request.admission.hold,
                        seal_ids=request.admission.origin_seal_ids,
                        memory_read_only=origin_read_only(request.admission),
                        bind_session=bool(prepared_tools and prepared_tools.relayed),
                        requester_account_id=request.admission.account_id
                        if shared is not None
                        else None,
                        answering_agent_id=request.admission.agent.id if agent_origin else None,
                    )

            async def token_provider() -> str:
                if config is None:
                    raise AdmissionDenied(reason="backend_unsupported")
                if config.auth_mode == "bearer_env":
                    token = os.environ.get(config.auth_ref)
                    if not token or not token.strip():
                        raise AdmissionDenied(reason="backend_unsupported")
                    return token
                nonlocal credential
                if credential is None:
                    credential = EntraTokenProvider(config.auth_ref)
                return await credential()

            if transport_impl is None:
                client = httpx.AsyncClient(timeout=30)
                if config.transport == "foundry_invocations":
                    if config.project_endpoint is None or config.agent_name is None:
                        raise AdmissionDenied(reason="backend_unsupported")
                    transport_impl = FoundryInvocationsTransport(
                        client,
                        project_endpoint=config.project_endpoint,
                        agent_name=config.agent_name,
                        token_provider=token_provider,
                    )
                else:
                    transport_impl = DirectTransport(
                        client,
                        base_url=config.harness_url,
                        token_provider=token_provider,
                        session_pool=config.session_pool,
                    )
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
            result = await transport_impl.request(
                method,
                path,
                session_id=session_id,
                after_seq=after_seq,
                body=body,
                deadline=min(limit, deadline) if deadline is not None else limit,
                mcp_authorization=minted.header.get_secret_value()
                if method == "POST" and urlsplit(path).path == "/v0/turns" and minted is not None
                else None,
            )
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
            cursor = projection.cursor if projection is not None else ""
            floor = int(cursor) if cursor.isdecimal() else 0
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
        from daimon.core.stores.selfhosted_usage import advance_replay_cursor
        from mux.drivers.selfhosted import wire
        from mux.drivers.selfhosted.normalize import usage

        binding_id = await replay_binding(session_id)
        if binding_id is None:
            return
        after = await receipt_cursor(session_id)
        native = ResourceRef(
            id=session_id,
            kind="session",
            provider="selfhosted",
            account_scope_id=scope.tenant_id,
            tenant_id=scope.tenant_id,
            account_id=turn_scope.account_id,
        )
        receipts: dict[str, UsageObservation] = {}
        events = wire.EventsResponse.model_validate(raw).events
        for event in events:
            if event.session_id != session_id:
                raise ScopeViolation(session_id, "foreign usage replay")
            if event.seq <= after:
                continue
            if event.type == "turn_ended":
                ended_turns.add(event.turn_id)
            if event.type in ("usage", "model_request_started") or (
                event.type == "error"
                and event.data.get("kind") in ("usage_missing", "usage_unavailable")
            ):
                value = usage(event, native)
                prior = receipts.get(value.id)
                if prior is None or prior.revision < value.revision:
                    receipts[value.id] = value
        # Include earlier turns: a deadline can end the host reader before the
        # harness durably reports usage. The original admission survives restart.
        for value in receipts.values():
            await record(value, binding_id)
        cursor = max((event.seq for event in events), default=after)
        if cursor > after:
            async with request.deps.sessionmaker() as db, db.begin():
                await advance_replay_cursor(
                    db, tenant_id=request.tenant_id, binding_id=binding_id, seq=cursor
                )
            receipt_cursors[session_id] = cursor

    def transport(configured: ConfigRevision, authorized: Scope) -> ConfiguredTransport:
        check(configured, authorized)
        return ConfiguredTransport()

    def authorize(authorized: Scope, kind: str, id_: str | None) -> bool:
        return authorized in (scope, turn_scope) and (
            kind == "session"
            or (kind, id_)
            in {
                ("agent", deployment.agent_id),
                ("environment", deployment.environment_id),
            }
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
            admission_key="selfhosted:turn:" + observation.turn_id
            if observation.turn_id is not None
            else None,
            markup=request.deps.markup,
            channel_id=revision.channel.channel_id,
            infrastructure_usd=deployment.infrastructure_usd,
            agent_id=request.admission.agent.id,
        )

    async def finalize() -> None:
        nonlocal minted, client, credential, transport_impl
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
            logging.getLogger(__name__).warning("self-hosted cleanup pending reconciliation")
        try:
            if minted is not None:
                from daimon.core.stores.mcp_tokens import revoke_mcp_token

                async with request.deps.sessionmaker() as session, session.begin():
                    await revoke_mcp_token(session, jti=minted.jti, now=request.now())
                minted = None
        except Exception:
            logging.getLogger(__name__).warning("self-hosted MCP token revocation failed")
        for resource in (client, credential):
            if resource is not None:
                try:
                    if isinstance(resource, httpx.AsyncClient):
                        await resource.aclose()
                    else:
                        await resource.close()
                except Exception:
                    logging.getLogger(__name__).warning("self-hosted transport cleanup failed")
        client = credential = transport_impl = None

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
            catalog_id="selfhosted:" + deployment.agent_id,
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
        price=price,
        infrastructure_usd=deployment.infrastructure_usd,
        session_plan=plan,
        agents=agents,
        environments=environments,
        authorization=authorize,
        model=model,
        max_tool_calls=deployment.max_tool_calls,
        deadline_s=min(deployment.deadline_s, (request.deadline - request.now()).total_seconds()),
    )


def _tariffs() -> Mapping[tuple[str, str], ProviderPrice]:
    from daimon.core.config import load_billing_settings
    from daimon.core.selfhosted_usage import selfhosted_prices

    return selfhosted_prices(load_billing_settings().selfhosted)


async def _require_pinned_environment(
    request: ProviderPreparationRequest, agent_id: uuid.UUID, deployment: SelfHostedDeployment
) -> None:
    """The agent's consented revision pins the granted row's environment."""
    from daimon.core.stores import mux_state

    revision = request.admission.backend_revision
    if revision is None:
        raise AdmissionDenied(reason="backend_unsupported")
    async with request.deps.sessionmaker() as session:
        setting = await mux_state.get_config_agent_revision(session, revision, agent_id=agent_id)
    pinned = setting if setting is not None else request.admission.backend_agent_revision
    if pinned is None or pinned.environment != deployment.environment_id:
        raise AdmissionDenied(reason="backend_unsupported")


BACKEND = replace(
    HOST,
    runtime=build_selfhosted_runtime,
    authorizations=authorized_deployments,
    tariffs=_tariffs,
    agent_grants=agent_deployments,
)
