"""Operator-owned OpenAI deployment plans, loaded only for explicit admission.

The manifest contains scoped provisioned identities and credential environment
names, never credentials. Transport construction follows the preparer's policy
recheck. No SDK client or provider configuration is loaded during app startup.
"""

from __future__ import annotations

import functools
import os
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

import structlog
from daimon.core.channel_backend import load_backend_agent
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.infrastructure_cost import known_infrastructure_usd
from daimon.core.mcp_auth import (
    OPENAI_PINNED_MCP_LABEL,
    OPENAI_TEMPLATE_MCP_LABEL,
    resolve_agent_mcp_credential,
)
from daimon.core.neutral_resources import NeutralResourceHost
from daimon.core.pricing import provider_prices
from daimon.core.provider_key_gate import ProviderKey
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.stores.domain import BackendAgent
from daimon.core.stores.neutral_catalog import AgentRevision
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.host_spend_cap import SpendGuard, spend_cap_notifier, spend_hearer
from daimon.core.turn.hosted_codec import OPENAI
from daimon.core.turn.openai_environment import EnvironmentPort
from daimon.core.turn.openai_host import HOST, OpenAIHostRuntime, driver
from daimon.core.turn.openai_late_usage import LATE_USAGE
from daimon.core.turn.openai_state import OpenAIRecoveryJournal, OpenAIUsageRevisions
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.core.turn.runtime_manifest import (
    ApiKeyEnvironment,
    ConfigurationGrant,
    SourceCapabilities,
    fixed_plan_origin_allowed,
    materialize_root_counterpart,
    read_counterpart,
    represented_source,
    root_counterpart_catalog_id,
    select_runtime_manifest,
    shared_copy_slot,
    source_pin_matches,
    tenant_deployments,
    validate_counterpart_pins,
    validate_counterpart_request,
)
from mux.contracts.completions import Completions
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ResourceRef, Revision, Scope, SkillRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec, SessionSpec
from mux.contracts.usage import UsageObservation
from mux.drivers.openai import OpenAIClients, SessionControls, Transport
from mux.errors import ScopeViolation
from mux.profiles import get_profile, selectable_models
from mux.profiles.openai import NATIVE_MODELS, PERSISTENT_WORKSPACE
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

PROFILE = OPENAI.profile
PROFILES = OPENAI.profiles


log = structlog.get_logger(__name__)
Nonblank = Annotated[str, Field(min_length=1, pattern=r"^\S+$")]


class OpenAIDeployment(BaseModel):
    """An operator authorization for one account's exact channel configuration."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    profile: Literal["openai.persistent_workspace"]
    tenant_id: Nonblank
    platform: Nonblank
    channel_id: Nonblank
    account_id: Nonblank
    config_digest: Nonblank | None = None
    configuration_grant: ConfigurationGrant | None = None
    project: Nonblank
    # False: send no OpenAI-Project header (the key's default project); `project` is
    # then only this deployment's namespace label. Set only by the code defaults.
    project_header: bool = Field(default=True, strict=True, exclude_if=lambda value: value)
    agent_id: Nonblank | None = None
    environment_id: Nonblank | None = None
    api_key_env: ApiKeyEnvironment
    spend_limit_usd_cents: Annotated[int, Field(gt=0, strict=True)] | None = None
    skill_ids: tuple[Nonblank, ...] = ()
    # A tenant-wide agent template: each admitted agent version's counterpart is
    # published on its first turn (`materialize_root_counterpart`).
    root_materialization: bool = Field(
        default=False, strict=True, exclude_if=lambda value: not value
    )
    source_agent_id: UUID | None = None
    source_agent_version: Annotated[int, Field(gt=0, strict=True)] | None = None
    counterpart_catalog_id: Nonblank | None = None
    counterpart_catalog_revision: Annotated[int, Field(gt=0, strict=True)] | None = None
    # A template's capability: "mcp" represents the source's Daimon MCP toolset
    # (its live catalogue) with a per-turn caller credential; skills attach per session.
    template_capabilities: Literal["mcp"] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    source_capabilities: SourceCapabilities | None = None
    mcp_credential_file: Path | None = Field(default=None, repr=False)

    @model_validator(mode="after")
    def _configuration_authorization(self) -> OpenAIDeployment:
        if self.config_digest is None and self.configuration_grant is None:
            raise ValueError("a deployment requires exact or bounded configuration authorization")
        if self.environment_id is None:
            raise ValueError("persistent-workspace deployments require an environment identity")
        validate_counterpart_pins(
            self,
        )
        if self.root_materialization:
            if self.source_capabilities is not None or self.skill_ids:
                # Skills on a template would attach to every agent version it publishes.
                raise ValueError("an agent template carries no operator capability inputs")
            if self.spend_limit_usd_cents is None:
                raise ValueError("an agent template serves every switched agent: cap its spend")
        if self.template_capabilities is not None and (
            not self.root_materialization
            or self.profile != PROFILE
            or self.mcp_credential_file is not None
        ):
            raise ValueError("template capabilities belong to a persistent-workspace template")
        if self.source_capabilities is not None:
            if (
                self.profile != PROFILE
                or self.source_agent_id is None
                or self.mcp_credential_file is None
                or not self.mcp_credential_file.is_absolute()
                or self.source_capabilities.model.provider != get_profile(self.profile).provider
                or self.source_capabilities.model.id
                not in selectable_models(get_profile(self.profile).provider)
                or tuple(item.target.id for item in self.source_capabilities.skills)
                != self.skill_ids
            ):
                raise ValueError("full source deployment requires exact skills and caller binding")
        elif self.mcp_credential_file is not None:
            raise ValueError("MCP credential requires captured source capabilities")
        if not self.root_materialization and self.agent_id is None:
            raise ValueError("a fixed deployment requires a native agent identity")
        return self

    async def read_counterpart(
        self,
        request: ProviderPreparationRequest,
        *,
        source: BackendAgent,
        resources: NeutralResourceHost,
    ) -> AgentRevision:
        """Read the operator-pinned catalog component; complete source proof remains separate."""
        expected = None
        if self.source_capabilities is not None:
            proof = represented_source(source, request.target_spec)
            if (
                proof is None
                or not source_pin_matches(source, self.source_capabilities.source_pin)
                or proof.target.model != self.source_capabilities.model
                or proof.target.skills
                != tuple(item.target for item in self.source_capabilities.skills)
                or proof.environment != self.source_capabilities.environment
                or {"tools", "skills", "mcp"}.intersection(proof.target.declared_drops)
            ):
                raise AdmissionDenied(reason="backend_unsupported")
            expected = proof.environment

        async def verify_native(checked: AgentRevision) -> None:
            await self.verify_environment(request, resources=resources, expected=expected)

        return await read_counterpart(
            self,
            request,
            source=source,
            resources=resources,
            verify_native=verify_native,
        )

    async def verify_environment(
        self,
        request: ProviderPreparationRequest,
        *,
        resources: NeutralResourceHost,
        expected: EnvironmentSpec | None,
    ) -> None:
        if self.environment_id is None:
            raise AdmissionDenied(reason="backend_unsupported")
        scope = request.scope
        environment = await resources.backend.environments.retrieve(
            scope,
            ResourceRef(
                id=self.environment_id,
                kind="environment",
                provider="openai",
                account_scope_id=self.project,
                tenant_id=scope.tenant_id,
                account_id=scope.account_id,
            ),
        )
        if expected is not None:
            # A represented source's labels and native visibility do not grant
            # access to this target. The pinned project, tenant and account do.
            # Preserve all execution policy; target templates have no source
            # description, reconciliation metadata or native visibility field.
            represented = self.source_capabilities is not None
            expected = expected.model_copy(
                update={
                    "description": None
                    if represented or expected.description == ""
                    else expected.description,
                    "metadata": None
                    if represented or expected.metadata == {}
                    else expected.metadata,
                    "scope": None if represented else expected.scope,
                }
            )
        if (
            environment.lifecycle != "active"
            or environment.spec.execution != "hosted"
            or (expected is not None and environment.spec != expected)
        ):
            raise AdmissionDenied(reason="backend_unsupported")


def template_mcp_matches(request: ProviderPreparationRequest, target: AgentSpec) -> bool:
    """The target's MCP is exactly the captured Daimon MCP representation, nothing more.

    Its other tools are exactly the represented execution tools (the hosted
    environment's bash), never a custom tool.
    """
    from daimon.core.turn.runtime_manifest import represented_source

    source = request.source
    represented = represented_source(source, target) if source is not None else None
    return (
        represented is not None
        and target.mcp_servers == represented.target.mcp_servers
        and not target.skills
        and tuple(target.tools or ()) == tuple(represented.target.tools or ())
        and all(tool.kind == "builtin" for tool in target.tools or ())
    )


def load_deployment(request: ProviderPreparationRequest) -> OpenAIDeployment:
    origin = request.admission.backend_revision_origin
    if fixed_plan_origin_allowed(origin):
        deployment = _manifest_deployment(request)
        if deployment.source_capabilities is not None:
            raise AdmissionDenied(reason="backend_unsupported")
        return deployment
    if origin != "agent" or not request.deps.agent_backends:
        raise AdmissionDenied(reason="backend_unsupported")
    deployment = _manifest_deployment(request)
    validate_counterpart_request(
        deployment,
        request,
    )
    return deployment


def _manifest_deployment(request: ProviderPreparationRequest) -> OpenAIDeployment:
    revision = request.admission.backend_revision
    if revision is None or revision.profile not in PROFILES:
        raise AdmissionDenied(reason="backend_unsupported")
    return select_runtime_manifest(request, OpenAIDeployment)


def authorized_deployments(
    tenant_id: str, *, profile: str = PROFILE
) -> tuple[OpenAIDeployment, ...]:
    """Explicit deployments for one tenant and the selected OpenAI profile.

    For callers outside a turn (the CLI, MCP tools) that route a tenant's or
    channel's resources natively only where the operator authorized it. The
    same manifest and limits as `load_deployment`. No manifest, no row for the
    tenant, or a file that cannot be read or validated means none: nothing is
    authorized, and callers keep their existing path.
    """
    return tenant_deployments(OpenAIDeployment, profile, tenant_id)


def build_openai_runtime(request: ProviderPreparationRequest) -> OpenAIHostRuntime:
    revision = request.admission.backend_revision
    if (
        revision is None
        or revision.model not in NATIVE_MODELS
        or revision.model not in selectable_models(revision.backend)
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    deployment = load_deployment(request)
    if deployment.mcp_credential_file is not None and shared_copy_slot(request) is not None:
        # The pinned file names the owner's credential, not the asker's: a shared copy's
        # MCP could only fail late, after the native writes began.
        raise AdmissionDenied(reason="backend_unsupported")
    spend_limit = deployment.spend_limit_usd_cents
    # Whether this project honours a native session cap: the profile says it doesn't
    # (OpenAI answers `spend_control` with HTTP 400), so nothing below may count on one.
    native_cap = get_profile(deployment.profile).support_for("session_spend_control") == "native"
    scope = request.scope
    # A template's counterpart for this agent version, once its catalog entry is known.
    root_agent: ResourceRef | None = None
    allocating = False
    counterpart_verified = False
    # A template's carried skills: uploading them, and the copies its session attaches.
    copying = False
    copied: set[str] = set()
    from daimon.core.turn.template_mcp import (
        TemplateMCPCredential,
        needs_turn_credential,
        origin_read_only,
        template_mcp_kept,
        unattended_turn,
    )

    mcp_template = deployment.template_capabilities == "mcp"
    from daimon.core.turn.runtime_manifest import caller_scope

    # A shared thread's copy runs as its owner (`scope`); each asker mints its own.
    template_mcp = TemplateMCPCredential(
        request,
        caller_scope(request),
        label=OPENAI_TEMPLATE_MCP_LABEL if mcp_template else OPENAI_PINNED_MCP_LABEL,
        session_scope=scope,
    )

    def check(config: ConfigRevision, authorized: Scope) -> None:
        if config != revision or authorized != scope:
            raise ScopeViolation(request.thread_id, "deployment differs from admitted turn")

    async def plan(preparation: ProviderPreparationRequest) -> SessionSpec:
        if preparation.admission.backend_revision != revision or preparation.scope != scope:
            raise ScopeViolation(request.thread_id, "native plan differs from admitted turn")
        if deployment.source_capabilities is not None and not counterpart_verified:
            raise AdmissionDenied(reason="backend_unsupported")

        def ref(id_: str, kind: str) -> ResourceRef:
            return ResourceRef(
                id=id_,
                kind=kind,
                provider="openai",
                account_scope_id=deployment.project,
                tenant_id=scope.tenant_id,
                account_id=scope.account_id,
            )

        agent = root_agent if deployment.root_materialization else None
        if not deployment.root_materialization:
            if deployment.agent_id is None:
                raise AdmissionDenied(reason="backend_unsupported")
            agent = ref(deployment.agent_id, "agent")
        if agent is None:
            raise AdmissionDenied(reason="backend_unsupported")
        if preparation.admission.backend_revision_origin == "agent":
            checked = preparation.counterpart
            if not preparation.deps.agent_backends or checked is None:
                raise AdmissionDenied(reason="backend_unsupported")
            validate_counterpart_request(
                deployment,
                preparation,
            )
            if deployment.root_materialization:
                if (
                    checked.catalog_id != root_counterpart_catalog_id(preparation)
                    or checked.agent.ref != root_agent
                    or checked.agent.spec != preparation.target_spec
                ):
                    raise AdmissionDenied(reason="backend_unsupported")
            elif (
                checked.catalog_id != deployment.counterpart_catalog_id
                or checked.local_revision != deployment.counterpart_catalog_revision
                or checked.agent.ref != agent
            ):
                raise AdmissionDenied(reason="backend_unsupported")
            agent = checked.agent.ref
        return SessionSpec(
            agent=agent,
            # A template's carried skills; on a channel's own deployment, its channel skills.
            skills=(
                await template_skills(preparation)
                if deployment.root_materialization
                or preparation.admission.backend_revision_origin != "agent"
                else ()
            ),
            agent_revision=Revision(local=0),
            environment=(
                ref(deployment.environment_id, "environment")
                if deployment.environment_id is not None
                else None
            ),
            config_revision=revision.local,
        )

    async def template_skills(preparation: ProviderPreparationRequest) -> tuple[SkillRef, ...]:
        """The provider's copies of the custom and channel skills the session carries."""
        nonlocal copying
        from daimon.core.turn.session_skills import turn_session_skills

        copying = True
        try:
            copies = await turn_session_skills(
                preparation,
                lambda: driver(runtime, revision, scope).skills,
                profile=get_profile(deployment.profile),
                scope=scope,
                account_scope_id=deployment.project,
            )
        finally:
            copying = False
        copied.update(copy.id for copy in copies)
        return copies

    def authorize(authorized: Scope, kind: str, id_: str | None) -> bool:
        if authorized != scope:
            return False
        if kind == "skill" and (id_ in copied or (copying and id_ is None)):
            return True
        if kind == "artifact":
            # Input files this host uploads (the agent's keys file, files carried from an
            # earlier agent) and mounts; published artifacts go through the driver's session.
            return id_ is None or id_.startswith("file:")
        if kind == "session":
            # The host driver obtains existing sessions from its persisted scoped
            # binding; creation publishes the acknowledged native identity there.
            return True
        if kind == "agent" and deployment.root_materialization:
            if allocating and id_ is None:
                return True
            if root_agent is not None and id_ == root_agent.id:
                return True
        return id_ is not None and (kind, id_) in {
            ("agent", deployment.agent_id),
            ("environment", deployment.environment_id),
            *(("skill", skill) for skill in deployment.skill_ids),
        }

    provider_key = functools.partial(
        ProviderKey.from_env, PERSISTENT_WORKSPACE.provider, deployment.api_key_env
    )

    def transport(config: ConfigRevision, authorized: Scope) -> Transport:
        check(config, authorized)
        secret = os.environ.get(deployment.api_key_env)
        if secret is None or not secret.strip():
            raise AdmissionDenied(reason="backend_unsupported")
        # Import/construction is selected-only. The private driver owns SDK
        # request/stream lifetimes and disables retry of uncertain mutations.
        from mux.drivers.openai import configured_transport

        inner = configured_transport(
            api_key=secret,
            project=deployment.project if deployment.project_header else None,
            clients=request.deps.provider_clients.openai,
        )
        gate, key = request.deps.provider_gate, provider_key()
        if gate is None or key is None or config.model is None:
            return inner
        from daimon.core.turn.provider_gate import CooldownTransport

        return CooldownTransport(inner, gate, key, config.model)

    async def read(preparation: ProviderPreparationRequest) -> AgentRevision:
        nonlocal counterpart_verified
        counterpart_verified = False
        template_mcp.catalogue = None
        validate_counterpart_request(
            deployment,
            preparation,
        )
        source = preparation.source
        if source is None:
            source = await load_backend_agent(
                preparation.deps.anthropic,
                preparation.deps.sessionmaker,
                tenant_id=preparation.tenant_id,
                agent_name=(preparation.admission.agent.metadata or {}).get(
                    MA_METADATA_KEY_NAME, preparation.admission.config.agent_name
                )
                or "",
                actual_agent=preparation.admission.agent,
            )
        resources = NeutralResourceHost(
            driver(runtime, revision, scope),
            preparation.deps.sessionmaker,
            scope=scope,
            account_scope_id=deployment.project,
            operation_key="counterpart-read",
            shared_slot=shared_copy_slot(preparation),
        )
        checked = await deployment.read_counterpart(preparation, source=source, resources=resources)
        # A template that keeps the agent's MCP serves one whose switch dropped it
        # (or could not represent it) with none: never more than the consent allows.
        if mcp_template and template_mcp_kept(preparation.target_spec):
            from daimon.core.turn.template_mcp import consented_catalogue

            template_mcp.catalogue = consented_catalogue(source, preparation.target_spec)
        counterpart_verified = True
        return checked

    # The token resolved for Daimon's own server, reused for its relay URLs in the same
    # request: mux resolves Daimon's destination first, then each relayed connector.
    daimon_token: list[str] = []

    async def resolve_mcp(authorized: Scope, reference: str, destination: str) -> str:
        from daimon.core.connector_relay import daimon_destination

        capabilities = deployment.source_capabilities
        public_url = request.deps.mcp.public_url
        if (
            not counterpart_verified
            or authorized != scope
            or capabilities is None
            or deployment.source_agent_id is None
            or reference
            != f"caller-mcp:{scope.tenant_id}:{scope.account_id}:{deployment.source_agent_id}"
            or public_url is None
            or (own := daimon_destination(destination, str(public_url))) is None
            or request.deps.mcp.jwt_secret is None
            or deployment.mcp_credential_file is None
        ):
            raise ScopeViolation("mcp-credential", "MCP credential has no verified source binding")
        if own.rstrip("/") != destination.rstrip("/") and daimon_token:
            return daimon_token[-1]
        admission = request.admission
        try:
            token = await resolve_agent_mcp_credential(
                request.deps.sessionmaker,
                path=deployment.mcp_credential_file,
                secret=request.deps.mcp.jwt_secret.get_secret_value().encode(),
                scope=scope,
                agent_id=deployment.source_agent_id,
                destination=own,
                tools=capabilities.mcp_tools,
                chat_execution=True,
                # A pinned OpenAI/Gemini turn has no confirmation card: its credential
                # must be one the server refuses gated and publishing tools for.
                surface="provider_turn",
                now=request.now(),
                memory_read_only=origin_read_only(admission),
            )
            if needs_turn_credential(admission) or unattended_turn():
                # The pinned file cannot carry this turn's hold, seals, Slack context or
                # built-in leave: once proven, the turn runs on its own minted credential.
                template_mcp.catalogue = frozenset(capabilities.mcp_tools)
                token = await template_mcp.mint(own, agent_id=deployment.source_agent_id)
            daimon_token[:] = [token]
            return token
        except (OSError, ValueError):
            raise ScopeViolation("mcp-credential", "invalid scoped MCP credential") from None

    async def materialize_root(preparation: ProviderPreparationRequest) -> AgentRevision:
        nonlocal allocating, root_agent
        target = preparation.target_spec
        if target is None or any(tool.kind == "custom" for tool in target.tools or ()):
            # Nothing executes a template's custom tools: refuse before any native write.
            raise AdmissionDenied(reason="backend_unsupported")
        if target.mcp_servers and not template_mcp_matches(preparation, target):
            # Only the source's own Daimon MCP, exactly as captured, with the per-turn
            # caller credential; any other server would have no credential.
            raise AdmissionDenied(reason="backend_unsupported")
        resources = NeutralResourceHost(
            driver(runtime, revision, scope),
            preparation.deps.sessionmaker,
            scope=scope,
            account_scope_id=deployment.project,
            operation_key="counterpart-read",
            shared_slot=shared_copy_slot(preparation),
        )
        await deployment.verify_environment(preparation, resources=resources, expected=None)
        allocating = True
        try:
            row = await materialize_root_counterpart(deployment, preparation, resources=resources)
        finally:
            allocating = False
        root_agent = row.agent.ref
        return row

    # A row's limit compiles to `spend_control` only where the project honours it. Without
    # it, the host enforces the limit while the turn streams (`host_spend_cap`); admission,
    # the per-model daily cap and the deadline bound it too. Astra included.
    native_limit = spend_limit if native_cap else None
    price = provider_prices(deployment.profile).get((revision.backend, revision.model))
    infrastructure_usd = known_infrastructure_usd(deployment.profile)

    async def known_infrastructure(observation: UsageObservation) -> Decimal | None:
        return infrastructure_usd

    guard = None
    host_limit = None if native_cap else spend_limit
    hear = spend_hearer(request)
    if price is not None and (host_limit is not None or hear is not None):
        guard = SpendGuard(
            limit_cents=host_limit, price=price, notify=spend_cap_notifier(request), hear=hear
        )
    # A shared thread on a channel's own deployment has no caller to mint for; an
    # agent's own copy mints each asker's credential, which hides personal sign-ins.
    shared = (
        request.admission.shared_owner is not None
        and request.admission.backend_revision_origin != "agent"
    )
    runtime = OpenAIHostRuntime(
        transport_factory=transport,
        provider_key=provider_key,
        read_agent_counterpart=read,
        materialize_root=materialize_root if deployment.root_materialization else None,
        journal=OpenAIRecoveryJournal(),
        usage_store=OpenAIUsageRevisions(),
        account_scope_id=deployment.project,
        price=price,
        spend_guard=guard,
        late_usage=LATE_USAGE,
        # Settles at $0 infrastructure (infrastructure_cost), never pending forever.
        infrastructure=known_infrastructure,
        session_plan=plan,
        authorization=authorize,
        mcp_secrets=None
        if shared
        else resolve_mcp
        if deployment.source_capabilities is not None
        else template_mcp.resolve
        if mcp_template
        else None,
        origin_bound_mcp=mcp_template and deployment.source_capabilities is None,
        # Revokes whatever the turn minted; nothing when it ran on the pinned file.
        end_of_turn=None if shared else template_mcp.finalize,
        start_credential_renewal=None if shared else template_mcp.start_turn,
        controls=SessionControls(
            model=revision.model,
            multi_agent_enabled=False,
            container_size="small" if deployment.profile == PROFILE else None,
            spend_limit_usd_cents=native_limit,
            mcp_enabled=False if shared else None,
            reasoning_effort=revision.effort,
        ),
    )

    return runtime


def usage_transport(
    tenant_id: str, profile: str, account_scope_id: str, *, openai_project: str | None
) -> Transport | None:
    """A transport that reads a tenant's turn usage outside a turn (no I/O yet).

    The operator's rows for the session's project name the key and whether the
    project header is sent; with none, the code-default rows': the deployment key,
    with no header under `DEFAULT_PROJECT`, or naming `openai_project` (the
    deployment's `DAIMON_CHANNEL_OPENAI_PROJECT`) for sessions made there. None when
    no single key applies or it is not set.
    """
    from daimon.core.turn.runtime_defaults import DEFAULT_PROJECT

    rows = {
        (row.api_key_env, row.project_header)
        for row in authorized_deployments(tenant_id, profile=profile)
        if row.project == account_scope_id
    }
    if not rows and account_scope_id in (DEFAULT_PROJECT, openai_project):
        key_env = DEFAULT_KEY_ENV[get_profile(profile).provider]
        rows = {(key_env, account_scope_id == openai_project)}
    if len(rows) != 1:
        return None
    ((key_env, header),) = rows
    secret = os.environ.get(key_env)
    if secret is None or not secret.strip():
        return None
    from mux.drivers.openai import configured_transport

    return configured_transport(api_key=secret, project=account_scope_id if header else None)


def _environments(key: str, clients: OpenAIClients, project: str | None) -> EnvironmentPort:
    """The environment port on the install's OpenAI key (no I/O yet).

    Like the code-default rows (`runtime_defaults`): with no `project`, no
    `OpenAI-Project` header, so the key's own default project applies, and
    `DEFAULT_PROJECT` is only the label the environment's refs carry; with one,
    every call names it. Either way it matches the row that will use it.
    """
    from daimon.core.turn.runtime_defaults import DEFAULT_PROJECT
    from mux.drivers.openai import Context, OpenAIEnvironments, configured_transport

    transport = configured_transport(api_key=key, project=project, clients=clients)
    return OpenAIEnvironments(Context(transport, project or DEFAULT_PROJECT, PROFILE, None))


async def _deployment_id(request: ProviderPreparationRequest, project: str) -> str | None:
    from daimon.core.turn.openai_environment import deployment_id

    return await deployment_id(sessionmaker=request.deps.sessionmaker, project=project)


async def prepare_tenant_environment(
    request: ProviderPreparationRequest,
) -> ProviderPreparationRequest:
    """Before a GPT root turn's runtime is built: the tenant's hosted environment.

    Only for an agent's own `openai.persistent_workspace` turn on a tenant whose
    runtime file has no row for it (its own row, e.g. the template `daimon openai
    init` writes, always wins), on an install with a deployment OpenAI key. The
    code-default root row (`runtime_defaults`) then uses it, set up as the
    representation's environment (`finer_drops.kept_environment`). Everything else
    passes through unchanged and is refused, or served, exactly as before.

    It is recorded per project: under `DEFAULT_PROJECT`, or under the deployment's
    named OpenAI project (`TurnDeps.openai_project`) once set, where a tenant gets a
    fresh one beside the old record, which stays as it was.
    """
    from daimon.core.provider_keys import DEFAULT_KEY_ENV
    from daimon.core.turn.openai_environment import tenant_environment
    from daimon.core.turn.runtime_defaults import DEFAULT_PROJECT, OPENAI
    from daimon.core.turn.runtime_manifest import manifest_has_row, represented_source

    revision = request.admission.backend_revision
    store = request.deps.state_store
    key = (os.environ.get(DEFAULT_KEY_ENV[OPENAI]) or "").strip()
    if (
        revision is None
        or revision.profile != PROFILE
        or request.openai_environment_id is not None
        or store is None
        or not key
        or manifest_has_row(request)
    ):
        return request
    named = request.deps.openai_project
    project = named or DEFAULT_PROJECT
    deployment = await _deployment_id(request, project)
    if deployment is None:
        # Fail closed: without a name only this deployment uses, a reconcile could
        # adopt another deployment's environment. The turn stays as it was before.
        log.warning("openai_environment.deployment_unknown", tenant_id=request.scope.tenant_id)
        return request
    represented = (
        represented_source(request.source, request.target_spec)
        if request.source is not None
        else None
    )
    environment_id = await tenant_environment(
        store,
        _environments(key, request.deps.provider_clients.openai, named),
        tenant_id=request.scope.tenant_id,
        project=project,
        deployment=deployment,
        # Wall-clock time: a turn's `now` can be frozen at admission, and waiting
        # for another replica's create must actually time out.
        now=lambda: datetime.now(UTC),
        spec=represented.environment if represented is not None else None,
    )
    return replace(request, openai_environment_id=environment_id)


def _side_call_completions(project: str | None) -> Completions:
    """Side calls on the deployment key, naming its project where one is set."""
    from mux.drivers.openai import configured_completions

    return configured_completions(
        api_key=os.environ.get(DEFAULT_KEY_ENV["openai"]) or "", project=project
    )


BACKEND = replace(
    HOST,
    runtime=build_openai_runtime,
    authorizations=partial(authorized_deployments, profile=PROFILE),
    prepare_runtime=prepare_tenant_environment,
    shares_agent_threads=True,
    completions=_side_call_completions,
    reaches_loader=True,
)
