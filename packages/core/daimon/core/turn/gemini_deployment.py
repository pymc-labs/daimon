"""Explicit Gemini deployment selection; no startup credential discovery."""

from __future__ import annotations

import asyncio
import functools
import json
import os
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Annotated, Literal, cast
from uuid import UUID

import structlog
from daimon.core import pricing
from daimon.core.channel_backend import backend_refusal_causes, load_backend_agent
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.infrastructure_cost import known_infrastructure_usd
from daimon.core.mcp_auth import read_private_credential_bytes, resolve_agent_mcp_credential
from daimon.core.mux_backend import TurnRuntime
from daimon.core.neutral_resources import NeutralResourceHost
from daimon.core.provider_key_gate import ProviderKey
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.shared_threads import shared_owner
from daimon.core.stores.domain import BackendAgent
from daimon.core.stores.neutral_catalog import AgentRevision
from daimon.core.turn.contained_check import ContainedCheck, ContainedHold
from daimon.core.turn.contained_dispatch import ContainedDispatch, contained_environment
from daimon.core.turn.contained_entrance import contained_pair
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.gemini import (
    PROFILE,
    GeminiDeployment,
    GeminiJournal,
    GeminiTransportRuntime,
    GeminiUsageRuntime,
    compose_gemini_backend,
    compose_gemini_codec,
    gemini_backend,
    gemini_turn_scope,
)
from daimon.core.turn.gemini_prepare import old_gemini_session, prepare_gemini_turn
from daimon.core.turn.gemini_state import (
    PostgresFlashAccounting,
    PostgresGeminiStorage,
    SQLiteFlashAccounting,
    SQLiteGeminiStorage,
)
from daimon.core.turn.host_spend_cap import SpendGuard, spend_cap_notifier
from daimon.core.turn.prepare import ProviderPreparationRequest
from daimon.core.turn.runtime_manifest import (
    ApiKeyEnvironment,
    ConfigurationGrant,
    SourceCapabilities,
    fixed_plan_origin_allowed,
    host_memory_represented,
    materialize_root_counterpart,
    read_counterpart,
    represented_source,
    root_counterpart_catalog_id,
    select_runtime_manifest,
    validate_counterpart_pins,
    validate_counterpart_request,
)
from daimon.core.turn.runtimes import HostedBackend
from daimon.core.turn.unattended import native_owner_gate
from mux.contracts.completions import Completions
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ModelRef, Scope, ThreadRef
from mux.contracts.resources import AgentSpec, EnvironmentSpec, ToolSpec
from mux.drivers.gemini import (
    FlashAccounting,
    GCSBundleDeployment,
    GeminiCatalogAdapter,
    RetainedSkillDeployments,
    Storage,
    compile_agent,
    compile_environment,
    verify_retained_deployments,
)
from mux.errors import ScopeViolation, UnsupportedCapability
from mux.profiles import selectable_models, tariff_gated
from mux.profiles.gemini import INLINE_REUSE, InlineReuseId
from mux.state.lease import Slot
from pydantic import BaseModel, ConfigDict, Field, JsonValue, field_validator, model_validator

log = structlog.get_logger(__name__)
Nonblank = Annotated[str, Field(min_length=1, pattern=r"^\S+$")]


def _private_storage_credential(
    path: Path, *, storage_until: datetime, current: datetime
) -> tuple[str, datetime]:
    from mux.drivers.gemini.mcp_auth import credential

    value = cast(JsonValue, json.loads(read_private_credential_bytes(path)))
    if not isinstance(value, dict) or set(value) != {"access_token", "expires_at"}:
        raise ValueError("storage credential requires exact token/expiry fields")
    expiry = value["expires_at"]
    if not isinstance(expiry, str):
        raise ValueError("storage credential expiry must be a timestamp")
    expires = datetime.fromisoformat(expiry.replace("Z", "+00:00"))
    if expires.tzinfo is None or not storage_until + timedelta(
        seconds=30
    ) < expires <= current + timedelta(hours=1):
        raise ValueError("storage credential expiry does not cover the bounded turn")
    return credential(value["access_token"]), expires


class GeminiPlan(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    profile: InlineReuseId
    tenant_id: Nonblank
    platform: Nonblank
    channel_id: Nonblank
    account_id: Nonblank
    config_digest: Nonblank | None = None
    configuration_grant: ConfigurationGrant | None = None
    project: Nonblank
    api_key_env: ApiKeyEnvironment
    storage_backend: Literal["sqlite", "postgres"] = Field(
        default="sqlite", exclude_if=lambda value: value == "sqlite"
    )
    records_path: Path | None = Field(default=None, exclude_if=lambda value: value is None)
    holds_path: Path | None = Field(default=None, exclude_if=lambda value: value is None)
    hold_usd: Annotated[Decimal, Field(gt=0, allow_inf_nan=False)]
    cap_usd: Annotated[Decimal, Field(gt=0, allow_inf_nan=False)]
    # Most one turn may spend, enforced host-side while it streams (`host_spend_cap`).
    spend_limit_usd_cents: Annotated[int, Field(gt=0, strict=True)] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    agent_name: Nonblank
    system: str | None = None
    # REQUIRED: [] means no tools. Never use the provider's implicit paid tools.
    tools: tuple[ToolSpec, ...]
    environment: EnvironmentSpec
    agent_id: Nonblank | None = None
    skill_ids: tuple[Nonblank, ...] = ()
    source_agent_id: UUID | None = None
    source_agent_version: Annotated[int, Field(gt=0, strict=True)] | None = None
    counterpart_catalog_id: Nonblank | None = None
    counterpart_catalog_revision: Annotated[int, Field(gt=0, strict=True)] | None = None
    # A tenant-wide agent template: each admitted agent version's counterpart is
    # published on its first turn (`materialize_root_counterpart`).
    root_materialization: bool = Field(
        default=False, strict=True, exclude_if=lambda value: not value
    )
    # A template's capability: "mcp" represents the source's Daimon MCP toolset
    # (its live catalogue) with a per-turn caller credential; skills attach per session.
    template_capabilities: Literal["mcp"] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    max_output_tokens: Annotated[int, Field(gt=0, le=65_536, strict=True)] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    source_capabilities: SourceCapabilities | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    mcp_credential_file: Path | None = Field(default=None, exclude_if=lambda value: value is None)
    gcs_credential_file: Path | None = Field(default=None, exclude_if=lambda value: value is None)
    gcs_mount_bucket: Nonblank | None = Field(default=None, exclude_if=lambda value: value is None)
    gcs_mount_prefix: Nonblank | None = Field(default=None, exclude_if=lambda value: value is None)
    skill_deployments: tuple[GCSBundleDeployment, ...] = Field(
        default=(), exclude_if=lambda value: not value
    )

    @field_validator("skill_deployments", mode="before")
    @classmethod
    def _closed_deployments(cls, value: object) -> object:
        fields = {"tenant_id", "account_id", "account_scope_id", "version", "source", "files"}
        if isinstance(value, (tuple, list)) and any(
            isinstance(item, dict) and set(cast(dict[str, object], item)) != fields
            for item in cast(tuple[object, ...] | list[object], value)
        ):
            raise ValueError("skill deployment receipt fields must be exact")
        return cast(object, value)

    @model_validator(mode="after")
    def _configuration_authorization(self) -> GeminiPlan:
        if self.config_digest is None and self.configuration_grant is None:
            raise ValueError("a deployment requires exact or bounded configuration authorization")
        validate_counterpart_pins(
            self,
        )
        if self.root_materialization and self.source_capabilities is not None:
            raise ValueError("an agent template carries no operator capability inputs")
        if self.template_capabilities is not None and (
            not self.root_materialization or self.tools or self.skill_ids
        ):
            raise ValueError("template capabilities belong to a tool-free agent template")
        if self.source_capabilities is not None:
            if (
                (self.max_output_tokens is not None)
                or self.mcp_credential_file is None
                or not self.mcp_credential_file.is_absolute()
                or self.source_capabilities.model.provider != INLINE_REUSE.provider
                or self.source_capabilities.model.id not in selectable_models(INLINE_REUSE.provider)
                or tuple(item.target.id for item in self.source_capabilities.skills)
                != self.skill_ids
                or self.gcs_credential_file is None
                or not self.gcs_credential_file.is_absolute()
                or self.gcs_mount_bucket is None
                or self.gcs_mount_prefix is None
                or not self.skill_deployments
            ):
                raise ValueError(
                    "full source capabilities require scoped deployment and credential inputs"
                )
            RetainedSkillDeployments(self.skill_deployments)
        elif (
            self.mcp_credential_file is not None
            or self.gcs_credential_file is not None
            or self.gcs_mount_bucket is not None
            or self.gcs_mount_prefix is not None
            or self.skill_deployments
        ):
            raise ValueError("capability dependencies require a verified source capability plan")
        if self.hold_usd > self.cap_usd:
            raise ValueError("a deployment requires a bounded hold")
        if self.storage_backend == "sqlite":
            if (
                self.records_path is None
                or self.holds_path is None
                or not self.records_path.is_absolute()
                or not self.holds_path.is_absolute()
                or self.records_path.resolve() == self.holds_path.resolve()
            ):
                raise ValueError("SQLite requires distinct absolute records and accounting paths")
        elif self.records_path is not None or self.holds_path is not None:
            raise ValueError("PostgreSQL state cannot silently replace supplied SQLite paths")
        return self

    def serves_template_mcp(self, target: AgentSpec) -> bool:
        """Whether this agent template gives `target` its Daimon MCP.

        Only to a target that carries an MCP server and kept it; one with none
        (its switch dropped it, or it never had any) runs with no MCP at all. The
        compile (`deployment`) and the runtime's read decide it here, together.
        """
        return (
            self.template_capabilities == "mcp"
            and bool(target.mcp_servers)
            and "mcp" not in target.declared_drops
        )

    def deployment(self, request: ProviderPreparationRequest) -> GeminiDeployment:
        """Compile the prepared source target for this agent."""
        revision = request.admission.backend_revision
        if revision is None:
            raise AdmissionDenied(reason="backend_unsupported")
        target, source = request.target_spec, request.source
        from daimon.core.turn.runtime_manifest import source_instructions_preserved

        full = self.source_capabilities is not None
        # A template that keeps the agent's MCP also serves a target with none
        # (its switch dropped it, or it never had any) with no MCP at all; a
        # target carrying MCP must match its representation. Never more than
        # the template allows.
        mcp = target is not None and self.serves_template_mcp(target)
        # An isolated agent may have none of Daimon's tools here and still run its own.
        carries = self.template_capabilities == "mcp"
        represented = (
            represented_source(source, target) if source is not None and (full or carries) else None
        )
        if (
            (
                request.admission.backend_revision_origin != "agent"
                or target is None
                or source is None
                or source.effective_spec is None
            )
            or self.max_output_tokens is not None
            or revision.profile != self.profile
            or revision.model not in selectable_models(INLINE_REUSE.provider)
            or target.model != ModelRef(provider=INLINE_REUSE.provider, id=revision.model)
            or (
                self.source_capabilities is not None
                and self.source_capabilities.model.id != revision.model
            )
            or (
                "memory" not in target.declared_drops
                and not (represented is not None and host_memory_represented(target))
            )
            or target.name != source.effective_spec.name
            or not source_instructions_preserved(source.effective_spec.system, target.system)
            or (full and represented is None)
            or (full and {"tools", "skills", "mcp"}.intersection(target.declared_drops))
            or (mcp and represented is None)
            or (
                mcp
                and represented is not None
                and target.mcp_servers != represented.target.mcp_servers
            )
            # A template carries only the represented execution tool (code_execution).
            or (
                not full
                and target.tools != ()
                and not (
                    carries
                    and represented is not None
                    and target.tools == represented.target.tools
                    and all(tool.kind == "builtin" for tool in target.tools or ())
                )
            )
            or (not full and target.skills != ())
            or (not full and not mcp and target.mcp_servers != ())
            or target.extensions
            or (not full and self.tools)
            or (not full and self.skill_ids)
            or (full and tuple(target.tools or ()) != self.tools)
            or (full and tuple(pin.id for pin in target.skills or ()) != self.skill_ids)
        ):
            raise AdmissionDenied(reason="backend_unsupported")
        # A template's sandbox is set up as the source's environment, as the preview
        # declared (`finer_drops.kept_environment`); the row's own stays bare.
        environment = (
            represented.environment.model_copy(update={"name": self.environment.name})
            if represented is not None
            and represented.provider_execution
            and represented.environment is not None
            else self.environment
        )
        if request.admission.contained is not None:
            environment = contained_environment(self.environment.name)
        try:
            compile_agent(target, authenticated_mcp=full or mcp)
            if compile_environment(self.environment) != {"type": "remote", "sources": []}:
                raise AdmissionDenied(reason="backend_unsupported")
            compile_environment(environment)
        except UnsupportedCapability as error:
            raise AdmissionDenied(reason="backend_unsupported") from error
        return GeminiDeployment(revision.digest, revision.local, self.project, target, environment)

    async def read_counterpart(
        self,
        request: ProviderPreparationRequest,
        *,
        source: BackendAgent,
        resources: NeutralResourceHost,
    ) -> AgentRevision:
        """Read native named-agent intent; no full source or execution proof is implied."""

        expected = None
        if request.target_spec is not None:
            expected = self.deployment(request)

        async def verify_native(checked: AgentRevision) -> None:
            adapter = resources.backend.agents
            if expected is not None and checked.agent.spec != expected.agent:
                raise AdmissionDenied(reason="backend_unsupported")
            if (
                not isinstance(adapter, GeminiCatalogAdapter)
                or not adapter.enabled
                or adapter.account_scope_id != self.project
                or compile_environment(self.environment) != {"type": "remote", "sources": []}
                or (
                    expected is None
                    and (
                        checked.agent.spec.system != self.system
                        or checked.agent.spec.tools != self.tools
                    )
                )
            ):
                raise AdmissionDenied(reason="backend_unsupported")
            if self.source_capabilities is not None:
                mounted = await adapter.skill_deployments(request.scope, checked.agent)
                if set(mounted) != set(self.skill_deployments) or len(mounted) != len(
                    self.skill_deployments
                ):
                    raise AdmissionDenied(reason="backend_unsupported")

        return await read_counterpart(
            self,
            request,
            source=source,
            resources=resources,
            verify_native=verify_native,
        )

    async def template_agent_restored(
        self, request: ProviderPreparationRequest, *, resources: NeutralResourceHost
    ) -> bool:
        """Whether Google holds this template's agent now, made again if it had none.

        Google keeps agents per project, so after the deployment's key moves to another
        Google project every agent made under the old one reads as missing. A template's
        agent is Daimon's own (`materialize_root_counterpart` made it), so it is posted
        again from its catalog entry; a concurrent turn may already have done so. True
        when Google holds it, so the caller reads the counterpart once more. An agent an
        operator installed is theirs to install again; a failure here is False and
        leaves the caller's refusal standing.
        """
        from daimon.core.skills.ingest import SkillIngestError
        from mux.errors import MuxError

        adapter = resources.backend.agents
        if not self.root_materialization or not isinstance(adapter, GeminiCatalogAdapter):
            return False
        try:
            row = await resources.entry(root_counterpart_catalog_id(request))
            await adapter.restore(resources.scope, row.agent.ref)
        except (AdmissionDenied, SkillIngestError, MuxError) as error:
            log.warning(
                "turn.gemini_template_agent_restore_failed", causes=backend_refusal_causes(error)
            )
            return False
        return True


def load_gemini_deployment(request: ProviderPreparationRequest) -> GeminiPlan:
    revision = request.admission.backend_revision
    origin = request.admission.backend_revision_origin
    if not fixed_plan_origin_allowed(origin) and (
        origin != "agent" or not request.deps.agent_backends
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    if revision is None or revision.profile != PROFILE:
        raise AdmissionDenied(reason="backend_unsupported")
    plan = select_runtime_manifest(request, GeminiPlan)
    if plan.source_capabilities is not None and origin != "agent":
        raise AdmissionDenied(reason="backend_unsupported")
    if origin == "agent":
        validate_counterpart_request(
            plan,
            request,
        )
    return plan


# The registered kinds whose runs this provider serves; each other waits for its own change.
_CONTAINED_KINDS = frozenset({"private_job"})


def _contained_check(
    request: ProviderPreparationRequest, plan: GeminiPlan
) -> tuple[ContainedCheck, ContainedHold] | None:
    """The check a contained run's requests pass, for the run it was admitted as."""
    pair = contained_pair(request.admission, request.tenant_id, _CONTAINED_KINDS)
    if pair is None:
        return None
    if plan.template_capabilities != "mcp":
        # Only here does a run's credential come from `TemplateMCPCredential` and nowhere else,
        # which compares it with the grant each time. Any other plan keeps or reads its own.
        raise AdmissionDenied(reason="backend_unsupported")
    _, run = pair
    settings, secret = request.deps.settings, request.deps.mcp.jwt_secret
    revision = request.admission.backend_revision
    if settings is None or secret is None or revision is None:
        raise AdmissionDenied(reason="backend_unsupported")
    hold = ContainedHold(run)
    check = ContainedDispatch(
        request.deps.sessionmaker,
        settings,
        hold=hold,
        secret=secret.get_secret_value().encode(),
        owner_gate=native_owner_gate(request.deps, request.admission, request.tenant_id),
        # The binding `prepare_gemini_turn` writes: a contained run never binds a shared thread.
        slot=Slot(
            thread=ThreadRef(channel=revision.channel, thread_id=request.thread_id),
            account_id=request.scope.account_id,
        ),
    )
    return check, hold


def build_gemini_runtime(request: ProviderPreparationRequest) -> TurnRuntime:
    revision = request.admission.backend_revision
    shared = request.admission.shared_owner
    # A shared thread's state is keyed by its derived owner, verified against the thread.
    shared_slot = (
        Slot(thread=ThreadRef(channel=revision.channel, thread_id=request.thread_id))
        if shared is not None and revision is not None
        else None
    )
    if shared_slot is not None and shared_owner(shared_slot) != shared:
        raise ScopeViolation(request.thread_id, "shared Gemini thread differs from its owner")
    scope = gemini_turn_scope(request.scope, shared)
    if (
        revision is None
        or revision.model not in selectable_models(INLINE_REUSE.provider)
        # A tariff-gated model without a checked-in price is never run unpriced.
        or (
            tariff_gated(revision)
            and (INLINE_REUSE.provider, revision.model) not in pricing.provider_prices(PROFILE)
        )
        or request.deps.state_store is None
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    assert revision.model is not None
    plan = load_gemini_deployment(request)
    if plan.storage_backend == "sqlite" and (
        os.environ.get("K_SERVICE") or os.environ.get("CLOUD_RUN_JOB")
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    if plan.max_output_tokens is not None and (
        (request.admission.backend_revision_origin == "agent")
        or plan.agent_id is not None
        or plan.skill_ids
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    agent = AgentSpec(
        name=plan.agent_name,
        model=ModelRef(provider=INLINE_REUSE.provider, id=revision.model),
        system=plan.system,
        tools=plan.tools,
    )
    # Validate native policy before reading the selected credential or opening
    # persistence. Unsupported MCP, confirmations and workspace sources refuse.
    if request.target_spec is not None:
        deployment = plan.deployment(request)
    else:
        try:
            compile_agent(
                agent,
                max_output_tokens=plan.max_output_tokens,
                thinking_level=None
                if revision.effort is None
                else INLINE_REUSE.effort_map[revision.effort],
            )
            compile_environment(plan.environment, model_only=plan.max_output_tokens is not None)
        except UnsupportedCapability as error:
            if plan.max_output_tokens is None:
                raise
            raise AdmissionDenied(reason="backend_unsupported") from error
        deployment = GeminiDeployment(
            revision.digest,
            revision.local,
            plan.project,
            agent,
            plan.environment,
            max_output_tokens=plan.max_output_tokens,
        )
    namespace = json.dumps([scope.tenant_id, scope.account_id, plan.project], separators=(",", ":"))
    counterpart_verified = False

    async def verify_storage() -> str | None:
        if plan.source_capabilities is None:
            return
        if plan.gcs_credential_file is None:
            raise AdmissionDenied(reason="backend_unsupported")
        try:
            source_token, expires_at = _private_storage_credential(
                plan.gcs_credential_file, storage_until=request.deadline, current=request.now()
            )
        except (OSError, ValueError):
            raise ScopeViolation(
                "skill-deployment", "invalid explicit storage credential"
            ) from None
        from mux.drivers.gemini import downscoped_storage_token

        if plan.gcs_mount_bucket is None or plan.gcs_mount_prefix is None:
            raise AdmissionDenied(reason="backend_unsupported")
        token = await asyncio.to_thread(
            downscoped_storage_token,
            token=source_token,
            expires_at=expires_at,
            retained_until=request.deadline,
            bucket=plan.gcs_mount_bucket,
            prefix=plan.gcs_mount_prefix,
            sources=tuple(item.source for item in plan.skill_deployments),
        )
        await verify_retained_deployments(
            plan.skill_deployments,
            token=token,
            retained_until=request.deadline + timedelta(days=7),
        )
        return token

    async def resolve_storage(authorized: Scope, sources: tuple[str, ...]) -> str:
        if (
            not counterpart_verified
            or authorized != scope
            or sources != tuple(item.source for item in plan.skill_deployments)
        ):
            raise ScopeViolation(
                "skill-deployment", "storage credential has no verified source binding"
            )
        token = await verify_storage()
        if token is None:
            raise ScopeViolation("skill-deployment", "storage credential unavailable")
        return token

    # The token resolved for Daimon's own server, reused for its relay URLs in the same
    # request: mux resolves Daimon's destination first, then each relayed connector.
    daimon_token: list[str] = []

    async def resolve_mcp(authorized: Scope, reference: str, destination: str) -> str:
        from daimon.core.connector_relay import daimon_destination

        expected = f"caller-mcp:{scope.tenant_id}:{scope.account_id}:{plan.source_agent_id}"
        public_url = request.deps.mcp.public_url
        if (
            not counterpart_verified
            or authorized != scope
            or reference != expected
            or public_url is None
            or (own := daimon_destination(destination, str(public_url))) is None
            or plan.mcp_credential_file is None
            or request.deps.mcp.jwt_secret is None
            or plan.source_agent_id is None
        ):
            raise ScopeViolation("mcp-credential", "MCP credential has no verified source binding")
        if own.rstrip("/") != destination.rstrip("/") and daimon_token:
            return daimon_token[-1]
        admission = request.admission
        try:
            assert plan.source_capabilities is not None
            token = await resolve_agent_mcp_credential(
                request.deps.sessionmaker,
                path=plan.mcp_credential_file,
                secret=request.deps.mcp.jwt_secret.get_secret_value().encode(),
                scope=scope,
                agent_id=plan.source_agent_id,
                destination=own,
                tools=plan.source_capabilities.mcp_tools,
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
                template_mcp.catalogue = frozenset(plan.source_capabilities.mcp_tools)
                token = await template_mcp.mint(own, agent_id=plan.source_agent_id)
            await verify_storage()
            daimon_token[:] = [token]
            return token
        except (OSError, ValueError):
            raise ScopeViolation("mcp-credential", "invalid scoped MCP credential") from None

    mcp_template = plan.template_capabilities == "mcp"
    from daimon.core.mcp_auth import GEMINI_PINNED_MCP_LABEL, NO_CONFIRMATION_LABEL
    from daimon.core.turn.origin_now import mounts_caller_credential
    from daimon.core.turn.template_mcp import (
        TemplateMCPCredential,
        needs_turn_credential,
        origin_read_only,
        unattended_turn,
    )

    check, hold = _contained_check(request, plan) or (None, None)
    template_mcp = TemplateMCPCredential(
        request,
        scope,
        label=NO_CONFIRMATION_LABEL if mcp_template else GEMINI_PINNED_MCP_LABEL,
        contained=hold,
    )

    def transport(config: ConfigRevision, authorized: Scope) -> GeminiTransportRuntime:
        if config != revision or authorized != scope:
            raise ScopeViolation(request.thread_id, "Gemini deployment differs from admitted turn")
        secret = os.environ.get(plan.api_key_env)
        if secret is None or not secret.strip():
            raise AdmissionDenied(reason="backend_unsupported")
        from mux.drivers.gemini import configured_catalog_transport, configured_transport

        clients = request.deps.provider_clients.gemini
        return GeminiTransportRuntime(
            configured_transport(
                api_key=secret,
                protect_storage_credentials=True,
                clients=clients,
                dispatch_check=check,
            )
            if plan.source_capabilities is not None
            else configured_transport(api_key=secret, clients=clients, dispatch_check=check),
            configured_catalog_transport(api_key=secret, clients=clients)
            if request.admission.backend_revision_origin == "agent"
            else None,
            # A shared thread has no caller to mint for: its session carries no MCP.
            mcp_secrets=None
            if not mounts_caller_credential(request.admission)
            else resolve_mcp
            if plan.source_capabilities is not None
            else template_mcp.resolve
            if mcp_template
            else None,
            gcs_secrets=resolve_storage if plan.source_capabilities is not None else None,
            skill_bundle_publisher=RetainedSkillDeployments(plan.skill_deployments)
            if plan.source_capabilities is not None
            else None,
        )

    async def read(preparation: ProviderPreparationRequest) -> AgentRevision:
        nonlocal counterpart_verified
        counterpart_verified = False
        template_mcp.catalogue = None
        if hold is not None:
            hold.clear()
        validate_counterpart_request(
            plan,
            preparation,
        )
        source = preparation.source
        if preparation.target_spec is not None:
            if source is None or plan.deployment(preparation) != deployment:
                raise AdmissionDenied(reason="backend_unsupported")
        elif source is None:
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
        host = resources(preparation)
        try:
            checked = await plan.read_counterpart(preparation, source=source, resources=host)
        except AdmissionDenied:
            # A template's agent Google lost (the key moved project) is made again, once.
            if not await plan.template_agent_restored(preparation, resources=host):
                raise
            checked = await plan.read_counterpart(preparation, source=source, resources=host)
        await verify_storage()
        target = preparation.target_spec
        # As the template compiles it (`serves_template_mcp`): a target with no MCP
        # (dropped, or never had any) is served with none, so no catalogue is
        # captured and this turn never gets an MCP credential.
        if mcp_template and (target is None or plan.serves_template_mcp(target)):
            from daimon.core.turn.template_mcp import consented_catalogue

            template_mcp.catalogue = consented_catalogue(source, preparation.target_spec)
        counterpart_verified = True
        return checked

    def resources(preparation: ProviderPreparationRequest) -> NeutralResourceHost:
        backend = gemini_backend(revision, preparation.scope, runtime, plan.project)
        return NeutralResourceHost(
            backend,
            preparation.deps.sessionmaker,
            scope=preparation.scope,
            account_scope_id=plan.project,
            operation_key="counterpart-read",
            resource_catalog_enabled=True,
            catalog_adapter=backend.catalog_adapter,
        )

    async def materialize_root(preparation: ProviderPreparationRequest) -> AgentRevision:
        return await materialize_root_counterpart(
            plan, preparation, resources=resources(preparation)
        )

    records: Storage
    accounting: FlashAccounting
    if plan.storage_backend == "postgres":
        records = PostgresGeminiStorage(
            request.deps.sessionmaker, scope=scope, project=plan.project, shared_slot=shared_slot
        )
        accounting = PostgresFlashAccounting(
            request.deps.sessionmaker,
            scope=scope,
            project=plan.project,
            hold_usd=plan.hold_usd,
            cap_usd=plan.cap_usd,
            shared_slot=shared_slot,
        )
    else:
        assert plan.records_path is not None and plan.holds_path is not None
        records = SQLiteGeminiStorage(plan.records_path, namespace=namespace)
        accounting = SQLiteFlashAccounting(
            plan.holds_path, namespace=namespace, hold_usd=plan.hold_usd, cap_usd=plan.cap_usd
        )

    prices = MappingProxyType(
        {model: price for (_, model), price in pricing.provider_prices(PROFILE).items()}
    )
    from daimon.core.turn.daily_model_cap import CappedFlashAccounting

    # Every attempt (the Flash chain may fall back to other models) checks the cap.
    provider_key = functools.partial(ProviderKey.from_env, INLINE_REUSE.provider, plan.api_key_env)
    accounting = CappedFlashAccounting(
        accounting,
        request,
        prices,
        request.deps.gemini_daily_model_cap_usd,
        key=provider_key,
    )
    runtime = TurnRuntime(
        transport_factory=transport,
        provider_key=provider_key,
        read_agent_counterpart=read,
        materialize_root=materialize_root if plan.root_materialization else None,
        contained=check,
        # Revokes whatever the turn minted; nothing when it ran on the pinned file.
        end_of_turn=template_mcp.finalize if shared is None else None,
        start_credential_renewal=template_mcp.start_turn if shared is None else None,
        journal=GeminiJournal(
            records,
            request.deps.state_store,
            deployment,
        ),
        # Inline reuse runs no sandbox or container: its usage settles at infrastructure
        # $0 (infrastructure_cost.ZERO_INFRASTRUCTURE_PROFILES), never pending forever.
        usage_store=GeminiUsageRuntime(
            accounting,
            prices,
            known_infrastructure_usd(PROFILE),
            spend_guard=None
            if plan.spend_limit_usd_cents is None or (price := prices.get(revision.model)) is None
            else SpendGuard(
                limit_cents=plan.spend_limit_usd_cents,
                price=price,
                notify=spend_cap_notifier(request),
                provider=INLINE_REUSE.provider,
            ),
        ),
    )

    return runtime


def _side_call_completions(project: str | None) -> Completions:
    """A Gemini key carries its own project: the deployment names none for it."""
    from mux.drivers.gemini import configured_completions

    return configured_completions(
        api_key=os.environ.get(DEFAULT_KEY_ENV[INLINE_REUSE.provider]) or ""
    )


BACKEND = HostedBackend(
    runtime=build_gemini_runtime,
    backend=compose_gemini_backend,
    codec=compose_gemini_codec,
    prepare=prepare_gemini_turn,
    reader=old_gemini_session,
    completions=_side_call_completions,
    reaches_loader=True,
    contained_kinds=_CONTAINED_KINDS,
)
