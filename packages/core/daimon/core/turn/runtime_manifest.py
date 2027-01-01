"""Credential-reference validation without credential discovery or SDK imports."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import cache
from pathlib import Path
from types import CodeType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Final,
    Literal,
    Protocol,
    Self,
    cast,
    get_type_hints,
)
from uuid import UUID

import structlog
from daimon.core.caller_resources import (
    APP_REPO_CREDENTIAL_PREFIX,
    APP_SESSION_VAULT_PREFIX,
    CALLER_RESOURCES_ID,
    CALLER_VAULT_PREFIX,
)
from daimon.core.config import DoorServer, get_repo_memory_settings
from daimon.core.connector_relay import relay_key
from daimon.core.constants import DEFAULT_AGENT_MODEL
from daimon.core.credential_env import ENV_REQUIREMENT_PREFIX
from daimon.core.db import allow_provider_lock_wait
from daimon.core.errors import DaimonError
from daimon.core.execution_grant import WorkflowExecution, current_execution, current_routine_fire
from daimon.core.features.staged import github_person_on
from daimon.core.finer_drops import FINER_DROPS, kept_environment, sandbox_losses
from daimon.core.host_web_fetch import WEB_FETCH_TOOL
from daimon.core.mcp_hold import step_tools_for
from daimon.core.memory_store import keeps_daimon_memory
from daimon.core.own_tools import ROOM_WINDOW_TOOLS, list_reads_rooms, run_only_tools
from daimon.core.self_helpers import MULTIAGENT, self_roster_extension, translates_self_roster
from daimon.core.stores.selfhosted_resources import OWNED_PROVIDERS
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.admission import Admission
from daimon.core.turn.ceiling import PINNED_CHAT_TOKEN_MAX_TTL_S, remaining_s, turn_deadline
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.isolated_chat import isolated_chat, isolated_target
from daimon.core.turn.provider_env import carries_keys
from daimon.core.turn.stage_timing import stage_timer
from daimon.core.turn.unattended import dm_private_run
from daimon.core.turn.unattended_capabilities import session_reads_windows
from mux.contracts.config import CapabilityRequirement, ConfigRevision, ThreadMode
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, ResourceRef, SkillRef
from mux.contracts.profile import Capability, Effort, Profile
from mux.contracts.resources import (
    AgentSpec,
    EnvironmentSpec,
    MCPConnection,
    ResourceBinding,
    ToolSpec,
)
from mux.errors import (
    InvalidConfig,
    MuxError,
    UnsupportedCapability,
    certificate_unverified,
)
from mux.profiles import (
    PROFILES,
    backend_profile,
    get_profile,
    native_agent_tools,
)
from mux.profiles.anthropic import (
    AGENT_CREATE_NULLS_NAMESPACE,
    MODEL_CONFIG_NAMESPACE,
    MULTIAGENT_NAMESPACE,
    SESSION_RESOURCE_CREATE_NAMESPACE,
    is_builtin_skill,
)
from mux.profiles.gemini import INLINE_REUSE
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP
from mux.state.operations import request_digest
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    ValidationError,
    model_validator,
)

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.config import Settings
    from daimon.core.contained_run import ContainedRun
    from daimon.core.neutral_resources import NeutralResourceHost
    from daimon.core.stores.domain import (
        BackendAgent,
        SourceRepresentation,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.stores.neutral_catalog import AgentRevision
    from daimon.core.turn.prepare import ProviderPreparationRequest
    from mux.contracts.ids import Scope
    from mux.contracts.ports import ManagedAgents
    from mux.drivers.anthropic import MCPToolset
    from mux.state.lease import Slot

_RESERVED = ("OPENAI_", "ANTHROPIC_", "GOOGLE_", "GEMINI_")
_ROWS = TypeAdapter(list[dict[str, JsonValue]])
_MAX_BYTES = 1_048_576
_WILDCARD = "*"
#: Built-in web tools an agent template never carries off Anthropic: named losses.
#: Web search maps to the provider's own search, metered per search.
_WEB_TOOLS = frozenset({"web_fetch"})
_EXECUTION_TOOLS = frozenset({"bash", "read", "edit", "write", "grep", "glob"})
"""Source tools the provider's one execution tool carries: any one off cuts them all."""
"""Reserved sentinel for 'every value' on `platform`, `channel_id` and
`account_id` only. Never accepted for `tenant_id` or `profile`: a manifest
row always authorizes resources for exactly one tenant, so the one hard
scope boundary (`tenant_id`) and the chosen native profile stay exact-match
always. This lets one row authorize "this tenant's OpenAI resources for
every channel/account", the deployment-wide default self-host operators
need, without ever letting a row serve a different tenant."""
_WILDCARDABLE_FIELDS = ("platform", "channel_id", "account_id")
_ADMISSION_FACTS = {
    name: TypeAdapter(annotation)
    for name, annotation in get_type_hints(Admission).items()
    if name
    not in ("agent", "environment", "observation", "backend_counterpart", "backend_agent_revision")
}

#: Admission facts a root retained before they existed read as their default.
_LEGACY_ADMISSION_FACTS = frozenset({"daimon_rule_tools"})

log = structlog.get_logger(__name__)

_UNREPRESENTED_MCP = "unrepresented connection tools"


class ProviderRuntimeConfigurationError(RuntimeError):
    """Static, typed operator errors; never include manifest content or paths."""

    def __init__(
        self,
        reason: Literal["reserved_key_reference", "invalid_manifest", "wildcard_tenant_or_profile"],
    ) -> None:
        self.reason = reason
        if reason == "reserved_key_reference":
            message = (
                "Provider runtime api_key_env uses a reserved provider prefix "
                "(OPENAI_, ANTHROPIC_, GOOGLE_, GEMINI_). Use a host-scoped name such as "
                "DAIMON_CHANNEL_OPENAI_KEY or DAIMON_CHANNEL_GEMINI_KEY."
            )
        elif reason == "wildcard_tenant_or_profile":
            message = (
                'Provider runtime manifest rows may use "*" on platform, channel_id or '
                'account_id only. "*" is never valid for tenant_id or profile.'
            )
        else:
            message = (
                "Provider runtime manifest must be a readable JSON list of objects, at most 1 MiB."
            )
        super().__init__(message)


def validate_api_key_env(value: str) -> str:
    """Refuse SDK ambient-variable namespaces before looking up any secret."""
    if value.upper().startswith(_RESERVED):
        raise ProviderRuntimeConfigurationError("reserved_key_reference")
    return value


ApiKeyEnvironment = Annotated[
    str,
    Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$"),
    AfterValidator(validate_api_key_env),
]


class ManifestUnreadable(Exception):
    """A configured manifest that can't be read, is too large or isn't a list of objects."""


def manifest_rows() -> list[dict[str, JsonValue]]:
    """The operator manifest's rows; none when no manifest is configured."""
    path = os.environ.get("DAIMON_TURN__PROVIDER_RUNTIME_FILE")
    if not path:
        return []
    try:
        with Path(path).open("rb") as manifest:
            raw = manifest.read(_MAX_BYTES + 1)
        if len(raw) > _MAX_BYTES:
            raise ManifestUnreadable
        return _ROWS.validate_json(raw)
    except (OSError, ValidationError):
        raise ManifestUnreadable from None


def tenant_deployments[Row: BaseModel](
    model: type[Row], profile: str, tenant_id: str
) -> tuple[Row, ...]:
    """One tenant's validated rows for `profile`; none if the manifest can't be read."""
    try:
        return tuple(
            model.model_validate(row)
            for row in manifest_rows()
            if row.get("profile") == profile and row.get("tenant_id") == tenant_id
        )
    except (ManifestUnreadable, ValidationError):
        return ()


@cache
def _warn_selfhosted_rows() -> None:
    """Once per process: self-hosted turns run from the harness settings or a team's setup."""
    log.warning(
        "settings.selfhosted_runtime_rows_ignored",
        hint="Self-hosted rows in the runtime file are ignored. Delete them, and set "
        "DAIMON_SELFHOSTED__HARNESS_URL or run `daimon selfhosted init` for one team.",
    )


def validate_configured_runtime_manifest() -> None:
    """Check an explicitly configured manifest's references, without constructing plans.

    Settings loaders call this only with mux and channel backends enabled. Missing
    manifests retain the existing selected-turn refusal; no discovery happens here.
    Scope/digest, full provider policy and key availability remain admission checks.
    """
    try:
        rows = manifest_rows()
    except ManifestUnreadable:
        raise ProviderRuntimeConfigurationError("invalid_manifest") from None
    if any(row.get("profile") == LOOP.profile_id for row in rows):
        _warn_selfhosted_rows()
    for row in rows:
        reference = row.get("api_key_env")
        if isinstance(reference, str):
            validate_api_key_env(reference)
        if row.get("tenant_id") == _WILDCARD or row.get("profile") == _WILDCARD:
            raise ProviderRuntimeConfigurationError("wildcard_tenant_or_profile")


class ConfigurationGrant(BaseModel):
    """Finite operator-authorized resolved fields; no wildcard defaults."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    profiles: tuple[str, ...] = Field(min_length=1)
    models: tuple[str | None, ...] = Field(min_length=1)
    thread_modes: tuple[ThreadMode, ...] = Field(min_length=1)
    requires: dict[Capability, CapabilityRequirement]


class SourceSkillMapping(BaseModel):
    """A concrete source version and an independently deployed full-byte target."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    source: SkillRef
    target: SkillRef
    archive: Path

    @model_validator(mode="after")
    def _concrete(self) -> Self:
        if (
            not self.archive.is_absolute()
            or self.source.version in (None, "latest")
            or self.target.version in (None, "latest")
            or self.target.digest is None
        ):
            raise ValueError("skill representation requires a concrete version and full archive")
        return self


class SourceCapabilities(BaseModel):
    """Operator-selected capability inputs; source capture must verify every byte."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    source_pin: str = Field(pattern=r"^[0-9a-f]{64}$")
    model: ModelRef
    skills: tuple[SourceSkillMapping, ...]
    mcp_tools: tuple[str, ...] = Field(min_length=1)
    environment: EnvironmentSpec | None = None

    @model_validator(mode="after")
    def _unique(self) -> Self:
        profile = get_profile(backend_profile(self.model.provider))
        if (
            len({item.source.id for item in self.skills}) != len(self.skills)
            or len({item.target.id for item in self.skills}) != len(self.skills)
            or len(set(self.mcp_tools)) != len(self.mcp_tools)
            or self.model.options
            or (
                profile.skill_digest == "version"
                and any(item.target.digest != item.target.version for item in self.skills)
            )
        ):
            raise ValueError("source capability representation must be complete and unambiguous")
        return self


@dataclass(frozen=True)
class _TemplateInputs:
    """Capture inputs a template row implies: only Daimon MCP, from the live catalogue."""

    source_pin: str
    model: ModelRef
    mcp_tools: tuple[str, ...] = ()
    skills: tuple[SourceSkillMapping, ...] = ()
    environment: EnvironmentSpec | None = None


def _grant_models(row: Mapping[str, JsonValue]) -> tuple[str, ...]:
    """The models a template row's configuration grant names; none for a malformed grant."""
    grant = row.get("configuration_grant")
    models = grant.get("models") if isinstance(grant, dict) else None
    return tuple(m for m in models if isinstance(m, str)) if isinstance(models, list) else ()


def configuration_matches(
    revision: ConfigRevision, *, digest: str | None, grant: ConfigurationGrant | None
) -> bool:
    """Legacy exact grants remain exact; bounded grants authorize only declared fields."""
    if grant is None:
        return digest == revision.digest
    return (
        revision.profile in grant.profiles
        and revision.model in grant.models
        and revision.thread_mode in grant.thread_modes
        and dict(revision.requires) == grant.requires
    )


def manifest_configuration_matches(row: Mapping[str, JsonValue], revision: ConfigRevision) -> bool:
    """Match before any credential lookup; invalid grants refuse at the loader boundary."""
    raw = row.get("configuration_grant")
    grant = ConfigurationGrant.model_validate(raw) if raw is not None else None
    digest = row.get("config_digest")
    return configuration_matches(
        revision, digest=digest if isinstance(digest, str) else None, grant=grant
    )


def fixed_plan_origin_allowed(origin: str | None) -> bool:
    """Only channel-origin plans bypass the complete authorized-source proof."""
    return origin == "channel"


def serves_source(admission: Admission) -> bool:
    """Whether the turn runs its agent's source: the agent's own backend choice, or a
    channel's self-hosted pin answered by any agent but the team's harness agent."""
    revision = admission.backend_revision
    return admission.backend_revision_origin == "agent" or (
        admission.backend_revision_origin == "channel"
        and revision is not None
        and revision.backend == LOOP.provider
        and admission.agent.id != admission.selfhosted_harness_id
    )


def preparation_account(request: ProviderPreparationRequest) -> str:
    """The account a preparation runs as: a shared thread's owner, else the asker."""
    shared = request.admission.shared_owner
    return str(shared if shared is not None else request.admission.account_id)


def caller_scope(request: ProviderPreparationRequest) -> Scope:
    """The asker's own scope, which mints its MCP credential; never the thread owner's."""
    from daimon.core.mux_backend import resource_scope

    if request.scope.account_id == str(request.admission.account_id):
        return request.scope
    return resource_scope(
        tenant_id=request.scope.tenant_id,
        account_id=str(request.admission.account_id),
        authorization_id=request.scope.authorization_id,
    )


def shared_copy_slot(request: ProviderPreparationRequest) -> Slot | None:
    """A shared thread's slot when its owner holds the agent copy, else None."""
    from mux.contracts.ids import ThreadRef
    from mux.state.lease import Slot

    admission = request.admission
    revision = admission.backend_revision
    if (
        admission.shared_owner is None
        or admission.backend_revision_origin != "agent"
        or revision is None
    ):
        return None
    return Slot(thread=ThreadRef(channel=revision.channel, thread_id=request.thread_id))


async def capture_preparation_source(
    request: ProviderPreparationRequest,
    *,
    fresh: bool = False,
    capability_preview: bool = False,
    stage_ms: dict[str, float] | None = None,
) -> BackendAgent:
    """Capture source facts; the existing proof and materializer validate them.

    `stage_ms` gets each stage's time, for the caller's timing line.
    """
    from daimon.core.channel_backend import load_backend_agent
    from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
    from daimon.core.sessions import project_session_resources
    from daimon.core.turn.session_skills import session_channel_skills

    mark = stage_timer(stage_ms)
    if fresh:
        from daimon.core.mux_compat import retrieve_agent, retrieve_environment

        records = request.deps.sessionmaker
        # Independent reads: one round trip, not two.
        actual, environment = await asyncio.gather(
            retrieve_agent(
                request.deps.anthropic,
                request.admission.agent.id,
                scope=request.scope,
                records=records,
            ),
            retrieve_environment(
                request.deps.anthropic,
                request.admission.environment.id,
                scope=request.scope,
                records=records,
            ),
        )
        mark("fresh_reads")
        request = replace(
            request,
            source=None,
            admission=replace(request.admission, agent=actual, environment=environment),
        )
    source = request.source
    if source is None:
        source = await load_backend_agent(
            request.deps.anthropic,
            request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            agent_name=(request.admission.agent.metadata or {}).get(
                MA_METADATA_KEY_NAME, request.admission.config.agent_name
            )
            or "",
            actual_agent=request.admission.agent,
        )
        mark("load_backend_agent")
    split = session_channel_skills(request)
    captured = await project_session_resources(
        source,
        agent=request.admission.agent,
        environment=request.admission.environment,
        session_factory=request.deps.sessionmaker,
        tenant_id=request.tenant_id,
        agent_uuid=source.agent_id,
        # A shared thread's copy is its owner's; personal sign-ins stay off it.
        account_id=UUID(preparation_account(request)),
        resource_scope=request.scope,
        memory_read_only=request.admission.memory_read_only,
        fernet=request.deps.fernet,
        channel_skills=split.attached,
        skill_identity=split.identity,
        tool_safety=request.deps.tool_safety,
        legacy_memory_servers=request.admission.toolset.legacy_memory_servers(
            get_repo_memory_settings(request.deps).legacy_servers
        ),
        asks_before_publishing=request.admission.asks_before_publishing,
        mcp_settings=request.deps.mcp,
        agent_github_app=request.deps.agent_github_app,
        github_mode=("person" if github_person_on(request.admission.features) else "app"),
        hide_personal_for=request.admission.shared_owner,
        slack_turn_context_id=request.admission.slack_turn_context_id,
        # A held turn captures its channel's store only, shared thread or not.
        hold=request.admission.hold,
        private_dm_id=request.admission.private_dm_id,
        origin_seal_ids=request.admission.origin_seal_ids,
        caller_resources_on_credential=carries_caller_resources(request, capability_preview),
    )
    mark("project_session_resources")
    captured = await _capture_source_capabilities(
        request, captured, capability_preview=capability_preview, mark=mark
    )
    mark("capabilities")
    return captured


def asks_before_gated_calls(
    provider: str, settings: Settings | None, request: ProviderPreparationRequest
) -> bool:
    """Whether a gated Daimon tool call gets an Approve card on this turn.

    The self-hosted loop asks itself, as on Claude, whatever `host_call_gate` says. On OpenAI
    and Gemini the card needs the switch on for every platform the agent answers on.
    """
    from daimon.core.features.snapshot import deployment_on_everywhere

    return provider == LOOP.provider or (
        settings is not None
        and deployment_on_everywhere(
            settings, "host_call_gate", request.answers_on or (request.platform,)
        )
    )


def carries_caller_resources(request: ProviderPreparationRequest, preview: bool) -> bool:
    """Whether the target host signs the caller's seals and contexts on its turn
    credential. A preview captures for a provider target, so it matches that turn."""
    revision = request.admission.backend_revision
    profile = None if revision is None else PROFILES.get(revision.profile)
    return preview or (profile is not None and profile.carries_caller_resources)


#: A connector name a declared `mcp_server:<name>` loss can spell (mux contracts).
_CONNECTOR_NAME = re.compile(r"[A-Za-z0-9_.-]+")


def relayed_connectors(
    source: AgentSpec,
    daimon: MCPConnection,
    *,
    provider: str,
    relay_on: bool,
    public_url: str,
    on_over_limit: Callable[[Sequence[str]], None] | None = None,
    contained: ContainedRun | None = None,
    dialled: Collection[str] = (),
) -> tuple[MCPConnection, ...]:
    """The target's source connectors, in mount order.

    Each shares Daimon's turn credential (`connector_relay.daimon_destination`) and
    sits under its URL, as mux's shared-credential contract needs. A connector Gemini
    could not tell apart, or one past OpenAI's metadata room, stays a named loss;
    `on_over_limit` hears the latter's names. A `contained` run gets only the addresses that
    its call may use, `dialled` (`signed_server_access.dialled_servers`).
    """
    from daimon.core.connector_relay import connectors_of, relay_url
    from daimon.core.contained_run import declares_servers
    from mux.drivers.gemini import native_server_name
    from mux.drivers.openai import fits_shared_credential

    if not relay_on or (contained is not None and not declares_servers(contained.kind)):
        return ()
    declared = connectors_of(source)
    names = set(declared)
    reads = {} if contained is None else dict(contained.connector_reads)
    if contained is not None:
        names &= reads.keys() & set(dialled)
    ordered = sorted(n for n in names if _CONNECTOR_NAME.fullmatch(n))
    gemini = provider == INLINE_REUSE.provider
    if gemini:
        natives = [native_server_name(n) for n in (DAIMON_SERVER_NAME, *ordered)]
        ordered = [n for n in ordered if natives.count(native_server_name(n)) == 1]
    relayed: list[MCPConnection] = []
    for index, name in enumerate(ordered):
        destination = relay_url(public_url, name)
        allowed = reads.get(name, frozenset())
        if contained is not None:
            if dict(contained.servers).get(name) != destination:
                continue
            connector = declared[name]
            if connector.url != dict(contained.definition_urls).get(name):
                continue
            allowed = frozenset(tool for tool in allowed if connector.permission(tool) == "auto")
            if not allowed:
                continue
        connection = MCPConnection(
            name=name,
            url=destination,
            credential_ref=daimon.credential_ref,
            tool_policy={}
            if contained is None
            else {"allowed_tools": list[JsonValue](sorted(allowed))},
        )
        if provider == PERSISTENT_WORKSPACE.provider and not fits_shared_credential(
            (daimon, *relayed, connection)
        ):
            if on_over_limit is not None:
                on_over_limit(ordered[index:])
            break
        relayed.append(connection)
    return tuple(relayed)


def _hosted_receiver_place(request: ProviderPreparationRequest) -> bool:
    from daimon.core.provider_routine import routine_of_scope

    admission = request.admission
    return (
        request.platform == "discord"
        and admission.hold is None
        and admission.shared_owner is None
        and not admission.shared_channel
        and not admission.source_shared
        and not admission.source_sealed
        and not admission.origin_seal_ids
        and not admission.relay_scoped
        and routine_of_scope(request.thread_id) is None
    )


def _serves_tenant(door: DoorServer, tenant_id: UUID) -> bool:
    from daimon.core.ma_identity import derive_tenant_uuid

    if not door.workspaces or len(door.workspaces) != 1:
        return False
    platform, _, external_id = next(iter(door.workspaces)).partition(":")
    return (
        platform == "discord"
        and derive_tenant_uuid(platform=platform, workspace_id=external_id) == tenant_id
    )


def hosted_receiver_names(
    settings: Settings | None, request: ProviderPreparationRequest
) -> tuple[str, ...]:
    """The company servers a turn on another provider may read by connection, which needs a
    record of who asks."""
    from daimon.core.door_selection import eligible_agent_doors

    target = (
        request.verified_counterpart.agent.spec
        if request.verified_counterpart is not None
        else request.target_spec
    )
    if (
        settings is None
        or settings.mcp.public_url is None
        or not settings.mcp_identity.doors
        or target is None
        or target.model.provider not in OWNED_PROVIDERS
        or not _hosted_receiver_place(request)
    ):
        return ()
    doors = eligible_agent_doors(settings, request.admission.agent, provider=target.model.provider)
    return tuple(sorted(door.name for _, door in doors if _serves_tenant(door, request.tenant_id)))


def has_hosted_receiver(settings: Settings | None, request: ProviderPreparationRequest) -> bool:
    return bool(hosted_receiver_names(settings, request))


async def _selfhosted_template_models(
    request: ProviderPreparationRequest, source: BackendAgent, capability_preview: bool
) -> tuple[str, ...]:
    """The self-hosted models a capture represents: the turn's own, or every offered one for
    a preview. None for the loop's own record, which needs no representation there."""
    from daimon.core.selfhosted_models import load_model_offer, pickable_models

    if _loop_record(source):
        return ()
    revision = request.admission.backend_revision
    if not capability_preview:
        if revision is None or revision.profile != LOOP.profile_id or revision.model is None:
            return ()
        return (revision.model,)
    async with request.deps.sessionmaker() as session:
        offer = await load_model_offer(
            session, request.tenant_id, settings=request.deps.settings, now=request.now()
        )
    return pickable_models(offer, LOOP.provider)


def _with_fixed_toolset(spec: AgentSpec) -> AgentSpec:
    """`spec` with Daimon's server as an isolated agent has it: a fixed few of its tools
    (`SessionToolset.isolated_tools`), whatever the agent's own setup says of that server,
    but for a tool it turned off by name. A contained run's few are its policy's."""
    from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE

    allowed = {"enabled": True, "permission_policy": {"type": "always_allow"}}

    def isolated(extension: ExtensionConfig) -> ExtensionConfig:
        if extension.namespace != AGENT_TOOLS_NAMESPACE:
            return extension
        tools = cast(list[dict[str, Any]], extension.value["tools"])
        own = [tool for tool in tools if tool.get("mcp_server_name") == DAIMON_SERVER_NAME]
        off = [c for tool in own for c in tool.get("configs") or () if c.get("enabled") is False]
        toolset = {
            "type": "mcp_toolset",
            "mcp_server_name": DAIMON_SERVER_NAME,
            "configs": off,
            "default_config": allowed,
        }
        kept = [tool for tool in tools if tool not in own]
        value = {**extension.value, "tools": cast(JsonValue, [*kept, toolset])}
        return extension.model_copy(update={"value": value})

    daimon = ToolSpec(name=DAIMON_SERVER_NAME, kind="mcp_toolset")
    tools = [t for t in spec.tools or () if (t.kind, t.name) != (daimon.kind, daimon.name)]
    return spec.model_copy(
        update={
            "mcp_servers": tuple(s for s in spec.mcp_servers or () if s.name != DAIMON_SERVER_NAME),
            "tools": (*tools, daimon),
            "extensions": tuple(isolated(extension) for extension in spec.extensions or ()),
        }
    )


async def _capture_source_capabilities(
    request: ProviderPreparationRequest,
    source: BackendAgent,
    *,
    capability_preview: bool = False,
    mark: Callable[[str], None],
) -> BackendAgent:
    """Verify configured representations at the common preview/preparation capture edge.

    No configured representation means no archive, catalogue or provider reads.
    Native target ownership/readback remains a separate mandatory preparation gate.
    """
    from anthropic import AnthropicError
    from daimon.core.defaults.ma_index import download_skill_version
    from daimon.core.mcp_auth import mint_agent_mcp_token, token_jti, validate_agent_mcp_token
    from daimon.core.mcp_oauth.discovery import list_mcp_tools
    from daimon.core.mux_backend import managed_agents
    from daimon.core.mux_compat import legacy_call
    from daimon.core.skills.ingest import retained_archive_files
    from daimon.core.stores.domain import SkillSizeRow, SourceRepresentation
    from daimon.core.stores.mcp_tokens import revoke_mcp_token
    from daimon.core.turn.runtime_defaults import capture_template_rows
    from daimon.core.turn.session_skills import (
        attaches_session_skills,
        carried_skills,
        environment_inline_bytes,
        fitting_skills,
        measure_carried_skills,
        open_skills,
        skill_losses,
        skill_names,
    )
    from mux.contracts.resources import SkillUpload, SkillUploadFile
    from mux.drivers.anthropic import (
        AGENT_TOOLS_NAMESPACE,
        AgentToolsConfig,
        MCPToolset,
        agent_tools,
        mcp_permissions,
        unlisted_mcp_tools,
    )
    from mux.profiles import represented_execution_tools
    from sqlalchemy.exc import SQLAlchemyError

    source = source.model_copy(update={"representations": ()})
    try:
        rows = manifest_rows()
    except ManifestUnreadable:
        # This optional capability evidence cannot break an ordinary source
        # capture. A full deployment still refuses without the representation,
        # and its closed runtime-manifest loader independently rejects bad input.
        return source
    # A code-default agent template counts only where the operator configured no
    # row for this tenant's profile at all, matching selection's last resort.
    tenant = str(source.tenant_id)
    operator_profiles = {str(row.get("profile")) for row in rows if row.get("tenant_id") == tenant}
    revision = request.admission.backend_revision
    rows = [
        *rows,
        *(
            row
            for row in capture_template_rows(
                tenant,
                openai_project=request.deps.openai_project,
                selfhosted_models=await _selfhosted_template_models(
                    request, source, capability_preview
                ),
            )
            if str(row.get("profile")) not in operator_profiles
        ),
    ]
    private = (
        request.admission.private_dm_id is not None
        or request.admission.slack_turn_context_id is not None
    )
    origin = request.admission.origin_channel_id
    if (
        (private and not carries_caller_resources(request, capability_preview))
        # An agent's own (channel-less) preview reads its wildcard templates only.
        or origin is None
        and not capability_preview
        or not capability_preview
        and (revision is None or not serves_source(request.admission))
    ):
        return source
    try:
        selected = [
            row
            for row in rows
            if origin is not None
            and row.get("source_capabilities") is not None
            and row.get("platform") == request.platform
            and row.get("channel_id") == request.admission.origin_channel_id
            and (
                capability_preview
                or revision is not None
                and row.get("channel_id") == revision.channel.channel_id
                and row.get("profile") == revision.profile
            )
            and row.get("tenant_id") == str(source.tenant_id)
            and row.get("account_id") == request.scope.account_id
            and row.get("source_agent_id") == str(source.agent_id)
            and source.source is not None
            and row.get("source_agent_version") == source.source.revision.local
        ]
        templates = [
            (row, model)
            for row in rows
            if row.get("root_materialization") is True
            and row.get("template_capabilities") == "mcp"
            and row.get("tenant_id") == str(source.tenant_id)
            and row.get("platform") in (request.platform, _WILDCARD)
            and (
                row.get("channel_id") == _WILDCARD
                or origin is not None
                and row.get("channel_id") == origin
            )
            and row.get("account_id") in (request.scope.account_id, _WILDCARD)
            and (
                capability_preview
                or revision is not None
                and row.get("profile") == revision.profile
            )
            for model in _grant_models(row)
            if capability_preview or revision is not None and model == revision.model
        ]
        if not selected and not templates:
            return source
        spec, scope = source.effective_spec, source.resource_scope
        if spec is None or scope is None or scope != request.scope:
            raise ValueError("missing captured source")
        loop_record = _loop_record(source)
        if (loop_record or _host_supplies_tools(source)) and (
            request.deps.mcp.public_url is not None
        ):
            from daimon.core.defaults.owned import host_tools_spec

            spec = host_tools_spec(
                spec,
                str(request.deps.mcp.public_url),
                tool_safety=request.deps.tool_safety,
                asks_before_publishing=bool(source.asks_before_publishing),
                daimon_mounted=loop_record,
            )
        isolated = not request.admission.toolset.daimon_tools
        contained = request.admission.contained
        private_fire = dm_private_run.get()
        if isolated or contained is not None:
            # A contained run's names were decided when it was prepared, whatever the setup says.
            spec = _with_fixed_toolset(spec)
        pin = source_preservation_pin(source)
        represented: list[SourceRepresentation] = []
        candidates: list[tuple[dict[str, JsonValue], SourceCapabilities | _TemplateInputs]] = []
        for row in selected:
            candidates.append((row, SourceCapabilities.model_validate(row["source_capabilities"])))
        for row, model in templates:
            candidates.append(
                (
                    row,
                    _TemplateInputs(
                        source_pin=pin,
                        model=ModelRef(
                            provider=get_profile(str(row.get("profile"))).provider, id=model
                        ),
                    ),
                )
            )
        # Every candidate shares one source: read its catalogue and measure its
        # skills once, not once per model the preview offers.
        reader = (request.admission.account_id, source.agent_id)
        source_catalogue = (request.tools_read or {}).get(reader)
        measured: tuple[tuple[SkillRef, ...], dict[tuple[str, str], SkillSizeRow]] | None = None
        env_refs = (
            tuple(
                requirement.credential_ref
                for requirement in source.resource_requirements
                if requirement.id.startswith(ENV_REQUIREMENT_PREFIX) and requirement.credential_ref
            )
            if carries_keys(request)
            else ()
        )
        for row, inputs in candidates:
            template = isinstance(inputs, _TemplateInputs)
            profile_id = row.get("profile")
            if not isinstance(profile_id, str):
                raise ValueError("missing representation profile")
            profile = get_profile(profile_id)
            if (
                not source_pin_matches(source, inputs.source_pin)
                or profile.provider != inputs.model.provider
                # A template carries no pinned skill of the operator's to digest.
                or not template
                and profile.skill_digest not in ("version", "content")
                or not template
                and row.get("platform") != request.platform
                or not template
                and row.get("channel_id") != request.admission.origin_channel_id
                and row.get("channel_id")
                != (
                    request.admission.backend_revision.channel.channel_id
                    if request.admission.backend_revision
                    else None
                )
            ):
                raise ValueError("representation differs from captured source")
            if inputs.environment is not None and (
                not profile.implicit_execution
                or source.environment is None
                or inputs.environment != source.environment.spec
                or inputs.environment.native_config is not None
                or inputs.environment.execution != "hosted"
                or inputs.environment.network is None
                or inputs.environment.packages is None
            ):
                raise ValueError("environment representation differs from captured policy")
            if request.deps.mcp.public_url is None or request.deps.mcp.jwt_secret is None:
                raise ValueError("MCP catalogue requires the captured caller")
            if source_catalogue is None:
                # Use the runtime's registered chat-execution authority, never the
                # restricted external-agent key (which sees a different catalogue).
                # This preview credential is revoked before returning and never
                # exposed to a provider; the ACK owner mints the runtime credential.
                mark("capabilities")
                now = request.now()
                secret = request.deps.mcp.jwt_secret.get_secret_value().encode()
                async with request.deps.sessionmaker.begin() as db:
                    catalogue_token = await mint_agent_mcp_token(
                        db,
                        account_id=request.admission.account_id,
                        tenant_id=source.tenant_id,
                        agent_id=source.agent_id,
                        label="source-catalogue",
                        secret=secret,
                        now=now,
                        ttl_days=PINNED_CHAT_TOKEN_MAX_TTL_S / 86400,  # pyright: ignore[reportArgumentType]
                        chat_execution=True,
                        surface="provider_turn",
                        isolated=isolated,
                    )
                try:
                    await validate_agent_mcp_token(
                        request.deps.sessionmaker,
                        settings=request.deps.settings,
                        token=catalogue_token,
                        secret=secret,
                        scope=caller_scope(request),
                        agent_id=source.agent_id,
                        now=now,
                        chat_execution=True,
                        max_ttl_s=PINNED_CHAT_TOKEN_MAX_TTL_S,
                    )
                    source_catalogue = await list_mcp_tools(
                        str(request.deps.mcp.public_url), catalogue_token
                    )
                    if request.tools_read is not None:
                        request.tools_read[reader] = source_catalogue
                finally:
                    async with request.deps.sessionmaker.begin() as db:
                        await revoke_mcp_token(
                            db, jti=token_jti(catalogue_token), now=request.now()
                        )
                    mark("catalogue")
            catalogue = source_catalogue
            allowed = next(
                (
                    server.tool_policy.get("allowed_tools")
                    for server in spec.mcp_servers or ()
                    if server.name == DAIMON_SERVER_NAME
                ),
                None,
            )
            if allowed is not None:
                if not isinstance(allowed, list) or any(
                    not isinstance(name, str) for name in allowed
                ):
                    raise ValueError("invalid source MCP allowlist")
                if frozenset(allowed) != catalogue:
                    raise ValueError("source MCP allowlist differs from complete server catalogue")
                catalogue = frozenset(cast(list[str], allowed))
            if template:
                # A template carries no operator list: the live catalogue is the source's.
                inputs = _TemplateInputs(
                    source_pin=inputs.source_pin,
                    model=inputs.model,
                    mcp_tools=tuple(sorted(catalogue)),
                )
            pinned = frozenset(inputs.mcp_tools)
            # An operator pins the whole catalogue; an isolated agent's credential lists less.
            if (pinned & catalogue if isolated else pinned) != catalogue:
                raise ValueError("MCP representation must preserve the exact source catalogue")
            # A user's own connectors can't come along: each is a named loss, and
            # the Daimon MCP server is represented without them.
            connectors = frozenset(
                server.name
                for server in spec.mcp_servers or ()
                if server.name != DAIMON_SERVER_NAME
            )
            if any(_CONNECTOR_NAME.fullmatch(name) is None for name in connectors):
                # No named loss can spell it: represent nothing, so MCP drops whole.
                raise ValueError("unrepresentable connector name")
            connector_losses = tuple(f"mcp_server:{name}" for name in sorted(connectors))
            tools = tuple(
                tool
                for tool in spec.tools or ()
                if not (tool.kind == "mcp_toolset" and tool.name in connectors)
            )
            permissions: dict[str, Literal["auto", "ask", "disabled"]] = {
                name: "auto" for name in catalogue
            }
            toolset_config: MCPToolset | None = None
            for extension in spec.extensions or ():
                if extension.namespace == AGENT_TOOLS_NAMESPACE:
                    native = agent_tools(extension)
                    mcps = [
                        tool
                        for tool in native.tools
                        if isinstance(tool, MCPToolset) and tool.mcp_server_name not in connectors
                    ]
                    if len(mcps) != 1 or mcps[0].mcp_server_name != DAIMON_SERVER_NAME:
                        raise ValueError(_UNREPRESENTED_MCP)
                    # An agent names tools that are gone, or that this person or place is not
                    # shown, and Daimon's gating names each gated tool: one the catalogue
                    # lacks is left out, and the rest stands.
                    permissions = mcp_permissions(mcps[0], catalogue)
                    toolset_config = mcps[0]
                    # A contained run's names are its policy's, and a chat's catalogue lacks some.
                    if contained is None and (unlisted := unlisted_mcp_tools(mcps[0], catalogue)):
                        log.info(
                            "source_capture.unlisted_tools_left_out",
                            tenant_id=str(source.tenant_id),
                            agent_id=str(source.agent_id),
                            names=unlisted,
                        )
                    tools = (
                        *AgentToolsConfig(
                            tools=[
                                tool for tool in native.tools if not isinstance(tool, MCPToolset)
                            ]
                        ).intent(exact=True),
                        ToolSpec(name=DAIMON_SERVER_NAME, kind="mcp_toolset"),
                    )
            if not any(
                tool.kind == "mcp_toolset"
                and tool.name == DAIMON_SERVER_NAME
                and tool.permission == "auto"
                for tool in tools
            ):
                raise ValueError("source has no enabled daimon-mcp toolset")
            # Gemini has no MCP approval step, and an OpenAI agent cannot choose
            # which MCP tools raise one, so Daimon posts the card for each gated call
            # while the host call gate is on for this platform. Otherwise a gated tool
            # stays unavailable (the server refuses it for provider-turn credentials).
            from daimon.core.features.snapshot import deployment_on_everywhere
            from daimon.core.tool_safety import confirmation_gated_tools

            settings = request.deps.settings
            gated = confirmation_gated_tools() | (
                {"artifact_publish"} if source.asks_before_publishing else set[str]()
            )
            carded = frozenset[str]()
            # The catalogue lists every tool (`_lists_everything`); a feature Off here leaves
            # its tools out of a template's allowlist, as a Claude session's toolset does. A
            # pinned install keeps its exact allowlist; the server refuses them on call.
            # A built-in a place switched off leaves this reply, as on Claude.
            off = {name for name, on in request.admission.toolset.builtins.items() if not on}
            if off & _EXECUTION_TOOLS:
                off |= _EXECUTION_TOOLS
            toolset = request.admission.toolset
            hidden = (
                toolset.hidden_daimon_tools | (off & {WEB_FETCH_TOOL})
                if template
                else frozenset[str]()
            )
            if isolated:
                hidden = hidden | (catalogue - toolset.isolated_tools)
            if asks_before_gated_calls(profile.provider, settings, request):
                carded |= gated
            permissions = {
                # A carded tool runs (Daimon posts its card) unless the agent
                # turned it off, which stays a named loss as before.
                name: (
                    "disabled"
                    if name in hidden
                    else "auto"
                    if name in carded and permission != "disabled"
                    else "ask"
                    if name in gated
                    else permission
                )
                for name, permission in permissions.items()
            }
            if contained is not None:
                # Decided already, those its agent asks a person about first included.
                permissions = dict.fromkeys(sorted(contained.daimon_tools), "auto")
            # With nothing left to run, such a reply mounts no Daimon server.
            serves = any(permission == "auto" for permission in permissions.values())
            if not serves and not isolated and contained is None and not private_fire:
                raise ValueError("source has no automatically executable MCP tools")
            # URL fetching has no native hosted-Agents tool. Keep the exact
            # source capability visible as a declared loss instead of silently
            # treating shell HTTP execution as the provider's fetch tool.
            # Daimon's own `web_fetch` (`daimon.core.host_web_fetch`) carries it when listed.
            host_fetch = permissions.get(WEB_FETCH_TOOL) == "auto"
            own_tools = tuple(
                tool
                for tool in tools
                if tool.kind != "mcp_toolset" and not (tool.kind == "builtin" and tool.name in off)
            )
            unavailable_builtin_tools = (
                ("builtin_tool:web_fetch",)
                if profile.provider == PERSISTENT_WORKSPACE.provider
                and not host_fetch
                and any(tool.kind == "builtin" and tool.name == "web_fetch" for tool in own_tools)
                else ()
            )
            template_losses: tuple[str, ...] = ()
            # A template's custom and channel skills, where its provider installs them.
            carried: tuple[SkillRef, ...] = ()
            if template:
                # A template maps the source's execution tools to the provider's own
                # (OpenAI bash in its hosted environment, Gemini code_execution): both
                # are billed as tokens and container time already measured, never per
                # call. Web search maps to the provider's search, metered per search;
                # one that must ask first, and web_fetch, stay named losses. Custom skills
                # go per session where the profile installs them, else a whole named loss.
                web = tuple(
                    tool
                    for tool in own_tools
                    if tool.kind == "builtin"
                    and (
                        tool.name in _WEB_TOOLS
                        or (tool.name == "web_search" and tool.permission != "auto")
                    )
                )
                unavailable_builtin_tools = tuple(
                    f"builtin_tool:{tool.name}"
                    for tool in sorted(web, key=lambda t: t.name)
                    if not (host_fetch and tool.name == WEB_FETCH_TOOL)
                )
                try:
                    mapped_tools = (
                        represented_execution_tools(
                            profile, tuple(tool for tool in own_tools if tool not in web)
                        )
                        if own_tools
                        else ()
                    )
                except InvalidConfig:
                    # Tools it can't map (custom tools, a partial toolset) go whole.
                    mapped_tools, unavailable_builtin_tools = (), ()
                    template_losses = ("tools",)
                # A contained run installs none: its loader's grant is all it has and is told of
                # (`contained_skills`).
                own_skills = spec if contained is None else spec.model_copy(update={"skills": ()})
                carried = carried_skills(own_skills)
                built_ins = tuple(s.id for s in own_skills.skills or () if is_builtin_skill(s))
                if (carried or built_ins) and not attaches_session_skills(profile):
                    template_losses, carried = ("skills", *template_losses), ()
                elif built_ins:
                    # Anthropic's built-ins have no bytes to carry: their open copies go
                    # instead, and one with no copy is a named loss.
                    copies, missing = await open_skills(
                        request.deps.sessionmaker, source.tenant_id, built_ins
                    )
                    carried = (*carried, *copies)
                    template_losses = (*template_losses, *missing)
            else:
                mapped_tools = represented_execution_tools(
                    profile,
                    tuple(
                        tool
                        for tool in own_tools
                        if not (
                            (unavailable_builtin_tools or host_fetch)
                            and tool.kind == "builtin"
                            and tool.name == WEB_FETCH_TOOL
                        )
                    ),
                )
            if any(
                tool.kind == "mcp_toolset"
                and (tool.name != DAIMON_SERVER_NAME or tool.permission != "auto")
                for tool in tools
            ):
                raise ValueError(_UNREPRESENTED_MCP)
            reference = f"caller-mcp:{source.tenant_id}:{scope.account_id}:{source.agent_id}"
            servers = tuple(s for s in spec.mcp_servers or () if s.name not in connectors)
            if not servers:
                # The composer supplies this caller-bound capability even when
                # it is absent from the persistent source agent definition.
                servers = (
                    MCPConnection(name=DAIMON_SERVER_NAME, url=str(request.deps.mcp.public_url)),
                )
            if (
                len(servers) != 1
                or servers[0].name != DAIMON_SERVER_NAME
                or servers[0].transport != "streamable_http"
                or servers[0].url.rstrip("/") != str(request.deps.mcp.public_url).rstrip("/")
                or not any(
                    binding.credential_ref == reference
                    and _mcp_credential_servers(source, binding) == frozenset({DAIMON_SERVER_NAME})
                    for binding in source.resource_requirements
                )
                or servers[0].credential_ref not in (None, reference)
            ):
                raise ValueError("MCP representation requires its original caller authority")
            if set(servers[0].tool_policy) - {"allowed_tools"}:
                raise ValueError("unrepresented MCP tool policy")
            allowed = servers[0].tool_policy.get("allowed_tools")
            if allowed is not None and (
                not isinstance(allowed, list)
                or len(allowed) != len(inputs.mcp_tools)
                or set(inputs.mcp_tools) != set(allowed)
            ):
                raise ValueError("MCP representation expands the source allowlist")
            # An agent cannot choose which hosted MCP tools ask for approval, so
            # a tool still asking here (no card for it) stays out of the allowlist
            # as a per-tool loss. Never convert `ask` into `auto` or drop siblings.
            unavailable_mcp_tools = tuple(
                f"mcp_tool:{DAIMON_SERVER_NAME}:{name}"
                for name, permission in sorted(permissions.items())
                if permission == "ask"
            )
            # A workflow step's credential also lists its step tools by name
            # (`search_transform`; held: `mcp_hold.HELD_STEP_TOOLS`), but the source
            # catalogue was minted without the run: the provider's allowlist must carry
            # them or the step cannot finish.
            step_tools = (
                step_tools_for(request.admission.hold) - hidden
                if isinstance(current_execution.get(), WorkflowExecution) and not isolated
                else frozenset[str]()
            )
            # A routine's run or a step is listed tools no chat is, and has them as its agent
            # sets them. A held or isolated run's credential opens none but a window.
            offered = run_only_tools(
                in_routine_run=current_routine_fire() is not None,
                in_workflow_step=isinstance(current_execution.get(), WorkflowExecution),
            )
            if not session_reads_windows(
                "routine", platform=request.platform, hold=request.admission.hold
            ):
                offered -= ROOM_WINDOW_TOOLS
            if request.admission.hold is not None or isolated:
                offered &= ROOM_WINDOW_TOOLS
            step_tools |= _own_run_tools(toolset_config, inputs.mcp_tools, offered) - hidden
            added = step_tools - set(inputs.mcp_tools)
            if contained is not None:
                # Its credential lists its own tools by name (`private_run_policy`), not the
                # search pair a chat's catalogue holds.
                added = contained.daimon_tools
            running = [name for name in inputs.mcp_tools if permissions.get(name) == "auto"]
            connection = servers[0].model_copy(
                update={
                    "credential_ref": reference,
                    "tool_policy": {"allowed_tools": [*running, *sorted(added - set(running))]},
                }
            )
            relay_on = (
                serves
                and settings is not None
                and deployment_on_everywhere(
                    settings, "mcp_connector_relay", request.answers_on or (request.platform,)
                )
            )
            over_limit: list[str] = []
            dialled = frozenset[str]()
            if request.admission.contained is not None and settings is not None:
                from daimon.core.signed_server_access import dialled_servers
                from daimon.core.stores.tenants import get_tenant

                async with request.deps.sessionmaker() as session:
                    tenant = await get_tenant(session, source.tenant_id)
                assert tenant is not None, "a turn runs in a workspace"
                dialled = await dialled_servers(
                    request.deps.sessionmaker,
                    request.deps.anthropic,
                    settings,
                    spec,
                    tenant_id=source.tenant_id,
                    workspace=f"{tenant.platform}:{tenant.external_id}",
                    agent_id=source.agent_id,
                    # As the turn's record names it.
                    agent_name=request.admission.config.agent_name or request.admission.agent.name,
                    thread_id=request.thread_id,
                    public_url=str(request.deps.mcp.public_url),
                )
            relayed = relayed_connectors(
                spec,
                connection,
                provider=profile.provider,
                relay_on=relay_on,
                public_url=str(request.deps.mcp.public_url),
                on_over_limit=over_limit.extend,
                contained=request.admission.contained,
                dialled=dialled,
            )
            if over_limit and not capability_preview:
                log.warning(
                    "connector_relay.names_over_limit",
                    tenant_id=str(source.tenant_id),
                    agent_id=str(source.agent_id),
                    count=len(over_limit),
                    names=over_limit,
                )
            mounted = {f"mcp_server:{server.name}" for server in relayed}
            connector_losses = tuple(c for c in connector_losses if c not in mounted)
            # The provider's built-in skills (docx, pptx, ...) have no bytes to
            # carry and run only there; a template carries open ones instead.
            portable = tuple(
                s for s in spec.skills or () if s.source in (None, "custom") and not template
            )
            if {item.source.id for item in inputs.skills} != {s.id for s in portable}:
                raise ValueError("skill representation is incomplete")
            unresolved = tuple(s for s in portable if s.version in (None, "latest"))
            latest: dict[str, str] = {}
            if unresolved:
                # Grant reads only for ids captured from this actual source.
                # A scoped catalogue walk deliberately hides custom skills.
                backend = managed_agents(
                    request.deps.anthropic,
                    scope=scope,
                    resources=frozenset(("skill", s.id) for s in unresolved),
                )

                async def resolve_latest(
                    attached: SkillRef, selected: ManagedAgents = backend
                ) -> tuple[str, str]:
                    record = await legacy_call(selected.skills.retrieve(scope, attached.id))
                    pin = record.latest_version
                    if (
                        record.id != attached.id
                        or record.source != attached.source
                        or pin is None
                        or pin.id != attached.id
                        or pin.version in (None, "latest")
                    ):
                        raise ValueError("source skill has no concrete current version")
                    assert pin.version is not None
                    return attached.id, pin.version

                latest = dict(await asyncio.gather(*(resolve_latest(s) for s in unresolved)))

            async def verify_skill(
                item: SourceSkillMapping,
                versions: Mapping[str, str] = latest,
                pinned: Profile = profile,
            ) -> None:
                attached = next(s for s in spec.skills or () if s.id == item.source.id)
                version = (
                    versions.get(attached.id)
                    if attached.version in (None, "latest")
                    else attached.version
                )
                if (
                    not isinstance(version, str)
                    or version != item.source.version
                    or item.source.source != attached.source
                ):
                    raise ValueError("source skill version changed")
                original_files = retained_archive_files(
                    await download_skill_version(
                        request.deps.anthropic,
                        skill_id=item.source.id,
                        version=version,
                        scope=scope,
                    )
                )
                retained = retained_archive_files(item.archive.read_bytes())
                if original_files != retained:
                    raise ValueError("represented skill bytes changed")
                canonical = SkillUpload(
                    files=tuple(
                        SkillUploadFile(path=path, content=body)
                        for path, body in sorted(retained.items())
                    )
                )
                from mux.drivers.openai import bundle_digest

                # The digest the target driver pinned: a content pin is of the bytes the
                # OpenAI driver uploads (`plain_bundle`); a version pin, of the source bytes.
                digest = (
                    bundle_digest(canonical)
                    if pinned.skill_digest == "content"
                    else request_digest(canonical.model_dump(mode="json"))
                )
                if digest != item.target.digest:
                    raise ValueError("target skill digest differs from source bytes")

            await asyncio.gather(*(verify_skill(item) for item in inputs.skills))
            # A template's sandbox is set up as the source's environment, as far as
            # the provider can recreate it (`finer_drops.kept_environment`). An
            # operator's own OpenAI environment (`environment_id`) serves as it is.
            kept = (
                kept_environment(profile.profile_id, source.environment.spec)
                if template
                and mapped_tools
                and source.environment is not None
                and row.get("environment_id") is None
                else None
            )
            session_skills: tuple[SkillRef, ...] = ()
            names: dict[str, str] = {}
            if carried:
                # Measured here, uploaded by the turn: a preview never writes to the provider.
                if measured is None:
                    measured = await measure_carried_skills(
                        request.deps.sessionmaker,
                        request.deps.anthropic,
                        scope=scope,
                        tenant_id=source.tenant_id,
                        carried=carried,
                        record=source.source,
                        manifests=profile.skill_upload_limits is not None,
                    )
                pins, sizes = measured
                # Unmeasured or over the limits: that skill alone is a named loss.
                session_skills = fitting_skills(
                    profile, pins, sizes, reserved=environment_inline_bytes(profile, kept)
                )
                template_losses = (*template_losses, *skill_losses(pins, session_skills))
                names = skill_names(sizes)
            target = AgentSpec(
                name=spec.name,
                description=kept_description(spec, inputs.model),
                model=inputs.model,
                system=spec.system,
                metadata=spec.metadata,
                tools=mapped_tools,
                skills=tuple(item.target for item in inputs.skills),
                mcp_servers=(connection, *relayed) if serves else (),
            )
            # The agent's keys go as a file in the provider's sandbox (`provider_env`).
            keys = (
                env_refs
                if profile.provider in (PERSISTENT_WORKSPACE.provider, INLINE_REUSE.provider)
                else ()
            )
            represented.append(
                SourceRepresentation(
                    source_pin=pin,
                    target=target,
                    credential_refs=(reference, *keys),
                    unavailable_mcp_tools=unavailable_mcp_tools,
                    carded_publish_tools=asks_before_gated_calls(
                        profile.provider, settings, request
                    ),
                    unavailable_builtin_tools=unavailable_builtin_tools,
                    environment=kept if template else inputs.environment,
                    unavailable_capabilities=(*template_losses, *connector_losses),
                    session_skills=session_skills,
                    skill_names=names,
                    provider_execution=template and bool(mapped_tools),
                    over_limit_connectors=tuple(over_limit),
                )
            )
        if len({item.target.model.model_dump_json() for item in represented}) != len(represented):
            raise ValueError("ambiguous source representation")
        return source.model_copy(update={"representations": tuple(represented)})
    except (OSError, ValueError, DaimonError, MuxError, AnthropicError, SQLAlchemyError) as error:
        # Representations are optional capture evidence, never a new failure
        # mode for native callers. Full deployments require
        # this evidence independently and refuse before any provider exposure.
        # Said once here, though: without it the agent silently loses its MCP
        # on the new provider (J2's Argon preview). Only our own fixed
        # sentences and code labels are logged, never a provider's or a validator's text.
        from daimon.core.channel_backend import (
            backend_refusal_causes,
            exception_labels,
            transient_failure,
        )
        from daimon.core.errors import TurnError

        # A blip (a timeout, a lost connection, a 5xx or 429) proves no loss: the
        # caller retries rather than confirm or run without MCP, tools and skills.
        busy = TurnError(kind="upstream", cause=error)
        busy.__cause__ = error
        if transient_failure(busy):
            raise busy from error
        reason = _own_sentence(error)
        _skip_log(revision, reason)(
            "source_capture.representation_skipped",
            error=type(error).__name__,
            reason=reason,
            site=exception_labels(error).get("frame"),
            tenant_id=str(source.tenant_id),
            agent_id=str(source.agent_id),
            profile=revision.profile if revision is not None else None,
            model=revision.model if revision is not None else None,
            capability_preview=capability_preview,
            causes=backend_refusal_causes(error),
        )
        return source


def _own_run_tools(
    toolset: MCPToolset | None, listed: Collection[str], offered: frozenset[str]
) -> frozenset[str]:
    """Which of the tools its run alone is `offered` (`run_only_tools`) an agent has, from its
    own setting of each.

    One it names is given when it runs unasked: nobody is there to ask. A window tool it does
    not name comes with its other room readers, as on Claude (`_with_windows`), unless its
    toolset turns tools on by default and asks for each. `listed` are the tools its chat has."""
    from mux.drivers.anthropic import mcp_tool_setting

    if toolset is None:
        return offered & ROOM_WINDOW_TOOLS if list_reads_rooms(listed) else frozenset()
    named = {c.name: mcp_tool_setting(toolset, c.name) for c in toolset.configs or ()}
    on = {name for name, setting in named.items() if setting != "disabled"}
    asks = False
    if (default := toolset.default_config) is not None and default.enabled is not False:
        on |= frozenset(listed)
        asks = default.permission_policy is not None and (
            default.permission_policy.type == "always_ask"
        )
    given = {name for name, own in named.items() if own == "auto"}
    if list_reads_rooms(on) and not asks:
        given |= ROOM_WINDOW_TOOLS - named.keys()
    return offered & given


def _skip_log(revision: ConfigRevision | None, reason: str | None) -> Callable[..., object]:
    """How loudly a skipped representation is said. A self-hosted reply carries Daimon's
    tools through its own path, so an agent with no Daimon toolset to represent is the
    usual case there, not a loss."""
    quiet = revision is not None and revision.profile == LOOP.profile_id
    return log.debug if quiet and reason == _UNREPRESENTED_MCP else log.warning


def _own_sentence(error: BaseException) -> str | None:
    """The fixed sentence of a ValueError raised by the capture, its nested
    helpers or the reading of the agent's own tool list, else None.

    Anything raised deeper (a catalogue read, a validator) may carry content.
    """
    frame = error.__traceback__
    while frame is not None and frame.tb_next is not None:
        frame = frame.tb_next
    if type(error) is not ValueError or frame is None:
        return None
    from mux.drivers.anthropic import mcp_permissions

    if frame.tb_frame.f_code not in _OWN_CODE | {mcp_permissions.__code__}:
        return None
    return str(error)


def _own_code(code: CodeType) -> frozenset[CodeType]:
    nested = (c for c in code.co_consts if isinstance(c, CodeType))
    return frozenset({code}).union(*(_own_code(c) for c in nested))


_OWN_CODE: Final = _own_code(_capture_source_capabilities.__code__)


def source_instructions_preserved(required: str | None, system: str | None) -> bool:
    """Retained source text is an exact prefix, with a paragraph boundary."""
    return (
        required is None
        or system is not None
        and (system == required or system.startswith(required + "\n\n"))
    )


def unavailable_line(drops: Sequence[str], names: Mapping[str, str] | None = None) -> str:
    """The agent's own line of what its copy lacks: a skill by its name, never its id."""
    from daimon.core.confirmation import agent_loss_word

    words = (
        f"skill:{(names or {}).get(d.removeprefix('skill:'), d.removeprefix('skill:'))}"
        if d.startswith("skill:")
        else agent_loss_word(d)
        for d in drops
    )
    return "Unavailable capabilities: " + ", ".join(words) + "."


def compose_source_instructions(
    required: str | None, system: str | None, *, deduplicate_prefix: bool = False
) -> str:
    """Preserve the source prefix once, retaining the target's remaining paragraphs."""
    if source_instructions_preserved(required, system):
        return system or ""
    assert required is not None
    if not deduplicate_prefix:
        return required + ("\n\n" + system if system else "")
    suffix = (system or "").split("\n\n") if system else []
    common = 0
    for left, right in zip(required.split("\n\n"), suffix, strict=False):
        if left != right:
            break
        common += 1
    rest = "\n\n".join(suffix[common:])
    return required + ("\n\n" + rest if rest else "")


def _source_extension_obligation(
    extension: ExtensionConfig,
    *,
    native_target: AgentSpec | None = None,
    foreign_target: bool = False,
    target_effort: Effort | None = None,
) -> tuple[Literal["fast_mode", "inference_region", "effort_setting", "source_definition"], ...]:
    """What the source's extension needs the target to carry; empty when it carries all."""
    if extension.version != 1:
        return ("source_definition",)
    if extension.namespace == MODEL_CONFIG_NAMESPACE:
        from mux.drivers.anthropic import AgentModelConfig

        try:
            native = AgentModelConfig.model_validate(dict(extension.value))
        except ValueError:
            return ("source_definition",)
        if native_target is not None and extension in (native_target.extensions or ()):
            model_id = native.model if isinstance(native.model, str) else native.model.id
            if model_id != native_target.model.id:
                return ("source_definition",)
            profile = get_profile(backend_profile(native_target.model.provider))
            if any(
                offered.namespace == extension.namespace and offered.version == extension.version
                for offered in profile.extensions
            ):
                # The owning native compiler emits the complete unchanged model object.
                return ()
        model = extension.value.get("model")
        if isinstance(model, dict):
            # Unset fields and Claude's defaults (as the panel saves them) are no loss.
            model = {
                key: value
                for key, value in model.items()
                if (value.get("type") if isinstance(value, dict) else value)
                not in (None, {"speed": "standard", "effort": "high"}.get(key))
            }
            if not foreign_target:
                return (
                    ()
                    if set(model) <= {"id", "speed"} and model.get("speed") is None
                    else ("source_definition",)
                )
            # Each lost control is named on its own; an effort the target carries is no loss.
            return (
                *(("fast_mode",) if model.get("speed") is not None else ()),
                *(("inference_region",) if model.get("inference_geo") is not None else ()),
                *(("effort_setting",) if model.get("effort") and target_effort is None else ()),
            )
        return ("source_definition",)
    if (
        extension.namespace == MULTIAGENT_NAMESPACE
        and extension.value == {"clear": True}
        or extension.namespace == AGENT_CREATE_NULLS_NAMESPACE
    ):
        return ()
    return ("source_definition",)


def source_translations(source: BackendAgent, profile_id: str) -> tuple[Capability, ...]:
    """What the host runs for `source` on `profile_id` in place of a native feature.

    A `[self]` roster on a provider without multiagent runs as self-helpers
    (`daimon.core.self_helpers`): recorded as translated, never as a loss.
    """
    spec = source.effective_spec
    if (
        spec is None
        or source.source is None
        or profile_id == backend_profile(spec.model.provider)
        or not translates_self_roster(profile_id)
    ):
        return ()
    own_id = source.source.ref.id
    if any(self_roster_extension(item, own_id) for item in spec.extensions or ()):
        return (MULTIAGENT,)
    return ()


def _mcp_credential_servers(source: BackendAgent, binding: ResourceBinding) -> frozenset[str]:
    """Pair only owner-projected credentials with their MCP capability."""
    if (
        binding.kind != "credential"
        or binding.credential_ref is None
        or binding.native is not None
        or binding.resource is not None
        or binding.target_path is not None
    ):
        return frozenset()
    paired: set[str] = (
        {
            server.name
            for server in source.effective_spec.mcp_servers or ()
            if server.credential_ref == binding.credential_ref
        }
        if source.effective_spec is not None
        else set()
    )
    if source.resource_scope is not None and binding.id == binding.credential_ref:
        caller = (
            f"caller-mcp:{source.tenant_id}:{source.resource_scope.account_id}:{source.agent_id}"
        )
        if binding.id == caller:
            paired.add(DAIMON_SERVER_NAME)
        elif binding.id.startswith(caller + ":slack-turn:"):
            try:
                UUID(binding.id.removeprefix(caller + ":slack-turn:"))
            except ValueError:
                pass
            else:
                paired.add(DAIMON_SERVER_NAME)
    return frozenset(paired)


def memory_mount_retained(source: BackendAgent, resources: tuple[ResourceBinding, ...]) -> bool:
    """Whether `resources` carry the agent's memory store exactly as its sessions mount
    it: the store is the only resource, in the agent's own resource scope, with a
    settled read/write posture. Only then can that store go where the resources go."""
    from daimon.core.memory_resource import memory_mount

    if len(resources) != 1 or source.memory_store_id is None:
        return False
    native, ref = resources[0].native, resources[0].resource
    return (
        source.source is not None
        and source.resource_scope is not None
        and source.memory_read_only is not None
        and ref is not None
        and ref.provider == source.source.ref.provider
        and ref.kind == "memory_store"
        and ref.id == source.memory_store_id
        and (ref.tenant_id, ref.account_id)
        == (source.resource_scope.tenant_id, source.resource_scope.account_id)
        and native is not None
        and (native.namespace, native.version) == (SESSION_RESOURCE_CREATE_NAMESPACE, 1)
        and native.value
        in (
            {"resource": memory_mount(source.memory_store_id, read_only=True)},
            {"resource": memory_mount(source.memory_store_id, read_only=source.memory_read_only)},
        )
    )


def host_memory_represented(target: AgentSpec | None) -> bool:
    """Whether an OpenAI, Gemini or self-hosted target reaches memory through Daimon's own
    memory tools (`daimon.core.host_memory`), all executable. A self-hosted turn's stores
    are Daimon's own, apart from the source's (`tests/parity`)."""
    from daimon.core.host_memory import HOST_MEMORY_TOOLS

    if target is None or target.model.provider not in OWNED_PROVIDERS:
        return False
    allowed = next(
        (
            server.tool_policy.get("allowed_tools")
            for server in target.mcp_servers or ()
            if server.name == DAIMON_SERVER_NAME
        ),
        None,
    )
    return isinstance(allowed, list) and set(HOST_MEMORY_TOOLS) <= set(cast(list[str], allowed))


def held_publish_tools_stopped(
    source: BackendAgent, target: AgentSpec | None, represented: SourceRepresentation | None
) -> bool:
    """The provider has caller-bound Daimon tools and cards publishing calls."""
    if source.asks_before_publishing is not True or target is None or represented is None:
        return False
    if target.model.provider not in (PERSISTENT_WORKSPACE.provider, INLINE_REUSE.provider):
        return False
    own = [server for server in target.mcp_servers or () if server.name == DAIMON_SERVER_NAME]
    if len(own) != 1 or not represented.carded_publish_tools:
        return False
    server = own[0]
    allowed = server.tool_policy.get("allowed_tools")
    return (
        bool(server.credential_ref)
        and server.credential_ref in represented.credential_refs
        and isinstance(allowed, list)
        and bool(allowed)
        and all(isinstance(name, str) for name in allowed)
    )


def classify_source_obligations(
    source: BackendAgent,
    target: AgentSpec | None,
    *,
    environment: EnvironmentSpec | None,
    resources: tuple[ResourceBinding, ...] = (),
    asks_before_publishing: bool = False,
    retained_agent: ResourceRef | None = None,
    target_effort: Effort | None = None,
) -> frozenset[str]:
    """One source-preservation rule for pre-allocation normalization and preparation."""
    spec = source.effective_spec
    if spec is None:
        return frozenset({"source_definition"})
    drops = target.declared_drops if target is not None else ()
    represented = represented_source(source, target)
    # Existing native sessions retain their agent and composer inputs;
    # this proof never authorizes a newly compiled counterpart.
    native_retained = (
        (retained_agent is not None)
        and source.source is not None
        and retained_agent == source.source.ref
        and retained_agent.kind == "agent"
        and source.source.native is not None
        and source.resource_scope is not None
        and source.source.ref.tenant_id == source.resource_scope.tenant_id
        and str(source.tenant_id) == source.resource_scope.tenant_id
        and source.source.lifecycle == "active"
        and source.source.archived_at is None
        and target == spec
        and retained_agent.provider == spec.model.provider
        and not drops
        and source.environment is not None
        and source.environment.lifecycle == "active"
        and source.environment.archived_at is None
        and environment == source.environment.spec
        and resources == source.resource_requirements
    )
    missing: set[str] = set()
    if represented is not None:
        missing.update(set(represented.unavailable_mcp_tools) - set(drops))
        missing.update(set(represented.unavailable_builtin_tools) - set(drops))
        missing.update(set(represented.unavailable_capabilities) - set(drops))
    if not source_instructions_preserved(spec.system, target.system if target else None):
        missing.add("instructions")
    source_tools = tuple(spec.tools or ())
    from mux.drivers.anthropic import AGENT_TOOLS_NAMESPACE, agent_tools

    translated = (
        source_translations(source, backend_profile(target.model.provider))
        if target is not None
        else ()
    )
    own_id = source.source.ref.id if source.source is not None else None

    for extension in spec.extensions or ():
        if extension.version != 1:
            missing.add("source_definition")
        elif extension.namespace == AGENT_TOOLS_NAMESPACE:
            try:
                native = agent_tools(extension)
            except ValueError:
                missing.update(("source_definition", "tools"))
            else:
                if target is not None and "tools" not in drops:
                    source_tools = native.intent()
                    if extension in (target.extensions or ()):
                        # The native compiler preserves this exact tool payload,
                        # overriding the target's neutral tools.
                        source_tools = tuple(target.tools or ())
                    elif not represented and native.has_unrepresented_toolset():
                        missing.add("tools")
        elif translated and self_roster_extension(extension, own_id):
            continue
        else:
            foreign_target = target is not None and target.model.provider != spec.model.provider
            for obligation in _source_extension_obligation(
                extension,
                native_target=target if not foreign_target else None,
                foreign_target=foreign_target,
                target_effort=target_effort,
            ):
                if not (
                    obligation in FINER_DROPS
                    and (obligation in drops or FINER_DROPS[obligation] in drops)
                ):
                    missing.add(obligation)
    profile = get_profile(backend_profile(spec.model.provider))
    tools_required = bool(
        spec.tools or any(item.value.get("tools") for item in spec.extensions or ())
    )
    if (asks_before_publishing and not held_publish_tools_stopped(source, target, represented)) or (
        tools_required
        and "tools" not in drops
        and (
            target is None
            or not represented
            and (
                native_agent_tools(profile, spec.model_copy(update={"tools": source_tools}))
                != native_agent_tools(profile, target)
            )
        )
    ):
        missing.add("tools")
    if (
        spec.skills
        and "skills" not in drops
        and (target is None or not represented and target.skills != spec.skills)
    ):
        missing.add("skills")
    if (
        spec.mcp_servers
        and "mcp" not in drops
        and (target is None or not represented and target.mcp_servers != spec.mcp_servers)
    ):
        # `mcp` is its own obligation: declaring `tools` alone must never
        # silently discharge it — an excluded mcp toolset requires an
        # explicit `mcp` (and/or `tools`) declaration, never implied.
        missing.add("mcp")
    if source.repository_sources and "repository" not in drops and not native_retained:
        missing.add("repository")
    # Connectors the representation names as lost go with their credentials.
    lost_servers: set[str] = (
        {
            item.removeprefix("mcp_server:")
            for item in represented.unavailable_capabilities
            if item.startswith("mcp_server:")
        }
        if represented is not None
        else set()
    )
    retained_servers = (target.mcp_servers or ()) if target is not None else ()
    # Relayed connectors run on Daimon's turn credential; their own stays with Daimon.
    relayed = {
        server.name
        for server in retained_servers
        if represented is not None
        and server.name != DAIMON_SERVER_NAME
        and relay_key(server.url) == server.name
        and server.credential_ref in represented.credential_refs
    }
    lost_servers |= relayed
    retained_servers = tuple(s for s in retained_servers if s.name not in relayed)
    retained_mcp = {server.name for server in retained_servers}
    retained_credentials = {binding.credential_ref for binding in resources} | {
        server.credential_ref for server in retained_servers
    }
    retained_credentials.discard(None)
    for server in spec.mcp_servers or ():
        if server.credential_ref and not native_retained:
            if represented and server.credential_ref in represented.credential_refs:
                continue
            if server.name in lost_servers:
                continue
            if server.name in retained_mcp or server.credential_ref in retained_credentials:
                missing.add("credentials")
            elif "mcp" not in drops:
                missing.add("mcp")
    if (
        not native_retained
        and "credentials" not in drops
        # An App repository's token is minted per session, never one of the
        # agent's keys: it goes with the repository.
        and any(
            repository.credential_ref
            and not repository.credential_ref.startswith(APP_REPO_CREDENTIAL_PREFIX)
            for repository in source.repository_sources
        )
    ):
        missing.add("credentials")
    # A provider turn's relay routes `github` through a turn's own App tokens.
    github_relayed = target is not None and target.model.provider in (
        PERSISTENT_WORKSPACE.provider,
        INLINE_REUSE.provider,
    )
    for resource in source.resource_requirements:
        if (
            github_relayed
            and resource.kind == "native"
            and resource.id.startswith(APP_SESSION_VAULT_PREFIX)
        ):
            # The App vault's shell tokens stay with the repository; its `github`
            # MCP is relayed (`relayed_connectors`, `github_turn_router`).
            if "repository" not in drops:
                missing.add("repository")
            continue
        if (
            native_retained
            and resource.kind == "credential"
            and resource.credential_ref is not None
            and resource.native is None
            and resource.resource is None
        ):
            continue
        # A credential the representation carries (Daimon's own, the agent's keys file).
        if represented and resource.credential_ref in represented.credential_refs:
            continue
        paired = _mcp_credential_servers(source, resource)
        if paired:
            if paired <= lost_servers:
                continue
            if paired & retained_mcp or resource.credential_ref in retained_credentials:
                missing.add("credentials")
            elif "mcp" in drops:
                continue
            else:
                missing.add("mcp")
                continue
        if resource.target_path is not None and "files" not in drops:
            missing.add("files")
        if (
            resource.kind == "artifact"
            and resource.resource is not None
            and resource.resource.kind == "file"
            and source.resource_scope is not None
            and (resource.resource.tenant_id, resource.resource.account_id)
            == (source.resource_scope.tenant_id, source.resource_scope.account_id)
            and resource.native is None
            and resource.credential_ref is None
            and resource.target_path is not None
        ):
            continue
        # No installed materializer proves credentials or opaque private resources.
        # A declared `credentials` drop discharges a bare credential: the target runs
        # without it, and nothing carries it there.
        if resource.kind != "credential":
            missing.add("source_definition")
        elif "credentials" not in drops:
            missing.add("credentials")
    if (
        (source.memory_required is not False or source.memory_store_id is not None)
        and "memory" not in drops
        and not native_retained
        and not memory_mount_retained(source, resources)
        and not (represented is not None and host_memory_represented(target))
    ):
        missing.add("memory")
    if source.environment is not None and source.environment.spec.native_config is not None:
        from mux.drivers.anthropic import EnvironmentConfig

        try:
            EnvironmentConfig.model_validate(dict(source.environment.spec.native_config.value))
        except ValueError:
            missing.add("source_definition")
    # Removing execution is explicit; retaining a source environment requires
    # its complete canonical policy, which native readback must also verify.
    # Its code runs in the provider's sandbox, set up as the representation's
    # environment; each setting it can't recreate (packages, network, files) is a
    # named loss, covered by a declared `sandbox`.
    sandbox_parts = (
        sandbox_losses(
            source.environment.spec if source.environment is not None else None,
            represented.environment,
        )
        if represented is not None and represented.provider_execution and not resources
        else ("sandbox",)
    )
    if sandbox_parts != ("sandbox",) and "sandbox" not in drops:
        missing.update(set(sandbox_parts) - set(drops))
    if target is None or not (
        native_retained
        or ("sandbox" in drops and environment is None and not resources)
        or sandbox_parts != ("sandbox",)
        or (
            source.environment is not None
            and environment is not None
            and environment == source.environment.spec
            and environment.native_config is None
        )
    ):
        missing.add("environment")
    if spec.model.options:
        missing.add("source_definition")
    return frozenset(missing)


def _host_supplies_tools(source: BackendAgent) -> bool:
    """A Daimon record: it runs its provider's template representation, never its raw spec."""
    return source.source is not None and source.source.ref.id.startswith("dm_agent_")


def _loop_record(source: BackendAgent) -> bool:
    """A record of the self-hosted loop's own: on any of its models it runs as it is."""
    return source.source is not None and keeps_daimon_memory(source.source.ref.id)


def kept_description(spec: AgentSpec, model: ModelRef) -> str | None:
    """The description a target carries: OpenAI agents have no description field, so the driver
    refuses one; no target of theirs carries it."""
    return None if model.provider == PERSISTENT_WORKSPACE.provider else spec.description


def preview_source_drops(
    source: BackendAgent, model: ModelRef, *, effort: Effort | None = None
) -> AgentSpec:
    """Derive explicit losses using the same complete source-preservation rule."""
    from daimon.core.channel_backend import loss_names

    spec = source.effective_spec
    profile = backend_profile(model.provider)
    if (
        spec is None
        or source.source is None
        or source.environment is None
        or source.resource_scope is None
        or source.memory_required is None
        or source.memory_read_only is None
        or source.asks_before_publishing is None
        or model.options
    ):
        raise UnsupportedCapability(("source_context",), profile)
    if model.provider == LOOP.provider and _loop_record(source):
        return spec.model_copy(update={"model": model})
    if profile == backend_profile(spec.model.provider) and not _host_supplies_tools(source):
        target = spec.model_copy(
            update={"model": model, "description": kept_description(spec, model)}
        )
        missing = classify_source_obligations(
            source,
            target,
            environment=source.environment.spec,
            resources=source.resource_requirements,
            retained_agent=source.source.ref,
            asks_before_publishing=source.asks_before_publishing,
            target_effort=effort,
        )
        if missing:
            raise UnsupportedCapability(tuple(sorted(missing)), profile)
        return target
    target = AgentSpec(
        name=spec.name,
        description=kept_description(spec, model),
        model=model,
        system=spec.system,
        tools=(),
        skills=(),
        mcp_servers=(),
        metadata=spec.metadata,
    )
    representations = [item for item in source.representations if item.target.model == model]
    if representations:
        if len(representations) != 1 or not source_pin_matches(
            source, representations[0].source_pin
        ):
            raise UnsupportedCapability(("source_representation",), profile)
        target = representations[0].target
    represented = represented_source(source, target)
    environment = represented.environment if represented is not None else None
    missing = classify_source_obligations(
        source,
        target,
        environment=environment,
        asks_before_publishing=source.asks_before_publishing,
        target_effort=effort,
    )
    try:
        target = AgentSpec.model_validate(
            {
                **target.model_dump(),
                "declared_drops": tuple(
                    sorted("sandbox" if item == "environment" else item for item in missing)
                ),
            }
        )
    except ValueError:
        raise UnsupportedCapability(tuple(sorted(missing)), profile) from None
    missing = classify_source_obligations(
        source,
        target,
        environment=environment,
        asks_before_publishing=source.asks_before_publishing,
        target_effort=effort,
    )
    if missing:
        raise UnsupportedCapability(tuple(sorted(missing)), profile)
    if target.declared_drops:
        target = target.model_copy(
            update={
                "system": compose_source_instructions(
                    spec.system, unavailable_line(target.declared_drops, loss_names(source))
                )
            }
        )
    return target


def _source_facts(source: BackendAgent, *, readdress: bool = True) -> dict[str, object]:
    updates: dict[str, object] = {"resource_scope": None}
    if readdress and source.resource_scope is not None:
        # The caller's own Daimon credential is addressed per person: any person's
        # capture pins the same source (a shared thread captures as its owner).
        caller = f"{CALLER_VAULT_PREFIX}{source.tenant_id}:{source.resource_scope.account_id}:"
        anyone = f"{CALLER_VAULT_PREFIX}{source.tenant_id}::"
        updates["resource_requirements"] = tuple(
            binding.model_copy(
                update={
                    "id": binding.id.replace(caller, anyone, 1),
                    "credential_ref": binding.credential_ref.replace(caller, anyone, 1),
                }
            )
            if binding.credential_ref is not None and binding.credential_ref.startswith(caller)
            else binding
            for binding in source.resource_requirements
        )
    for name in ("source", "environment"):
        resource = getattr(source, name)
        if resource is not None:
            updates[name] = resource.model_copy(
                update={"ref": resource.ref.model_copy(update={"account_id": None})}
            )
    captured = source.model_copy(update=updates)
    # Direct facts include the intentionally non-serialized resource projection.
    facts = dict(captured)
    # Derived representation evidence must not change old source pins, nor
    # recursively become part of the source it attests.
    facts.pop("representations", None)
    facts.pop("owner_spec", None)
    return facts


def _digest(facts: dict[str, object]) -> str:
    return request_digest(cast(JsonValue, TypeAdapter(object).dump_python(facts, mode="json")))


#: Facts of the place a turn runs in (held or read-only memory, its instructions),
#: of a credential's last write and of Daimon's gating: each turn checks what they cost.
_PLACE_FACTS: Final = (
    "memory_store_id",
    "memory_read_only",
    "memory_instructions",
    "resource_generations",
    "asks_before_publishing",
)


def _owner_binding(binding: ResourceBinding) -> ResourceBinding | None:
    """`binding` as the owner set it up: a Slack turn's own caller credential is the
    caller's, and a private place's carried resources are that turn's."""
    if binding.id == CALLER_RESOURCES_ID:
        return None
    ref = binding.credential_ref
    if ref is None or not ref.startswith(CALLER_VAULT_PREFIX) or ":slack-turn:" not in ref:
        return binding
    plain = ref.split(":slack-turn:", 1)[0]
    return binding.model_copy(update={"id": plain, "credential_ref": plain})


def source_preservation_pin(source: BackendAgent, *, readdress: bool = True) -> str:
    """Pin the owner's setup: the agent, its environment, repositories and credentials.

    A place's facts (a channel's skills, held or read-only memory, servers hidden
    from one person, a DM's or Slack turn's context) are left out: preparation
    checks what each costs on every turn, so one confirmation holds in every place.
    Daimon's own gating changes with a release, not with the agent, and is left out too.
    """
    facts = _source_facts(source, readdress=readdress)
    for name in (*_PLACE_FACTS, "ungated_spec"):
        facts.pop(name, None)
    facts["effective_spec"] = source.owner_spec or source.ungated_spec or source.effective_spec
    bindings = (
        _owner_binding(binding)
        for binding in cast(tuple[ResourceBinding, ...], facts["resource_requirements"])
    )
    facts["resource_requirements"] = tuple(b for b in bindings if b is not None)
    return _digest(facts)


def _gated_pin(source: BackendAgent, *, readdress: bool) -> str:
    """The pin before places left it: Daimon's gating out, every place fact in."""
    facts = _source_facts(source, readdress=readdress)
    facts.pop("asks_before_publishing", None)
    ungated = facts.pop("ungated_spec", None)
    if ungated is not None:
        facts["effective_spec"] = ungated
    return _digest(facts)


def source_pin_matches(source: BackendAgent, pin: str) -> bool:
    """Whether `pin` pins this source, by the current formula or one before it.

    Operator rows stored before places, Daimon's gating or the
    caller's re-addressed credential left the pin still hold: each older pin
    also covers those facts, so it is stricter and safe to accept.
    """
    if any(
        pin == formula(source, readdress=readdress)
        for formula in (source_preservation_pin, _gated_pin)
        for readdress in (True, False)
    ):
        return True
    legacy = _source_facts(source, readdress=False)
    legacy.pop("ungated_spec", None)
    return pin == _digest(legacy)


def represented_source(
    source: BackendAgent, target: AgentSpec | None
) -> SourceRepresentation | None:
    if target is None:
        return None
    matches = [
        item
        for item in source.representations
        if source_pin_matches(source, item.source_pin)
        and item.target.model == target.model
        and item.target.tools == target.tools
        and item.target.skills == target.skills
        and item.target.mcp_servers == target.mcp_servers
        and item.target.metadata == target.metadata
        and item.target.name == target.name
        and item.target.description == target.description
        and item.target.extensions == target.extensions
        and source_instructions_preserved(item.target.system, target.system)
    ]
    return matches[0] if len(matches) == 1 else None


async def prepare_source(request: ProviderPreparationRequest) -> ProviderPreparationRequest:
    """Prepare scoped source intent; native output verification remains mandatory."""
    from daimon.core.channel_backend import AgentBackendRefused
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.turn.prepare import with_recorded

    revision = request.admission.backend_revision
    if (
        not serves_source(request.admission)
        or not request.deps.agent_backends
        or not request.deps.channel_backends
        or revision is None
        or request.scope.tenant_id != str(request.tenant_id)
        or request.scope.account_id != str(request.session_account_id)
        or request.scope.account_id != preparation_account(request)
        or request.scope.is_platform
        or request.scope.is_legacy_host_authorized
    ):
        raise AdmissionDenied(reason="backend_unsupported")

    request = replace(
        request,
        deadline=turn_deadline(
            now=request.now(),
            deadline=request.deadline,
            authority_deadline=None,
        ),
        tools_read={},
    )

    agent_id = derive_agent_uuid(
        tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
    )
    setting = None
    from daimon.core.stores import agent_backends, mux_state, thread_models

    async with asyncio.timeout(
        remaining_s(request.deadline, now=request.now(), refuse_expired=True)
    ):
        async with request.deps.sessionmaker() as session:
            with session.no_autoflush:
                setting = await mux_state.get_config_agent_revision(
                    session,
                    revision,
                    agent_id=agent_id,
                )
                provisional = request.admission.backend_agent_revision
                if provisional is not None:
                    if (
                        await mux_state.get_config_revision(
                            session, revision.channel, revision.local
                        )
                        is None
                    ):
                        thread_id = request.admission.backend_thread_id
                        setting = (
                            await thread_models.get_thread_consent(
                                session,
                                tenant_id=request.tenant_id,
                                platform=request.platform,
                                thread_id=thread_id,
                                agent_id=agent_id,
                            )
                            if thread_id is not None
                            else await agent_backends.current(
                                session, request.tenant_id, agent_id, persisted=True
                            )
                        )
                    if setting != provisional:
                        # Changed since admission read it; the next message runs the new one.
                        raise AgentBackendRefused("revision_busy")
        # What the conversation continued recorded; its skills shape the source captured below.
        request = await with_recorded(request)
    timeout = remaining_s(request.deadline, now=request.now(), refuse_expired=True)
    owned = request.admission.agent.id.startswith("dm_agent_")
    # The loop's own record on any of its models, and another Daimon record with no setting of
    # its own (behind a channel's pin), runs its admitted version on the turn's model, its
    # skills loading from its own pins: nothing is translated, so there is nothing to prove.
    runs_itself = revision.backend == LOOP.provider and (
        keeps_daimon_memory(request.admission.agent.id) or owned and setting is None
    )
    source = await asyncio.wait_for(
        capture_preparation_source(request, fresh=True)
        if setting is not None or owned or runs_itself
        else capture_preparation_source(request),
        timeout=timeout,
    )
    if (
        source.tenant_id != request.tenant_id
        or source.agent_id != agent_id
        or source.resource_scope != request.scope
        or source.source is None
        or source.source.ref.kind != "agent"
        or source.source.ref.tenant_id != request.scope.tenant_id
        or source.source.lifecycle != "active"
        or source.source.ref.id != request.admission.agent.id
        or source.source.revision.local != request.admission.agent.version
    ):
        if setting is not None:
            # An edit landed between admission and this capture.
            raise AgentBackendRefused("revision_busy")
        raise UnsupportedCapability(("source_context",), revision.profile)
    # Capture is evidence of source intent, not evidence that a target preserved it.
    spec = source.effective_spec
    if spec is None:
        raise UnsupportedCapability(("source_definition",), revision.profile)
    target = None
    native = revision.profile == backend_profile(spec.model.provider)
    # A Daimon record born on this profile runs there with no switch, and a channel's
    # self-hosted pin runs a Claude agent there as the channel's admin set it.
    born_native = setting is None and (
        owned and native or request.admission.backend_revision_origin == "channel"
    )
    if runs_itself:
        from daimon.core.stores.selfhosted_resources import SelfHostedAgents

        records = SelfHostedAgents(request.deps.sessionmaker)
        own = await records.retrieve_version(
            request.scope,
            records.record_ref(request.scope, request.admission.agent.id),
            request.admission.agent.version,
        )
        model = ModelRef(provider=LOOP.provider, id=revision.model or own.spec.model.id)
        target = own.spec.model_copy(update={"model": model})
    elif born_native:
        target = preview_source_drops(
            source,
            ModelRef(provider=revision.backend, id=revision.model or spec.model.id),
            effort=revision.effort,
        )
    if setting is not None and setting.backend != revision.backend:
        # The agent's setting moved to another provider than this turn's
        # revision: not a race a retry clears, so `preparation_failed`.
        raise UnsupportedCapability(("source_drift",), revision.profile)
    if setting is not None and not runs_itself:
        model = revision.model
        if model is None and revision.backend != spec.model.provider:
            # Only Claude names no model: a source born elsewhere runs Claude's default.
            model = DEFAULT_AGENT_MODEL
        # Built from the source as it is now: an edit applies on the next turn, and
        # what the provider can't carry is off there.
        target = preview_source_drops(
            source,
            ModelRef(provider=revision.backend, id=model or spec.model.id),
            effort=revision.effort,
        )
    if isolated_chat(request.admission):
        if target is None:
            raise AdmissionDenied(reason="backend_unsupported")
        target = isolated_target(target)
    # A record runs a counterpart built from its representation, as a switched source does.
    retain_native = (
        not owned
        and setting is not None
        and target is not None
        and not target.declared_drops
        and native
    )
    missing = (
        frozenset[str]()
        if runs_itself
        else classify_source_obligations(
            source,
            target,
            retained_agent=source.source.ref if retain_native else None,
            environment=source.environment.spec
            if retain_native and source.environment
            else represented.environment
            if (represented := represented_source(source, target)) is not None
            else None,
            resources=source.resource_requirements if retain_native else (),
            asks_before_publishing=request.admission.asks_before_publishing,
            target_effort=revision.effort,
        )
    )
    if missing:
        raise UnsupportedCapability(tuple(sorted(missing)), revision.profile)
    return replace(request, source=source, target_spec=target)


async def read_preparation_counterpart(
    request: ProviderPreparationRequest,
) -> ProviderPreparationRequest:
    """Verify the prepared source's owned native counterpart before handoff."""

    from daimon.core.channel_backend import AgentBackendRefused, log_backend_unsupported

    try:
        selected = await prepare_source(request)
        # The source is captured again below with what the conversation recorded.
        request = replace(
            request,
            admission=selected.admission,
            deadline=selected.deadline,
            tools_read=selected.tools_read,
        )
        source, revision = selected.source, selected.admission.backend_revision
        if source is None or revision is None:
            raise AdmissionDenied(reason="backend_unsupported")
        target = selected.target_spec
        from daimon.core.turn.runtimes import ScopedTurnRuntimes, prepare_channel_runtime

        # Provider setup this turn's runtime needs first (e.g. the tenant's GPT
        # environment, created once). Only a real turn's preparation reaches here.
        timeout = remaining_s(request.deadline, now=request.now(), refuse_expired=True)
        selected = await asyncio.wait_for(prepare_channel_runtime(selected), timeout=timeout)
        if isinstance(selected.deps.turn_runtimes, ScopedTurnRuntimes):
            selected.deps.turn_runtimes.bind_preparation(selected)
        runtime = selected.deps.turn_runtimes.get(revision.profile)
        if runtime is None or runtime.read_agent_counterpart is None:
            raise UnsupportedCapability(("native_counterpart",), revision.profile)
        if runtime.materialize_root is not None:
            timeout = remaining_s(request.deadline, now=request.now(), refuse_expired=True)
            allocated = await asyncio.wait_for(runtime.materialize_root(selected), timeout=timeout)
            selected = replace(selected, counterpart=allocated)
        timeout = remaining_s(request.deadline, now=request.now(), refuse_expired=True)
        counterpart = await asyncio.wait_for(
            runtime.read_agent_counterpart(selected), timeout=timeout
        )
        if selected.counterpart is not None and counterpart != selected.counterpart:
            raise UnsupportedCapability(("native_counterpart",), revision.profile)
        timeout = remaining_s(request.deadline, now=request.now(), refuse_expired=True)
        current_source = await asyncio.wait_for(
            capture_preparation_source(request, fresh=True)
            if (target is not None)
            else capture_preparation_source(request),
            timeout=timeout,
        )
        remaining_s(request.deadline, now=request.now(), refuse_expired=True)
        if (target is not None) and current_source != source:
            # Edited mid-preparation: the next message builds from the edit.
            raise AgentBackendRefused("revision_busy")
        if target is None or counterpart.agent.spec != target or current_source != source:
            raise UnsupportedCapability(("source_drift",), revision.profile)
        policy = selected.admission.contained
        if runtime.contained is not None and policy is not None:
            # Only now: a grant held before the last of these checks could sign and send.
            runtime.contained.verified(policy.granted(target), counterpart.agent.ref.id)
        return replace(selected, counterpart=counterpart, verified_counterpart=counterpart)
    except AdmissionDenied as error:
        # A refusal that names its own cause (e.g. GPT still being set up for this
        # tenant, or a self-hosted model the team no longer offers) reaches the
        # person as itself; anything else stays "unsupported".
        if error.reason != "backend_unsupported":
            raise
        if error.cause in ("channel_row_missing", "model_unavailable", "provider_not_configured"):
            raise
        log_backend_unsupported("preparation_counterpart", error)
        raise AdmissionDenied(reason="backend_unsupported") from error
    except AgentBackendRefused as error:
        # A race with an edit is not missing provider setup: the same message works
        # once it settles. Any other backend refusal stays unsupported (J6g).
        if error.reason == "revision_busy":
            raise AdmissionDenied(reason="backend_unsupported", cause="preparation_busy") from error
        log_backend_unsupported("preparation_counterpart", error)
        raise AdmissionDenied(reason="backend_unsupported") from error
    except UnsupportedCapability as error:
        # The provider is set up; this agent can't be built there (the log names why).
        log_backend_unsupported("preparation_counterpart", error)
        if request.admission.asks_before_publishing and "tools" in error.missing:
            revision = request.admission.backend_revision
            raise AdmissionDenied(
                reason="backend_unsupported",
                cause="publishing_hold_unavailable",
                provider=revision.backend if revision is not None else None,
            ) from error
        raise AdmissionDenied(reason="backend_unsupported", cause="preparation_failed") from error
    except Exception as error:
        from daimon.core.channel_backend import backend_refusal_causes, transient_failure

        # Anything else (a timeout included) is not proven missing setup. Name it
        # with fixed labels only (class, our frame, SQLSTATE; never its text) so
        # its real cause is never lost (smoke dce44708 J2: four inner causes logged
        # as "redacted"), and say busy when a retry can clear it.
        unverified = certificate_unverified(error)
        busy = not unverified and transient_failure(error)
        log.warning(
            "turn.preparation_counterpart_error",
            causes=backend_refusal_causes(error),
            transient=busy,
            profile=(
                request.admission.backend_revision.profile
                if request.admission.backend_revision is not None
                else None
            ),
        )
        raise AdmissionDenied(
            reason="backend_unsupported",
            cause="certificate_unverified"
            if unverified
            else "preparation_busy"
            if busy
            else "preparation_failed",
        ) from error


class CounterpartPlan(Protocol):
    """Read-only operator pins shared by native deployment plans."""

    @property
    def profile(self) -> str: ...
    @property
    def tenant_id(self) -> str: ...
    @property
    def account_id(self) -> str: ...
    @property
    def platform(self) -> str: ...
    @property
    def channel_id(self) -> str: ...
    @property
    def project(self) -> str: ...
    @property
    def agent_id(self) -> str | None: ...
    @property
    def skill_ids(self) -> tuple[str, ...]: ...
    @property
    def source_agent_id(self) -> UUID | None: ...
    @property
    def source_agent_version(self) -> int | None: ...
    @property
    def counterpart_catalog_id(self) -> str | None: ...
    @property
    def counterpart_catalog_revision(self) -> int | None: ...
    @property
    def root_materialization(self) -> bool: ...
    @classmethod
    def model_validate(cls, obj: object) -> Self: ...


def validate_counterpart_pins(
    plan: CounterpartPlan,
) -> None:
    """Legacy rows have no counterpart; partial source/catalog pins never authorize one."""
    if plan.root_materialization:
        # A tenant-wide agent template: identity comes from the admitted agent,
        # never from the row, so the row may pin none of it.
        if (
            (plan.source_agent_id is not None)
            or plan.source_agent_version is not None
            or plan.counterpart_catalog_id is not None
            or plan.counterpart_catalog_revision is not None
            or plan.agent_id is not None
        ):
            raise ValueError("root materialization takes its identity from the admitted agent")
        return
    pins = (
        plan.source_agent_id,
        plan.source_agent_version,
        plan.counterpart_catalog_id,
        plan.counterpart_catalog_revision,
    )
    if any(pin is not None for pin in pins) and any(pin is None for pin in pins):
        raise ValueError("a counterpart requires complete source and catalog revision pins")
    if all(pin is not None for pin in pins) and plan.agent_id is None:
        raise ValueError("a counterpart requires a native agent identity")


def _matching_rows(
    rows: list[dict[str, JsonValue]],
    revision: ConfigRevision,
    place: RuntimePlace,
    *,
    allow_wildcard: bool,
) -> list[dict[str, JsonValue]]:
    """`profile` and `tenant_id` are always exact. The other scope fields are
    exact-matched first; `allow_wildcard` additionally accepts `_WILDCARD` rows
    on those fields only — the caller tries exact-only before falling back."""
    return _rows_for(
        rows,
        revision,
        tenant_id=place.tenant_id,
        account_id=place.account_id,
        allow_wildcard=allow_wildcard,
        kind="channel" if place.source is None else "root",
        source_agent_id=None if place.source is None else str(place.source[0]),
        source_agent_version=None if place.source is None else place.source[1],
    )


type TurnKind = Literal["channel", "root"]


def _same_agent(pinned: object, actual: str | None) -> bool:
    """Source pins are UUIDs: compare them as UUIDs, not by spelling."""
    try:
        return actual is not None and UUID(str(pinned)) == UUID(actual)
    except ValueError:
        return False


def _pinned_source(row: dict[str, JsonValue]) -> bool:
    return row.get("source_agent_id") not in (None, _WILDCARD)


def _rows_for(
    rows: list[dict[str, JsonValue]],
    revision: ConfigRevision,
    *,
    tenant_id: str,
    account_id: str | None,
    allow_wildcard: bool,
    kind: TurnKind,
    source_agent_id: str | None,
    source_agent_version: int | None,
) -> list[dict[str, JsonValue]]:

    def field_matches(row: dict[str, JsonValue], field: str, actual: object) -> bool:
        value = row.get(field)
        if value == actual:
            return True
        return allow_wildcard and value == _WILDCARD

    def origin_eligible(row: dict[str, JsonValue]) -> bool:
        # A channel turn uses a fixed plan; an agent turn uses a template or
        # a counterpart pinned to its source.
        root = row.get("root_materialization") is True
        pinned = _pinned_source(row)
        if kind == "channel":
            return not (root or pinned)
        if pinned and (
            not _same_agent(row.get("source_agent_id"), source_agent_id)
            or (
                source_agent_version is not None
                and row.get("source_agent_version") != source_agent_version
            )
        ):
            # Another agent's (or version's) pinned row: fall through to the template.
            return False
        return root or pinned

    return [
        row
        for row in rows
        if origin_eligible(row)
        and row.get("profile") == revision.profile
        and row.get("tenant_id") == tenant_id
        and field_matches(row, "platform", revision.channel.platform)
        and field_matches(row, "channel_id", revision.channel.channel_id)
        and field_matches(row, "account_id", account_id)
        and manifest_configuration_matches(row, revision)
    ]


def _most_specific(rows: list[dict[str, JsonValue]]) -> list[dict[str, JsonValue]]:
    """The one matching row strictly narrower than every other, else all of them.

    A row is narrower when the scope fields it names exactly are a strict
    superset of another's: a channel's own row with `"*"` accounts beats a
    deployment-wide default. Rows naming different fields (a channel's row
    and an account's row) are incomparable and all remain, so they refuse
    as ambiguous instead of one silently shadowing the other's credentials.
    """

    def exact(row: dict[str, JsonValue]) -> frozenset[str]:
        return frozenset(field for field in _WILDCARDABLE_FIELDS if row.get(field) != _WILDCARD)

    for candidate in rows:
        if all(exact(other) < exact(candidate) for other in rows if other is not candidate):
            return [candidate]
    return rows


def _operator_configured(
    rows: list[dict[str, JsonValue]], tenant_id: str, revision: ConfigRevision
) -> bool:
    """Whether the operator's manifest has any row for this tenant's profile."""
    return any(
        row.get("tenant_id") == tenant_id and row.get("profile") == revision.profile for row in rows
    )


def _configured_rows() -> list[dict[str, JsonValue]]:
    """The operator manifest's rows; none when no manifest is configured.

    A configured manifest that can't be read refuses (`AdmissionDenied`) rather than
    falling back to the code defaults, so a broken operator file never widens access.
    """
    try:
        return manifest_rows()
    except ManifestUnreadable:
        raise AdmissionDenied(reason="backend_unsupported") from None


@dataclass(frozen=True)
class RuntimePlace:
    """Who a runtime row is selected for, beside the channel its revision names."""

    tenant_id: str
    account_id: str | None
    """The caller's; None for a person no row names by account."""
    source: tuple[UUID, int] | None
    """The agent's id (`derive_agent_uuid`) and version where its own choice selected the
    backend (`Admission.backend_revision_origin` "agent"); None on a channel's pin."""

    @classmethod
    def of(cls, request: ProviderPreparationRequest) -> RuntimePlace:
        return cls.admitted(request.scope, request.tenant_id, request.admission)

    @classmethod
    def admitted(cls, scope: Scope, tenant_id: UUID, admission: Admission) -> RuntimePlace:
        own = admission.backend_revision_origin == "agent"
        source = _source(tenant_id, admission.agent) if own else None
        return cls(scope.tenant_id, scope.account_id, source)

    @classmethod
    def agent_own(cls, tenant_id: UUID, agent: BetaManagedAgentsAgent) -> RuntimePlace:
        """A person's conversation on the agent's own choice of backend."""
        return cls(str(tenant_id), None, _source(tenant_id, agent))


def _source(tenant_id: UUID, agent: BetaManagedAgentsAgent) -> tuple[UUID, int]:
    from daimon.core.ma_identity import derive_agent_uuid

    return derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id), agent.version


def select_runtime_manifest[Plan: CounterpartPlan](
    request: ProviderPreparationRequest, plan_type: type[Plan]
) -> Plan:
    """The turn's plan: its `runtime_row`, as `plan_type`."""
    from daimon.core.turn.runtime_defaults import default_rows

    revision = request.admission.backend_revision
    if revision is None:
        raise AdmissionDenied(reason="backend_unsupported")
    row = runtime_row(
        revision,
        RuntimePlace.of(request),
        lambda: default_rows(request.scope.tenant_id, request),
    )
    try:
        return plan_type.model_validate(row)
    except ValidationError:
        raise AdmissionDenied(reason="backend_unsupported") from None


def runtime_row(
    revision: ConfigRevision,
    place: RuntimePlace,
    defaults: Callable[[], list[dict[str, JsonValue]]],
    *,
    key_checked: bool = True,
) -> dict[str, JsonValue]:
    """Select exactly one installed scope/configuration grant before credential discovery.

    A deployment-wide default is one row with `_WILDCARD` ("*") on `platform`,
    `channel_id` and/or `account_id` — never on `tenant_id` or `profile`. An
    exact match always wins over a wildcard row (computed first, tried first);
    wildcard rows are only consulted when no exact row matches. Among those,
    a row whose exactly named scope fields strictly include every other
    candidate's wins (a channel's own row, even with `"*"` accounts, beats a
    deployment-wide default); otherwise the existing "exactly one candidate
    or refuse" rule refuses them as ambiguous.
    The resolved plan always carries the request's real platform/channel_id/
    account_id — a wildcard row is a template, never a literal "*" identity.
    `defaults` are the deployment's code-default rows (`runtime_defaults`). `key_checked`
    False skips the deployment key check, for a caller outside the turn's process.
    """
    from daimon.core.provider_keys import DEFAULT_KEY_ENV, provider_key_present

    try:
        rows = _configured_rows()
        selected = _matching_rows(rows, revision, place, allow_wildcard=False)
        if not selected:
            selected = _most_specific(_matching_rows(rows, revision, place, allow_wildcard=True))
        if not selected and not _operator_configured(rows, place.tenant_id, revision):
            # The operator configured nothing for this tenant's profile: the
            # deployment's code defaults serve it. Where the operator configured
            # the profile, its rows alone decide, so a narrower scope never widens.
            provider = get_profile(revision.profile).provider
            if key_checked and provider in DEFAULT_KEY_ENV and not provider_key_present(provider):
                # The operator's step, named only in the log: set DEFAULT_KEY_ENV[provider].
                log.warning(
                    "provider_runtime.not_configured",
                    provider=provider,
                    key_env=DEFAULT_KEY_ENV[provider],
                )
                raise AdmissionDenied(
                    reason="backend_unsupported",
                    cause="provider_not_configured",
                    provider=provider,
                )
            selected = _most_specific(
                _matching_rows(defaults(), revision, place, allow_wildcard=True)
            )
            if not selected and place.source is None:
                # A channel pin the code defaults can't serve: name the fix.
                raise AdmissionDenied(
                    reason="backend_unsupported", cause="channel_row_missing", provider=provider
                )
        if len(selected) != 1:
            raise AdmissionDenied(reason="backend_unsupported")
        resolved = dict(selected[0])
        for field, actual in (
            ("platform", revision.channel.platform),
            ("channel_id", revision.channel.channel_id),
            ("account_id", place.account_id),
        ):
            if resolved.get(field) == _WILDCARD:
                resolved[field] = actual
        return resolved
    except (OSError, ValidationError):
        raise AdmissionDenied(reason="backend_unsupported") from None


def template_reaches_loader(
    revision: ConfigRevision,
    place: RuntimePlace,
    openai_project: str | None,
    *,
    key_checked: bool = True,
) -> bool:
    """Whether a conversation on `revision` for `place` can call the skill loader off Claude:
    its backend serves one (`HostedBackend.reaches_loader`) and its row is the agent's own
    template, which mounts Daimon's tools under the turn's credential. A row an operator
    pinned to the agent attaches the exact skills its own native agent holds
    (`SourceCapabilities.skills`), so none can be left off. A channel's pin or own
    deployment runs the row's fixed agent, with no Daimon tools under a caller's
    credential (`load_gemini_deployment`, `OpenAIDeployment`). A row its plan type refuses
    refuses the turn itself (`select_runtime_manifest`). The code defaults are read as a
    capture reads them (`capture_template_rows`), before the tenant's OpenAI environment is
    known, so a capture, its turn and a skill add decide alike."""
    from daimon.core.turn.runtimes import hosted_backend

    backend = hosted_backend(revision.profile)
    if place.source is None or backend is None or not backend.reaches_loader:
        return False
    row = _agent_row(revision, place, openai_project, key_checked=key_checked)
    return row is not None and _is_template(row)


def pinned_row(revision: ConfigRevision, place: RuntimePlace, openai_project: str | None) -> bool:
    """Whether `place`'s agent runs on a deployment an operator pinned to it, not on its own
    template copy. Without a row the turn itself says what is missing."""
    row = _agent_row(revision, place, openai_project)
    return row is not None and not _is_template(row)


def _is_template(row: Mapping[str, JsonValue]) -> bool:
    return row.get("root_materialization") is True and row.get("template_capabilities") == "mcp"


def _agent_row(
    revision: ConfigRevision,
    place: RuntimePlace,
    openai_project: str | None,
    *,
    key_checked: bool = True,
) -> dict[str, JsonValue] | None:
    from daimon.core.turn.runtime_defaults import capture_template_rows

    try:
        return runtime_row(
            revision,
            place,
            lambda: capture_template_rows(place.tenant_id, openai_project=openai_project),
            key_checked=key_checked,
        )
    except AdmissionDenied:
        return None


def manifest_has_row(request: ProviderPreparationRequest) -> bool:
    """Whether the operator's runtime file has any row for this tenant's profile.

    The same rule selection uses before it consults the code defaults
    (`_operator_configured`): where the operator configured the profile at all,
    its rows alone decide, so nothing is provisioned for a turn the defaults will
    never serve. This reads only the file, never the code defaults. A configured
    file that can't be read counts as having a row: never provision around a
    configuration the operator meant to install.
    """
    revision = request.admission.backend_revision
    if revision is None:
        return False
    try:
        rows = _configured_rows()
    except AdmissionDenied:
        return True
    return _operator_configured(rows, request.scope.tenant_id, revision)


def root_counterpart_catalog_id(request: ProviderPreparationRequest) -> str:
    """The one catalog entry a template row's counterpart lives at for this agent version.

    Keyed by the admitted agent's scoped identity, its MA version, the admitted
    profile and model and the derived target spec, so an agent edit, a model
    change or a different derivation gets a new entry, and an entry can never
    serve another agent, version, model or spec.
    """
    from daimon.core.ma_identity import derive_agent_uuid

    revision, target = request.admission.backend_revision, request.target_spec
    if revision is None or revision.model is None or target is None:
        raise AdmissionDenied(reason="backend_unsupported")
    agent_id = derive_agent_uuid(
        tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
    )
    # The derived target's digest: a different target never reuses an entry.
    spec = request_digest(target.model_dump(mode="json"))[:16]
    return (
        f"root:{agent_id}:{request.admission.agent.version}:{revision.profile}"
        f":{revision.model}:{spec}"
    )


def validate_counterpart_request(
    plan: CounterpartPlan,
    request: ProviderPreparationRequest,
) -> ConfigRevision:
    """Validate the same immutable source/configuration pins before native allocation."""
    from daimon.core.ma_identity import derive_agent_uuid

    try:
        validate_counterpart_pins(
            plan,
        )
    except ValueError:
        raise AdmissionDenied(reason="backend_unsupported") from None
    revision, scope = request.admission.backend_revision, request.scope
    if plan.root_materialization:
        if (
            request.admission.backend_revision_origin != "agent"
            or revision is None
            or not request.deps.channel_backends
            or not request.deps.agent_backends
            or scope.tenant_id != str(request.tenant_id)
            or scope.account_id != preparation_account(request)
            or scope.account_id != str(request.session_account_id)
            or (plan.tenant_id, plan.account_id) != (scope.tenant_id, scope.account_id)
            or (revision.channel.tenant_id, revision.channel.platform, revision.channel.channel_id)
            != (plan.tenant_id, plan.platform, plan.channel_id)
            or request.platform != plan.platform
            or revision.profile != plan.profile
        ):
            raise AdmissionDenied(reason="backend_unsupported")
        if select_runtime_manifest(request, type(plan)) != plan:
            raise AdmissionDenied(reason="backend_unsupported")
        return revision
    if (
        request.admission.backend_revision_origin != "agent"
        or revision is None
        or not request.deps.channel_backends
        or scope.tenant_id != str(request.tenant_id)
        or scope.account_id != preparation_account(request)
        or scope.account_id != str(request.session_account_id)
        or (plan.tenant_id, plan.account_id) != (scope.tenant_id, scope.account_id)
        or (revision.channel.tenant_id, revision.channel.platform, revision.channel.channel_id)
        != (plan.tenant_id, plan.platform, plan.channel_id)
        or request.platform != plan.platform
        or revision.profile != plan.profile
        or (
            plan.source_agent_id
            != derive_agent_uuid(
                tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
            )
            or plan.source_agent_version != request.admission.agent.version
        )
    ) or (
        plan.counterpart_catalog_id is None
        or plan.counterpart_catalog_revision is None
        or plan.agent_id is None
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    if select_runtime_manifest(request, type(plan)) != plan:
        raise AdmissionDenied(reason="backend_unsupported")
    return revision


async def materialize_root_counterpart(
    plan: CounterpartPlan,
    request: ProviderPreparationRequest,
    *,
    resources: NeutralResourceHost,
) -> AgentRevision:
    """Publish this agent version's counterpart from its derived target, once.

    Runs after source preparation built the target from the current source and
    the agent's revision. A concurrent first turn loses the catalog
    compare-and-set and reads the winner's entry; the native key is the catalog
    id, so native creation is idempotent too. `read_counterpart` then verifies
    the entry like any operator-installed counterpart.
    """
    from daimon.core.skills.ingest import SkillIngestError
    from daimon.core.stores.neutral_catalog import CatalogConflict
    from sqlalchemy import text

    validate_counterpart_request(plan, request)
    source, target = request.source, request.target_spec
    if (
        (not plan.root_materialization)
        or target is None
        or source is None
        or source.source is None
        or source.resource_scope != request.scope
        or resources.scope != request.scope
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    catalog_id = root_counterpart_catalog_id(request)
    try:
        return await resources.entry(catalog_id)
    except SkillIngestError:
        pass
    # Concurrent first turns publish one native agent: the loser waits, then reads
    # the winner's entry. Catalog entries (and so this key) are per caller account.
    body = json.dumps([request.scope.tenant_id, request.scope.account_id, plan.project, catalog_id])
    key = int.from_bytes(hashlib.sha256(body.encode()).digest()[:8], signed=True)
    async with request.deps.sessionmaker() as session, session.begin():
        await allow_provider_lock_wait(session)
        await session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": key})
        try:
            return await resources.entry(catalog_id)
        except SkillIngestError:
            pass
        existing = await resources.catalog.get_agent(resources.scope, catalog_id)
        if existing is not None:
            # An archived entry is never republished over; this agent version stays refused.
            log.warning(
                "turn.root_counterpart_archived",
                catalog_id=catalog_id,
                lifecycle=existing.agent.lifecycle,
                tenant_id=request.scope.tenant_id,
            )
            raise AdmissionDenied(reason="backend_unsupported")
        try:
            return await resources.publish(catalog_id, target, expected_revision=0, key=catalog_id)
        except CatalogConflict:
            return await resources.entry(catalog_id)


async def read_counterpart(
    plan: CounterpartPlan,
    request: ProviderPreparationRequest,
    *,
    source: BackendAgent,
    resources: NeutralResourceHost,
    verify_native: Callable[[AgentRevision], Awaitable[None]],
) -> AgentRevision:
    """Verify an installed native catalog component, without authorizing execution.

    Complete source preservation is a separate owner's proof. Names and source
    digests cannot substitute for identity, version or operator configuration.
    Readback detects drift; it does not create a native CAS guarantee.
    """
    from daimon.core.skills.ingest import SkillIngestError
    from mux.errors import ProviderError, ScopeViolation, UnsupportedCapability
    from mux.profiles import get_profile

    revision = validate_counterpart_request(
        plan,
        request,
    )
    scope = request.scope

    root = plan.root_materialization
    catalog_id = (
        root_counterpart_catalog_id(request) if root else cast(str, plan.counterpart_catalog_id)
    )
    from daimon.core.ma_identity import derive_agent_uuid

    # Templates bind to this turn's admitted source agent.
    expected_source = (
        derive_agent_uuid(tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id)
        if root
        else plan.source_agent_id
    )
    if (
        source.tenant_id != request.tenant_id
        or source.agent_id != expected_source
        or resources.scope != scope
        or resources.workspace != plan.project
        or resources.backend.capabilities().profile_id != plan.profile
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    try:
        row = await resources.entry(catalog_id)
        if (
            (
                (not root)
                and (
                    row.local_revision != plan.counterpart_catalog_revision
                    or row.agent.ref.id != plan.agent_id
                )
            )
            or row.agent.spec.model.id != revision.model
            or (
                request.admission.backend_counterpart is not None
                and row != request.admission.backend_counterpart
            )
            or row.agent.spec.model.provider != get_profile(plan.profile).provider
            or tuple(pin.id for pin in row.agent.spec.skills or ()) != plan.skill_ids
        ):
            raise AdmissionDenied(reason="backend_unsupported")
        checked = await resources.read(catalog_id)
        await verify_native(checked)
        if (
            checked != row
            or select_runtime_manifest(request, type(plan)) != plan
            or await resources.entry(catalog_id) != row
        ):
            raise AdmissionDenied(reason="backend_unsupported")
        return checked
    except (
        ValueError,
        KeyError,
        SkillIngestError,
        ProviderError,
        ScopeViolation,
        UnsupportedCapability,
    ):
        raise AdmissionDenied(reason="backend_unsupported") from None
