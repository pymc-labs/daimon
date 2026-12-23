"""Session lifecycle — ephemeral per-turn MA sessions.

Sessions are ephemeral artifacts of the Managed Agents API with no local
persistence. Each turn creates a fresh session via the SDK; the returned
BetaManagedAgentsSession is consumed by the turn driver and discarded.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import functools
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import nullcontext
from typing import TYPE_CHECKING, cast

import anthropic as anthropic_pkg
import httpx
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaEnvironment,
    BetaManagedAgentsAgent,
    BetaManagedAgentsSession,
    BetaManagedAgentsSkillParams,
)
from anthropic.types.beta.agent_create_params import Tool
from anthropic.types.beta.beta_managed_agents_agent_with_overrides_params import (
    BetaManagedAgentsAgentWithOverridesParams,
)
from anthropic.types.beta.beta_managed_agents_memory_store_resource_param import (
    BetaManagedAgentsMemoryStoreResourceParam,
)
from anthropic.types.beta.beta_managed_agents_model_config_params import (
    BetaManagedAgentsModelConfigParams,
)
from anthropic.types.beta.beta_managed_agents_url_mcp_server_params import (
    BetaManagedAgentsURLMCPServerParams,
)
from anthropic.types.beta.session_create_params import Agent, Resource
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import (
    mirror_stored_credentials,
    resolve_hidden_mcp_server_names,
    sync_shared_mcp_credentials,
)
from daimon.core.caller_resources import (
    APP_SESSION_VAULT_PREFIX,
    CALLER_RESOURCES_ID,
    CALLER_VAULT_PREFIX,
)
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import GithubAppSettings, McpSettings
from daimon.core.credential_env import (
    ENV_REQUIREMENT_PREFIX,
    github_repo_map_sha256,
    github_repo_script_sha256,
    session_env_key,
    upload_env_and_mount,
    upload_git_identity_and_mount,
    upload_github_repo_helpers_and_mount,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_AGENT_CHAT,
    MA_METADATA_KEY_BILLING_EXEMPT,
    MA_METADATA_KEY_BUDGET_CHANNEL,
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_PRIVATE_DM,
    MA_METADATA_KEY_TENANT,
    MA_METADATA_KEY_WORKFLOW_RUN,
    MA_METADATA_KEY_WORKFLOW_STEP,
)
from daimon.core.door_creation import (
    DoorAttempt,
    DoorFallback,
    DoorInstallation,
    SessionMount,
    Sessions,
    door_cleanup_step,
    install_session_doors,
    owned_door_session_id,
    revoke_app_chat,
    revoke_session_doors,
    verify_session_mount,
)
from daimon.core.errors import StoreError
from daimon.core.features.model_input import DEFAULT_TOOLSET, SessionToolset
from daimon.core.features.session_identity import DEFAULT_IDENTITY, SessionIdentity
from daimon.core.github_app_auth import PermissionProfile, group_repository_access
from daimon.core.github_app_session import (
    REQUESTER_CACHE,
    AppSessionAccess,
    EffectiveAppGrantView,
    add_app_credentials,
    archive_app_vault,
    create_session_vault,
    declared_app_repositories,
    effective_app_grant_view,
    finish_app_delivery,
    prepare_app_access,
    projected_vault_credential_count,
    repo_credential_entries,
    resolve_bot_identity,
    revoke_app_access,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_hold import hold_key
from daimon.core.mcp_identity import DmRoutineRelay, RelayBinding, SessionKind, identity_relay_urls
from daimon.core.mcp_personal_servers import visible_mcp_servers, visible_tools
from daimon.core.mcp_server_url import github_router_url, same_mcp_url, session_mcp_url
from daimon.core.mcp_vault import (
    GITHUB_COPILOT_MCP_URL,
    add_github_router_credential,
    create_relay_vault,
    ensure_agent_mcp_vault,
)
from daimon.core.memory_resource import (
    ensure_channel_memory_store_and_mount,
    ensure_memory_store_and_mount,
    ensure_personal_memory_store_and_mount,
    memory_instructions,
    memory_scope,
)
from daimon.core.mux_compat import agent_spec, archive_vault, source_environment_record
from daimon.core.session_exit import (
    check_forward,
    check_release,
    creation_sessions,
    finish_door_recovery,
    is_protected,
    ordinary_factory,
    preserving,
)
from daimon.core.session_ports_compat import (
    SessionProjectionError,
    archive_session_record,
    create_session_record,
    session_scope,
)
from daimon.core.session_seal import origin_stamp
from daimon.core.session_snapshot import (
    MA_METADATA_KEY_GITHUB_TRANSPORT,
    GithubTransport,
    MaSkill,
    has_daimon_toolset,
    needs_chat_session,
    session_mcp_servers,
    session_mcp_servers_with_healing,
    session_skills,
    session_tools,
    snapshot_from_created_session,
)
from daimon.core.skills.unresolved import (
    report_skill_unavailable,
    skill_unavailable,
    unresolved_skill_id,
)
from daimon.core.stores import agent_files, agent_memory_stores, github_router_sessions
from daimon.core.stores import agent_mcp_credentials as credential_store
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.channel_skills import list_skill_channel_rules
from daimon.core.stores.domain import BackendAgent
from daimon.core.stores.github_access import MAX_SESSION_VAULT_CREDENTIALS
from daimon.core.stores.github_issued_tokens import register_app_session_vault
from daimon.core.thread_models import sent_effort
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Scope
from mux.contracts.resources import ResourceBinding, WorkspaceSource
from mux.drivers.anthropic import (
    UNCLASSIFIED_SOURCE_NAMESPACE,
    SessionReceipt,
    agent_record,
    classify_mutation_failure,
    single_attempt_mutation,
)
from mux.errors import ScopeViolation
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.door_selection import DoorRequest
    from daimon.core.turn.posture import ExemptReason
    from mux.contracts.resources import AgentSpec

_log = structlog.get_logger(__name__)

__all__ = ["create_session", "create_isolated_session"]


async def _session_app_mode(
    session_factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> bool:
    return True


def _caller_mcp_vault_required(
    *,
    app_mode: bool,
    mcp_settings: McpSettings | None,
    account_id: uuid.UUID | None,
    agent_uuid: uuid.UUID | None,
    session_factory: async_sessionmaker[AsyncSession] | None,
) -> bool:
    configured = (
        mcp_settings is not None
        and mcp_settings.public_url is not None
        and mcp_settings.jwt_secret is not None
    )
    return configured and (
        not app_mode
        or (account_id is not None and agent_uuid is not None and session_factory is not None)
    )


def _agent_mcp_mirror_required(
    *,
    vault_available: bool,
    account_id: uuid.UUID | None,
    tenant_id: uuid.UUID | None,
    agent_uuid: uuid.UUID | None,
    session_factory: async_sessionmaker[AsyncSession] | None,
    fernet: MultiFernet | None,
) -> bool:
    return (
        vault_available
        and account_id is not None
        and tenant_id is not None
        and agent_uuid is not None
        and session_factory is not None
        and fernet is not None
    )


def _shared_mcp_vault_required(
    *,
    account_id: uuid.UUID | None,
    hide_personal_for: uuid.UUID | None,
    fernet: MultiFernet | None,
) -> bool:
    """A shared thread's session (no account, a synthetic owner) mounts a vault
    of the thread's own for the agent's shared tokens."""
    return account_id is None and hide_personal_for is not None and fernet is not None


def _session_mcp_credential(url: str, *, app_mode: bool) -> bool:
    return not app_mode or url != GITHUB_COPILOT_MCP_URL


#: Vault credentials besides the GitHub tokens a routed session's App vault
#: holds: its Daimon credential and the router bearer.
_ROUTED_VAULT_OTHER_CREDENTIALS = 2


def _needs_github_router(
    grant_view: EffectiveAppGrantView,
    *,
    agent: BetaManagedAgentsAgent,
    enabled: bool,
    public_url: str | None,
) -> bool:
    """Whether a new session reaches GitHub's MCP server through the router.

    Only when the setting is on, the deployment has a public URL, the agent has
    GitHub's hosted MCP server attached, and its grants need more than one
    installation token: more than one installation, or more than one
    permission or 500-repository chunk in one. One token keeps the direct URL
    and bearer, exactly as before the router. The router bearer takes one
    vault slot, so a grant set that would then overflow the vault stays direct.
    """
    if not enabled or public_url is None:
        return False
    if not any(same_mcp_url(server.url, GITHUB_COPILOT_MCP_URL) for server in agent.mcp_servers):
        return False
    rows, _, _, inadmissible_urls = grant_view
    refused = set(inadmissible_urls)
    granted: list[tuple[int, int, PermissionProfile]] = [
        (repo.installation_id, repo.repo_id, profile)
        for _, repo, profile in rows
        if f"https://github.com/{repo.repo_full_name}" not in refused
    ]
    multi_installation = len({installation_id for installation_id, _, _ in granted}) > 1
    groups = group_repository_access(granted, sort_repo_ids=multi_installation)
    if len(groups) <= 1:
        return False
    return (
        projected_vault_credential_count(
            groups,
            other_credentials=_ROUTED_VAULT_OTHER_CREDENTIALS,
            multi_installation=multi_installation,
        )
        <= MAX_SESSION_VAULT_CREDENTIALS
    )


async def _open_github_router(
    anthropic: AsyncAnthropic,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID | None,
    vault_id: str,
    public_url: str,
    scope: Scope,
) -> uuid.UUID | None:
    """Create the session's router record and write its bearer to the App vault.

    Returns the record id only when both succeeded. On any failure the record is
    closed locally, the failure is logged, and the session stays direct (None).
    """
    record_id: uuid.UUID | None = None
    try:
        async with session_factory.begin() as db:
            record, bearer = await github_router_sessions.create(
                db,
                tenant_id=tenant_id,
                agent_id=agent_id,
                account_id=account_id,
                expires_at=(
                    dt.datetime.now(dt.UTC) + github_router_sessions.GITHUB_ROUTER_SESSION_TTL
                ),
            )
            if is_protected(session_factory):
                record_id = record.id
        if not is_protected(session_factory):
            record_id = record.id
        await add_github_router_credential(
            anthropic,
            vault_id=vault_id,
            router_url=github_router_url(public_url),
            bearer=bearer,
            scope=scope,
        )
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        if is_protected(session_factory) and record_id is not None:
            await finish_door_recovery(
                session_factory,
                functools.partial(_close_github_router_session, session_factory, record_id),
            )
        raise
    except Exception as exc:
        _log.warning(
            "session.github_router_unavailable",
            tenant_id=str(tenant_id),
            agent_uuid=str(agent_id),
            error_type=type(exc).__name__,
        )
        if record_id is not None:
            if is_protected(session_factory):
                await finish_door_recovery(
                    session_factory,
                    functools.partial(_close_github_router_session, session_factory, record_id),
                )
            else:
                with preserving(session_factory):
                    await _close_github_router_session(session_factory, record_id)
        return None
    return record_id


async def _close_github_router_session(
    session_factory: async_sessionmaker[AsyncSession], router_session_id: uuid.UUID
) -> None:
    """Revoke a router bearer locally, before any remote cleanup. Never raises:
    a failed close is logged, and the record still lapses at its expiry."""
    try:
        async with session_factory.begin() as db:
            await github_router_sessions.close_local(db, router_session_id=router_session_id)
    except Exception as exc:
        _log.warning(
            "session.github_router_close_failed",
            router_session_id=str(router_session_id),
            error_type=type(exc).__name__,
        )


def _check_resource_source(
    source: BackendAgent,
    agent: BetaManagedAgentsAgent,
    environment: BetaEnvironment,
    tenant_id: uuid.UUID,
    agent_uuid: uuid.UUID,
    account_id: uuid.UUID | None,
    resource_scope: Scope,
) -> None:
    actual = source.source
    if (
        actual is None
        or source.tenant_id != tenant_id
        or source.agent_id != agent_uuid
        or agent_uuid != derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
        or actual.ref.id != agent.id
        or actual.ref.tenant_id != str(tenant_id)
        or actual.revision.native != str(agent.version)
        or actual.native != agent.model_dump(mode="json", exclude_unset=True)
        or resource_scope.tenant_id != str(tenant_id)
        or resource_scope.is_platform
        or resource_scope.is_legacy_host_authorized
        or (account_id is not None and resource_scope.account_id != str(account_id))
        or environment.archived_at is not None
        or (environment.metadata or {}).get(MA_METADATA_KEY_TENANT, str(tenant_id))
        != str(tenant_id)
        or (
            source.environment is not None
            and (
                source.environment.ref.id != environment.id
                or source.environment.ref.kind != "environment"
                or source.environment.ref.provider != actual.ref.provider
                or source.environment.ref.account_scope_id != actual.ref.account_scope_id
                or source.environment.ref.tenant_id != resource_scope.tenant_id
                or source.environment.ref.account_id != resource_scope.account_id
                or source.environment.native
                != environment.model_dump(mode="json", exclude_unset=True)
            )
        )
    ):
        raise ScopeViolation(
            "source-preparation", "source context differs from authorized identity"
        )


async def project_session_resources(
    source: BackendAgent,
    *,
    agent: BetaManagedAgentsAgent,
    environment: BetaEnvironment,
    session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_uuid: uuid.UUID,
    account_id: uuid.UUID | None,
    resource_scope: Scope,
    memory_read_only: bool,
    fernet: MultiFernet | None = None,
    channel_skills: Sequence[MaSkill] = (),
    skill_identity: SessionIdentity | None = None,
    tool_safety: ToolSafetyPolicy,
    asks_before_publishing: bool = False,
    legacy_memory_servers: tuple[str, ...] = (),
    mcp_settings: McpSettings | None = None,
    agent_github_app: GithubAppSettings | None = None,
    hide_personal_for: uuid.UUID | None = None,
    requester_is_headless: bool = False,
    app_session_unmapped: bool = False,
    slack_turn_context_id: uuid.UUID | None = None,
    hold: TurnHold | None = None,
    private_dm_id: str | None = None,
    origin_seal_ids: Collection[str] = (),
    extra_resources: Sequence[Resource] = (),
    caller_resources_on_credential: bool = False,
) -> BackendAgent:
    """Read the existing composer's obligations without resolving or materializing secrets.

    `caller_resources_on_credential`: the target host signs seals, Slack turn context
    and private DM onto its per-turn credential, so they add no native obligation.
    `skill_identity` leaves out the agent's own skills it turns off or leaves to the loader.

    The result describes source intent, never preservation or execution authority.
    Every target mapping remains unproven until the existing preparation seam proves it.

    A ``hold`` names only the held channel's memory store, never the agent-wide
    one, as MA's held session mounts it (`memory_hold`). The hold itself travels
    on the provider turn's own Daimon credential, so the caller reference is the
    ordinary one.
    """
    _check_resource_source(
        source, agent, environment, tenant_id, agent_uuid, account_id, resource_scope
    )
    scope = resource_scope
    app_mode = await _session_app_mode(session_factory, tenant_id=tenant_id, agent_id=agent_uuid)
    caller_vault = _caller_mcp_vault_required(
        app_mode=app_mode,
        mcp_settings=mcp_settings,
        account_id=account_id,
        agent_uuid=agent_uuid,
        session_factory=session_factory,
    )
    if caller_vault and account_id is None:
        raise ScopeViolation("source-preparation", "caller vault has no authorized account")
    async with session_factory() as session:
        keys = await agent_files.list_agent_file_revisions(
            session, tenant_id=tenant_id, agent_id=agent_uuid
        )
        credentials = (
            await credential_store.list_credential_revisions(
                session, tenant_id=tenant_id, agent_id=agent_uuid
            )
            if (
                _agent_mcp_mirror_required(
                    vault_available=caller_vault,
                    account_id=account_id,
                    tenant_id=tenant_id,
                    agent_uuid=agent_uuid,
                    session_factory=session_factory,
                    fernet=fernet,
                )
            )
            or (
                app_mode
                and _shared_mcp_vault_required(
                    account_id=account_id,
                    hide_personal_for=hide_personal_for,
                    fernet=fernet,
                )
            )
            else ()
        )
        store_id = (
            await agent_memory_stores.get_memory_store_id(
                session, tenant_id=tenant_id, agent_id=agent_uuid
            )
            if hold is None
            else await agent_memory_stores.get_channel_memory_store_id(
                session,
                tenant_id=tenant_id,
                agent_id=agent_uuid,
                platform=hold.platform,
                channel_id=hold.channel_id,
            )
        )
    hidden = frozenset[str]()
    hiding_for = account_id if account_id is not None else hide_personal_for
    if hiding_for is not None:
        hidden = await resolve_hidden_mcp_server_names(
            session_factory,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            account_id=hiding_for,
            server_urls={server.name: server.url for server in agent.mcp_servers},
        )
    public_url = (
        str(mcp_settings.public_url)
        if mcp_settings is not None and mcp_settings.public_url is not None
        else None
    )
    turn_skills = session_skills(agent, channel_skills, identity=skill_identity)
    tools = session_tools(
        agent,
        hidden,
        tool_safety=tool_safety,
        public_url=public_url,
        asks_before_publishing=asks_before_publishing,
        legacy_memory_servers=legacy_memory_servers,
        has_skills=bool(turn_skills),
    )
    await record_enabled_daimon_tools(
        session_factory,
        tenant_id=tenant_id,
        agent_id=agent_uuid,
        tools=[tool.model_dump(mode="json") for tool in tools],
        agent_version=agent.version,
    )
    servers = session_mcp_servers(agent, hidden, tool_safety=tool_safety, public_url=public_url)
    payload = agent.model_dump(
        mode="json", include={"name", "description", "model", "system", "metadata", "multiagent"}
    )
    payload.update(
        tools=[tool.model_dump(mode="json", exclude_none=True) for tool in tools],
        mcp_servers=[server.model_dump(mode="json") for server in servers],
        skills=[skill.model_dump(mode="json") for skill in turn_skills],
    )
    requirements: list[ResourceBinding] = []
    generations: list[tuple[str, dt.datetime]] = []
    for key, updated in keys:
        if session_env_key(key, exclude_github=app_mode):
            identity = f"{ENV_REQUIREMENT_PREFIX}{tenant_id}:{agent_uuid}:{key}"
            requirements.append(
                ResourceBinding(
                    id=identity, kind="credential", target_path=".env", credential_ref=identity
                )
            )
            generations.append((identity, updated))
    for identity, url, updated in credentials:
        if not _session_mcp_credential(url, app_mode=app_mode):
            continue
        reference = f"agent-mcp:{identity}"
        requirements.append(
            ResourceBinding(id=reference, kind="credential", credential_ref=reference)
        )
        generations.append((reference, updated))
    if caller_vault:
        reference = f"{CALLER_VAULT_PREFIX}{tenant_id}:{account_id}:{agent_uuid}"
        if slack_turn_context_id is not None:
            reference += f":slack-turn:{slack_turn_context_id}"
        requirements.append(
            ResourceBinding(id=reference, kind="credential", credential_ref=reference)
        )
    repos: list[WorkspaceSource] = []
    if app_mode:
        # This owner's requester-access calculation may use network and tokens.
        # Capture its locally declared intent; remote effective access remains unproven.
        repos.extend(
            await declared_app_repositories(
                session_factory, tenant_id=tenant_id, agent_id=agent_uuid
            )
        )
    if app_mode and repos:
        # Without a repository grant, the App vault carries no GitHub source
        # obligation. Caller MCP credentials are captured separately above.
        requirements.append(
            ResourceBinding(id=f"{APP_SESSION_VAULT_PREFIX}{tenant_id}:{agent_uuid}", kind="native")
        )
    carried_natively = not caller_resources_on_credential and (
        slack_turn_context_id is not None or private_dm_id is not None or bool(origin_seal_ids)
    )
    if (
        extra_resources
        or carried_natively
        or app_session_unmapped
        or (requester_is_headless and app_mode)
        # A provider host reaches GitHub through the relay, on the turn's own credential.
        or (
            app_mode
            and agent_github_app is not None
            and repos
            and not caller_resources_on_credential
        )
    ):
        # Opaque carry resources and private credentials are not absent obligations.
        requirements.append(ResourceBinding(id=CALLER_RESOURCES_ID, kind="native"))

    def project(payload: Mapping[str, object], skills: Sequence[MaSkill]) -> AgentSpec:
        spec = agent_spec(payload)
        if source.source is None:
            return spec
        # Classify the complete session skill list before neutral projection loses
        # native fields. The driver owns unknown-source detection for both paths.
        session_source = agent_record(
            agent.model_copy(update={"skills": skills}), source.source.ref.account_scope_id, scope
        )
        unclassified = tuple(
            extension
            for extension in session_source.spec.extensions or ()
            if extension.namespace == UNCLASSIFIED_SOURCE_NAMESPACE
        )
        if not unclassified:
            return spec
        return spec.model_copy(update={"extensions": (*(spec.extensions or ()), *unclassified)})

    effective = project(payload, turn_skills)
    # The consent pin's view: Daimon's own gating (tool safety, asking before
    # publishing) changes with a release or a place, never with the agent.
    ungated_tools = session_tools(
        agent,
        hidden,
        tool_safety=ToolSafetyPolicy(),
        public_url=public_url,
        legacy_memory_servers=legacy_memory_servers,
        has_skills=bool(turn_skills),
    )
    ungated = project(
        {**payload, "tools": [t.model_dump(mode="json", exclude_none=True) for t in ungated_tools]},
        turn_skills,
    )
    # The pin's view: the owner's setup, the same in every place. A channel's skills
    # and the servers hidden from one person are that turn's own (checked as losses).
    owner_tools = session_tools(
        agent,
        frozenset(),
        tool_safety=ToolSafetyPolicy(),
        public_url=public_url,
        legacy_memory_servers=legacy_memory_servers,
        has_skills=bool(session_skills(agent)),
    )
    owner_servers = session_mcp_servers(
        agent, frozenset(), tool_safety=ToolSafetyPolicy(), public_url=public_url
    )
    owner = project(
        {
            **payload,
            "tools": [t.model_dump(mode="json", exclude_none=True) for t in owner_tools],
            "mcp_servers": [server.model_dump(mode="json") for server in owner_servers],
            "skills": [skill.model_dump(mode="json") for skill in session_skills(agent)],
        },
        session_skills(agent),
    )
    return source.model_copy(
        update={
            "effective_spec": effective,
            "ungated_spec": ungated,
            "owner_spec": owner,
            "environment": source_environment_record(environment, scope),
            "resource_scope": scope,
            "resource_requirements": tuple(requirements),
            "repository_sources": tuple(repos),
            "resource_generations": tuple(generations),
            "asks_before_publishing": asks_before_publishing,
            "memory_required": True,
            "memory_store_id": store_id,
            "memory_read_only": memory_read_only,
            # The projection names only the shared store, so it never promises a
            # personal one beside it.
            "memory_instructions": memory_instructions(
                read_only=memory_read_only, personal_mounted=False
            ),
        }
    )


def _session_metadata(
    *,
    account_id: uuid.UUID | None,
    tenant_id: uuid.UUID | None,
    billing_exempt: ExemptReason | None,
    budget_channel_id: str | None = None,
    agent_chat: bool = False,
) -> dict[str, str]:
    """The metadata stamp every Daimon-created session carries.

    `daimon_tenant` names the tenant the usage sweep debits; `daimon_account`
    the owning account. `daimon_billing_exempt=<reason>` marks a session
    created for a `BillingExempt` caller, which the sweep skips (the operator
    absorbs its usage). It is decided once, here, from the creator's posture.
    `daimon_budget_channel` is the channel whose budget the sweep charges.
    """
    metadata: dict[str, str] = {}
    if agent_chat:
        metadata[MA_METADATA_KEY_AGENT_CHAT] = "true"
    if account_id is not None:
        metadata[MA_METADATA_KEY_ACCOUNT] = str(account_id)
    if tenant_id is not None:
        metadata[MA_METADATA_KEY_TENANT] = str(tenant_id)
    if billing_exempt is not None:
        metadata[MA_METADATA_KEY_BILLING_EXEMPT] = billing_exempt
    if budget_channel_id is not None:
        metadata[MA_METADATA_KEY_BUDGET_CHANNEL] = budget_channel_id
    return metadata


async def _channel_skill_name(
    session_factory: async_sessionmaker[AsyncSession] | None,
    *,
    tenant_id: uuid.UUID | None,
    skill_id: str,
) -> str | None:
    """The name a channel rule recorded for `skill_id`, best-effort (error path only)."""
    if session_factory is None or tenant_id is None:
        return None
    try:
        async with session_factory() as session:
            rows = await list_skill_channel_rules(session, skill_id=skill_id)
    except SQLAlchemyError:
        return None
    return next((row.name for row in rows if row.tenant_id == tenant_id), None)


def _door_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


async def _cleanup_early_creation(
    anthropic: AsyncAnthropic,
    *,
    session_factory: Sessions,
    scope: Scope,
    router_session_id: uuid.UUID | None,
    session_id: str | None,
    app_access: AppSessionAccess | None,
    app_vault_id: str | None,
    app_chat_jti: uuid.UUID | None,
    relay_vault_id: str | None,
) -> None:
    if router_session_id is not None:
        await _close_github_router_session(session_factory, router_session_id)

    if session_id is not None:
        await door_cleanup_step(
            session_factory,
            "session",
            functools.partial(archive_session_record, anthropic, session_id, scope=scope),
        )

    if app_access is not None:

        async def revoke_access() -> None:
            async with httpx.AsyncClient() as client:
                await revoke_app_access(session_factory, client, app_access)

        await door_cleanup_step(session_factory, "app_access", revoke_access)

    if app_vault_id is not None:
        try:
            await archive_app_vault(anthropic, vault_id=app_vault_id, scope=scope)
        except Exception as error:
            _log.warning(
                "session.door_cleanup_failed",
                stage="app_vault",
                error_type=type(error).__name__,
            )

    if app_chat_jti is not None:
        await door_cleanup_step(
            session_factory,
            "revoke",
            functools.partial(revoke_app_chat, session_factory, app_chat_jti),
        )

    if relay_vault_id is not None:
        await door_cleanup_step(
            session_factory,
            "relay_vault",
            functools.partial(archive_vault, anthropic, relay_vault_id, scope=scope),
        )


async def _cleanup_door_attempt(
    anthropic: AsyncAnthropic,
    *,
    session_factory: Sessions,
    scope: Scope,
    account_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    attempt: DoorAttempt,
    router_session_id: uuid.UUID | None,
    app_access: AppSessionAccess | None,
    vault_id: str | None,
    app_chat_jti: uuid.UUID | None,
) -> None:
    check_release(session_factory)

    if router_session_id is not None:
        await door_cleanup_step(
            session_factory,
            "router",
            lambda: _close_github_router_session(session_factory, router_session_id),
        )

    if attempt.issued_door_jtis:
        await door_cleanup_step(
            session_factory,
            "revoke",
            lambda: revoke_session_doors(
                session_factory,
                jtis=attempt.issued_door_jtis,
                now=_door_now(),
                tenant_id=tenant_id,
                agent_id=agent_id,
                uncertain_mint=attempt.mint_commit_uncertain,
            ),
        )

    owned_id = attempt.owned_session_id
    if owned_id is not None:
        await door_cleanup_step(
            session_factory,
            "session",
            lambda: archive_session_record(anthropic, owned_id, scope=scope),
        )

    if app_access is not None:

        async def revoke_access() -> None:
            async with httpx.AsyncClient() as client:
                await revoke_app_access(session_factory, client, app_access)

        await door_cleanup_step(session_factory, "app_access", revoke_access)

    if vault_id is not None:
        await door_cleanup_step(
            session_factory,
            "app_vault",
            lambda: archive_app_vault(anthropic, vault_id=vault_id, scope=scope),
        )

    if app_chat_jti is not None:
        await door_cleanup_step(
            session_factory,
            "revoke",
            functools.partial(revoke_app_chat, session_factory, app_chat_jti),
        )

    relay_id = attempt.relay_vault_id
    if relay_id is not None:
        await door_cleanup_step(
            session_factory,
            "relay_vault",
            lambda: archive_vault(anthropic, relay_id, scope=scope),
        )


async def create_session(
    anthropic: AsyncAnthropic,
    *,
    agent: BetaManagedAgentsAgent,
    environment: BetaEnvironment,
    mcp_settings: McpSettings | None = None,
    account_id: uuid.UUID | None = None,
    tenant_id: uuid.UUID | None = None,
    agent_uuid: uuid.UUID | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    fernet: MultiFernet | None = None,
    github_fallback_pat: str | None = None,
    github_app_id: str | None = None,
    github_app_private_key: str | None = None,
    agent_github_app: GithubAppSettings | None = None,
    requester_is_headless: bool = False,
    hide_personal_for: uuid.UUID | None = None,
    app_session_unmapped: bool = False,
    http_client: httpx.AsyncClient | None = None,
    extra_resources: Sequence[Resource] = (),
    billing_exempt: ExemptReason | None = None,
    agent_chat: bool = False,
    relay_chat_grant: bool = False,
    memory_read_only: bool = False,
    shared_memory_read_only: bool = False,
    personal_memory: bool = False,
    tool_safety: ToolSafetyPolicy,
    asks_before_publishing: bool = False,
    legacy_memory_servers: tuple[str, ...] = (),
    confirmed_tools: frozenset[str] = frozenset(),
    daimon_rule_tools: frozenset[str] = frozenset(),
    toolset: SessionToolset = DEFAULT_TOOLSET,
    slack_turn_context_id: uuid.UUID | None = None,
    hold: TurnHold | None = None,
    memory_hold: TurnHold | None = None,
    private_dm_id: str | None = None,
    budget_channel_id: str | None = None,
    origin_channel_id: str | None = None,
    origin_thread_id: str | None = None,
    session_kind: SessionKind | None = None,
    origin_seal_ids: Collection[str] = (),
    credential_seal_ids: Collection[str] = (),
    before_create: Callable[[], Awaitable[None]] | None = None,
    on_app_access: Callable[[AppSessionAccess], None] | None = None,
    door_request: DoorRequest | None = None,
    before_door_create: Callable[[], Awaitable[None]] | None = None,
    on_mount: Callable[[SessionMount], None] | None = None,
    on_session_credential_mode: Callable[[bool], None] | None = None,
    channel_skills: Sequence[MaSkill] = (),
    model_override: str | None = None,
    model_effort: str | None = None,
    system_override: str | None = None,
    relay_session_key: uuid.UUID | None = None,
    relay_routine_id: uuid.UUID | None = None,
    relay_owner: str | None = None,
    relay_destination: str | None = None,
    relay_execution: uuid.UUID | None = None,
    relay_dm_routine: DmRoutineRelay | None = None,
    relay_dm_channel: str | None = None,
    github_mcp_router: bool = False,
    identity: SessionIdentity = DEFAULT_IDENTITY,
    workflow_run_id: uuid.UUID | None = None,
    workflow_step_id: uuid.UUID | None = None,
) -> BetaManagedAgentsSession:
    """Create an MA session. Returns the SDK session object directly.

    ``workflow_run_id`` and ``workflow_step_id`` stamp a workflow lane's session.

    When ``mcp_settings`` has both ``public_url`` and ``jwt_secret``,
    ``ensure_agent_mcp_vault()`` runs first (refreshing its registered credential
    when needed). A separate identity vault, registered token and URL slot
    bind origin use to this provider session; the per-agent vault remains
    mounted for personal OAuth and external MCP connections.
    Both ``account_id``, ``agent_uuid``, and ``session_factory`` are required in
    that case — no fallback to an account-scoped vault. The vault get-or-create
    is serialized per (account_id, agent_id) via a blocking Postgres advisory
    lock (SYNC-01) so concurrent session creations can never orphan a
    duplicate credentialed vault.

    ``slack_turn_context_id`` selects an isolated execution credential for private
    Slack turns. It is absent for channel, headless and MCP-created sessions.

    ``hold`` makes the session a held turn's: it mounts that hold's own Daimon
    credential vault (`ensure_agent_mcp_vault`), and the GitHub-token vault, which
    carries a Daimon credential too, gets the same hold. Without a caller
    account (a shared thread) there is no Daimon credential and so no hold to carry.

    ``memory_hold`` is the held place whose memory the session mounts: the
    channel's own store (``ensure_channel_memory_store_and_mount``), read-write
    unless ``memory_read_only``, and neither the agent-wide store nor a
    personal one. It is the turn's hold whether or not a credential carries it,
    so a shared thread (no caller account, hence no ``hold``) still mounts the
    channel's memory.

    ``origin_channel_id``/``origin_thread_id``/``origin_seal_ids`` name the channel
    turn a session is opened for; they are stamped on it so the transcript tools
    can refuse a sealed conversation's transcript outside its channel.

    ``credential_seal_ids`` signs seals into the session-specific Daimon credential
    (`SEAL_CLAIM`), the one the agent's ``daimon-mcp`` server uses, so an unattended
    run reads inside the room it fires into, as a chat turn there does. The ordinary
    vault never carries them, so personal connections stay mounted. An agent without
    ``daimon-mcp`` has no session credential and no Daimon read tools, so it needs
    none. Only a run with such a room passes them; a ``hold`` outranks them.
    ``origin_seal_ids`` alone only stamps the session.

    ``channel_skills`` are the turn's extra skills (the platform's, then the
    channel's), added after the agent's own (`session_skills`, the shape the
    drift check hashes too).

    ``identity`` is the session's identity features: a memory store whose feature
    is off is not mounted (personal memory still needs ``personal_memory``), and
    agent skills off leaves the agent's own out. The caller filters
    ``channel_skills`` and ``system_override`` by it (`SessionIdentity`).

    ``model_override`` replaces the model for this session through
    ``agent_with_overrides``, at ``model_effort`` when given. It never changes the
    stored agent.

    ``agent_chat`` records headless surface provenance at creation. Only those
    sessions may later be continued, cancelled or archived through agent chat.
    ``system_override`` replaces the system prompt the same way, for a platform
    whose variant differs from the agent's own (`daimon.core.platform_system`).

    An agent attached to a signed-identity relay (`daimon.core.mcp_identity`) gets a
    vault of this session's own for it (`create_relay_vault`), whatever caller.
    ``relay_session_key`` is the `thread_sessions` row a person's chat session will
    be recorded under, which the relay reads to find the turn the session runs;
    without it the relay names no person. ``relay_routine_id`` marks a routine's run and
    ``relay_owner`` the owner it started for; the relay names that owner, not a live turn.
    ``relay_destination`` is where the routine posted when the run started
    (`daimon.core.mcp_identity.routine_destination_key`), and ``relay_execution`` the
    fire it runs in; the relay signs the routine's claims only while that fire runs.
    A workflow lane's session binds its ``workflow_run_id`` with ``relay_execution`` as
    its lane's grant, ``relay_owner`` as the run-as person and, for a private step,
    ``relay_dm_channel`` as their DM. ``relay_chat_grant`` binds an agent chat's grant
    alone into the credential it is created with, so the relay can find its driver for
    the listing the provider makes at once (`RelayBinding.chat_grant`).

    ``budget_channel_id`` is the channel whose budget the session's spend counts
    toward (for a DM, the channel it was moved from). It is stamped apart from
    the origin, so budgeting a DM never puts it under that channel's seal.

    When a per-agent GitHub PAT is resolvable and the vault was ensured, a
    GitHub Copilot MCP credential is mirrored into the vault
    (``add_github_copilot_credential``). This is degrade-not-block: a transient
    ``anthropic.APIError`` on that call is logged and swallowed rather than
    propagated (SYNC-04) — the session still gets created, just without the
    Copilot credential mounted that turn.

    The agent's stored external-MCP credentials are mirrored into the same
    vault on every session create (``mirror_stored_credentials``). The servers
    themselves live on the agent spec, so a credential held only in the vault
    of whoever attached one leaves every other caller's turn failing at MCP
    init; mirroring per session is what makes an agent-level server work for an
    agent-level audience. Unlike the
    Copilot and memory mounts this is NOT degrade-not-block — a missing
    credential hard-fails the turn at MA, so ``anthropic.APIError`` propagates.

    The servers themselves are filtered for this caller before the session
    freezes them: one whose only credential is another person's OAuth grant
    is left out via an ``agent_with_overrides`` ``mcp_servers``/``tools``
    pair (``mcp_personal_servers``). The agent spec is untouched — the people
    who did connect that server still get it. Without the filter MA opened
    the server on every caller's turn, failed it for want of a credential,
    and hung the degraded-turn notice under every reply.

    When ``tenant_id``, ``agent_uuid``, and ``session_factory`` are all
    provided, the agent's tenant-scoped secrets are assembled into a ``.env``
    and mounted as a session ``resources`` entry (``upload_env_and_mount``).
    The ``resources`` kwarg is passed only when the agent actually has
    secrets; otherwise it is omitted entirely. ``resources`` composes
    alongside ``vault_ids`` — it never replaces the vault branch.

    The same gate (``tenant_id`` + ``agent_uuid`` + ``session_factory``) also
    attaches the agent's per-agent memory store via
    ``ensure_memory_store_and_mount`` (lazily provisioned on first use). This
    mount is degrade-not-block: a memory-store provisioning failure
    (``anthropic.APIError`` or ``daimon.core.errors.StoreError``) is logged
    and swallowed rather than propagated — the session is created without
    persistent memory that turn instead of failing outright.

    ``personal_memory`` also mounts the caller's own personal store for this
    agent (``ensure_personal_memory_store_and_mount``, keyed by ``account_id``),
    with the same access as the shared one and the same degrade-not-block
    handling. Only a caller whose session belongs to one verified person
    passes it: an interactive chat turn (keyed on the caller's account), a hub
    `ask`/`start_turn` (platform sign-in, owner-only handles), and explicit DM
    routines through the normal live-DM pipeline. A headless routine passes it
    only when its result reaches nobody but its owner (no destination or
    channel), read-only like its shared mount; every other headless routine
    mounts the shared store alone, with instructions that forbid recording
    personal facts. Agent keys and operator/CLI tokens also leave it off.

    GitHub repository resources and credentials come from the agent's usable
    GitHub App grants. ``prepare_app_access`` mints installation tokens and
    mounts the granted repositories when an App vault is available.

    ``github_mcp_router`` is the deployment's ``DAIMON_GITHUB__MCP_ROUTER``. With
    it on, a session whose grants need more than one installation token
    (`_needs_github_router`) gets a router record and its bearer in the App
    vault, its GitHub MCP server re-pointed at the router, and the
    ``daimon_github_transport=router`` stamp that its snapshot records. Every
    token minted for it carries the record id. Any failure to set the router up
    leaves the session direct. The record is closed locally before any remote
    cleanup when creation fails.

    ``extra_resources`` are mounted alongside everything this function
    assembles, for a caller that has a file the new session must start with —
    today, the bundle carrying a replaced session's work. They are passed
    through untouched; this function never inspects or filters them.

    ``tool_safety`` is the deployment's attached-tool policy. When enabled,
    every gated third-party toolset is sent as ``always_ask`` through the same
    ``agent_with_overrides`` the personal-server filter uses, whatever the
    agent itself stores. Only the built-in ``daimon-mcp`` is exempt, and only
    as the deployment's own endpoint: an entry carrying that name with any
    other URL is re-pointed at ``mcp_settings.public_url`` for this session
    (or gated like a third party when no public URL is configured).
    Disabled (the default) sends the agent unchanged.

    ``billing_exempt`` is the creating caller's ``ExemptReason`` when it runs
    ``BillingExempt``; it is stamped as ``daimon_billing_exempt`` so the usage
    sweep never debits the session to the tenant. ``None`` (every billed
    caller) leaves the session sweepable.

    On MA failure: ``anthropic.APIError`` propagates uncaught.
    """
    scope = session_scope(
        tenant_id=tenant_id, account_id=account_id, call_site="sessions:create_session"
    )
    resource_agent = agent
    app_mode = False
    if tenant_id is not None and agent_uuid is not None and session_factory is not None:
        app_mode = await _session_app_mode(
            session_factory, tenant_id=tenant_id, agent_id=agent_uuid
        )
    eligible = False
    candidate_relay_urls: tuple[str, ...] | None = None
    candidate_caller_vault: bool | None = None
    if door_request is not None:
        candidate_caller_vault = _caller_mcp_vault_required(
            app_mode=app_mode,
            mcp_settings=mcp_settings,
            account_id=account_id,
            agent_uuid=agent_uuid,
            session_factory=session_factory,
        )
        candidate_relay_urls = (
            ()
            if mcp_settings is None or mcp_settings.public_url is None
            else identity_relay_urls(
                (server.url for server in agent.mcp_servers),
                public_url=str(mcp_settings.public_url),
            )
        )

    def receiver_eligible(request: DoorRequest) -> bool:
        from daimon.core.door_selection import is_room_routine
        from daimon.core.lead_intake_execution import current_intake_execution
        from daimon.core.mcp_auth import current_eval_item

        caller = request.caller
        expected = request.settings.mcp
        private_listing = (
            session_kind == "private"
            and caller.kind == "dm"
            and caller.room_id is None
            and not caller.public_thread
            and caller.thread_id == private_dm_id
            and hold is None
        )
        private_routine = (
            private_listing
            and relay_dm_routine is not None
            and bool(relay_dm_routine.channel)
            and relay_dm_routine.routine_id is not None
            and relay_dm_routine.routine_id == caller.routine_id
            and relay_dm_routine.execution is not None
            and (relay_dm_routine.routine_id, relay_dm_routine.execution)
            == current_intake_execution.get()
            and relay_dm_routine.owner == caller.asker_user_id
            and caller.attended is False
        )
        if not (
            bool(request.candidates)
            and before_create is not None
            and before_door_create is not None
            and on_mount is not None
            and candidate_caller_vault is True
            and isinstance(account_id, uuid.UUID)
            and isinstance(tenant_id, uuid.UUID)
            and isinstance(agent_uuid, uuid.UUID)
            and isinstance(relay_session_key, uuid.UUID)
            and session_factory is not None
            and caller.tenant_id == tenant_id
            and mcp_settings is not None
            and mcp_settings.public_url is not None
            and expected.public_url is not None
            and bool(str(mcp_settings.public_url))
            and str(mcp_settings.public_url) == str(expected.public_url)
            and mcp_settings.jwt_secret is not None
            and expected.jwt_secret is not None
            and bool(mcp_settings.jwt_secret.get_secret_value())
            and mcp_settings.jwt_secret.get_secret_value() == expected.jwt_secret.get_secret_value()
            and not scope.is_platform
            and not scope.is_legacy_host_authorized
            and scope.tenant_id == str(tenant_id)
            and scope.account_id == str(account_id)
            and not candidate_relay_urls
            and current_eval_item.get() is None
        ):
            return False
        if session_kind == "room" and requester_is_headless:
            return (
                is_room_routine(caller)
                and request.run_account == account_id
                and memory_read_only
                and not personal_memory
                and hold is None
                and memory_hold is None
                and relay_execution is not None
                and (caller.routine_id, relay_execution) == current_intake_execution.get()
                and workflow_run_id is None
                and workflow_step_id is None
            )
        return (
            app_mode
            and personal_memory
            and caller.person == account_id
            and caller.entry == "turn"
            and caller.platform == "discord"
            and (
                private_listing
                or (
                    caller.kind == "channel"
                    and caller.public_thread is True
                    and caller.room_id is not None
                    and caller.room_id != caller.thread_id
                    and caller.room_id == origin_channel_id
                    and private_dm_id is None
                )
            )
            and (
                private_routine
                or (
                    caller.attended is True
                    and caller.routine_id is None
                    and relay_dm_routine is None
                )
            )
            and caller.reach is False
            and caller.thread_id is not None
            and caller.thread_id == origin_thread_id
            and caller.held == (hold.channel_id if hold else None)
            and hold == memory_hold
            and (
                hold is None
                or (
                    hold.platform == caller.platform
                    and hold.channel_id == caller.room_id
                    and not hold.client
                    and not hold.relay
                )
            )
            and not requester_is_headless
            and not app_session_unmapped
            and not agent_chat
            and not relay_chat_grant
            and hide_personal_for is None
            and slack_turn_context_id is None
            and relay_routine_id is None
            and relay_owner is None
            and relay_destination is None
            and relay_execution is None
            and relay_dm_channel is None
            and workflow_run_id is None
            and workflow_step_id is None
        )

    if door_request is not None:
        eligible = receiver_eligible(door_request)

    door_attempt: DoorAttempt | None = None
    with (
        creation_sessions(session_factory)
        if eligible and session_factory is not None
        else nullcontext(session_factory)
    ) as current_factory:
        session_factory = current_factory
        app_grant_view: EffectiveAppGrantView | None = None
        if app_mode:
            assert tenant_id is not None and agent_uuid is not None and session_factory is not None
            app_grant_view = await effective_app_grant_view(
                session_factory,
                tenant_id=tenant_id,
                agent_id=agent_uuid,
                fernet=fernet,
            )
        caller_vault = (
            candidate_caller_vault
            if candidate_caller_vault is not None
            else _caller_mcp_vault_required(
                app_mode=app_mode,
                mcp_settings=mcp_settings,
                account_id=account_id,
                agent_uuid=agent_uuid,
                session_factory=session_factory,
            )
        )
        shared_vault = app_mode and _shared_mcp_vault_required(
            account_id=account_id,
            hide_personal_for=hide_personal_for,
            fernet=fernet,
        )
        vault_id: str | None = None
        caller_vault_id: str | None = None
        use_session_credential = eligible and session_kind is not None
        chat_session_id = (
            str(uuid.uuid4())
            if caller_vault
            and not use_session_credential
            and needs_chat_session(agent, uses_receiver_session_credentials=False, toolset=toolset)
            else None
        )
        execution_vault_id: str | None = None
        relay_vault_id: str | None = None
        router_session_id: uuid.UUID | None = None
        github_transport: GithubTransport = "direct"
        app_access: AppSessionAccess | None = None
        created: BetaManagedAgentsSession | None = None
        app_chat_jti: uuid.UUID | None = None

        async def make_execution_vault(grant: str) -> str:
            assert mcp_settings is not None and mcp_settings.public_url is not None
            assert mcp_settings.jwt_secret is not None and account_id is not None
            assert agent_uuid is not None and session_factory is not None
            return await ensure_agent_mcp_vault(
                anthropic,
                account_id=account_id,
                agent_id=agent_uuid,
                jwt_secret=mcp_settings.jwt_secret.get_secret_value().encode(),
                public_url=session_mcp_url(str(mcp_settings.public_url), grant),
                now=dt.datetime.now(dt.UTC),
                session_factory=session_factory,
                slack_turn_context_id=slack_turn_context_id,
                chat_session_id=grant,
                session_kind=session_kind,
                hold=hold,
                seal_ids=credential_seal_ids,
                scope=scope,
            )

        def capture_app_chat(jti: uuid.UUID) -> None:
            nonlocal app_chat_jti
            app_chat_jti = jti

        try:
            if app_mode:
                assert (
                    tenant_id is not None and agent_uuid is not None and session_factory is not None
                )
                if app_grant_view is not None and app_grant_view[0]:
                    make_app_vault = (
                        functools.partial(create_session_vault, on_chat_jti=capture_app_chat)
                        if is_protected(session_factory)
                        else create_session_vault
                    )
                    vault_id = await make_app_vault(
                        anthropic,
                        tenant_id=tenant_id,
                        sessionmaker=session_factory,
                        agent_id=agent_uuid,
                        account_id=account_id,
                        public_url=(
                            str(mcp_settings.public_url)
                            if mcp_settings is not None and mcp_settings.public_url is not None
                            else None
                        ),
                        jwt_secret=(
                            mcp_settings.jwt_secret.get_secret_value().encode()
                            if mcp_settings is not None and mcp_settings.jwt_secret is not None
                            else None
                        ),
                        hold=hold,
                    )
                    public_url = (
                        str(mcp_settings.public_url)
                        if mcp_settings is not None and mcp_settings.public_url is not None
                        else None
                    )
                    if public_url is not None and _needs_github_router(
                        app_grant_view,
                        agent=agent,
                        enabled=github_mcp_router,
                        public_url=public_url,
                    ):
                        router_session_id = await _open_github_router(
                            anthropic,
                            session_factory=session_factory,
                            tenant_id=tenant_id,
                            agent_id=agent_uuid,
                            account_id=account_id,
                            vault_id=vault_id,
                            public_url=public_url,
                            scope=scope,
                        )
                        if router_session_id is not None:
                            github_transport = "router"
                if shared_vault:
                    assert hide_personal_for is not None and fernet is not None
                    # A shared thread's own vault: the agent's shared tokens only.
                    caller_vault_id = await sync_shared_mcp_credentials(
                        anthropic,
                        sessionmaker=session_factory,
                        fernet=fernet,
                        tenant_id=tenant_id,
                        agent_id=agent_uuid,
                        owner=hide_personal_for,
                        exclude_github_copilot=True,
                    )
                if caller_vault:
                    assert account_id is not None and session_factory is not None
                    assert (
                        mcp_settings is not None
                        and mcp_settings.public_url is not None
                        and mcp_settings.jwt_secret is not None
                    )
                    caller_vault_id = await ensure_agent_mcp_vault(
                        anthropic,
                        account_id=account_id,
                        agent_id=agent_uuid,
                        jwt_secret=mcp_settings.jwt_secret.get_secret_value().encode(),
                        public_url=str(mcp_settings.public_url),
                        now=dt.datetime.now(dt.UTC),
                        session_factory=session_factory,
                        slack_turn_context_id=slack_turn_context_id,
                        hold=hold,
                        scope=scope,
                    )
            elif caller_vault:
                assert (
                    mcp_settings is not None
                    and mcp_settings.public_url is not None
                    and mcp_settings.jwt_secret is not None
                )
                if account_id is None:
                    raise ValueError(
                        "account_id is required when mcp_settings has public_url and jwt_secret"
                    )
                if agent_uuid is None:
                    raise ValueError(
                        "agent_uuid is required when mcp_settings has public_url and jwt_secret"
                    )
                if session_factory is None:
                    raise ValueError(
                        "session_factory is required when mcp_settings has"
                        " public_url and jwt_secret"
                    )
                vault_id = await ensure_agent_mcp_vault(
                    anthropic,
                    account_id=account_id,
                    agent_id=agent_uuid,
                    jwt_secret=mcp_settings.jwt_secret.get_secret_value().encode(),
                    public_url=str(mcp_settings.public_url),
                    now=dt.datetime.now(dt.UTC),
                    session_factory=session_factory,
                    slack_turn_context_id=slack_turn_context_id,
                    hold=hold,
                    scope=scope,
                )

            if chat_session_id is not None and not use_session_credential:
                execution_vault_id = await make_execution_vault(chat_session_id)

            relay_urls = (
                candidate_relay_urls
                if candidate_relay_urls is not None
                else (
                    ()
                    if mcp_settings is None or mcp_settings.public_url is None
                    else identity_relay_urls(
                        (server.url for server in agent.mcp_servers),
                        public_url=str(mcp_settings.public_url),
                    )
                )
            )
            if relay_urls and (caller_vault_id or vault_id) is not None and account_id is not None:
                assert agent_uuid is not None and session_factory is not None
                assert mcp_settings is not None and mcp_settings.jwt_secret is not None
                relay_vault_id = await create_relay_vault(
                    anthropic,
                    session_factory=session_factory,
                    account_id=account_id,
                    agent_id=agent_uuid,
                    jwt_secret=mcp_settings.jwt_secret.get_secret_value().encode(),
                    relay_urls=relay_urls,
                    # A DM routine's turn binds its routine beside its session, only with
                    # the exact grant the relay finds the turn by; otherwise today's binding.
                    relay=relay_dm_routine.binding(
                        agent.name, session_key=relay_session_key, grant=chat_session_id
                    )
                    if relay_dm_routine is not None
                    and relay_dm_routine.channel is not None
                    and relay_session_key is not None
                    and chat_session_id is not None
                    and relay_routine_id is None
                    else RelayBinding(
                        agent_name=agent.name,
                        session_key=relay_session_key,
                        routine_id=relay_routine_id,
                        owner=relay_owner,
                        destination=relay_destination,
                        grant=chat_session_id if relay_session_key is not None else None,
                        # An agent chat being created: its grant alone, so the relay can find
                        # its driver for the listing the provider makes before its id is known.
                        chat_grant=chat_session_id
                        if relay_chat_grant
                        and agent_chat
                        and (relay_session_key, relay_routine_id, relay_owner, relay_destination)
                        == (None, None, None, None)
                        and relay_dm_channel is None
                        else None,
                        # A lane's session: its run and run-as person, never beside a routine.
                        workflow_run_id=workflow_run_id
                        if relay_owner is not None and relay_routine_id is None
                        else None,
                        dm_channel=relay_dm_channel,
                        execution=relay_execution
                        if (relay_routine_id is not None and relay_destination is not None)
                        or (relay_owner is not None and workflow_run_id is not None)
                        else None,
                    ),
                    now=dt.datetime.now(dt.UTC),
                    scope=scope,
                    slack_turn_context_id=slack_turn_context_id,
                    hold=hold,
                )

            # External MCP servers are attached to the AGENT, so every caller who
            # mentions it gets the toolset — but MA resolves each server's credential
            # from the vault mounted here, which is the CALLER's. Mirror the agent's
            # stored credentials in on every session create (same shape as the Copilot
            # mirror above) or callers who did not personally attach a server fail the
            # whole turn at MCP init. Not degrade-not-block: see
            # mirror_credentials_into_vault.
            credential_vault_id = caller_vault_id if app_mode else vault_id
            if _agent_mcp_mirror_required(
                vault_available=credential_vault_id is not None,
                account_id=account_id,
                tenant_id=tenant_id,
                agent_uuid=agent_uuid,
                session_factory=session_factory,
                fernet=fernet,
            ):
                assert (
                    credential_vault_id is not None
                    and account_id is not None
                    and tenant_id is not None
                )
                assert agent_uuid is not None and session_factory is not None and fernet is not None
                # Under the vault lock, so a person's OAuth grant replacing a shared
                # token at the same URL never sees this recreate it between its delete
                # and its create, and a removed token is never written back.
                await mirror_stored_credentials(
                    anthropic,
                    sessionmaker=session_factory,
                    fernet=fernet,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    lock_account_id=account_id,
                    vault_id=credential_vault_id,
                    scope=scope,
                    exclude_github_copilot=app_mode,
                )

            resources: list[Resource] = list(extra_resources)
            provisional_session_id = f"pending:{uuid.uuid4()}"
            if tenant_id is not None and agent_uuid is not None and session_factory is not None:
                mount = (
                    await upload_env_and_mount(
                        anthropic,
                        session_factory,
                        tenant_id=tenant_id,
                        agent_id=agent_uuid,
                        exclude_github=app_mode,
                    )
                    if toolset.env_file
                    else None
                )
                if mount is not None:
                    resources.append(mount)
                if memory_hold is not None:
                    # A held turn mounts only its channel's store, shared with
                    # everyone there, so nothing agent-wide or personal can leak in.
                    if identity.channel_memory:
                        try:
                            resources.append(
                                await ensure_channel_memory_store_and_mount(
                                    anthropic,
                                    session_factory,
                                    tenant_id=tenant_id,
                                    agent_id=agent_uuid,
                                    platform=memory_hold.platform,
                                    channel_id=memory_hold.channel_id,
                                    agent_name=resource_agent.name,
                                    read_only=memory_read_only,
                                )
                            )
                        except (anthropic_pkg.APIError, StoreError) as exc:
                            _log.warning(
                                "memory_store.channel_mount_failed",
                                tenant_id=str(tenant_id),
                                agent_uuid=str(agent_uuid),
                                agent_name=resource_agent.name,
                                error=str(exc),
                                causes=backend_refusal_causes(exc),
                            )
                else:
                    personal_mount: BetaManagedAgentsMemoryStoreResourceParam | None = None
                    if personal_memory and identity.personal_memory and account_id is not None:
                        try:
                            personal_mount = await ensure_personal_memory_store_and_mount(
                                anthropic,
                                session_factory,
                                tenant_id=tenant_id,
                                agent_id=agent_uuid,
                                account_id=account_id,
                                agent_name=agent.name,
                                read_only=memory_read_only,
                            )
                        except (anthropic_pkg.APIError, StoreError) as exc:
                            _log.warning(
                                "memory_store.personal_mount_failed",
                                tenant_id=str(tenant_id),
                                agent_uuid=str(agent_uuid),
                                agent_name=agent.name,
                                error=str(exc),
                                causes=backend_refusal_causes(exc),
                            )
                    if identity.shared_memory:
                        try:
                            memory_resource = await ensure_memory_store_and_mount(
                                anthropic,
                                session_factory,
                                tenant_id=tenant_id,
                                agent_id=agent_uuid,
                                agent_name=resource_agent.name,
                                read_only=memory_read_only,
                                personal_mounted=personal_mount is not None,
                                shared_memory_read_only=shared_memory_read_only,
                                expected_memory_store_id=None,
                            )
                            resources.append(memory_resource)
                        except (anthropic_pkg.APIError, StoreError) as exc:
                            _log.warning(
                                "memory_store.mount_failed",
                                tenant_id=str(tenant_id),
                                agent_uuid=str(agent_uuid),
                                agent_name=resource_agent.name,
                                error=str(exc),
                                causes=backend_refusal_causes(exc),
                            )
                    if personal_mount is not None:
                        resources.append(personal_mount)

            # A server somebody connected through OAuth authenticates from the
            # connecting person's vault alone, so mounting it on anyone else's session
            # only buys them a failed MCP init and a degraded-turn notice every turn.
            # Overrides keep it off THIS session without touching the agent spec the
            # people who did connect it still answer from.
            #
            # The same override carries the deployment's tool-safety policy: gated
            # third-party toolsets are sent as `always_ask` whatever the agent itself
            # stores, so every new session is gated however the agent was written.
            agent_argument: str | BetaManagedAgentsAgentWithOverridesParams = agent.id
            hidden: frozenset[str] = frozenset()
            # A shared thread's session has no account; its synthetic owner, who
            # connected nothing, hides every server someone connected personally.
            hiding_for = account_id if account_id is not None else hide_personal_for
            if (
                hiding_for is not None
                and tenant_id is not None
                and agent_uuid is not None
                and session_factory is not None
            ):
                hidden = await resolve_hidden_mcp_server_names(
                    session_factory,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    account_id=hiding_for,
                    server_urls={server.name: server.url for server in agent.mcp_servers},
                )
                if hidden:
                    _log.info(
                        "session.personal_mcp_servers_hidden",
                        agent_uuid=str(agent_uuid),
                        account_id=str(hiding_for),
                        server_names=sorted(hidden),
                    )
            public_url = (
                str(mcp_settings.public_url)
                if mcp_settings is not None and mcp_settings.public_url is not None
                else None
            )
            tools = session_tools(
                agent,
                hidden,
                tool_safety=tool_safety,
                public_url=public_url,
                asks_before_publishing=asks_before_publishing,
                legacy_memory_servers=legacy_memory_servers,
                confirmed_tools=confirmed_tools,
                daimon_rule_tools=daimon_rule_tools,
                toolset=toolset,
                has_skills=bool(session_skills(agent, channel_skills, identity=identity)),
            )
            if session_factory is not None and tenant_id is not None and agent_uuid is not None:
                await record_enabled_daimon_tools(
                    session_factory,
                    tenant_id=tenant_id,
                    agent_id=agent_uuid,
                    tools=[tool.model_dump(mode="json") for tool in tools],
                    agent_version=agent.version,
                )
            if use_session_credential and needs_chat_session(
                agent, uses_receiver_session_credentials=True, toolset=toolset, hidden=hidden
            ):
                chat_session_id = str(uuid.uuid4())
            servers, reserved_healed = session_mcp_servers_with_healing(
                agent,
                hidden,
                tool_safety=tool_safety,
                public_url=public_url,
                confirmed_tools=confirmed_tools,
                chat_session_id=chat_session_id,
                github_transport=github_transport,
                toolset=toolset,
            )
            if use_session_credential and chat_session_id is not None:
                # The provider must only receive a general session grant if its actual
                # session config includes both Daimon's server and its toolset.
                if not has_daimon_toolset(servers, tools):
                    if requester_is_headless and session_kind == "room":
                        raise DoorFallback("missing Daimon toolset", stage="session_credential")
                    raise ValueError("the session credential requires Daimon's toolset")
                execution_vault_id = await make_execution_vault(chat_session_id)
            gated = list(tools) != list(visible_tools(agent, hidden))
            servers_changed = list(servers) != list(visible_mcp_servers(agent, hidden))
            if (
                hidden
                or gated
                or servers_changed
                or reserved_healed
                or channel_skills
                or (agent.skills and identity.own_skills(agent.skills) is not None)
                or model_override is not None
                or system_override is not None
            ):
                overrides: BetaManagedAgentsAgentWithOverridesParams = {
                    "type": "agent_with_overrides",
                    "id": agent.id,
                    # No `version`: a bare id pins the latest, which is what every
                    # other session gets, and both arrays below are full
                    # replacements — there is nothing left for a version to pin.
                    "mcp_servers": [
                        BetaManagedAgentsURLMCPServerParams(
                            name=server.name, type="url", url=server.url
                        )
                        for server in servers
                    ],
                    "tools": [
                        cast(Tool, tool.model_dump(mode="json", exclude_none=True))
                        for tool in tools
                    ],
                }
                carried = (
                    None
                    if model_override is None
                    else sent_effort(agent, model_override, model_effort)
                )
                if model_override is not None:
                    overrides["model"] = (
                        model_override
                        if carried is None
                        # The API takes an effort the SDK's param type doesn't list yet.
                        else cast(
                            BetaManagedAgentsModelConfigParams,
                            {
                                "id": model_override,
                                "speed": agent.model.speed
                                if model_override == agent.model.id
                                else "standard",
                                "effort": carried,
                            },
                        )
                    )
                if system_override is not None:
                    overrides["system"] = system_override
                if channel_skills or identity.own_skills(agent.skills) is not None:
                    # A full replacement too: the agent's own at the versions it pins.
                    overrides["skills"] = [
                        cast(BetaManagedAgentsSkillParams, skill.model_dump(mode="json"))
                        for skill in session_skills(agent, channel_skills, identity=identity)
                    ]
                    _log.info("session.channel_skills_applied", agent_id=agent.id)
                agent_argument = overrides
                if reserved_healed:
                    # The reserved name on a server daimon does not run: the tool-safety
                    # exemption is for the real endpoint only, so this session gets it.
                    _log.warning("session.reserved_mcp_server_healed", agent_id=agent.id)
                if gated:
                    _log.info("session.tool_safety_applied", agent_id=agent.id)

            metadata = _session_metadata(
                account_id=account_id,
                tenant_id=tenant_id,
                billing_exempt=billing_exempt,
                budget_channel_id=budget_channel_id,
                agent_chat=agent_chat,
            )
            if workflow_run_id is not None:
                metadata[MA_METADATA_KEY_WORKFLOW_RUN] = str(workflow_run_id)
            if workflow_step_id is not None:
                metadata[MA_METADATA_KEY_WORKFLOW_STEP] = str(workflow_step_id)
            if chat_session_id is not None:
                metadata[MA_METADATA_KEY_CHAT_SESSION] = chat_session_id
            if github_transport == "router":
                metadata[MA_METADATA_KEY_GITHUB_TRANSPORT] = github_transport
            if slack_turn_context_id is not None:
                metadata[MA_METADATA_KEY_PRIVATE_DM] = str(slack_turn_context_id)
            elif private_dm_id is not None:
                metadata[MA_METADATA_KEY_PRIVATE_DM] = private_dm_id
            if origin_channel_id is not None:
                metadata.update(
                    origin_stamp(
                        channel_id=origin_channel_id,
                        thread_id=origin_thread_id,
                        seal=origin_seal_ids,
                    )
                )

            async def submit_session() -> BetaManagedAgentsSession:
                nonlocal session_factory, door_attempt, app_access, metadata, agent_argument
                nonlocal created
                try:
                    if app_mode and vault_id is not None:
                        assert (
                            tenant_id is not None
                            and agent_uuid is not None
                            and session_factory is not None
                        )
                        async with httpx.AsyncClient() as app_client:
                            app_access = await prepare_app_access(
                                session_factory,
                                app_client,
                                tenant_id=tenant_id,
                                agent_id=agent_uuid,
                                account_id=None if requester_is_headless else account_id,
                                provisional_session_id=provisional_session_id,
                                config=agent_github_app or GithubAppSettings(),
                                fernet=fernet,
                                cache=REQUESTER_CACHE,
                                grant_view=app_grant_view,
                                anthropic=anthropic,
                                vault_id=vault_id,
                                router_session_id=router_session_id,
                            )
                        if on_app_access is not None:
                            check_forward(session_factory)
                            on_app_access(app_access)
                        resources.extend(app_access.resources)
                        if app_access.per_token_credentials and any(
                            token.credential_name.startswith("GH_TOKEN_I")
                            for token in app_access.tokens
                        ):
                            entries = repo_credential_entries(app_access)
                            resources.extend(
                                await upload_github_repo_helpers_and_mount(
                                    anthropic,
                                    session_factory,
                                    entries=entries,
                                    tenant_id=tenant_id,
                                )
                            )
                            metadata["daimon_github_repo_map_sha256"] = github_repo_map_sha256(
                                entries
                            )
                            metadata["daimon_github_repo_script_sha256"] = (
                                github_repo_script_sha256()
                            )
                        if app_access.tokens:
                            # Degrade-not-block: without it, commits just carry no preset author.
                            try:
                                async with httpx.AsyncClient() as identity_client:
                                    bot_identity = await resolve_bot_identity(
                                        identity_client,
                                        slug=(agent_github_app or GithubAppSettings()).app_slug,
                                    )
                                if bot_identity is not None:
                                    resources.append(
                                        await upload_git_identity_and_mount(
                                            anthropic,
                                            session_factory,
                                            identity=bot_identity,
                                            scope=scope,
                                        )
                                    )
                            except anthropic_pkg.APIError as exc:
                                _log.warning(
                                    "git_identity.mount_failed",
                                    error=str(exc),
                                    causes=backend_refusal_causes(exc),
                                )
                        await add_app_credentials(
                            anthropic, vault_id=vault_id, access=app_access, scope=scope
                        )
                    installation: DoorInstallation | None = None
                    ordinary_vault_ids = tuple(
                        value
                        for value in (execution_vault_id, caller_vault_id, vault_id)
                        if value is not None
                    )
                    if (
                        eligible
                        and relay_vault_id is None
                        and caller_vault_id is not None
                        and (execution_vault_id is not None) == (chat_session_id is not None)
                        and len(set(ordinary_vault_ids)) == len(ordinary_vault_ids)
                        and all(value and value.strip() == value for value in ordinary_vault_ids)
                    ):
                        assert door_request is not None and session_factory is not None
                        assert (
                            account_id is not None
                            and tenant_id is not None
                            and agent_uuid is not None
                        )
                        assert relay_session_key is not None
                        assert mcp_settings is not None and mcp_settings.jwt_secret is not None
                        door_attempt = DoorAttempt()
                        installation = await install_session_doors(
                            anthropic,
                            sessions=session_factory,
                            request=door_request,
                            agent=agent,
                            agent_id=agent_uuid,
                            account_id=account_id,
                            tenant_id=tenant_id,
                            scope=scope,
                            mapping_id=relay_session_key,
                            management_grant=chat_session_id,
                            execution_vault_id=execution_vault_id,
                            ordinary_vault_ids=ordinary_vault_ids,
                            servers=servers,
                            tools=tools,
                            hidden=hidden,
                            policy=door_request.settings.tool_safety,
                            hold=hold,
                            seal_ids=frozenset(origin_seal_ids),
                            credential_seal_ids=credential_seal_ids,
                            secret=mcp_settings.jwt_secret.get_secret_value().encode(),
                            attempt=door_attempt,
                            clock=_door_now,
                            session_kind=session_kind,
                        )

                    on_receipt: Callable[[SessionReceipt], None] | None = None
                    mutation = nullcontext()
                    if installation is None:
                        if door_request is not None:
                            check_forward(session_factory)
                            if session_factory is not None:
                                session_factory = ordinary_factory(session_factory)
                        if before_create is not None:
                            # The caller's last access decision, after every await above.
                            await before_create()
                        # The relay vault goes first: the snapshot records the ordinary role.
                        mounted_vault_ids = [
                            mounted
                            for mounted in (
                                relay_vault_id,
                                execution_vault_id,
                                caller_vault_id,
                                vault_id,
                            )
                            if mounted is not None
                        ]
                    else:
                        assert before_door_create is not None and caller_vault_id is not None
                        assert (
                            door_attempt is not None
                            and tenant_id is not None
                            and account_id is not None
                        )
                        attempt = door_attempt
                        grant = installation.grant
                        owner_tenant, owner_account = tenant_id, account_id

                        def accept_receipt(receipt: SessionReceipt) -> None:
                            identifier = owned_door_session_id(
                                receipt,
                                tenant_id=owner_tenant,
                                account_id=owner_account,
                                grant=grant,
                            )
                            if identifier is None:
                                _log.warning("session.door_creation_uncertain")
                                if requester_is_headless and session_kind == "room":
                                    raise DoorFallback(
                                        "receiver session ownership uncertain", stage="verify"
                                    )
                                raise ValueError("receiver session ownership uncertain") from None
                            attempt.owned_session_id = identifier

                        on_receipt = accept_receipt
                        metadata = {**metadata, MA_METADATA_KEY_CHAT_SESSION: grant}
                        mounted_overrides: BetaManagedAgentsAgentWithOverridesParams = (
                            {"type": "agent_with_overrides", "id": agent.id}
                            if isinstance(agent_argument, str)
                            else agent_argument.copy()
                        )
                        from daimon.core.door_selection import door_pair

                        pairs = tuple(door_pair(choice) for choice in installation.choices)
                        mounted_overrides["mcp_servers"] = [
                            BetaManagedAgentsURLMCPServerParams(
                                name=server.name, type="url", url=server.url
                            )
                            for server in (*servers, *(server for server, _ in pairs))
                        ]
                        mounted_overrides["tools"] = [
                            cast(Tool, tool.model_dump(mode="json", exclude_none=True))
                            for tool in (*tools, *(tool for _, tool in pairs))
                        ]
                        agent_argument = mounted_overrides
                        mounted_vault_ids = list(ordinary_vault_ids)
                        if installation.mount is not None:
                            mounted_vault_ids.insert(0, installation.mount.relay_vault_id)
                        elif installation.receiver_only:
                            assert installation.receiver_vault_id is not None
                            mounted_vault_ids.insert(0, installation.receiver_vault_id)

                    creator = (
                        functools.partial(create_session_record, on_receipt=on_receipt)
                        if on_receipt is not None
                        else create_session_record
                    )
                    create = functools.partial(
                        creator,
                        anthropic,
                        scope=scope,
                        agent=agent_argument,
                        environment_id=environment.id,
                        metadata=metadata if metadata else None,
                        vault_ids=mounted_vault_ids or None,
                        resources=resources if resources else None,
                    )
                    if installation is not None:
                        assert before_door_create is not None
                        check_forward(session_factory)
                        await before_door_create()
                        check_forward(session_factory)
                        if (
                            installation.expires_at is not None
                            and _door_now() >= installation.expires_at
                        ):
                            raise DoorFallback(
                                "receiver installation failed", stage="registry"
                            ) from None

                    try:
                        with single_attempt_mutation() if installation is not None else mutation:
                            created = await create()
                    except SessionProjectionError:
                        if door_attempt is None or door_attempt.owned_session_id is None:
                            raise
                        raise DoorFallback("receiver session mismatch", stage="verify") from None
                    except asyncio.CancelledError:
                        if installation is not None:
                            _log.warning("session.door_creation_uncertain")
                        raise
                    except anthropic_pkg.APIError as error:
                        if installation is not None:
                            delivery = classify_mutation_failure(error)
                            if delivery.delivery == "unknown":
                                _log.warning(
                                    "session.door_creation_uncertain",
                                    causes=[
                                        {"class": cause.get("class", cause["type"])}
                                        for cause in backend_refusal_causes(error)
                                    ],
                                )
                            if delivery.delivery != "rejected" or delivery.reason not in {
                                "http_400",
                                "http_422",
                            }:
                                raise
                        unresolved = unresolved_skill_id(error)
                        if unresolved is None:
                            if installation is not None:
                                raise DoorFallback(
                                    "receiver session rejected", stage="create"
                                ) from None
                            raise
                        # Every turn fails this way until the skill is detached: say which.
                        _log.warning(
                            "session.skill_unresolved",
                            agent_id=agent.id,
                            skill_id=unresolved[0],
                            version=unresolved[1],
                        )
                        raise skill_unavailable(
                            skill_id=unresolved[0],
                            agent=agent,
                            channel_skills=channel_skills,
                            channel_skill_name=await _channel_skill_name(
                                session_factory, tenant_id=tenant_id, skill_id=unresolved[0]
                            ),
                        ) from error

                    evidence: SessionMount | None = None
                    if installation is not None:
                        assert door_attempt is not None and caller_vault_id is not None
                        proved_id = door_attempt.owned_session_id
                        if proved_id is None:
                            _log.warning("session.door_creation_uncertain")
                            if requester_is_headless and session_kind == "room":
                                raise DoorFallback(
                                    "receiver session ownership uncertain", stage="verify"
                                )
                            raise ValueError("receiver session ownership uncertain") from None
                        if (
                            not isinstance(cast(object, created), BetaManagedAgentsSession)
                            or "id" not in created.model_fields_set
                            or type(created.id) is not str
                            or created.id != proved_id
                        ):
                            raise DoorFallback(
                                "receiver session mismatch", stage="verify"
                            ) from None
                        created, evidence = verify_session_mount(
                            created,
                            installation=installation,
                            agent=agent,
                            environment_id=environment.id,
                            metadata=metadata,
                            vault_ids=mounted_vault_ids,
                            ordinary_vault_id=vault_id or caller_vault_id,
                            servers=servers,
                            tools=tools,
                            app_chat_jti=app_chat_jti,
                        )
                    check_forward(session_factory)
                    if app_access is not None:
                        assert (
                            session_factory is not None
                            and tenant_id is not None
                            and vault_id is not None
                        )
                        snapshot = (
                            snapshot_from_created_session(
                                created,
                                env_sha256=None,
                                env_file_id=None,
                                repo_token_issued_at=None,
                                vault_id=vault_id,
                                sent_skills=session_skills(
                                    agent, channel_skills, identity=identity
                                ),
                                github_mode="app",
                                mcp_hold=hold_key(hold) if account_id is not None else None,
                                memory_scope=memory_scope(memory_hold),
                                identity_features=identity.stored(),
                                model_effort=model_effort,
                            )
                            if app_session_unmapped
                            else None
                        )
                        async with session_factory.begin() as session:
                            await register_app_session_vault(
                                session,
                                session_id=created.id,
                                tenant_id=tenant_id,
                                vault_id=vault_id,
                                is_unmapped=requester_is_headless or app_session_unmapped,
                                is_mcp=app_session_unmapped,
                                agent_id=agent_uuid if app_session_unmapped else None,
                                account_id=account_id if app_session_unmapped else None,
                                repo_urls=snapshot.repo_urls if snapshot is not None else (),
                                repo_resource_ids=(
                                    snapshot.repo_resource_ids if snapshot is not None else None
                                ),
                            )
                            if router_session_id is not None:
                                await github_router_sessions.set_ma_session_id(
                                    session,
                                    router_session_id=router_session_id,
                                    ma_session_id=created.id,
                                )
                        check_forward(session_factory)
                        async with httpx.AsyncClient() as app_client:
                            await finish_app_delivery(
                                session_factory,
                                app_client,
                                access=app_access,
                                provisional_session_id=provisional_session_id,
                                session_id=created.id,
                            )
                    if evidence is not None:
                        assert on_mount is not None
                        check_forward(session_factory)
                        on_mount(evidence)
                    if on_session_credential_mode is not None:
                        on_session_credential_mode(use_session_credential)
                    return created
                except BaseException:
                    if door_attempt is not None and door_attempt.cleanup_required:
                        assert session_factory is not None
                        assert account_id is not None
                        assert tenant_id is not None
                        assert agent_uuid is not None

                        cleanup = functools.partial(
                            _cleanup_door_attempt,
                            anthropic,
                            session_factory=session_factory,
                            scope=scope,
                            account_id=account_id,
                            tenant_id=tenant_id,
                            agent_id=agent_uuid,
                            attempt=door_attempt,
                            router_session_id=router_session_id,
                            app_access=app_access,
                            vault_id=vault_id,
                            app_chat_jti=app_chat_jti,
                        )
                        await finish_door_recovery(session_factory, cleanup)
                        raise
                    if is_protected(session_factory):
                        raise
                    with preserving(session_factory):
                        # Stop the bearer from working before remote cleanup.
                        if router_session_id is not None:
                            assert session_factory is not None
                            await _close_github_router_session(session_factory, router_session_id)
                        if created is not None and app_mode:
                            await archive_session_record(
                                anthropic,
                                created.id,
                                scope=scope,
                            )
                        if app_access is not None:
                            assert session_factory is not None
                            async with httpx.AsyncClient() as app_client:
                                await revoke_app_access(session_factory, app_client, app_access)
                        raise

            return await submit_session()
        except BaseException:
            if door_attempt is not None and door_attempt.cleanup_required:
                raise
            if is_protected(session_factory):
                assert session_factory is not None
                await finish_door_recovery(
                    session_factory,
                    functools.partial(
                        _cleanup_early_creation,
                        anthropic,
                        session_factory=session_factory,
                        scope=scope,
                        router_session_id=router_session_id,
                        session_id=created.id if created is not None and app_mode else None,
                        app_access=app_access,
                        app_vault_id=vault_id if app_mode else None,
                        app_chat_jti=app_chat_jti,
                        relay_vault_id=relay_vault_id,
                    ),
                )
                raise
            with preserving(session_factory):
                if router_session_id is not None:
                    assert session_factory is not None
                    await _close_github_router_session(session_factory, router_session_id)
                if app_mode and vault_id is not None:
                    await archive_app_vault(anthropic, vault_id=vault_id, scope=scope)
                if relay_vault_id is not None:
                    await archive_vault(anthropic, relay_vault_id, scope=scope)
                raise


async def create_isolated_session(
    anthropic: AsyncAnthropic,
    *,
    agent: BetaManagedAgentsAgent,
    environment: BetaEnvironment,
    account_id: uuid.UUID | None,
    tenant_id: uuid.UUID | None,
    resources: list[Resource],
    tool_safety: ToolSafetyPolicy,
    billing_exempt: ExemptReason | None = None,
    agent_chat: bool = False,
    memory_read_only: bool = False,
    budget_channel_id: str | None = None,
    origin_channel_id: str | None = None,
    origin_seal_ids: Collection[str] = (),
) -> BetaManagedAgentsSession:
    """Create an MA session for an isolated agent — `create_session` with every
    optional mount removed.

    This is the DEGENERATE sibling of `create_session`, not a smaller version
    of it: it has no `mcp_settings`, no `agent_uuid`, no `session_factory`, no
    `fernet`, and no `github_*` parameter, and it must never grow one "for
    symmetry" — the absent parameters are the security property. It attaches
    no credential vault (so no session-create kwarg for one is passed at
    all — not even the SDK's omit sentinel), mounts no tenant secrets file,
    and provisions no per-agent long-lived store. There is simply no branch
    in this function that could reach for any of those.

    Contrast with `create_session`'s two optional-mount branches: its memory
    mount is degrade-not-block (a provisioning failure is logged and
    swallowed) and its MCP credential mirror hard-fails the turn on error.
    This function has neither branch, and therefore no degrade path at all —
    there is nothing optional left to degrade. A caller gets exactly the
    `resources` it passed and nothing else: no vault, no env file, no memory
    store, no repo. `resources` is passed unconditionally (never omitted);
    an isolated session with an empty resource list is a caller bug, not a
    degraded mode.

    `billing_exempt`, `budget_channel_id` and the origin stamp the session the
    same way `create_session` does: metadata only, never a mount.
    `tool_safety` gates its toolsets the same way too, as an override of the
    tools alone.

    On MA failure: `anthropic.APIError` propagates, except a skill the agent
    pins that no longer exists, which raises `SkillUnavailable` telling the
    reader to have the report re-published.
    """
    metadata = _session_metadata(
        account_id=account_id,
        tenant_id=tenant_id,
        billing_exempt=billing_exempt,
        budget_channel_id=budget_channel_id,
        agent_chat=agent_chat,
    )
    if origin_channel_id is not None:
        metadata.update(
            origin_stamp(channel_id=origin_channel_id, thread_id=None, seal=origin_seal_ids)
        )
    tools = session_tools(
        agent,
        frozenset(),
        tool_safety=tool_safety,
        public_url=None,
        has_skills=bool(agent.skills),
    )
    agent_argument: Agent = agent.id
    if list(tools) != list(agent.tools):
        agent_argument = {
            "type": "agent_with_overrides",
            "id": agent.id,
            "tools": [cast(Tool, t.model_dump(mode="json", exclude_none=True)) for t in tools],
        }

    try:
        return await create_session_record(
            anthropic,
            scope=session_scope(
                tenant_id=tenant_id,
                account_id=account_id,
                call_site="sessions:create_isolated_session",
            ),
            agent=agent_argument,
            environment_id=environment.id,
            metadata=metadata if metadata else None,
            resources=resources,
        )
    except anthropic_pkg.BadRequestError as error:
        unresolved = unresolved_skill_id(error)
        if unresolved is None:
            raise
        _log.warning("session.skill_unresolved", agent_id=agent.id, skill_id=unresolved[0])
        raise report_skill_unavailable(unresolved[0]) from error
