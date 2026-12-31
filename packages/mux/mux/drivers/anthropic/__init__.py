"""Composable Anthropic Managed Agents factory using an existing SDK client."""

from typing import cast
from uuid import uuid4

from anthropic import AsyncAnthropic

from mux.contracts.admission import Admission, admit
from mux.contracts.config import ConfigRevision
from mux.contracts.extensions import ExtensionRef
from mux.contracts.ports import (
    Artifacts,
    Events,
    Models,
    SessionResources,
    Sessions,
    Skills,
    SkillVersions,
    Usage,
)
from mux.contracts.ports import MemoryStores as CoreMemoryStores
from mux.contracts.ports import PlatformExport as CorePlatformExport
from mux.contracts.ports import Vaults as CoreVaults
from mux.contracts.profile import Profile
from mux.drivers.anthropic.completions import AnthropicCompletions
from mux.drivers.anthropic.core_admin import AnthropicCoreAdmin, CoreAdmin
from mux.drivers.anthropic.credential_schemas import CredentialCreate, CredentialUpdate
from mux.drivers.anthropic.normalize import EventNormalizer, object_json
from mux.drivers.anthropic.outputs import AnthropicOutputs, Outputs
from mux.drivers.anthropic.resources._authorization import ResourceAuthorization
from mux.drivers.anthropic.resources._native import NativeSnapshot
from mux.drivers.anthropic.resources._secrets import CredentialFileUpload, SecretResolver
from mux.drivers.anthropic.resources.agents import (
    AGENT_VERSIONS_NAMESPACE,
    UNCLASSIFIED_SOURCE_NAMESPACE,
    AgentVersions,
    AnthropicAgents,
    agent_payload,
    agent_record,
    native_tools_match,
    update_agent_ignored,
)
from mux.drivers.anthropic.resources.artifacts import AnthropicArtifacts
from mux.drivers.anthropic.resources.artifacts import Artifacts as NativeArtifacts
from mux.drivers.anthropic.resources.environments import (
    AnthropicEnvironments,
    EnvironmentReads,
    create_environment_ignored,
    environment_payload,
    environment_record,
)
from mux.drivers.anthropic.resources.memory_stores import AnthropicMemoryStores, StoreCreate
from mux.drivers.anthropic.resources.memory_stores import MemoryStores as NativeMemoryStores
from mux.drivers.anthropic.resources.platform_export import AnthropicPlatformExport, PlatformExport
from mux.drivers.anthropic.resources.session_threads import (
    THREADS_NAMESPACE,
    AnthropicSessionThreads,
    SessionThreads,
)
from mux.drivers.anthropic.resources.session_tools import (
    AnthropicSessionTools,
    EventPage,
    EventQuery,
    SessionSend,
    SessionTools,
)
from mux.drivers.anthropic.resources.sessions_admin import AnthropicSessionAdmin
from mux.drivers.anthropic.resources.sessions_admin import (
    SessionResources as NativeSessionResources,
)
from mux.drivers.anthropic.resources.skills import (
    AnthropicSkills,
    AnthropicSkillVersions,
    NativeSkillVersions,
    names_skill_version,
)
from mux.drivers.anthropic.resources.vaults import AnthropicVaults, Vaults
from mux.drivers.anthropic.resources.walk import AnthropicResourceWalk, ResourceWalk
from mux.drivers.anthropic.resources.workspace_copy import (
    WORKSPACE_COPY_AUTHORIZATION,
    AnthropicWorkspaceCopy,
    WorkspaceCopy,
)
from mux.drivers.anthropic.schemas import (
    AGENT_TOOLS_NAMESPACE,
    URL_TOOLS,
    AgentModelConfig,
    AgentToolsConfig,
    EnvironmentConfig,
    MCPToolset,
    agent_tools,
    mcp_permissions,
)
from mux.drivers.anthropic.sessions_lifecycle import (
    SESSION_CREATE_NAMESPACE,
    SESSION_READS_NAMESPACE,
    AnthropicSessions,
    AnthropicWorkspaceTransfer,
    MemoryMount,
    SessionCreate,
    SessionCreateRequest,
    SessionReads,
    SessionReceipt,
    SessionResourceConfig,
    SessionWalk,
    StagedSession,
    WorkspaceTransfer,
)
from mux.drivers.anthropic.transport import (
    classify_mutation_failure,
    single_attempt_mutation,
)
from mux.drivers.anthropic.turn import AnthropicEventHistoryWalk, AnthropicEvents, EventHistoryWalk
from mux.drivers.anthropic.usage import AnthropicUsage, UsageWalk, observation_from_event
from mux.errors import ExtensionVersionError, UnsupportedCapability
from mux.profiles.anthropic import (
    AGENT_CREATE_NULLS_NAMESPACE,
    ARTIFACTS_NAMESPACE,
    ENVIRONMENT_CONFIG_NAMESPACE,
    ENVIRONMENT_READS_NAMESPACE,
    MANAGED_AGENTS,
    MEMORY_STORES_NAMESPACE,
    RESOURCE_WALK_NAMESPACE,
    SESSION_RESOURCE_CREATE_NAMESPACE,
    SKILLS_VERSIONS_NAMESPACE,
    VAULTS_NAMESPACE,
    WORKSPACE_COPY_NAMESPACE,
)


def _required[T](port: T | None, name: str) -> T:
    if port is None:
        raise UnsupportedCapability((name,), MANAGED_AGENTS.profile_id)
    return port


class AnthropicManagedAgents:
    """Assemble one implementation per port; turn/session lanes can supply theirs.

    The host owns SDK client construction, settings, retries and lifetime. No
    provider call runs during construction and no raw client escapes a port.
    """

    def __init__(
        self,
        client: AsyncAnthropic,
        *,
        account_scope_id: str | None = None,
        authorization: ResourceAuthorization | None = None,
        secrets: SecretResolver | None = None,
        sessions: Sessions | None = None,
        events: Events | None = None,
        artifacts: Artifacts | None = None,
        skills: Skills | None = None,
        models: Models | None = None,
        usage: Usage | None = None,
    ) -> None:
        self.account_scope_id = account_scope_id or str(uuid4())
        self.agents = AnthropicAgents(client, self.account_scope_id, authorization)
        self.environments = AnthropicEnvironments(client, self.account_scope_id, authorization)
        self._sessions = sessions
        self._events = events or AnthropicEvents(client, self.account_scope_id, authorization)
        native_artifacts = AnthropicArtifacts(client, self.account_scope_id, authorization, secrets)
        self._artifacts = artifacts or native_artifacts
        native_skills = AnthropicSkills(client, authorization)
        native_versions = AnthropicSkillVersions(client, authorization)
        self._skills = skills or native_skills
        self._models = models
        native_vaults = AnthropicVaults(client, self.account_scope_id, secrets, authorization)
        self.session_admin = AnthropicSessionAdmin(
            client, self.account_scope_id, secrets, authorization
        )
        native_sessions = AnthropicSessions(
            client,
            self.account_scope_id,
            authorization,
            archive=self.session_admin,
            secrets=secrets,
        )
        self._sessions = sessions or native_sessions
        native_usage = AnthropicUsage(client, self.account_scope_id, authorization)
        self._usage = usage if usage is not None else native_usage
        native_memory = AnthropicMemoryStores(client, self.account_scope_id, authorization)
        native_export = AnthropicPlatformExport(client)
        self._extensions: dict[tuple[type[object], str, int], object] = {
            (CoreAdmin, "anthropic.core_admin", 1): AnthropicCoreAdmin(
                client, self.account_scope_id, authorization
            ),
            (SessionReads, "anthropic.session_reads", 1): native_sessions,
            (SessionWalk, "anthropic.session_walk", 1): native_sessions,
            (SessionTools, "anthropic.session_tools", 1): AnthropicSessionTools(
                client, self.account_scope_id, authorization
            ),
            (SessionThreads, THREADS_NAMESPACE, 1): AnthropicSessionThreads(
                client, self.account_scope_id, authorization
            ),
            (WorkspaceTransfer, "anthropic.workspace_transfer", 1): AnthropicWorkspaceTransfer(
                self.account_scope_id, authorization
            ),
            (Outputs, "anthropic.outputs", 1): AnthropicOutputs(
                client, self.account_scope_id, authorization, secrets
            ),
            (EnvironmentReads, ENVIRONMENT_READS_NAMESPACE, 1): self.environments,
            (AgentVersions, AGENT_VERSIONS_NAMESPACE, 1): self.agents,
            (CoreMemoryStores, MEMORY_STORES_NAMESPACE, 1): native_memory,
            (NativeMemoryStores, MEMORY_STORES_NAMESPACE, 1): native_memory,
            (NativeArtifacts, ARTIFACTS_NAMESPACE, 1): native_artifacts,
            (Vaults, VAULTS_NAMESPACE, 1): native_vaults,
            (CoreVaults, VAULTS_NAMESPACE, 1): native_vaults,
            (SessionResources, "anthropic.session_resources", 1): self.session_admin,
            (NativeSessionResources, "anthropic.session_resources", 1): self.session_admin,
            (EventHistoryWalk, "anthropic.event_history", 1): AnthropicEventHistoryWalk(
                client, self.account_scope_id, authorization
            ),
            (ResourceWalk, RESOURCE_WALK_NAMESPACE, 1): AnthropicResourceWalk(
                self.agents, self.environments, native_skills, native_versions
            ),
            (PlatformExport, "anthropic.platform_export", 1): native_export,
            (CorePlatformExport, "anthropic.platform_export", 1): native_export,
            (WorkspaceCopy, WORKSPACE_COPY_NAMESPACE, 1): AnthropicWorkspaceCopy(client),
            (SkillVersions, SKILLS_VERSIONS_NAMESPACE, 1): native_versions,
            (NativeSkillVersions, SKILLS_VERSIONS_NAMESPACE, 1): native_versions,
            (UsageWalk, "anthropic.usage_walk", 1): native_usage,
        }

        creation = native_sessions if sessions is None else sessions
        if isinstance(creation, SessionCreate) and callable(creation.begin_create):
            self._extensions[(SessionCreate, SESSION_CREATE_NAMESPACE, 1)] = creation

    @property
    def sessions(self) -> Sessions:
        return _required(self._sessions, "sessions")

    @property
    def events(self) -> Events:
        return _required(self._events, "events")

    @property
    def artifacts(self) -> Artifacts:
        return _required(self._artifacts, "artifacts")

    @property
    def skills(self) -> Skills:
        return _required(self._skills, "skills")

    @property
    def models(self) -> Models:
        return _required(self._models, "models")

    @property
    def usage(self) -> Usage:
        return _required(self._usage, "usage")

    def capabilities(self) -> Profile:
        addresses = {(namespace, version) for _, namespace, version in self._extensions}
        addresses.update(
            (namespace, 1)
            for namespace in (
                "anthropic.model_config",
                ENVIRONMENT_CONFIG_NAMESPACE,
                AGENT_CREATE_NULLS_NAMESPACE,
                SESSION_CREATE_NAMESPACE,
                SESSION_RESOURCE_CREATE_NAMESPACE,
                "anthropic.session_update",
                "anthropic.session_system_message",
            )
        )
        extra = tuple(
            ExtensionRef(namespace=namespace, version=version)
            for namespace, version in sorted(addresses)
            if not any(
                e.namespace == namespace and e.version == version for e in MANAGED_AGENTS.extensions
            )
        )
        return MANAGED_AGENTS.model_copy(update={"extensions": MANAGED_AGENTS.extensions + extra})

    def admit(self, config: ConfigRevision) -> Admission:
        return admit(config, self.capabilities())

    def extension[T](self, port: type[T], *, namespace: str, version: int) -> T:
        offered = tuple(
            e.version for e in self.capabilities().extensions if e.namespace == namespace
        )
        if not offered:
            raise UnsupportedCapability((namespace,), MANAGED_AGENTS.profile_id)
        if version not in offered:
            raise ExtensionVersionError(namespace, version, offered)
        implementation = self._extensions.get((port, namespace, version))
        if implementation is None:
            raise UnsupportedCapability((namespace,), MANAGED_AGENTS.profile_id)
        return cast(T, implementation)


__all__ = [
    "THREADS_NAMESPACE",
    "WORKSPACE_COPY_AUTHORIZATION",
    "WORKSPACE_COPY_NAMESPACE",
    "AnthropicWorkspaceCopy",
    "WorkspaceCopy",
    "AnthropicCompletions",
    "AGENT_TOOLS_NAMESPACE",
    "URL_TOOLS",
    "AgentModelConfig",
    "AgentToolsConfig",
    "AnthropicAgents",
    "AnthropicArtifacts",
    "AnthropicCoreAdmin",
    "AnthropicEnvironments",
    "AnthropicEventHistoryWalk",
    "AnthropicEvents",
    "AnthropicManagedAgents",
    "AnthropicMemoryStores",
    "AnthropicOutputs",
    "AnthropicPlatformExport",
    "AnthropicResourceWalk",
    "AnthropicSessionAdmin",
    "AnthropicSessionThreads",
    "AnthropicSessionTools",
    "AnthropicSessions",
    "AnthropicSkillVersions",
    "AnthropicSkills",
    "AnthropicUsage",
    "AnthropicVaults",
    "AnthropicWorkspaceTransfer",
    "CoreAdmin",
    "CredentialCreate",
    "CredentialFileUpload",
    "CredentialUpdate",
    "EnvironmentConfig",
    "EnvironmentReads",
    "AgentVersions",
    "EventHistoryWalk",
    "EventNormalizer",
    "EventPage",
    "EventQuery",
    "MCPToolset",
    "MemoryMount",
    "NativeArtifacts",
    "NativeMemoryStores",
    "NativeSnapshot",
    "NativeSessionResources",
    "NativeSkillVersions",
    "Outputs",
    "PlatformExport",
    "ResourceAuthorization",
    "ResourceWalk",
    "SecretResolver",
    "SessionCreate",
    "SessionCreateRequest",
    "SESSION_CREATE_NAMESPACE",
    "SESSION_READS_NAMESPACE",
    "AGENT_VERSIONS_NAMESPACE",
    "SessionReads",
    "SessionReceipt",
    "SessionResourceConfig",
    "SessionSend",
    "SessionThreads",
    "SessionTools",
    "SessionWalk",
    "StagedSession",
    "StoreCreate",
    "UNCLASSIFIED_SOURCE_NAMESPACE",
    "UsageWalk",
    "Vaults",
    "WorkspaceTransfer",
    "agent_payload",
    "agent_record",
    "agent_tools",
    "classify_mutation_failure",
    "create_environment_ignored",
    "environment_payload",
    "environment_record",
    "mcp_permissions",
    "names_skill_version",
    "native_tools_match",
    "object_json",
    "observation_from_event",
    "single_attempt_mutation",
    "update_agent_ignored",
]
