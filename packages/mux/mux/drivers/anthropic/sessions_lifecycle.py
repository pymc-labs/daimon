"""Session lifecycle; mount administration remains in the resource driver."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Annotated, Literal, Protocol, cast, runtime_checkable

import httpx
from anthropic import APIResponseValidationError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from anthropic.types.beta.session_create_params import SessionCreateParams
from anthropic.types.beta.session_list_params import SessionListParams
from anthropic.types.beta.session_update_params import SessionUpdateParams
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from mux.contracts.actions import UserMessage
from mux.contracts.config import ConfigRevision
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ChannelRef, Page, PageRequest, ResourceRef, Revision, Scope, ThreadRef
from mux.contracts.receipts import DeletionReceipt, Operation, RestoreReceipt, UpdateReceipt
from mux.contracts.resources import (
    Continuity,
    ExportRequirements,
    ProviderBinding,
    ResourceBinding,
    Session,
    SessionExport,
    SessionFilter,
    SessionSpec,
    UpdateOperation,
    UpdatePlan,
)
from mux.drivers.anthropic.resources._authorization import (
    ResourceAuthorization,
    authorize,
    check_record,
    check_ref,
    visible,
    visible_grant,
)
from mux.drivers.anthropic.resources._errors import provider_call, provider_iter
from mux.drivers.anthropic.schemas import AgentTool, NativeConfig
from mux.drivers.anthropic.transport import mutation_client
from mux.errors import MigrationUnsupported, ProviderError, ScopeViolation, UnsupportedCapability

_SESSIONS_BETA = "managed-agents-2026-04-01"


class _VaultSession(BaseModel):
    """The fields the vault walk needs; the frozen agent and the rest are skipped.

    Every key is required and typed as the SDK types it: a session that lacks one makes
    the page unreadable, never "no vaults mounted".
    """

    model_config = ConfigDict(extra="ignore", strict=True)
    id: str
    archived_at: datetime | None
    metadata: dict[str, str]
    vault_ids: list[str]


class _VaultSessionPage(BaseModel):
    """A page of the list. The last one leaves `next_page` out, as the SDK's type allows."""

    model_config = ConfigDict(extra="ignore", strict=True)
    data: list[_VaultSession]
    next_page: Annotated[str, Field(min_length=1)] | None = None


def _read_vault_page(response: httpx.Response) -> _VaultSessionPage:
    """Raise the SDK's response-validation error, so hosts that catch `APIError` do.

    The error carries no body, and it is built outside the `except` so the
    validation detail (which quotes the input) is not chained to it.
    """
    try:
        return _VaultSessionPage.model_validate_json(response.content)
    except ValidationError:
        pass
    raise _unreadable_page(response)


def _unreadable_page(response: httpx.Response) -> ProviderError:
    cause = APIResponseValidationError(response=response, body=None, message="unreadable page")
    error = ProviderError("upstream", retryable=False)
    error.__cause__ = cause
    return error


def _native_json(value: object) -> JsonValue:
    """Keep response field presence, including partial SDK-compatible replies."""
    if isinstance(value, BaseModel):
        return cast(JsonValue, value.model_dump(mode="json", exclude_unset=True))
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        return {
            str(key): _native_json(item)
            for key, item in cast(Mapping[object, object], value).items()
        }
    if isinstance(value, (list, tuple)):
        return [_native_json(item) for item in cast(list[object] | tuple[object, ...], value)]
    # SDK-compatible lightweight replies may contain internal client state.
    # Preserve their public response fields, as the SDK parser does.
    return _native_json({key: item for key, item in vars(value).items() if not key.startswith("_")})


class MCPServer(NativeConfig):
    name: str
    type: Literal["url"]
    url: str


class CustomSkill(NativeConfig):
    type: Literal["custom"]
    skill_id: str
    version: str | None = None


class CatalogSkill(NativeConfig):
    type: Literal["anthropic"]
    skill_id: str
    version: str | None = None


class ModelConfig(NativeConfig):
    id: str
    speed: str | None = None
    effort: str | None = None


class AgentOverrides(NativeConfig):
    type: Literal["agent_with_overrides"]
    id: str
    model: str | ModelConfig | None = None
    system: str | None = None
    mcp_servers: list[MCPServer] | None = None
    tools: list[AgentTool] | None = None
    skills: list[Annotated[CustomSkill | CatalogSkill, Field(discriminator="type")]] | None = None
    version: int | None = None


class AgentVersion(NativeConfig):
    type: Literal["agent"]
    id: str
    version: int


class SessionBudgetAmount(NativeConfig):
    amount: str = Field(pattern=r"^[1-9][0-9]*$", strict=True)
    currency: Literal["USD"]


class SessionBudget(NativeConfig):
    type: Literal["limit"]
    max_list_cost: SessionBudgetAmount


class SessionCreateConfig(NativeConfig):
    """anthropic.session_create@1: only the native creation differences."""

    agent: Annotated[AgentOverrides | AgentVersion, Field(discriminator="type")] | None = None
    vault_ids: list[str] | None = None
    budget: SessionBudget | None = None


class SessionAgentUpdate(NativeConfig):
    tools: list[AgentTool] | None = None
    mcp_servers: list[MCPServer] | None = None


class SessionUpdateConfig(NativeConfig):
    """anthropic.session_update@1: native in-place changes only."""

    agent: SessionAgentUpdate | None = None
    metadata: dict[str, str] | None = None
    budget: SessionBudget | None = None


class FileMount(NativeConfig):
    type: Literal["file"]
    file_id: str
    mount_path: str | None = None


class BranchCheckout(NativeConfig):
    type: Literal["branch"]
    name: str


class CommitCheckout(NativeConfig):
    type: Literal["commit"]
    sha: str


class RepositoryMount(NativeConfig):
    type: Literal["github_repository"]
    url: str
    authorization_token_ref: str
    checkout: Annotated[BranchCheckout | CommitCheckout, Field(discriminator="type")] | None = None
    mount_path: str | None = None


class MemoryMount(NativeConfig):
    type: Literal["memory_store"]
    memory_store_id: str
    access: Literal["read_write", "read_only"] | None = None
    instructions: str | None = None


type NativeMount = Annotated[FileMount | RepositoryMount | MemoryMount, Field(discriminator="type")]


class SessionResourceConfig(NativeConfig):
    """anthropic.session_resource_create@1; repo credentials are references."""

    resource: NativeMount


class SessionCreateRequest(NativeConfig):
    """Internal wire envelope; native subobjects are closed-schema checked first.

    Keep their original key order so SDK request bytes stay identical.
    """

    agent: str | dict[str, JsonValue]
    environment_id: str
    metadata: dict[str, str] | None = None
    vault_ids: list[str] | None = None
    resources: list[dict[str, JsonValue]] | None = None
    budget: SessionBudget | None = None


SESSION_CREATE_NAMESPACE = "anthropic.session_create"


@dataclass(frozen=True, slots=True, repr=False)
class SessionReceipt:
    session_id: str | None
    tenant: str | None
    account: str | None
    grant: str | None


def _receipt(native: object) -> SessionReceipt:
    if not isinstance(native, BetaManagedAgentsSession):
        return SessionReceipt(None, None, None, None)
    supplied = native.model_fields_set
    identifier: object = getattr(native, "id", None) if "id" in supplied else None
    metadata: object = getattr(native, "metadata", None) if "metadata" in supplied else None
    values: Mapping[object, object] = (
        cast(Mapping[object, object], metadata) if isinstance(metadata, Mapping) else {}
    )

    def supplied_string(key: str) -> str | None:
        value = values.get(key)
        return value if type(value) is str else None

    return SessionReceipt(
        identifier if type(identifier) is str else None,
        supplied_string("daimon_tenant"),
        supplied_string("daimon_account"),
        supplied_string("daimon_chat_session_id"),
    )


@dataclass(frozen=True, slots=True, repr=False)
class StagedSession:
    _read: Callable[[], SessionReceipt] = field(repr=False)
    _project: Callable[[], Session] = field(repr=False)

    @property
    def receipt(self) -> SessionReceipt:
        return self._read()

    def project(self) -> Session:
        return self._project()


@runtime_checkable
class SessionCreate(Protocol):
    async def begin_create(
        self, scope: Scope, spec: SessionSpec, *, key: str, initial: UserMessage | None = None
    ) -> StagedSession: ...


class SessionArchive(Protocol):
    async def archive(self, scope: Scope, session: ResourceRef, *, key: str) -> Operation: ...


class SessionWalk(Protocol):
    def walk(self, scope: Scope) -> AsyncIterator[Session]: ...
    def live_vault_ids(self, scope: Scope) -> AsyncIterator[str]: ...


SESSION_READS_NAMESPACE = "anthropic.session_reads"


class SessionReads(Protocol):
    async def read_native(self, scope: Scope, ref: ResourceRef) -> dict[str, JsonValue]: ...


def _config[T: NativeConfig](extension: ExtensionConfig, namespace: str, model: type[T]) -> T:
    if extension.namespace != namespace or extension.version != 1:
        raise ValueError(f"expected {namespace}@1")
    return model.model_validate(dict(extension.value))


class AnthropicSessions:
    """No cache, journal, initial send or extra provider lookup on creation."""

    def __init__(
        self,
        client: AsyncAnthropic,
        account_scope_id: str,
        authorization: ResourceAuthorization | None = None,
        *,
        archive: SessionArchive | None = None,
        secrets: Callable[[Scope, str], str] | None = None,
    ) -> None:
        self._client = client
        self._account_scope_id = account_scope_id
        self._authorization = authorization
        self._archive = archive
        self._secrets = secrets

    def _ref(self, scope: Scope, kind: str, native_id: str) -> ResourceRef:
        return ResourceRef(
            id=native_id,
            kind=kind,
            provider="anthropic",
            account_scope_id=self._account_scope_id,
            tenant_id=scope.tenant_id,
            account_id=scope.account_id,
        )

    def _check(self, scope: Scope, ref: ResourceRef, kind: str) -> None:
        authorize(self._authorization, scope, kind, ref.id)
        check_ref(scope, ref, self._account_scope_id, kind)

    def _session(
        self, scope: Scope, native: BetaManagedAgentsSession, *, requested_id: str | None = None
    ) -> Session:
        snapshot = _native_json(native)
        fields = snapshot if isinstance(snapshot, dict) else {}
        native_id = fields.get("id")
        session_id = native_id if isinstance(native_id, str) else requested_id
        if session_id is None:
            raise ValueError("a created session response must include its identity")
        metadata = cast(dict[str, str], fields.get("metadata") or {})
        check_record(scope, session_id, metadata)
        agent = fields.get("agent")
        version = agent.get("version") if isinstance(agent, dict) else None
        version = version if isinstance(version, int) else None
        revision = Revision(
            local=version or 0, native=str(version) if version is not None else None
        )
        # The host's durable thread binding remains authoritative. This record
        # adopts the native session identity without writing/rebinding any slot.
        binding = ProviderBinding(
            id=session_id,
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=scope.tenant_id,
                    platform="anthropic",
                    channel_id=metadata.get("daimon_channel", session_id),
                ),
                thread_id=metadata.get("daimon_thread", session_id),
            ),
            provider="anthropic",
            profile="anthropic.managed_agents",
            native_refs={"session": session_id},
            generation=0,
            config_revision=0,
            legacy_account_id=scope.account_id,
        )
        status = fields.get("status") or "provisioning"
        state = status if status in ("running", "idle", "terminated") else "provisioning"
        return Session(
            ref=self._ref(scope, "session", session_id),
            binding=binding,
            continuity=Continuity(
                conversation="native_session",
                workspace="native_reuse",
                processes="unknown",
            ),
            requested_revision=revision,
            effective_revision=revision,
            state=state,
            native=snapshot,
        )

    def _create_request(self, scope: Scope, spec: SessionSpec) -> SessionCreateRequest:
        self._check(scope, spec.agent, "agent")
        if spec.environment is None:
            raise ValueError("Anthropic sessions require an environment")
        self._check(scope, spec.environment, "environment")
        check_record(scope, spec.agent.id, spec.metadata)
        if spec.skills:
            # Its sessions take skills through the agent; never drop a session's own.
            raise UnsupportedCapability(("session_skills",), "anthropic.managed_agents")
        config = SessionCreateConfig()
        for namespace, extension in spec.extensions.items():
            if namespace != SESSION_CREATE_NAMESPACE:
                raise ValueError(f"unsupported session extension {namespace!r}")
            config = _config(extension, namespace, SessionCreateConfig)
        if config.agent is not None and config.agent.id != spec.agent.id:
            raise ScopeViolation(config.agent.id, "override agent differs from authorized agent")
        agent: str | dict[str, JsonValue] = spec.agent.id
        if config.agent is not None:
            agent = dict(
                cast(dict[str, JsonValue], spec.extensions[SESSION_CREATE_NAMESPACE].value["agent"])
            )
        elif spec.agent_revision.local > 0:
            agent = {"type": "agent", "id": spec.agent.id, "version": spec.agent_revision.local}
        values: dict[str, object] = {"agent": agent, "environment_id": spec.environment.id}
        if "metadata" in spec.model_fields_set:
            values["metadata"] = dict(spec.metadata)
        if config.vault_ids is not None:
            for vault_id in config.vault_ids:
                authorize(self._authorization, scope, "vault", vault_id)
            values["vault_ids"] = config.vault_ids
        if config.budget is not None:
            values["budget"] = config.budget
        if "resources" in spec.model_fields_set:
            mounts: list[dict[str, JsonValue]] = []
            for resource in spec.resources:
                if resource.resource is not None:
                    self._check(scope, resource.resource, resource.resource.kind)
                if resource.native is None:
                    if resource.kind != "artifact" or resource.resource is None:
                        raise UnsupportedCapability(
                            ("session_resource",), "anthropic.managed_agents"
                        )
                    mount = FileMount(type="file", file_id=resource.resource.id)
                    if "target_path" in resource.model_fields_set:
                        mount = mount.model_copy(update={"mount_path": resource.target_path})
                else:
                    mount = _config(
                        resource.native, "anthropic.session_resource_create", SessionResourceConfig
                    ).resource
                    if isinstance(mount, FileMount):
                        self._check(scope, self._ref(scope, "file", mount.file_id), "file")
                    elif isinstance(mount, MemoryMount):
                        self._check(
                            scope,
                            self._ref(scope, "memory_store", mount.memory_store_id),
                            "memory_store",
                        )
                mounts.append(
                    dict(cast(dict[str, JsonValue], resource.native.value["resource"]))
                    if resource.native is not None
                    else cast(
                        dict[str, JsonValue], mount.model_dump(mode="json", exclude_unset=True)
                    )
                )
            values["resources"] = mounts
        return SessionCreateRequest.model_validate(values)

    async def create(
        self, scope: Scope, spec: SessionSpec, *, key: str, initial: UserMessage | None = None
    ) -> Session:
        staged = await self.begin_create(scope, spec, key=key, initial=initial)
        return staged.project()

    async def begin_create(
        self, scope: Scope, spec: SessionSpec, *, key: str, initial: UserMessage | None = None
    ) -> StagedSession:
        if initial is not None:
            raise UnsupportedCapability(
                ("session_create_initial_message",), "anthropic.managed_agents"
            )
        request = self._create_request(scope, spec)
        payload = request.model_dump(mode="python", exclude_unset=True)

        async def send(kwargs: dict[str, object]) -> BetaManagedAgentsSession:
            arguments = dict(kwargs)
            budget = arguments.pop("budget", None)
            if budget is not None:
                arguments["extra_body"] = {"budget": budget}
            return await mutation_client(self._client).beta.sessions.create(
                **cast(SessionCreateParams, arguments)
            )

        if any(resource["type"] == "github_repository" for resource in request.resources or ()):
            from mux.drivers.anthropic.resources._secrets import (
                credential_request,
                unavailable_secret,
            )

            native = await credential_request(
                scope, request, self._secrets or unavailable_secret, send
            )
        else:
            native = await provider_call(send(payload))
        return StagedSession(lambda: _receipt(native), lambda: self._session(scope, native))

    async def read_native(self, scope: Scope, ref: ResourceRef) -> dict[str, JsonValue]:
        """Scoped SDK-accepted snapshot without constructing a generic binding."""
        self._check(scope, ref, "session")
        native = await provider_call(self._client.beta.sessions.retrieve(ref.id))
        snapshot = _native_json(native)
        if not isinstance(snapshot, dict):
            raise ValueError("a session response must be a JSON object")
        metadata = snapshot.get("metadata")
        check_record(scope, ref.id, metadata if isinstance(metadata, dict) else None)
        return snapshot

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Session:
        self._check(scope, ref, "session")
        return self._session(
            scope,
            await provider_call(self._client.beta.sessions.retrieve(ref.id)),
            requested_id=ref.id,
        )

    async def list(
        self, scope: Scope, *, filters: SessionFilter, page: PageRequest
    ) -> Page[Session]:
        authorize(self._authorization, scope, "session")
        kwargs: SessionListParams = {}
        if filters.agent is not None:
            self._check(scope, filters.agent, "agent")
            kwargs["agent_id"] = filters.agent.id
        if "include_archived" in filters.model_fields_set:
            kwargs["include_archived"] = filters.include_archived
        if filters.created_after is not None:
            kwargs["created_at_gt"] = filters.created_after
        if page.cursor is not None:
            kwargs["page"] = page.cursor
        if page.limit is not None:
            kwargs["limit"] = page.limit
        if page.order is not None:
            kwargs["order"] = page.order
        result = await provider_call(self._client.beta.sessions.list(**kwargs))
        return Page(
            data=tuple(
                self._session(scope, item)
                for item in result.data
                if visible(scope, item.metadata)
                and visible_grant(self._authorization, scope, "session", item.id)
            ),
            has_more=result.has_next_page(),
            next_cursor=result.next_page if result.has_next_page() else None,
        )

    async def walk(self, scope: Scope) -> AsyncIterator[Session]:
        """The existing full workspace SDK paginator, with no request kwargs."""
        authorize(self._authorization, scope, "session")
        async for item in provider_iter(self._client.beta.sessions.list()):
            if visible(scope, getattr(item, "metadata", None)) and visible_grant(
                self._authorization, scope, "session", item.id
            ):
                yield self._session(scope, item)

    async def live_vault_ids(self, scope: Scope) -> AsyncIterator[str]:
        """Vault ids mounted by unarchived sessions, without converting each session.

        A page of 100 sessions is megabytes, nearly all of it each session's frozen
        agent, and building the SDK's typed objects held the event loop for seconds.
        This reads the raw page and validates only the three fields it needs. A page
        that cannot be read raises: callers delete vaults this list does not name.
        """
        authorize(self._authorization, scope, "session")
        cursor: str | None = None
        seen: set[str] = set()
        while True:
            query: dict[str, object] = {"include_archived": False, "limit": 100}
            if cursor:
                query["page"] = cursor
            response = await provider_call(
                self._client.get(
                    "/v1/sessions?beta=true",
                    cast_to=httpx.Response,
                    options={"headers": {"anthropic-beta": _SESSIONS_BETA}, "params": query},
                )
            )
            page = _read_vault_page(response)
            for item in page.data:
                if (
                    item.archived_at is None
                    and visible(scope, item.metadata)
                    and visible_grant(self._authorization, scope, "session", item.id)
                ):
                    for vault_id in item.vault_ids:
                        yield vault_id
            if page.next_page is None:
                return
            if page.next_page in seen:
                raise _unreadable_page(response)
            seen.add(page.next_page)
            cursor = page.next_page

    async def archive(self, scope: Scope, ref: ResourceRef, *, key: str) -> Operation:
        self._check(scope, ref, "session")
        if self._archive is None:
            raise UnsupportedCapability(("session_archive",), "anthropic.managed_agents")
        return await self._archive.archive(scope, ref, key=key)

    async def plan_update(self, scope: Scope, ref: ResourceRef, desired: SessionSpec) -> UpdatePlan:
        """Pure plan: no provider fetch and no implicit replacement of a thread.

        The native endpoint has no revision CAS. The plan records the caller's
        snapshot revision; apply checks that the caller still supplies that
        revision, without promising a server-side comparison.
        """
        self._check(scope, ref, "session")
        self._check(scope, desired.agent, "agent")
        if desired.environment is not None:
            self._check(scope, desired.environment, "environment")
        check_record(scope, ref.id, desired.metadata)
        if desired.state_mode == "fresh" or desired.resources:
            return UpdatePlan(
                session=ref,
                expected_revision=desired.agent_revision,
                action="refuse",
                unmet=(
                    "session_replacement" if desired.state_mode == "fresh" else "session_resources",
                ),
            )
        if not desired.extensions and "metadata" not in desired.model_fields_set:
            # Generic desired revisions/environments are not mutable at this
            # endpoint. Without a native patch, we cannot infer a safe change
            # (or claim reuse) without an extra provider read.
            return UpdatePlan(
                session=ref,
                expected_revision=desired.agent_revision,
                action="refuse",
                unmet=("session_update_native_config",),
            )
        payload: dict[str, JsonValue] = {}
        for namespace, extension in desired.extensions.items():
            if namespace != "anthropic.session_update":
                raise ValueError(f"unsupported session update extension {namespace!r}")
            _config(extension, namespace, SessionUpdateConfig)
            payload = dict(extension.value)
        if "metadata" in desired.model_fields_set:
            if "metadata" in payload:
                raise ValueError("session metadata was configured twice")
            payload["metadata"] = dict(desired.metadata)
        checked = SessionUpdateConfig.model_validate(payload)
        check_record(scope, ref.id, checked.metadata)
        extensions = (
            {
                "anthropic.session_update": ExtensionConfig(
                    namespace="anthropic.session_update", version=1, value=payload
                )
            }
            if payload
            else {}
        )
        return UpdatePlan(
            session=ref,
            expected_revision=desired.agent_revision,
            action="in_place" if payload else "reuse",
            operations=(UpdateOperation(kind="native", detail={"fields": list(payload)}),)
            if payload
            else (),
            extensions=extensions,
        )

    async def apply_update(
        self, scope: Scope, plan: UpdatePlan, *, expected: Revision, key: str
    ) -> UpdateReceipt:
        self._check(scope, plan.session, "session")
        if expected != plan.expected_revision:
            raise ProviderError(
                "conflict", retryable=False, native_code="session_plan_revision", operation_id=key
            )
        if plan.action not in ("reuse", "in_place") or plan.losses or plan.unmet:
            raise UnsupportedCapability(
                plan.unmet or ("session_update_plan",), "anthropic.managed_agents"
            )
        if plan.action == "in_place":
            if set(plan.extensions) != {"anthropic.session_update"}:
                raise ValueError("in-place session update requires exactly one native config")
            extension = plan.extensions["anthropic.session_update"]
            checked = _config(extension, "anthropic.session_update", SessionUpdateConfig)
            check_record(scope, plan.session.id, checked.metadata)
            # Keep the closed-schema-checked original key order at the SDK.
            fields = dict(extension.value)
            budget = fields.pop("budget", None)
            await provider_call(
                self._client.beta.sessions.update(
                    plan.session.id,
                    **cast(SessionUpdateParams, fields),
                    extra_body=None if budget is None else {"budget": budget},
                )
            )
        elif plan.operations or plan.extensions:
            raise ValueError("reuse plan must not contain changes")
        return UpdateReceipt(
            operation_id=key, status="processed", applies="now", session=plan.session
        )

    async def delete(self, scope: Scope, ref: ResourceRef, *, key: str) -> DeletionReceipt:
        raise UnsupportedCapability(("session_delete",), "anthropic.managed_agents")

    async def export(
        self, scope: Scope, ref: ResourceRef, *, requested: ExportRequirements, key: str
    ) -> SessionExport:
        raise UnsupportedCapability(("session_export",), "anthropic.managed_agents")

    async def restore(
        self,
        scope: Scope,
        export: SessionExport,
        target: SessionSpec,
        *,
        accept_losses: frozenset[str],
        key: str,
    ) -> RestoreReceipt:
        raise UnsupportedCapability(("session_restore",), "anthropic.managed_agents")

    async def migrate(
        self, scope: Scope, ref: ResourceRef, target: ConfigRevision, *, expected: int, key: str
    ) -> Session:
        raise MigrationUnsupported(ref.id)


class FullWorkspaceTransfer(NativeConfig):
    type: Literal["full"]
    file_id: str = Field(min_length=1)
    mount_path: str = Field(min_length=1)
    bytes_transferred: int = Field(ge=0)
    transcript: str | None
    unpreserved: list[str]


class TranscriptWorkspaceTransfer(NativeConfig):
    type: Literal["transcript"]
    transcript: str
    gap_reason: Literal[
        "session_dead",
        "checkpoint_failed",
        "checkpoint_timeout",
        "bundle_oversize",
        "upload_failed",
        "not_worth_checkpointing",
        "archive_missing",
        "invoker_not_allowed",
        "checkpoint_off",
    ]


class HistoryWorkspaceTransfer(NativeConfig):
    type: Literal["history"]
    gap_reason: Literal["events_unavailable"]


class WorkspaceTransferConfig(NativeConfig):
    """Inline anthropic.workspace_transfer@1 data; no manifest upload is needed."""

    outcome: Annotated[
        FullWorkspaceTransfer | TranscriptWorkspaceTransfer | HistoryWorkspaceTransfer,
        Field(discriminator="type"),
    ]


class WorkspaceTransfer(Protocol):
    """Pure export declaration and restore mounts for the host checkpoint ladder.

    The host runs the billed checkpoint and transfers its one archive first.
    Restore prepares mounts for the existing create call; it does not create
    or send on another session itself. Transcript delivery remains host policy.
    """

    def export(
        self, scope: Scope, source: ResourceRef, *, inline: ExtensionConfig, key: str
    ) -> SessionExport: ...

    def restore(
        self,
        scope: Scope,
        export: SessionExport,
        *,
        inline: ExtensionConfig,
        accept_losses: frozenset[str],
        key: str,
    ) -> tuple[ResourceBinding, ...]: ...


class AnthropicWorkspaceTransfer:
    def __init__(
        self, account_scope_id: str, authorization: ResourceAuthorization | None = None
    ) -> None:
        self._account_scope_id = account_scope_id
        self._authorization = authorization

    def export(
        self, scope: Scope, source: ResourceRef, *, inline: ExtensionConfig, key: str
    ) -> SessionExport:
        import hashlib
        import json

        authorize(self._authorization, scope, "session", source.id)
        check_ref(scope, source, self._account_scope_id, "session")
        config = _config(inline, "anthropic.workspace_transfer", WorkspaceTransferConfig)
        outcome = config.outcome
        included: set[str] = set()
        losses = ["runtime"]
        artifacts: tuple[ResourceRef, ...] = ()
        if isinstance(outcome, FullWorkspaceTransfer):
            authorize(self._authorization, scope, "file", outcome.file_id)
            artifacts = (
                ResourceRef(
                    id=outcome.file_id,
                    kind="file",
                    provider="anthropic",
                    account_scope_id=self._account_scope_id,
                    tenant_id=scope.tenant_id,
                    account_id=scope.account_id,
                ),
            )
            included.add("workspace")
            if outcome.transcript:
                included.add("transcript")
            losses.extend(outcome.unpreserved)
        else:
            losses.append(f"workspace:{outcome.gap_reason}")
            if isinstance(outcome, TranscriptWorkspaceTransfer) and outcome.transcript:
                included.add("transcript")
        if "transcript" not in included:
            losses.append("transcript")
        digest = hashlib.sha256(
            json.dumps(
                config.model_dump(mode="json"),
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        return SessionExport(
            source=source,
            config_revision=0,
            journal_cursor="",
            artifacts=artifacts,
            manifest_digest=digest,
            included=frozenset(included),
            excluded=frozenset({"workspace", "transcript", "runtime"} - included),
            consistency="best_effort",
            losses=tuple(losses),
        )

    def restore(
        self,
        scope: Scope,
        export: SessionExport,
        *,
        inline: ExtensionConfig,
        accept_losses: frozenset[str],
        key: str,
    ) -> tuple[ResourceBinding, ...]:
        # Recheck all declarations, digest and authorization without a lookup.
        expected = self.export(scope, export.source, inline=inline, key=key)
        if export != expected:
            raise ValueError("workspace transfer payload differs from its export declaration")
        if set(export.losses) - accept_losses:
            raise ValueError("workspace transfer losses have not been accepted")
        config = _config(inline, "anthropic.workspace_transfer", WorkspaceTransferConfig)
        if not isinstance(config.outcome, FullWorkspaceTransfer):
            return ()
        outcome = config.outcome
        return (
            ResourceBinding(
                id=f"workspace-transfer:{outcome.file_id}",
                kind="artifact",
                resource=export.artifacts[0],
                target_path=outcome.mount_path,
            ),
        )
