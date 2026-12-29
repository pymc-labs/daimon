"""The effective configuration a live MA session is actually running.

An MA session freezes its agent at creation time: model, system prompt, skills,
agent version, environment, repo checkout, memory store and vault are a
snapshot, and later `agents.update` calls never reach a session that already
exists. Only `agent.tools`, `agent.mcp_servers` and file resources can change in
place. `SessionSnapshot` records that frozen configuration so a later turn can
compare what the session runs against what the caller's configuration now
wants, without re-reading the session from MA.

Two axes, because they have different consequences:

- **identity** — changing any of it requires a *replacement* session.
- **mutable** — changing any of it can be applied to the live session.

`fingerprint_identity` / `fingerprint_mutable` reduce each axis to one hex
string. The handle fields (resource/file ids) and the diagnostics
(`agent_version`, `agent_name`) are deliberately excluded from both: they
identify or describe, they are not configuration, and a rotated handle must not
read as a configuration change.

Pure module — no I/O, no clock. Hashes are sha256 over canonical JSON, and
every list is sorted by its own canonical JSON before hashing so that a
reordered `tools` array is not a change.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Collection, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Annotated, Any, Literal, Self, cast
from uuid import UUID

from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSession
from anthropic.types.beta.beta_managed_agents_agent_toolset20260401 import (
    BetaManagedAgentsAgentToolset20260401,
)
from anthropic.types.beta.beta_managed_agents_anthropic_skill import BetaManagedAgentsAnthropicSkill
from anthropic.types.beta.beta_managed_agents_branch_checkout import (
    BetaManagedAgentsBranchCheckout,
)
from anthropic.types.beta.beta_managed_agents_custom_skill import BetaManagedAgentsCustomSkill
from anthropic.types.beta.beta_managed_agents_custom_tool import BetaManagedAgentsCustomTool
from anthropic.types.beta.beta_managed_agents_mcp_server_url_definition import (
    BetaManagedAgentsMCPServerURLDefinition,
)
from anthropic.types.beta.beta_managed_agents_mcp_toolset import BetaManagedAgentsMCPToolset
from anthropic.types.beta.sessions.beta_managed_agents_file_resource import (
    BetaManagedAgentsFileResource,
)
from anthropic.types.beta.sessions.beta_managed_agents_github_repository_resource import (
    BetaManagedAgentsGitHubRepositoryResource,
)
from daimon.core.capability_tools import ISOLATED_AGENT_TOOLS
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_CHAT_SESSION
from daimon.core.mcp_personal_servers import visible_mcp_servers, visible_tools
from daimon.core.mcp_server_url import (
    GITHUB_COPILOT_MCP_URL,
    github_router_url,
    same_mcp_url,
    session_mcp_url,
)
from daimon.core.model_presets import model_choice_id
from daimon.core.permissions import WEB_PLACE_PREFIX
from daimon.core.repo_instructions import without_repo_instructions
from daimon.core.repo_memory_tools import disable_mcp_tools, suppress_legacy_readers
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ToolSafetyPolicy,
    heal_reserved_server,
    session_tools_for_policy,
    trusted_servers_for,
    with_current_tool_names,
)
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    SerializationInfo,
    SerializerFunctionWrapHandler,
    StrictBool,
    StrictStr,
    TypeAdapter,
    model_serializer,
    model_validator,
)

if TYPE_CHECKING:
    # Only the type: `stores.domain` imports this module, and `features` imports it.
    from daimon.core.features.model_input import SessionToolset
    from daimon.core.features.session_identity import SessionIdentity

type JsonValue = str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]
type TokenScope = (
    tuple[int, tuple[int, ...]] | tuple[int, int, tuple[int, ...], int | None, str | None]
)
type MaSkill = BetaManagedAgentsAnthropicSkill | BetaManagedAgentsCustomSkill
#: How a session reaches GitHub's MCP server: `direct` at GitHub's URL, or
#: `router` through the deployment's GitHub MCP router (`github_router_url`).
type GithubTransport = Literal["direct", "router"]
type MaTool = (
    BetaManagedAgentsAgentToolset20260401
    | BetaManagedAgentsMCPToolset
    | BetaManagedAgentsCustomTool
)

_ENV_MOUNT_SUFFIX = ".env"
#: Session metadata key `create_session` stamps on a routed session. Recorded
#: on the session itself, so every snapshot taken of it reads the same mode.
MA_METADATA_KEY_GITHUB_TRANSPORT = "daimon_github_transport"
_TOOL: TypeAdapter[MaTool] = TypeAdapter(MaTool)
_MCP_SERVERS: TypeAdapter[list[BetaManagedAgentsMCPServerURLDefinition]] = TypeAdapter(
    list[BetaManagedAgentsMCPServerURLDefinition]
)

_IDENTITY_FIELDS = (
    "schema_version",
    "ma_agent_id",
    "model_id",
    "model_speed",
    "system_sha256",
    "skills_sha256",
    "environment_id",
    "repo_url",
    "repo_branch",
    "memory_store_id",
    "memory_read_only",
    "vault_id",
)
_MUTABLE_FIELDS = ("schema_version", "tools_sha256", "mcp_servers_sha256", "env_sha256")


def _door_text(value: str) -> str:
    if not value or value != value.strip():
        raise ValueError("invalid receiver identifier")
    return value


type _DoorText = Annotated[StrictStr, AfterValidator(_door_text)]


class DeclaredReceiver(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        revalidate_instances="always",
        hide_input_in_errors=True,
    )

    name: _DoorText
    digest: _DoorText
    local_url: _DoorText
    channel_scoped: StrictBool
    writes: tuple[_DoorText, ...] = Field(default=(), exclude_if=lambda value: not value)


class DoorSlot(DeclaredReceiver):
    credential_id: _DoorText
    first_jti: _DoorText

    @model_validator(mode="after")
    def _valid_slot(self) -> Self:
        if str(UUID(self.first_jti)) != self.first_jti:
            raise ValueError("invalid receiver token id")
        return self


class DoorMount(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        revalidate_instances="always",
        hide_input_in_errors=True,
    )

    relay_vault_id: _DoorText
    execution_vault_id: _DoorText | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    slots: tuple[DoorSlot, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _valid_mount(self) -> Self:
        if self.execution_vault_id == self.relay_vault_id:
            raise ValueError("receiver vault collision")
        for key in ("name", "local_url", "credential_id", "first_jti"):
            if len({getattr(slot, key) for slot in self.slots}) != len(self.slots):
                raise ValueError("duplicate receiver slot")
        return self

    @property
    def receiver_urls(self) -> tuple[str, ...]:
        return tuple(slot.local_url for slot in self.slots)


class SessionSnapshot(BaseModel):
    """What one MA session is running. Persisted as JSONB on `thread_sessions`."""

    model_config = ConfigDict(frozen=True)

    @model_serializer(mode="wrap")
    def _omit_empty_refusal_state(
        self, handler: SerializerFunctionWrapHandler, info: SerializationInfo
    ) -> dict[str, Any]:
        # Refusal fields are absent from every snapshot written before them; keep
        # stored and compared JSON unchanged while they are empty.
        data: dict[str, Any] = handler(self)
        for name in (
            "chat_session_id",
            "door_mount",
            "has_declared_receiver",
            "declared_receivers",
            "receiver_vault_id",
            "receiver_only",
            "uses_receiver_session_credentials",
            "unavailable_repos",
            "unavailable_notice_pending",
            "unavailable_notice_sent",
            "token_scopes",
            "token_issued_at_by_installation",
            "github_repo_map_sha256",
            "github_repo_script_sha256",
            "github_repo_map_file_id",
            "github_repo_map_resource_id",
            "github_repo_script_file_id",
            "github_repo_script_resource_id",
            "mcp_hold",
            "memory_scope",
            "model_effort",
            "identity_features",
            "loadable_skills",
        ):
            if not data.get(name):
                data.pop(name, None)
        if self.legacy_receiver_names is None:
            data.pop("legacy_receiver_names", None)
        if self.space_binding is None:
            data.pop("space_binding", None)
        # Absent means direct, so every snapshot written before routing existed,
        # and every direct one since, keeps its stored and compared JSON.
        if data.get("github_transport") == "direct":
            data.pop("github_transport")
        return data

    schema_version: Literal[1] = 1

    # Identity axis — a difference here can only be applied by replacing the session.
    ma_agent_id: str
    model_id: str
    model_speed: Literal["standard", "fast"] = "standard"
    # The effort a conversation chose for the session (`daimon.core.thread_models`);
    # None when the agent's own runs, and for every session from before it existed.
    model_effort: str | None = None

    @property
    def pricing_id(self) -> str:
        return model_choice_id({"id": self.model_id, "speed": self.model_speed})

    system_sha256: str | None
    skills_sha256: str
    environment_id: str
    github_mode: Literal["legacy", "app"] = "legacy"
    repo_urls: tuple[str, ...] = ()
    # Every repo the session's App tokens cover, mounted or not. Compatibility
    # may refresh an unmounted repo's token in place when this set changes.
    token_repo_urls: tuple[str, ...] = ()
    # New multi-installation entries persist installation, chunk, exact scope,
    # issue time, and inventory token ID. Legacy single-installation snapshots
    # omit this field; two-element entries remain readable for old snapshots.
    token_scopes: tuple[TokenScope, ...] = ()
    github_repo_map_sha256: str | None = None
    github_repo_script_sha256: str | None = None
    unavailable_repos: tuple[tuple[str, datetime], ...] = ()
    unavailable_notice_pending: tuple[str, ...] = ()
    unavailable_notice_sent: tuple[str, ...] = ()
    repo_url: str | None
    repo_branch: str | None
    memory_store_id: str | None
    memory_read_only: bool = False
    shared_memory_read_only: bool = Field(default=False, exclude_if=lambda value: not value)
    # The caller's own store (`memory_resource`), mounted beside the shared one.
    # None for a session created without it, including
    # every session from before it existed: `session_compat` never replaces a
    # session only to add it.
    personal_memory_store_id: str | None = None
    vault_id: str | None
    chat_session_id: str | None = None
    door_mount: DoorMount | None = None
    # Older snapshots offered every slot. An empty tuple records that none remain
    # attached, while the mount still records the session's original vaults.
    legacy_receiver_names: tuple[_DoorText, ...] | None = None
    # Recovery needs this evidence even after another session replaces this one.
    has_declared_receiver: bool = False
    declared_receivers: tuple[DeclaredReceiver, ...] = ()
    receiver_vault_id: _DoorText | None = None
    receiver_only: StrictBool = False
    uses_receiver_session_credentials: StrictBool = False
    # The hold (`daimon.core.mcp_hold.hold_key`) of the Daimon credential the
    # session mounts. None for the ordinary credential, a shared thread's
    # credential-free session and every session from before holds existed. Held
    # and unheld turns never share a session: a difference is an identity change.
    mcp_hold: str | None = None
    # The memory isolation scope the session was built for
    # (`memory_resource.memory_scope`): None unscoped (every session from before
    # scopes, and every unheld one), `channel:<platform>:<id>` for a held place.
    # Kept apart from `memory_store_id` so the scope is known even when the
    # store failed to provision and nothing mounted.
    memory_scope: str | None = None
    # A missing value on older sessions stays compatible outside rooms where a Space grants data.
    space_binding: str | None = None
    # The session-identity features off their default when the session was created
    # (`daimon.core.features.session_identity`). The session keeps them until `/new`
    # or a replacement; they already show in the system, skills and memory fields,
    # so they are never fingerprinted themselves.
    identity_features: tuple[tuple[str, str], ...] = ()
    # The custom skills Dynamic left to the loader (`daimon.core.skill_loading`), as
    # (skill id, version): what the session may load instead of having attached.
    loadable_skills: tuple[tuple[str, str], ...] = ()
    # How the session reaches GitHub's MCP server, fixed at creation from the
    # session's own metadata. Never fingerprinted and never re-derived: the
    # desired `mcp_servers` follow the recorded mode, so turning the router
    # setting off later never flips a routed session (or the reverse).
    github_transport: GithubTransport = "direct"

    # Mutable axis — a difference here can be applied to the live session.
    tools_sha256: str
    mcp_servers_sha256: str
    env_sha256: str | None

    # Handles: what to call to apply a mutable change. Never fingerprinted.
    env_file_id: str | None = None
    env_resource_id: str | None = None
    repo_resource_id: str | None = None
    repo_resource_ids: dict[str, str] = Field(default_factory=dict)
    github_repo_map_file_id: str | None = None
    github_repo_map_resource_id: str | None = None
    github_repo_script_file_id: str | None = None
    github_repo_script_resource_id: str | None = None
    repo_mount_path: str | None = None
    repo_token_issued_at: int | None = None
    token_issued_at_by_installation: dict[int, int] = Field(
        default_factory=lambda: dict[int, int]()
    )

    # Diagnostics only. Never fingerprinted — an agent version bump on its own
    # is not a configuration change to the session that already froze it.
    agent_version: int
    agent_name: str

    @property
    def receiver_bindings(self) -> tuple[DeclaredReceiver, ...]:
        return self.declared_receivers

    @model_validator(mode="after")
    def _valid_door_mount(self) -> Self:
        mount = self.door_mount
        active = self.legacy_receiver_names
        if active is not None and (
            mount is None
            or len(set(active)) != len(active)
            or not set(active).issubset(slot.name for slot in mount.slots)
        ):
            raise ValueError("invalid active legacy receivers")
        if self.declared_receivers or self.receiver_only:
            if (
                mount is not None
                or not self.has_declared_receiver
                or self.receiver_vault_id is None
                or self.vault_id is None
                or any(receiver.channel_scoped for receiver in self.declared_receivers)
                or len({receiver.name for receiver in self.declared_receivers})
                != len(self.declared_receivers)
                or len({receiver.local_url for receiver in self.declared_receivers})
                != len(self.declared_receivers)
            ):
                raise ValueError("invalid declared receiver installation")
            grant = self.chat_session_id
            if grant is None or str(UUID(grant)) != grant:
                raise ValueError("invalid receiver grant")
        elif self.receiver_vault_id is not None:
            raise ValueError("receiver vault without receivers")
        if mount is None:
            return self
        if self.vault_id is None or self.vault_id in (
            mount.relay_vault_id,
            mount.execution_vault_id,
        ):
            raise ValueError("invalid ordinary vault for receiver")
        _door_text(self.vault_id)
        grant = self.chat_session_id
        if grant is None or str(UUID(grant)) != grant:
            raise ValueError("invalid receiver grant")
        return self


def refreshed_unavailable_state(
    previous: SessionSnapshot,
    refused_urls: tuple[str, ...],
    *,
    now: datetime,
) -> dict[str, tuple[tuple[str, datetime], ...] | tuple[str, ...]]:
    """Keep first refusal times and deliver each continuous refusal once."""
    previous_times = dict(previous.unavailable_repos)
    refused = set(refused_urls)
    sent = tuple(url for url in previous.unavailable_notice_sent if url in refused)
    pending = tuple(
        dict.fromkeys(
            (
                *previous.unavailable_notice_pending,
                *(url for url in refused_urls if url not in sent),
            )
        )
    )
    return {
        "unavailable_repos": tuple((url, previous_times.get(url, now)) for url in refused_urls),
        "unavailable_notice_pending": pending,
        "unavailable_notice_sent": sent,
    }


def canonical_json(obj: JsonValue) -> str:
    """One byte-stable JSON encoding: sorted keys, no insignificant whitespace."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _sha256_of(payload: str) -> str:
    return hashlib.sha256(payload.encode()).hexdigest()


def _hash_model_list(items: Sequence[BaseModel]) -> str:
    """sha256 over the canonical JSON of the items, sorted by their own encoding.

    Sorting by encoding rather than by a per-type key means a list whose members
    were merely reordered hashes the same, without this module having to know
    which field identifies each union member.
    """
    dumped: list[JsonValue] = [item.model_dump(mode="json") for item in items]
    return _hash_json_list(dumped)


def _hash_json_list(dumped: list[JsonValue]) -> str:
    return _sha256_of(canonical_json(sorted(dumped, key=canonical_json)))


def hash_system(system: str | None) -> str | None:
    """None for no system prompt — distinct from the hash of an empty prompt."""
    return None if system is None else _sha256_of(system)


def hash_skills(skills: Sequence[MaSkill]) -> str:
    return _hash_model_list(skills)


def skill_versions(skills: Sequence[MaSkill]) -> tuple[tuple[str, str], ...]:
    """(skill id, version) of each custom skill, as `loadable_skills` keeps them."""
    return tuple((skill.skill_id, skill.version) for skill in skills if skill.type == "custom")


def hash_tools(tools: Sequence[MaTool]) -> str:
    dumped: list[JsonValue] = []
    for tool in tools:
        value = tool.model_dump(mode="json")
        # MA echoes this documented default even when the agent omitted it.
        # Null is also an omitted grant; other policies still read as drift.
        if isinstance(tool, BetaManagedAgentsCustomTool) and value.get("permission_policy") in (
            None,
            {"type": "always_allow"},
        ):
            value.pop("permission_policy", None)
        dumped.append(value)
    return _hash_json_list(dumped)


def hash_mcp_servers(mcp_servers: Sequence[BetaManagedAgentsMCPServerURLDefinition]) -> str:
    return _hash_model_list(mcp_servers)


def hash_env_bytes(content: bytes) -> str:
    """Hash the exact bytes `credential_env.assemble_env_bytes` produces."""
    return hashlib.sha256(content).hexdigest()


def private_chat_shared_memory_read_only(
    *, channel_id: str | None, private_dm_id: str | None = None, is_dm: bool = False
) -> bool:
    """A routine's private transcript stamp alone does not make it a private chat."""
    # The defaults package imports the stores that depend on SessionSnapshot.
    from daimon.core.defaults.metadata import is_private_routine_stamp

    return (
        is_dm
        or (channel_id or "").startswith(WEB_PLACE_PREFIX)
        or (private_dm_id is not None and not is_private_routine_stamp(private_dm_id))
    )


def fingerprint_identity(snapshot: SessionSnapshot) -> str:
    fields = _IDENTITY_FIELDS
    if snapshot.github_mode == "app":
        fields = (*fields, "github_mode", "repo_urls")
        if snapshot.token_scopes:
            fields = (*fields, "token_scopes")
        if snapshot.github_repo_map_sha256 is not None:
            fields = (*fields, "github_repo_map_sha256", "github_repo_script_sha256")
    if snapshot.personal_memory_store_id is not None:
        # Only when set, so every snapshot without one keeps the fingerprint
        # it was recorded with.
        fields = (*fields, "personal_memory_store_id")
    if snapshot.shared_memory_read_only:
        fields = (*fields, "shared_memory_read_only")
    if snapshot.mcp_hold is not None:
        fields = (*fields, "mcp_hold")
    if snapshot.memory_scope is not None:
        fields = (*fields, "memory_scope")
    if snapshot.space_binding is not None:
        fields = (*fields, "space_binding")
    if snapshot.model_effort is not None:
        fields = (*fields, "model_effort")
    if snapshot.loadable_skills:
        fields = (*fields, "loadable_skills")
    return _fingerprint(snapshot, fields)


def fingerprint_mutable(snapshot: SessionSnapshot) -> str:
    return _fingerprint(snapshot, _MUTABLE_FIELDS)


def _fingerprint(snapshot: SessionSnapshot, fields: Sequence[str]) -> str:
    dumped: dict[str, JsonValue] = snapshot.model_dump(mode="json")
    if "token_scopes" in fields:
        dumped["token_scopes"] = [
            [installation_id, list(repo_ids)]
            for installation_id, repo_ids in token_scope_identity(snapshot.token_scopes)
        ]
    return _sha256_of(canonical_json({name: dumped[name] for name in fields}))


def token_scope_identity(scopes: Sequence[TokenScope]) -> tuple[tuple[int, tuple[int, ...]], ...]:
    """Scope and installation affect identity; issue time and token ID do not."""
    return tuple(
        sorted(
            (installation_id, tuple(sorted(repo_ids)))
            for installation_id, _, repo_ids, _, _ in map(token_scope_parts, scopes)
        )
    )


def token_scope_parts(
    scope: TokenScope,
) -> tuple[int, int | None, tuple[int, ...], int | None, str | None]:
    if len(scope) == 5:
        return scope
    return scope[0], None, scope[1], None, None


def snapshot_from_created_session(
    session: BetaManagedAgentsSession,
    *,
    env_sha256: str | None,
    env_file_id: str | None,
    repo_token_issued_at: int | None,
    vault_id: str | None,
    sent_skills: Sequence[MaSkill],
    sent_system: str | None = None,
    github_mode: Literal["legacy", "app"] = "app",
    personal_memory_store_ids: Collection[str] = (),
    mcp_hold: str | None = None,
    memory_scope: str | None = None,
    identity_features: tuple[tuple[str, str], ...] = (),
    model_effort: str | None = None,
    loadable_skills: Sequence[MaSkill] = (),
) -> SessionSnapshot:
    """Snapshot a session we just created, from the response plus what we sent.

    `model_effort` is the effort the conversation's choice sent, if any.

    `memory_scope` is the isolation scope the creator built the session for,
    whether or not a store mounted.

    `mcp_hold` is the hold key of the Daimon credential the creator mounted
    (None when it mounted the ordinary one, or none).

    `sent_system` is the system prompt sent as the session's own override
    (`daimon.core.platform_system`); it is hashed instead of the agent's.

    `personal_memory_store_ids` are the personal stores the creator may have
    mounted; a memory-store resource is classed as personal only by its id,
    never by its name or mount order, which MA does not promise to keep.

    `env_sha256` and `repo_token_issued_at` are not readable back off the
    session — only the creator knows the bytes it uploaded and when it minted
    the clone token — so the caller supplies them.

    `sent_skills` are hashed instead of the session's own: MA echoes a skill
    sent as `version="latest"` back at the version it resolved, which the
    desired snapshot (built from the agent's `"latest"`) would read as drift
    on every turn after.
    """
    snapshot = _snapshot_from_session(
        session,
        skills_sha256=hash_skills(sent_skills),
        env_sha256=env_sha256,
        env_file_id=env_file_id,
        repo_token_issued_at=repo_token_issued_at,
        vault_id=vault_id,
        github_mode=github_mode,
        personal_memory_store_ids=personal_memory_store_ids,
    )
    snapshot = snapshot.model_copy(
        update={
            "mcp_hold": mcp_hold,
            "memory_scope": memory_scope,
            "shared_memory_read_only": memory_scope is None and snapshot.shared_memory_read_only,
            "identity_features": identity_features,
            "model_effort": model_effort,
            "loadable_skills": skill_versions(loadable_skills),
        }
    )
    if sent_system is None:
        return snapshot
    return snapshot.model_copy(update={"system_sha256": hash_system(sent_system)})


def snapshot_from_retrieved_session(
    session: BetaManagedAgentsSession,
    *,
    env_sha256: str | None = None,
    repo_token_issued_at: int | None = None,
    vault_id: str | None = None,
    personal_memory_store_ids: Collection[str] = (),
) -> SessionSnapshot:
    """Snapshot a session created before snapshots were persisted (backfill).

    Everything the session itself reports is authoritative; `env_sha256` and
    `repo_token_issued_at` default to None because a row written before this
    existed has no record of them, which reads downstream as "unknown, refresh".
    """
    return _snapshot_from_session(
        session,
        skills_sha256=hash_skills(session.agent.skills),
        env_sha256=env_sha256,
        env_file_id=None,
        repo_token_issued_at=repo_token_issued_at,
        vault_id=vault_id,
        personal_memory_store_ids=personal_memory_store_ids,
    )


def _snapshot_from_session(
    session: BetaManagedAgentsSession,
    *,
    skills_sha256: str,
    env_sha256: str | None,
    env_file_id: str | None,
    repo_token_issued_at: int | None,
    vault_id: str | None,
    github_mode: Literal["legacy", "app"] = "app",
    personal_memory_store_ids: Collection[str] = (),
) -> SessionSnapshot:
    from daimon.core.defaults.metadata import MA_METADATA_KEY_CHANNEL, MA_METADATA_KEY_PRIVATE_DM

    env_resource_id: str | None = None
    resolved_env_file_id = env_file_id
    repo_resource_id: str | None = None
    repo_resource_ids: dict[str, str] = {}
    github_repo_map_file_id: str | None = None
    github_repo_map_resource_id: str | None = None
    github_repo_script_file_id: str | None = None
    github_repo_script_resource_id: str | None = None
    repo_urls: list[str] = []
    repo_url: str | None = None
    repo_branch: str | None = None
    repo_mount_path: str | None = None
    memory_store_id: str | None = None
    personal_memory_store_id: str | None = None
    memory_accesses: list[str | None] = []
    shared_memory_access: str | None = None

    for resource in session.resources:
        if isinstance(resource, BetaManagedAgentsFileResource):
            if resource.mount_path.endswith(_ENV_MOUNT_SUFFIX):
                env_resource_id = resource.id
                resolved_env_file_id = resolved_env_file_id or resource.file_id
            elif (
                resource.mount_path.endswith("/github-repos.tsv")
                or resource.mount_path == "github-repos.tsv"
            ):
                github_repo_map_resource_id = resource.id
                github_repo_map_file_id = resource.file_id
            elif (
                resource.mount_path.endswith("/github-repo.sh")
                or resource.mount_path == "github-repo.sh"
            ):
                github_repo_script_resource_id = resource.id
                github_repo_script_file_id = resource.file_id
        elif isinstance(resource, BetaManagedAgentsGitHubRepositoryResource):
            repo_urls.append(resource.url)
            resource_id = cast(str | None, resource.id)
            if resource_id is not None:
                repo_resource_ids[resource.url] = resource_id
            repo_resource_id = resource.id
            repo_url = resource.url
            repo_mount_path = resource.mount_path
            if isinstance(resource.checkout, BetaManagedAgentsBranchCheckout):
                repo_branch = resource.checkout.name
        else:
            if resource.memory_store_id in personal_memory_store_ids:
                personal_memory_store_id = resource.memory_store_id
            else:
                memory_store_id = resource.memory_store_id
                shared_memory_access = resource.access
            memory_accesses.append(resource.access)

    # Read-only only when every memory mount is: one writable mount, shared or
    # personal, is writable memory, and a turn that must be read-only replaces it.
    memory_read_only = bool(memory_accesses) and all(
        access == "read_only" for access in memory_accesses
    )
    agent = session.agent
    metadata = session.metadata or {}
    return SessionSnapshot(
        ma_agent_id=agent.id,
        model_id=agent.model.id,
        model_speed=getattr(agent.model, "speed", None) or "standard",
        system_sha256=hash_system(without_repo_instructions(agent.system)),
        skills_sha256=skills_sha256,
        environment_id=session.environment_id,
        github_mode=github_mode,
        repo_urls=tuple(sorted(repo_urls)) if github_mode == "app" else (),
        repo_url=None if github_mode == "app" else repo_url,
        repo_branch=None if github_mode == "app" else repo_branch,
        memory_store_id=memory_store_id,
        memory_read_only=memory_read_only,
        shared_memory_read_only=shared_memory_access == "read_only"
        and private_chat_shared_memory_read_only(
            channel_id=metadata.get(MA_METADATA_KEY_CHANNEL),
            private_dm_id=metadata.get(MA_METADATA_KEY_PRIVATE_DM),
        ),
        personal_memory_store_id=personal_memory_store_id,
        vault_id=vault_id if vault_id is not None else next(iter(session.vault_ids), None),
        chat_session_id=session.metadata.get(MA_METADATA_KEY_CHAT_SESSION),
        tools_sha256=hash_tools(agent.tools),
        mcp_servers_sha256=hash_mcp_servers(agent.mcp_servers),
        env_sha256=env_sha256,
        env_file_id=resolved_env_file_id,
        env_resource_id=env_resource_id,
        repo_resource_id=repo_resource_id,
        repo_resource_ids=repo_resource_ids,
        github_transport=(
            "router" if metadata.get(MA_METADATA_KEY_GITHUB_TRANSPORT) == "router" else "direct"
        ),
        github_repo_map_sha256=metadata.get("daimon_github_repo_map_sha256"),
        github_repo_script_sha256=metadata.get("daimon_github_repo_script_sha256"),
        github_repo_map_file_id=github_repo_map_file_id,
        github_repo_map_resource_id=github_repo_map_resource_id,
        github_repo_script_file_id=github_repo_script_file_id,
        github_repo_script_resource_id=github_repo_script_resource_id,
        repo_mount_path=repo_mount_path,
        repo_token_issued_at=repo_token_issued_at,
        agent_version=agent.version,
        agent_name=agent.name,
    )


def session_skills(
    agent: BetaManagedAgentsAgent,
    channel_skills: Sequence[MaSkill] = (),
    *,
    identity: SessionIdentity | None = None,
) -> list[MaSkill]:
    """The skills a session runs: the agent's own, then the turn's extra ones.

    The one definition `create_session` and the drift check both use, so a
    session started with a channel's skills reads as current on its next turn.
    The extra ones, the platform's then the channel's, are decided at
    admission (`daimon.core.channel_skills`). `identity` leaves out the agent's
    own that it turns off or leaves to the loader (`SessionIdentity.own_skills`).
    """
    own = None if identity is None else identity.own_skills(agent.skills)
    return [*(agent.skills if own is None else own), *channel_skills]


def narrowed_agent(
    agent: BetaManagedAgentsAgent, toolset: SessionToolset | None
) -> BetaManagedAgentsAgent:
    """`agent` without the servers, and their tools, that `toolset.servers` leaves out."""
    if toolset is None or toolset.servers is None:
        return agent
    out = frozenset(s.name for s in agent.mcp_servers) | frozenset(
        t.mcp_server_name for t in agent.tools if isinstance(t, BetaManagedAgentsMCPToolset)
    )
    out -= toolset.servers
    return agent.model_copy(
        update={"mcp_servers": visible_mcp_servers(agent, out), "tools": visible_tools(agent, out)}
    )


def left_serverless(agent: BetaManagedAgentsAgent, toolset: SessionToolset) -> bool:
    """Whether `toolset.servers` leaves this narrowed `agent` none: only servers read a
    session's vault, so it then mounts none."""
    return toolset.servers is not None and not agent.mcp_servers and not toolset.connections


def _with_toolset(
    agent: BetaManagedAgentsAgent,
    hidden: frozenset[str],
    toolset: SessionToolset | None,
    public_url: str | None,
) -> tuple[BetaManagedAgentsAgent, frozenset[str]]:
    """The agent and hidden servers as the session's features leave them."""
    if toolset is None:
        return agent, hidden
    agent = narrowed_agent(agent, toolset)
    if toolset.connections and public_url is not None:
        agent = _with_connections_alone(agent, public_url)
    elif not toolset.daimon_tools:
        hidden = hidden | {DAIMON_SERVER_NAME}
    if toolset.builtins:
        dumped = _dumped(agent.tools)
        tools = _retyped(agent.tools, dumped, toolset.apply_builtins(dumped))
        agent = agent.model_copy(update={"tools": tools})
    return agent, hidden


def _with_connections_alone(
    agent: BetaManagedAgentsAgent, public_url: str
) -> BetaManagedAgentsAgent:
    """An isolated agent with Daimon's server for its connections and nothing else of it,
    whatever its own setup names of that server, but for a tool it turned off by name."""
    own = [
        tool
        for tool in agent.tools
        if isinstance(tool, BetaManagedAgentsMCPToolset)
        and tool.mcp_server_name == DAIMON_SERVER_NAME
    ]
    off = {config.name for tool in own for config in tool.configs or () if not config.enabled}
    toolset = {
        "type": "mcp_toolset",
        "mcp_server_name": DAIMON_SERVER_NAME,
        "default_config": {"enabled": False, "permission_policy": {"type": "always_allow"}},
        "configs": [
            {"name": name, "enabled": True, "permission_policy": {"type": "always_allow"}}
            for name in sorted(ISOLATED_AGENT_TOOLS - off)
        ],
    }
    server = BetaManagedAgentsMCPServerURLDefinition(
        name=DAIMON_SERVER_NAME, type="url", url=public_url
    )
    bare = [s for s in agent.mcp_servers if s.name != DAIMON_SERVER_NAME]
    tools = [*(tool for tool in agent.tools if tool not in own), _TOOL.validate_python(toolset)]
    return agent.model_copy(update={"mcp_servers": [*bare, server], "tools": tools})


def _dumped(tools: Sequence[MaTool]) -> list[dict[str, Any]]:
    # A read model's unset fields dump as None, which the param types refuse.
    return [tool.model_dump(mode="json", exclude_none=True) for tool in tools]


def _retyped(
    tools: Sequence[MaTool], dumped: Sequence[dict[str, Any]], changed: Sequence[dict[str, Any]]
) -> list[MaTool]:
    """`changed` as tools: an entry equal to its dump stays the tool it came from, unvalidated.

    Only an entry a rule changed is validated, so a tool the API answered in a short
    form (a config without `enabled`) passes through as read.
    """
    return [
        tools[index]
        if index < len(dumped) and entry == dumped[index]
        else _TOOL.validate_python(entry)
        for index, entry in enumerate(changed)
    ]


def session_tools(
    agent: BetaManagedAgentsAgent,
    hidden_mcp_server_names: frozenset[str],
    *,
    tool_safety: ToolSafetyPolicy,
    public_url: str | None,
    asks_before_publishing: bool = False,
    confirmed_tools: frozenset[str] = frozenset(),
    daimon_rule_tools: frozenset[str] = frozenset(),
    legacy_memory_servers: tuple[str, ...] = (),
    toolset: SessionToolset | None = None,
    has_skills: bool = False,
) -> Sequence[MaTool]:
    """The tools a session for this caller runs: the visible ones, tool safety applied,
    and the publish tools asking first when the turn's agent may not publish freely.
    `daimon_rule_tools` are the daimon tools an agent rule asks or denies on
    (`agent_tool_rules.daimon_rule_tools`); they, and the `call_tool` proxy,
    ask too, and an agent with none hashes as it always did.

    The one definition `create_session`, the bind-time drift check and the
    in-place update all use. Hashing or pushing the agent's raw tools instead
    read every gated session as drifted and wrote `always_allow` back onto it
    on its next turn, so third-party writes stopped asking after the first.
    `toolset` is what the session's features change (`SessionToolset`).

    `has_skills`: the session runs skills, which need the read tool, so read stays
    on whatever turned it off. Anthropic refuses a session, or an update, with
    skills and no read; a session keeps its skills until `/new`, so "Read files"
    Off reaches it then. Every caller passes it (`test_session_tools_callers`).
    """
    agent, hidden_mcp_server_names = _with_toolset(
        agent, hidden_mcp_server_names, toolset, public_url
    )
    visible = visible_tools(agent, hidden_mcp_server_names)
    dumped = _dumped(visible)
    # An agent written before a daimon tool was renamed still names the old one.
    named = with_current_tool_names(dumped) or dumped
    gated = session_tools_for_policy(
        tool_safety,
        named,
        trusted_servers=trusted_servers_for(
            public_url, {s.name: s.url for s in visible_mcp_servers(agent, hidden_mcp_server_names)}
        ),
        asks_before_publishing=asks_before_publishing,
        confirmed_tools=confirmed_tools,
        daimon_rule_tools=daimon_rule_tools,
    )
    payload = gated if gated is not None else named
    hidden_tools = frozenset[str]() if toolset is None else toolset.hidden_daimon_tools
    if legacy_memory_servers:
        payload = suppress_legacy_readers(payload, legacy_memory_servers)
    if hidden_tools:
        payload = disable_mcp_tools(payload, (DAIMON_SERVER_NAME,), hidden_tools)
    if has_skills:
        from daimon.core.features.model_input import with_read_kept

        payload = with_read_kept(payload)
    return visible if payload is dumped else _retyped(visible, dumped, payload)


def snapshot_has_skills(snapshot: SessionSnapshot) -> bool:
    """Whether the session `snapshot` records runs any skills."""
    return snapshot.skills_sha256 != hash_skills(())


def has_daimon_toolset(
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition], tools: Sequence[MaTool]
) -> bool:
    return any(server.name == DAIMON_SERVER_NAME for server in servers) and any(
        isinstance(tool, BetaManagedAgentsMCPToolset) and tool.mcp_server_name == DAIMON_SERVER_NAME
        for tool in tools
    )


def needs_chat_session(
    agent: BetaManagedAgentsAgent,
    *,
    uses_receiver_session_credentials: bool,
    toolset: SessionToolset,
    hidden: frozenset[str] = frozenset(),
) -> bool:
    """Whether this configuration needs an ordinary per-session Daimon credential."""
    if toolset.connections:
        return True
    if not uses_receiver_session_credentials:
        return any(server.name == DAIMON_SERVER_NAME for server in agent.mcp_servers)
    return (
        toolset.daimon_tools
        and DAIMON_SERVER_NAME not in hidden
        and has_daimon_toolset(agent.mcp_servers, agent.tools)
    )


def session_mcp_servers(
    agent: BetaManagedAgentsAgent,
    hidden_mcp_server_names: frozenset[str],
    *,
    tool_safety: ToolSafetyPolicy,
    public_url: str | None,
    confirmed_tools: frozenset[str] = frozenset(),
    chat_session_id: str | None = None,
    github_transport: GithubTransport = "direct",
    toolset: SessionToolset | None = None,
) -> Sequence[BetaManagedAgentsMCPServerURLDefinition]:
    """The MCP servers a session for this caller runs, a foreign `daimon-mcp` re-pointed.

    With `github_transport="router"` (and a `public_url`), a server attached at
    GitHub's hosted MCP URL is re-pointed at the deployment's GitHub MCP router
    under the same name, so its toolset and permission policy are unchanged.
    With Daimon tools off, `daimon-mcp` is left out like a hidden server, unless the
    agent uses connections (`SessionToolset.connections`): then it is there for them alone.
    """
    servers, _ = session_mcp_servers_with_healing(
        agent,
        hidden_mcp_server_names,
        tool_safety=tool_safety,
        public_url=public_url,
        confirmed_tools=confirmed_tools,
        chat_session_id=chat_session_id,
        github_transport=github_transport,
        toolset=toolset,
    )
    return servers


def session_mcp_servers_with_healing(
    agent: BetaManagedAgentsAgent,
    hidden_mcp_server_names: frozenset[str],
    *,
    tool_safety: ToolSafetyPolicy,
    public_url: str | None,
    confirmed_tools: frozenset[str] = frozenset(),
    chat_session_id: str | None = None,
    github_transport: GithubTransport = "direct",
    toolset: SessionToolset | None = None,
) -> tuple[Sequence[BetaManagedAgentsMCPServerURLDefinition], bool]:
    """Return the effective servers and whether a reserved server URL was repaired."""
    agent, hidden_mcp_server_names = _with_toolset(
        agent, hidden_mcp_server_names, toolset, public_url
    )
    visible = visible_mcp_servers(agent, hidden_mcp_server_names)
    healed = heal_reserved_server(
        tool_safety,
        [server.model_dump(mode="json") for server in visible],
        public_url=public_url,
        confirmed_tools=confirmed_tools,
    )
    servers = visible if healed is None else _MCP_SERVERS.validate_python(healed)
    if public_url is None:
        return servers, healed is not None
    if chat_session_id is not None:
        servers = [
            server.model_copy(update={"url": session_mcp_url(public_url, chat_session_id)})
            if server.name == "daimon-mcp"
            else server
            for server in servers
        ]
    if github_transport == "router":
        servers = [
            server.model_copy(update={"url": github_router_url(public_url)})
            if same_mcp_url(server.url, GITHUB_COPILOT_MCP_URL)
            else server
            for server in servers
        ]
    return servers, healed is not None


def desired_snapshot(
    agent: BetaManagedAgentsAgent,
    *,
    hidden_mcp_server_names: frozenset[str],
    environment_id: str,
    env_sha256: str | None,
    repo_url: str | None,
    github_mode: Literal["legacy", "app"] = "app",
    repo_urls: tuple[str, ...] = (),
    token_repo_urls: tuple[str, ...] = (),
    token_scopes: tuple[TokenScope, ...] = (),
    github_repo_map_sha256: str | None = None,
    github_repo_script_sha256: str | None = None,
    repo_branch: str | None,
    memory_store_id: str | None,
    vault_id: str | None,
    chat_session_id: str | None = None,
    env_file_id: str | None = None,
    memory_read_only: bool = False,
    shared_memory_read_only: bool = False,
    personal_memory_store_id: str | None = None,
    asks_before_publishing: bool = False,
    confirmed_tools: frozenset[str] = frozenset(),
    daimon_rule_tools: frozenset[str] = frozenset(),
    legacy_memory_servers: tuple[str, ...] = (),
    mcp_hold: str | None = None,
    memory_scope: str | None = None,
    model_effort: str | None = None,
    github_transport: GithubTransport = "direct",
    repo_mount_path: str | None = None,
    repo_token_issued_at: int | None = None,
    token_issued_at_by_installation: dict[int, int] | None = None,
    tool_safety: ToolSafetyPolicy,
    public_url: str | None = None,
    channel_skills: Sequence[MaSkill] = (),
    system_override: str | None = None,
    toolset: SessionToolset | None = None,
    identity: SessionIdentity | None = None,
    identity_features: tuple[tuple[str, str], ...] = (),
    loadable_skills: Sequence[MaSkill] = (),
) -> SessionSnapshot:
    """What a session created right now, for this caller, would be running.

    Resource-id handles are None: a desired configuration has no resources yet.
    Compare this against a recorded snapshot's fingerprints, never field by
    field against its handles.

    `hidden_mcp_server_names` is what `create_session` would leave out of this
    caller's session — the servers only somebody else's OAuth grant can
    authenticate. Both arrays are hashed after that cut, or a session created
    with those overrides reads as drifted on every turn and has the hidden
    servers pushed straight back onto it. `tool_safety` and `public_url` are
    the deployment's, for the same reason: both arrays are hashed as
    `create_session` gates them (`session_tools`). `channel_skills` are the
    turn's channel's extra skills, hashed with the agent's (`session_skills`).
    `system_override` is the prompt sent in place of the agent's own, hashed
    instead of it. `github_transport` is the recorded session's own mode (absent
    means direct), never the router setting's current value. `identity` is the
    session's `SessionIdentity`, `identity_features` what it stores.
    """
    skills = session_skills(agent, channel_skills, identity=identity)
    shared_memory_read_only = shared_memory_read_only and memory_store_id is not None
    return SessionSnapshot(
        ma_agent_id=agent.id,
        model_id=agent.model.id,
        model_speed=getattr(agent.model, "speed", None) or "standard",
        system_sha256=hash_system(agent.system if system_override is None else system_override),
        skills_sha256=hash_skills(skills),
        environment_id=environment_id,
        github_mode=github_mode,
        repo_urls=repo_urls if github_mode == "app" else (),
        token_repo_urls=token_repo_urls if github_mode == "app" else (),
        token_scopes=token_scopes if github_mode == "app" else (),
        github_repo_map_sha256=github_repo_map_sha256 if github_mode == "app" else None,
        github_repo_script_sha256=github_repo_script_sha256 if github_mode == "app" else None,
        repo_url=repo_url,
        repo_branch=repo_branch,
        memory_store_id=memory_store_id,
        # No mount has no writable memory. Match the observed snapshot so a
        # provisioning outage does not cause a replacement on every turn. Either
        # store counts: a session holding only a personal mount (the shared
        # provisioning failed) still has memory a read-only turn must not write.
        memory_read_only=(
            memory_read_only
            and (memory_store_id is not None or personal_memory_store_id is not None)
        )
        or (shared_memory_read_only and personal_memory_store_id is None),
        shared_memory_read_only=shared_memory_read_only,
        personal_memory_store_id=personal_memory_store_id,
        vault_id=vault_id,
        chat_session_id=chat_session_id,
        mcp_hold=mcp_hold,
        memory_scope=memory_scope,
        model_effort=model_effort,
        identity_features=identity_features,
        loadable_skills=skill_versions(loadable_skills),
        github_transport=github_transport,
        tools_sha256=hash_tools(
            session_tools(
                agent,
                hidden_mcp_server_names,
                tool_safety=tool_safety,
                public_url=public_url,
                asks_before_publishing=asks_before_publishing,
                confirmed_tools=confirmed_tools,
                daimon_rule_tools=daimon_rule_tools,
                legacy_memory_servers=legacy_memory_servers,
                toolset=toolset,
                has_skills=bool(skills),
            )
        ),
        mcp_servers_sha256=hash_mcp_servers(
            session_mcp_servers(
                agent,
                hidden_mcp_server_names,
                tool_safety=tool_safety,
                public_url=public_url,
                confirmed_tools=confirmed_tools,
                chat_session_id=chat_session_id,
                github_transport=github_transport,
                toolset=toolset,
            )
        ),
        env_sha256=env_sha256,
        env_file_id=env_file_id,
        env_resource_id=None,
        repo_resource_id=None,
        repo_mount_path=repo_mount_path,
        repo_token_issued_at=repo_token_issued_at,
        token_issued_at_by_installation=token_issued_at_by_installation or {},
        agent_version=agent.version,
        agent_name=agent.name,
    )
