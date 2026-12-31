"""Copy a deployment's Managed Agents resources into another Anthropic workspace.

Shell: every step is I/O against two workspaces and the map table. The
decisions it uses (which IDs to rewrite, creation order, version bumps) are
pure and live in `daimon.core.workspace_move`.

What is copied: every live agent, environment and memory store tagged with
one of this deployment's tenants or named anywhere in its database, and every
custom skill those agents use or the database names, with all of its
versions in order. Copies keep names, titles, definitions and metadata; IDs
inside them are rewritten to the copies' IDs. An agent's copy is brought to
its source's version number, so stored version numbers stay true.

Re-runnable: each copy is recorded in `workspace_move_map` as soon as it
exists, with the source's version, and a re-run updates only what changed
since. Nothing in the source workspace is changed.

A re-run with nothing changed reads little: agent versions and environment
timestamps come from the listings, skill versions from one skill listing,
and each memory store's content as hashes, without its text. Reads that do
not depend on each other run a few at a time.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import uuid
import zipfile
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal, cast

import anthropic
from anthropic import AsyncAnthropic
from anthropic._models import construct_type_unchecked
from anthropic.types.beta import (
    BetaEnvironment,
    BetaManagedAgentsAgent,
    BetaManagedAgentsMemoryStore,
    SkillCreateResponse,
    SkillListResponse,
    SkillRetrieveResponse,
)
from anthropic.types.beta.skills import VersionCreateResponse, VersionListResponse
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.mux_backend import managed_agents, platform_scope
from daimon.core.mux_compat import legacy_call, legacy_iter
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.workspace_move import (
    VERSION_BUMP_KEY,
    IdMap,
    MovedKind,
    WorkspaceMoveError,
    agent_creation_order,
    derived_agent_uuids,
    first_version_needs_bump_key,
    id_tokens,
    plan_version,
    rewrite_text,
    skill_version_id_forms,
)
from mux.contracts.ids import Scope
from mux.drivers.anthropic import (
    WORKSPACE_COPY_AUTHORIZATION,
    WORKSPACE_COPY_NAMESPACE,
    MemoryStoreDeleteAttempt,
    MemoryStoreRead,
    WorkspaceCopy,
)
from mux.state.mutation_retry import MAX_RETRY_AFTER_S
from pydantic import BaseModel, JsonValue

#: Agent fields a copy carries. Everything else is set by the API.
AGENT_FIELDS = ("name", "description", "model", "system", "tools", "mcp_servers", "skills")

RecordCopy = Callable[[WorkspaceMoveMapRow], Awaitable[None]]
Progress = Callable[[str], None]

#: Reads in flight at once against one workspace. Skills requests are paced
#: separately by the client's transport, whatever this allows.
_READ_CONCURRENCY = 8


@dataclass(frozen=True)
class SourceInventory:
    """The live resources to copy, read from the source workspace."""

    agents: list[BetaManagedAgentsAgent]
    environments: list[BetaEnvironment]
    memory_stores: list[BetaManagedAgentsMemoryStore]
    skill_ids: list[str]
    #: IDs the database names that are not live in the source (archived or gone).
    not_live: dict[str, str]
    #: Each listed skill's latest version, as the skill listing gave it.
    latest_skill_versions: dict[str, str | None] = field(default_factory=dict[str, str | None])


@dataclass
class CopyReport:
    created: dict[str, int] = field(default_factory=dict[str, int])
    retired: dict[str, int] = field(default_factory=dict[str, int])
    updated: dict[str, int] = field(default_factory=dict[str, int])
    unchanged: dict[str, int] = field(default_factory=dict[str, int])
    #: Agents whose copy could not land on exactly the source's version.
    inexact_versions: list[str] = field(default_factory=list[str])

    def count(self, bucket: dict[str, int], kind: str) -> None:
        bucket[kind] = bucket.get(kind, 0) + 1


def _dump(value: object) -> JsonValue:
    """SDK models and lists of them to plain JSON values."""
    if value is None or isinstance(value, str | int | float | bool):
        return value
    if isinstance(value, BaseModel):
        return value.model_dump(exclude_none=True, mode="json")
    if isinstance(value, list):
        return [_dump(item) for item in cast("list[object]", value)]
    raise TypeError(f"cannot copy a value of type {type(value).__name__}")


def _rewrite_json(value: dict[str, JsonValue], id_map: IdMap) -> dict[str, JsonValue]:
    rewritten = json.loads(rewrite_text(json.dumps(value), id_map))
    if not isinstance(rewritten, dict):
        raise TypeError("a rewritten JSON object stays an object")
    return cast("dict[str, JsonValue]", rewritten)


def _rewrite_metadata(value: Mapping[str, str] | None, id_map: IdMap) -> dict[str, str]:
    return {key: rewrite_text(item, id_map) for key, item in (value or {}).items()}


def _tenant_of(metadata: Mapping[str, str] | None) -> str | None:
    return (metadata or {}).get(MA_METADATA_KEY_TENANT)


def _provider[M](model: type[M], value: object) -> M:
    """Provider JSON as the SDK's model, built the way the SDK parses a response.

    Not `model_validate`: API responses legitimately carry nulls the models
    type as required (an environment's description), and the SDK accepts them.
    """
    return construct_type_unchecked(value=value, type_=model)


async def _all[T](items: AsyncIterator[T]) -> list[T]:
    return [item async for item in legacy_iter(items)]


async def _gather_bounded[T](calls: Sequence[Callable[[], Awaitable[T]]]) -> list[T]:
    """Run `calls` at most `_READ_CONCURRENCY` at a time; results in order.

    The first failure cancels the rest and is raised as it is (not wrapped in
    an exception group), so the CLI's error boundary still recognises it.
    """
    gate = asyncio.Semaphore(_READ_CONCURRENCY)

    async def one(call: Callable[[], Awaitable[T]]) -> T:
        async with gate:
            return await call()

    tasks = [asyncio.ensure_future(one(call)) for call in calls]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


@dataclass(frozen=True)
class Memory:
    id: str
    path: str
    content: str


@dataclass(frozen=True)
class MemoryDigest:
    """A memory without its text: the API's SHA-256 of the content's UTF-8 bytes."""

    id: str
    path: str
    content_sha256: str


def _content_sha256(content: str) -> str:
    return hashlib.sha256(content.encode(), usedforsecurity=False).hexdigest()


def _move_scope() -> Scope:
    """The operator's move authorization: platform-wide, across every tenant."""
    return platform_scope(
        "deployment.move_workspace", authorization_id=WORKSPACE_COPY_AUTHORIZATION
    )


type MemoryStoreDeletion = Literal["deleted", "not_deleted", "uncertain"]


def memory_store_deletion_outcome(
    attempt: MemoryStoreDeleteAttempt | None = None,
    *,
    fetched: bool | None = None,
    listed: bool | None = None,
) -> MemoryStoreDeletion:
    """A positive read proves presence. Absence takes two independent reads."""
    if attempt is not None:
        if attempt.failure is not None and attempt.failure.delivery == "rejected":
            return "not_deleted"
        if attempt.confirmed:
            return "deleted"
    if fetched is True or listed is True:
        return "not_deleted"
    if fetched is False and listed is False:
        return "deleted"
    return "uncertain"


async def resolve_memory_store_deletion(
    attempt: MemoryStoreDeleteAttempt | None,
    *,
    fetch: Callable[[], Awaitable[bool | None]],
    listing: Callable[[], Awaitable[bool | None]],
) -> MemoryStoreDeletion:
    outcome = memory_store_deletion_outcome(attempt)
    if outcome != "uncertain":
        return outcome
    fetched = await fetch()
    if fetched is True:
        return memory_store_deletion_outcome(attempt, fetched=fetched)
    return memory_store_deletion_outcome(attempt, fetched=fetched, listed=await listing())


class Workspace:
    """One Anthropic workspace's resources, through the provider layer, as SDK models.

    Calls go through `anthropic.workspace_copy@1` under the operator's move
    authorization; failures keep the SDK's own exception types.
    """

    def __init__(self, port: WorkspaceCopy) -> None:
        self._port = port
        self._scope = _move_scope()

    @classmethod
    def of(cls, client: AsyncAnthropic) -> Workspace:
        backend = managed_agents(client)
        return cls(backend.extension(WorkspaceCopy, namespace=WORKSPACE_COPY_NAMESPACE, version=1))

    async def agents(self, *, include_archived: bool = False) -> list[BetaManagedAgentsAgent]:
        listed = await _all(self._port.agents(self._scope, include_archived=include_archived))
        return [_provider(BetaManagedAgentsAgent, item) for item in listed]

    async def agent(self, agent_id: str) -> BetaManagedAgentsAgent:
        found = await legacy_call(self._port.agent(self._scope, agent_id))
        return _provider(BetaManagedAgentsAgent, found)

    async def create_agent(self, payload: Mapping[str, JsonValue]) -> BetaManagedAgentsAgent:
        created = await legacy_call(self._port.create_agent(self._scope, payload))
        return _provider(BetaManagedAgentsAgent, created)

    async def update_agent(
        self, agent_id: str, payload: Mapping[str, JsonValue]
    ) -> BetaManagedAgentsAgent:
        updated = await legacy_call(self._port.update_agent(self._scope, agent_id, payload))
        return _provider(BetaManagedAgentsAgent, updated)

    async def archive_agent(self, agent_id: str) -> None:
        await legacy_call(self._port.archive_agent(self._scope, agent_id))

    async def environments(self, *, include_archived: bool = False) -> list[BetaEnvironment]:
        listed = await _all(self._port.environments(self._scope, include_archived=include_archived))
        return [_provider(BetaEnvironment, item) for item in listed]

    async def environment(self, environment_id: str) -> BetaEnvironment:
        found = await legacy_call(self._port.environment(self._scope, environment_id))
        return _provider(BetaEnvironment, found)

    async def create_environment(self, payload: Mapping[str, JsonValue]) -> BetaEnvironment:
        created = await legacy_call(self._port.create_environment(self._scope, payload))
        return _provider(BetaEnvironment, created)

    async def update_environment(
        self, environment_id: str, payload: Mapping[str, JsonValue]
    ) -> None:
        await legacy_call(self._port.update_environment(self._scope, environment_id, payload))

    async def archive_environment(self, environment_id: str) -> None:
        await legacy_call(self._port.archive_environment(self._scope, environment_id))

    async def skills(self) -> list[SkillListResponse]:
        listed = await _all(self._port.skills(self._scope))
        return [_provider(SkillListResponse, item) for item in listed]

    async def skill(self, skill_id: str) -> SkillRetrieveResponse:
        found = await legacy_call(self._port.skill(self._scope, skill_id))
        return _provider(SkillRetrieveResponse, found)

    async def skill_versions(self, skill_id: str) -> list[VersionListResponse]:
        listed = await _all(self._port.skill_versions(self._scope, skill_id))
        return [_provider(VersionListResponse, item) for item in listed]

    async def skill_version_files(self, skill_id: str, version_id: str) -> list[tuple[str, bytes]]:
        """A version's files, unpacked from its zip."""
        content = await legacy_call(
            self._port.download_skill_version(self._scope, skill_id, version_id)
        )
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            return [
                (name, archive.read(name)) for name in archive.namelist() if not name.endswith("/")
            ]

    async def create_skill(
        self, display_title: str | None, files: list[tuple[str, bytes]]
    ) -> SkillCreateResponse:
        created = await legacy_call(self._port.create_skill(self._scope, display_title, files))
        return _provider(SkillCreateResponse, created)

    async def create_skill_version(
        self, skill_id: str, files: list[tuple[str, bytes]]
    ) -> VersionCreateResponse:
        created = await legacy_call(self._port.create_skill_version(self._scope, skill_id, files))
        return _provider(VersionCreateResponse, created)

    async def read_memory_store(self, store_id: str) -> MemoryStoreRead:
        return await legacy_call(self._port.read_memory_store(self._scope, store_id))

    async def list_memory_stores(
        self, *, include_archived: bool
    ) -> list[BetaManagedAgentsMemoryStore] | None:
        listed = await legacy_call(
            self._port.list_memory_stores(self._scope, include_archived=include_archived)
        )
        return None if listed is None else [self.memory_store_model(store) for store in listed]

    @staticmethod
    def memory_store_model(store: Mapping[str, JsonValue]) -> BetaManagedAgentsMemoryStore:
        return _provider(BetaManagedAgentsMemoryStore, store)

    async def memory_stores(
        self, *, include_archived: bool = False
    ) -> list[BetaManagedAgentsMemoryStore]:
        listed = await self.list_memory_stores(include_archived=include_archived)
        if listed is None:
            raise WorkspaceMoveError(
                "The provider's memory store listing could not be read completely."
            )
        return listed

    async def memory_store(self, store_id: str) -> BetaManagedAgentsMemoryStore:
        read = await self.read_memory_store(store_id)
        if read.state != "found":
            raise WorkspaceMoveError("A memory store could not be read.")
        assert read.store is not None
        return self.memory_store_model(read.store)

    async def create_memory_store(
        self, payload: Mapping[str, JsonValue]
    ) -> BetaManagedAgentsMemoryStore:
        created = await legacy_call(self._port.create_memory_store(self._scope, payload))
        return _provider(BetaManagedAgentsMemoryStore, created)

    async def update_memory_store(self, store_id: str, payload: Mapping[str, JsonValue]) -> None:
        await legacy_call(self._port.update_memory_store(self._scope, store_id, payload))

    async def delete_memory_store(self, store_id: str) -> MemoryStoreDeleteAttempt:
        return await legacy_call(self._port.delete_memory_store(self._scope, store_id))

    async def memories(self, store_id: str) -> list[Memory]:
        """Every memory in a store (directory entries left out)."""
        listed = await _all(self._port.memories(self._scope, store_id))
        return [
            Memory(
                id=str(item["id"]), path=str(item["path"]), content=str(item.get("content") or "")
            )
            for item in listed
            if item.get("type") == "memory"
        ]

    async def memory_digests(self, store_id: str) -> list[MemoryDigest]:
        """Every memory's path and content hash, without reading the content."""
        listed = await _all(self._port.memory_digests(self._scope, store_id))
        return [
            MemoryDigest(
                id=str(item["id"]),
                path=str(item["path"]),
                content_sha256=str(item["content_sha256"]),
            )
            for item in listed
            if item.get("type") == "memory"
        ]

    async def create_memory(self, store_id: str, path: str, content: str) -> None:
        await legacy_call(self._port.create_memory(self._scope, store_id, path, content))

    async def update_memory(self, store_id: str, memory_id: str, content: str) -> None:
        await legacy_call(self._port.update_memory(self._scope, store_id, memory_id, content))

    async def delete_memory(self, store_id: str, memory_id: str) -> None:
        await legacy_call(self._port.delete_memory(self._scope, store_id, memory_id))


async def read_inventory(
    source: Workspace,
    *,
    tenant_ids: set[str],
    referenced_ids: Iterable[str],
) -> SourceInventory:
    """The source's live resources that belong to this deployment.

    A resource belongs when its metadata names one of `tenant_ids` or when the
    database references it. Skills have no metadata: a skill belongs when a
    copied agent uses it or the database references it.
    """
    # Skill version IDs are carried with their skill, not looked up as resources.
    referenced = {
        token for token in referenced_ids if not token.startswith(("skill_version_", "skver_"))
    }
    agents = [
        agent
        for agent in await source.agents()
        if agent.archived_at is None
        and (_tenant_of(agent.metadata) in tenant_ids or agent.id in referenced)
    ]
    environments = [
        environment
        for environment in await source.environments()
        if environment.archived_at is None
        and (_tenant_of(environment.metadata) in tenant_ids or environment.id in referenced)
    ]
    memory_stores = [
        store
        for store in await source.memory_stores()
        if store.archived_at is None
        and (_tenant_of(store.metadata) in tenant_ids or store.id in referenced)
    ]
    skill_ids = {
        skill.skill_id for agent in agents for skill in agent.skills if skill.type == "custom"
    }
    # One listing gives every skill's latest version: a re-run checks skills
    # against it instead of reading each skill, one paced request at a time.
    latest = {skill.id: skill.latest_version for skill in await source.skills()}
    live = (
        {agent.id for agent in agents}
        | {environment.id for environment in environments}
        | {store.id for store in memory_stores}
    )
    not_live: dict[str, str] = {}
    others: list[str] = []
    for token in sorted(referenced - live):
        if not token.startswith("skill_"):
            others.append(token)
            continue
        if token not in latest:
            # Not listed: ask once, in case the listing lags behind.
            try:
                await source.skill(token)
            except anthropic.NotFoundError:
                not_live[token] = "not found"
                continue
        skill_ids.add(token)
    reasons = await _gather_bounded(
        [lambda token=token: _why_not_live(source, token) for token in others]
    )
    not_live.update(zip(others, reasons, strict=True))
    return SourceInventory(
        agents=agents,
        environments=environments,
        memory_stores=memory_stores,
        skill_ids=sorted(skill_ids),
        not_live=dict(sorted(not_live.items())),
        latest_skill_versions=latest,
    )


async def _why_not_live(source: Workspace, token: str) -> str:
    try:
        if token.startswith("agent_"):
            archived_at = (await source.agent(token)).archived_at
        elif token.startswith("env_"):
            archived_at = (await source.environment(token)).archived_at
        else:
            read = await source.read_memory_store(token)
            if read.state == "absent":
                return "not found"
            if read.state == "unknown":
                raise WorkspaceMoveError("A source memory store could not be read.")
            assert read.store is not None
            archived_at = read.store.get("archived_at")
    except anthropic.NotFoundError:
        return "not found"
    return "archived" if archived_at is not None else "live but not listed"


async def copy_environments(
    source_environments: list[BetaEnvironment],
    target: Workspace,
    *,
    copies: dict[str, WorkspaceMoveMapRow],
    id_map: IdMap,
    record: RecordCopy,
    report: CopyReport,
) -> None:
    for environment in source_environments:
        version = environment.updated_at
        known = copies.get(environment.id)
        payload: dict[str, JsonValue] = {
            "description": environment.description,
            "config": _dump(environment.config),
            "metadata": dict(_rewrite_metadata(environment.metadata, id_map)),
        }
        if known is None:
            created = await target.create_environment(
                {"name": environment.name, "scope": environment.scope, **payload}
            )
            new_id = created.id
            report.count(report.created, "environment")
        elif known.source_version != version:
            await target.update_environment(known.new_id, payload)
            new_id = known.new_id
            report.count(report.updated, "environment")
        else:
            report.count(report.unchanged, "environment")
            continue
        await record(_row("environment", environment.id, new_id, version))


async def copy_skills(
    skill_ids: list[str],
    source: Workspace,
    target: Workspace,
    *,
    copies: dict[str, WorkspaceMoveMapRow],
    version_copies: dict[str, WorkspaceMoveMapRow],
    record: RecordCopy,
    report: CopyReport,
    progress: Progress,
    latest: Mapping[str, str | None] | None = None,
) -> None:
    """Copy each skill with every version, oldest first, so `latest` stays latest.

    `latest` is the source listing's latest version per skill. A skill whose
    recorded copy is already of that version is left alone without reading it
    again, the same decision a read of the skill would give.
    """
    listed = latest or {}
    for index, skill_id in enumerate(skill_ids, start=1):
        known = copies.get(skill_id)
        if (
            known is not None
            and known.source_version is not None
            and listed.get(skill_id) == known.source_version
        ):
            report.count(report.unchanged, "skill")
            continue
        skill = await source.skill(skill_id)
        if known is not None and known.source_version == skill.latest_version:
            report.count(report.unchanged, "skill")
            continue
        versions = sorted(
            await source.skill_versions(skill_id), key=lambda version: version.created_at
        )
        new_skill_id = known.new_id if known is not None else None
        for version in versions:
            if version.version in version_copies:
                continue
            files = await source.skill_version_files(skill_id, version.id)
            if new_skill_id is None:
                created = await target.create_skill(skill.display_title, files)
                new_skill_id = created.id
                await record(_row("skill", skill_id, new_skill_id, None))
                report.count(report.created, "skill")
                first = await target.skill_versions(new_skill_id)
                if len(first) != 1:
                    raise WorkspaceMoveError(f"skill copy {new_skill_id} has {len(first)} versions")
                new_version, new_version_id = first[0].version, first[0].id
            else:
                created_version = await target.create_skill_version(new_skill_id, files)
                new_version, new_version_id = created_version.version, created_version.id
            await record(_row("skill_version_id", version.id, new_version_id, skill_id))
            await record(_row("skill_version", version.version, new_version, skill_id))
            version_copies[version.version] = _row(
                "skill_version", version.version, new_version, skill_id
            )
            report.count(report.created, "skill_version")
        if new_skill_id is None:
            raise RuntimeError(f"skill {skill_id} has no versions to copy")
        await record(_row("skill", skill_id, new_skill_id, skill.latest_version))
        copies[skill_id] = _row("skill", skill_id, new_skill_id, skill.latest_version)
        if known is not None:
            report.count(report.updated, "skill")
        progress(f"skills {index}/{len(skill_ids)}")


def agent_definition(agent: BetaManagedAgentsAgent, id_map: IdMap) -> dict[str, JsonValue]:
    """The fields a copy carries, with every mapped ID and version rewritten.

    `multiagent` is always present, so an update clears a roster the source
    dropped.
    """
    definition = {name: _dump(getattr(agent, name)) for name in AGENT_FIELDS}
    definition["metadata"] = dict(agent.metadata or {})
    definition["multiagent"] = _dump(agent.multiagent)
    return _rewrite_json(definition, id_map)


def _references(agent: BetaManagedAgentsAgent) -> set[str]:
    """Agents this agent's metadata or roster names."""
    named = json.dumps([agent.metadata or {}, _dump(agent.multiagent)])
    return {token for token in id_tokens(named) if token.startswith("agent_")}


def _refuse_coordinators(agents: Iterable[BetaManagedAgentsAgent]) -> None:
    """Coordinator agents are not copied.

    The API returns every roster entry with a version, so a copy cannot tell a
    pinned worker from one that follows the latest, and only the latest
    definition is copied. Daimon itself creates no coordinators.
    """
    coordinators = [f"{agent.name} ({agent.id})" for agent in agents if agent.multiagent]
    if coordinators:
        raise WorkspaceMoveError(
            f"{len(coordinators)} coordinator agents cannot be copied "
            f"(first: {coordinators[0]}); remove their rosters or archive them first"
        )


async def copy_agents(
    source_agents: list[BetaManagedAgentsAgent],
    target: Workspace,
    *,
    copies: dict[str, WorkspaceMoveMapRow],
    id_map: dict[str, str],
    versions: Mapping[str, str],
    record: RecordCopy,
    report: CopyReport,
    progress: Progress,
) -> None:
    """Copy agents in reference order and bring each to its source's version.

    `id_map` gains each new agent as it is created, so an agent whose
    metadata names another (a helper naming its parent) is created with the
    copy's ID.
    """
    _refuse_coordinators(source_agents)
    by_id = {agent.id: agent for agent in source_agents}
    order = agent_creation_order({agent.id: _references(agent) for agent in source_agents})
    for index, agent_id in enumerate(order, start=1):
        agent = by_id[agent_id]
        definition = agent_definition(agent, IdMap(ids=id_map, versions=versions))
        known = copies.get(agent_id)
        if known is None:
            new_id = await _create_agent(target, definition, agent.version)
            # Recorded before its version is brought up, so an interrupted run
            # resumes this copy instead of meeting it as a leftover.
            await record(_row("agent", agent_id, new_id, None))
            version = await _update_agent(target, new_id, definition, agent.version)
            report.count(report.created, "agent")
        elif known.source_version != str(agent.version):
            new_id = known.new_id
            version = await _update_agent(target, new_id, definition, agent.version)
            report.count(report.updated, "agent")
        else:
            report.count(report.unchanged, "agent")
            id_map[agent_id] = known.new_id
            continue
        exact = version == agent.version
        if not exact:
            report.inexact_versions.append(f"{agent.name}: {version} for {agent.version}")
        id_map[agent_id] = new_id
        # An inexact copy stays unsynchronised, so the next run looks at it again.
        await record(_row("agent", agent_id, new_id, str(agent.version) if exact else None))
        progress(f"agents {index}/{len(order)}")


async def _create_agent(
    target: Workspace, definition: dict[str, JsonValue], source_version: int
) -> str:
    payload = dict(definition)
    if first_version_needs_bump_key(source_version):
        payload["metadata"] = {**_metadata(definition), VERSION_BUMP_KEY: "0"}
    created = await target.create_agent(payload)
    return created.id


def _metadata(definition: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    metadata = definition["metadata"]
    if not isinstance(metadata, dict):
        raise TypeError("an agent definition's metadata is an object")
    return dict(metadata)


async def _update_agent(
    target: Workspace, agent_id: str, definition: dict[str, JsonValue], source_version: int
) -> int:
    current = await target.agent(agent_id)
    changed = _current_definition(current) != definition or VERSION_BUMP_KEY in (
        current.metadata or {}
    )
    plan = plan_version(current=current.version, target=source_version, definition_changed=changed)
    version = current.version
    for _ in range(plan.bumps):
        # The value names the version it creates, so it always differs from the
        # stored one: a resumed run never sends a no-op bump that would not count.
        bumped = await target.update_agent(
            agent_id, {"version": version, "metadata": {VERSION_BUMP_KEY: str(version + 1)}}
        )
        version = bumped.version
    if plan.final_update:
        metadata = _metadata(definition)
        stale = set(current.metadata or {}) - set(metadata)
        metadata.update(dict.fromkeys(stale | {VERSION_BUMP_KEY}, None))
        updated = await target.update_agent(
            agent_id, {**definition, "version": version, "metadata": metadata}
        )
        version = updated.version
    return version


def _current_definition(agent: BetaManagedAgentsAgent) -> dict[str, JsonValue]:
    return agent_definition(agent, IdMap())


async def copy_memory_stores(
    source_stores: list[BetaManagedAgentsMemoryStore],
    source: Workspace,
    target: Workspace,
    *,
    copies: dict[str, WorkspaceMoveMapRow],
    id_map: IdMap,
    record: RecordCopy,
    report: CopyReport,
    progress: Progress,
) -> None:
    """Copy each store under its exact name (the name is its mount path) with its memories.

    A store's recorded version is a digest of its attributes and each
    memory's path and content hash, so a re-run tells an unchanged store from
    hashes alone and reads the text only of a store that changed.
    """
    listings = await _gather_bounded(
        [lambda store_id=store.id: source.memory_digests(store_id) for store in source_stores]
    )
    for index, (store, listed) in enumerate(zip(source_stores, listings, strict=True), start=1):
        attributes: dict[str, JsonValue] = {
            "name": store.name,
            "description": store.description,
            "metadata": dict(_rewrite_metadata(store.metadata, id_map)),
        }
        known = copies.get(store.id)
        if known is not None and known.source_version == _store_digest(
            attributes, [(memory.path, memory.content_sha256) for memory in listed]
        ):
            report.count(report.unchanged, "memory_store")
            continue
        memories = {memory.path: memory.content for memory in await source.memories(store.id)}
        # The digest of what is copied now, not of the listing above: a memory
        # changed in between makes the next run look at the store again.
        digest = _store_digest(
            attributes, [(path, _content_sha256(content)) for path, content in memories.items()]
        )
        if known is None:
            created = await target.create_memory_store(
                {key: value for key, value in attributes.items() if value is not None}
            )
            new_id = created.id
            await record(_row("memory_store", store.id, new_id, None))
            report.count(report.created, "memory_store")
        else:
            new_id = known.new_id
            current = await target.memory_store(new_id)
            # Metadata updates are patches: a key the source dropped is sent as null.
            metadata: dict[str, JsonValue] = dict(_rewrite_metadata(store.metadata, id_map))
            metadata.update(dict.fromkeys(set(current.metadata or {}) - set(metadata), None))
            await target.update_memory_store(
                new_id,
                {"name": store.name, "description": store.description, "metadata": metadata},
            )
            report.count(report.updated, "memory_store")
        await _sync_memories(target, new_id, memories)
        await record(_row("memory_store", store.id, new_id, digest))
        progress(f"memory stores {index}/{len(source_stores)}")


def _store_digest(attributes: dict[str, JsonValue], memories: list[tuple[str, str]]) -> str:
    """A store's attributes and its memories' (path, content hash) pairs, hashed."""
    return hashlib.sha256(
        json.dumps([attributes, sorted(memories)]).encode(), usedforsecurity=False
    ).hexdigest()


async def _sync_memories(target: Workspace, store_id: str, wanted: dict[str, str]) -> None:
    existing = {memory.path: memory for memory in await target.memory_digests(store_id)}
    for path, content in wanted.items():
        current = existing.get(path)
        if current is None:
            await target.create_memory(store_id, path, content)
        elif current.content_sha256 != _content_sha256(content):
            await target.update_memory(store_id, current.id, content)
    for path in existing.keys() - wanted.keys():
        await target.delete_memory(store_id, existing[path].id)


def _row(kind: MovedKind, old_id: str, new_id: str, version: str | None) -> WorkspaceMoveMapRow:
    return WorkspaceMoveMapRow(kind=kind, old_id=old_id, new_id=new_id, source_version=version)


_COPIED_KINDS = ("agent", "environment", "memory_store")
_CHECKED_KINDS = (*_COPIED_KINDS, "skill")
_RETIRED = ("archived", "deleted")


async def check_target(
    target: Workspace, *, tenant_ids: set[str], copies: Iterable[WorkspaceMoveMapRow]
) -> None:
    """Refuse a target that does not match the recorded copies.

    Every recorded copy must be in the target (a map made against another
    workspace would otherwise be trusted), and nothing tagged with this
    deployment may be live there that no copy explains (two of each would let
    the deployment's lookups by tag pick the wrong one). Archived leftovers
    are ignored: lookups never adopt an archived resource.
    """
    present: set[str] = set()
    live_tags: dict[str, str | None] = {}
    tagged = [
        *(await target.agents(include_archived=True)),
        *(await target.environments(include_archived=True)),
        *(await target.memory_stores(include_archived=True)),
    ]
    for resource in tagged:
        present.add(resource.id)
        if resource.archived_at is None:
            live_tags[resource.id] = _tenant_of(resource.metadata)
    # Skills carry no tenant tag, so only a missing copy is checked.
    present.update(skill.id for skill in await target.skills())
    recorded = {
        row.new_id
        for row in copies
        if row.kind in _CHECKED_KINDS and row.source_version != "deleted"
    }
    missing = sorted(recorded - present)
    if missing:
        raise WorkspaceMoveError(
            f"{len(missing)} recorded copies are not in the target workspace "
            f"(first: {missing[0]}); the target key belongs to another workspace"
        )
    leftovers = sorted(
        resource
        for resource, tenant in live_tags.items()
        if tenant in tenant_ids and resource not in recorded
    )
    if leftovers:
        raise WorkspaceMoveError(
            f"the target workspace already holds {len(leftovers)} resources of this "
            f"deployment that this move did not copy (first: {leftovers[0]}); "
            "archive them or move into another workspace"
        )


async def _dropped_store_outcome(target: Workspace, store_id: str) -> MemoryStoreDeletion:
    attempt = await target.delete_memory_store(store_id)

    async def fetch() -> bool | None:
        if attempt.retry_after_s and attempt.retry_after_s <= MAX_RETRY_AFTER_S:
            await asyncio.sleep(attempt.retry_after_s)
        return {"found": True, "absent": False, "unknown": None}[
            (await target.read_memory_store(store_id)).state
        ]

    async def listing() -> bool | None:
        stores = await target.list_memory_stores(include_archived=True)
        return None if stores is None else any(store.id == store_id for store in stores)

    return await resolve_memory_store_deletion(attempt, fetch=fetch, listing=listing)


async def _source_store_gone(
    source: Workspace,
    store_id: str,
    listed: list[BetaManagedAgentsMemoryStore] | None,
) -> bool | None:
    """True for archived or absent by both reads. False for live. None for unknown."""
    read = await source.read_memory_store(store_id)
    if read.state == "found":
        if (read.store or {}).get("archived_at") is None:
            return False
        # Archived by the fetch counts only when the listing read the same store archived.
        twin = next((store for store in listed or () if store.id == store_id), None)
        return True if twin is not None and twin.archived_at is not None else None
    if (
        read.state == "absent"
        and listed is not None
        and all(store.id != store_id for store in listed)
    ):
        return True
    return None


async def retire_dropped_copies(
    source: Workspace,
    target: Workspace,
    inventory: SourceInventory,
    *,
    copies: Iterable[WorkspaceMoveMapRow],
    record: RecordCopy,
    report: CopyReport,
) -> None:
    """Retire copies whose source was archived or deleted since they were made.

    A memory store copy is deleted, not archived: its source may have been
    deleted to erase a person's data, and an archived copy would keep it.
    """
    live = (
        {agent.id for agent in inventory.agents}
        | {environment.id for environment in inventory.environments}
        | {store.id for store in inventory.memory_stores}
    )
    listed: list[BetaManagedAgentsMemoryStore] | None = None
    checked_listing = False
    for row in copies:
        if row.kind not in _COPIED_KINDS or row.old_id in live or row.source_version in _RETIRED:
            continue
        if row.kind == "agent":
            await target.archive_agent(row.new_id)
            retired = "archived"
        elif row.kind == "environment":
            await target.archive_environment(row.new_id)
            retired = "archived"
        else:
            if not checked_listing:
                listed = await source.list_memory_stores(include_archived=True)
                checked_listing = True
            gone = await _source_store_gone(source, row.old_id, listed)
            if gone is None:
                raise WorkspaceMoveError(
                    "The source memory store's state could not be proven. "
                    "This copy was not deleted."
                )
            if gone is False:
                continue
            if await _dropped_store_outcome(target, row.new_id) != "deleted":
                raise WorkspaceMoveError(
                    "The provider did not confirm the requested store deletion."
                )
            retired = "deleted"
        await record(row.model_copy(update={"source_version": retired}))
        report.count(report.retired, row.kind)


async def copy_deployment(
    source: Workspace,
    target: Workspace,
    *,
    tenant_ids: set[str],
    referenced_ids: Iterable[str],
    copies: Iterable[WorkspaceMoveMapRow],
    record: RecordCopy,
    progress: Progress,
) -> tuple[SourceInventory, CopyReport]:
    """Copy or bring up to date everything this deployment owns in the source."""
    known = list(copies)
    referenced = set(referenced_ids)
    if referenced & {row.new_id for row in known}:
        raise WorkspaceMoveError(
            "the database already names the copies, so the rewrite has run and this "
            "deployment's key may be the target's; copy only before the rewrite"
        )
    await check_target(target, tenant_ids=tenant_ids, copies=known)
    by_kind: dict[str, dict[str, WorkspaceMoveMapRow]] = {}
    for row in known:
        by_kind.setdefault(row.kind, {})[row.old_id] = row
    inventory = await read_inventory(source, tenant_ids=tenant_ids, referenced_ids=referenced)
    progress(
        f"to copy: {len(inventory.agents)} agents, {len(inventory.environments)} environments, "
        f"{len(inventory.skill_ids)} skills, {len(inventory.memory_stores)} memory stores"
    )
    report = CopyReport()
    ids: dict[str, str] = {}
    versions: dict[str, str] = {}
    tenants = [uuid.UUID(tenant) for tenant in tenant_ids]

    def learn(row: WorkspaceMoveMapRow) -> None:
        if row.kind == "skill_version":
            versions[row.old_id] = row.new_id
        elif row.kind == "skill_version_id":
            ids.update(skill_version_id_forms(row.old_id, row.new_id))
        else:
            ids[row.old_id] = row.new_id
            if row.kind == "agent":
                ids.update(derived_agent_uuids({row.old_id: row.new_id}, tenants))

    for row in known:
        learn(row)

    async def remember(row: WorkspaceMoveMapRow) -> None:
        await record(row)
        learn(row)

    await copy_environments(
        inventory.environments,
        target,
        copies=by_kind.get("environment", {}),
        id_map=IdMap(ids=ids, versions=versions),
        record=remember,
        report=report,
    )
    await copy_skills(
        inventory.skill_ids,
        source,
        target,
        copies=by_kind.setdefault("skill", {}),
        version_copies=by_kind.setdefault("skill_version", {}),
        record=remember,
        report=report,
        progress=progress,
        latest=inventory.latest_skill_versions,
    )
    progress(f"skills checked: {len(inventory.skill_ids)}")
    await copy_agents(
        inventory.agents,
        target,
        copies=by_kind.get("agent", {}),
        id_map=ids,
        versions=versions,
        record=remember,
        report=report,
        progress=progress,
    )
    progress(f"agents checked: {len(inventory.agents)}")
    await copy_memory_stores(
        inventory.memory_stores,
        source,
        target,
        copies=by_kind.get("memory_store", {}),
        id_map=IdMap(ids=ids, versions=versions),
        record=remember,
        report=report,
        progress=progress,
    )
    progress(f"memory stores checked: {len(inventory.memory_stores)}")
    await retire_dropped_copies(
        source, target, inventory, copies=known, record=remember, report=report
    )
    return inventory, report
