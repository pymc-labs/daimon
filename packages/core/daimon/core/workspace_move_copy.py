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
"""

from __future__ import annotations

import hashlib
import io
import json
import uuid
import zipfile
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, cast

import anthropic
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaEnvironment,
    BetaManagedAgentsAgent,
    BetaManagedAgentsMemoryStore,
)
from daimon.core.defaults.ma_index import list_skills_strict
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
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
from pydantic import BaseModel, JsonValue

#: Agent fields a copy carries. Everything else is set by the API.
AGENT_FIELDS = ("name", "description", "model", "system", "tools", "mcp_servers", "skills")

RecordCopy = Callable[[WorkspaceMoveMapRow], Awaitable[None]]
Progress = Callable[[str], None]


@dataclass(frozen=True)
class SourceInventory:
    """The live resources to copy, read from the source workspace."""

    agents: list[BetaManagedAgentsAgent]
    environments: list[BetaEnvironment]
    memory_stores: list[BetaManagedAgentsMemoryStore]
    skill_ids: list[str]
    #: IDs the database names that are not live in the source (archived or gone).
    not_live: dict[str, str]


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


async def read_inventory(
    source: AsyncAnthropic,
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
        async for agent in source.beta.agents.list(limit=100)
        if agent.archived_at is None
        and (_tenant_of(agent.metadata) in tenant_ids or agent.id in referenced)
    ]
    environments = [
        environment
        async for environment in source.beta.environments.list(limit=100)
        if environment.archived_at is None
        and (_tenant_of(environment.metadata) in tenant_ids or environment.id in referenced)
    ]
    memory_stores = [
        store
        async for store in source.beta.memory_stores.list(limit=100)
        if store.archived_at is None
        and (_tenant_of(store.metadata) in tenant_ids or store.id in referenced)
    ]
    skill_ids = {
        skill.skill_id for agent in agents for skill in agent.skills if skill.type == "custom"
    }
    live = (
        {agent.id for agent in agents}
        | {environment.id for environment in environments}
        | {store.id for store in memory_stores}
    )
    not_live: dict[str, str] = {}
    for token in sorted(referenced - live):
        if token.startswith("skill_"):
            try:
                await source.beta.skills.retrieve(token)
            except anthropic.NotFoundError:
                not_live[token] = "not found"
                continue
            skill_ids.add(token)
            continue
        not_live[token] = await _why_not_live(source, token)
    return SourceInventory(
        agents=agents,
        environments=environments,
        memory_stores=memory_stores,
        skill_ids=sorted(skill_ids),
        not_live=not_live,
    )


async def _why_not_live(source: AsyncAnthropic, token: str) -> str:
    try:
        if token.startswith("agent_"):
            resource: Any = await source.beta.agents.retrieve(token)
        elif token.startswith("env_"):
            resource = await source.beta.environments.retrieve(token)
        else:
            resource = await source.beta.memory_stores.retrieve(token)
    except anthropic.NotFoundError:
        return "not found"
    return "archived" if resource.archived_at is not None else "live but not listed"


async def copy_environments(
    source_environments: list[BetaEnvironment],
    target: AsyncAnthropic,
    *,
    copies: dict[str, WorkspaceMoveMapRow],
    id_map: IdMap,
    record: RecordCopy,
    report: CopyReport,
) -> None:
    for environment in source_environments:
        version = environment.updated_at
        known = copies.get(environment.id)
        payload: dict[str, Any] = {
            "description": environment.description,
            "config": _dump(environment.config),
            "metadata": _rewrite_metadata(environment.metadata, id_map),
        }
        if known is None:
            created = await target.beta.environments.create(
                name=environment.name, scope=environment.scope, **payload
            )
            new_id = created.id
            report.count(report.created, "environment")
        elif known.source_version != version:
            await target.beta.environments.update(known.new_id, **payload)
            new_id = known.new_id
            report.count(report.updated, "environment")
        else:
            report.count(report.unchanged, "environment")
            continue
        await record(_row("environment", environment.id, new_id, version))


async def copy_skills(
    skill_ids: list[str],
    source: AsyncAnthropic,
    target: AsyncAnthropic,
    *,
    copies: dict[str, WorkspaceMoveMapRow],
    version_copies: dict[str, WorkspaceMoveMapRow],
    record: RecordCopy,
    report: CopyReport,
    progress: Progress,
) -> None:
    """Copy each skill with every version, oldest first, so `latest` stays latest."""
    for index, skill_id in enumerate(skill_ids, start=1):
        skill = await source.beta.skills.retrieve(skill_id)
        known = copies.get(skill_id)
        if known is not None and known.source_version == skill.latest_version:
            report.count(report.unchanged, "skill")
            continue
        versions = sorted(
            [version async for version in source.beta.skills.versions.list(skill_id)],
            key=lambda version: version.created_at,
        )
        new_skill_id = known.new_id if known is not None else None
        for version in versions:
            if version.version in version_copies:
                continue
            files = await _download_skill_version(source, skill_id, version.id)
            if new_skill_id is None:
                created = await target.beta.skills.create(
                    display_title=skill.display_title, files=files
                )
                new_skill_id = created.id
                await record(_row("skill", skill_id, new_skill_id, None))
                report.count(report.created, "skill")
                first = [v async for v in target.beta.skills.versions.list(new_skill_id)]
                if len(first) != 1:
                    raise WorkspaceMoveError(f"skill copy {new_skill_id} has {len(first)} versions")
                new_version, new_version_id = first[0].version, first[0].id
            else:
                created_version = await target.beta.skills.versions.create(
                    new_skill_id, files=files
                )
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


async def _download_skill_version(
    source: AsyncAnthropic, skill_id: str, version_id: str
) -> list[tuple[str, bytes, None]]:
    response = await source.beta.skills.versions.download(
        version_id,
        skill_id=skill_id,
        # The download endpoint rejects the beta header the client adds.
        extra_headers={"anthropic-beta": anthropic.omit},
    )
    content = await response.read()
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        return [
            (name, archive.read(name), None)
            for name in archive.namelist()
            if not name.endswith("/")
        ]


def agent_definition(agent: BetaManagedAgentsAgent, id_map: IdMap) -> dict[str, Any]:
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
    target: AsyncAnthropic,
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
    target: AsyncAnthropic, definition: dict[str, Any], source_version: int
) -> str:
    payload = dict(definition)
    if first_version_needs_bump_key(source_version):
        payload["metadata"] = {**definition["metadata"], VERSION_BUMP_KEY: "0"}
    created = await target.beta.agents.create(**payload)
    return created.id


async def _update_agent(
    target: AsyncAnthropic, agent_id: str, definition: dict[str, Any], source_version: int
) -> int:
    current = await target.beta.agents.retrieve(agent_id)
    changed = _current_definition(current) != definition or VERSION_BUMP_KEY in (
        current.metadata or {}
    )
    plan = plan_version(current=current.version, target=source_version, definition_changed=changed)
    version = current.version
    for _ in range(plan.bumps):
        # The value names the version it creates, so it always differs from the
        # stored one: a resumed run never sends a no-op bump that would not count.
        bumped = await target.beta.agents.update(
            agent_id, version=version, metadata={VERSION_BUMP_KEY: str(version + 1)}
        )
        version = bumped.version
    if plan.final_update:
        metadata: dict[str, str | None] = dict(definition["metadata"])
        stale = set(current.metadata or {}) - set(metadata)
        metadata.update(dict.fromkeys(stale | {VERSION_BUMP_KEY}, None))
        fields = {name: value for name, value in definition.items() if name != "metadata"}
        updated = await target.beta.agents.update(
            agent_id, version=version, metadata=metadata, **fields
        )
        version = updated.version
    return version


def _current_definition(agent: BetaManagedAgentsAgent) -> dict[str, Any]:
    return agent_definition(agent, IdMap())


async def copy_memory_stores(
    source_stores: list[BetaManagedAgentsMemoryStore],
    source: AsyncAnthropic,
    target: AsyncAnthropic,
    *,
    copies: dict[str, WorkspaceMoveMapRow],
    id_map: IdMap,
    record: RecordCopy,
    report: CopyReport,
    progress: Progress,
) -> None:
    """Copy each store under its exact name (the name is its mount path) with its memories."""
    for index, store in enumerate(source_stores, start=1):
        memories = await _memories(source, store.id)
        attributes: dict[str, Any] = {
            "name": store.name,
            "description": store.description,
            "metadata": _rewrite_metadata(store.metadata, id_map),
        }
        digest = hashlib.sha256(
            json.dumps([attributes, sorted(memories.items())]).encode(), usedforsecurity=False
        ).hexdigest()
        known = copies.get(store.id)
        if known is not None and known.source_version == digest:
            report.count(report.unchanged, "memory_store")
            continue
        if known is None:
            created = await target.beta.memory_stores.create(
                **{key: value for key, value in attributes.items() if value is not None}
            )
            new_id = created.id
            await record(_row("memory_store", store.id, new_id, None))
            report.count(report.created, "memory_store")
        else:
            new_id = known.new_id
            current = await target.beta.memory_stores.retrieve(new_id)
            # Metadata updates are patches: a key the source dropped is sent as null.
            metadata: dict[str, str | None] = dict(attributes["metadata"] or {})
            metadata.update(dict.fromkeys(set(current.metadata or {}) - set(metadata), None))
            await target.beta.memory_stores.update(
                new_id, name=store.name, description=store.description, metadata=metadata
            )
            report.count(report.updated, "memory_store")
        await _sync_memories(target, new_id, memories)
        await record(_row("memory_store", store.id, new_id, digest))
        progress(f"memory stores {index}/{len(source_stores)}")


async def _memories(client: AsyncAnthropic, store_id: str) -> dict[str, str]:
    """Path to content for every memory in a store."""
    return {
        memory.path: memory.content or ""
        async for memory in client.beta.memory_stores.memories.list(store_id, view="full", limit=20)
        if memory.type == "memory"
    }


async def _sync_memories(target: AsyncAnthropic, store_id: str, wanted: dict[str, str]) -> None:
    existing = {
        memory.path: memory
        async for memory in target.beta.memory_stores.memories.list(store_id, view="full", limit=20)
        if memory.type == "memory"
    }
    for path, content in wanted.items():
        current = existing.get(path)
        if current is None:
            await target.beta.memory_stores.memories.create(store_id, path=path, content=content)
        elif (current.content or "") != content:
            await target.beta.memory_stores.memories.update(
                current.id, memory_store_id=store_id, content=content
            )
    for path in existing.keys() - wanted.keys():
        await target.beta.memory_stores.memories.delete(existing[path].id, memory_store_id=store_id)


def _row(kind: MovedKind, old_id: str, new_id: str, version: str | None) -> WorkspaceMoveMapRow:
    return WorkspaceMoveMapRow(kind=kind, old_id=old_id, new_id=new_id, source_version=version)


_COPIED_KINDS = ("agent", "environment", "memory_store")
_CHECKED_KINDS = (*_COPIED_KINDS, "skill")
_RETIRED = ("archived", "deleted")


async def check_target(
    target: AsyncAnthropic, *, tenant_ids: set[str], copies: Iterable[WorkspaceMoveMapRow]
) -> None:
    """Refuse a target that does not match the recorded copies.

    Every recorded copy must be in the target (a map made against another
    workspace would otherwise be trusted), and nothing tagged with this
    deployment may be there that no copy explains (two of each would let the
    deployment's lookups by tag pick the wrong one).
    """
    present: dict[str, str | None] = {}
    async for agent in target.beta.agents.list(limit=100, include_archived=True):
        present[agent.id] = _tenant_of(agent.metadata)
    async for environment in target.beta.environments.list(limit=100, include_archived=True):
        present[environment.id] = _tenant_of(environment.metadata)
    async for store in target.beta.memory_stores.list(limit=100, include_archived=True):
        present[store.id] = _tenant_of(store.metadata)
    for skill in await list_skills_strict(target):
        # Skills carry no tenant tag, so only a missing copy is checked.
        present.setdefault(skill.id, None)
    recorded = {
        row.new_id
        for row in copies
        if row.kind in _CHECKED_KINDS and row.source_version != "deleted"
    }
    missing = sorted(recorded - present.keys())
    if missing:
        raise WorkspaceMoveError(
            f"{len(missing)} recorded copies are not in the target workspace "
            f"(first: {missing[0]}); the target key belongs to another workspace"
        )
    leftovers = sorted(
        resource
        for resource, tenant in present.items()
        if tenant in tenant_ids and resource not in recorded
    )
    if leftovers:
        raise WorkspaceMoveError(
            f"the target workspace already holds {len(leftovers)} resources of this "
            f"deployment that this move did not copy (first: {leftovers[0]}); "
            "archive them or move into another workspace"
        )


async def retire_dropped_copies(
    target: AsyncAnthropic,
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
    for row in copies:
        if row.kind not in _COPIED_KINDS or row.old_id in live or row.source_version in _RETIRED:
            continue
        if row.kind == "agent":
            await target.beta.agents.archive(row.new_id)
            retired = "archived"
        elif row.kind == "environment":
            await target.beta.environments.archive(row.new_id)
            retired = "archived"
        else:
            await target.beta.memory_stores.delete(row.new_id)
            retired = "deleted"
        await record(row.model_copy(update={"source_version": retired}))
        report.count(report.retired, row.kind)


async def copy_deployment(
    source: AsyncAnthropic,
    target: AsyncAnthropic,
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
    )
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
    await retire_dropped_copies(target, inventory, copies=known, record=remember, report=report)
    return inventory, report
