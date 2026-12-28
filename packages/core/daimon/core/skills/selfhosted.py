"""Skills of an agent Daimon keeps: held in its own catalog, never uploaded when added.

The catalog holds each version's bundle and the agent's record pins it. The rules of
adding a skill are `neutral_resources.add_catalog_skill`'s, as for OpenAI and Gemini
agents; this host supplies the storage. The size caps are those a turn enforces when it
loads the skills (`mux.drivers.selfhosted.wire`), counted in decoded bytes. A skill of
the Anthropic library is copied into the team's catalog library once, when an agent
first pins that version (`pin_library_skills`).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence

from anthropic import AsyncAnthropic
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.anthropic_guard import require_anthropic_key
from daimon.core.defaults.ma_index import download_skill_version
from daimon.core.defaults.metadata import strip_tenant_prefix
from daimon.core.mux_backend import resource_scope
from daimon.core.neutral_resources import AgentGate, add_catalog_skill
from daimon.core.skills.ingest import (
    SkillBundle,
    SkillIngestError,
    bundle_from_files,
    retained_archive_files,
)
from daimon.core.skills.service import AddedSkill, UploadedSkill
from daimon.core.stores.neutral_catalog import (
    LIBRARY_AGENT_NAME,
    AgentRevision,
    CatalogConflict,
    PostgresNeutralCatalog,
    SkillVersion,
    list_tenant_skills,
)
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from mux.contracts.ids import PageRequest, Revision, Scope, SkillRef
from mux.contracts.resources import Agent, AgentFilter, AgentPatch, AgentSpec
from mux.drivers.selfhosted.wire import SKILL_MAX_BYTES, TURN_SKILLS_MAX_BYTES
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from ulid import ULID

SKILL_ID_PREFIX = "sh_skill_"
AGENT_ID_PREFIX = "sh_agent_"
_MIB = 1024 * 1024


def is_selfhosted_agent(agent_id: str) -> bool:
    """Whether the agent is a Daimon record served by a self-hosted harness."""
    return agent_id.startswith(AGENT_ID_PREFIX)


def is_record_agent(agent_id: str) -> bool:
    """Whether Daimon keeps the agent's record (self-hosted, OpenAI or Gemini) and skills."""
    return agent_id.startswith(DAIMON_ID_PREFIXES)


def is_selfhosted_skill(skill_id: str) -> bool:
    return skill_id.startswith(SKILL_ID_PREFIX)


def refuse_oversize(sizes: Iterable[int]) -> None:
    """Refuse what a reply would leave out: a skill over the per-skill cap, or all over the total.

    `sizes` are decoded bytes (`SkillPreview.total_bytes`), of every skill the reply would load.
    """
    held = list(sizes)
    if any(size > SKILL_MAX_BYTES for size in held) or sum(held) > TURN_SKILLS_MAX_BYTES:
        raise SkillIngestError(
            f"A skill may hold at most {SKILL_MAX_BYTES // _MIB} MiB decoded, and the skills "
            f"of one reply together {TURN_SKILLS_MAX_BYTES // _MIB} MiB."
        )


def catalog_of(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID | str
) -> PostgresNeutralCatalog:
    """The team's self-hosted catalog."""
    return PostgresNeutralCatalog(sessions, provider=LOOP.provider, account_scope_id=str(tenant_id))


def _is_person(scope: Scope) -> bool:
    try:
        uuid.UUID(scope.account_id)
    except ValueError:
        return False
    return True


async def stored_versions(
    catalog: PostgresNeutralCatalog, scope: Scope, skill_id: str
) -> tuple[SkillVersion, ...]:
    """Every version of a catalog skill the caller can see, oldest first.

    The team library's, and the caller's own when the scope is a person's (a service has none).
    """
    held = list(await catalog.library_versions(scope, skill_id))
    if _is_person(scope):
        held += [row for row in await catalog.list_skills(scope) if row.skill_id == skill_id]
    return tuple(sorted(held, key=lambda row: version_number(row.version)))


async def stored_version(
    catalog: PostgresNeutralCatalog, scope: Scope, skill_id: str, version: str
) -> SkillVersion | None:
    """One version of a catalog skill: the caller's own, else the team library's."""
    return await catalog.get_skill(scope, skill_id, version) or await catalog.get_library_skill(
        scope, skill_id, version
    )


def version_number(version: str) -> int:
    """A stored version as its number; anything else sorts first."""
    return int(version) if version.isdigit() else 0


class SelfHostedSkillHost:
    """The catalog and record store of one tenant, as `add_catalog_skill` reads a host."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        scope: Scope,
        operation_key: str,
    ) -> None:
        self.scope = scope
        self.operation_key = operation_key
        self.records = SelfHostedAgents(sessions)
        self.catalog = PostgresNeutralCatalog(
            sessions, provider=LOOP.provider, account_scope_id=scope.tenant_id
        )

    @property
    def digest_pins(self) -> bool:
        return False

    async def read(self, catalog_id: str) -> AgentRevision:
        agent = await self.records.retrieve(
            self.scope, self.records.record_ref(self.scope, catalog_id)
        )
        return self._revision(agent)

    def _revision(self, agent: Agent) -> AgentRevision:
        return AgentRevision(
            catalog_id=agent.ref.id,
            local_revision=agent.revision.local,
            agent=agent,
            principal_id=self.scope.principal_id,
        )

    async def agents(self) -> tuple[AgentRevision, ...]:
        found: list[AgentRevision] = []
        cursor: str | None = None
        while True:
            page = await self.records.list(
                self.scope, filters=AgentFilter(), page=PageRequest(cursor=cursor, limit=1000)
            )
            found.extend(self._revision(agent) for agent in page.data)
            if page.next_cursor is None:
                return tuple(found)
            cursor = page.next_cursor

    async def publish(
        self, catalog_id: str, spec: AgentSpec, *, expected_revision: int, key: str
    ) -> AgentRevision:
        """Pin `spec.skills`, after the turn's size cap is checked on what the agent would hold."""
        ref = self.records.record_ref(self.scope, catalog_id)
        current = await self.records.retrieve(self.scope, ref)
        sizes: list[int] = []
        for pin in spec.skills or ():
            stored = await self._stored(current, pin)
            if stored is not None:
                sizes.append(stored.bundle.preview.total_bytes)
        refuse_oversize(sizes)
        updated = await self.records.update(
            self.scope,
            ref,
            AgentPatch(skills=spec.skills),
            expected=Revision(local=expected_revision),
            key=key,
        )
        return self._revision(updated)

    async def _stored(self, agent: Agent, pin: SkillRef) -> SkillVersion | None:
        if pin.version is None:
            return None
        return await stored_version(
            self.catalog, self.scope, pin.id, pin.version
        ) or await self.catalog.get_agent_skill(self.scope, agent, pin)

    async def mount_names(self, agent: Agent, pin: SkillRef) -> set[str]:
        """The name a pinned skill mounts under: a seeded skill's id, else its bundle's name."""
        if pin.version is None:
            return {pin.id}
        stored = await self._stored(agent, pin)
        return set() if stored is None else {stored.bundle.preview.name}

    async def _versions(self, skill_id: str) -> list[int]:
        return [
            version_number(row.version)
            for row in await stored_versions(self.catalog, self.scope, skill_id)
        ]

    async def latest_version(self, skill_id: str) -> str:
        versions = await self._versions(skill_id)
        if not versions:
            raise CatalogConflict("skill has no retained version")
        return str(max(versions))

    async def create_skill(self, bundle: SkillBundle) -> UploadedSkill:
        refuse_oversize([bundle.preview.total_bytes])
        return UploadedSkill(f"{SKILL_ID_PREFIX}{ULID()}", "1")

    async def publish_skill(self, skill_id: str, bundle: SkillBundle) -> UploadedSkill:
        refuse_oversize([bundle.preview.total_bytes])
        return UploadedSkill(skill_id, str(max(await self._versions(skill_id), default=0) + 1))

    async def add(
        self,
        catalog_id: str,
        bundle: SkillBundle,
        *,
        recheck: AgentGate,
        attach: bool = True,
        dry: bool = False,
    ) -> AddedSkill:
        return await add_catalog_skill(
            self, catalog_id, bundle, recheck=recheck, attach=attach, dry=dry
        )


async def add_selfhosted_skill(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    account_id: uuid.UUID | None,
    bundle: SkillBundle,
    recheck: AgentGate,
    attach: bool = True,
    dry: bool = False,
) -> AddedSkill:
    """Add `bundle` to an agent Daimon keeps as `account_id`'s upload."""
    if account_id is None:
        raise SkillIngestError("A skill is added to this agent under a person's account.")
    host = SelfHostedSkillHost(
        sessions,
        scope=resource_scope(tenant_id=str(tenant_id), account_id=str(account_id)),
        operation_key=f"skill-add:{uuid.uuid4()}",
    )
    return await host.add(agent_id, bundle, recheck=recheck, attach=attach, dry=dry)


async def resolve_version(
    anthropic: AsyncAnthropic, *, tenant_id: str, skill_id: str, version: str | None
) -> str:
    """`version`, or for `latest` the Anthropic library version a Claude agent gets now."""
    if version not in (None, "", "latest"):
        return version
    from daimon.core.turn.session_skills import latest_version

    require_anthropic_key(anthropic)
    service = resource_scope(tenant_id=tenant_id)
    return await latest_version(anthropic, service, SkillRef(id=skill_id, source="custom"))


async def download_version(
    anthropic: AsyncAnthropic, *, tenant_id: str, skill_id: str, version: str | None
) -> tuple[str, SkillBundle]:
    """An Anthropic library skill version (`resolve_version`) as a checked bundle."""
    version = await resolve_version(
        anthropic, tenant_id=tenant_id, skill_id=skill_id, version=version
    )
    require_anthropic_key(anthropic)
    service = resource_scope(tenant_id=tenant_id)
    data = await download_skill_version(
        anthropic, skill_id=skill_id, version=version, scope=service
    )
    return version, bundle_from_files(retained_archive_files(data), stored=True)


async def copy_library_version(
    anthropic: AsyncAnthropic,
    catalog: PostgresNeutralCatalog,
    scope: Scope,
    *,
    skill_id: str,
    version: str | None,
) -> SkillVersion:
    """The catalog library's copy of an Anthropic library skill version, made on first use."""
    version = await resolve_version(
        anthropic, tenant_id=scope.tenant_id, skill_id=skill_id, version=version
    )
    held = await catalog.get_library_skill(scope, skill_id, version)
    if held is not None:
        return held
    _, bundle = await download_version(
        anthropic, tenant_id=scope.tenant_id, skill_id=skill_id, version=version
    )
    return await catalog.put_library_skill(scope, skill_id=skill_id, bundle=bundle, version=version)


async def add_library_skill(
    sessions: async_sessionmaker[AsyncSession], scope: Scope, bundle: SkillBundle
) -> UploadedSkill:
    """A new skill in the team's catalog library, for an install with no Anthropic key."""
    refuse_oversize([bundle.preview.total_bytes])
    catalog = catalog_of(sessions, scope.tenant_id)
    skill_id = f"{SKILL_ID_PREFIX}{ULID()}"
    stored = await catalog.put_library_skill(scope, skill_id=skill_id, bundle=bundle, version="1")
    return UploadedSkill(skill_id, stored.version)


async def add_library_version(
    sessions: async_sessionmaker[AsyncSession], scope: Scope, skill_id: str, bundle: SkillBundle
) -> UploadedSkill:
    """`bundle` as the next version of a skill of the team's catalog library."""
    refuse_oversize([bundle.preview.total_bytes])
    stored = await catalog_of(sessions, scope.tenant_id).put_library_skill(
        scope, skill_id=skill_id, bundle=bundle
    )
    return UploadedSkill(skill_id, stored.version)


async def library_skill_names(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> frozenset[str]:
    """The names the team's catalog library skills hold."""
    async with sessions() as session:
        rows = await list_tenant_skills(session, tenant_id=tenant_id, provider=LOOP.provider)
    names = (
        strip_tenant_prefix(tenant_id=tenant_id, display_title=row.display_title)
        for row in rows
        if row.agent_name == LIBRARY_AGENT_NAME
    )
    return frozenset(name for name in names if name is not None)


async def catalog_skill_titles(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, skill_ids: Iterable[str]
) -> dict[str, str]:
    """Skill id -> display name for catalog skills, named as a Claude agent's skills are."""
    wanted = set(skill_ids)
    async with sessions() as session:
        rows = await list_tenant_skills(session, tenant_id=tenant_id, provider=LOOP.provider)
    titles: dict[str, str] = {}
    for row in rows:
        body = strip_tenant_prefix(tenant_id=tenant_id, display_title=row.display_title)
        if row.skill_id in wanted and body is not None:
            titles[row.skill_id] = body
    return titles


async def pin_library_skills(
    anthropic: AsyncAnthropic,
    sessions: async_sessionmaker[AsyncSession],
    scope: Scope,
    skills: Sequence[SkillRef],
    *,
    held: Sequence[SkillRef] = (),
    copy: bool = True,
) -> tuple[SkillRef, ...]:
    """`skills` with each newly pinned one at a concrete version its turns can load.

    A self-hosted agent reads every skill from Daimon's catalog, so an Anthropic library
    skill is copied there at the version a Claude agent would get, unless `copy` is off (an
    OpenAI or Gemini agent reads it from Anthropic). Daimon's own skill (`sh_skill_`) named
    without a version gets its newest. Pins in `held` and built-in skills stay as they are.
    """
    catalog = PostgresNeutralCatalog(
        sessions, provider=LOOP.provider, account_scope_id=scope.tenant_id
    )
    pinned: list[SkillRef] = []
    for ref in skills:
        own = is_selfhosted_skill(ref.id)
        if ref in held or ref.source != "custom" or not (own or copy):
            pinned.append(ref)
            continue
        if own:
            if ref.version in (None, "", "latest"):
                versions = await stored_versions(catalog, scope, ref.id)
                ref = ref.model_copy(update={"version": versions[-1].version if versions else None})
            pinned.append(ref)
            continue
        stored = await copy_library_version(
            anthropic, catalog, scope, skill_id=ref.id, version=ref.version
        )
        pinned.append(ref.model_copy(update={"version": stored.version}))
    return tuple(pinned)
