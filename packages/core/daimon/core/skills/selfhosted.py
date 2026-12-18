"""Skills of a self-hosted agent: kept in Daimon's own catalog, never uploaded to a provider.

The catalog holds each version's bundle and the agent's record pins it. The rules of
adding a skill are `neutral_resources.add_catalog_skill`'s, as for OpenAI and Gemini
agents; this host supplies the storage. The size caps are those a turn enforces when it
loads the skills (`mux.drivers.selfhosted.wire`), counted in decoded bytes.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable

from daimon.core.mux_backend import resource_scope
from daimon.core.neutral_resources import AgentGate, add_catalog_skill
from daimon.core.skills.ingest import SkillBundle, SkillIngestError
from daimon.core.skills.service import AddedSkill, UploadedSkill
from daimon.core.stores.neutral_catalog import (
    AgentRevision,
    CatalogConflict,
    PostgresNeutralCatalog,
    SkillVersion,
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


def _version_number(version: str) -> int:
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
        return await self.catalog.get_skill(
            self.scope, pin.id, pin.version
        ) or await self.catalog.get_agent_skill(self.scope, agent, pin)

    async def mount_names(self, agent: Agent, pin: SkillRef) -> set[str]:
        """The name a pinned skill mounts under: a seeded skill's id, else its bundle's name."""
        if pin.version is None:
            return {pin.id}
        stored = await self._stored(agent, pin)
        return set() if stored is None else {stored.bundle.preview.name}

    async def _versions(self, skill_id: str) -> list[int]:
        return [
            _version_number(row.version)
            for row in await self.catalog.list_skills(self.scope)
            if row.skill_id == skill_id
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
        self, catalog_id: str, bundle: SkillBundle, *, recheck: AgentGate, attach: bool = True
    ) -> AddedSkill:
        return await add_catalog_skill(self, catalog_id, bundle, recheck=recheck, attach=attach)


async def add_selfhosted_skill(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    account_id: uuid.UUID | None,
    bundle: SkillBundle,
    recheck: AgentGate,
    attach: bool = True,
) -> AddedSkill:
    """Add `bundle` to a self-hosted agent as `account_id`'s upload."""
    if account_id is None:
        raise SkillIngestError("A skill is added to this agent under a person's account.")
    host = SelfHostedSkillHost(
        sessions,
        scope=resource_scope(tenant_id=str(tenant_id), account_id=str(account_id)),
        operation_key=f"skill-add:{uuid.uuid4()}",
    )
    return await host.add(agent_id, bundle, recheck=recheck, attach=attach)
