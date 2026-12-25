"""The self-hosted target: the team's skill library in Daimon's catalog, pinned by agent records.

A self-hosted agent reads every skill byte from the catalog, so a server skill is stored
there at the version a Claude agent gets, or at the next number where no Anthropic key
exists. The records that pin it are repinned like Managed Agents ones.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Final

import structlog
from anthropic import AsyncAnthropic
from daimon.core.agent_editing import system_agent_rejection
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.mux_backend import resource_scope
from daimon.core.server_skills.anthropic import FAILURES, PROVIDER, pin_skill
from daimon.core.server_skills.gate import AttachedAgent
from daimon.core.server_skills.sync import TargetError
from daimon.core.skills.ingest import SkillBundle
from daimon.core.skills.selfhosted import is_selfhosted_skill, refuse_oversize
from daimon.core.stores import server_skills as store
from daimon.core.stores.domain import ServerSkillRow
from daimon.core.stores.neutral_catalog import CatalogConflict, PostgresNeutralCatalog
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["SELFHOSTED", "SelfHostedTarget"]

log = structlog.get_logger(__name__)

SELFHOSTED: Final = LOOP.provider


async def _store_version(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    skill_id: str,
    bundle: SkillBundle,
    version: str | None,
) -> str:
    """The library version holding `bundle`: `version`, or the next number.

    Without a given version, the newest one already holding the bytes is reused, so a
    publish whose record a crash lost is not repeated.
    """
    scope = resource_scope(tenant_id=str(tenant_id))
    catalog = PostgresNeutralCatalog(sessions, provider=SELFHOSTED, account_scope_id=str(tenant_id))
    if version is None:
        held = await catalog.library_versions(scope, skill_id)
        if held and held[-1].bundle.zip_bytes == bundle.zip_bytes:
            return held[-1].version
    elif await catalog.get_library_skill(scope, skill_id, version) is not None:
        return version  # a version never changes: whoever stored it stored these files
    try:
        stored = await catalog.put_library_skill(
            scope, skill_id=skill_id, bundle=bundle, version=version
        )
    except CatalogConflict as err:
        raise TargetError("another publish took the version") from err
    return stored.version


@dataclass(frozen=True)
class SelfHostedTarget:
    sessions: async_sessionmaker[AsyncSession]
    client: AsyncAnthropic

    @property
    def provider(self) -> str:
        return SELFHOSTED

    def serves(self, mirror: ServerSkillRow) -> bool:
        return True

    async def _claude_version(self, mirror: ServerSkillRow) -> str | None:
        """The version Claude agents get, which the library copy shares; None when no key."""
        if is_selfhosted_skill(mirror.skill_id) or not anthropic_configured(self.client):
            return None
        async with self.sessions() as session:
            deployed = (await store.list_deployments(session, mirror.id)).get(PROVIDER)
        if deployed is None or deployed.digest != mirror.digest:
            raise TargetError("its Claude version isn't published yet")
        return deployed.version

    async def publish(self, mirror: ServerSkillRow, bundle: SkillBundle) -> str:
        version = await self._claude_version(mirror)
        refuse_oversize([bundle.preview.total_bytes])
        return await _store_version(
            self.sessions, mirror.tenant_id, mirror.skill_id, bundle, version
        )

    async def attached(self, mirror: ServerSkillRow) -> list[AttachedAgent]:
        try:
            # No client: only Daimon-owned records are listed, never Managed Agents.
            agents = await list_agents_by_tenant(
                None, tenant_id=mirror.tenant_id, records=self.sessions
            )
        except FAILURES as err:
            raise TargetError(f"agents unreadable ({type(err).__name__})") from err
        return [
            AttachedAgent(agent.id, skill.version)
            for agent in agents
            if system_agent_rejection(agent) is None
            for skill in agent.skills
            if skill.type == "custom" and skill.skill_id == mirror.skill_id
        ]

    async def repin(self, mirror: ServerSkillRow, agent_id: str, version: str) -> None:
        try:
            await pin_skill(self.client, mirror, agent_id, version, records=self.sessions)
        except FAILURES as err:
            raise TargetError(f"repin refused ({type(err).__name__})") from err
