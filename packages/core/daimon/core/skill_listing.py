"""The skills a workspace holds: Anthropic's library and the skills Daimon keeps itself.

A self-hosted agent reads every skill from Daimon's catalog, so a listing of the library has
to show those rows too, with or without an Anthropic key. Rows are Anthropic's own row type,
so a caller reads either source the same way. Where one skill id is in both, Anthropic's row
stays: the catalog holds a copy of it for self-hosted agents.
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from datetime import UTC, datetime

from anthropic import AsyncAnthropic
from anthropic.types.beta import SkillListResponse
from daimon.core.anthropic_guard import anthropic_configured, anthropic_disabled
from daimon.core.defaults.ma_index import list_skills_lenient
from daimon.core.ma_resolver import ResolverCache, list_skills_lenient_cached
from daimon.core.skills.selfhosted import is_selfhosted_skill, version_number
from daimon.core.stores.neutral_catalog import TenantSkill, list_tenant_skills
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["catalog_only", "catalog_rows", "find_library_row", "library_rows", "reads_catalog"]


def catalog_only(client: AsyncAnthropic | None) -> bool:
    """Whether Daimon's catalog is the only skill library: no Anthropic key, or none allowed."""
    return anthropic_disabled() or not anthropic_configured(client)


def reads_catalog(client: AsyncAnthropic | None, skill_id: str) -> bool:
    """Whether the skill's bytes and versions are in Daimon's catalog, not at Anthropic."""
    return is_selfhosted_skill(skill_id) or catalog_only(client)


_UNKNOWN = datetime.min.replace(tzinfo=UTC)


def _row(versions: list[TenantSkill]) -> SkillListResponse:
    newest = max(versions, key=lambda v: version_number(v.version))
    # "" when no version recorded its time (stored before 0279).
    times = sorted(v.created_at.isoformat() for v in versions if v.created_at is not None)
    return SkillListResponse.model_validate(
        {
            "id": newest.skill_id,
            "type": "skill",
            "source": "custom",
            "display_title": newest.display_title,
            "latest_version": newest.version,
            "created_at": times[0] if times else "",
            "updated_at": times[-1] if times else "",
        }
    )


async def catalog_rows(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> list[SkillListResponse]:
    """The workspace's skills Daimon keeps: library skills and each agent's own."""
    async with sessions() as session:
        held = await list_tenant_skills(session, tenant_id=tenant_id, provider=LOOP.provider)
    by_skill: dict[str, list[TenantSkill]] = defaultdict(list)
    for version in held:
        by_skill[version.skill_id].append(version)
    return [_row(versions) for versions in by_skill.values()]


async def library_rows(
    client: AsyncAnthropic,
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    cache: ResolverCache | None = None,
) -> tuple[list[SkillListResponse], bool]:
    """(rows, truncated): Anthropic's skills when it is configured, then the catalog's."""
    rows: list[SkillListResponse] = []
    truncated = False
    if not catalog_only(client):
        rows, truncated = await (
            list_skills_lenient(client)
            if cache is None
            else list_skills_lenient_cached(client, cache)
        )
    listed = {row.id for row in rows}
    return [*rows, *(r for r in await catalog_rows(sessions, tenant_id) if r.id not in listed)], (
        truncated
    )


async def find_library_row(
    client: AsyncAnthropic,
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    display_title: str,
) -> SkillListResponse | None:
    """The newest custom skill titled `display_title`, else None."""
    rows, _truncated = await library_rows(client, sessions, tenant_id=tenant_id)
    found = [r for r in rows if r.source == "custom" and r.display_title == display_title]
    return max(
        found,
        key=lambda r: datetime.fromisoformat(r.created_at) if r.created_at else _UNKNOWN,
        default=None,
    )
