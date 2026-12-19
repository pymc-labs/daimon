"""Skill SkillRef -> SDK skill-param resolution.

THIS MODULE IS THE CENTRAL CHOKEPOINT. It is the ONLY place where bare authoring
names (``SkillRef.skill_id``, chat skill strings) become canonical
tenant-scoped display_titles. Callers MUST pass bare authoring names; they
MUST NOT pre-prefix. One rule: every custom-skill lookup goes through here.

Called by ``reconcile_agents.py`` (seed path), ``agent_setup/write.py``
(Discord panel), ``commands/agents.py`` (CLI admin), and ``tools/agents.py``
(MCP chat). All four callers pass ``tenant_id``; the prefix logic lives here
and nowhere else.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Sequence
from typing import Any

from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsSkillParams,
    SkillListResponse,
)
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.defaults.ma_index import (
    find_skill_by_display_title,
    list_skills_lenient,
    match_skills_by_display_title,
)
from daimon.core.defaults.metadata import strip_tenant_prefix, tenant_scoped_display_title
from daimon.core.errors import DefaultsError
from daimon.core.specs import SkillRef
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_TENANT_PREFIX = re.compile(r"[0-9a-f]{8}-")


async def resolve_refs(
    client: AsyncAnthropic,
    *,
    refs: list[SkillRef],
    tenant_id: uuid.UUID,
    skills_view: Sequence[SkillListResponse] | None = None,
) -> list[BetaManagedAgentsSkillParams]:
    """Resolve authoring-time SkillRef list to MA skill parameters.

    Anthropic built-in skills (``ref.type == "anthropic"``) are passed through
    as-is -- built-ins never carry tenant prefixes.

    Custom skills are resolved via MA lookup using the canonical
    tenant-scoped display_title (built here from the bare ``ref.skill_id``
    authoring name). No bare-title fallback exists -- strict
    prefixed-only lookup from day one.

    A platform-limited ref is refused: it never goes on the agent, and only
    the defaults pipeline knows to leave it out and add it per session.
    """
    resolved: list[BetaManagedAgentsSkillParams] = []
    for ref in refs:
        if ref.platforms is not None:
            raise DefaultsError(
                f"skill {ref.skill_id!r} is limited to platforms; only defaults/ agents may do that"
            )
        if ref.type == "anthropic":
            resolved.append({"type": "anthropic", "skill_id": ref.skill_id})
        else:
            canonical = tenant_scoped_display_title(tenant_id=tenant_id, name=ref.skill_id)
            if skills_view is None:
                sk = await find_skill_by_display_title(client, canonical, on_truncation="degrade")
            else:
                matches = match_skills_by_display_title(list(skills_view), canonical)
                sk = matches[0] if matches else None
            if sk is None:
                raise DefaultsError(
                    f"custom skill {ref.skill_id!r} not found "
                    "in this tenant's skill namespace on MA"
                )
            resolved.append({"type": "custom", "skill_id": sk.id})
    return resolved


async def resolve_skill_names(
    client: AsyncAnthropic,
    entries: list[str | BetaManagedAgentsSkillParams],
    *,
    tenant_id: uuid.UUID,
    is_skill_hidden: Callable[[str, str], bool] | None = None,
) -> list[BetaManagedAgentsSkillParams]:
    """Resolve a mixed list of skill names and skill-param dicts.

    String entries are resolved to ``{"type": "custom", "skill_id": <MA id>}``
    via canonical-title lookup (bare authoring name -> tenant-prefixed title ->
    MA lookup), preserving input order.

    Dict entries with ``type == "anthropic"`` pass through unchanged
    (built-ins need no tenant prefix).

    Any dict entry where ``type != "anthropic"`` (e.g. raw MA ids like
    ``{"type": "custom", "skill_id": "skill_01XXX"}``) is rejected with a
    ``DefaultsError`` -- raw MA ids and non-anthropic skill params cannot be
    attached via this path; skills must be referenced by bare name within the
    caller's own namespace.

    Misses are aggregated into a single ``DefaultsError`` that names every
    unresolved skill and lists the CALLER'S OWN available bare names (no
    cross-tenant title leak). The available list is fetched only when at
    least one name failed to resolve.

    ``is_skill_hidden(skill_id, title_body)`` names skills the caller may not
    see: those resolve as missing and are left out of the available list, so
    another channel's skills are never revealed.
    """

    def hidden(skill_id: str, display_title: str | None) -> bool:
        body = strip_tenant_prefix(tenant_id=tenant_id, display_title=display_title or "")
        return is_skill_hidden is not None and body is not None and is_skill_hidden(skill_id, body)

    resolved: list[BetaManagedAgentsSkillParams] = []
    unresolved: list[str] = []
    rejected_dicts: list[Any] = []

    for entry in entries:
        if isinstance(entry, str):
            canonical = tenant_scoped_display_title(tenant_id=tenant_id, name=entry)
            sk = await find_skill_by_display_title(client, canonical, on_truncation="degrade")
            if sk is None or hidden(sk.id, sk.display_title):
                unresolved.append(entry)
                continue
            resolved.append({"type": "custom", "skill_id": sk.id})
        else:
            # Dict entry: only anthropic type passes through; everything else is rejected.
            if entry.get("type") == "anthropic":
                resolved.append(entry)
            else:
                rejected_dicts.append(entry)

    if rejected_dicts:
        raw = ", ".join(repr(d) for d in rejected_dicts)
        raise DefaultsError(
            f"raw skill ids and non-anthropic skill params cannot be attached: {raw}; "
            "skills must be referenced by bare name within the caller's own namespace"
        )

    if unresolved:
        rows, truncated = await list_skills_lenient(client)
        # Build the available list: only this tenant's custom skills (bare names)
        # plus anthropic built-in names. Cross-tenant titles are never shown.
        available: list[str] = []
        for sk in rows:
            if sk.source == "custom" and sk.display_title is not None:
                bare = strip_tenant_prefix(tenant_id=tenant_id, display_title=sk.display_title)
                if bare is not None and not hidden(sk.id, sk.display_title):
                    available.append(bare)
            elif sk.source == "anthropic" and sk.display_title is not None:
                available.append(sk.display_title)
        names = ", ".join(repr(name) for name in unresolved)
        avail = ", ".join(available) if available else "(none)"
        msg = f"skill {names} not found; available: {avail}"
        if truncated:
            msg += (
                " (note: the skill list is truncated at the MA API page limit; "
                "some skills may be missing)"
            )
        raise DefaultsError(msg)

    return resolved


async def resolve_custom_skill_titles(
    client: AsyncAnthropic,
    *,
    agents: Sequence[BetaManagedAgentsAgent],
    tenant_id: uuid.UUID,
    sessions: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[dict[str, str], bool]:
    """Map MA skill id -> bare display name for ``agents``' own-namespace custom skills.

    Agent responses carry opaque custom skill ids (``skill_...``); the
    human-readable display titles only live on the skills list. One LIST call,
    skipped entirely -- and the truncation flag reported as False -- when no
    agent references a custom skill held at Anthropic or the install has no
    Anthropic key. A skill in Daimon's own catalog (a record agent's) is named
    from the catalog through ``sessions``, the same way.

    A skill whose display_title carries ``tenant_id``'s prefix maps to the bare
    name. A skill attached to ``agents`` whose title carries no tenant prefix at
    all maps to its last ``/`` segment. Other titles, including any that look
    like another tenant's, never reach a rendered name; a caller displaying an
    id it cannot find falls back to the id itself. The second element is True
    when the skills listing hit the MA page ceiling, which a caller rendering
    "these are the skills" must say out loud rather than present a partial list
    as complete.
    """
    # Late: `skills.selfhosted` reaches back into this module.
    from daimon.core.skills.selfhosted import catalog_skill_titles, is_selfhosted_skill

    custom = {sk.skill_id for agent in agents for sk in agent.skills if sk.type == "custom"}
    attached = {skill_id for skill_id in custom if not is_selfhosted_skill(skill_id)}
    titles: dict[str, str] = {}
    if sessions is not None and attached != custom:
        titles = await catalog_skill_titles(sessions, tenant_id, custom - attached)
    if not attached or not anthropic_configured(client):
        return titles, False
    rows, truncated = await list_skills_lenient(client)
    for sk in rows:
        if sk.display_title is None:
            continue
        bare = strip_tenant_prefix(tenant_id=tenant_id, display_title=sk.display_title)
        if bare is not None:
            titles[sk.id] = bare
        elif sk.id in attached and not _TENANT_PREFIX.match(sk.display_title):
            titles[sk.id] = sk.display_title.rpartition("/")[2] or sk.display_title
    return titles, truncated
