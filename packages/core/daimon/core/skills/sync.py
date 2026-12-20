"""Create-or-update discovered skills on MA.

Iterates a list of :class:`~daimon.core.skills.discover.DiscoveredSkill`
records (produced by :func:`~daimon.core.skills.discover.discover_skills`)
and pushes each to MA using the same two-state logic as
:func:`~daimon.core.defaults.reconcile_skills.reconcile_skill` — but as a
*batch* function with per-skill error isolation.

This is independent from ``reconcile_skill``; they share
the same leaf helpers but do not call each other. A failure on one skill
records a ``FAILED`` outcome and the batch continues.

Matching is by CANONICAL tenant-prefixed display_title (``{t8}-{name}``),
produced via :func:`~daimon.core.defaults.metadata.tenant_scoped_display_title`
with ``agent_name=None`` (seeded/registry shape). This ensures stack-B skills
are tenant-isolated and distinct across guilds sharing one MA Workspace.

Seeded skills (`defaults/skills/**`) share that exact title shape, so a
same-named import would push a new version onto the seeded skill. The
reconciler's fingerprint would still match the defaults tree and skip it on
every later `defaults apply`, making the overwrite permanent. Those names are
refused instead.

Any other library skill may already be attached to agents that answer for
everyone, so only an admin import may push a new version onto it. A member's
same-named import is refused and must be renamed.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence

import structlog
from anthropic import AsyncAnthropic
from daimon.core.defaults.ma_index import find_conflicting_skill_mount, find_skill_by_display_title
from daimon.core.defaults.metadata import tenant_scoped_display_title
from daimon.core.defaults.report import Action, ResourceOutcome
from daimon.core.errors import DaimonError
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_skill, publish_skill_version
from daimon.core.skill_listing import catalog_only, find_library_row
from daimon.core.skill_zip import build_skill_zip
from daimon.core.skills.discover import DiscoveredSkill
from daimon.core.skills.ingest import bundle_from_upload
from daimon.core.skills.selfhosted import add_library_skill, add_library_version
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


class _ImportRefusedError(DaimonError):
    """A deliberate refusal; `refusal` is the reason as the person who asked reads it."""

    def __init__(self, error: str, *, refusal: str) -> None:
        super().__init__(error)
        self.refusal = refusal


def _rename_hint(name: str) -> str:
    return f"Rename it in the repo (e.g. {name}-2), then ask again to import."


def _admin_only(name: str) -> _ImportRefusedError:
    return _ImportRefusedError(
        f"skill name {name!r} is already taken in this library, "
        f"and only an admin can replace it. Rename the skill (e.g. "
        f"{name}-2) and re-sync.",
        refusal=f"`{name}` is already in this library, and only an admin can replace it. "
        + _rename_hint(name),
    )


async def _sync_to_catalog(
    client: AsyncAnthropic,
    sessions: async_sessionmaker[AsyncSession],
    skill: DiscoveredSkill,
    *,
    canonical: str,
    tenant_id: uuid.UUID,
    is_admin: bool,
) -> ResourceOutcome:
    """Create or update one skill in the team's catalog library, where there is no Anthropic key."""
    held = await find_library_row(client, sessions, tenant_id=tenant_id, display_title=canonical)
    if held is not None and not is_admin:
        raise _admin_only(skill.spec.name)
    pkg = build_skill_zip(skill.skill_dir, name=skill.spec.name)
    try:
        bundle = bundle_from_upload(pkg.path.read_bytes(), filename="SKILL.zip")
    finally:
        pkg.path.unlink(missing_ok=True)
    scope = resource_scope(tenant_id=str(tenant_id))
    if held is None:
        stored = await add_library_skill(sessions, scope, bundle)
    else:
        stored = await add_library_version(sessions, scope, held.id, bundle)
    return ResourceOutcome(
        kind="skill",
        name=skill.spec.name,
        action=Action.CREATED if held is None else Action.UPDATED,
        anthropic_id=stored.id,
    )


async def sync_skills(
    client: AsyncAnthropic,
    skills: list[DiscoveredSkill],
    *,
    tenant_id: uuid.UUID,
    seeded_skill_names: frozenset[str],
    is_admin: bool,
    sessions: async_sessionmaker[AsyncSession] | None = None,
) -> list[ResourceOutcome]:
    """Create or update each skill in *skills* on MA.

    With no Anthropic key the skills go to the team's catalog library instead, through
    ``sessions``, which a caller on such an install must pass.

    For each skill:

    - If the skill already exists on MA (matched by CANONICAL tenant-prefixed
      ``display_title``), a new version is uploaded via ``skills.versions.create``.
    - If not found, a new skill is created via ``skills.create`` with the canonical
      title.

    The canonical title is ``tenant_scoped_display_title(tenant_id, name, agent_name=None)``
    (seeded/registry shape: ``{t8}-{name}``). This ensures skills from different
    tenants syncing the same-named skill get distinct MA resources.

    Lookup uses ``on_truncation="raise"`` — a full-page response in a create context
    is unsafe (hidden duplicates); the per-skill ``except`` boundary surfaces
    :class:`~daimon.core.errors.SkillsListTruncatedError` as a ``FAILED`` outcome
    rather than silently creating a duplicate or missing the existing skill.

    Any exception raised while processing a single skill is caught; a
    ``FAILED`` outcome is recorded and the batch continues with the next skill.
    A skill named in ``seeded_skill_names`` is recorded as ``FAILED`` without
    touching MA, and so is a non-admin import that matches an existing library
    skill (see the module docstring).

    Args:
        client: Anthropic SDK client for MA API calls.
        skills: Discovered skills to sync.
        tenant_id: Owning tenant — determines the canonical title prefix.
        seeded_skill_names: This tenant's seeded skill names
            (``list_seeded_skill_names``), which an import may not reuse.
        is_admin: Whether the importer may push a new version onto an existing
            library skill.

    Returns:
        One :class:`~daimon.core.defaults.report.ResourceOutcome` per input
        skill, in input order.
    """
    outcomes: list[ResourceOutcome] = []
    for skill in skills:
        if skill.spec.name in seeded_skill_names:
            _log.warning("sync.seeded_skill_refused", name=skill.spec.name)
            outcomes.append(
                ResourceOutcome(
                    kind="skill",
                    name=skill.spec.name,
                    action=Action.FAILED,
                    error=(
                        f"skill name {skill.spec.name!r} belongs to a default skill and "
                        f"cannot be replaced by an import. Rename the skill (e.g. "
                        f"{skill.spec.name}-2) and re-sync."
                    ),
                    refusal=(
                        f"`{skill.spec.name}` is a default skill's name. "
                        f"{_rename_hint(skill.spec.name)}"
                    ),
                )
            )
            continue
        try:
            canonical = tenant_scoped_display_title(tenant_id=tenant_id, name=skill.spec.name)
            if catalog_only(client):
                if sessions is None:
                    raise DaimonError("this install keeps skills in its catalog: pass sessions")
                outcomes.append(
                    await _sync_to_catalog(
                        client,
                        sessions,
                        skill,
                        canonical=canonical,
                        tenant_id=tenant_id,
                        is_admin=is_admin,
                    )
                )
                continue
            ma_match = await find_skill_by_display_title(client, canonical, on_truncation="raise")
            pkg = build_skill_zip(skill.skill_dir, name=skill.spec.name)
            try:
                if ma_match is not None and not is_admin:
                    raise _admin_only(skill.spec.name)
                if ma_match is not None:
                    with pkg.path.open("rb") as fh:
                        await publish_skill_version(
                            client,
                            ma_match.id,
                            data=fh.read(),
                            filename="SKILL.zip",
                            media_type="application/zip",
                            scope=resource_scope(tenant_id=str(tenant_id)),
                        )
                    outcomes.append(
                        ResourceOutcome(
                            kind="skill",
                            name=skill.spec.name,
                            action=Action.UPDATED,
                            anthropic_id=ma_match.id,
                        )
                    )
                else:
                    conflict = await find_conflicting_skill_mount(
                        client, tenant_id=tenant_id, name=skill.spec.name, agent_name=None
                    )
                    if conflict is not None:
                        raise _ImportRefusedError(
                            f"skill name {skill.spec.name!r} is already taken by "
                            f"{conflict.display_title!r} — the two would mount at the same "
                            f"path on an agent. Rename the skill (e.g. "
                            f"{skill.spec.name}-2) and re-sync.",
                            refusal=(
                                f"`{skill.spec.name}` would share a path on an agent with "
                                f"another skill. {_rename_hint(skill.spec.name)}"
                            ),
                        )
                    with pkg.path.open("rb") as fh:
                        created = await create_skill(
                            client,
                            display_title=canonical,
                            data=fh.read(),
                            filename="SKILL.zip",
                            media_type="application/zip",
                            scope=resource_scope(tenant_id=str(tenant_id)),
                        )
                    outcomes.append(
                        ResourceOutcome(
                            kind="skill",
                            name=skill.spec.name,
                            action=Action.CREATED,
                            anthropic_id=created.id,
                        )
                    )
            finally:
                pkg.path.unlink(missing_ok=True)
        except Exception as err:
            _log.warning("sync.skill_failed", name=skill.spec.name, error=str(err))
            outcomes.append(
                ResourceOutcome(
                    kind="skill",
                    name=skill.spec.name,
                    action=Action.FAILED,
                    error=str(err),
                    refusal=err.refusal if isinstance(err, _ImportRefusedError) else None,
                )
            )
    return outcomes


def summarize_failed_imports(outcomes: Sequence[ResourceOutcome]) -> str | None:
    """One person-facing line on the skills that did not import, or None.

    Only a deliberate refusal is explained; any other error stays in the logs,
    since provider error bodies do not belong on a channel-visible card.
    """
    failed = [outcome for outcome in outcomes if outcome.action is Action.FAILED]
    if not failed:
        return None
    first = failed[0]
    reason = first.refusal or f"`{first.name}` (upload failed)."
    others = len(failed) - 1
    tail = f" {others} more did not import either." if others else ""
    return f"Not imported: {reason}{tail}"
