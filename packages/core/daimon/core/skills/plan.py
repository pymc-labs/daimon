"""What an import of skills would do, shown to a person before it does it.

`plan_import` reads the library and says, for each skill found in a repository, whether the
import adds it, replaces the library's skill of that name, or cannot take it. `digest` is a hash
of the files themselves, so a confirmation names the content the person was shown, not only a
branch that may move. `confirmation_hash` binds the plan, the files and where they go.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Literal

from anthropic import AsyncAnthropic
from daimon.core.defaults.metadata import tenant_scoped_display_title
from daimon.core.skill_listing import find_library_row
from daimon.core.skill_zip import build_skill_zip
from daimon.core.skills.discover import DiscoveredSkill
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PlanAction = Literal["adds", "replaces", "refused"]


@dataclass(frozen=True)
class PlanItem:
    name: str
    action: PlanAction
    note: str = ""
    version: str = ""
    """For a skill replaced: the library's newest version, which the import would build on."""


async def plan_import(
    client: AsyncAnthropic,
    sessions: async_sessionmaker[AsyncSession],
    skills: Sequence[DiscoveredSkill],
    *,
    tenant_id: uuid.UUID,
    seeded_skill_names: frozenset[str],
) -> list[PlanItem]:
    """Each skill: added, replacing the library's skill of its name, or refused."""
    items: list[PlanItem] = []
    for skill in sorted(skills, key=lambda each: each.spec.name):
        name = skill.spec.name
        if name in seeded_skill_names:
            items.append(PlanItem(name, "refused", "the name of a default skill"))
            continue
        canonical = tenant_scoped_display_title(tenant_id=tenant_id, name=name)
        held = await find_library_row(
            client, sessions, tenant_id=tenant_id, display_title=canonical
        )
        if held is None:
            items.append(PlanItem(name, "adds"))
        else:
            items.append(PlanItem(name, "replaces", version=held.latest_version or ""))
    return items


def totals_text(
    *,
    adds: int = 0,
    replaces: int = 0,
    removes: int = 0,
    refused: int = 0,
) -> str:
    """One line of totals, the losses first: "Replaces 2 skills, removes 1, adds 9."."""
    parts = [
        (verb, count)
        for verb, count in (
            ("replaces", replaces),
            ("removes", removes),
            ("cannot take", refused),
            ("adds", adds),
        )
        if count
    ]
    if not parts:
        return "No skills change."
    (first, count), rest = parts[0], parts[1:]
    head = f"{first.capitalize()} {count} skill{'' if count == 1 else 's'}"
    return ", ".join([head, *(f"{verb} {n}" for verb, n in rest)]) + "."


def changes_text(
    *,
    adds: Sequence[str] = (),
    replaces: Sequence[str] = (),
    removes: Sequence[str] = (),
    refused: Sequence[str] = (),
) -> str:
    """What a change does to skills, in plain words, the losses first.

    Each group gives its count and every name, so a person who reads only the start of
    the text has seen what is replaced and removed before what is added.
    """
    parts = [
        f"{label} {len(names)}: {', '.join(names)}."
        for label, names in (
            ("Replaces", replaces),
            ("Removes", removes),
            ("Cannot take", refused),
            ("Adds", adds),
        )
        if names
    ]
    return " ".join(parts) or "No skills found."


def plan_text(items: Iterable[PlanItem]) -> str:
    """`changes_text` for the plan items of an import."""
    ordered = list(items)

    def named(action: PlanAction) -> list[str]:
        return [
            f"{item.name} ({item.note})" if item.note else item.name
            for item in ordered
            if item.action == action
        ]

    adds, replaces, refused = named("adds"), named("replaces"), named("refused")
    totals = totals_text(adds=len(adds), replaces=len(replaces), refused=len(refused))
    return f"{totals} {changes_text(adds=adds, replaces=replaces, refused=refused)}"


def digest(parts: Iterable[tuple[str, str]]) -> str:
    """One hash over skills given as (name, hash of the archive that is uploaded for it)."""
    h = hashlib.sha256()
    for name, content in sorted(parts):
        h.update(f"{name}\0{content}\0".encode())
    return h.hexdigest()


def package_digest(skills: Iterable[DiscoveredSkill]) -> str:
    """`digest` of the archives `sync_skills` uploads for `skills`."""
    parts: list[tuple[str, str]] = []
    for skill in skills:
        package = build_skill_zip(skill.skill_dir, name=skill.spec.name)
        try:
            parts.append((skill.spec.name, package.content_hash))
        finally:
            package.path.unlink(missing_ok=True)
    return digest(parts)


def confirmation_hash(*parts: str) -> str:
    """One hash over the parts that a confirmation names; none can change unseen."""
    h = hashlib.sha256()
    for part in parts:
        h.update(part.encode())
        h.update(b"\0")
    return h.hexdigest()[:32]
