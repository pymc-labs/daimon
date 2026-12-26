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
from pathlib import Path
from typing import Literal

from anthropic import AsyncAnthropic
from daimon.core.defaults.metadata import tenant_scoped_display_title
from daimon.core.skill_listing import find_library_row
from daimon.core.skills.discover import DiscoveredSkill
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PlanAction = Literal["adds", "replaces", "refused"]


@dataclass(frozen=True)
class PlanItem:
    name: str
    action: PlanAction
    note: str = ""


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
        items.append(PlanItem(name, "adds" if held is None else "replaces"))
    return items


def plan_text(items: Iterable[PlanItem]) -> str:
    """The plan in plain words, as a person reads it on the card."""
    ordered = list(items)
    parts: list[str] = []
    for action, label in (("adds", "Adds"), ("replaces", "Replaces"), ("refused", "Cannot take")):
        named = [
            f"{item.name} ({item.note})" if item.note else item.name
            for item in ordered
            if item.action == action
        ]
        if named:
            parts.append(f"{label}: {', '.join(named)}.")
    return " ".join(parts) or "No skills found."


def digest(skill_dirs: Iterable[Path]) -> str:
    """A hash of every file under each directory, by relative path, in a fixed order."""
    h = hashlib.sha256()
    for root in sorted(skill_dirs):
        for path in sorted(root.rglob("*")):
            if path.is_file():
                h.update(str(path.relative_to(root)).encode())
                h.update(b"\0")
                h.update(hashlib.sha256(path.read_bytes()).digest())
    return h.hexdigest()


def confirmation_hash(*parts: str) -> str:
    """One hash over the parts that a confirmation names; none can change unseen."""
    h = hashlib.sha256()
    for part in parts:
        h.update(part.encode())
        h.update(b"\0")
    return h.hexdigest()[:32]
