"""Pure decisions for moving a deployment to another Anthropic workspace.

Managed Agents resources belong to one workspace, and nothing moves them to
another. A move therefore copies each resource into the target workspace and
then rewrites every stored reference from the old ID to the new one. This
module holds the parts of that with no I/O: which tokens in stored text are
Anthropic IDs or skill versions, how a value is rewritten from the map, the
order agents are created in, and the updates that bring a copied agent to its
source's version number.

Sessions, vaults and files are never copied: their IDs stay as they are.
"""

from __future__ import annotations

import re
import string
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid

MovedKind = Literal[
    "agent", "environment", "skill", "memory_store", "skill_version", "skill_version_id"
]

#: Anthropic IDs of the copied kinds, as they appear inside any stored text:
#: a column value, a JSON document, an array literal or prose. A skill version
#: is named `skill_version_<id>` in version lists and `skver_<id>` in agent pins.
ID_TOKEN = re.compile(
    r"(?:agent|env|memstore|skill|skill_version|skver)_01[A-Za-z0-9]{18,40}(?![A-Za-z0-9])"
)

#: Daimon's own agent UUIDs are derived from the tenant and the Anthropic
#: agent ID (`derive_agent_uuid`), so they change with the agent's ID.
UUID_TOKEN = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?![0-9A-Fa-f-])"
)

#: Skill versions are opaque digit strings (microsecond timestamps). A digit
#: run counts only when it is not part of a longer number or a decimal, so a
#: Slack `ts` or a Discord snowflake never matches.
VERSION_TOKEN = re.compile(r"[0-9]{13,19}(?![0-9.])")

#: A character right before a match that makes it part of a longer token.
_JOINED: dict[re.Pattern[str], frozenset[str]] = {
    ID_TOKEN: frozenset(string.ascii_letters + string.digits),
    UUID_TOKEN: frozenset(string.hexdigits + "-"),
    VERSION_TOKEN: frozenset(string.digits + "."),
}


def _tokens(pattern: re.Pattern[str], value: str) -> Iterator[re.Match[str]]:
    """Matches of `pattern` that start a token.

    A token starts after a character that cannot be part of it, or right after
    a JSON escape such as `\\n`, whose letter would otherwise hide the token.
    The check is done here, not as a lookbehind at the front of the pattern:
    a leading lookbehind stops `re` from skipping ahead to a possible first
    character, which made scanning stored JSON several times slower.
    """
    joined = _JOINED[pattern]
    position = 0
    while (match := pattern.search(value, position)) is not None:
        start = match.start()
        before = value[start - 1] if start else ""
        if before not in joined or (value[start - 2 : start - 1] == "\\" and before in "bfnrt"):
            yield match
            position = match.end()
        else:
            position = start + 1


def _replace(pattern: re.Pattern[str], value: str, mapping: Mapping[str, str]) -> str:
    parts: list[str] = []
    end = 0
    for match in _tokens(pattern, value):
        parts += (value[end : match.start()], mapping.get(match.group(0), match.group(0)))
        end = match.end()
    return "".join(parts) + value[end:] if parts else value


#: Metadata key used only while a copied agent's version is brought up to its
#: source's version; the last update removes it.
VERSION_BUMP_KEY = "daimon_move_bump"


class WorkspaceMoveError(DaimonError):
    """The move cannot go on safely; the message says why."""


@dataclass(frozen=True)
class IdMap:
    """Old to new, for IDs and for skill version strings."""

    ids: Mapping[str, str] = field(default_factory=dict[str, str])
    versions: Mapping[str, str] = field(default_factory=dict[str, str])

    def is_empty(self) -> bool:
        return not self.ids and not self.versions


def rewrite_text(value: str, id_map: IdMap) -> str:
    """Replace every mapped ID, agent UUID and skill version in `value`; leave the rest."""
    if id_map.ids:
        value = _replace(ID_TOKEN, value, id_map.ids)
        value = _replace(UUID_TOKEN, value, id_map.ids)
    if id_map.versions:
        value = _replace(VERSION_TOKEN, value, id_map.versions)
    return value


def mapped_tokens(value: str, id_map: IdMap) -> set[str]:
    """The old IDs and versions from the map that still occur in `value`."""
    found: set[str] = set()
    if id_map.ids:
        for pattern in (ID_TOKEN, UUID_TOKEN):
            found |= {m.group(0) for m in _tokens(pattern, value) if m.group(0) in id_map.ids}
    if id_map.versions:
        found |= {
            m.group(0) for m in _tokens(VERSION_TOKEN, value) if m.group(0) in id_map.versions
        }
    return found


def id_tokens(value: str) -> set[str]:
    """Every Anthropic ID of a copied kind in `value`, mapped or not."""
    return {m.group(0) for m in _tokens(ID_TOKEN, value)}


def skill_version_id_forms(old: str, new: str) -> dict[str, str]:
    """A skill version ID under both names: `skill_version_<id>` and `skver_<id>`."""
    old_suffix, new_suffix = old.rpartition("_")[2], new.rpartition("_")[2]
    return {
        f"skill_version_{old_suffix}": f"skill_version_{new_suffix}",
        f"skver_{old_suffix}": f"skver_{new_suffix}",
    }


def derived_agent_uuids(
    agent_ids: Mapping[str, str], tenant_ids: Iterable[uuid.UUID]
) -> dict[str, str]:
    """Old to new Daimon agent UUID for every copied agent under every tenant.

    Daimon keys ownership, memory bindings, credentials and more by
    `derive_agent_uuid(tenant, anthropic_agent_id)`. A new Anthropic ID
    derives a new UUID, so the stored UUIDs move with it.
    """
    tenants = list(tenant_ids)
    return {
        str(derive_agent_uuid(tenant_id=tenant, ma_agent_id=old)): str(
            derive_agent_uuid(tenant_id=tenant, ma_agent_id=new)
        )
        for old, new in agent_ids.items()
        if old.startswith("agent_")
        for tenant in tenants
    }


def rewrite_strings(value: Mapping[str, str], id_map: IdMap) -> dict[str, str]:
    """Rewrite the values of a metadata dict; keys are left alone."""
    return {key: rewrite_text(item, id_map) for key, item in value.items()}


def agent_creation_order(references: Mapping[str, set[str]]) -> list[str]:
    """Order agents so each is created after the agents its metadata names.

    `references` maps each agent to copy onto the IDs found in its metadata.
    References to agents outside the copy are ignored. A cycle cannot be
    created with final metadata in one pass, so it raises.
    """
    remaining = {agent: refs & references.keys() - {agent} for agent, refs in references.items()}
    order: list[str] = []
    while remaining:
        ready = sorted(agent for agent, refs in remaining.items() if not refs)
        if not ready:
            raise ValueError(f"agents reference each other in a cycle: {sorted(remaining)}")
        order.extend(ready)
        for agent in ready:
            del remaining[agent]
        for refs in remaining.values():
            refs.difference_update(ready)
    return order


@dataclass(frozen=True)
class VersionPlan:
    """How to bring a copy from `current` to exactly `target`.

    `bumps` metadata-only updates each set `VERSION_BUMP_KEY`, then one final
    update writes the full source definition and removes the key. Each
    update raises the version by one. `exact` is False when the target
    cannot be reached exactly: a final update with nothing to change does not
    raise the version, so going up by exactly one needs a real change.
    """

    bumps: int
    final_update: bool
    exact: bool


def plan_version(*, current: int, target: int, definition_changed: bool) -> VersionPlan:
    """Updates that take a copy at `current` to its source's `target` version."""
    gap = target - current
    if gap <= 0:
        # Already there (or past it): a needed change still goes in, at the
        # cost of the version moving on. The definition matters more.
        return VersionPlan(
            bumps=0, final_update=definition_changed, exact=gap == 0 and not definition_changed
        )
    if gap == 1:
        return VersionPlan(bumps=0, final_update=True, exact=definition_changed)
    return VersionPlan(bumps=gap - 1, final_update=True, exact=True)


def first_version_needs_bump_key(target: int) -> bool:
    """Whether a new copy is created carrying `VERSION_BUMP_KEY`.

    A copy is created at version 1. When the source is at version 2 or more,
    creating it with the bump key means the final update always has a real
    change to make (removing the key), so the version lands exactly.
    """
    return target >= 2


def residual_ids(values: Sequence[str], id_map: IdMap) -> set[str]:
    """Mapped old IDs and versions still present across `values`."""
    found: set[str] = set()
    for value in values:
        found |= mapped_tokens(value, id_map)
    return found
