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

import os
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
#: An ID is one of these kinds, `_01`, then 18 to 40 letters and digits.
ID_KINDS = ("skill_version", "memstore", "agent", "skill", "skver", "env")
#: The part of an ID from `_01` on. Scanning for the literal `_01` and then
#: checking the kind before it is many times faster on stored JSON than a
#: pattern that starts with the alternation of kinds. No kind ends with
#: another kind, so at most one kind can precede a match.
_ID_TAIL = re.compile(r"_01[A-Za-z0-9]{18,40}(?![A-Za-z0-9])")

#: Daimon's own agent UUIDs are derived from the tenant and the Anthropic
#: agent ID (`derive_agent_uuid`), so they change with the agent's ID.
UUID_TOKEN = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?![0-9A-Fa-f-])"
)
#: A UUID from its first dash on, and its first 8 characters. Scanning for the
#: dash is many times faster than a pattern that starts with a hex digit.
_UUID_TAIL = re.compile(r"-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(?![0-9A-Fa-f-])")
_UUID_HEAD = re.compile(r"[0-9a-f]{8}")

#: Skill versions are opaque digit strings (microsecond timestamps). A digit
#: run counts only when it is not part of a longer number or a decimal, so a
#: Slack `ts` or a Discord snowflake never matches. Runs of 13 to 19 digits
#: can be versions.
VERSION_TOKEN = re.compile(r"[0-9]{13,19}(?![0-9.])")

#: Characters right before a match that make it part of a longer token.
_ID_JOINED = frozenset(string.ascii_letters + string.digits)
_UUID_JOINED = frozenset(string.hexdigits + "-")
_VERSION_JOINED = frozenset(string.digits + ".")

Span = tuple[int, int]


def _starts_token(value: str, start: int, joined: frozenset[str]) -> bool:
    """Whether a match at `start` starts a token.

    A token starts after a character that cannot be part of it, or right after
    a JSON escape such as `\\n`, whose letter would otherwise hide the token.
    The check is done here, not as a lookbehind at the front of a pattern: a
    leading lookbehind stops `re` from skipping ahead to a possible first
    character, which made scanning stored JSON several times slower.
    """
    before = value[start - 1] if start else ""
    return before not in joined or (value[start - 2 : start - 1] == "\\" and before in "bfnrt")


def _id_spans(value: str) -> Iterator[Span]:
    # A tail holds no `_`, so no other ID's `_01` can hide inside a tail match.
    for match in _ID_TAIL.finditer(value):
        at = match.start()
        for kind in ID_KINDS:
            start = at - len(kind)
            if start >= 0 and value.startswith(kind, start):
                if _starts_token(value, start, _ID_JOINED):
                    yield start, match.end()
                break


def _uuid_spans(value: str) -> Iterator[Span]:
    position = 0
    while (match := _UUID_TAIL.search(value, position)) is not None:
        start = match.start() - 8
        if (
            start >= 0
            and _UUID_HEAD.fullmatch(value, start, match.start())
            and _starts_token(value, start, _UUID_JOINED)
        ):
            yield start, match.end()
            position = match.end()
        else:
            # A later dash inside this match may still start a UUID's tail.
            position = match.start() + 1


def _version_spans(pattern: re.Pattern[str], value: str) -> Iterator[Span]:
    position = 0
    while (match := pattern.search(value, position)) is not None:
        start = match.start()
        if _starts_token(value, start, _VERSION_JOINED):
            yield start, match.end()
            position = match.end()
        else:
            position = start + 1


def _replace(spans: Iterable[Span], value: str, mapping: Mapping[str, str]) -> str:
    parts: list[str] = []
    end = 0
    for start, stop in spans:
        new = mapping.get(value[start:stop])
        if new is not None:
            parts += (value[end:start], new)
            end = stop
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


@dataclass(frozen=True)
class VersionShape:
    """The digit runs that can be one of a map's versions: a common prefix and a length range.

    A version token is a whole digit run, so a run that does not start with
    the prefix or has a length outside the range cannot be a mapped version.
    The shape has a fixed size whatever the number of versions, so a database
    filter built from it costs the same for ten versions or ten thousand.
    """

    prefix: str
    #: Digits after the prefix: at least `shortest`, at most `longest`.
    shortest: int
    longest: int

    @classmethod
    def of(cls, versions: Iterable[str]) -> VersionShape | None:
        """None when no mapped version can occur as a token."""
        tokens = [version for version in versions if VERSION_TOKEN.fullmatch(version)]
        if not tokens:
            return None
        prefix = os.path.commonprefix(tokens)
        lengths = [len(token) - len(prefix) for token in tokens]
        return cls(prefix=prefix, shortest=min(lengths), longest=max(lengths))

    def pattern(self) -> str:
        """The run, as a regular expression both Python and Postgres read the same way."""
        return f"{self.prefix}[0-9]{{{self.shortest},{self.longest}}}"


@dataclass(frozen=True)
class IdMatcher:
    """One map's old IDs and versions: where they occur in text, and their replacement.

    Build it once for a pass over many values. Version candidates are found
    by the map's `VersionShape`, which on stored JSON is far cheaper than
    looking at every long number.
    """

    id_map: IdMap
    versions: re.Pattern[str] | None

    @classmethod
    def of(cls, id_map: IdMap) -> IdMatcher:
        shape = VersionShape.of(id_map.versions)
        pattern = None if shape is None else re.compile(f"{shape.pattern()}(?![0-9.])")
        return cls(id_map=id_map, versions=pattern)

    def rewrite(self, value: str) -> str:
        """`value` with every mapped ID, agent UUID and skill version replaced.

        Returns `value` itself when nothing in it is mapped.
        """
        ids = self.id_map.ids
        if ids:
            value = _replace(_id_spans(value), value, ids)
            value = _replace(_uuid_spans(value), value, ids)
        if self.versions is not None:
            value = _replace(_version_spans(self.versions, value), value, self.id_map.versions)
        return value

    def mapped(self, value: str) -> set[str]:
        """The old IDs and versions from the map that occur in `value`."""
        found: set[str] = set()
        ids = self.id_map.ids
        if ids:
            for spans in (_id_spans(value), _uuid_spans(value)):
                found.update(token for start, stop in spans if (token := value[start:stop]) in ids)
        if self.versions is not None:
            versions = self.id_map.versions
            found.update(
                token
                for start, stop in _version_spans(self.versions, value)
                if (token := value[start:stop]) in versions
            )
        return found


def rewrite_text(value: str, id_map: IdMap) -> str:
    """Replace every mapped ID, agent UUID and skill version in `value`; leave the rest.

    For many values, build one `IdMatcher` and call its `rewrite`.
    """
    return IdMatcher.of(id_map).rewrite(value)


def mapped_tokens(value: str, id_map: IdMap) -> set[str]:
    """The old IDs and versions from the map that still occur in `value`."""
    return IdMatcher.of(id_map).mapped(value)


def id_tokens(value: str) -> set[str]:
    """Every Anthropic ID of a copied kind in `value`, mapped or not."""
    return {value[start:stop] for start, stop in _id_spans(value)}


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
    matcher = IdMatcher.of(id_map)
    found: set[str] = set()
    for value in values:
        found |= matcher.mapped(value)
    return found
