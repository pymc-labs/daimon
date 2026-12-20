"""Canonical bytes of the room and member facts covered by a certification."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Final, TypeGuard, cast

from daimon.core.audience_facts import PUBLIC_THREAD_TYPES, is_client_name
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_MANAGE_GUILD,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
)

if TYPE_CHECKING:
    from daimon.core.stores.audience_facts import StoredChannelFact, StoredRoom
    from daimon.core.stores.discord_raw_facts import RawFacts

PERMISSION_MASK: Final = DISCORD_ADMINISTRATOR | DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
ROLE_PERMISSION_MASK: Final = PERMISSION_MASK | DISCORD_MANAGE_GUILD
COSMETIC_CHANNEL_FLAGS: Final = 2 | 16 | 32768
ROOM_TYPES: Final = frozenset({0, 2, 5, 13, 15, 16})
AGE_ROOM_TYPES: Final = frozenset({0, 5, 15, 16})
THREAD_PARENT_TYPES: Final[Mapping[int, frozenset[int]]] = MappingProxyType(
    {10: frozenset({5}), 11: frozenset({0, 15, 16}), 12: frozenset({0})}
)

_ID = re.compile(r"[1-9][0-9]*")
_PREVIEW_FEATURES = frozenset({"DISCOVERABLE", "PREVIEW_ENABLED"})
_SCAN_FACT_KEYS = frozenset(
    {
        "v",
        "categories",
        "category_nsfw",
        "room_nsfw",
        "unknown_threads",
        "nsfw_level",
        "preview_features",
    }
)


@dataclass(frozen=True, slots=True)
class ScanFacts:
    categories: Mapping[str, str]
    category_nsfw: Mapping[str, bool | None]
    room_nsfw: Mapping[str, bool | None]
    unknown_threads: frozenset[str]
    nsfw_level: int
    preview_features: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "categories", MappingProxyType(dict(self.categories)))
        object.__setattr__(self, "category_nsfw", MappingProxyType(dict(self.category_nsfw)))
        object.__setattr__(self, "room_nsfw", MappingProxyType(dict(self.room_nsfw)))
        object.__setattr__(self, "unknown_threads", frozenset(self.unknown_threads))
        object.__setattr__(self, "preview_features", tuple(self.preview_features))


def is_canonical_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def _id(value: object) -> str:
    if not is_canonical_id(value):
        raise ValueError("expected a canonical positive decimal ID")
    return value


def preview_features(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError("expected a list of server features")
    features: set[str] = set()
    for feature in cast(list[object], value):
        if not isinstance(feature, str) or feature in features:
            raise ValueError("expected unique server feature strings")
        features.add(feature)
    return tuple(sorted(features & _PREVIEW_FEATURES))


def guild_nsfw_level(value: object) -> int:
    if type(value) is not int or value not in {0, 1, 2, 3}:
        raise ValueError("expected a supported server age level")
    return value


def observed_restriction(value: object) -> bool | None:
    return value if type(value) is bool else None


def signed_room_allowed(
    room_id: str,
    *,
    categories: Mapping[str, str],
    room_nsfw: Mapping[str, bool | None],
    category_nsfw: Mapping[str, bool | None],
) -> bool:
    category_id = categories.get(room_id)
    try:
        room_restricted = room_nsfw[room_id]
        category_restricted = category_nsfw[category_id] if category_id is not None else False
    except KeyError as exc:
        raise ValueError("missing certified restriction") from exc
    return room_restricted is False and category_restricted is False


def thread_age_contradiction(row: Mapping[str, object]) -> bool:
    return "nsfw" in row and row["nsfw"] is not False


def _validate_scan_maps(
    edges: Iterable[tuple[object, object]],
    category_restrictions: Iterable[tuple[object, object]],
    room_restrictions: Iterable[tuple[object, object]],
) -> None:
    for child, parent in edges:
        _id(child)
        _id(parent)
    for restrictions in (category_restrictions, room_restrictions):
        for channel_id, restriction in restrictions:
            _id(channel_id)
            if restriction is not None and type(restriction) is not bool:
                raise ValueError("expected a Boolean or null channel restriction")


def _strictly_increasing(values: Sequence[str]) -> bool:
    return all(left < right for left, right in zip(values, values[1:], strict=False))


def _validate_preview_features(features: Sequence[object]) -> None:
    if any(
        not isinstance(feature, str) or feature not in _PREVIEW_FEATURES for feature in features
    ):
        raise ValueError("unsupported stored preview feature")
    if not _strictly_increasing(cast(Sequence[str], features)):
        raise ValueError("expected sorted unique preview features")


def _validate_scan_facts(facts: ScanFacts, *, raw: RawFacts | None) -> None:
    _validate_scan_maps(
        facts.categories.items(), facts.category_nsfw.items(), facts.room_nsfw.items()
    )
    guild_nsfw_level(facts.nsfw_level)
    _validate_preview_features(facts.preview_features)
    for thread_id in facts.unknown_threads:
        _id(thread_id)
    if raw is None:
        return

    seen: set[str] = set()
    for channel in raw.channels:
        channel_id = _id(channel.id)
        if channel_id in seen:
            raise ValueError("duplicate channel")
        seen.add(channel_id)
        if type(channel.type) is not int or (
            channel.type not in ROOM_TYPES
            and channel.type != 4
            and channel.type not in THREAD_PARENT_TYPES
        ):
            raise ValueError("invalid channel type")

    channels = {channel.id: channel for channel in raw.channels}
    if set(facts.category_nsfw) != {row.id for row in raw.channels if row.type == 4}:
        raise ValueError("incomplete category restrictions")
    if set(facts.room_nsfw) != {row.id for row in raw.channels if row.type in AGE_ROOM_TYPES}:
        raise ValueError("incomplete room restrictions")
    for child, parent in facts.categories.items():
        room = channels.get(child)
        category = channels.get(parent)
        if room is None or room.type not in ROOM_TYPES or category is None or category.type != 4:
            raise ValueError("unresolved channel category")

    for thread in raw.channels:
        parent_types = THREAD_PARENT_TYPES.get(thread.type)
        if parent_types is None:
            continue
        parent_id = _id(thread.parent_id)
        parent = channels.get(parent_id)
        if parent is None or parent.type not in parent_types or parent_id not in facts.room_nsfw:
            raise ValueError("unresolved thread parent")

    for thread_id in facts.unknown_threads:
        thread = channels.get(thread_id)
        if (
            thread is None
            or thread.type not in PUBLIC_THREAD_TYPES
            or not signed_room_allowed(
                _id(thread.parent_id),
                categories=facts.categories,
                room_nsfw=facts.room_nsfw,
                category_nsfw=facts.category_nsfw,
            )
        ):
            raise ValueError("invalid public thread restriction exception")


def encode_scan_facts(facts: ScanFacts) -> dict[str, object]:
    _validate_scan_facts(facts, raw=None)
    return {
        "v": 2,
        "categories": dict(sorted(facts.categories.items())),
        "category_nsfw": dict(sorted(facts.category_nsfw.items())),
        "room_nsfw": dict(sorted(facts.room_nsfw.items())),
        "unknown_threads": sorted(facts.unknown_threads),
        "nsfw_level": facts.nsfw_level,
        "preview_features": list(facts.preview_features),
    }


def decode_scan_facts(value: object, *, raw: RawFacts) -> ScanFacts:
    if not isinstance(value, dict):
        raise ValueError("expected a stored scan object")
    stored = cast(dict[object, object], value)
    if stored.keys() != _SCAN_FACT_KEYS or type(stored["v"]) is not int or stored["v"] != 2:
        raise ValueError("unsupported stored scan object")

    categories, category_nsfw, room_nsfw = (
        stored["categories"],
        stored["category_nsfw"],
        stored["room_nsfw"],
    )
    unknown_threads, features = stored["unknown_threads"], stored["preview_features"]
    if not (
        isinstance(categories, dict)
        and isinstance(category_nsfw, dict)
        and isinstance(room_nsfw, dict)
        and isinstance(unknown_threads, list)
        and isinstance(features, list)
    ):
        raise ValueError("invalid stored scan shape")
    level = guild_nsfw_level(stored["nsfw_level"])
    _validate_scan_maps(
        cast(dict[object, object], categories).items(),
        cast(dict[object, object], category_nsfw).items(),
        cast(dict[object, object], room_nsfw).items(),
    )
    for thread_id in cast(list[object], unknown_threads):
        _id(thread_id)
    thread_ids = cast(list[str], unknown_threads)
    if not _strictly_increasing(thread_ids):
        raise ValueError("expected sorted unique thread IDs")
    _validate_preview_features(cast(list[object], features))
    facts = ScanFacts(
        cast(dict[str, str], categories),
        cast(dict[str, bool | None], category_nsfw),
        cast(dict[str, bool | None], room_nsfw),
        frozenset(thread_ids),
        level,
        tuple(cast(list[str], features)),
    )
    _validate_scan_facts(facts, raw=raw)
    return facts


def _validated_bits(bits: int) -> int:
    if type(bits) is not int or not 0 <= bits < 1 << 63:
        raise ValueError("expected permission bits representable in the raw store")
    return bits


def signed_contents(
    raw: RawFacts,
    ordinary: Mapping[str, StoredRoom] | Sequence[StoredChannelFact],
    *,
    bot_user_id: str,
    scan_facts: ScanFacts,
) -> bytes:
    """Encode the inputs to SHA-256 from either a scan or its stored facts."""
    from daimon.core.stores.audience_facts import StoredChannelFact
    from daimon.core.stores.discord_raw_facts import MEMBER, ROLE

    _validate_scan_facts(scan_facts, raw=raw)
    guild_id = _id(raw.guild_id)
    owner_id = _id(raw.owner_id)
    bot_user_id = _id(bot_user_id)
    roles = sorted(
        (_id(role_id), _validated_bits(bits) & ROLE_PERMISSION_MASK)
        for role_id, bits in raw.roles.items()
    )
    members: dict[str, tuple[bool, list[str]]] = {}
    for member in raw.members:
        member_id = _id(member.id)
        role_ids = {_id(role_id) for role_id in member.role_ids}
        if (
            member_id in members
            or type(member.is_bot) is not bool
            or not role_ids <= raw.roles.keys()
        ):
            raise ValueError("invalid member facts")
        members[member_id] = (member.is_bot, sorted(role_ids - {guild_id}))
    bot = members.get(bot_user_id)
    if guild_id not in raw.roles or owner_id not in members or bot is None or not bot[0]:
        raise ValueError("missing guild role, owner or authenticated bot")

    channel_rows: list[tuple[str, int, str | None, bool, list[tuple[int, str, int, int]]]] = []
    for channel in sorted(raw.channels, key=lambda row: row.id):
        kind = channel.type
        parent_id = channel.parent_id if kind in THREAD_PARENT_TYPES else None
        overwrites: dict[tuple[int, str], tuple[int, int]] = {}
        for overwrite in channel.overwrites:
            target_type, target_id = overwrite.target_type, _id(overwrite.target_id)
            target = (target_type, target_id)
            if (
                type(target_type) is not int
                or target_type not in (ROLE, MEMBER)
                or target in overwrites
                or (target_type == ROLE and target_id not in raw.roles)
            ):
                raise ValueError("invalid overwrite target")
            overwrites[target] = (
                _validated_bits(overwrite.allow) & PERMISSION_MASK,
                _validated_bits(overwrite.deny) & PERMISSION_MASK,
            )
        channel_rows.append(
            (
                channel.id,
                kind,
                parent_id,
                kind in ROOM_TYPES and is_client_name(channel.name),
                [
                    (target_type, target_id, allow, deny)
                    for (target_type, target_id), (allow, deny) in sorted(overwrites.items())
                    if allow or deny
                ],
            )
        )

    if isinstance(ordinary, Mapping):
        ordinary = [
            StoredChannelFact(
                channel_id,
                room.parent_id,
                room.facts.contained,
                room.facts.narrow,
                room.facts.team_by_mark,
                room.public_thread,
            )
            for channel_id, room in ordinary.items()
            if room.facts.known
        ]
    room_rows: dict[str, tuple[str | None, bool, bool, bool, bool]] = {}
    for row in ordinary:
        channel_id = _id(row.channel_id)
        flags = (row.public_thread, row.contained, row.narrow, row.team_by_mark)
        if channel_id in room_rows or any(type(flag) is not bool for flag in flags):
            raise ValueError("invalid ordinary room facts")
        room_rows[channel_id] = (None if row.parent_id is None else _id(row.parent_id), *flags)

    value = {
        "v": 2,
        "guild": guild_id,
        "owner": owner_id,
        "bot": bot_user_id,
        "roles": roles,
        "members": [(key, bot, role_ids) for key, (bot, role_ids) in sorted(members.items())],
        "channels": channel_rows,
        "ordinary": [(key, *row) for key, row in sorted(room_rows.items())],
        "categories": sorted(scan_facts.categories.items()),
        "category_nsfw": sorted(scan_facts.category_nsfw.items()),
        "room_nsfw": sorted(scan_facts.room_nsfw.items()),
        "unknown_threads": sorted(scan_facts.unknown_threads),
        "nsfw_level": scan_facts.nsfw_level,
        "preview_features": scan_facts.preview_features,
    }
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("utf-8")
