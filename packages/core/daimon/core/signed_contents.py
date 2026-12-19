"""Canonical bytes of the room and member facts covered by a certification."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Final

from daimon.core.audience_facts import PUBLIC_THREAD_TYPES, is_client_name
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_MANAGE_GUILD,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
)
from daimon.core.stores.audience_facts import StoredChannelFact, StoredRoom
from daimon.core.stores.discord_raw_facts import MEMBER, ROLE, RawFacts

_PERMISSION_MASK: Final = DISCORD_ADMINISTRATOR | DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
_ROLE_PERMISSION_MASK: Final = _PERMISSION_MASK | DISCORD_MANAGE_GUILD
_ROOM_TYPES: Final = frozenset({0, 2, 5, 13, 15, 16})
_THREAD_TYPES: Final = PUBLIC_THREAD_TYPES | {12}
_ID = re.compile(r"[1-9][0-9]*")


def _id(value: object) -> str:
    if not isinstance(value, str) or _ID.fullmatch(value) is None:
        raise ValueError("expected a canonical positive decimal ID")
    return value


def _validated_bits(bits: int) -> int:
    if type(bits) is not int or not 0 <= bits < 1 << 63:
        raise ValueError("expected permission bits representable in the raw store")
    return bits


def signed_contents(
    raw: RawFacts,
    ordinary: Mapping[str, StoredRoom] | Sequence[StoredChannelFact],
    *,
    bot_user_id: str,
    categories: Mapping[str, str],
) -> bytes:
    """Encode the inputs to SHA-256 from either a scan or its stored facts."""
    guild_id = _id(raw.guild_id)
    owner_id = _id(raw.owner_id)
    bot_user_id = _id(bot_user_id)
    roles = sorted(
        (_id(role_id), _validated_bits(bits) & _ROLE_PERMISSION_MASK)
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

    channels = {_id(channel.id): channel for channel in raw.channels}
    if len(channels) != len(raw.channels):
        raise ValueError("duplicate channel")
    channel_rows: list[tuple[str, int, str | None, bool, list[tuple[int, str, int, int]]]] = []
    for channel_id, channel in sorted(channels.items()):
        kind = channel.type
        if type(kind) is not int or not 0 <= kind < 1 << 15:
            raise ValueError("invalid channel type")
        parent_id = channel.parent_id if kind in _THREAD_TYPES else None
        if kind in _THREAD_TYPES and (
            parent_id is None or _id(parent_id) not in channels or parent_id == channel_id
        ):
            raise ValueError("unresolved thread parent")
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
                _validated_bits(overwrite.allow) & _PERMISSION_MASK,
                _validated_bits(overwrite.deny) & _PERMISSION_MASK,
            )
        channel_rows.append(
            (
                channel_id,
                kind,
                parent_id,
                kind in _ROOM_TYPES and is_client_name(channel.name),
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

    category_rows = sorted(
        (_id(channel_id), _id(parent)) for channel_id, parent in categories.items()
    )
    for channel_id, parent in category_rows:
        if (
            channel_id not in channels
            or channels[channel_id].type in _THREAD_TYPES
            or channel_id == parent
            or parent not in channels
            or channels[parent].type != 4
        ):
            raise ValueError("unresolved channel category")
    value = {
        "v": 1,
        "guild": guild_id,
        "owner": owner_id,
        "bot": bot_user_id,
        "roles": roles,
        "members": [(key, bot, role_ids) for key, (bot, role_ids) in sorted(members.items())],
        "channels": channel_rows,
        "ordinary": [(key, *row) for key, row in sorted(room_rows.items())],
        "categories": category_rows,
    }
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("utf-8")
