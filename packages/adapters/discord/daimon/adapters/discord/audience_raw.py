"""What Discord itself states about a server, kept as raw facts
(`daimon.core.stores.discord_raw_facts`) for Spaces and the history search.

Written only while `spaces` or `history_search` is Report only or On for the workspace
(`raw_facts_wanted`): both read these facts, and Report only measures on the data On would
read. Writing them changes nothing a person sees. With both Off, nothing here is written.

- Each publish replaces the whole set in its own transaction, for the generation it just
  published (`raw_facts_of`).
- Each audience event since is one single change (`raw_change`), applied in order by the
  server's raw-facts writer in `audience_sync`. A server update (a new owner) has none: the
  store has no single write for the owner, and the read that an owner change asks for
  replaces the whole set.

All but `raw_facts_wanted` and the changes' own writes are pure.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Literal, cast

from daimon.adapters.discord.audience_rest import (
    GuildSnapshot,
    ReadFailed,
    channel_from_payload,
    id_from_payload,
    member_id_from_payload,
    role_from_payload,
    timeout_from_payload,
)
from daimon.core.audience_facts import AudienceChannel
from daimon.core.features.snapshot import FeaturePlace, feature_in_or_none
from daimon.core.stores import discord_raw_facts as raw_store
from daimon.core.stores.discord_raw_facts import Channel, Member, Overwrite, RawFacts
from sqlalchemy.ext.asyncio import AsyncSession

RawChange = Callable[[AsyncSession, uuid.UUID], Awaitable[object]]
"""One single change, written in the caller's session for a workspace."""


async def raw_facts_wanted(session: AsyncSession, tenant_id: uuid.UUID, platform: str) -> bool:
    """Whether `spaces` or `history_search` is Report only or On for the workspace. A switch
    that cannot be read counts as Off: the raw facts then go stale, which reads as no Space."""
    place = FeaturePlace(tenant_id, platform)
    for key in ("spaces", "history_search"):
        found = await feature_in_or_none(session, None, place, key)
        if found is not None and found.value in ("shadow", "on"):
            return True
    return False


def raw_facts_of(snapshot: GuildSnapshot) -> RawFacts:
    """The whole set one read states."""
    return RawFacts(
        guild_id=snapshot.guild_id,
        owner_id=snapshot.owner_id,
        roles=dict(snapshot.role_permissions),
        channels=tuple(_channel(c) for c in snapshot.channels),
        members=tuple(
            Member(m.user_id, tuple(sorted(m.role_ids)), m.is_bot, snapshot.timeouts.get(m.user_id))
            for m in snapshot.members
        ),
    )


def raw_change(event: str, data: Mapping[str, Any]) -> RawChange | None:
    """The single change one raw audience event states, or None (a server update). Raises
    `ReadFailed` for a payload that lacks what the change needs."""
    if event in ("GUILD_MEMBER_ADD", "GUILD_MEMBER_UPDATE"):
        members = (_member(data),)
        return lambda s, t: raw_store.put_members(s, tenant_id=t, members=members)
    if event == "GUILD_MEMBER_REMOVE":
        left = (member_id_from_payload(data),)
        return lambda s, t: raw_store.drop_members(s, tenant_id=t, user_ids=left)
    if event in ("GUILD_ROLE_CREATE", "GUILD_ROLE_UPDATE"):
        role_id, bits = role_from_payload(data.get("role"))
        return lambda s, t: raw_store.put_roles(s, tenant_id=t, roles={role_id: bits})
    if event == "GUILD_ROLE_DELETE":
        gone = (id_from_payload(data.get("role_id"), "role_id"),)
        return lambda s, t: raw_store.drop_roles(s, tenant_id=t, role_ids=gone)
    if event in ("CHANNEL_CREATE", "CHANNEL_UPDATE"):
        channels = (_channel(channel_from_payload(data)),)
        return lambda s, t: raw_store.put_channels(s, tenant_id=t, channels=channels)
    if event == "CHANNEL_DELETE":
        deleted = (id_from_payload(data.get("id"), "channel_id"),)
        return lambda s, t: raw_store.drop_channels(s, tenant_id=t, channel_ids=deleted)
    return None


def _member(data: Mapping[str, Any]) -> Member:
    user_id = member_id_from_payload(data)  # checks that `user` is an object
    roles: object = data.get("roles")
    if not isinstance(roles, list):
        raise ReadFailed("roles_missing")
    bot: object = cast("dict[str, object]", data["user"]).get("bot", False)
    if not isinstance(bot, bool):
        raise ReadFailed("member_bot")
    role_ids = (id_from_payload(r, "member_role") for r in cast("list[object]", roles))
    return Member(user_id, tuple(sorted(role_ids)), bot, timeout_from_payload(data))


def _channel(channel: AudienceChannel) -> Channel:
    return Channel(
        channel.id,
        channel.type,
        channel.parent_id,
        channel.name,
        tuple(Overwrite(_target(o.type), o.id, o.allow, o.deny) for o in channel.overwrites),
    )


def _target(kind: int) -> Literal[0, 1]:
    return 1 if kind == raw_store.MEMBER else 0
