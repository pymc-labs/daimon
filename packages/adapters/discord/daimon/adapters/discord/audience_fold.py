"""Folds Discord's raw gateway events into a server's room-rule inputs. Pure: no I/O.

A fold starts from one strict REST read (`audience_rest.GuildSnapshot`) and applies the
audience events that came after it, one at a time, through the read's own strict parsers:

- a member added or updated is replaced by the payload's member (its full role list);
- a member removed leaves;
- a role created or updated takes the payload's permission bits;
- a role deleted leaves the role list, every member's roles and every channel's role
  overwrites at once, with no member or channel event needed;
- a channel created or updated is replaced by the payload's channel;
- a channel the bot cannot view arrives masked (its overwrites are not the real ones) and a
  read omits it, so it leaves with its threads and its facts are unknown;
- a room created or updated that the bot cannot view as the payload gives it leaves in the
  same way, as a read would leave it; a category is taken as it comes, since it decides no
  room's facts;
- a channel deleted leaves with its threads;
- a server update moves the owner (its other fields are not read).

A read omits every room the bot cannot view, and Discord tells the bot nothing more about a
room once it cannot view it. So the basis knows the bot (`own_id`), and an event that may
change which rooms the bot sees is `Unfoldable("own_view")`: the bot's own member added,
changed or removed, a role it holds or @everyone given other bits, a role it holds deleted,
or the owner moving to or from it. A room created or updated is `own_view` too when the bot
is missing from the members, and so is any role change then. Without `own_id` every event
that changes the basis is `own_view`, so nothing is folded at all.

What cannot be folded with certainty is `Unfoldable`, with a reason that is safe to log:
a payload a parser refuses, a member holding a role the basis lacks, a deleted role the
basis lacks, an owner who is not a member, another server's update, a change to what the
bot sees. Whoever folds must then stop trusting the basis until the next read.

Thread events are not folded: the bot only asks for a read on them (`AudienceSync.refresh`),
so a basis keeps the active threads of its read, less those of a deleted channel.

The sync (`audience_sync`) folds each event into the server's basis. When the read that
follows would open no stored room (`opens`), it writes at once what makes a stored room more
closed (`tighten`); otherwise it withdraws the whole server until that read. The shadow
(`audience_shadow`) folds the same events to check each read against them.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, NamedTuple

from daimon.adapters.discord.audience_rest import (
    GuildSnapshot,
    ReadFailed,
    channel_from_payload,
    id_from_payload,
    member_from_payload,
    member_id_from_payload,
    role_from_payload,
    rooms_from_snapshot,
)
from daimon.core.audience_facts import (
    _ROOMS,  # pyright: ignore[reportPrivateUsage]  # the room rule's own list of room types
    AudienceChannel,
    AudienceMember,
)
from daimon.core.channel_visibility import (
    DiscordMember,
    discord_base_permissions,
    discord_can_view,
)
from daimon.core.stores.audience_facts import StoredRoom

#: Every gateway event `fold` knows; it must cover `audience_sync.AUDIENCE_EVENTS`.
FOLDED_EVENTS = frozenset(
    {
        "GUILD_UPDATE",
        "GUILD_MEMBER_ADD",
        "GUILD_MEMBER_UPDATE",
        "GUILD_MEMBER_REMOVE",
        "GUILD_ROLE_CREATE",
        "GUILD_ROLE_UPDATE",
        "GUILD_ROLE_DELETE",
        "CHANNEL_CREATE",
        "CHANNEL_UPDATE",
        "CHANNEL_DELETE",
    }
)
_ROLE_OVERWRITE = 0
#: Discord's channel flag for a room the bot cannot view. The gateway still sends such a
#: room, with its overwrites masked to one entry that hides it from everyone; a read omits it.
_OBFUSCATED = 1 << 17
#: Why an event is not folded when it may change which rooms the bot itself sees.
OWN_VIEW = "own_view"


@dataclass(frozen=True)
class AudienceBasis:
    """A server's room-rule inputs: one REST read, with the events since folded in. Never
    changed in place: a fold returns a new basis, or this one when nothing moved."""

    guild_id: str
    owner_id: str
    role_permissions: Mapping[str, int]
    members: Mapping[str, AudienceMember]
    channels: Mapping[str, AudienceChannel]
    """Channels and active threads by id; only a thread has a `parent_id`."""
    own_id: str | None
    """The bot's own user id. None when it is not known: then no change is folded."""

    @classmethod
    def of(cls, snapshot: GuildSnapshot, *, own_id: str | None) -> AudienceBasis:
        return cls(
            snapshot.guild_id,
            snapshot.owner_id,
            dict(snapshot.role_permissions),
            {m.user_id: m for m in snapshot.members},
            {c.id: c for c in snapshot.channels},
            own_id,
        )

    def rooms(
        self,
        *,
        internal_role_ids: Collection[str],
        team_role_ids: Collection[str],
        team_room_ids: Collection[str],
    ) -> dict[str, StoredRoom]:
        """Each room's facts, exactly as a read with these inputs publishes them."""
        snapshot = GuildSnapshot(
            guild_id=self.guild_id,
            owner_id=self.owner_id,
            role_permissions=self.role_permissions,
            channels=tuple(self.channels.values()),
            members=tuple(self.members.values()),
            member_pages=0,
        )
        return rooms_from_snapshot(
            snapshot,
            internal_role_ids=tuple(internal_role_ids),
            team_role_ids=tuple(team_role_ids),
            team_room_ids=tuple(team_room_ids),
        )


@dataclass(frozen=True)
class Unfoldable:
    """An event the basis cannot take with certainty. `reason` is safe to log."""

    reason: str


class RoomRow(NamedTuple):
    """A known room as the store keeps it. A room with no row is unknown."""

    contained: bool
    narrow: bool
    team_by_mark: bool


_UNKNOWN = RoomRow(contained=True, narrow=True, team_by_mark=False)


def rows_of(rooms: Mapping[str, StoredRoom]) -> dict[str, RoomRow]:
    """The rows `publish_facts` writes for these rooms: an unknown room gets none."""
    return {
        room_id: RoomRow(room.facts.contained, room.facts.narrow, room.facts.team_by_mark)
        for room_id, room in rooms.items()
        if room.facts.known
    }


def more_open_facts(a: RoomRow | None, b: RoomRow | None) -> tuple[str, ...]:
    """The facts in which room state `a` lets more people in than `b`. No row is unknown:
    contained, narrow, never team by mark. A row is more open than none even when its
    facts match (`known`)."""
    if a is None:
        return ()
    other = _UNKNOWN if b is None else b
    opened = tuple(
        name
        for name, wider in (
            ("contained", other.contained and not a.contained),
            ("narrow", other.narrow and not a.narrow),
            ("team_by_mark", a.team_by_mark and not other.team_by_mark),
        )
        if wider
    )
    return opened or (("known",) if b is None else ())


def tighten(stored: Mapping[str, RoomRow], computed: Mapping[str, RoomRow]) -> dict[str, RoomRow]:
    """The rows after a write that may only close. Per room: contained = old or new, narrow
    = old or new, team by mark = old and new. A room the new facts leave unknown loses its
    row; a room with no row keeps none, since only a read may open it."""
    merged: dict[str, RoomRow] = {}
    for room_id, old in stored.items():
        new = computed.get(room_id)
        if new is not None:
            merged[room_id] = RoomRow(
                old.contained or new.contained,
                old.narrow or new.narrow,
                old.team_by_mark and new.team_by_mark,
            )
    return merged


def opens(stored: Mapping[str, RoomRow], computed: Mapping[str, RoomRow]) -> bool:
    """Whether a read that publishes `computed` would let more people into any room than
    `stored` does: a fact of a stored row is more open, or a room has no stored row."""
    return any(more_open_facts(row, stored.get(room_id)) for room_id, row in computed.items())


def fold(
    basis: AudienceBasis, event: str, data: Mapping[str, Any], *, now: datetime
) -> AudienceBasis | Unfoldable:
    """`basis` with one raw gateway event applied, or why it cannot be. Pure. `now` decides
    who is timed out, as it does for a read. The same `basis` comes back when the event
    changes none of its inputs (a nickname, a topic); without the bot's own id, any other
    event is `own_view`."""
    try:
        after = _fold(basis, event, data, now)
    except ReadFailed as err:
        return Unfoldable(err.reason)
    if basis.own_id is None and isinstance(after, AudienceBasis) and after is not basis:
        return Unfoldable(OWN_VIEW)  # what the bot sees cannot be known: nothing is folded
    return after


def _fold(
    basis: AudienceBasis, event: str, data: Mapping[str, Any], now: datetime
) -> AudienceBasis | Unfoldable:
    if event in ("GUILD_MEMBER_ADD", "GUILD_MEMBER_UPDATE"):
        return _member(basis, data, now)
    if event == "GUILD_MEMBER_REMOVE":
        return _member_left(basis, data)
    if event in ("GUILD_ROLE_CREATE", "GUILD_ROLE_UPDATE"):
        return _role(basis, data)
    if event == "GUILD_ROLE_DELETE":
        return _role_deleted(basis, data)
    if event in ("CHANNEL_CREATE", "CHANNEL_UPDATE"):
        return _channel(basis, data)
    if event == "CHANNEL_DELETE":
        return _channel_deleted(basis, data)
    if event == "GUILD_UPDATE":
        return _owner(basis, data)
    return Unfoldable("not_an_audience_event")


def _own(basis: AudienceBasis) -> AudienceMember | None:
    """The bot as a member of the basis, or None when the basis does not know it."""
    return None if basis.own_id is None else basis.members.get(basis.own_id)


def _bot_may_hold(basis: AudienceBasis, role_id: str) -> bool:
    """Whether the bot holds the role, or its roles are not known."""
    own = _own(basis)
    return own is None or role_id in own.role_ids


def _bot_can_view(basis: AudienceBasis, own: AudienceMember, channel: AudienceChannel) -> bool:
    """Discord's rule, the one the room facts apply to each person: whether the bot can
    view the channel with the overwrites the payload gives it."""
    bot = DiscordMember(
        own.user_id,
        own.role_ids - {basis.guild_id},
        is_owner=own.is_owner,
        timed_out=own.timed_out,
    )
    base = discord_base_permissions(
        bot, guild_id=basis.guild_id, role_permissions=basis.role_permissions
    )
    return discord_can_view(
        bot, guild_id=basis.guild_id, base_permissions=base, overwrites=channel.overwrites
    )


def _member(
    basis: AudienceBasis, data: Mapping[str, Any], now: datetime
) -> AudienceBasis | Unfoldable:
    member = member_from_payload(data, basis.role_permissions, owner_id=basis.owner_id, now=now)
    if basis.members.get(member.user_id) == member:
        return basis
    if member.user_id == basis.own_id:
        return Unfoldable(OWN_VIEW)  # the bot's roles or timeout moved, or it joined
    return replace(basis, members={**basis.members, member.user_id: member})


def _member_left(basis: AudienceBasis, data: Mapping[str, Any]) -> AudienceBasis | Unfoldable:
    user_id = member_id_from_payload(data)
    if user_id == basis.own_id:
        return Unfoldable(OWN_VIEW)
    if user_id not in basis.members:
        return basis
    if user_id == basis.owner_id:
        return Unfoldable("owner_not_a_member")
    return replace(basis, members={k: m for k, m in basis.members.items() if k != user_id})


def _role(basis: AudienceBasis, data: Mapping[str, Any]) -> AudienceBasis | Unfoldable:
    role_id, bits = role_from_payload(data.get("role"))
    if basis.role_permissions.get(role_id) == bits:
        return basis
    if role_id == basis.guild_id or _bot_may_hold(basis, role_id):
        return Unfoldable(OWN_VIEW)  # @everyone's bits, or a role the bot may hold
    return replace(basis, role_permissions={**basis.role_permissions, role_id: bits})


def _role_deleted(basis: AudienceBasis, data: Mapping[str, Any]) -> AudienceBasis | Unfoldable:
    role_id = id_from_payload(data.get("role_id"), "role_id")
    if role_id == basis.guild_id:
        return Unfoldable("everyone_role")
    if role_id not in basis.role_permissions:
        return Unfoldable("role_unknown")
    if _bot_may_hold(basis, role_id):
        return Unfoldable(OWN_VIEW)

    def names_role(channel: AudienceChannel) -> bool:
        return any(o.type == _ROLE_OVERWRITE and o.id == role_id for o in channel.overwrites)

    return replace(
        basis,
        role_permissions={k: v for k, v in basis.role_permissions.items() if k != role_id},
        members={
            k: replace(m, role_ids=m.role_ids - {role_id}) if role_id in m.role_ids else m
            for k, m in basis.members.items()
        },
        channels={
            k: replace(
                c,
                overwrites=tuple(
                    o for o in c.overwrites if not (o.type == _ROLE_OVERWRITE and o.id == role_id)
                ),
            )
            if names_role(c)
            else c
            for k, c in basis.channels.items()
        },
    )


def _channel(basis: AudienceBasis, data: Mapping[str, Any]) -> AudienceBasis | Unfoldable:
    flags: object = data.get("flags", 0)
    if isinstance(flags, bool) or not isinstance(flags, int):
        raise ReadFailed("channel_flags_missing")
    if flags & _OBFUSCATED:
        return _channel_deleted(basis, data)
    channel = channel_from_payload(data)
    if basis.channels.get(channel.id) == channel:
        return basis
    if channel.type in _ROOMS:
        own = _own(basis)
        if own is None:
            return Unfoldable(OWN_VIEW)
        if not _bot_can_view(basis, own, channel):
            return _channel_deleted(basis, data)  # as a read omits it, and a masked one leaves
    return replace(basis, channels={**basis.channels, channel.id: channel})


def _channel_deleted(basis: AudienceBasis, data: Mapping[str, Any]) -> AudienceBasis:
    channel_id = id_from_payload(data.get("id"), "channel_id")
    kept = {
        k: c for k, c in basis.channels.items() if channel_id not in (k, c.parent_id)
    }  # the channel and its threads
    if len(kept) == len(basis.channels):
        return basis
    return replace(basis, channels=kept)


def _owner(basis: AudienceBasis, data: Mapping[str, Any]) -> AudienceBasis | Unfoldable:
    if id_from_payload(data.get("id"), "guild_id") != basis.guild_id:
        return Unfoldable("guild_id_mismatch")
    owner_id = id_from_payload(data.get("owner_id"), "owner_id")
    if owner_id == basis.owner_id:
        return basis
    if basis.own_id in (owner_id, basis.owner_id):
        return Unfoldable(OWN_VIEW)  # an owner sees every room
    new_owner = basis.members.get(owner_id)
    if new_owner is None:
        return Unfoldable("owner_not_a_member")
    members = dict(basis.members)
    if (old_owner := members.get(basis.owner_id)) is not None:
        members[old_owner.user_id] = replace(old_owner, is_owner=False)
    members[owner_id] = replace(new_owner, is_owner=True)
    return replace(basis, owner_id=owner_id, members=members)
