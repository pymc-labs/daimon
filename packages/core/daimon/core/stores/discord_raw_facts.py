"""Store for what Discord itself states about a server: roles, channels, overwrites, members.

These raw facts are what `daimon.core.spaces.decide` reads to work out who may read a room,
by Discord's own rule. They belong to a `DiscordAudienceState` generation: the writer replaces
the whole set with `replace_raw_facts` in the same transaction as `publish_facts`, passing the
generation it returned, and may then apply Discord's single changes (`put_members`,
`drop_members`, `put_channels`, `drop_channels`, `put_roles`, `drop_roles`) until the next
whole set. A writer that lost a single change marks the set stale (`stale_raw_facts`).
A reader trusts them only while the state is complete, fresh, and of the same
generation (`StoredRawFacts.usable`); anything else reads as stale, and stale is no Space.

Every writer runs in the caller's session and transaction, and each commits whole. The read
opens its own read-only REPEATABLE READ transaction, so it sees one moment of every table and
of the audience state, whatever writes commit while it reads.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Final, Literal

from daimon.core._models import (
    DiscordAudienceState,
    DiscordChannelFacts,
    DiscordGuildFacts,
    DiscordMemberFacts,
    DiscordOverwriteFacts,
    DiscordRoleFacts,
)
from sqlalchemy import cast, delete, func, select, update
from sqlalchemy.dialects.postgresql import ARRAY, insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.types import Text

_BATCH: Final = 1000

ROLE: Final = 0
"""An overwrite's `target_type` for a role, as Discord numbers it."""
MEMBER: Final = 1
"""An overwrite's `target_type` for a member."""


@dataclass(frozen=True)
class Overwrite:
    """One permission overwrite on a channel, as Discord states it."""

    target_type: Literal[0, 1]
    target_id: str
    allow: int
    deny: int


@dataclass(frozen=True)
class Channel:
    """A channel, category or thread: Discord's channel type, its parent, its overwrites."""

    id: str
    type: int
    parent_id: str | None = None
    name: str = ""
    overwrites: tuple[Overwrite, ...] = ()


@dataclass(frozen=True)
class Member:
    """A server member: their role ids, whether a bot, and until when they are timed out."""

    id: str
    role_ids: tuple[str, ...]
    is_bot: bool = False
    timed_out_until: datetime | None = None


@dataclass(frozen=True)
class RawFacts:
    """A server's raw facts, as Discord states them."""

    guild_id: str
    owner_id: str
    roles: dict[str, int] = field(default_factory=dict[str, int])
    """Role id to its permission bits (the @everyone role's id is the server's)."""
    channels: tuple[Channel, ...] = ()
    members: tuple[Member, ...] = ()


@dataclass(frozen=True)
class StoredRawFacts:
    """A server's raw facts as read back, with the generation they were written for and the
    server's audience state at the read."""

    facts: RawFacts
    generation: int
    complete: bool
    fresh_until: datetime | None
    state_generation: int | None

    def usable(self, now: datetime) -> bool:
        """Complete, fresh at `now`, and written for the state's current generation."""
        return (
            self.complete
            and self.fresh_until is not None
            and self.fresh_until > now
            and self.state_generation == self.generation
        )

    def snapshot(self, now: datetime) -> dict[str, Any]:
        """The part of `daimon.core.spaces`' facts snapshot these facts give: `now`, `state`,
        `guild`, `roles`, `rooms` and `members`. Facts that are not `usable` read as
        incomplete, so the resolver opens nothing from them."""
        facts = self.facts
        return {
            "now": now.isoformat(),
            "state": {
                "complete": self.usable(now),
                "fresh_until": None if self.fresh_until is None else self.fresh_until.isoformat(),
            },
            "guild": {"id": facts.guild_id, "owner": facts.owner_id},
            "roles": dict(facts.roles),
            "rooms": [
                {
                    "id": c.id,
                    "type": c.type,
                    "parent": c.parent_id,
                    "overwrites": [
                        [o.target_type, o.target_id, o.allow, o.deny] for o in c.overwrites
                    ],
                }
                for c in facts.channels
            ],
            "members": [
                {
                    "id": m.id,
                    "roles": list(m.role_ids),
                    "bot": m.is_bot,
                    "timed_out_until": (
                        None if m.timed_out_until is None else m.timed_out_until.isoformat()
                    ),
                }
                for m in facts.members
            ],
        }


async def _insert(session: AsyncSession, model: type[Any], rows: Sequence[dict[str, Any]]) -> None:
    for start in range(0, len(rows), _BATCH):
        await session.execute(insert(model), rows[start : start + _BATCH])


def _channel_rows(tenant_id: uuid.UUID, channels: Iterable[Channel]) -> list[dict[str, Any]]:
    return [
        {
            "tenant_id": tenant_id,
            "channel_id": c.id,
            "type": c.type,
            "parent_id": c.parent_id,
            "name": c.name,
        }
        for c in channels
    ]


def _overwrite_rows(tenant_id: uuid.UUID, channels: Iterable[Channel]) -> list[dict[str, Any]]:
    return [
        {
            "tenant_id": tenant_id,
            "channel_id": c.id,
            "target_type": o.target_type,
            "target_id": o.target_id,
            "allow": o.allow,
            "deny": o.deny,
        }
        for c in channels
        for o in c.overwrites
    ]


def _member_rows(tenant_id: uuid.UUID, members: Iterable[Member]) -> list[dict[str, Any]]:
    return [
        {
            "tenant_id": tenant_id,
            "user_id": m.id,
            "role_ids": list(m.role_ids),
            "is_bot": m.is_bot,
            "timed_out_until": m.timed_out_until,
        }
        for m in members
    ]


async def replace_raw_facts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    facts: RawFacts,
    generation: int,
    now: datetime,
) -> None:
    """Replace the server's raw facts with a whole set, for `generation` (the one
    `publish_facts` just returned, in this same transaction)."""
    for model in (DiscordMemberFacts, DiscordChannelFacts, DiscordRoleFacts):
        await session.execute(delete(model).where(model.tenant_id == tenant_id))
    guild = insert(DiscordGuildFacts).values(
        tenant_id=tenant_id,
        guild_id=facts.guild_id,
        owner_id=facts.owner_id,
        generation=generation,
        written_at=now,
    )
    await session.execute(
        guild.on_conflict_do_update(
            index_elements=[DiscordGuildFacts.tenant_id],
            set_={
                "guild_id": guild.excluded.guild_id,
                "owner_id": guild.excluded.owner_id,
                "generation": guild.excluded.generation,
                "written_at": guild.excluded.written_at,
            },
        )
    )
    await _insert(
        session,
        DiscordRoleFacts,
        [
            {"tenant_id": tenant_id, "role_id": role, "permissions": bits}
            for role, bits in facts.roles.items()
        ],
    )
    await _insert(session, DiscordChannelFacts, _channel_rows(tenant_id, facts.channels))
    await _insert(session, DiscordOverwriteFacts, _overwrite_rows(tenant_id, facts.channels))
    await _insert(session, DiscordMemberFacts, _member_rows(tenant_id, facts.members))


async def stale_raw_facts(session: AsyncSession, *, tenant_id: uuid.UUID, generation: int) -> bool:
    """Make the server's raw facts read as stale until the next whole set, unless a newer
    whole set replaced the one written for `generation` meanwhile: for a writer that lost a
    single change, so facts it knows are behind are never trusted. They stay stale whatever
    renews the audience state, since no state generation is 0. Whether they were marked."""
    done = await session.execute(
        update(DiscordGuildFacts)
        .where(DiscordGuildFacts.tenant_id == tenant_id)
        .where(DiscordGuildFacts.generation == generation)
        .values(generation=0)
        .returning(DiscordGuildFacts.tenant_id)
    )
    return done.first() is not None


async def put_members(
    session: AsyncSession, *, tenant_id: uuid.UUID, members: Collection[Member]
) -> None:
    """Add or update members, as Discord reports a join or a change of roles or time-out."""
    rows = _member_rows(tenant_id, members)
    for start in range(0, len(rows), _BATCH):
        new = insert(DiscordMemberFacts).values(rows[start : start + _BATCH])
        await session.execute(
            new.on_conflict_do_update(
                index_elements=[DiscordMemberFacts.tenant_id, DiscordMemberFacts.user_id],
                set_={
                    "role_ids": new.excluded.role_ids,
                    "is_bot": new.excluded.is_bot,
                    "timed_out_until": new.excluded.timed_out_until,
                },
            )
        )


async def drop_members(
    session: AsyncSession, *, tenant_id: uuid.UUID, user_ids: Collection[str]
) -> int:
    """Remove members who left the server. A member overwrite naming them stays, as on
    Discord. How many rows went."""
    if not user_ids:
        return 0
    done = await session.execute(
        delete(DiscordMemberFacts)
        .where(DiscordMemberFacts.tenant_id == tenant_id)
        .where(DiscordMemberFacts.user_id.in_(list(user_ids)))
        .returning(DiscordMemberFacts.user_id)
    )
    return len(done.all())


async def put_channels(
    session: AsyncSession, *, tenant_id: uuid.UUID, channels: Collection[Channel]
) -> None:
    """Add or update channels, each with its whole set of overwrites."""
    if not channels:
        return
    rows = _channel_rows(tenant_id, channels)
    for start in range(0, len(rows), _BATCH):
        new = insert(DiscordChannelFacts).values(rows[start : start + _BATCH])
        await session.execute(
            new.on_conflict_do_update(
                index_elements=[DiscordChannelFacts.tenant_id, DiscordChannelFacts.channel_id],
                set_={
                    "type": new.excluded.type,
                    "parent_id": new.excluded.parent_id,
                    "name": new.excluded.name,
                },
            )
        )
    await session.execute(
        delete(DiscordOverwriteFacts)
        .where(DiscordOverwriteFacts.tenant_id == tenant_id)
        .where(DiscordOverwriteFacts.channel_id.in_([c.id for c in channels]))
    )
    await _insert(session, DiscordOverwriteFacts, _overwrite_rows(tenant_id, channels))


async def drop_channels(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_ids: Collection[str]
) -> int:
    """Remove deleted channels and their overwrites. How many channels went."""
    if not channel_ids:
        return 0
    done = await session.execute(
        delete(DiscordChannelFacts)
        .where(DiscordChannelFacts.tenant_id == tenant_id)
        .where(DiscordChannelFacts.channel_id.in_(list(channel_ids)))
        .returning(DiscordChannelFacts.channel_id)
    )
    return len(done.all())


async def put_roles(session: AsyncSession, *, tenant_id: uuid.UUID, roles: dict[str, int]) -> None:
    """Add or update roles' permission bits."""
    if not roles:
        return
    new = insert(DiscordRoleFacts).values(
        [{"tenant_id": tenant_id, "role_id": r, "permissions": bits} for r, bits in roles.items()]
    )
    await session.execute(
        new.on_conflict_do_update(
            index_elements=[DiscordRoleFacts.tenant_id, DiscordRoleFacts.role_id],
            set_={"permissions": new.excluded.permissions},
        )
    )


async def drop_roles(
    session: AsyncSession, *, tenant_id: uuid.UUID, role_ids: Collection[str]
) -> int:
    """Remove deleted roles, the role overwrites that named them, and the roles from every
    member who held them. How many roles went."""
    if not role_ids:
        return 0
    ids = list(role_ids)
    kept: Any = DiscordMemberFacts.role_ids
    for role in ids:
        kept = func.array_remove(kept, role, type_=ARRAY(Text))
    await session.execute(
        update(DiscordMemberFacts)
        .where(DiscordMemberFacts.tenant_id == tenant_id)
        .where(DiscordMemberFacts.role_ids.overlap(cast(ids, ARRAY(Text))))
        .values(role_ids=kept)
    )
    await session.execute(
        delete(DiscordOverwriteFacts)
        .where(DiscordOverwriteFacts.tenant_id == tenant_id)
        .where(DiscordOverwriteFacts.target_type == ROLE)
        .where(DiscordOverwriteFacts.target_id.in_(ids))
    )
    done = await session.execute(
        delete(DiscordRoleFacts)
        .where(DiscordRoleFacts.tenant_id == tenant_id)
        .where(DiscordRoleFacts.role_id.in_(ids))
        .returning(DiscordRoleFacts.role_id)
    )
    return len(done.all())


async def read_raw_facts(
    sessions: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID
) -> StoredRawFacts | None:
    """The server's raw facts with its audience state, or None when none were written.

    Read in one read-only REPEATABLE READ transaction of its own: every table and the
    state as of one moment, so a write committed between two of its reads is never mixed in.
    """
    async with sessions() as session:
        await session.connection(
            execution_options={"isolation_level": "REPEATABLE READ", "postgresql_readonly": True}
        )
        return await raw_facts_in(session, tenant_id)


async def _members(session: AsyncSession, tenant_id: uuid.UUID) -> tuple[Member, ...]:
    return tuple(
        Member(m.user_id, tuple(m.role_ids), m.is_bot, m.timed_out_until)
        for m in (
            await session.execute(
                select(DiscordMemberFacts)
                .where(DiscordMemberFacts.tenant_id == tenant_id)
                .order_by(DiscordMemberFacts.user_id)
            )
        ).scalars()
    )


async def raw_facts_in(session: AsyncSession, tenant_id: uuid.UUID) -> StoredRawFacts | None:
    """`read_raw_facts` in the caller's open transaction, for a reader that takes its own
    snapshot of these facts and others (`daimon.core.place_decision`)."""
    guild = await session.get(DiscordGuildFacts, tenant_id, populate_existing=True)
    if guild is None:
        return None
    state = await session.get(DiscordAudienceState, tenant_id, populate_existing=True)
    roles = await session.execute(
        select(DiscordRoleFacts.role_id, DiscordRoleFacts.permissions).where(
            DiscordRoleFacts.tenant_id == tenant_id
        )
    )
    overwrites: dict[str, list[Overwrite]] = {}
    for o in (
        await session.execute(
            select(DiscordOverwriteFacts)
            .where(DiscordOverwriteFacts.tenant_id == tenant_id)
            .order_by(
                DiscordOverwriteFacts.channel_id,
                DiscordOverwriteFacts.target_type,
                DiscordOverwriteFacts.target_id,
            )
        )
    ).scalars():
        kind: Literal[0, 1] = MEMBER if o.target_type == MEMBER else ROLE
        overwrites.setdefault(o.channel_id, []).append(
            Overwrite(kind, o.target_id, o.allow, o.deny)
        )
    channels = tuple(
        Channel(c.channel_id, c.type, c.parent_id, c.name, tuple(overwrites.get(c.channel_id, ())))
        for c in (
            await session.execute(
                select(DiscordChannelFacts)
                .where(DiscordChannelFacts.tenant_id == tenant_id)
                .order_by(DiscordChannelFacts.channel_id)
            )
        ).scalars()
    )
    members = await _members(session, tenant_id)
    return StoredRawFacts(
        RawFacts(guild.guild_id, guild.owner_id, dict(roles.tuples().all()), channels, members),
        generation=guild.generation,
        complete=state is not None and state.complete,
        fresh_until=None if state is None else state.fresh_until,
        state_generation=None if state is None else state.generation,
    )
