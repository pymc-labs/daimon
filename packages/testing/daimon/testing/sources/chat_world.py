"""The made-up chat world the data tests share: the test world's directory published for a
store workspace, and a run of the chat connector over the made-up source.

The people and rooms are the test world's (`daimon.testing.world.WORLD`): each room lists the
world's readers, with the world's late joiner, and is open to the world's population where it
has one. The world's origins and populations are converted to the directory's here. The
directory holds only the whole-workspace population so far, so a room the world opens to
anyone is published as open to the whole workspace: it reaches no one outside it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType

from daimon.core.directory import (
    DEFAULT_TTL,
    DirectoryRoomReaders,
    Freshness,
    PersonFacts,
    PlatformOrigin,
    Population,
    Reader,
    ReaderVia,
    directory_generation,
    publish_people,
    publish_room,
    publish_workspace,
    reach,
)
from daimon.core.ids import IdentityRef, RoomKey, person_identity
from daimon.data.connectors.chat import ChatWindows
from daimon.data.engine.run import Counts, run_source
from daimon.data.store import (
    CHUNKS_VIEW,
    RECORDS_VIEW,
    Epochs,
    Visible,
    content_epoch,
    open_read,
    stale_reads,
    visible_to,
)
from daimon.testing.data_world import World
from daimon.testing.sources.made_up_chat import MadeUpChat, MadeUpRoom
from daimon.testing.world import WORLD, Origin
from daimon.testing.world import Population as WorldPopulation
from sqlalchemy import Text, literal_column, select, text

NOW = datetime(2026, 12, 8, 9, 0, tzinfo=UTC)
"""The tests' clock: a Tuesday morning, after the days the tests talk on."""

ORIGINS: Mapping[Origin, PlatformOrigin] = MappingProxyType(
    {"home": PlatformOrigin.HOME, "unknown": PlatformOrigin.UNKNOWN}
)
POPULATIONS: Mapping[WorldPopulation, Population] = MappingProxyType(
    {
        "workspace_full_members": Population.WORKSPACE_FULL_MEMBERS,
        "anyone": Population.WORKSPACE_FULL_MEMBERS,
    }
)


def at(day: int, hour: int = 10) -> datetime:
    """A time on a day of December 2026, UTC."""
    return datetime(2026, 12, day, hour, 0, tzinfo=UTC)


def person(login: str) -> IdentityRef:
    """A person of the world, by login, as the directory names them."""
    return WORLD.did(login)


NOBODY = person_identity("discord", WORLD.guild, "4242")
"""Someone the world's server does not hold: no room lists them, the directory knows nothing
of them."""


@dataclass(frozen=True, slots=True)
class Publication:
    """One publication of the world's directory. ``readers`` replaces a room's listed logins,
    ``unlisted`` its populations and ``history_from`` its late joiners; a room not named
    keeps the world's (a room the world does not have lists no one)."""

    now: datetime = NOW
    fresh_for: timedelta = DEFAULT_TTL
    ttl: timedelta = DEFAULT_TTL
    readers: Mapping[RoomKey, tuple[str, ...]] = MappingProxyType({})
    unlisted: Mapping[RoomKey, frozenset[Population]] = MappingProxyType({})
    history_from: Mapping[RoomKey, Mapping[str, datetime]] = MappingProxyType({})

    @property
    def freshness(self) -> Freshness:
        return Freshness(self.now, self.now + self.fresh_for)

    def answer(self, room: MadeUpRoom) -> DirectoryRoomReaders:
        """What the platform answers for ``room``."""
        world = WORLD.rooms.get(room.key)
        logins = self.readers.get(room.key, world.readers if world else ())
        late = self.history_from.get(room.key, world.history_from if world else {})
        listed = frozenset(
            Reader(person(login), PlatformOrigin.HOME, ReaderVia.MEMBER, late.get(login))
            for login in logins
        )
        unlisted = self.unlisted.get(room.key)
        if unlisted is None:
            open_to = WORLD.unlisted.get(room.key)
            unlisted = frozenset[Population]() if open_to is None else {POPULATIONS[open_to]}
        return DirectoryRoomReaders(
            room.key, room.kind, listed, frozenset(unlisted), self.freshness, room.name
        )


def people(fresh: Freshness) -> list[PersonFacts]:
    """The world's people, each with their origin."""
    return [
        PersonFacts(WORLD.did(login), ORIGINS[p.origin], fresh, login)
        for login, p in WORLD.people.items()
    ]


async def publish(world: World, chat: MadeUpChat, how: Publication | None = None) -> None:
    """Publish the workspace and the world's people, then each room of ``chat``, as the
    store's login."""
    how = how or Publication()
    async with world.engine.begin() as conn:
        await publish_workspace(conn, world.tenant_id, WORLD.discord_name, now=how.now, ttl=how.ttl)
        await publish_people(conn, world.tenant_id, people(how.freshness), now=how.now, ttl=how.ttl)
    await publish_rooms(world, chat, how)


async def publish_rooms(world: World, chat: MadeUpChat, how: Publication | None = None) -> None:
    """Publish each room of ``chat`` again, and nothing about the people."""
    how = how or Publication()
    async with world.engine.begin() as conn:
        for room in chat.rooms_by_key.values():
            await publish_room(conn, world.tenant_id, how.answer(room), now=how.now, ttl=how.ttl)


async def run(world: World, chat: MadeUpChat, now: datetime = NOW) -> Counts:
    """One run of the made-up chat at ``now``: the source answers complete up to then."""
    chat.answered_at = now
    return await run_source(
        world.engine, world.tenant_id, world.source_id, ChatWindows(chat), now=now
    )


_READ = (
    select(literal_column("r.title", Text), literal_column("c.text", Text))
    .select_from(text(f"{RECORDS_VIEW} r JOIN {CHUNKS_VIEW} c ON c.record_id = r.id"))
    .order_by(text("r.title, c.ord"))
)


async def epochs(world: World) -> Epochs:
    """The workspace's content epoch and directory generation now."""
    async with world.engine.begin() as conn:
        content = await content_epoch(conn, world.tenant_id)
        return Epochs(content, await directory_generation(conn, world.tenant_id))


@dataclass(frozen=True, slots=True)
class Audience:
    """What one person may read, worked out from the directory: the store's expressions their
    rooms allow, the epochs taken before the directory was read, and how long the answers it
    came from hold (None: no answer gave a key)."""

    epochs: Epochs
    visible: list[Visible]
    valid_for: timedelta | None


async def audience_of(world: World, who: IdentityRef, *, now: datetime = NOW) -> Audience:
    """The rooms the directory says ``who`` reads at ``now``, as the store's expressions."""
    taken = await epochs(world)
    async with world.engine.begin() as conn:
        found = await reach(conn, world.tenant_id, who, now=now)
        visible = await visible_to(conn, world.tenant_id, found.held)
    return Audience(taken, visible, None if found.until is None else found.until - now)


async def read_with(world: World, audience: Audience) -> list[tuple[str, str]]:
    """The titles and texts ``audience`` reads, through the store's read entry. Raises
    ``StaleRead`` when the content or the directory moved since the audience was worked out."""
    async with stale_reads(), world.engine.begin() as conn:
        await open_read(
            conn,
            tenant_id=world.tenant_id,
            visible=audience.visible,
            epochs=audience.epochs,
            valid_for=audience.valid_for,
        )
        return list((await conn.execute(_READ)).tuples().all())


async def read_as(world: World, who: IdentityRef, *, now: datetime = NOW) -> list[tuple[str, str]]:
    """The titles and texts ``who`` reads at ``now``: the rooms the directory says they read,
    and a read under a context that carries the epochs taken before the directory was read."""
    return await read_with(world, await audience_of(world, who, now=now))
