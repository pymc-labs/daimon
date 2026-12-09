"""The copy's directory as the bot keeps it: who reads each room, mapped from one full read of
the server (`discord_directory`), and `StoreDirectory`, which counts, queues and writes each
set through a fake writer here (the store's side is `packages/data/tests/test_discord_directory.py`).
No test waits out a real timeout: a hung write meets a timeout of a few hundredths of a second.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import discord
import pytest
from daimon.adapters.discord import __main__ as bot_main
from daimon.adapters.discord.audience_directory import MainPublication
from daimon.adapters.discord.audience_rest import GuildSnapshot
from daimon.adapters.discord.directory_store import StoreDirectory
from daimon.core.audience_facts import ROOM_TYPES, AudienceChannel, AudienceMember
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordOverwrite,
)
from daimon.core.directory import (
    DirectMessage,
    DirectoryRoomReaders,
    Outcome,
    PlatformOrigin,
    Population,
    discord_directory,
)
from daimon.core.ids import RoomKey, TenantId, discord_room, person_identity
from daimon.core.stores.audience_facts import MainMark
from sqlalchemy.ext.asyncio import create_async_engine
from structlog.testing import capture_logs
from structlog.typing import EventDict

GUILD = "900"
READ_AT = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)
TENANT = TenantId(uuid.uuid4())
READ = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
#: ann and bo are people of the server, the bot is an app; staff is bo's role.
MEMBERS = (
    AudienceMember("1", frozenset()),
    AudienceMember("2", frozenset({"77"})),
    AudienceMember("3", frozenset(), is_bot=True),
)


def _deny(target: str, bits: int, kind: int = 0) -> DiscordOverwrite:
    return DiscordOverwrite(target, kind, 0, bits)


def _allow(target: str, bits: int, kind: int = 0) -> DiscordOverwrite:
    return DiscordOverwrite(target, kind, bits, 0)


def _readers(
    rooms: Mapping[RoomKey, DirectoryRoomReaders], room: str
) -> dict[str, datetime | None]:
    return {r.identity.key(): r.history_from for r in rooms[discord_room(GUILD, room)].readers}


def test_a_servers_read_maps_to_who_reads_each_room() -> None:
    """Everyone reads general: its population, never a list. staff is bo's alone; in news ann
    may view but not read the history, so hers starts at the read. An administrator reads
    every room. A direct chat lists its one person, and one with someone who left the server
    is not published. The bot is an app."""
    channels = (
        AudienceChannel("10", 0, "general"),
        AudienceChannel("11", 0, "staff", overwrites=(_deny(GUILD, READ), _allow("77", READ))),
        AudienceChannel("12", 5, "news", overwrites=(_deny("1", DISCORD_READ_HISTORY, kind=1),)),
    )
    directory = discord_directory(
        guild_id=GUILD,
        role_permissions={GUILD: READ, "77": 0, "88": DISCORD_ADMINISTRATOR},
        channels=channels,
        members=(*MEMBERS, AudienceMember("4", frozenset({"88"}))),
        direct_messages=(DirectMessage("50", "1"), DirectMessage("51", "99")),
        read_at=READ_AT,
    )
    rooms = {r.room_key: r for r in directory.rooms}
    ann, bo, admin = (person_identity("discord", GUILD, u).key() for u in ("1", "2", "4"))
    general = rooms[discord_room(GUILD, "10")]
    assert (general.readers, general.unlisted) == (
        frozenset(),
        frozenset({Population.WORKSPACE_FULL_MEMBERS}),
    )
    assert _readers(rooms, "11") == {bo: None, admin: None}
    assert _readers(rooms, "12") == {ann: READ_AT, bo: None, admin: None}
    assert (rooms[discord_room(GUILD, "50")].kind, _readers(rooms, "50")) == ("dm", {ann: None})
    assert discord_room(GUILD, "51") not in rooms, "a direct chat with someone not here"
    assert [r.room_key for r in directory.rooms] == sorted(rooms)
    origins = {p.identity.key(): p.origin for p in directory.people}
    assert origins[person_identity("discord", GUILD, "3").key()] == PlatformOrigin.APP
    assert all(person_identity("discord", GUILD, "3").key() not in _readers(rooms, r)
               for r in ("11", "12"))  # fmt: skip


def test_the_directory_never_publishes_a_room_for_a_thread() -> None:
    """Every channel type Discord has: a thread of any kind, and any other type that is not a
    room, is never a room; a public thread reads as its parent."""
    channels = tuple(
        AudienceChannel(str(100 + t.value), t.value, t.name) for t in discord.ChannelType
    )
    directory = discord_directory(
        guild_id=GUILD, role_permissions={GUILD: READ}, channels=channels, members=MEMBERS,
        direct_messages=(), read_at=READ_AT,
    )  # fmt: skip
    published = {int(r.room_key.rsplit(":", 1)[1]) - 100 for r in directory.rooms}
    threads = {t.value for t in discord.ChannelType if "thread" in t.name}
    assert threads and not published & threads
    assert published == ROOM_TYPES


@dataclass
class Writer:
    """The directory's store, faked: the switch, and each write's answer in turn (an
    exception raises, ``"hang"`` never returns); once they run out, written."""

    on: bool = True
    answers: list[Outcome | BaseException | str] = field(default_factory=list[Any])
    written: list[MainMark | None] = field(default_factory=list[MainMark | None])

    async def copies(self, tenant_id: TenantId) -> bool:
        return self.on

    async def write(self, publication: MainPublication) -> Outcome:
        answer = self.answers.pop(0) if self.answers else "written"
        if answer == "hang":
            await asyncio.Event().wait()
        if isinstance(answer, BaseException):
            raise answer
        self.written.append(publication.mark)
        return answer  # type: ignore[return-value]


SNAPSHOT = GuildSnapshot(GUILD, "1", {GUILD: READ}, (), MEMBERS, 1)


def publication(
    mark: MainMark | None = (1, 0), *, counted: bool = True, again: list[int] | None = None
) -> MainPublication:
    asked = again if again is not None else []
    return MainPublication(
        TENANT, SNAPSHOT, READ_AT, mark, 0, counted, again=lambda: asked.append(1)
    )


async def settled(directory: StoreDirectory) -> None:
    """Let the directory's tasks run to their end."""
    for _ in range(20):
        await asyncio.sleep(0)


@pytest.fixture
def logs() -> Iterator[list[EventDict]]:
    with capture_logs() as captured:
        yield captured


def lines(logs: list[EventDict]) -> list[tuple[str, str | None]]:
    return [
        (e["outcome"], e.get("err_type"))
        for e in logs
        if e["event"] == "discord.directory.publication"
    ]


async def test_counting_starts_with_demo_chat_on_and_never_stops() -> None:
    """Off, a set the bot published before counting is dropped and nothing starts. On, the
    workspace counts from then on and the bot is asked for a set counted from here; switched
    off again, it still counts, so main's mark stays honest."""
    writer, again = Writer(on=False), list[int]()
    directory = StoreDirectory(writer)
    directory.published(publication(None, counted=False, again=again))
    await settled(directory)
    assert (directory.counts(TENANT), again) == (False, [])
    writer.on = True
    directory.published(publication(None, counted=False, again=again))
    await settled(directory)
    assert (directory.counts(TENANT), again) == (True, [1])
    writer.on = False
    directory.published(publication(None, counted=False, again=again))
    await settled(directory)
    assert (directory.counts(TENANT), again) == (True, [1]), "counting goes on"
    assert writer.written == []


async def test_a_publication_with_no_mark_is_refused(logs: list[EventDict]) -> None:
    writer = Writer()
    directory = StoreDirectory(writer)
    directory.published(publication(None))
    await directory.drain()
    assert writer.written == []
    assert [e["event"] for e in logs] == ["discord.directory.no_mark"]


async def test_a_failed_or_hung_write_is_kept_until_a_tick_writes_the_newest(
    logs: list[EventDict],
) -> None:
    """A write that fails keeps its set; one that hangs meets the write timeout. Neither is
    tried again until the bot's next maintenance pass, and a newer set takes the place of the
    one waiting. Each attempt is one line, naming a failure by its class alone."""
    writer = Writer(answers=[RuntimeError("a private detail"), "hang"])
    directory = StoreDirectory(writer, write_timeout_s=0.05)
    directory.published(publication((1, 0)))
    await settled(directory)
    directory.published(publication((2, 0)))
    await settled(directory)
    assert writer.written == [] and lines(logs) == [("failed", "RuntimeError")]
    directory.tick()
    await asyncio.sleep(0.1)  # past the write's own timeout
    assert writer.written == [] and lines(logs)[1:] == [("failed", "TimeoutError")]
    directory.tick()
    await directory.drain()
    assert writer.written == [(2, 0)] and lines(logs)[2:] == [("written", None)]
    assert "a private detail" not in str(logs)


async def test_a_set_written_while_demo_chat_is_off_is_dropped_and_the_next_one_lands(
    logs: list[EventDict],
) -> None:
    writer = Writer(answers=["off"])
    directory = StoreDirectory(writer)
    directory.published(publication((1, 0)))
    await directory.drain()
    directory.tick()
    await directory.drain()
    assert writer.written == [(1, 0)] and lines(logs) == [("off", None)], "not tried again"
    directory.published(publication((2, 0)))
    await directory.drain()
    assert writer.written[-1] == (2, 0) and lines(logs)[-1] == ("written", None)


async def test_shutdown_writes_what_waits_and_cuts_off_a_hung_write(
    logs: list[EventDict],
) -> None:
    writer = Writer(answers=["written", "hang"])
    directory = StoreDirectory(writer, write_timeout_s=0.05)
    directory.published(publication((1, 0)))
    await directory.drain()
    assert writer.written == [(1, 0)]
    directory.published(publication((2, 0)))
    await directory.drain()
    assert lines(logs)[-1] in {("failed", "TimeoutError"), ("failed", "CancelledError")}


@pytest.mark.parametrize("closing", ["closes", "fails to close"])
async def test_shutdown_drains_both_users_of_the_store_engine_before_closing_it(
    monkeypatch: pytest.MonkeyPatch, closing: str
) -> None:
    """After the gateway closes: the mark writer writes what it holds, the directory's writes
    are waited for, then the engine is closed; a mark writer that fails to close stops
    neither."""
    order: list[str] = []

    class Store:
        async def dispose(self) -> None:
            order.append("engine")

    async def opened(settings: object, main: object) -> object:
        return Store()

    async def close(self: object) -> None:
        order.append("marks")
        if closing == "fails to close":
            raise RuntimeError("down")

    async def drain(self: object) -> None:
        order.append("directory")

    monkeypatch.setattr(bot_main, "open_data_store", opened)
    monkeypatch.setattr(bot_main.DataChanges, "close", close)
    monkeypatch.setattr(bot_main.StoreDirectory, "drain", drain)
    main = create_async_engine("postgresql+asyncpg://u:p@localhost/m")
    runtime = type("Runtime", (), {"sessionmaker": type("S", (), {"kw": {"bind": main}})()})()
    try:
        async with bot_main._data_changes(object(), runtime) as users:  # type: ignore[arg-type]  # pyright: ignore[reportPrivateUsage]
            assert users is not None and isinstance(users[1], StoreDirectory)
    except RuntimeError:
        assert closing == "fails to close"
    finally:
        await main.dispose()
    assert order == ["marks", "directory", "engine"]
