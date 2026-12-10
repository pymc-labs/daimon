"""Changing how a server's words are matched (`daimon.data.sources.word_handling`): the rewrite
in batches, search between them, a run that stops and is run again, a newer command, and a
chunk written while the handling changes."""

from __future__ import annotations

import asyncio
import uuid

import pytest
from daimon.core.audience import AccessExpr, room_holder
from daimon.core.ids import RecordId
from daimon.data.sources import word_handling, words
from daimon.data.sources.status import ServerSource
from daimon.data.sources.word_handling import (
    Hook,
    WordHandling,
    WordHandlingStopped,
    change_word_handling,
)
from daimon.data.store import CHAT_WINDOW, RecordIn, write_record
from daimon.testing.data_search import search_text
from daimon.testing.data_world import DAY, World
from daimon.testing.world import WORLD
from sqlalchemy import text

GUILD = "500"
OPEN = room_holder(WORLD.general)
PLAIN, STEMMED = WordHandling.PLAIN, WordHandling.STEMMED


class Stopped(Exception):
    """The process ends at a named point."""


@pytest.fixture(autouse=True)
def server(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """``world``'s source stands for the Discord server ``GUILD``: the command finds a
    server's source as `daimon sources` does (`find_source`), which its own tests cover."""

    async def find_source(store: object, tenant: object, guild: str) -> ServerSource | None:
        del store, tenant
        return ServerSource(id=world.source_id, publication="published") if guild == GUILD else None

    monkeypatch.setattr(word_handling, "find_source", find_source)


async def served(world: World, days: int) -> None:
    """``days`` days whose one chunk says "deployed", stored stemmed."""
    for n in range(days):
        await world.write(AccessExpr.of([OPEN]), title=f"day {n}", chunks=("we deployed it",))


async def found(world: World, query: str) -> int:
    """How many days a reader of the room finds by ``query``."""
    async with world.engine.connect() as conn, conn.begin():
        return len(await search_text(conn, world.tenant_id, {OPEN}, query, limit=20))


async def change(
    world: World, handling: WordHandling, hook: Hook | None = None
) -> tuple[list[str], str]:
    """The command's answer and what it said before it started."""
    said: list[str] = []
    store, tenant = world.engine, world.tenant_id
    if hook is None:
        done = await change_word_handling(store, tenant, GUILD, handling, say=said.append)
    else:
        done = await change_word_handling(
            store, tenant, GUILD, handling, say=said.append, hook=hook
        )
    [before] = said
    return done, before


async def test_changing_the_handling_rewrites_in_batches_and_search_stays_right_between_them(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Five stemmed days made plain two at a time: between batches "deploy" finds only the
    days still stemmed, and "deployed" finds every day. The command stops after its first batch;
    run again it rewrites the rest and says so. A day written after matches as written too."""
    await served(world, 5)
    monkeypatch.setattr(word_handling, "BATCH", 2)
    between: list[tuple[int, int]] = []

    async def stop_after_one(point: str) -> None:
        if point == "word_handling:batch":
            between.append((await found(world, "deploy"), await found(world, "deployed")))
            raise Stopped

    with pytest.raises(Stopped):
        await change(world, PLAIN, hook=stop_after_one)
    assert between == [(3, 5)]

    async def watch(point: str) -> None:
        if point == "word_handling:batch":
            between.append((await found(world, "deploy"), await found(world, "deployed")))

    assert await change(world, PLAIN, hook=watch) == (
        words.word_handling_done(GUILD, PLAIN, 3),
        words.word_handling_will(GUILD, PLAIN, 3),
    )
    assert between == [(3, 5), (1, 5), (0, 5)]
    await world.write(AccessExpr.of([OPEN]), chunks=("deployed later",))
    assert (await found(world, "deploy"), await found(world, "deployed")) == (0, 6)


@pytest.mark.parametrize("newer", [STEMMED, PLAIN])
async def test_a_superseded_word_handling_command_stops_and_does_not_report_done(
    world: World, monkeypatch: pytest.MonkeyPatch, newer: WordHandling
) -> None:
    """A command making four days plain has rewritten one batch of two when another command
    starts, making them stemmed again or plain too, and finishes. The first stops at its next
    batch, writes nothing more and says it was replaced, as an error, so the command line ends
    in failure. The newer one finishes and its choice holds."""
    await served(world, 4)
    monkeypatch.setattr(word_handling, "BATCH", 2)
    answers: list[tuple[list[str], str]] = []

    async def overtaken(point: str) -> None:
        if point == "word_handling:batch" and not answers:
            answers.append(await change(world, newer))

    with pytest.raises(WordHandlingStopped) as stopped:
        await change(world, PLAIN, hook=overtaken)
    assert str(stopped.value) == words.word_handling_stopped(GUILD)
    assert answers == [
        (words.word_handling_done(GUILD, newer, 2), words.word_handling_will(GUILD, newer, 2))
    ]
    assert await found(world, "deploy") == (4 if newer is STEMMED else 0)


async def test_a_day_written_while_the_handling_changes_takes_the_new_one(world: World) -> None:
    """A day's write has read the source's handling, stemmed, and not yet committed when the
    handling becomes plain. The change waits for the write, then rewrites its chunk too: no
    chunk is left with the handling the source no longer names."""
    await served(world, 1)
    record = RecordIn(
        id=RecordId(uuid.uuid4()),
        tenant_id=world.tenant_id,
        source_id=world.source_id,
        kind=CHAT_WINDOW,
        expr=AccessExpr.of([OPEN]),
        title="late",
        payload={"room": "general"},
        chunks=("deployed meanwhile",),
        occurred_at=DAY,
    )
    async with world.engine.connect() as writer:
        await writer.begin()
        await write_record(writer, record)
        changing = asyncio.create_task(change(world, PLAIN))
        while not changing.done() and not await waits_on_the_source(world):
            await asyncio.sleep(0.01)
        await writer.commit()
    assert (await changing)[0] == words.word_handling_done(GUILD, PLAIN, 2)
    assert await found(world, "deploy") == 0


async def waits_on_the_source(world: World) -> bool:
    """Whether a session waits for a lock on a row of the sources table."""
    async with world.owner.connect() as conn:
        waiting = await conn.execute(
            text(
                "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype IN "
                "('tuple', 'transactionid')"
            )
        )
        return bool(waiting.scalar())
