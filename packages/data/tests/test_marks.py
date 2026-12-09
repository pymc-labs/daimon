"""The chat process's mark writer against the real store (`daimon.data.marks`): which sources
it marks, its order against the worker's day commit and a room that opens, a thread's key, a
busy pool and a writer killed mid-write. Each lock test uses two connections and a lock wait
of 0.1 s. Its order against `publish` is in `test_copy_store.py`; the buffer, retries and
shutdown are `packages/adapters/discord/tests/test_data_changes.py`."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta

import pytest
import pytest_asyncio
from daimon.adapters.discord.data_changes import DataChanges, MarksConfig
from daimon.core.audience import room_holder, scope
from daimon.data.connectors.discord.wire import snowflake_at
from daimon.data.copy import PausePoint, publish
from daimon.data.marks import MarkIn, hold_work, write_marks
from daimon.data.store import RECORDS_VIEW, current_epochs, open_read, visible_to
from daimon.testing.copy_env import (
    SETTINGS,
    CopyEnv,
    Hold,
    Killed,
    add_copy_source,
    make_copy_env,
)
from daimon.testing.copy_world import GUILD, Room
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from structlog.testing import capture_logs

TODAY = date.today()
D1, D2 = TODAY - timedelta(days=5), TODAY - timedelta(days=4)
#: A lock wait short enough that a test never waits long for a lock it must not get.
SHORT_MS = 100


@pytest_asyncio.fixture
async def env(app: AsyncEngine, owner: AsyncEngine) -> CopyEnv:
    return await make_copy_env(app, owner)


def channel(env: CopyEnv, name: str, *days: date) -> Room:
    room = env.world.channel(name)
    room.created = D1
    for day in days:
        env.world.post(room, day, f"{name} on {day}")
    return room


def title(room: Room, day: date) -> str:
    return f"{room.key} {day.isoformat()}"


async def titles(env: CopyEnv, rooms: Sequence[Room]) -> list[str]:
    """The day titles a reader holding `rooms` reads, through the reader role."""
    held = {room_holder(r.holder) for r in rooms}
    async with env.app.begin() as conn:
        epochs = await current_epochs(conn, env.tenant)
        visible = await visible_to(conn, env.tenant, held)
        rooms_named = sorted({str(r.holder) for r in rooms})
        await open_read(
            conn, tenant_id=env.tenant, visible=visible, epochs=epochs, rooms=rooms_named
        )
        return sorted((await conn.execute(text(f"SELECT title FROM {RECORDS_VIEW}"))).scalars())


async def marks(env: CopyEnv) -> list[tuple[str, str, int, bool]]:
    """Every mark of the workspace: its source, kind, number and whether it was refused."""
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        rows = await conn.execute(
            text(
                "SELECT source_id::text, kind, seq, refused_at IS NOT NULL FROM data.day_marks "
                "ORDER BY source_id, kind"
            )
        )
        return [(r[0], r[1], r[2], r[3]) for r in rows]


async def write(env: CopyEnv, *batch: MarkIn, wait_ms: int = SHORT_MS) -> int:
    return await write_marks(env.app, env.tenant, GUILD, batch, SETTINGS, lock_wait_ms=wait_ms)


async def test_the_writer_marks_every_source_that_copies_the_server(env: CopyEnv) -> None:
    """Started, published and disabled sources of the server take the mark (a disabled one
    heals when enabled again); a retired one takes none. A fresh mark has no refusal and no
    walk; a repeat takes a newer number and changes nothing else, so a refusal stays. With
    Demo chat off nothing is written."""
    published = await add_copy_source(env.app, env.tenant, publication="published")
    disabled = await add_copy_source(env.app, env.tenant)
    await add_copy_source(env.app, env.tenant, publication="retired")
    await env.sql("UPDATE data.sources SET status = 'disabled' WHERE id = :d", d=disabled)
    mark = MarkIn("10", "delete", D1)
    assert await write(env, mark, mark) == 3
    first = await marks(env)
    assert sorted(m[0] for m in first) == sorted(str(s) for s in (env.source, published, disabled))
    fresh = "SELECT count(*) FROM data.day_marks WHERE walk_seq IS NULL AND walked_through IS NULL"
    assert await env.value(fresh) == 3 and not any(m[3] for m in first)
    await env.sql("UPDATE data.day_marks SET refused_at = now() WHERE source_id = :s")
    assert await write(env, mark) == 3
    again = await marks(env)
    assert all(b[2] > a[2] for a, b in zip(first, again, strict=True))
    assert [m[3] for m in again if m[0] == str(env.source)] == [True]
    await env.feature("off")
    assert await write(env, MarkIn("10", "edit", D2)) == 0
    assert len(await marks(env)) == 3


async def test_a_mark_made_while_a_room_opens_outlives_the_scan_that_opens_it(
    env: CopyEnv,
) -> None:
    """Against the worker's day commit: the run has read room A's last day and waits to
    commit it. A delete of that day is written meanwhile, while another transaction holds the
    work row as the worker's fence and lease do, without waiting for it. The commit opens the
    room and consumes only marks older than its read, so the deleted day is hidden from the
    room's first read and its other day reads. (The run is stopped after that commit: the
    in-memory Discord still holds the message, so reading the day again would show it.)"""
    a = channel(env, "a", D1, D2)
    # A scan reads a day a unit, the day it resumes at again: D1, D1 again, then D2.
    hold, stop = Hold("commit", nth=3), Hold("committed", nth=3, kill=True)

    async def pause(point: PausePoint, info: Mapping[str, object]) -> None:
        await hold(point, info)
        await stop(point, info)  # before the run reads the marked day again

    worker = env.worker()
    worker.pause = pause
    lease = await env.store().take(env.tenant, env.source, worker.name)
    assert lease is not None
    run = asyncio.create_task(worker.run(lease))
    await hold.reached.wait()
    assert await env.store().publish(env.tenant, env.source) is None
    async with env.app.connect() as fence:
        await fence.begin()
        await scope(fence, env.tenant)
        await fence.execute(
            text("UPDATE data.source_work SET lease_until = lease_until WHERE source_id = :s"),
            {"s": env.source},
        )
        assert await write(env, MarkIn(a.channel_id, "delete", D2)) == 1
        await fence.rollback()
    hold.release()
    with pytest.raises(Killed):
        await run
    assert await titles(env, [a]) == [title(a, D1)]
    assert [m[1] for m in await marks(env)] == ["delete"]


async def test_a_delete_in_a_thread_hides_that_threads_day_and_not_its_parents(
    env: CopyEnv,
) -> None:
    """From Discord's payload to a reader: a message deleted in a thread names the thread
    (its `channel_id`), so the thread's day is hidden and the same day of its parent reads."""
    parent = channel(env, "general", D1)
    parent.holds_threads = True
    thread = env.world.thread(parent, "a thread")
    env.world.post(thread, D1, "in the thread")
    await env.settle()
    assert await env.store().publish(env.tenant, env.source) is None
    assert await titles(env, [parent]) == sorted([title(parent, D1), title(thread, D1)])

    async def to_store(guild: int, batch: Sequence[MarkIn]) -> int:
        return await write_marks(env.app, env.tenant, str(guild), batch, SETTINGS)

    changes = DataChanges(to_store)
    message = snowflake_at(datetime(D1.year, D1.month, D1.day, 12, tzinfo=UTC))
    data = {"guild_id": GUILD, "channel_id": thread.channel_id, "id": str(message)}
    changes.observe("MESSAGE_DELETE", int(GUILD), data)
    await changes.close()
    assert await titles(env, [parent]) == [title(parent, D1)]


async def test_a_busy_pool_delays_a_servers_write_by_its_write_timeout_then_it_retries(
    env: CopyEnv,
) -> None:
    """The servers share the store's pool. With its only connection taken, a server's write
    waits for one until `write_timeout_s` (0.2 s here), fails, and is tried again after its
    wait; once the connection is free the mark is written."""
    pooled = create_async_engine(env.app.url, pool_size=1, max_overflow=0)
    taken = await pooled.connect()
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)
        if len(waits) == 2:  # the wait after the failed try: the pool frees meanwhile
            await taken.close()

    async def to_store(guild: int, batch: Sequence[MarkIn]) -> int:
        return await write_marks(pooled, env.tenant, str(guild), batch, SETTINGS)

    config = MarksConfig(wait_s=0.01, write_timeout_s=0.2, lock_wait_ms=SHORT_MS)
    changes = DataChanges(to_store, config=config, sleep=sleep)
    try:
        with capture_logs() as logs:
            changes.observe("MESSAGE_DELETE", int(GUILD), {"channel_id": "10", "id": "1"})
            async with asyncio.timeout(5):  # only a failing test reaches this bound
                while changes.held():
                    await asyncio.sleep(0.01)
            assert await changes.close() == 0
    finally:
        await pooled.dispose()
    failed = [e for e in logs if e["event"] == "discord.marks.write_failed"]
    assert [e["error_type"] for e in failed] == ["TimeoutError"] and waits == [0.01, 0.02]
    assert [m[1] for m in await marks(env)] == ["delete"]


async def test_a_writer_killed_mid_write_leaves_no_mark_and_no_lock(env: CopyEnv) -> None:
    """A crash between the event and the commit: the process dies with its transaction open.
    Nothing of the batch is written, and `publish` is not held by the dead writer."""
    async with env.app.connect() as writer:
        await writer.begin()
        await scope(writer, env.tenant)
        await hold_work(writer, GUILD)
        await writer.execute(
            text(
                "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
                "VALUES (:s, :t, '10', :d, 'delete')"
            ),
            {"s": env.source, "t": env.tenant, "d": D1},
        )
        pid = (await writer.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        async with env.app.connect() as killer:
            await killer.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
        await writer.invalidate()  # the process is gone: its connection is never used again
    assert await marks(env) == []
    async with env.app.begin() as publisher:
        await scope(publisher, env.tenant)
        await publisher.execute(text(f"SET LOCAL lock_timeout = {SHORT_MS}"))
        await publish(publisher, env.source, now=None)
