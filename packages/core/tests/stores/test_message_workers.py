"""The registry of processes that admit chat messages, against a real database."""

from random import SystemRandom
from typing import Any, cast

import pytest
from daimon.core._models import MessageWorker, TeamsMessageAdmission
from daimon.core.stores.message_endings import MessageRows
from daimon.core.stores.message_workers import (
    beat_worker,
    prune_workers,
    register_worker,
    stop_worker,
    writer,
)
from daimon.core.stores.worker_ownership import owner_is_alive
from sqlalchemy import BigInteger, Column, MetaData, Table, insert, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .row_lock_race import run_behind

KEY = (1 << 62) + 100
T = Table(
    "message_workers_test_rows",
    MetaData(),
    Column("owner_key", BigInteger),
    prefixes=["TEMPORARY"],
)
ROWS = MessageRows(table=T, key=("owner_key",))


async def _age(session: AsyncSession, key: int, seconds: int) -> None:
    await session.execute(
        text(
            "UPDATE message_workers SET last_seen_at = "
            "clock_timestamp() - :seconds * interval '1 second' WHERE owner_key = :key"
        ),
        {"seconds": seconds, "key": key},
    )


async def _registered(session: AsyncSession) -> dict[int, tuple[Any, ...]]:
    rows = await session.execute(
        text("SELECT owner_key, platform, mode, last_seen_at IS NULL FROM message_workers")
    )
    return {row[0]: tuple(row[1:]) for row in rows}


async def test_a_process_registers_beats_and_stops(db_session: AsyncSession) -> None:
    assert not await owner_is_alive(db_session, KEY)
    assert not await beat_worker(db_session, owner_key=KEY, silent_for_s=140), (
        "there is nothing to refresh yet"
    )
    await register_worker(db_session, owner_key=KEY, platform="teams", mode="writer")
    assert await _registered(db_session) == {KEY: ("teams", "writer", False)}
    assert await owner_is_alive(db_session, KEY)

    await _age(db_session, KEY, 139)
    assert await beat_worker(db_session, owner_key=KEY, silent_for_s=140)
    await _age(db_session, KEY, 141)
    assert not await beat_worker(db_session, owner_key=KEY, silent_for_s=140), (
        "too late to come back"
    )
    assert await owner_is_alive(db_session, KEY), "though others wait out the grace"
    await _age(db_session, KEY, 181)
    assert not await owner_is_alive(db_session, KEY)

    await stop_worker(db_session, owner_key=KEY)
    assert not await owner_is_alive(db_session, KEY), "a clean stop needs no grace"
    assert not await beat_worker(db_session, owner_key=KEY, silent_for_s=140), (
        "a late beat revives nothing"
    )
    assert await _registered(db_session) == {KEY: ("teams", "writer", True)}


@pytest.mark.parametrize(("since_last_beat", "seen_alive"), [(179, True), (181, False)])
async def test_a_beat_still_committing_leaves_others_the_margin(
    db_clean: None, db_committing_engine: AsyncEngine, since_last_beat: int, seen_alive: bool
) -> None:
    """Until it commits, others judge the process by the beat before it. One sent just before
    the 140 s limit has about 40 s to commit before they count the process as dead."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        await register_worker(session, owner_key=KEY, platform="teams", mode="reader")
        await _age(session, KEY, since_last_beat)
    async with sessions() as mine, sessions() as other:
        # Sent in time, still open now: the limit it met then is one that it meets now.
        assert await beat_worker(mine, owner_key=KEY, silent_for_s=200)
        assert await owner_is_alive(other, KEY) is seen_alive
        await mine.commit()
        assert await owner_is_alive(other, KEY), "a late commit counts from its own beat"


@pytest.mark.parametrize("registration", ["recent", "expired", "stopped"])
async def test_a_key_registers_only_once(db_session: AsyncSession, registration: str) -> None:
    assert await register_worker(db_session, owner_key=KEY, platform="teams", mode="reader")
    if registration == "expired":
        await _age(db_session, KEY, 181)
    if registration == "stopped":
        await stop_worker(db_session, owner_key=KEY)
    assert not await register_worker(db_session, owner_key=KEY, platform="teams", mode="reader")
    assert not await register_worker(db_session, owner_key=KEY, platform="slack", mode="writer")
    assert await _registered(db_session) == {KEY: ("teams", "reader", registration == "stopped")}
    assert await owner_is_alive(db_session, KEY) is (registration == "recent")


async def test_the_database_refuses_an_unknown_mode(db_session: AsyncSession) -> None:
    with pytest.raises(IntegrityError, match="ck_message_workers_mode"):
        await db_session.execute(
            text("INSERT INTO message_workers (owner_key, platform, mode) VALUES (1, 'x', 'both')")
        )


async def test_a_writer_is_one_dead_or_alive(db_session: AsyncSession) -> None:
    await register_worker(db_session, owner_key=KEY, platform="teams", mode="writer")
    await register_worker(db_session, owner_key=KEY + 1, platform="teams", mode="reader")
    await stop_worker(db_session, owner_key=KEY)
    answers = [await db_session.scalar(select(writer(KEY + n))) for n in range(3)]
    assert answers == [True, False, False], "a stopped writer, a reader, an unknown process"


async def test_the_writers_among_all_registrations(db_session: AsyncSession) -> None:
    await register_worker(db_session, owner_key=KEY, platform="teams", mode="writer")
    await register_worker(db_session, owner_key=KEY + 1, platform="teams", mode="reader")
    query = select(MessageWorker.owner_key).where(writer(MessageWorker.owner_key))
    assert (await db_session.scalars(query)).all() == [KEY]


@pytest.mark.parametrize(
    ("discord_age", "worker_age", "expected"),
    [(0, 181, True), (181, 0, True), (181, 181, False)],
)
async def test_either_heartbeat_keeps_a_process_alive(
    db_session: AsyncSession, discord_age: int, worker_age: int, expected: bool
) -> None:
    await register_worker(db_session, owner_key=KEY, platform="discord", mode="writer")
    await _age(db_session, KEY, worker_age)
    await db_session.execute(
        text(
            "INSERT INTO discord_worker_heartbeats (owner_key, seen_at) "
            "VALUES (:key, clock_timestamp() - :seconds * interval '1 second')"
        ),
        {"key": KEY, "seconds": discord_age},
    )
    assert await owner_is_alive(db_session, KEY) is expected


async def test_asking_who_is_alive_writes_nothing_pending(db_session: AsyncSession) -> None:
    pending = MessageWorker(owner_key=KEY, platform="teams", mode="writer")
    db_session.add(pending)
    assert not await owner_is_alive(db_session, KEY)
    assert pending in db_session.new


async def test_prune_forgets_only_dead_processes_that_no_message_names(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    await connection.run_sync(lambda sync: T.create(sync, checkfirst=False))
    live, stopped, stale, named, elsewhere = (KEY + n for n in range(5))
    for key in (live, stopped, stale, named):
        await register_worker(db_session, owner_key=key, platform="teams", mode="writer")
    await register_worker(db_session, owner_key=elsewhere, platform="slack", mode="writer")
    for key in (stopped, named, elsewhere):
        await stop_worker(db_session, owner_key=key)
    await _age(db_session, stale, 181)
    # A process can run for weeks: how long ago it started never counts.
    await db_session.execute(
        text("UPDATE message_workers SET started_at = now() - interval '90 days'")
    )
    # A row without an owner must not hide the others from the check.
    await db_session.execute(insert(T), [{"owner_key": named}, {"owner_key": None}])

    assert await prune_workers(db_session, platform="teams", rows=ROWS) == 2
    assert set(await _registered(db_session)) == {live, named, elsewhere}


async def test_prune_forgets_more_processes_than_a_statement_has_parameters(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    await connection.run_sync(lambda sync: T.create(sync, checkfirst=False))
    # Advisory locks are database-wide: a test in another worker may hold a low key.
    base = SystemRandom().randrange(2**61, 2**62)
    named = base + 7
    await db_session.execute(
        text(
            "INSERT INTO message_workers (owner_key, platform, mode) "
            "SELECT CAST(:base AS bigint) + n, 'teams', 'writer' "
            "FROM generate_series(1, 32768) AS n"
        ),
        {"base": base},
    )
    await db_session.execute(insert(T), [{"owner_key": named}])
    assert await prune_workers(db_session, platform="teams", rows=ROWS) == 32_767
    assert set(await _registered(db_session)) == {named}


#: Two transactions cannot share the temporary table; this one is empty.
NO_MESSAGES = MessageRows(
    table=cast(Table, TeamsMessageAdmission.__table__),
    key=("tenant_id", "channel_id", "message_id"),
)


async def test_prune_leaves_a_process_that_died_while_it_waited(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    running, dead = KEY, KEY + 1
    async with sessions.begin() as session:
        for key in (running, dead):
            await register_worker(session, owner_key=key, platform="teams", mode="writer")
        await stop_worker(session, owner_key=dead)

    async def stop(_holder: AsyncSession) -> None:
        async with sessions.begin() as session:
            await stop_worker(session, owner_key=running)

    pruned = await run_behind(
        sessions,
        hold=lambda session: session.execute(
            text("SELECT 1 FROM message_workers WHERE owner_key = :key FOR UPDATE"), {"key": dead}
        ),
        run=lambda session: prune_workers(session, platform="teams", rows=NO_MESSAGES),
        meanwhile=stop,
    )
    assert pruned == 1
    async with sessions() as session:
        assert await _registered(session) == {running: ("teams", "writer", True)}


async def test_prune_sees_a_heartbeat_it_had_to_wait_for(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        await register_worker(session, owner_key=KEY, platform="teams", mode="writer")
        await _age(session, KEY, 181)
    pruned = await run_behind(
        sessions,
        # A beat sent just inside the grace, whose commit comes after it.
        hold=lambda session: _age(session, KEY, 0),
        run=lambda session: prune_workers(session, platform="teams", rows=NO_MESSAGES),
    )
    assert pruned == 0
    async with sessions() as session:
        assert await _registered(session) == {KEY: ("teams", "writer", False)}
