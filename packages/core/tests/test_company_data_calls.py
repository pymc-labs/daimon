"""Recording a call never slows or fails it, whatever the database does."""

import asyncio

import pytest
from daimon.core._models import CompanyDataCall
from daimon.core.company_data_calls import CallLog, OpenCall, note, open_call, server_time
from daimon.core.db import build_session_factory, build_writer_engine
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker
from structlog.testing import capture_logs


@pytest.fixture
async def sessions(db_committing_engine, db_clean):
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


@pytest.fixture
async def person(sessions):
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        return tenant.id, (await make_account(db, tenant=tenant)).id


@pytest.fixture
async def away():
    """A database that refuses connections."""
    engine = build_writer_engine("postgresql+asyncpg://nobody:x@127.0.0.1:1/none")
    yield build_session_factory(engine)
    await engine.dispose()


class Switch:
    """The sessions of a database that goes away and comes back."""

    def __init__(self, sessions):
        self.sessions = sessions

    def begin(self):
        return self.sessions.begin()


def _open(person):
    return OpenCall(*person, None, "company", "summary", "chat", "discord", "room")


async def _stored(sessions):
    async with sessions() as db:
        rows = await db.scalars(select(CompanyDataCall).order_by(CompanyDataCall.at))
        return [(row.outcome, row.reason) for row in rows]


def _dropped(logs):
    return [e["count"] for e in logs if e["event"] == "company_data.calls_dropped"]


async def test_the_last_word_on_a_call_is_its_end(sessions, person):
    log = CallLog(sessions, gather_s=0.01)
    with log.call(_open(person)):
        note("unknown", "answer_lost")
        with server_time():
            pass
        note("answered")
    with log.call(_open(person)):
        note("refused", "words a caller chose")
    with log.call(_open(person)):
        pass
    with log.call(_open(person)) as call:
        call.counted = False
    with pytest.raises(RuntimeError), log.call(_open(person)):
        raise RuntimeError
    with pytest.raises(asyncio.CancelledError), log.call(_open(person)):
        raise asyncio.CancelledError
    assert open_call() is None
    note("answered")  # Outside a call this does nothing.
    await log.close()
    assert await _stored(sessions) == [
        ("answered", None),
        ("refused", "other"),
        ("failed", "unclassified"),
        ("failed", "error"),
        ("failed", "cancelled"),
    ]


async def test_calls_made_while_the_database_is_away_are_stored_when_it_is_back(
    sessions, person, away
):
    switch = Switch(away)
    log = CallLog(switch, gather_s=0.01)
    with capture_logs() as logs:
        for _ in range(3):
            with log.call(_open(person)):
                note("answered")
        async with asyncio.timeout(5):
            while not [e for e in logs if e["event"] == "company_data.calls_unsaved"]:
                await asyncio.sleep(0.01)
            switch.sessions = sessions
            while len(await _stored(sessions)) < 3:
                await asyncio.sleep(0.01)
        await log.close()
    assert not _dropped(logs)


async def test_a_full_queue_drops_new_calls_and_says_how_many(sessions, person, away):
    log = CallLog(away, capacity=2, gather_s=0.01)
    with capture_logs() as logs:
        for _ in range(5):
            with log.call(_open(person)):
                note("answered")
        await log.close()
    assert sum(_dropped(logs)) == 5, "three found it full, two were left at the end"


async def test_a_batch_the_database_refuses_is_dropped_and_the_next_is_stored(sessions, person):
    log = CallLog(sessions, gather_s=0.01)
    with capture_logs() as logs:
        with log.call(_open(person)):
            note("nonsense")
        async with asyncio.timeout(5):
            while not _dropped(logs):
                await asyncio.sleep(0.01)
        with log.call(_open(person)):
            note("answered")
        await log.close()
    assert _dropped(logs) == [1]
    assert await _stored(sessions) == [("answered", None)]


async def test_a_locked_table_holds_up_no_call(sessions, person):
    log = CallLog(sessions, gather_s=0.01, write_timeout_s=0.5)
    async with sessions.begin() as db:
        await db.execute(text("LOCK TABLE company_data_calls IN ACCESS EXCLUSIVE MODE"))
        with capture_logs() as logs:
            with log.call(_open(person)):
                note("answered")
            async with asyncio.timeout(5):
                while not logs:
                    await asyncio.sleep(0.01)
    await log.close()
    assert await _stored(sessions) == [("answered", None)]
    assert logs[0]["error_type"] == "TimeoutError"


async def test_the_writer_holds_one_connection_and_commits_each_statement():
    engine = build_writer_engine("postgresql+asyncpg://nobody:x@127.0.0.1:1/none")
    assert (engine.pool.size(), engine.pool._max_overflow) == (1, 0)
    assert engine.dialect._on_connect_isolation_level == "AUTOCOMMIT"
    await engine.dispose()
