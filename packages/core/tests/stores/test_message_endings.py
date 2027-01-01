"""Every transition of an admitted message's row, against a real database.

The rows live in a temporary table with the columns every platform's table shares; the
processes are real `message_workers` rows. Nothing is committed, so the table goes with
the test's transaction. The tests of two transactions meeting on a row lock, at the end,
commit to a real table that their fixture creates and drops.
"""

import asyncio
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from secrets import randbits
from typing import Any
from uuid import UUID

import pytest
from daimon.core._models import MessageWorker
from daimon.core.stores.message_endings import (
    Key,
    LiveFailure,
    MessageRows,
    Now,
    Owed,
    adopt,
    card_not_posted,
    clear_offer,
    clear_stamp,
    confirm,
    decide,
    decide_at_card,
    expire,
    fail_dead,
    live_failure,
    record_taken,
    release_offer,
    reserve_offer,
    restore_stamp,
    scan,
    silence,
    stamp,
    standing,
    still_offered,
    still_owed,
    still_waiting,
    take_over,
    uncertain,
)
from daimon.core.stores.message_workers import (
    prune_workers,
    register_worker,
    stop_worker,
    writer,
)
from daimon.testing.db import statements
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    MetaData,
    Table,
    Text,
    Uuid,
    cast,
    func,
    insert,
    literal,
    select,
    text,
    tuple_,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .row_lock_race import run_behind


def _table(
    name: str, *prefixes: str, tenant: bool = False, more: tuple[Column[Any], ...] = ()
) -> Table:
    first = [Column("tenant_id", Uuid, primary_key=True)] if tenant else []
    return Table(
        name,
        MetaData(),
        *first,
        Column("scope", Text, primary_key=True),
        Column("id", Text, primary_key=True),
        Column("owner_key", BigInteger),
        Column("handled", Boolean),
        Column("ending", Text),
        Column("decided_at", DateTime(timezone=True)),
        Column("shown_at", DateTime(timezone=True)),
        Column("pass_seen_at", DateTime(timezone=True)),
        Column("offered_intent_id", Uuid[UUID]()),
        Column("picker_id", Uuid[UUID]()),
        Column("body", JSONB),
        Column("intent_id", Uuid[UUID]()),
        Column("flag", Boolean),
        *more,
        prefixes=list(prefixes),
    )


T = _table("message_endings_test", "TEMPORARY")
#: Two transactions cannot share a temporary table.
SHARED = _table("message_endings_shared")
#: Keyed like Teams' admissions, by three columns.
WIDE = _table("message_endings_wide", "TEMPORARY", tenant=True)
WIDE_ROWS = MessageRows(table=WIDE, key=("tenant_id", "scope", "id"), body="body")
ROWS = MessageRows(
    table=T,
    key=("scope", "id"),
    body="body",
    intent="intent_id",
    on_takeover={"flag": False},
)
BARE = MessageRows(table=T, key=("scope", "id"))
SHARED_ROWS = MessageRows(table=SHARED, key=("scope", "id"), body="body", intent="intent_id")
#: `scan` also needs the arrival time every platform's table has.
SCANNED = _table(
    "message_endings_scanned", "TEMPORARY", more=(Column("created_at", DateTime(timezone=True)),)
)

A, B, C = ("s", "a"), ("s", "b"), ("s", "c")
OFFER, OTHER = UUID(int=1), UUID(int=2)
LONG_AGO = datetime(2020, 1, 1, tzinfo=UTC)
BODY = {"text": "hi"}
WINDOW_S = 60.0
#: Read back: written by the statement under test. Written: a moment ago, inside the window.
JUST_NOW = "just now"

ME, DEAD_WRITER, DEAD_READER, UNREGISTERED, LIVE_WRITER, LIVE_READER, NEWCOMER = (
    (1 << 62) + n for n in range(7)
)

WAITING: dict[str, Any] = {
    "owner_key": ME,
    "handled": False,
    "ending": None,
    "decided_at": None,
    "shown_at": None,
    "pass_seen_at": LONG_AGO,
    "offered_intent_id": None,
    "picker_id": None,
    "body": BODY,
    "intent_id": None,
    "flag": True,
}
MARKED = {**WAITING, "offered_intent_id": OFFER}
OWED = {**WAITING, "handled": True, "ending": "failed", "decided_at": LONG_AGO}
AT_CARD = {
    **WAITING,
    "handled": True,
    "ending": "card",
    "decided_at": LONG_AGO,
    "body": None,
    "intent_id": OFFER,
}


async def _register_processes(session: AsyncSession) -> None:
    await session.execute(
        text("""
        INSERT INTO message_workers (owner_key, platform, mode, last_seen_at) VALUES
            (:me, 'test', 'writer', clock_timestamp()),
            (:dead_writer, 'test', 'writer', clock_timestamp() - interval '181 seconds'),
            (:dead_reader, 'test', 'reader', NULL),
            (:live_writer, 'test', 'writer', clock_timestamp()),
            (:live_reader, 'test', 'reader', clock_timestamp())
        """),
        {
            "me": ME,
            "dead_writer": DEAD_WRITER,
            "dead_reader": DEAD_READER,
            "live_writer": LIVE_WRITER,
            "live_reader": LIVE_READER,
        },
    )


@pytest.fixture
async def db(db_session: AsyncSession) -> AsyncSession:
    connection = await db_session.connection()
    await connection.run_sync(lambda sync: T.create(sync, checkfirst=False))
    await _register_processes(db_session)
    return db_session


@pytest.fixture
async def sessions(
    db_clean: None, db_committing_engine: AsyncEngine
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Sessions that really commit, each on its own connection, over the `SHARED` table."""
    async with db_committing_engine.begin() as connection:
        await connection.run_sync(lambda sync: SHARED.create(sync, checkfirst=False))
    try:
        factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
        async with factory.begin() as session:
            await _register_processes(session)
        yield factory
    finally:
        async with db_committing_engine.begin() as connection:
            await connection.run_sync(lambda sync: SHARED.drop(sync, checkfirst=False))


async def _put(db: AsyncSession, key: Key, row: Mapping[str, Any], table: Table = T) -> None:
    values = {
        name: func.clock_timestamp() if value == JUST_NOW else value for name, value in row.items()
    }
    if values["body"] is None:
        del values["body"]  # SQL NULL, not the JSON value null
    await db.execute(insert(table).values(scope=key[0], id=key[1], **values))


async def _row(db: AsyncSession, key: Key, table: Table = T) -> dict[str, Any]:
    mine = select(table).where(table.c.scope == key[0], table.c.id == key[1])
    found = (await db.execute(mine)).mappings()
    return {name: value for name, value in found.one().items() if name not in ("scope", "id")}


async def _clock(db: AsyncSession) -> datetime:
    return (await db.execute(select(func.clock_timestamp()))).scalar_one()


async def _me_is(db: AsyncSession, *, mode: str = "writer", alive: bool = True) -> None:
    await db.execute(
        text(
            "UPDATE message_workers SET mode = :mode, "
            "last_seen_at = CASE WHEN :alive THEN clock_timestamp() END WHERE owner_key = :me"
        ),
        {"mode": mode, "alive": alive, "me": ME},
    )


@dataclass(frozen=True)
class Case:
    """One transition on row A: the row it starts from, and the whole row it leaves."""

    start: Mapping[str, Any]
    #: Called with the owner the row has, as a caller that has just read it would.
    run: Callable[[AsyncSession, int], Awaitable[object]]
    changed: object
    unchanged: object
    after: Mapping[str, Any]
    fenced: bool
    #: Each WHERE condition broken alone, by name.
    broken: Mapping[str, Mapping[str, Any]]


SILENCED = {
    "owner_key": ME,
    "handled": True,
    "ending": "refused",
    "decided_at": JUST_NOW,
    "shown_at": JUST_NOW,
    "pass_seen_at": None,
    "offered_intent_id": None,
    "picker_id": None,
    "body": None,
    "intent_id": None,
    "flag": True,
}


async def _stamp_as_read(db: AsyncSession, read: Mapping[str, Any], key: Key = A) -> bool:
    state = ("handled", "ending", "offered_intent_id", "decided_at")
    seen_at = await stamp(
        db, ROWS, key, owner=read["owner_key"], **{name: read[name] for name in state}
    )
    assert seen_at is None or seen_at == (await _row(db, key))["pass_seen_at"]
    return seen_at is not None


CASES: dict[str, Case] = {
    "decide": Case(
        start=WAITING,
        run=lambda db, owner: decide(db, ROWS, [A], me=ME, ending="failed"),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "failed",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True, "ending": "card"},
            "old release": {"handled": True},
            "not mine": {"owner_key": LIVE_WRITER},
            "marked": {"offered_intent_id": OFFER},
        },
    ),
    "decide shown": Case(
        start=WAITING,
        run=lambda db, owner: decide(db, ROWS, [A], me=ME, ending="refused", shown=True),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "refused",
            "decided_at": JUST_NOW,
            "shown_at": JUST_NOW,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": None,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True, "ending": "card"},
            "not mine": {"owner_key": LIVE_WRITER},
            "marked": {"offered_intent_id": OFFER},
        },
    ),
    "decide_at_card": Case(
        start=WAITING,
        run=lambda db, owner: decide_at_card(db, ROWS, [A], me=ME, intent_id=OTHER),
        changed=set[Key](),
        unchanged={A},
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "card",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": None,
            "intent_id": OTHER,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True, "ending": "failed"},
            "old release": {"handled": True},
            "not mine": {"owner_key": LIVE_WRITER},
            "marked": {"offered_intent_id": OFFER},
        },
    ),
    "reserve_offer": Case(
        start=WAITING,
        run=lambda db, owner: reserve_offer(db, ROWS, A, me=ME, intent_id=OFFER),
        changed=True,
        unchanged=False,
        after={
            "owner_key": ME,
            "handled": False,
            "ending": None,
            "decided_at": None,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": OFFER,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True},
            "not mine": {"owner_key": LIVE_WRITER},
            "marked": {"offered_intent_id": OTHER},
        },
    ),
    "clear_offer": Case(
        start=MARKED,
        run=lambda db, owner: clear_offer(db, ROWS, A, me=ME, intent_id=OFFER),
        changed=True,
        unchanged=False,
        after={
            "owner_key": ME,
            "handled": False,
            "ending": None,
            "decided_at": None,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=False,
        broken={
            "decided": {"handled": True},
            "not mine": {"owner_key": LIVE_WRITER},
            "unmarked": {"offered_intent_id": None},
            "another offer": {"offered_intent_id": OTHER},
        },
    ),
    "record_taken": Case(
        start={**MARKED, "owner_key": LIVE_WRITER},
        run=lambda db, owner: record_taken(db, ROWS, A, intent_id=OFFER),
        changed=True,
        unchanged=False,
        after={
            "owner_key": LIVE_WRITER,
            "handled": True,
            "ending": "taken",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": OFFER,
            "picker_id": None,
            "body": None,
            "intent_id": None,
            "flag": True,
        },
        fenced=False,
        broken={
            "decided": {"handled": True},
            "unmarked": {"offered_intent_id": None},
            "another offer": {"offered_intent_id": OTHER},
        },
    ),
    "restore_stamp": Case(
        start={**WAITING, "pass_seen_at": None},
        run=lambda db, owner: restore_stamp(db, ROWS, A, me=ME, seen_at=LONG_AGO),
        changed=True,
        unchanged=False,
        after={
            "owner_key": ME,
            "handled": False,
            "ending": None,
            "decided_at": None,
            "shown_at": None,
            "pass_seen_at": LONG_AGO,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "stamped since": {"pass_seen_at": JUST_NOW},
            "decided": {"handled": True, "ending": "card"},
            "not mine": {"owner_key": LIVE_WRITER},
            "marked": {"offered_intent_id": OFFER},
        },
    ),
    "clear_stamp": Case(
        start=WAITING,
        run=lambda db, owner: clear_stamp(db, ROWS, A, me=ME),
        changed=True,
        unchanged=False,
        after={
            "owner_key": ME,
            "handled": False,
            "ending": None,
            "decided_at": None,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True, "ending": "card"},
            "not mine": {"owner_key": LIVE_WRITER},
            "marked": {"offered_intent_id": OFFER},
        },
    ),
    "take_over": Case(
        start={**WAITING, "owner_key": DEAD_WRITER},
        run=lambda db, owner: take_over(db, ROWS, [A], me=ME, owner=owner),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": False,
            "ending": None,
            "decided_at": None,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": False,
        },
        fenced=True,
        broken={
            "decided": {"handled": True, "ending": "failed"},
            "old release": {"handled": True},
            "mine": {"owner_key": ME},
            "live owner": {"owner_key": LIVE_WRITER},
            "no owner": {"owner_key": None},
            "picker": {"picker_id": OTHER},
            "marked": {"offered_intent_id": OFFER},
        },
    ),
    "fail_dead": Case(
        start={**WAITING, "owner_key": DEAD_WRITER},
        run=lambda db, owner: fail_dead(db, ROWS, [A], me=ME, owner=owner),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "failed",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True, "ending": "card"},
            "mine": {"owner_key": ME},
            "live owner": {"owner_key": LIVE_WRITER},
            "dead reader": {"owner_key": DEAD_READER},
            "unregistered owner": {"owner_key": UNREGISTERED},
            "marked": {"offered_intent_id": OFFER},
            "picker": {"picker_id": OTHER},
        },
    ),
    "uncertain mine": Case(
        start=MARKED,
        run=lambda db, owner: uncertain(db, ROWS, [A], me=ME, owner=owner),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "unknown",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": OFFER,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True},
            "unmarked": {"offered_intent_id": None},
            "live owner": {"owner_key": LIVE_WRITER},
        },
    ),
    "uncertain dead": Case(
        start={**MARKED, "owner_key": DEAD_WRITER},
        run=lambda db, owner: uncertain(db, ROWS, [A], me=ME, owner=owner),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "unknown",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": OFFER,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided": {"handled": True},
            "unmarked": {"offered_intent_id": None},
            "live owner": {"owner_key": LIVE_WRITER},
            "dead reader": {"owner_key": DEAD_READER},
        },
    ),
    "uncertain, posting forbidden": Case(
        start={**MARKED, "owner_key": DEAD_WRITER},
        run=lambda db, owner: uncertain(
            db, ROWS, [A], me=ME, owner=owner, ending="refused", shown=True
        ),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "refused",
            "decided_at": JUST_NOW,
            "shown_at": JUST_NOW,
            "pass_seen_at": None,
            "offered_intent_id": OFFER,
            "picker_id": None,
            "body": None,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={"unmarked": {"offered_intent_id": None}},
    ),
    "silence mine": Case(
        start=OWED,
        run=lambda db, owner: silence(db, ROWS, [A], me=ME, owner=owner),
        changed=[A],
        unchanged=[],
        after=SILENCED,
        fenced=True,
        broken={
            "waiting": {"handled": False},
            "old release": {"ending": None},
            "card": {"ending": "card"},
            "expired": {"ending": "expired"},
            "shown": {"shown_at": LONG_AGO},
            "live owner": {"owner_key": LIVE_WRITER},
        },
    ),
    "silence dead": Case(
        start={**OWED, "owner_key": DEAD_READER},
        run=lambda db, owner: silence(db, ROWS, [A], me=ME, owner=owner),
        changed=[A],
        unchanged=[],
        after=SILENCED,
        fenced=True,
        broken={
            "waiting": {"handled": False},
            "old release": {"ending": None},
            "shown": {"shown_at": LONG_AGO},
            "live owner": {"owner_key": LIVE_READER},
        },
    ),
    "stamp": Case(
        start={**MARKED, "pass_seen_at": None},
        run=lambda db, owner: _stamp_as_read(db, {**MARKED, "owner_key": owner}),
        changed=True,
        unchanged=False,
        after={
            "owner_key": ME,
            "handled": False,
            "ending": None,
            "decided_at": None,
            "shown_at": None,
            "pass_seen_at": JUST_NOW,
            "offered_intent_id": OFFER,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=False,
        broken={
            "decided": {"handled": True},
            "another ending": {"ending": "failed"},
            "another decision": {"decided_at": LONG_AGO},
            "unmarked": {"offered_intent_id": None},
            "another offer": {"offered_intent_id": OTHER},
            "picker": {"picker_id": OTHER},
            "shown": {"shown_at": LONG_AGO},
            "stamped": {"pass_seen_at": LONG_AGO},
        },
    ),
    "adopt": Case(
        start={**OWED, "owner_key": DEAD_READER},
        run=lambda db, owner: adopt(db, ROWS, [A], me=ME, owner=owner),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "failed",
            "decided_at": LONG_AGO,
            "shown_at": None,
            "pass_seen_at": LONG_AGO,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "waiting": {"handled": False},
            "old release": {"ending": None},
            "card": {"ending": "card"},
            "taken": {"ending": "taken"},
            "expired": {"ending": "expired"},
            "shown": {"shown_at": LONG_AGO},
            "mine": {"owner_key": ME},
            "live owner": {"owner_key": LIVE_READER},
        },
    ),
    "confirm": Case(
        start=OWED,
        run=lambda db, owner: confirm(db, ROWS, [A], me=ME),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "failed",
            "decided_at": LONG_AGO,
            "shown_at": JUST_NOW,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": None,
            "intent_id": None,
            "flag": True,
        },
        fenced=False,
        broken={
            "waiting": {"handled": False},
            "old release": {"ending": None},
            "card": {"ending": "card"},
            "expired": {"ending": "expired"},
            "shown": {"shown_at": LONG_AGO},
            "not mine": {"owner_key": DEAD_WRITER},
        },
    ),
    "expire": Case(
        start=OWED,
        run=lambda db, owner: expire(db, ROWS, [A], me=ME, owner=owner, window_s=WINDOW_S),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "expired",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": None,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "shown": {"shown_at": LONG_AGO},
            "inside the window": {"pass_seen_at": JUST_NOW},
            "never stamped": {"pass_seen_at": None},
            "old release": {"ending": None},
            "card": {"ending": "card"},
            "live owner": {"owner_key": LIVE_WRITER},
            "waiting and marked": {"handled": False, "ending": None, "offered_intent_id": OFFER},
            "waiting on a picker": {"handled": False, "ending": None, "picker_id": OTHER},
        },
    ),
    "expire waiting": Case(
        start={**WAITING, "owner_key": DEAD_WRITER},
        run=lambda db, owner: expire(db, ROWS, [A], me=ME, owner=owner, window_s=WINDOW_S),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "expired",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": None,
            "intent_id": None,
            "flag": True,
        },
        fenced=True,
        broken={
            "decided by an old release": {"handled": True},
            "shown": {"shown_at": LONG_AGO},
            "inside the window": {"pass_seen_at": JUST_NOW},
            "marked": {"offered_intent_id": OFFER},
            "picker": {"picker_id": OTHER},
            "live owner": {"owner_key": LIVE_WRITER},
        },
    ),
    "card_not_posted": Case(
        start=AT_CARD,
        run=lambda db, owner: card_not_posted(db, ROWS, [A], me=ME, bodies={A: BODY}),
        changed=[A],
        unchanged=[],
        after={
            "owner_key": ME,
            "handled": True,
            "ending": "failed",
            "decided_at": JUST_NOW,
            "shown_at": None,
            "pass_seen_at": None,
            "offered_intent_id": None,
            "picker_id": None,
            "body": BODY,
            "intent_id": OFFER,
            "flag": True,
        },
        fenced=False,
        broken={
            "waiting": {"handled": False, "ending": None},
            "contradictory": {"handled": False},
            "old release": {"ending": None},
            "taken": {"ending": "taken"},
            "not mine": {"owner_key": DEAD_WRITER},
        },
    ),
}


async def _run(db: AsyncSession, case: Case) -> object:
    return await case.run(db, (await _row(db, A))["owner_key"])


async def _assert_changes(db: AsyncSession, case: Case) -> None:
    before = await _clock(db)
    assert await _run(db, case) == case.changed
    after = await _clock(db)
    row = await _row(db, A)
    for name, value in case.after.items():
        if value == JUST_NOW:
            assert before <= row[name] <= after, f"{name} is the database's time of the write"
            row[name] = JUST_NOW
    assert row == case.after


@pytest.mark.parametrize("name", CASES)
async def test_a_transition_leaves_exactly_this_row(db: AsyncSession, name: str) -> None:
    case = CASES[name]
    await _put(db, A, case.start)
    await _put(db, B, case.start)
    untouched = await _row(db, B)
    await _assert_changes(db, case)
    assert await _row(db, B) == untouched, "a message that was not named is left alone"


@pytest.mark.parametrize(
    ("name", "broken"), [(name, broken) for name, case in CASES.items() for broken in case.broken]
)
async def test_a_transition_needs_every_condition(db: AsyncSession, name: str, broken: str) -> None:
    case = CASES[name]
    await _put(db, A, {**case.start, **case.broken[broken]})
    before = await _row(db, A)
    assert await _run(db, case) == case.unchanged
    assert await _row(db, A) == before


@pytest.mark.parametrize("name", [name for name, case in CASES.items() if case.fenced])
async def test_a_process_that_counts_as_dead_decides_nothing(db: AsyncSession, name: str) -> None:
    case = CASES[name]
    await _put(db, A, case.start)
    await _me_is(db, alive=False)
    before = await _row(db, A)
    assert await _run(db, case) == case.unchanged
    assert await _row(db, A) == before


@pytest.mark.parametrize("name", [name for name, case in CASES.items() if not case.fenced])
async def test_a_process_that_counts_as_dead_still_records_what_happened(
    db: AsyncSession, name: str
) -> None:
    case = CASES[name]
    await _put(db, A, case.start)
    await _me_is(db, alive=False)
    await _assert_changes(db, case)


@pytest.mark.parametrize("ending", ["failed", "unknown", "refused"])
async def test_every_notice_ending_is_adopted_then_confirmed(db: AsyncSession, ending: str) -> None:
    await _put(db, A, {**OWED, "ending": ending, "owner_key": DEAD_WRITER})
    assert await adopt(db, ROWS, [A], me=ME, owner=DEAD_WRITER) == [A]
    assert await confirm(db, ROWS, [A], me=ME) == [A]
    assert (await _row(db, A))["ending"] == ending


async def test_no_keys_change_nothing_and_ask_the_database_nothing(
    db: AsyncSession, db_engine: AsyncEngine
) -> None:
    await _put(db, A, WAITING)
    before = await _row(db, A)
    with statements(db_engine) as sent:
        await _run_every_transition_without_keys(db)
        assert sent == []
        assert await _row(db, A) == before
        assert len(sent) == 1, "the statements of this session are the ones counted"


async def _run_every_transition_without_keys(db: AsyncSession) -> None:
    assert await decide(db, ROWS, [], me=ME, ending="failed") == []
    assert await decide_at_card(db, ROWS, [], me=ME, intent_id=OFFER) == set()
    assert await take_over(db, ROWS, [], me=ME, owner=DEAD_WRITER) == []
    assert await fail_dead(db, ROWS, [], me=ME, owner=DEAD_WRITER) == []
    assert await uncertain(db, ROWS, [], me=ME, owner=DEAD_WRITER) == []
    assert await adopt(db, ROWS, [], me=ME, owner=DEAD_WRITER) == []
    assert await silence(db, ROWS, [], me=ME, owner=DEAD_WRITER) == []
    assert await confirm(db, ROWS, [], me=ME) == []
    assert await expire(db, ROWS, [], me=ME, owner=DEAD_WRITER, window_s=WINDOW_S) == []
    assert await card_not_posted(db, ROWS, [], me=ME, bodies={A: BODY}) == []
    assert await live_failure(db, ROWS, [], me=ME) == LiveFailure([], [], [])


async def test_a_table_without_a_body_or_an_intent_keeps_its_other_columns(
    db: AsyncSession,
) -> None:
    for key in (A, B):
        await _put(db, key, WAITING)
    assert await decide_at_card(db, BARE, [A, B], me=ME, intent_id=OTHER) == set()
    assert await card_not_posted(db, BARE, [B], me=ME, bodies={B: {"text": "new"}}) == [B]
    assert await confirm(db, BARE, [B], me=ME) == [B]
    for key in (A, B):
        row = await _row(db, key)
        assert (row["body"], row["intent_id"]) == (BODY, None)


async def test_a_turn_without_a_card_intent_leaves_the_link_alone(db: AsyncSession) -> None:
    await _put(db, A, {**WAITING, "intent_id": OFFER})
    assert await decide_at_card(db, ROWS, [A], me=ME, intent_id=None) == set()
    assert (await _row(db, A))["intent_id"] == OFFER


async def test_a_turn_takes_all_its_messages_or_none(db: AsyncSession) -> None:
    await _put(db, A, WAITING)
    await _put(db, B, MARKED)
    await _put(db, C, WAITING)
    before = [await _row(db, key) for key in (A, B, C)]
    await _put(db, ("s", "earlier"), WAITING)

    assert await decide_at_card(db, ROWS, [A, B, C], me=ME, intent_id=OTHER) == {B}

    assert [await _row(db, key) for key in (A, B, C)] == before, "no message was handed over"
    assert (await _row(db, ("s", "earlier")))["handled"] is False, "the earlier write survives"
    assert await decide_at_card(db, ROWS, [A, C], me=ME, intent_id=OTHER) == set()
    assert [(await _row(db, key))["ending"] for key in (A, B, C)] == ["card", None, "card"]


async def test_a_message_with_no_row_stops_the_whole_turn(db: AsyncSession) -> None:
    await _put(db, A, WAITING)
    assert await decide_at_card(db, ROWS, [A, C], me=ME, intent_id=None) == {C}
    assert (await _row(db, A))["handled"] is False


@pytest.mark.parametrize(
    ("owner", "mode", "marked", "taken"),
    [
        (DEAD_WRITER, "writer", False, True),
        (DEAD_WRITER, "writer", True, False),
        (DEAD_WRITER, "reader", False, False),
        (DEAD_WRITER, "reader", True, False),
        (DEAD_READER, "writer", False, True),
        (DEAD_READER, "writer", True, True),
        (DEAD_READER, "reader", False, True),
        (DEAD_READER, "reader", True, True),
        (UNREGISTERED, "writer", True, True),
        (UNREGISTERED, "reader", True, True),
    ],
)
async def test_who_may_run_a_dead_owners_message(
    db: AsyncSession, owner: int, mode: str, marked: bool, taken: bool
) -> None:
    await _put(db, A, {**(MARKED if marked else WAITING), "owner_key": owner})
    await _me_is(db, mode=mode)
    assert await take_over(db, ROWS, [A], me=ME, owner=owner) == ([A] if taken else [])
    row = await _row(db, A)
    assert row["owner_key"] == (ME if taken else owner)
    assert row["offered_intent_id"] == (OFFER if marked and not taken else None)


@pytest.mark.parametrize(
    ("start", "mode", "expired"),
    [
        (OWED, "reader", True),
        ({**OWED, "owner_key": DEAD_READER}, "reader", True),
        (WAITING, "writer", True),
        (WAITING, "reader", False),
        ({**WAITING, "owner_key": DEAD_WRITER}, "reader", True),
        ({**WAITING, "owner_key": DEAD_READER}, "writer", False),
        ({**WAITING, "owner_key": UNREGISTERED}, "writer", False),
        ({**WAITING, "owner_key": LIVE_WRITER}, "writer", False),
    ],
    ids=[
        "my notice",
        "a dead process's notice",
        "waiting under me, a writer",
        "waiting under me, a reader",
        "waiting under a dead writer",
        "waiting under a dead reader",
        "waiting under an old release",
        "waiting under a live writer",
    ],
)
async def test_what_the_closed_notice_window_expires(
    db: AsyncSession, start: Mapping[str, Any], mode: str, expired: bool
) -> None:
    await _me_is(db, mode=mode)
    await _put(db, A, start)
    await _put(db, B, {**start, "pass_seen_at": JUST_NOW})
    done = await expire(db, ROWS, [A, B], me=ME, owner=start["owner_key"], window_s=WINDOW_S)
    assert done == ([A] if expired else [])
    row = await _row(db, A)
    assert (row["ending"], row["owner_key"]) == (
        ("expired", ME) if expired else (start["ending"], start["owner_key"])
    )


async def test_each_message_gets_its_own_inbound_back(db: AsyncSession) -> None:
    for key in (A, B, C):
        await _put(db, key, AT_CARD)
    bodies = {A: {"text": "first"}, B: {"text": "second"}, ("s", "other turn"): {"text": "no"}}
    assert set(await card_not_posted(db, ROWS, [A, B, C], me=ME, bodies=bodies)) == {A, B, C}
    assert [(await _row(db, key))["body"] for key in (A, B, C)] == [
        {"text": "first"},
        {"text": "second"},
        None,
    ]


async def test_an_inbound_that_is_a_list_is_one_inbound(db: AsyncSession) -> None:
    """Two lists of one length would bind as a matrix, and each message would get a part."""
    for key in (A, B):
        await _put(db, key, AT_CARD)
    bodies = {A: ["first", "of A"], B: ["second", "of B"]}
    assert set(await card_not_posted(db, ROWS, [A, B], me=ME, bodies=bodies)) == {A, B}
    assert [(await _row(db, key))["body"] for key in (A, B)] == [
        ["first", "of A"],
        ["second", "of B"],
    ]


async def _put_many(db: AsyncSession, count: int, row: Mapping[str, Any]) -> list[Key]:
    connection = await db.connection()
    await connection.run_sync(lambda sync: WIDE.create(sync, checkfirst=False))
    ids = func.generate_series(1, count).column_valued("n")
    values = {"tenant_id": OTHER, "scope": "s", **row}
    names = [name for name, value in values.items() if value is not None]
    typed = [literal(values[name], WIDE.c[name].type) for name in names]
    await db.execute(insert(WIDE).from_select(["id", *names], select(cast(ids, Text), *typed)))
    return [(OTHER, "s", str(n)) for n in range(1, count + 1)]


@pytest.mark.parametrize("call", ["card_not_posted", "live_failure"])
async def test_thousands_of_messages_get_their_own_inbounds_back(
    db: AsyncSession, call: str
) -> None:
    """Any one parameter per message part would be too many: a statement takes 32,767."""
    keys = await _put_many(db, 11_000, {**AT_CARD, "body": BODY})
    given = {key: {"text": f"inbound {key[2]}"} for key in keys[1:]} | {keys[6]: None}
    if call == "card_not_posted":
        decided = await card_not_posted(db, WIDE_ROWS, keys, me=ME, bodies=given)
    else:
        result = await live_failure(db, WIDE_ROWS, keys, me=ME, bodies=given)
        assert (result.others, result.missing) == ([], [])
        decided = result.decided
    assert len(decided) == 11_000
    assert set(decided) == set(keys)
    c = WIDE.c
    found = await db.execute(select(c.id, c.ending, c.body, c.body.is_(None)))
    assert {row[0]: tuple(row[1:]) for row in found} == {
        key[2]: ("failed", body, body is None) for key, body in {keys[0]: BODY, **given}.items()
    }


async def test_one_call_ends_11000_three_part_keys(
    db: AsyncSession,
) -> None:
    keys = await _put_many(db, 11_000, WAITING)
    # The first call finds nothing at a card, so it sorts all of them by its last read.
    other = await live_failure(db, WIDE_ROWS, keys, me=LIVE_WRITER)
    assert (other.decided, len(other.others), other.missing) == ([], 11_000, [])
    decided = await decide(db, WIDE_ROWS, keys, me=ME, ending="failed")
    assert len(decided) == 11_000
    assert set(decided) == set(keys)
    ended = select(func.count()).select_from(WIDE).where(WIDE.c.ending == "failed")
    assert await db.scalar(ended) == 11_000


async def test_a_failed_turn_learns_whom_to_tell(db: AsyncSession) -> None:
    unshown = {**OWED, "body": {"text": "kept"}}
    start = {
        "at card": AT_CARD,
        "waiting": WAITING,
        "unshown": unshown,
        "another owner's": {**AT_CARD, "owner_key": LIVE_WRITER},
        "offered": MARKED,
        "shown": {**OWED, "shown_at": LONG_AGO, "body": None},
    }
    for name, row in start.items():
        await _put(db, ("s", name), row)
    names = [*start, "no row"]
    result = await live_failure(
        db,
        ROWS,
        [("s", name) for name in names],
        me=ME,
        bodies={("s", name): {"text": "new"} for name in names},
    )
    assert {key[1] for key in result.decided} == {"at card", "waiting", "unshown"}
    assert {key[1] for key in result.others} == {"another owner's", "offered", "shown"}
    assert result.missing == [("s", "no row")]
    at_card, waiting = await _row(db, ("s", "at card")), await _row(db, ("s", "waiting"))
    assert (at_card["ending"], at_card["shown_at"], at_card["body"]) == (
        "failed",
        None,
        {"text": "new"},
    )
    assert (waiting["ending"], waiting["shown_at"], waiting["body"]) == ("failed", None, BODY)
    for name in ("unshown", "another owner's", "offered", "shown"):
        assert await _row(db, ("s", name)) == start[name], f"{name} is not written"


async def test_a_failed_turn_of_a_dead_process_ends_only_what_was_at_its_card(
    db: AsyncSession,
) -> None:
    await _put(db, A, AT_CARD)
    await _put(db, B, WAITING)
    await _me_is(db, alive=False)
    assert await live_failure(db, ROWS, [A, B], me=ME) == (
        LiveFailure(decided=[A], others=[B], missing=[])
    )
    assert await _row(db, B) == WAITING


async def test_a_dead_writers_message_can_end_with_nothing_owed(db: AsyncSession) -> None:
    await _put(db, A, {**WAITING, "owner_key": DEAD_WRITER})
    before = await _clock(db)
    assert await fail_dead(
        db, ROWS, [A], me=ME, owner=DEAD_WRITER, ending="refused", shown=True
    ) == [A]
    after = await _clock(db)
    row = await _row(db, A)
    assert before <= row.pop("decided_at") <= after
    assert before <= row.pop("shown_at") <= after
    assert row == {
        "owner_key": ME,
        "handled": True,
        "ending": "refused",
        "pass_seen_at": None,
        "offered_intent_id": None,
        "picker_id": None,
        "body": None,
        "intent_id": None,
        "flag": True,
    }


async def test_a_cleared_body_is_no_value_at_all(db: AsyncSession) -> None:
    """A jsonb column has two nulls, and only the SQL one is `IS NULL` to a reader."""
    for key in (A, B, C):
        await _put(db, key, WAITING)
    await decide_at_card(db, ROWS, [A, B], me=ME, intent_id=None)
    await card_not_posted(db, ROWS, [B], me=ME, bodies={B: None})
    assert await expire(db, ROWS, [C], me=ME, owner=ME, window_s=WINDOW_S) == [C]
    assert await db.scalar(select(func.count()).select_from(T).where(T.c.body.is_(None))) == 3


UNSEEN = {**WAITING, "pass_seen_at": None}

_STAMP_RACES: list[tuple[Mapping[str, Any], Callable[[AsyncSession], Awaitable[object]]]] = [
    (
        {**UNSEEN, "owner_key": DEAD_WRITER},
        lambda db: take_over(db, ROWS, [A], me=ME, owner=DEAD_WRITER),
    ),
    (
        {**MARKED, "pass_seen_at": None},
        lambda db: clear_offer(db, ROWS, A, me=ME, intent_id=OFFER),
    ),
    ({**OWED, "pass_seen_at": None}, lambda db: confirm(db, ROWS, [A], me=ME)),
]


@pytest.mark.parametrize(
    ("read", "move"),
    _STAMP_RACES,
    ids=["take_over", "clear_offer", "confirm"],
)
async def test_a_stamp_comes_too_late_for_a_row_that_moved(
    db: AsyncSession, read: Mapping[str, Any], move: Callable[[AsyncSession], Awaitable[object]]
) -> None:
    await _put(db, A, read)
    assert await move(db)
    moved = await _row(db, A)
    assert not await _stamp_as_read(db, read)
    assert await _row(db, A) == moved
    assert moved["pass_seen_at"] is None


@pytest.mark.parametrize("shown_at", [None, LONG_AGO])
async def test_a_stamp_comes_too_late_for_a_message_an_old_release_finished(
    db: AsyncSession, shown_at: datetime | None
) -> None:
    """The caller read it while it was still waiting."""
    finished = {**UNSEEN, "handled": True, "shown_at": shown_at}
    await _put(db, A, finished)
    assert not await _stamp_as_read(db, UNSEEN)
    assert await _row(db, A) == finished


async def test_a_decided_notice_is_stamped_once(db: AsyncSession) -> None:
    owed = {**OWED, "pass_seen_at": None}
    await _put(db, A, owed)
    before = await _clock(db)
    assert await _stamp_as_read(db, owed)
    first = await _row(db, A)
    assert before <= first["pass_seen_at"] <= await _clock(db)
    assert {**first, "pass_seen_at": None} == owed
    assert not await _stamp_as_read(db, owed), "a second pass does not restart the window"
    assert await _row(db, A) == first


#: What a caller that read `owner` does, with a row that each of them would change.
RECOVERIES: dict[
    str, tuple[Mapping[str, Any], Callable[[AsyncSession, int], Awaitable[object]]]
] = {
    "take_over": (WAITING, lambda db, owner: take_over(db, ROWS, [A], me=ME, owner=owner)),
    "fail_dead": (WAITING, lambda db, owner: fail_dead(db, ROWS, [A], me=ME, owner=owner)),
    "uncertain": (MARKED, lambda db, owner: uncertain(db, ROWS, [A], me=ME, owner=owner)),
    "adopt": (OWED, lambda db, owner: adopt(db, ROWS, [A], me=ME, owner=owner)),
    "silence": (OWED, lambda db, owner: silence(db, ROWS, [A], me=ME, owner=owner)),
    "expire a notice": (
        OWED,
        lambda db, owner: expire(db, ROWS, [A], me=ME, owner=owner, window_s=WINDOW_S),
    ),
    "expire a waiting message": (
        WAITING,
        lambda db, owner: expire(db, ROWS, [A], me=ME, owner=owner, window_s=WINDOW_S),
    ),
}


@pytest.mark.parametrize("read", [DEAD_WRITER, ME], ids=["another dead writer", "me"])
@pytest.mark.parametrize("name", RECOVERIES)
async def test_recovery_leaves_a_row_whose_owner_changed(
    db: AsyncSession, name: str, read: int
) -> None:
    start, recover = RECOVERIES[name]
    await register_worker(db, owner_key=NEWCOMER, platform="test", mode="writer")
    await stop_worker(db, owner_key=NEWCOMER)
    row = {**start, "owner_key": NEWCOMER}
    await _put(db, A, row)
    assert await recover(db, read) == []
    assert await _row(db, A) == row
    assert await recover(db, NEWCOMER) == [A], "its owner alone stood in the way"


@pytest.mark.parametrize("name", RECOVERIES)
async def test_a_message_that_became_mine_is_not_recovered_from_its_old_owner(
    db: AsyncSession, name: str
) -> None:
    start, recover = RECOVERIES[name]
    await _put(db, A, start)
    assert await recover(db, DEAD_WRITER) == []
    assert await _row(db, A) == start
    only_from_others = name in ("take_over", "fail_dead", "adopt")
    assert await recover(db, ME) == ([] if only_from_others else [A])
    if only_from_others:
        assert await _row(db, A) == start


async def test_a_message_an_old_release_reopened_loses_its_old_decision(db: AsyncSession) -> None:
    stale = {"ending": "card", "decided_at": LONG_AGO, "shown_at": LONG_AGO}
    await _put(db, A, {**WAITING, **stale, "owner_key": DEAD_WRITER})
    assert await take_over(db, ROWS, [A], me=ME, owner=DEAD_WRITER) == [A]
    row = await _row(db, A)
    assert (row["ending"], row["decided_at"], row["shown_at"]) == (None, None, None)


@pytest.mark.parametrize("name", ["ending", "owner_key", "id", "created_at"])
def test_a_platform_may_not_set_what_a_takeover_sets(name: str) -> None:
    with pytest.raises(ValueError, match=f"on_takeover may not set {name}"):
        MessageRows(table=T, key=("scope", "id"), on_takeover={name: "x"})


async def test_a_platforms_takeover_values_are_a_copy(db: AsyncSession) -> None:
    values: dict[str, Any] = {}
    rows = MessageRows(table=T, key=("scope", "id"), on_takeover=values)
    values["owner_key"] = 5
    assert rows.on_takeover == {}
    await _put(db, A, {**WAITING, "owner_key": DEAD_WRITER})
    assert await take_over(db, rows, [A], me=ME, owner=DEAD_WRITER) == [A]
    assert (await _row(db, A))["owner_key"] == ME


async def test_what_a_stopped_owners_reply_took_is_still_recorded(db: AsyncSession) -> None:
    await _put(db, A, {**MARKED, "owner_key": DEAD_WRITER})
    assert await record_taken(db, ROWS, A, intent_id=OFFER)
    row = await _row(db, A)
    assert (row["handled"], row["ending"], row["owner_key"]) == (True, "taken", DEAD_WRITER)


@pytest.fixture
async def scanned(db: AsyncSession) -> AsyncSession:
    connection = await db.connection()
    await connection.run_sync(lambda sync: SCANNED.create(sync, checkfirst=False))
    return db


MINUTE = timedelta(minutes=1)


def _day(day: int) -> datetime:
    return datetime(2026, 1, day, tzinfo=UTC)


async def _scan(db: AsyncSession, rows: MessageRows, **options: Any) -> list[Owed]:
    scope = rows.table.c.scope == "s"
    return await scan(db, rows, me=ME, scope=scope, window_s=WINDOW_S, **options)


async def test_the_scan_reads_what_is_owed_oldest_first(scanned: AsyncSession) -> None:
    rows = MessageRows(table=SCANNED, key=("scope", "id"), body="body", extra=("id", "flag"))
    late = {**OWED, "owner_key": DEAD_READER, "ending": "unknown", "created_at": _day(3)}
    middle = {**MARKED, "owner_key": DEAD_WRITER, "pass_seen_at": JUST_NOW, "created_at": _day(2)}
    early = {**WAITING, "pass_seen_at": None, "body": None, "created_at": _day(1)}
    for key, row in ((A, late), (B, middle), (C, early)):
        await _put(scanned, key, row, SCANNED)
    seen_at = (await _row(scanned, B, SCANNED))["pass_seen_at"]
    found = await _scan(scanned, rows)
    assert [row.stamped for row in found] == [False, True, True]
    assert found == [
        Owed(
            key=("s", "c"),
            created_at=_day(1),
            owner_key=ME,
            waiting=True,
            ending=None,
            decided_at=None,
            marked=None,
            seen_at=None,
            window_closed=False,
            mine=True,
            owner_writer=True,
            body=None,
            extra={"id": "c", "flag": True},
        ),
        Owed(
            key=("s", "b"),
            created_at=_day(2),
            owner_key=DEAD_WRITER,
            waiting=True,
            ending=None,
            decided_at=None,
            marked=OFFER,
            seen_at=seen_at,
            window_closed=False,
            mine=False,
            owner_writer=True,
            body={"text": "hi"},
            extra={"id": "b", "flag": True},
        ),
        Owed(
            key=("s", "a"),
            created_at=_day(3),
            owner_key=DEAD_READER,
            waiting=False,
            ending="unknown",
            decided_at=LONG_AGO,
            marked=None,
            seen_at=LONG_AGO,
            window_closed=True,
            mine=False,
            owner_writer=False,
            body={"text": "hi"},
            extra={"id": "a", "flag": True},
        ),
    ]


async def test_the_scan_puts_messages_of_one_moment_in_key_order(scanned: AsyncSession) -> None:
    for key in (B, C, A):
        await _put(scanned, key, {**WAITING, "created_at": _day(1)}, SCANNED)
    found = await _scan(scanned, MessageRows(table=SCANNED, key=("scope", "id")))
    assert [row.key for row in found] == [A, B, C]


async def test_a_page_of_the_scan_goes_on_behind_the_last_message_of_the_one_before(
    scanned: AsyncSession,
) -> None:
    rows = MessageRows(table=SCANNED, key=("scope", "id"))
    for name, day in {"e": 1, "a": 2, "d": 2, "b": 2, "c": 3}.items():
        await _put(scanned, ("s", name), {**WAITING, "created_at": _day(day)}, SCANNED)
    pages: list[str] = []
    last: Owed | None = None
    for _ in range(4):
        page = await _scan(scanned, rows, after=last, limit=2)
        pages.append("".join(row.key[1] for row in page))
        last = page[-1] if page else last
    assert pages == ["ea", "bd", "c", ""]


async def test_a_scan_as_of_a_moment_judges_arrivals_and_windows_then(
    scanned: AsyncSession,
) -> None:
    """A window of one minute that closed between the two moments, and a message in between."""
    rows = MessageRows(table=SCANNED, key=("scope", "id"))
    noon = _day(2)
    seen = noon - MINUTE / 2
    await _put(scanned, A, {**WAITING, "created_at": _day(1), "pass_seen_at": seen}, SCANNED)
    await _put(scanned, B, {**WAITING, "created_at": noon, "pass_seen_at": seen}, SCANNED)
    await _put(scanned, C, {**WAITING, "created_at": noon + MINUTE, "pass_seen_at": seen}, SCANNED)
    then = await _scan(scanned, rows, as_of=noon)
    assert [(row.key, row.window_closed) for row in then] == [(A, False), (B, False)]
    later = await _scan(scanned, rows, as_of=noon + 2 * MINUTE)
    assert [(row.key, row.window_closed) for row in later] == [(A, True), (B, True), (C, True)]


async def test_a_window_that_started_after_the_moment_of_a_scan_is_judged_now(
    scanned: AsyncSession,
) -> None:
    rows = MessageRows(table=SCANNED, key=("scope", "id"))
    for key, seen in ((A, _day(2)), (B, _day(2) + MINUTE), (C, JUST_NOW)):
        await _put(scanned, key, {**OWED, "created_at": _day(1), "pass_seen_at": seen}, SCANNED)
    found = await _scan(scanned, rows, as_of=_day(2))
    assert [(row.key, row.window_closed) for row in found] == [(A, False), (B, True), (C, False)]


async def test_a_plan_of_the_scan_for_any_parameters_can_use_an_index_of_the_open_messages(
    scanned: AsyncSession, db_engine: AsyncEngine
) -> None:
    """Usable, no more: the plan is forced to be generic, and scans of the table are discouraged."""
    rows = MessageRows(table=SCANNED, key=("scope", "id"), body="body")
    await _put(scanned, A, {**OWED, "created_at": _day(1)}, SCANNED)
    with statements(db_engine) as sent:
        page = await _scan(scanned, rows, as_of=_day(2), limit=1)
        await _scan(scanned, rows, as_of=_day(2), after=page[0], limit=1)
    assert len(sent) == 2
    assert all("IN ('failed', 'unknown', 'refused')" in statement for statement in sent)
    await scanned.execute(
        text(
            f"CREATE INDEX open_messages ON {SCANNED.name} (created_at, scope, id) WHERE handled"
            " IS FALSE OR (shown_at IS NULL AND ending IN ('failed', 'unknown', 'refused'))"
        )
    )
    await scanned.execute(text("SET LOCAL enable_seqscan = off"))
    await scanned.execute(text("SET LOCAL plan_cache_mode = force_generic_plan"))
    connection = await scanned.connection()
    for statement in sent:
        values = ", ".join(["NULL"] * len(set(re.findall(r"\$\d+", statement))))
        await connection.exec_driver_sql(f"PREPARE a_scan AS {statement}")
        plan = await connection.exec_driver_sql(f"EXPLAIN EXECUTE a_scan({values})")
        assert "Index Scan using open_messages" in "\n".join(line for (line,) in plan)
        await connection.exec_driver_sql("DEALLOCATE a_scan")


async def test_the_scan_reads_an_offer_of_my_own_whatever_i_am(scanned: AsyncSession) -> None:
    await _me_is(scanned, mode="reader")
    await _put(scanned, A, {**MARKED, "created_at": _day(1)}, SCANNED)
    [row] = await _scan(scanned, MessageRows(table=SCANNED, key=("scope", "id")))
    assert (row.key, row.marked, row.owner_writer) == (A, OFFER, False)


async def test_the_scan_of_a_table_without_a_body_or_further_columns(scanned: AsyncSession) -> None:
    await _put(scanned, A, {**WAITING, "created_at": _day(1)}, SCANNED)
    [row] = await _scan(scanned, MessageRows(table=SCANNED, key=("scope", "id")))
    assert (row.body, row.extra) == (None, {})


@pytest.mark.parametrize(
    ("key", "row"),
    [
        (A, {**WAITING, "picker_id": OTHER}),
        (A, {**OWED, "shown_at": LONG_AGO}),
        (A, {**OWED, "ending": "card"}),
        (A, {**OWED, "ending": "taken"}),
        (A, {**OWED, "ending": "expired"}),
        (A, {**OWED, "ending": None}),
        (A, {**WAITING, "owner_key": LIVE_WRITER}),
        (A, {**OWED, "owner_key": LIVE_READER}),
        (A, {**WAITING, "owner_key": None}),
        (A, {**OWED, "owner_key": None}),
        (A, {**WAITING, "owner_key": DEAD_READER}),
        (A, {**MARKED, "owner_key": DEAD_READER}),
        (A, {**WAITING, "owner_key": UNREGISTERED}),
        (A, {**WAITING, "owner_key": UNREGISTERED, "ending": "failed"}),
        (("another scope", "a"), WAITING),
    ],
    ids=[
        "behind a picker",
        "shown",
        "at a card",
        "taken",
        "expired",
        "decided by an old release",
        "waiting under a live process",
        "a live process's notice",
        "no owner",
        "no owner, a notice",
        "waiting under a dead reader",
        "offered by a dead reader",
        "waiting under an old release",
        "reopened by an old release",
        "out of scope",
    ],
)
async def test_the_scan_leaves_out(scanned: AsyncSession, key: Key, row: Mapping[str, Any]) -> None:
    await _put(scanned, key, {**row, "created_at": _day(1)}, SCANNED)
    assert await _scan(scanned, MessageRows(table=SCANNED, key=("scope", "id"))) == []


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (WAITING, Now(ending=None, decided_at=None, seen_at=LONG_AGO)),
        (UNSEEN, Now(ending=None, decided_at=None, seen_at=None)),
        ({**WAITING, "handled": True}, None),
        ({**WAITING, "owner_key": LIVE_WRITER}, None),
        (MARKED, None),
    ],
    ids=["mine", "mine, not stamped", "decided", "another process's", "offered"],
)
async def test_whether_a_message_still_waits_here(
    db: AsyncSession, row: Mapping[str, Any], expected: Now | None
) -> None:
    await _put(db, A, row)
    await _put(db, B, WAITING)
    assert await still_waiting(db, ROWS, A, me=ME) == expected
    assert await still_waiting(db, ROWS, C, me=ME) is None, "a message with no row"
    await _me_is(db, alive=False)
    assert await still_waiting(db, ROWS, B, me=ME) is None, "a process that counts as dead"


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (OWED, Now(ending="failed", decided_at=LONG_AGO, seen_at=LONG_AGO)),
        (
            {**OWED, "ending": "unknown", "pass_seen_at": None},
            Now(ending="unknown", decided_at=LONG_AGO, seen_at=None),
        ),
        ({**OWED, "shown_at": LONG_AGO}, None),
        ({**OWED, "ending": "expired"}, None),
        ({**OWED, "ending": None}, None),
        ({**OWED, "handled": False}, None),
        ({**OWED, "owner_key": LIVE_WRITER}, None),
    ],
    ids=["mine", "not stamped", "shown", "expired", "old release", "waiting", "another process's"],
)
async def test_whether_a_notice_is_still_owed_here(
    db: AsyncSession, row: Mapping[str, Any], expected: Now | None
) -> None:
    await _put(db, A, row)
    await _put(db, B, OWED)
    before = await _clock(db)
    found = await still_owed(db, ROWS, A, me=ME)
    after = await _clock(db)
    assert found == expected
    if found is None or found.seen_at is None:
        assert found is None or found.age is None
    else:
        assert found.age is not None
        assert before <= found.seen_at + found.age <= after, "its age is the database's"
    assert await still_owed(db, ROWS, C, me=ME) is None, "a message with no row"
    await _me_is(db, alive=False)
    assert await still_owed(db, ROWS, B, me=ME) is None, "a process that counts as dead"


@pytest.mark.parametrize("name", ["still_waiting", "still_owed"])
async def test_a_look_again_waits_out_the_write_under_way(
    sessions: async_sessionmaker[AsyncSession], name: str
) -> None:
    waiting = name == "still_waiting"
    async with sessions.begin() as session:
        await _put(session, A, WAITING if waiting else OWED, SHARED)

    async def finish(session: AsyncSession) -> None:
        write = (
            decide(session, SHARED_ROWS, [A], me=ME, ending="failed")
            if waiting
            else confirm(session, SHARED_ROWS, [A], me=ME)
        )
        assert await write == [A]

    look = still_waiting if waiting else still_owed
    assert (
        await run_behind(
            sessions, hold=finish, run=lambda session: look(session, SHARED_ROWS, A, me=ME)
        )
        is None
    )


@pytest.mark.parametrize(
    ("owner", "expected"),
    [
        (LIVE_WRITER, (True, True)),
        (LIVE_READER, (True, False)),
        (DEAD_WRITER, (False, True)),
        (DEAD_READER, (False, False)),
        (UNREGISTERED, (False, False)),
    ],
)
async def test_where_a_process_stands(
    db: AsyncSession, owner: int, expected: tuple[bool, bool]
) -> None:
    assert await standing(db, me=owner) == expected


@asynccontextmanager
async def _holding_the_lock(engine: AsyncEngine, owner: int) -> AsyncIterator[None]:
    async with async_sessionmaker(engine)() as holder:
        await holder.execute(text("SELECT pg_advisory_lock(:key)"), {"key": owner})
        try:
            yield
        finally:
            await holder.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": owner})


async def test_an_owner_holding_its_lock_is_alive_in_the_statement(
    db: AsyncSession, db_nullpool_engine: AsyncEngine
) -> None:
    """Advisory locks are database-wide, so these keys are this run's own."""
    holder = (1 << 62) | randbits(60)
    await _put(db, A, {**WAITING, "owner_key": holder})
    await _put(db, B, {**WAITING, "owner_key": holder})
    async with _holding_the_lock(db_nullpool_engine, holder):
        assert await take_over(db, ROWS, [A, B], me=ME, owner=holder) == [], (
            "its lock protects its rows"
        )
        assert await decide(db, ROWS, [A], me=holder, ending="failed") == [A], "and is its fence"
    assert await decide(db, ROWS, [B], me=holder, ending="failed") == []
    assert await take_over(db, ROWS, [B], me=ME, owner=holder) == [B]


async def test_a_discord_heartbeat_is_alive_in_the_statement(db: AsyncSession) -> None:
    await _put(db, A, {**WAITING, "owner_key": UNREGISTERED})
    await db.execute(
        text(
            "INSERT INTO discord_worker_heartbeats (owner_key, seen_at) "
            "VALUES (:key, clock_timestamp() - interval '120 seconds')"
        ),
        {"key": UNREGISTERED},
    )
    assert await take_over(db, ROWS, [A], me=ME, owner=UNREGISTERED) == []
    await db.execute(
        text(
            "UPDATE discord_worker_heartbeats SET seen_at = clock_timestamp() - interval '181 seconds'"
        )
    )
    assert await take_over(db, ROWS, [A], me=ME, owner=UNREGISTERED) == [A]


async def test_one_call_takes_only_the_rows_of_the_owner_it_names(db: AsyncSession) -> None:
    for key, owner in ((A, DEAD_WRITER), (B, LIVE_WRITER), (C, DEAD_WRITER)):
        await _put(db, key, {**WAITING, "owner_key": owner})
    assert set(await take_over(db, ROWS, [A, B, C], me=ME, owner=DEAD_WRITER)) == {A, C}
    assert (await _row(db, B))["owner_key"] == LIVE_WRITER


async def _lock(session: AsyncSession, *keys: Key) -> list[Key]:
    """Lock the rows nobody else holds, and say which those were."""
    free = await session.execute(
        select(SHARED.c.scope, SHARED.c.id)
        .where(tuple_(SHARED.c.scope, SHARED.c.id).in_(keys))
        .with_for_update(skip_locked=True)
    )
    return [tuple(row) for row in free]


async def test_a_process_stopped_while_it_waits_for_the_row_decides_nothing(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions.begin() as session:
        await _put(session, A, WAITING, SHARED)

    async def stop(_holder: AsyncSession) -> None:
        async with sessions.begin() as session:
            await stop_worker(session, owner_key=ME)

    decided = await run_behind(
        sessions,
        hold=lambda session: _lock(session, A),
        run=lambda session: decide(session, SHARED_ROWS, [A], me=ME, ending="failed"),
        meanwhile=stop,
    )
    assert decided == []
    async with sessions() as session:
        assert await _row(session, A, SHARED) == WAITING


async def test_a_process_that_started_during_the_wait_keeps_the_row_it_took(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions.begin() as session:
        await _put(session, A, {**WAITING, "owner_key": DEAD_WRITER}, SHARED)

    async def start_and_take(holder: AsyncSession) -> None:
        async with sessions.begin() as session:
            await register_worker(session, owner_key=NEWCOMER, platform="test", mode="writer")
        assert await take_over(holder, SHARED_ROWS, [A], me=NEWCOMER, owner=DEAD_WRITER) == [A]

    taken = await run_behind(
        sessions,
        hold=lambda session: _lock(session, A),
        run=lambda session: take_over(session, SHARED_ROWS, [A], me=ME, owner=DEAD_WRITER),
        meanwhile=start_and_take,
    )
    assert taken == []
    async with sessions() as session:
        assert (await _row(session, A, SHARED))["owner_key"] == NEWCOMER


async def test_an_owner_that_beats_during_the_wait_keeps_its_row(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    row = {**WAITING, "owner_key": DEAD_WRITER}
    async with sessions.begin() as session:
        await _put(session, A, row, SHARED)

    async def beat(_holder: AsyncSession) -> None:
        # Sent just inside the grace, committed after it.
        async with sessions.begin() as session:
            await session.execute(
                text(
                    "UPDATE message_workers SET last_seen_at = clock_timestamp() WHERE owner_key = :key"
                ),
                {"key": DEAD_WRITER},
            )

    taken = await run_behind(
        sessions,
        hold=lambda session: _lock(session, A),
        run=lambda session: take_over(session, SHARED_ROWS, [A], me=ME, owner=DEAD_WRITER),
        meanwhile=beat,
    )
    assert taken == []
    async with sessions() as session:
        assert await _row(session, A, SHARED) == row


async def test_a_process_stopped_while_it_waits_for_its_registration_takes_nothing(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    row = {**WAITING, "owner_key": DEAD_WRITER}
    async with sessions.begin() as session:
        await _put(session, A, row, SHARED)
    taken = await run_behind(
        sessions,
        hold=lambda session: session.execute(
            text("SELECT 1 FROM message_workers WHERE owner_key = :me FOR UPDATE"), {"me": ME}
        ),
        run=lambda session: take_over(session, SHARED_ROWS, [A], me=ME, owner=DEAD_WRITER),
        meanwhile=lambda holder: stop_worker(holder, owner_key=ME),
    )
    assert taken == []
    async with sessions() as session:
        assert await _row(session, A, SHARED) == row


async def test_a_failed_turn_waits_out_its_own_hand_over(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions.begin() as session:
        await _put(session, A, WAITING, SHARED)
    result = await run_behind(
        sessions,
        hold=lambda session: decide_at_card(session, SHARED_ROWS, [A], me=ME, intent_id=OFFER),
        run=lambda session: live_failure(session, SHARED_ROWS, [A], me=ME, bodies={A: BODY}),
    )
    assert result == LiveFailure(decided=[A], others=[], missing=[])
    async with sessions() as session:
        row = await _row(session, A, SHARED)
    assert (row["ending"], row["shown_at"], row["body"]) == ("failed", None, BODY)


type Write = Callable[[AsyncSession, Callable[[], bool]], Awaitable[object]]

#: Each write that asks its caller again under the row's lock: how A and B start, the write, and
#: its answer when the caller says no.
CALLED_OFF: dict[str, tuple[Mapping[str, Any], Write, object]] = {
    "decide": (
        WAITING,
        lambda db, go: decide(db, SHARED_ROWS, [A, B], me=ME, ending="failed", proceed=go),
        [],
    ),
    "reserve_offer": (
        WAITING,
        lambda db, go: reserve_offer(db, SHARED_ROWS, A, me=ME, intent_id=OFFER, proceed=go),
        False,
    ),
    "decide_at_card": (
        WAITING,
        lambda db, go: decide_at_card(db, SHARED_ROWS, [A, B], me=ME, intent_id=OFFER, proceed=go),
        {A, B},
    ),
    "take_over": (
        {**WAITING, "owner_key": DEAD_WRITER},
        lambda db, go: take_over(db, SHARED_ROWS, [A, B], me=ME, owner=DEAD_WRITER, proceed=go),
        [],
    ),
    "adopt": (
        {**OWED, "owner_key": DEAD_WRITER},
        lambda db, go: adopt(db, SHARED_ROWS, [A, B], me=ME, owner=DEAD_WRITER, proceed=go),
        [],
    ),
    "fail_dead": (
        {**WAITING, "owner_key": DEAD_WRITER},
        lambda db, go: fail_dead(db, SHARED_ROWS, [A, B], me=ME, owner=DEAD_WRITER, proceed=go),
        [],
    ),
    "uncertain": (
        {**MARKED, "owner_key": DEAD_WRITER},
        lambda db, go: uncertain(db, SHARED_ROWS, [A, B], me=ME, owner=DEAD_WRITER, proceed=go),
        [],
    ),
    "expire": (
        {**OWED, "owner_key": DEAD_WRITER},
        lambda db, go: expire(
            db, SHARED_ROWS, [A, B], me=ME, owner=DEAD_WRITER, window_s=600, proceed=go
        ),
        [],
    ),
    "stamp": (
        {**WAITING, "owner_key": DEAD_WRITER, "pass_seen_at": None},
        lambda db, go: stamp(
            db,
            SHARED_ROWS,
            A,
            owner=DEAD_WRITER,
            handled=False,
            ending=None,
            offered_intent_id=None,
            decided_at=None,
            proceed=go,
        ),
        None,
    ),
}


@pytest.mark.parametrize("name", CALLED_OFF)
@pytest.mark.parametrize("goes_on", [True, False])
async def test_a_caller_can_call_its_write_off_until_the_row_is_locked(
    sessions: async_sessionmaker[AsyncSession], name: str, goes_on: bool
) -> None:
    start, write, refused = CALLED_OFF[name]
    async with sessions.begin() as session:
        for key in (A, B):
            await _put(session, key, start, SHARED)
    wanted = True

    async def change_its_mind(_holder: AsyncSession) -> None:
        nonlocal wanted
        wanted = goes_on

    result = await run_behind(
        sessions,
        hold=lambda session: _lock(session, A),
        run=lambda session: write(session, lambda: wanted),
        meanwhile=change_its_mind,
    )
    assert (result == refused) is not goes_on
    async with sessions() as session:
        assert (await _row(session, A, SHARED) == start) is not goes_on
        if not goes_on:
            assert await _row(session, B, SHARED) == start


async def test_overlapping_writers_lock_in_key_order_whatever_order_they_ask_in(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Stored B before A and read in stored order, only the statement's own order puts A first."""
    async with sessions.begin() as session:
        await _put(session, B, WAITING, SHARED)
        await _put(session, A, WAITING, SHARED)

    async def write(session: AsyncSession, keys: list[Key]) -> list[Key]:
        await session.execute(
            text(
                "SELECT set_config('enable_indexscan', 'off', true), "
                "set_config('enable_bitmapscan', 'off', true)"
            )
        )
        return await decide(session, SHARED_ROWS, keys, me=ME, ending="failed")

    second: asyncio.Task[list[Key]] | None = None

    async def ask_the_other_way_round(_holder: AsyncSession) -> None:
        nonlocal second
        async with sessions() as session:
            assert await _lock(session, A) == [], "the first writer holds A while it waits for B"

        async def other() -> list[Key]:
            async with sessions.begin() as session:
                return await write(session, [A, B])

        second = asyncio.create_task(other())

    try:
        first = await run_behind(
            sessions,
            hold=lambda session: _lock(session, B),
            run=lambda session: write(session, [B, A]),
            meanwhile=ask_the_other_way_round,
        )
        assert second is not None
        async with hang_limit("the second writer to finish"):
            assert (set(first), await second) == ({A, B}, [])
    finally:
        if second is not None:
            second.cancel()
            await asyncio.gather(second, return_exceptions=True)


@pytest.mark.parametrize("name", ["decide", "live_failure"])
async def test_a_message_that_appears_during_the_wait_is_not_written(
    sessions: async_sessionmaker[AsyncSession], name: str
) -> None:
    async with sessions.begin() as session:
        await _put(session, B, WAITING, SHARED)

    async def insert_a(_holder: AsyncSession) -> None:
        async with sessions.begin() as session:
            await _put(session, A, WAITING, SHARED)

    async def write(session: AsyncSession) -> object:
        if name == "decide":
            return await decide(session, SHARED_ROWS, [A, B], me=ME, ending="failed")
        return await live_failure(session, SHARED_ROWS, [A, B], me=ME)

    result = await run_behind(
        sessions, hold=lambda session: _lock(session, B), run=write, meanwhile=insert_a
    )
    assert result == ([B] if name == "decide" else LiveFailure([B], [], [A]))
    async with sessions() as session:
        assert await _row(session, A, SHARED) == WAITING
        assert (await _row(session, B, SHARED))["ending"] == "failed"


@pytest.mark.parametrize(
    ("name", "start"),
    [
        ("take_over", WAITING),
        ("fail_dead", WAITING),
        ("uncertain", MARKED),
        ("adopt", OWED),
        ("silence", OWED),
        ("expire", OWED),
    ],
)
async def test_a_prune_waits_for_the_rows_a_process_is_being_given(
    sessions: async_sessionmaker[AsyncSession], name: str, start: Mapping[str, Any]
) -> None:
    """The process stops before its write commits, so only that write can save its entry."""
    recover: dict[str, Callable[[AsyncSession], Awaitable[list[Key]]]] = {
        "take_over": lambda db: take_over(db, SHARED_ROWS, [A], me=NEWCOMER, owner=DEAD_WRITER),
        "fail_dead": lambda db: fail_dead(db, SHARED_ROWS, [A], me=NEWCOMER, owner=DEAD_WRITER),
        "uncertain": lambda db: uncertain(db, SHARED_ROWS, [A], me=NEWCOMER, owner=DEAD_WRITER),
        "adopt": lambda db: adopt(db, SHARED_ROWS, [A], me=NEWCOMER, owner=DEAD_WRITER),
        "silence": lambda db: silence(db, SHARED_ROWS, [A], me=NEWCOMER, owner=DEAD_WRITER),
        "expire": lambda db: expire(
            db, SHARED_ROWS, [A], me=NEWCOMER, owner=DEAD_WRITER, window_s=WINDOW_S
        ),
    }
    async with sessions.begin() as session:
        await register_worker(session, owner_key=NEWCOMER, platform="pruned", mode="writer")
        await _put(session, A, {**start, "owner_key": DEAD_WRITER}, SHARED)

    async def take_then_stop(holder: AsyncSession) -> None:
        assert await recover[name](holder) == [A]
        async with hang_limit("a stop beside the open write"), sessions.begin() as session:
            await stop_worker(session, owner_key=NEWCOMER)

    pruned = await run_behind(
        sessions,
        hold=take_then_stop,
        run=lambda session: prune_workers(session, platform="pruned", rows=SHARED_ROWS),
    )
    assert pruned == 0
    async with sessions() as session:
        assert await session.scalar(select(writer(NEWCOMER))) is True
        assert (await _row(session, A, SHARED))["owner_key"] == NEWCOMER


async def test_a_turn_that_lost_a_message_keeps_the_callers_pending_objects(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions.begin() as session:
        session.add(MessageWorker(owner_key=NEWCOMER, platform="test", mode="reader"))
        lost = await decide_at_card(session, SHARED_ROWS, [A], me=ME, intent_id=None)
        assert lost == {A}
    async with sessions() as session:
        assert await session.get(MessageWorker, NEWCOMER) is not None


@pytest.mark.parametrize(
    ("start", "answer", "offered"),
    [
        (MARKED, "cleared", True),
        (WAITING, "unmarked", False),
        ({**MARKED, "offered_intent_id": OTHER}, "gone", False),
        ({**MARKED, "owner_key": LIVE_WRITER}, "gone", True),
        ({**WAITING, "owner_key": LIVE_WRITER}, "gone", False),
        ({**MARKED, "handled": True, "ending": "taken"}, "gone", False),
        (None, "gone", False),
    ],
    ids=["marked", "unmarked", "another offer", "theirs, marked", "theirs", "taken", "no row"],
)
async def test_an_offer_is_withdrawn_or_said_to_be_gone(
    db: AsyncSession, start: Mapping[str, Any] | None, answer: str, offered: bool
) -> None:
    if start is not None:
        await _put(db, A, start)
    assert await still_offered(db, ROWS, A, intent_id=OFFER) is offered
    assert await release_offer(db, ROWS, A, me=ME, intent_id=OFFER) == answer
    if start is not None:
        after = {**WAITING, "pass_seen_at": None} if answer == "cleared" else start
        assert await _row(db, A) == after


@pytest.mark.parametrize("name", ["release_offer", "still_offered"])
async def test_reading_an_offer_waits_for_a_mark_that_is_committing(
    sessions: async_sessionmaker[AsyncSession], name: str
) -> None:
    async with sessions.begin() as session:
        await _put(session, A, WAITING, SHARED)

    async def read(session: AsyncSession) -> object:
        if name == "release_offer":
            return await release_offer(session, SHARED_ROWS, A, me=ME, intent_id=OFFER)
        return await still_offered(session, SHARED_ROWS, A, intent_id=OFFER)

    result = await run_behind(
        sessions,
        hold=lambda session: reserve_offer(session, SHARED_ROWS, A, me=ME, intent_id=OFFER),
        run=read,
    )
    assert result == ("cleared" if name == "release_offer" else True)
