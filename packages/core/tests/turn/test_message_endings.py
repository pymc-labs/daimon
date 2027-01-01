"""How the pass and the handlers finish a message, against a real database.

Every write commits to a real table that the `sessions` fixture creates and drops; only the
platform is a stand-in. A notice window is closed by the stamp a row starts with.
"""

import asyncio
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager, contextmanager, suppress
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NoReturn

import pytest
import structlog
from daimon.core.stores.message_endings import (
    Key,
    MessageRows,
    Owed,
    adopt,
    confirm,
    decide_at_card,
    take_over,
)
from daimon.core.turn.message_endings import (
    Abandoned,
    Bag,
    CloseAborted,
    HeldKeys,
    MessagePass,
    Notice,
    Say,
    end,
    start_live_failure,
    within,
)
from daimon.testing.db import statements
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import StoppedClock, stopped_clock
from sqlalchemy import Column, ColumnElement, DateTime, event, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import configure_mappers
from sqlalchemy.util import await_only
from structlog.testing import capture_logs

from ..stores.row_lock_race import backend
from ..stores.test_message_endings import (
    AT_CARD,
    BODY,
    DEAD_READER,
    DEAD_WRITER,
    JUST_NOW,
    LIVE_WRITER,
    LONG_AGO,
    MARKED,
    ME,
    OFFER,
    UNREGISTERED,
    A,
    B,
    C,
    _clock,
    _day,
    _me_is,
    _put,
    _register_processes,
    _row,
    _table,
)
from ..stores.test_message_endings import OWED as STAMPED_NOTICE
from ..stores.test_message_endings import WAITING as STAMPED_WAITING

TABLE = _table(
    "message_pass_shared",
    more=(Column("created_at", DateTime(timezone=True), server_default=func.clock_timestamp()),),
)
ROWS = MessageRows(
    table=TABLE,
    key=("scope", "id"),
    body="body",
    intent="intent_id",
    on_takeover={"flag": False},
    extra=("flag",),
)
#: Rows no pass has seen yet; the imported ones carry a stamp whose window closed long ago.
WAITING = {**STAMPED_WAITING, "pass_seen_at": None}
OFFERED = {**MARKED, "pass_seen_at": None}
NOTICE = {**STAMPED_NOTICE, "pass_seen_at": None}
OWED_SINCE_NOW = {**STAMPED_NOTICE, "pass_seen_at": JUST_NOW}

Database = Literal[
    "answers", "raises", "hangs", "commits, then raises", "commits, then hangs", "ends late"
]
#: Awaited before the transaction starts; it can hold it up, or raise.
Gate = Callable[[], Awaitable[object]]


class DatabaseDown(ConnectionError):
    """What a refused or lost connection raises."""


class Refused(Exception):
    """An error that another try does not clear."""


async def _nothing() -> None:
    pass


async def _yes() -> bool:
    return True


class StandIn:
    """A platform with settable answers that writes down what it was asked, in order."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions
        self.rows = ROWS
        self.me = ME
        self.held = HeldKeys()
        self.replays = False
        self.recent = True
        self.permission: Literal["yes", "no", "unknown"] = "yes"
        self.answer: Literal["taken", "not_taken", "undecided"] = "undecided"
        self.delivers = True
        self.starts = True
        self.judged_dead = False
        #: Whether this process may still take work.
        self.acts = True
        #: How often it was asked whether a page may be read, and how it answers.
        self.asked_to_scan = 0
        self.scanning: Callable[[], Awaitable[bool]] = _yes
        #: What the next transactions do; after these the database answers.
        self.database: list[Database | Gate] = []
        #: Called when the transaction of this number, counted from 1, has committed.
        self.committed: dict[int, Callable[[], object]] = {}
        #: Platform calls alone, and the same with each transaction's start among them.
        self.calls: list[str] = []
        self.order: list[str] = []
        self.told_keys: list[Key] = []
        #: A list here gets the PostgreSQL backend of each transaction, in order.
        self.backends: list[int] | None = None
        self.swept: list[set[Key]] = []
        self.sweeping: Callable[[], Awaitable[object]] = _nothing
        self.margins: list[float] = []
        #: Rules every platform call must meet; the fixture fails the test on any entry.
        self.faults: list[str] = []
        self.open = 0
        self.asked_to_post = asyncio.Event()
        self.may_answer = asyncio.Event()
        self.may_answer.set()
        self.hanging = asyncio.Event()
        self.hung_cancelled = asyncio.Event()
        self.socket_closes = asyncio.Event()
        self.hung_ended = asyncio.Event()
        #: What does not hear its cancel goes on from here; the fixture ends it at the latest.
        self.deaf = asyncio.Event()
        self.deaf_may_go_on = asyncio.Event()

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        self.order.append("transaction")
        number = self.order.count("transaction")
        does = self.database.pop(0) if self.database else "answers"
        if callable(does):
            await does()
        if does == "raises":
            raise DatabaseDown
        if does == "hangs":
            await self._hang()
        self.open += 1
        try:
            async with self._session(late=does == "ends late") as session:
                if self.backends is not None:
                    self.backends.append(await backend(session))
                yield session
        finally:
            self.open -= 1
        self.committed.get(number, lambda: None)()
        if does == "commits, then raises":
            raise DatabaseDown
        if does == "commits, then hangs":  # In a task that a cancel does not reach.
            self.hanging.set()
            await asyncio.shield(asyncio.create_task(self.socket_closes.wait()))

    @asynccontextmanager
    async def _session(self, *, late: bool) -> AsyncIterator[AsyncSession]:
        """`late`: the commit and the close wait for the socket, in a task no cancel reaches."""
        if not late:
            async with self.sessions.begin() as session:
                yield session
            return
        begin = self.sessions.begin()
        yield await begin.__aenter__()

        async def leave() -> None:
            self.hanging.set()
            await self.socket_closes.wait()
            await begin.__aexit__(None, None, None)

        await asyncio.shield(asyncio.create_task(leave()))

    async def _hang(self) -> None:
        """Until cancelled, and then until the test lets the socket close."""
        self.hanging.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.hung_cancelled.set()
            await self.socket_closes.wait()
            self.hung_ended.set()

    def in_scope(self) -> ColumnElement[bool]:
        return TABLE.c.scope == "s"

    async def may_scan(self) -> bool:
        self.asked_to_scan += 1
        return await self.scanning()

    async def may_post(self, row: Owed) -> Literal["yes", "no", "unknown"]:
        self._called("may_post", row)
        self.asked_to_post.set()
        await self.may_answer.wait()
        return self.permission

    async def tell(self, row: Owed, notice: Notice) -> bool:
        self._called(f"tell {notice}", row)
        self.told_keys.append(row.key)
        return self.delivers

    async def ask(self, row: Owed) -> Literal["taken", "not_taken", "undecided"]:
        self._called("ask", row)
        return self.answer

    def forget(self, row: Owed) -> None:
        self._called("forget", row)

    async def sweep(self, marked: Collection[Key]) -> None:
        self.swept.append(set(marked))
        await self.sweeping()

    def replayable(self, row: Owed) -> bool:
        return self.recent

    async def replay(self, row: Owed) -> bool:
        self._called("replay", row)
        if row.body != BODY:
            self.faults.append("a replay without the stored inbound")
        return self.starts

    def may_act(self) -> bool:
        return self.acts

    def may_be_judged_dead(self, margin_s: float) -> bool:
        self.margins.append(margin_s)
        return self.judged_dead

    def _called(self, name: str, row: Owed) -> None:
        self.calls.append(name)
        self.order.append(name)
        if self.open:
            self.faults.append(f"{name} inside a transaction")
        if not self.held.held(row.key):
            self.faults.append(f"{name} without a token")

    def say(self, delivered: bool | BaseException = True) -> Say:
        async def tell_live(wording: Literal["failed", "uncertain"]) -> bool:
            self.calls.append(f"say {wording}")
            self.order.append(f"say {wording}")
            if self.open:
                self.faults.append("say inside a transaction")
            if isinstance(delivered, BaseException):
                raise delivered
            return delivered

        return tell_live


@pytest.fixture
async def sessions(
    db_clean: None, db_committing_engine: AsyncEngine
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    async with db_committing_engine.begin() as connection:
        await connection.run_sync(lambda sync: TABLE.create(sync, checkfirst=False))
    try:
        factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
        async with factory.begin() as session:
            await _register_processes(session)
        yield factory
    finally:
        async with db_committing_engine.begin() as connection:
            await connection.run_sync(lambda sync: TABLE.drop(sync, checkfirst=False))


@pytest.fixture
async def platform(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[StandIn]:
    # SQLAlchemy does this once, at the first query of a model. That can take seconds on a busy
    # machine, and inside a transaction of the pass they would count against its real limit.
    configure_mappers()
    stand_in = StandIn(sessions)
    yield stand_in
    stand_in.socket_closes.set()
    stand_in.deaf_may_go_on.set()
    if stand_in.hung_cancelled.is_set():
        async with hang_limit("the abandoned record call to end"):
            await stand_in.hung_ended.wait()
    async with hang_limit("every transaction to end"):
        await _until(lambda: stand_in.open == 0)
    assert stand_in.faults == []


async def _start(platform: StandIn, rows: Mapping[Key, Mapping[str, Any]]) -> None:
    async with platform.sessions.begin() as session:
        for key, row in rows.items():
            await _put(session, key, row, TABLE)


async def _read(platform: StandIn, key: Key = A) -> dict[str, Any]:
    async with platform.sessions() as session:
        row = await _row(session, key, TABLE)
    del row["created_at"]
    return row


async def _now(platform: StandIn) -> datetime:
    async with platform.sessions() as session:
        return await _clock(session)


async def _assert_row(
    platform: StandIn, since: datetime, expected: Mapping[str, Any], key: Key = A
) -> None:
    """The whole row; `JUST_NOW` stands for a time written since `since`."""
    row, until = await _read(platform, key), await _now(platform)
    for name, value in expected.items():
        if value == JUST_NOW:
            assert row[name] is not None, f"{name} was not written"
            assert since <= row[name] <= until, f"{name} was written during the call"
            row[name] = JUST_NOW
    assert row == expected


async def _me(platform: StandIn, *, mode: str = "writer", alive: bool = True) -> None:
    async with platform.sessions.begin() as session:
        await _me_is(session, mode=mode, alive=alive)


async def _the_other_dies(platform: StandIn) -> None:
    async with platform.sessions.begin() as session:
        dead = "UPDATE message_workers SET last_seen_at = NULL WHERE owner_key = :owner"
        await session.execute(text(dead), {"owner": LIVE_WRITER})


#: What a row looks like once its notice was delivered.
SHOWN = {"owner_key": ME, "handled": True, "shown_at": JUST_NOW, "pass_seen_at": None, "body": None}
FAILED = {**SHOWN, "ending": "failed", "decided_at": JUST_NOW}
NOT_TAKEN = {**FAILED, "offered_intent_id": None}
UNKNOWN = {**SHOWN, "ending": "unknown", "decided_at": JUST_NOW}
EXPIRED = {
    "owner_key": ME,
    "handled": True,
    "ending": "expired",
    "decided_at": JUST_NOW,
    "pass_seen_at": None,
    "body": None,
}
SEEN = {"pass_seen_at": JUST_NOW}

NEVER_REPLAYS: dict[str, Any] = {"replays": False}
REPLAYS: dict[str, Any] = {"replays": True, "recent": True}
TOO_OLD: dict[str, Any] = {"replays": True, "recent": False}
KINDS = {"never replays": NEVER_REPLAYS, "replays": REPLAYS, "too old to replay": TOO_OLD}

type Expected = tuple[list[str], Mapping[str, Any]]

#: One round over one row, the same on every platform: the row, the settings of the
#: stand-in (`mode` is mine), the calls it makes, and the columns it changes.
ANY_PLATFORM: dict[str, tuple[Mapping[str, Any], Mapping[str, Any], Expected]] = {
    "my failed notice": (NOTICE, {}, (["may_post", "tell failed"], SHOWN)),
    "my unknown notice": (
        {**NOTICE, "ending": "unknown"},
        {},
        (["may_post", "tell unknown"], SHOWN),
    ),
    "my refused notice": (
        {**NOTICE, "ending": "refused"},
        {},
        (["may_post", "tell refused"], SHOWN),
    ),
    "a dead process's notice": (
        {**NOTICE, "owner_key": DEAD_READER},
        {},
        (["may_post", "tell failed"], SHOWN),
    ),
    "my notice, for a reader": (
        NOTICE,
        {"mode": "reader"},
        (["may_post", "tell failed"], SHOWN),
    ),
    "offered, mine, taken": (
        OFFERED,
        {"answer": "taken"},
        (
            ["ask", "forget"],
            {"handled": True, "ending": "taken", "decided_at": JUST_NOW, "body": None},
        ),
    ),
    "offered, mine, undecided": (OFFERED, {"answer": "undecided"}, (["ask"], SEEN)),
    "offered, a dead writer's": (
        {**OFFERED, "owner_key": DEAD_WRITER},
        {},
        (["may_post", "forget", "tell unknown"], UNKNOWN),
    ),
    "offered, a dead writer's, for a reader": (
        {**OFFERED, "owner_key": DEAD_WRITER},
        {"mode": "reader"},
        (["may_post", "forget", "tell unknown"], UNKNOWN),
    ),
    "offered, a dead reader's": ({**OFFERED, "owner_key": DEAD_READER}, {}, ([], {})),
    "finished by an old release": ({**NOTICE, "ending": None}, {}, ([], {})),
    "waiting, mine, for a reader": (WAITING, {"mode": "reader"}, ([], {})),
    "waiting, a dead reader's": ({**WAITING, "owner_key": DEAD_READER}, {}, ([], {})),
    "waiting, an old release's": ({**WAITING, "owner_key": UNREGISTERED}, {}, ([], {})),
    "my notice, window closed": (STAMPED_NOTICE, {}, ([], EXPIRED)),
    "a dead process's notice, window closed": (
        {**STAMPED_NOTICE, "owner_key": DEAD_READER},
        {},
        ([], EXPIRED),
    ),
    "waiting, a dead reader's, window closed": (
        {**STAMPED_WAITING, "owner_key": DEAD_READER},
        {},
        ([], {}),
    ),
    "offered, mine, window closed": (
        MARKED,
        {},
        (["ask", "forget", "may_post", "tell unknown"], UNKNOWN),
    ),
    "offered, mine, window closed, taken": (
        MARKED,
        {"answer": "taken"},
        (
            ["ask", "forget"],
            {
                "handled": True,
                "ending": "taken",
                "decided_at": JUST_NOW,
                "pass_seen_at": None,
                "body": None,
            },
        ),
    ),
    "offered, a dead writer's, window closed": (
        {**MARKED, "owner_key": DEAD_WRITER},
        {},
        (["forget", "may_post", "tell unknown"], UNKNOWN),
    ),
    "offered, a dead reader's, window closed": (
        {**MARKED, "owner_key": DEAD_READER},
        {},
        ([], {}),
    ),
}

#: The rows whose rule depends on whether the platform runs messages again.
BY_KIND: dict[str, tuple[Mapping[str, Any], Mapping[str, Any], Mapping[str, Expected]]] = {
    "waiting, mine": (
        WAITING,
        {},
        {
            "never replays": (["may_post", "tell failed"], FAILED),
            "replays": (["replay"], {}),
            "too old to replay": (["may_post", "tell not_held"], FAILED),
        },
    ),
    "waiting, a dead writer's": (
        {**WAITING, "owner_key": DEAD_WRITER},
        {},
        {
            "never replays": (["may_post", "tell failed"], FAILED),
            "replays": (["replay"], {"owner_key": ME, "flag": False}),
            "too old to replay": (["may_post", "tell not_held"], FAILED),
        },
    ),
    "waiting, a dead writer's, for a reader": (
        {**WAITING, "owner_key": DEAD_WRITER},
        {"mode": "reader"},
        {
            "never replays": (["may_post", "tell failed"], FAILED),
            "replays": (["may_post", "tell failed"], FAILED),
            "too old to replay": (["may_post", "tell not_held"], FAILED),
        },
    ),
    "waiting, mine, window closed": (
        STAMPED_WAITING,
        {},
        {
            "never replays": (["may_post", "tell failed"], FAILED),
            "replays": (["may_post", "tell not_held"], FAILED),
            "too old to replay": (["may_post", "tell not_held"], FAILED),
        },
    ),
    "waiting, a dead writer's, window closed": (
        {**STAMPED_WAITING, "owner_key": DEAD_WRITER},
        {},
        {
            "never replays": (["may_post", "tell failed"], FAILED),
            "replays": (["may_post", "tell not_held"], FAILED),
            "too old to replay": (["may_post", "tell not_held"], FAILED),
        },
    ),
    "offered, mine, not taken": (
        OFFERED,
        {"answer": "not_taken"},
        {
            "never replays": (["ask", "forget", "may_post", "tell failed"], NOT_TAKEN),
            "replays": (["ask", "forget", "replay"], {"offered_intent_id": None}),
            "too old to replay": (["ask", "forget", "may_post", "tell not_held"], NOT_TAKEN),
        },
    ),
    "offered, mine, window closed, not taken": (
        MARKED,
        {"answer": "not_taken"},
        {
            "never replays": (["ask", "forget", "may_post", "tell failed"], NOT_TAKEN),
            "replays": (
                ["ask", "forget", "replay"],
                {"offered_intent_id": None, "pass_seen_at": None},
            ),
            "too old to replay": (["ask", "forget", "may_post", "tell not_held"], NOT_TAKEN),
        },
    ),
}


async def _assert_round(
    platform: StandIn,
    start: Mapping[str, Any],
    settings: Mapping[str, Any],
    expected: Expected,
) -> None:
    for name, value in settings.items():
        if name == "mode":
            await _me(platform, mode=value)
        else:
            setattr(platform, name, value)
    await _start(platform, {A: start})
    since = await _now(platform)
    await MessagePass(platform).run_once()
    calls, changed = expected
    assert platform.calls == calls
    await _assert_row(platform, since, {**start, **changed})
    assert not platform.held.held(A)


@pytest.mark.parametrize("kind", ["never replays", "replays"])
@pytest.mark.parametrize("name", ANY_PLATFORM)
async def test_one_round_on_any_platform(platform: StandIn, name: str, kind: str) -> None:
    start, settings, expected = ANY_PLATFORM[name]
    await _assert_round(platform, start, {**KINDS[kind], **settings}, expected)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("name", BY_KIND)
async def test_one_round_where_replaying_matters(platform: StandIn, name: str, kind: str) -> None:
    start, settings, expected = BY_KIND[name]
    await _assert_round(platform, start, {**KINDS[kind], **settings}, expected[kind])


async def test_a_replayed_message_gets_a_new_window(platform: StandIn) -> None:
    """Stamped a moment ago; a crash after a long queue wait must not find that stamp."""
    platform.replays = True
    await _start(platform, {A: {**WAITING, "pass_seen_at": JUST_NOW}})
    at_the_hand_over: list[dict[str, Any]] = []
    replay = platform.replay

    async def reading_replay(row: Owed) -> bool:
        at_the_hand_over.append(await _read(platform))
        return await replay(row)

    platform.replay = reading_replay
    await MessagePass(platform).run_once()
    assert platform.calls == ["replay"]
    assert at_the_hand_over == [WAITING], "the stamp is gone before a task can run it"
    assert await _read(platform) == WAITING


async def _cancels_itself(*_: object) -> None:
    raise asyncio.CancelledError


async def _cancels_the_task_it_runs_in(*_: object) -> None:
    """As a library does that takes the current task for its own."""
    task = asyncio.current_task()
    assert task is not None
    task.cancel()
    await asyncio.sleep(0)


async def _refuses(*_: object) -> None:
    raise Refused


async def _says_no(*_: object) -> bool:
    return False


FAILS: dict[str, Callable[..., Awaitable[object]]] = {
    "raises": _refuses,
    "is cancelled": _cancels_itself,
    "cancels its task": _cancels_the_task_it_runs_in,
}


@pytest.mark.parametrize("fails", [*FAILS, "says no"])
async def test_a_message_that_could_never_be_run_again_gets_a_notice(
    platform: StandIn, fails: str
) -> None:
    """The person is told as long as posting and the database work, however late that is."""
    platform.replays = True
    replay = platform.replay

    async def failing_replay(row: Owed) -> bool:
        await replay(row)
        await FAILS.get(fails, _says_no)()
        return False

    platform.replay = failing_replay
    await _start(platform, {A: WAITING})
    since = await _now(platform)
    await MessagePass(platform).run_once()
    first = await _read(platform)
    await MessagePass(platform).run_once()
    assert await _read(platform) == first, "the second try does not restart the window"
    await _assert_row(platform, since, {**WAITING, "pass_seen_at": JUST_NOW})
    platform.recent = False
    await _time_passes_for(platform, A)
    await MessagePass(platform).run_once()
    assert platform.calls == ["replay", "replay", "may_post", "tell not_held"]
    await _assert_row(platform, since, {**WAITING, **FAILED})


async def test_the_notice_of_a_message_never_run_again_has_a_window_of_its_own(
    platform: StandIn,
) -> None:
    await _start(platform, {A: STAMPED_WAITING})
    since = await _now(platform)
    platform.replays, platform.delivers = True, False
    owed = {**STAMPED_WAITING, "handled": True, "ending": "failed", "decided_at": JUST_NOW}
    await MessagePass(platform).run_once()
    first = await _read(platform)
    await _assert_row(platform, since, {**owed, "pass_seen_at": JUST_NOW})
    await MessagePass(platform).run_once()
    assert await _read(platform) == first, "the second try does not restart the window"
    assert platform.calls == ["may_post", "tell not_held", "may_post", "tell failed"]
    await MessagePass(platform, window_s=0).run_once()
    await _assert_row(platform, since, {**owed, **EXPIRED})
    assert len(platform.calls) == 4, "a notice that could not be delivered ends in silence"


async def test_a_message_a_task_still_holds_is_left_alone(platform: StandIn) -> None:
    await _start(platform, {A: WAITING, B: WAITING})
    with platform.held.hold(A):
        await MessagePass(platform).run_once()
        assert platform.held.held(A), "the task's own token is still there"
    assert platform.told_keys == [B]
    assert await _read(platform, A) == WAITING


async def test_a_message_taken_just_before_its_turn_is_left_alone(platform: StandIn) -> None:
    """A task takes it after the round has looked and before the row's own task starts."""
    await _start(platform, {A: WAITING})
    held, by_a_task = platform.held.held, platform.held.bag()

    def taken_right_after_the_look(key: Key) -> bool:
        answer = held(key)
        by_a_task.put(key, None)
        return answer

    platform.held.held = taken_right_after_the_look
    await MessagePass(platform).run_once()
    platform.held.held = held
    assert held(A)
    assert platform.order == ["transaction"] * 2, "standing and the scan"
    assert await _read(platform) == WAITING


async def test_a_failing_row_gives_its_token_back_and_does_not_stop_the_round(
    platform: StandIn,
) -> None:
    await _start(platform, {A: WAITING, B: WAITING})
    platform.database = ["answers", "answers", _refuses]
    with capture_logs() as logs:
        await MessagePass(platform).run_once()
    assert [(line["event"], line["key"], line["error_type"]) for line in logs] == [
        ("message_endings.row_failed", ["s", "a"], "Refused")
    ]
    assert not platform.held.held(A)
    assert platform.told_keys == [B]
    assert await _read(platform, A) == WAITING


async def test_unknown_permission_decides_nothing_until_the_window_closes(
    platform: StandIn,
) -> None:
    """Then the message is decided, and its notice has one more window before the silence."""
    await _start(platform, {A: WAITING})
    platform.permission = "unknown"
    since = await _now(platform)
    await MessagePass(platform).run_once()
    await _assert_row(platform, since, {**WAITING, "pass_seen_at": JUST_NOW})
    await MessagePass(platform, window_s=0).run_once()
    owed = {**WAITING, "handled": True, "ending": "failed", "decided_at": JUST_NOW}
    await _assert_row(platform, since, {**owed, "pass_seen_at": JUST_NOW})
    await MessagePass(platform).run_once()
    await MessagePass(platform, window_s=0).run_once()
    await _assert_row(platform, since, {**WAITING, **EXPIRED})
    assert platform.calls == ["may_post"] * 3


@pytest.mark.parametrize(
    "start",
    [
        WAITING,
        {**WAITING, "owner_key": DEAD_WRITER},
        NOTICE,
        {**NOTICE, "owner_key": DEAD_READER},
        {**OFFERED, "owner_key": DEAD_WRITER},
        {**MARKED, "owner_key": DEAD_WRITER},
    ],
    ids=[
        "waiting, mine",
        "waiting, a dead writer's",
        "my notice",
        "a dead process's notice",
        "offered",
        "offered, window closed",
    ],
)
async def test_where_posting_is_forbidden_the_row_is_closed_in_silence(
    platform: StandIn, start: Mapping[str, Any]
) -> None:
    await _start(platform, {A: start})
    platform.permission = "no"
    since = await _now(platform)
    await MessagePass(platform).run_once()
    assert [call for call in platform.calls if call != "forget"] == ["may_post"]
    await _assert_row(platform, since, {**start, **FAILED, "ending": "refused"})


async def test_an_offer_nobody_may_be_told_about_still_ends(platform: StandIn) -> None:
    """Permission stays unknown: one window for the offer, one for its notice, then silence."""
    offered = {**OFFERED, "owner_key": DEAD_WRITER}
    await _start(platform, {A: offered})
    platform.permission = "unknown"
    since = await _now(platform)
    await MessagePass(platform).run_once()
    await _assert_row(platform, since, {**offered, "pass_seen_at": JUST_NOW})
    await MessagePass(platform, window_s=0).run_once()
    decided = {**offered, "owner_key": ME, "handled": True, "decided_at": JUST_NOW}
    await _assert_row(platform, since, {**decided, "ending": "unknown", "pass_seen_at": JUST_NOW})
    await MessagePass(platform).run_once()
    await MessagePass(platform, window_s=0).run_once()
    await _assert_row(platform, since, {**decided, "ending": "expired", "body": None})
    assert platform.calls == ["may_post", "forget", "may_post", "may_post"]


@pytest.mark.parametrize("answer", ["taken", "not_taken"])
async def test_an_answer_that_could_not_be_written_is_asked_for_again(
    platform: StandIn, answer: Literal["taken", "not_taken"]
) -> None:
    await _start(platform, {A: OFFERED})
    platform.answer = answer
    platform.database = ["answers", "answers", "answers", "raises"]
    with stopped_clock() as clock:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(_until(lambda: platform.order[-2:] == ["ask", "transaction"]))
        await clock.settle()
        assert platform.calls == ["ask"], "the reply is not forgotten before the write commits"
        await clock.advance(1.0)
        await clock.finish(round_)
    asked_again = ["transaction", "ask", "transaction", "forget"]
    row = await _read(platform)
    if answer == "taken":
        assert platform.order[-4:] == asked_again
        assert (row["ending"], row["offered_intent_id"]) == ("taken", OFFER)
    else:  # Then an ordinary waiting message: its stamp, the question, the decision, the notice.
        rest = ["transaction"] * 2 + ["may_post", "transaction", "tell failed", "transaction"]
        assert platform.order[-10:] == asked_again + rest
        assert (row["ending"], row["offered_intent_id"]) == ("failed", None)


@pytest.mark.parametrize("commits", [True, False])
async def test_a_message_closed_with_nothing_sent_is_logged_once_that_is_written(
    platform: StandIn, commits: bool
) -> None:
    await _start(platform, {A: STAMPED_NOTICE})
    platform.database = ["answers", "answers", "answers" if commits else _refuses]
    with capture_logs() as logs:
        await MessagePass(platform).run_once()
    assert logs == [
        {
            "event": "message_endings.expired",
            "log_level": "warning",
            "key": ["s", "a"],
            "ending": "failed",
        }
        if commits
        else {
            "event": "message_endings.row_failed",
            "log_level": "warning",
            "key": ["s", "a"],
            "error_type": "Refused",
        }
    ]


@asynccontextmanager
async def _round_waiting_at_a(
    platform: StandIn, messages: MessagePass | None = None
) -> AsyncIterator[StoppedClock]:
    """A round that has scanned and is busy with A; the body acts, then the round goes on."""
    platform.may_answer.clear()
    with stopped_clock() as clock:
        working = asyncio.create_task((messages or MessagePass(platform)).run_once())
        try:
            await clock.finish(platform.asked_to_post.wait())
            yield clock
        finally:
            platform.may_answer.set()
            await clock.finish(working)


@pytest.mark.parametrize("seen", [None, JUST_NOW], ids=["new to the pass", "seen before"])
async def test_a_message_its_handler_finished_during_the_round_is_not_run_again(
    platform: StandIn, seen: str | None
) -> None:
    await _start(platform, {A: NOTICE, B: {**WAITING, "pass_seen_at": seen}})
    platform.replays = True
    async with _round_waiting_at_a(platform), platform.sessions.begin() as session:
        assert not await decide_at_card(session, ROWS, [B], me=ME, intent_id=OFFER)
    assert platform.calls == ["may_post", "tell failed"]
    assert (await _read(platform, B))["ending"] == "card"


@pytest.mark.parametrize("seen", [None, JUST_NOW], ids=["new to the pass", "seen before"])
async def test_a_notice_its_handler_sent_during_the_round_is_not_sent_again(
    platform: StandIn, seen: str | None
) -> None:
    await _start(platform, {A: NOTICE, B: {**NOTICE, "pass_seen_at": seen}})
    async with _round_waiting_at_a(platform), platform.sessions.begin() as session:
        assert await confirm(session, ROWS, [B], me=ME) == [B]
    assert platform.told_keys == [A]


async def test_a_notice_another_process_took_during_the_round_is_left_to_it(
    platform: StandIn,
) -> None:
    theirs = {**NOTICE, "owner_key": DEAD_WRITER, "pass_seen_at": JUST_NOW}
    await _start(platform, {A: NOTICE, B: theirs})
    async with _round_waiting_at_a(platform), platform.sessions.begin() as session:
        assert await adopt(session, ROWS, [B], me=LIVE_WRITER, owner=DEAD_WRITER) == [B]
    assert platform.told_keys == [A]


async def _confirmed_late(session: AsyncSession, key: Key) -> None:
    assert await confirm(session, ROWS, [key], me=ME) == [key]


async def _erased(session: AsyncSession, key: Key) -> None:
    """What erasing a person's messages does to a notice still owed."""
    await session.execute(
        update(TABLE).where(TABLE.c.id == key[1]).values(ending="expired", pass_seen_at=None)
    )


async def _sent_by_a_successor(session: AsyncSession, key: Key) -> None:
    """I counted as dead for a while, and another process finished my notice."""
    await _me_is(session, alive=False)
    assert await adopt(session, ROWS, [key], me=LIVE_WRITER, owner=ME) == [key]
    assert await confirm(session, ROWS, [key], me=LIVE_WRITER) == [key]
    await _me_is(session)


@pytest.mark.parametrize("when", ["before its turn", "while permission is asked"])
@pytest.mark.parametrize("finish", [_confirmed_late, _erased, _sent_by_a_successor])
async def test_a_notice_seen_before_and_finished_since_the_scan_is_not_sent(
    platform: StandIn, finish: Callable[[AsyncSession, Key], Awaitable[None]], when: str
) -> None:
    seen = {**NOTICE, "pass_seen_at": JUST_NOW}
    first, finished = (NOTICE, B) if when == "before its turn" else (seen, A)
    await _start(platform, {A: first, B: seen} if finished == B else {A: first})
    async with _round_waiting_at_a(platform):
        async with platform.sessions.begin() as session:
            await finish(session, finished)
        after = await _read(platform, finished)
    assert platform.calls == (["may_post", "tell failed"] if finished == B else ["may_post"])
    assert platform.told_keys == ([A] if finished == B else [])
    assert await _read(platform, finished) == after


async def test_the_notice_sent_is_the_one_owed_by_then(platform: StandIn) -> None:
    await _start(platform, {A: {**NOTICE, "pass_seen_at": JUST_NOW}})
    told: list[tuple[str | None, datetime | None]] = []
    tell = platform.tell

    async def reading_tell(row: Owed, notice: Notice) -> bool:
        told.append((row.ending, row.decided_at))
        return await tell(row, notice)

    platform.tell = reading_tell
    decided_at = datetime(2021, 1, 1, tzinfo=UTC)
    async with _round_waiting_at_a(platform), platform.sessions.begin() as session:
        await session.execute(update(TABLE).values(ending="unknown", decided_at=decided_at))
    assert platform.calls == ["may_post", "tell unknown"]
    assert told == [("unknown", decided_at)]


async def test_a_notice_two_rounds_have_seen_is_sent_once(platform: StandIn) -> None:
    """The first round's task outlives it and sends while the second round is under way."""
    await _start(platform, {A: NOTICE})
    messages = MessagePass(platform)
    platform.may_answer.clear()
    swept, may_go_on = asyncio.Event(), asyncio.Event()

    async def slow_sweep() -> None:
        swept.set()
        await may_go_on.wait()

    with stopped_clock() as clock:
        first = asyncio.create_task(messages.run_once())
        await clock.finish(platform.asked_to_post.wait())
        await clock.advance(60.0)
        await clock.finish(first)
        platform.sweeping = slow_sweep
        second = asyncio.create_task(messages.run_once())
        await clock.finish(swept.wait())
        platform.may_answer.set()
        await clock.finish(_until(lambda: not platform.held.held(A)))
        may_go_on.set()
        await clock.finish(second)
    assert platform.calls == ["may_post", "tell failed"]


async def _time_passes_for(platform: StandIn, key: Key, *, minutes: float = 11) -> None:
    """A clock that this row has is so much older from now on; one without stays without."""
    async with platform.sessions.begin() as session:
        ago = TABLE.c.pass_seen_at - timedelta(minutes=minutes)
        await session.execute(update(TABLE).where(TABLE.c.id == key[1]).values(pass_seen_at=ago))


@pytest.mark.parametrize(
    ("database", "moment", "asked"),
    [("hangs", 3, 1), ("commits, then hangs", 3, 1), ("hangs", 4, 2)],
    ids=["the stamp", "the stamp's commit", "the look before the telling"],
)
async def test_a_database_call_that_hangs_before_the_telling_is_made_up_for_in_the_same_visit(
    platform: StandIn, database: Database, moment: int, asked: int
) -> None:
    """The rows behind it take so long that the next round would find its window closed."""
    await _start(platform, {A: NOTICE, B: NOTICE})
    since = await _now(platform)
    answers: list[Database | Gate] = ["answers"]
    platform.database = [*answers * (moment - 1), database]
    messages = MessagePass(platform)
    tell = platform.tell

    async def slow_tell(row: Owed, notice: Notice) -> bool:
        if row.key == B:
            await _time_passes_for(platform, A)
        return await tell(row, notice)

    platform.tell = slow_tell
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.hanging.wait())
        await clock.advance(5.0)
        assert (platform.told_keys, platform.held.held(A)) == ([], True)
        await clock.advance(1.0)
        await clock.finish(round_)
        assert not platform.hung_ended.is_set(), "the first call's connection is still closing"
        await clock.finish(messages.run_once())
    assert [(line["event"], line["key"], line["error_type"]) for line in logs] == [
        ("message_endings.row_failed", ["s", "a"], "TimeoutError")
    ]
    assert platform.calls == ["may_post"] * asked + ["tell failed", "may_post", "tell failed"]
    assert platform.told_keys == [A, B]
    await _assert_row(platform, since, {**NOTICE, **SHOWN})


@pytest.mark.parametrize("start", [NOTICE, WAITING], ids=["owed", "waiting"])
@pytest.mark.parametrize("fails", FAILS)
async def test_a_permission_call_that_fails_is_made_up_for_in_the_same_visit(
    platform: StandIn, fails: str, start: Mapping[str, Any]
) -> None:
    """The row behind it takes so long that the next round would find its window closed."""
    await _start(platform, {A: start, B: NOTICE})
    since = await _now(platform)
    messages = MessagePass(platform)
    may_post, tell = platform.may_post, platform.tell
    failed = asyncio.Event()

    async def fails_once(row: Owed) -> Literal["yes", "no", "unknown"]:
        answer = await may_post(row)
        if not failed.is_set():
            failed.set()
            await FAILS[fails]()
        return answer

    async def slow_tell(row: Owed, notice: Notice) -> bool:
        if row.key == B:
            await _time_passes_for(platform, A)
        return await tell(row, notice)

    platform.may_post, platform.tell = fails_once, slow_tell
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(failed.wait())
        await clock.settle()
        assert (platform.told_keys, platform.held.held(A)) == ([], True)
        await clock.advance(1.0)
        await clock.finish(round_)
        await clock.finish(messages.run_once())
    error = "Refused" if fails == "raises" else "ConnectionAbortedError"
    assert [(line["event"], line["key"], line["error_type"]) for line in logs] == [
        ("message_endings.row_failed", ["s", "a"], error)
    ]
    assert platform.calls == ["may_post"] * 2 + ["tell failed", "may_post", "tell failed"]
    assert platform.told_keys == [A, B]
    await _assert_row(platform, since, {**start, **(SHOWN if start is NOTICE else FAILED)})


@pytest.mark.parametrize("meanwhile", ["posting is forbidden", "another process has it"])
async def test_a_visit_that_starts_again_looks_at_everything_again(
    platform: StandIn, meanwhile: str
) -> None:
    await _start(platform, {A: NOTICE})
    platform.database = ["answers", "answers", "answers", "raises"]
    with stopped_clock() as clock:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(_until(lambda: platform.order[-2:] == ["may_post", "transaction"]))
        await clock.settle()
        if meanwhile == "posting is forbidden":
            platform.permission = "no"
        else:
            async with platform.sessions.begin() as session:
                await _me_is(session, alive=False)
                assert await adopt(session, ROWS, [A], me=LIVE_WRITER, owner=ME) == [A]
                await _me_is(session)
        await clock.advance(1.0)
        await clock.finish(round_)
    row = await _read(platform)
    if meanwhile == "posting is forbidden":
        assert (platform.calls, row["ending"]) == (["may_post"] * 2, "refused")
    else:
        assert (platform.calls, row["owner_key"]) == (["may_post"], LIVE_WRITER)
        assert row["shown_at"] is None


@pytest.mark.parametrize("frozen", [False, True])
async def test_a_visit_starts_again_only_as_long_as_its_time_lasts(
    platform: StandIn, frozen: bool
) -> None:
    await _start(platform, {A: NOTICE})
    down: list[Database | Gate] = ["raises"]
    platform.database = ["answers", "answers", *down * 20]
    messages = MessagePass(platform)
    tried: list[float] = []
    with stopped_clock() as clock:
        start = clock.now()
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(_until(lambda: len(platform.order) == 3))
        await clock.settle()
        if frozen:
            messages.freeze()
        for _ in range(60):
            before = len(platform.order)
            await clock.advance(1.0)
            if len(platform.order) > before:
                tried.append(clock.now() - start)
        await clock.finish(round_)
    # Sums of float waits on the loop's clock: equal only within rounding.
    assert tried == pytest.approx([] if frozen else [1, 3, 7, 12, 17, 22, 27, 32, 37, 42, 47, 52])
    assert (platform.calls, platform.held.held(A)) == ([], False)


@pytest.mark.parametrize(
    ("start", "moment"),
    [(NOTICE, 3), ({**NOTICE, "owner_key": DEAD_WRITER}, 4)],
    ids=["its stamp", "taking it over"],
)
async def test_a_write_that_commits_while_its_second_try_waits_does_not_end_the_visit(
    platform: StandIn, start: Mapping[str, Any], moment: int
) -> None:
    """The second try matches nothing; the row behind it takes longer than the row's window."""
    await _start(platform, {A: start, B: NOTICE})
    since = await _now(platform)
    answers: list[Database | Gate] = ["answers"]
    platform.database = [*answers * (moment - 1), "ends late"]
    messages = MessagePass(platform)
    tell = platform.tell

    async def slow_tell(row: Owed, notice: Notice) -> bool:
        if row.key == B:
            await _time_passes_for(platform, A)
        return await tell(row, notice)

    platform.tell = slow_tell
    platform.backends = []
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.hanging.wait())
        first = platform.backends[-1]
        await clock.advance(5.0)
        await clock.advance(1.0)
        blocked = await clock.finish(_blocked(platform, first))
        assert blocked == {platform.backends[-1]}, "the second try waits for the first"
        assert (platform.calls, platform.held.held(A)) == ([], True)
        platform.socket_closes.set()
        await clock.finish(round_)
        await clock.finish(messages.run_once())
    assert platform.calls == ["may_post", "tell failed"] * 2
    assert platform.told_keys == [A, B]
    await _assert_row(platform, since, {**start, **SHOWN})


# A handler and the pass at the same message.

THEIRS = {**WAITING, "owner_key": DEAD_WRITER}


async def _claim(platform: StandIn, holding: Bag[None]) -> None:
    """What a handler does with a message a dead process left: a token first, then the row."""
    holding.put(A, None)
    async with platform.sessions.begin() as session:
        assert await take_over(session, ROWS, [A], me=ME, owner=DEAD_WRITER) == [A]


@pytest.mark.parametrize("when", ["permission is asked", "the decision starts"])
async def test_a_message_a_handler_claims_during_its_visit_is_left_to_it(
    platform: StandIn, when: str
) -> None:
    await _start(platform, {A: THEIRS})
    since = await _now(platform)
    messages, handlers = MessagePass(platform), platform.held.bag()
    asking = when == "permission is asked"
    if not asking:
        platform.database = [*[_nothing] * 3, lambda: _claim(platform, handlers)]
    async with _round_waiting_at_a(platform, messages):
        if asking:
            await _claim(platform, handlers)
    decision = [] if asking else ["transaction"]
    assert platform.order == ["transaction"] * 3 + ["may_post"] + decision
    assert await _read(platform) == {**WAITING, "flag": False}
    say = platform.say()
    assert await end(platform, [A], "failed", say=lambda: say("failed"), joined_by=messages) == [A]
    handlers.clear()
    await messages.run_once()
    assert platform.calls == ["may_post", "say failed"], "its own ending, and only that"
    await _assert_row(platform, since, {**WAITING, "flag": False, **FAILED})


async def test_a_notice_its_handler_is_about_to_send_is_not_sent_by_the_pass(
    platform: StandIn,
) -> None:
    """The handler claims the message and decides it while the pass asks for permission."""
    await _start(platform, {A: THEIRS})
    since = await _now(platform)
    messages, handlers = MessagePass(platform), platform.held.bag()
    saying, may_say = asyncio.Event(), asyncio.Event()

    async def say() -> bool:
        saying.set()
        await may_say.wait()
        return await platform.say()("failed")

    async with _round_waiting_at_a(platform, messages) as clock:
        await _claim(platform, handlers)
        ending = asyncio.create_task(end(platform, [A], "failed", say=say, joined_by=messages))
        await clock.finish(saying.wait())
    assert platform.calls == ["may_post"]
    may_say.set()
    assert await ending == [A]
    handlers.clear()
    await messages.run_once()
    assert platform.calls == ["may_post", "say failed"]
    await _assert_row(platform, since, {**WAITING, "flag": False, **FAILED})


async def test_a_decision_is_taken_back_when_a_handler_came_while_it_waited(
    platform: StandIn,
) -> None:
    """The pass waits for the row's lock; by the time it has written, a handler has a token."""
    await _start(platform, {A: THEIRS})
    since = await _now(platform)
    handlers: Bag[None] = platform.held.bag()
    platform.may_answer.clear()
    with stopped_clock() as clock:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(platform.asked_to_post.wait())
        async with _a_locked(platform) as holder:
            platform.may_answer.set()
            await clock.finish(_blocked(platform, holder))
            handlers.put(A, None)
        await clock.finish(round_)
    assert platform.calls == ["may_post"]
    await _assert_row(platform, since, {**THEIRS, "pass_seen_at": JUST_NOW})
    handlers.clear()


@pytest.mark.parametrize(
    ("start", "replays", "commit", "calls", "left"),
    [
        (
            WAITING,
            False,
            4,
            ["may_post"],
            {"handled": True, "ending": "failed", "pass_seen_at": JUST_NOW},
        ),
        (WAITING, True, 4, [], {"pass_seen_at": None}),
        (THEIRS, True, 4, [], {"owner_key": ME, "flag": False}),
    ],
    ids=["a send", "running it again", "running a dead process's again"],
)
async def test_nothing_is_sent_or_run_for_a_message_somebody_took_just_before(
    platform: StandIn,
    start: Mapping[str, Any],
    replays: bool,
    commit: int,
    calls: list[str],
    left: Mapping[str, Any],
) -> None:
    """The token is taken as the pass's last write before the call commits."""
    await _start(platform, {A: start})
    since = await _now(platform)
    platform.replays = replays
    handlers: Bag[None] = platform.held.bag()
    platform.committed[commit] = lambda: handlers.put(A, None)
    await MessagePass(platform).run_once()
    assert (platform.calls, platform.held.held(A)) == (calls, True)
    decided = {"decided_at": JUST_NOW} if "ending" in left else {}
    await _assert_row(platform, since, {**start, **left, **decided})
    handlers.clear()
    assert not platform.held.held(A)


async def test_a_replay_that_did_not_start_leaves_no_stamp_on_a_message_somebody_has(
    platform: StandIn,
) -> None:
    await _start(platform, {A: WAITING})
    handlers: Bag[None] = platform.held.bag()

    async def taken_meanwhile(row: Owed) -> bool:
        handlers.put(A, None)
        return False

    platform.replays, platform.replay = True, taken_meanwhile
    await MessagePass(platform).run_once()
    assert await _read(platform) == WAITING
    handlers.clear()


@asynccontextmanager
async def _locked_by_another(platform: StandIn) -> AsyncIterator[tuple[Gate, Callable[[], int]]]:
    """A gate that has another transaction lock A's row, and the backend that then holds it."""
    found: list[int] = []
    async with platform.sessions() as holder:

        async def lock() -> None:
            await holder.execute(select(TABLE.c.id).where(TABLE.c.id == "a").with_for_update())
            found.append(await backend(holder))

        yield lock, lambda: found[0]


@pytest.mark.parametrize("fails", [*FAILS, "says no"])
async def test_a_stamp_is_not_put_back_for_a_handler_that_came_while_it_waited(
    platform: StandIn, fails: str
) -> None:
    """The replay did not start; its clean-up waits for the row's lock as the handler comes."""
    await _start(platform, {A: WAITING})
    handlers: Bag[None] = platform.held.bag()
    replay = platform.replay

    async def failing_replay(row: Owed) -> bool:
        await replay(row)
        await FAILS.get(fails, _says_no)()
        return False

    platform.replays, platform.replay = True, failing_replay
    with stopped_clock() as clock, capture_logs() as logs:
        async with _locked_by_another(platform) as (lock, holder):
            platform.database = [*[_nothing] * 4, lock]
            round_ = asyncio.create_task(MessagePass(platform).run_once())
            await clock.finish(_until(lambda: platform.open == 1 and len(platform.order) == 6))
            await clock.finish(_blocked(platform, holder()))
            handlers.put(A, None)
        await clock.finish(round_)
    assert platform.order == ["transaction"] * 4 + ["replay", "transaction"]
    assert await _read(platform) == WAITING, "no stamp"
    error = {"raises": ["Refused"], "says no": []}.get(fails, ["ConnectionAbortedError"])
    assert [line["error_type"] for line in logs] == error, "the replay's own failure is logged"
    handlers.clear()


@pytest.mark.parametrize(
    ("start", "replays", "then"),
    [
        (WAITING, True, "replay"),
        (WAITING, False, "tell failed"),
        (OFFERED, True, "tell unknown"),
        (NOTICE, True, "tell failed"),
    ],
    ids=["to run again", "to fail", "offered", "a notice"],
)
@pytest.mark.parametrize("seen", [None, JUST_NOW], ids=["new to the pass", "seen before"])
async def test_a_dead_processs_message_is_not_taken_by_one_that_lost_its_right_meanwhile(
    platform: StandIn, start: Mapping[str, Any], replays: bool, then: str, seen: str | None
) -> None:
    """The write waits for the row's lock as this process learns that it may not go on: the one
    that takes the row, or the stamp before it. The row stays as it was, so the next process
    need not wait for this one to count as dead too, and has the whole window."""
    await _start(platform, {A: {**start, "owner_key": DEAD_WRITER, "pass_seen_at": seen}})
    before = await _read(platform)
    platform.replays = replays
    with stopped_clock() as clock:
        async with _locked_by_another(platform) as (lock, holder):
            platform.database = [_nothing, _nothing, lock]
            round_ = asyncio.create_task(MessagePass(platform).run_once())
            await clock.finish(
                _until(lambda: platform.open == 1 and platform.order.count("transaction") == 3)
            )
            await clock.finish(_blocked(platform, holder()))
            platform.acts = False
        await clock.finish(round_)
        assert await _read(platform) == before
        assert not [call for call in platform.calls if call.startswith(("tell", "replay"))]
        platform.me, platform.acts = LIVE_WRITER, True  # The next process.
        await clock.finish(MessagePass(platform).run_once())
    assert platform.calls[-1] == then
    assert (await _read(platform))["owner_key"] == LIVE_WRITER


async def test_a_process_that_may_take_nothing_finishes_only_its_own(platform: StandIn) -> None:
    theirs = {**WAITING, "owner_key": DEAD_WRITER}
    await _start(platform, {A: theirs, B: NOTICE})
    platform.replays, platform.acts = True, False
    await MessagePass(platform).run_once()
    assert platform.calls == ["may_post", "tell failed"] and platform.told_keys == [B]
    assert await _read(platform) == theirs, "not even its clock was started"


@pytest.mark.parametrize("learns", ["before the visit", "while it waits for the row"])
async def test_a_process_that_may_take_nothing_does_not_close_a_dead_ones_late_notice(
    platform: StandIn, learns: str
) -> None:
    """Its clock runs already and its window is over, so to close it is the first write."""
    late = {**NOTICE, "owner_key": DEAD_WRITER, "pass_seen_at": LONG_AGO}
    await _start(platform, {A: late})
    since = await _now(platform)
    messages = MessagePass(platform)
    if learns == "before the visit":
        platform.acts = False
        await messages.run_once()
    else:
        with stopped_clock() as clock:
            async with _locked_by_another(platform) as (lock, holder):
                platform.database = [_nothing, _nothing, lock]
                round_ = asyncio.create_task(messages.run_once())
                await clock.finish(
                    _until(lambda: platform.open == 1 and platform.order.count("transaction") == 3)
                )
                await clock.finish(_blocked(platform, holder()))
                platform.acts = False
            await clock.finish(round_)
    assert (platform.calls, await _read(platform)) == ([], late)
    platform.acts = True
    await messages.run_once()
    assert platform.calls == []
    await _assert_row(platform, since, {**late, **EXPIRED})


async def test_a_process_that_may_take_nothing_still_closes_its_own_late_notice(
    platform: StandIn,
) -> None:
    late = {**NOTICE, "pass_seen_at": LONG_AGO}
    await _start(platform, {A: late})
    since = await _now(platform)
    platform.acts = False
    await MessagePass(platform).run_once()
    assert platform.calls == []
    await _assert_row(platform, since, {**late, **EXPIRED})


@pytest.mark.parametrize("seen", [None, JUST_NOW], ids=["new to the pass", "seen before"])
@pytest.mark.parametrize(
    "learns", ["before the visit", "at its first write", "after it", "as it is called"]
)
async def test_a_process_that_may_take_nothing_does_not_run_its_own_message_again_either(
    platform: StandIn, learns: str, seen: str | None
) -> None:
    """It stays as it was for a later round, here one that may take work again. A clock that was
    taken off for the replay is put back."""
    await _start(platform, {A: {**WAITING, "pass_seen_at": seen}})
    before = await _read(platform)
    platform.replays = True
    messages = MessagePass(platform)

    def stop() -> None:
        platform.acts = False

    with stopped_clock() as clock, statements(platform.sessions.kw["bind"]) as sent:
        async with _locked_by_another(platform) as (lock, holder):
            if learns == "at its first write":
                platform.database = [_nothing, _nothing, lock]
            elif learns == "as it is called":
                _as_it_is_scheduled(messages, 1, stop)
            else:
                platform.committed[2 if learns == "before the visit" else 3] = stop
            round_ = asyncio.create_task(messages.run_once())
            if learns == "at its first write":
                await clock.finish(
                    _until(lambda: platform.open == 1 and platform.order.count("transaction") == 3)
                )
                await clock.finish(_blocked(platform, holder()))
                stop()
        await clock.finish(round_)
        after = await _read(platform)
        if learns in ("before the visit", "at its first write"):
            assert not [statement for statement in sent if statement.startswith("UPDATE")]
        if seen is None and learns in ("after it", "as it is called"):
            assert after.pop("pass_seen_at") is not None, "its first stamp was written before"
            before.pop("pass_seen_at")
        assert (platform.calls, after) == ([], before)
        platform.acts = True
        await clock.finish(messages.run_once())
    assert platform.calls == ["replay"]


async def test_that_a_reply_took_a_message_is_recorded_whoever_has_it_by_then(
    platform: StandIn,
) -> None:
    await _start(platform, {A: OFFERED})
    since = await _now(platform)
    platform.answer = "taken"
    handlers: Bag[None] = platform.held.bag()
    with stopped_clock() as clock:
        async with _locked_by_another(platform) as (lock, holder):
            platform.database = [*[_nothing] * 3, lock]
            round_ = asyncio.create_task(MessagePass(platform).run_once())
            await clock.finish(_until(lambda: platform.open == 1 and len(platform.order) == 5))
            await clock.finish(_blocked(platform, holder()))
            handlers.put(A, None)
        await clock.finish(round_)
    assert platform.calls == ["ask", "forget"]
    taken = {"handled": True, "ending": "taken", "decided_at": JUST_NOW, "body": None}
    await _assert_row(platform, since, {**OFFERED, **taken})
    handlers.clear()


async def test_that_a_notice_was_sent_is_recorded_whoever_has_the_message_by_then(
    platform: StandIn,
) -> None:
    await _start(platform, {A: WAITING})
    since = await _now(platform)
    handlers: Bag[None] = platform.held.bag()
    with stopped_clock() as clock:
        async with _locked_by_another(platform) as (lock, holder):
            platform.database = [*[_nothing] * 4, lock]
            round_ = asyncio.create_task(MessagePass(platform).run_once())
            await clock.finish(_until(lambda: platform.open == 1 and len(platform.order) == 7))
            await clock.finish(_blocked(platform, holder()))
            handlers.put(A, None)
        await clock.finish(round_)
    assert platform.calls == ["may_post", "tell failed"]
    await _assert_row(platform, since, {**WAITING, **FAILED})
    handlers.clear()


# How late a notice can be.


async def _seen(platform: StandIn, key: Key, minutes: float) -> None:
    """The pass first saw this row that long ago."""
    async with platform.sessions.begin() as session:
        at = func.clock_timestamp() - timedelta(minutes=minutes)
        await session.execute(update(TABLE).where(TABLE.c.id == key[1]).values(pass_seen_at=at))


@pytest.mark.parametrize("behind", [True, False], ids=["a slow row", "its own permission"])
@pytest.mark.parametrize("minutes", [11, 19, 21])
async def test_a_notice_whose_window_closes_behind(
    platform: StandIn, minutes: float, behind: bool
) -> None:
    """The window is ten minutes: late is sent, twice as late is not."""
    stamped = {**NOTICE, "pass_seen_at": JUST_NOW}
    await _start(platform, {A: stamped, B: stamped})
    since = await _now(platform)
    late, asked = (B, A) if behind else (B, B)
    may_post = platform.may_post

    async def slow_may_post(row: Owed) -> Literal["yes", "no", "unknown"]:
        if row.key == asked:
            await _seen(platform, late, minutes)
        return await may_post(row)

    platform.may_post = slow_may_post
    with capture_logs() as logs:
        await MessagePass(platform).run_once()
    if minutes < 20:
        assert (platform.told_keys, logs) == ([A, B], [])
        await _assert_row(platform, since, {**NOTICE, **SHOWN}, key=B)
        return
    assert platform.told_keys == [A]
    assert platform.calls == ["may_post", "tell failed", *([] if behind else ["may_post"])]
    await _assert_row(platform, since, {**NOTICE, **EXPIRED}, key=B)
    assert [(line["event"], line["key"], line["ending"]) for line in logs] == [
        ("message_endings.expired", ["s", "b"], "failed")
    ]


#: How the pass comes to decide a notice itself: the row, the ending, what it asks or drops first.
DECIDED_BY_THE_PASS: dict[str, tuple[Mapping[str, Any], str, list[str]]] = {
    "waiting": (WAITING, "failed", ["may_post"]),
    "a dead writer's": (THEIRS, "failed", ["may_post"]),
    "a dead writer's, offered": (
        {**OFFERED, "owner_key": DEAD_WRITER},
        "unknown",
        ["may_post", "forget"],
    ),
    "waiting, window closed": (STAMPED_WAITING, "failed", ["may_post"]),
    "a dead writer's, window closed": (
        {**STAMPED_WAITING, "owner_key": DEAD_WRITER},
        "failed",
        ["may_post"],
    ),
    "offered, window closed": (MARKED, "unknown", ["ask", "forget", "may_post"]),
    "a dead writer's, offered, window closed": (
        {**MARKED, "owner_key": DEAD_WRITER},
        "unknown",
        ["forget", "may_post"],
    ),
}


@pytest.mark.parametrize("minutes", [5, 30])
@pytest.mark.parametrize("name", DECIDED_BY_THE_PASS)
async def test_a_notice_that_was_sent_but_not_confirmed_is_repeated_only_inside_its_window(
    platform: StandIn, name: str, minutes: float
) -> None:
    """The pass decided it, so its clock has run since then: the next round starts none."""
    start, ending, before = DECIDED_BY_THE_PASS[name]
    await _start(platform, {A: start})
    since = await _now(platform)
    told = [*before, f"tell {ending}"]
    unconfirmed = platform.tell

    async def tell(row: Owed, notice: Notice) -> bool:
        platform.database = ["raises"]  # The confirmation.
        return await unconfirmed(row, notice)

    platform.tell = tell
    await MessagePass(platform).run_once()
    assert platform.calls == told
    decided = {"owner_key": ME, "handled": True, "ending": ending, "decided_at": JUST_NOW}
    await _assert_row(platform, since, {**start, **decided, "pass_seen_at": JUST_NOW})
    platform.tell = unconfirmed
    await _time_passes_for(platform, A, minutes=minutes)
    await MessagePass(platform).run_once()
    again = ["may_post", f"tell {ending}"] if minutes == 5 else []
    assert platform.calls == told + again
    end_ = {**SHOWN, **decided} if minutes == 5 else EXPIRED
    await _assert_row(platform, since, {**start, **end_})


@pytest.mark.parametrize(
    ("minutes", "permission_takes", "calls", "after"),
    [
        (5, 0, ["may_post", "tell failed"], SHOWN),
        (30, 0, ["may_post", "tell failed"], SHOWN),
        (30, 21, ["may_post"], EXPIRED),
    ],
)
@pytest.mark.parametrize("live", [False, True], ids=["ended by its handler", "a live failure"])
async def test_a_handlers_notice_has_its_clock_from_when_a_pass_first_sees_it(
    platform: StandIn,
    live: bool,
    minutes: float,
    permission_takes: float,
    calls: list[str],
    after: Mapping[str, Any],
) -> None:
    """However long no pass came, it is sent; from then on it has the limit of any other."""
    start = {**(AT_CARD if live else WAITING), "pass_seen_at": None}
    await _start(platform, {A: start})
    since = await _now(platform)
    messages = MessagePass(platform)
    if live:
        say = platform.say(False)
        await start_live_failure(
            platform, messages, [A], say=say, commit_raised=False, bodies={A: BODY}
        )
    else:
        say = platform.say()
        platform.database = ["answers", "raises"]  # The confirmation.
        with platform.held.hold(A):
            assert await end(
                platform, [A], "failed", say=lambda: say("failed"), joined_by=messages
            ) == [A]
    decided = {"handled": True, "ending": "failed", "decided_at": JUST_NOW, "body": BODY}
    await _assert_row(platform, since, {**start, **decided})
    long_ago = (await _read(platform))["decided_at"] - timedelta(minutes=minutes)
    async with platform.sessions.begin() as session:
        await session.execute(update(TABLE).values(decided_at=long_ago))
    may_post = platform.may_post

    async def slow_may_post(row: Owed) -> Literal["yes", "no", "unknown"]:
        seen = {**start, **decided, "decided_at": long_ago, "pass_seen_at": JUST_NOW}
        await _assert_row(platform, since, seen)
        await _time_passes_for(platform, A, minutes=permission_takes)
        return await may_post(row)

    platform.may_post = slow_may_post
    await messages.run_once()
    await messages.run_once()
    assert platform.calls == ["say failed", *calls]
    shown = {**start, "ending": "failed", "decided_at": long_ago}
    await _assert_row(platform, since, {**shown, **after})


@pytest.mark.parametrize(
    ("start", "ending", "before"),
    [(STAMPED_WAITING, "failed", []), (MARKED, "unknown", ["ask", "forget"])],
    ids=["waiting", "offered"],
)
async def test_a_notice_just_decided_is_not_sent_after_a_permission_that_took_two_windows(
    platform: StandIn, start: Mapping[str, Any], ending: str, before: list[str]
) -> None:
    await _start(platform, {A: start})
    since = await _now(platform)
    may_post = platform.may_post

    async def slow_may_post(row: Owed) -> Literal["yes", "no", "unknown"]:
        await _time_passes_for(platform, A, minutes=21)
        return await may_post(row)

    platform.may_post = slow_may_post
    with capture_logs() as logs:
        await MessagePass(platform).run_once()
    assert platform.calls == [*before, "may_post"]
    await _assert_row(platform, since, {**start, **EXPIRED})
    assert [(line["event"], line["key"], line["ending"]) for line in logs] == [
        ("message_endings.expired", ["s", "a"], ending)
    ]


@pytest.mark.parametrize(
    ("minutes", "permission", "calls", "after"),
    [
        (21, "no", [], EXPIRED),
        (21, "yes", [], EXPIRED),
        (19, "yes", ["may_post", "tell failed"], SHOWN),
        (5, "no", ["may_post"], {**SHOWN, "ending": "refused", "decided_at": JUST_NOW}),
    ],
)
async def test_a_dead_processs_notice_keeps_its_clock_when_it_is_taken_over(
    platform: StandIn,
    minutes: float,
    permission: Literal["yes", "no"],
    calls: list[str],
    after: Mapping[str, Any],
) -> None:
    """The row before it takes that long; the scan had found the notice's window open."""
    theirs = {**NOTICE, "owner_key": DEAD_READER, "pass_seen_at": JUST_NOW}
    await _start(platform, {A: NOTICE, B: theirs})
    since = await _now(platform)
    tell = platform.tell

    async def slow_tell(row: Owed, notice: Notice) -> bool:
        if row.key == A:
            platform.permission = permission
            await _time_passes_for(platform, B, minutes=minutes)
        return await tell(row, notice)

    platform.tell = slow_tell
    with capture_logs() as logs:
        await MessagePass(platform).run_once()
    assert platform.calls == ["may_post", "tell failed", *calls]
    await _assert_row(platform, since, {**theirs, **after}, key=B)
    assert [(line["event"], line["key"], line["ending"]) for line in logs] == (
        [("message_endings.expired", ["s", "b"], "failed")] if after is EXPIRED else []
    )


async def test_a_notice_without_a_clock_gets_one_before_it_is_sent(platform: StandIn) -> None:
    """No write here leaves one without; if it happens all the same, no limit would hold."""
    await _start(platform, {A: {**NOTICE, "pass_seen_at": JUST_NOW}})
    may_post, seen = platform.may_post, list[datetime | None]()
    tell = platform.tell

    async def may_post_once_without(row: Owed) -> Literal["yes", "no", "unknown"]:
        if not platform.calls:
            async with platform.sessions.begin() as session:
                await session.execute(update(TABLE).values(pass_seen_at=None))
        return await may_post(row)

    async def reading_tell(row: Owed, notice: Notice) -> bool:
        seen.append((await _read(platform))["pass_seen_at"])
        return await tell(row, notice)

    platform.may_post, platform.tell = may_post_once_without, reading_tell
    await MessagePass(platform).run_once()
    assert platform.calls == ["may_post", "may_post", "tell failed"]
    assert len(seen) == 1 and seen[0] is not None


# What changes between two statements of one transaction.


@contextmanager
def _at_the_write_of(
    platform: StandIn,
    column: str,
    act: Callable[[], Awaitable[object]],
    *,
    after: bool,
    since: Callable[[], bool] = lambda: True,
) -> Iterator[None]:
    """Run `act` right before or after the first UPDATE of a message that sets `column`.

    The first one for which `since` is true.
    """
    done: list[str] = []

    def reached(_connection: object, _cursor: object, statement: str, *_: object) -> None:
        sets = statement.partition(" WHERE ")[0]
        if (
            not done
            and since()
            and sets.startswith(f"UPDATE {TABLE.name} ")
            and f"{column}=" in sets
        ):
            done.append(statement)
            await_only(act())

    engine, name = platform.sessions.kw["bind"].sync_engine, "before_cursor_execute"
    if after:
        name = "after_cursor_execute"
    event.listen(engine, name, reached)
    try:
        yield
    finally:
        event.remove(engine, name, reached)
    assert done, f"nothing set {column}"


@asynccontextmanager
async def _a_visit_cut_short(platform: StandIn) -> AsyncIterator[None]:
    """A round whose visit has failed; the body acts, then the visit's pause is over."""
    with stopped_clock() as clock:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        with capture_logs() as logs:
            await clock.finish(_until(lambda: logs != [] or round_.done()))
            failed = [(line["event"], line["error_type"]) for line in logs]
            assert failed == [("message_endings.row_failed", "_LostMidway")], platform.calls
            yield
            await clock.advance(1.0)
            await clock.finish(round_)


@pytest.mark.parametrize("comes_back", [False, True])
async def test_a_notice_that_is_too_late_is_not_sent_when_it_cannot_be_closed(
    platform: StandIn, comes_back: bool
) -> None:
    """The process stops counting as alive between the locked read and the write."""
    await _start(platform, {A: {**NOTICE, "pass_seen_at": JUST_NOW}})
    since = await _now(platform)
    may_post = platform.may_post

    async def slow_may_post(row: Owed) -> Literal["yes", "no", "unknown"]:
        await _time_passes_for(platform, A, minutes=21)
        return await may_post(row)

    platform.may_post = slow_may_post
    with _at_the_write_of(
        platform,
        "decided_at",
        lambda: _me(platform, alive=False),
        after=False,
        since=lambda: platform.calls == ["may_post"],
    ):
        async with _a_visit_cut_short(platform):
            left = await _read(platform)
            assert (left["ending"], left["shown_at"]) == ("failed", None)
            assert left["pass_seen_at"] < since, "its clock runs on"
            if comes_back:
                await _me(platform)
    assert platform.calls == ["may_post"]
    if comes_back:
        await _assert_row(platform, since, {**NOTICE, **EXPIRED})
    else:
        assert await _read(platform) == left


#: What the pass has asked by the time it decides each of `DECIDED_BY_THE_PASS`.
ASKED_BEFORE = {
    "waiting": ["may_post"],
    "a dead writer's": ["may_post"],
    "a dead writer's, offered": ["may_post"],
    "waiting, window closed": [],
    "a dead writer's, window closed": [],
    "offered, window closed": ["ask"],
    "a dead writer's, offered, window closed": [],
}


@pytest.mark.parametrize("name", DECIDED_BY_THE_PASS)
async def test_the_pass_decides_nothing_when_it_cannot_start_the_clock(
    platform: StandIn, name: str
) -> None:
    """The process stops counting as alive right after the write that decides."""
    start, ending, before = DECIDED_BY_THE_PASS[name]
    await _start(platform, {A: start})
    since = await _now(platform)
    with _at_the_write_of(platform, "decided_at", lambda: _me(platform, alive=False), after=True):
        async with _a_visit_cut_short(platform):
            assert platform.calls == ASKED_BEFORE[name]
            seen = start["pass_seen_at"] or JUST_NOW
            await _assert_row(platform, since, {**start, "pass_seen_at": seen})
            await _me(platform)
    assert platform.calls == [*ASKED_BEFORE[name], *before, f"tell {ending}"]
    await _assert_row(platform, since, {**start, **SHOWN, "ending": ending, "decided_at": JUST_NOW})


THEIR_NOTICE = {**NOTICE, "owner_key": DEAD_READER, "pass_seen_at": JUST_NOW}


async def test_a_dead_processs_late_notice_is_closed_however_its_take_over_goes(
    platform: StandIn,
) -> None:
    """The process counts as dead at its first write for the row, and as alive at the next."""
    await _start(platform, {A: THEIR_NOTICE})
    since = await _now(platform)
    platform.permission = "no"

    async def late_and_dead() -> None:
        await _time_passes_for(platform, A, minutes=21)
        await _me(platform, alive=False)

    platform.database = [_nothing, _nothing, late_and_dead]
    with (
        _at_the_write_of(platform, "owner_key", lambda: _me(platform), after=True),
        capture_logs() as logs,
    ):
        await MessagePass(platform).run_once()
    assert platform.calls == []
    await _assert_row(platform, since, {**THEIR_NOTICE, **EXPIRED})
    assert [(line["event"], line["ending"]) for line in logs] == [
        ("message_endings.expired", "failed")
    ]


@pytest.mark.parametrize(
    ("column", "after"),
    [("owner_key", True), ("decided_at", False)],
    ids=["before its age is read", "before it is closed"],
)
async def test_a_notice_is_not_taken_over_when_its_lateness_cannot_be_dealt_with(
    platform: StandIn, column: str, after: bool
) -> None:
    await _start(platform, {A: THEIR_NOTICE})
    platform.database = [
        _nothing,
        _nothing,
        lambda: _time_passes_for(platform, A, minutes=21),
    ]
    with _at_the_write_of(platform, column, lambda: _me(platform, alive=False), after=after):
        async with _a_visit_cut_short(platform):
            left = await _read(platform)
    assert (left["owner_key"], left["ending"]) == (DEAD_READER, "failed")
    assert (platform.calls, await _read(platform)) == ([], left)


async def test_a_window_that_was_open_when_its_page_was_read_stays_open_for_the_visit(
    platform: StandIn,
) -> None:
    """It is over on its own clock by then, and the visit has to look at the row again."""
    await _start(
        platform,
        {
            A: {**OWED_SINCE_NOW, "created_at": _day(1)},
            B: {**OWED_SINCE_NOW, "created_at": _day(2)},
        },
    )
    may_post = platform.may_post

    async def slow_may_post(row: Owed) -> Literal["yes", "no", "unknown"]:
        if row.key == A:
            await _seen(platform, B, 10)
        return await may_post(row)

    platform.may_post = slow_may_post
    platform.database = [*[_nothing] * 7, "raises"]
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(MessagePass(platform, page_rows=1).run_once())
        await clock.finish(_until(lambda: logs != [] or round_.done()))
        assert [(line["event"], line["key"]) for line in logs] == [
            ("message_endings.row_failed", ["s", "b"])
        ]
        await clock.advance(1.0)
        await clock.finish(round_)
    assert platform.told_keys == [A, B]


@pytest.mark.parametrize("owner", [ME, DEAD_WRITER], ids=["mine", "a dead writer's"])
@pytest.mark.parametrize(
    "failure",
    [[_nothing, "commits, then raises"], [_nothing, _nothing, "raises"]],
    ids=["the answer to its commit is lost", "the next step fails"],
)
async def test_a_window_that_a_visit_started_itself_stays_open_for_that_visit(
    platform: StandIn, owner: int, failure: list[Any]
) -> None:
    """With a window of no length it is over at once on its own clock."""
    await _start(platform, {A: {**WAITING, "owner_key": owner}})
    platform.replays = True
    platform.database = [_nothing, *failure]
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(MessagePass(platform, window_s=0).run_once())
        await clock.finish(_until(lambda: logs != [] or round_.done()))
        assert [line["event"] for line in logs] == ["message_endings.row_failed"]
        await clock.advance(1.0)
        await clock.finish(round_)
    assert platform.calls == ["replay"]


async def test_a_window_that_another_process_started_after_the_read_has_its_own_clock(
    platform: StandIn,
) -> None:
    """The other one sends the notice and dies before it has recorded that, all while this one
    is busy with the row in front."""
    await _start(platform, {A: NOTICE, B: {**NOTICE, "owner_key": DEAD_WRITER}})
    other = StandIn(platform.sessions)
    other.me = LIVE_WRITER
    may_post = platform.may_post

    async def while_the_other_sends(row: Owed) -> Literal["yes", "no", "unknown"]:
        if row.key == A:
            other.database = [*[_nothing] * 5, "raises"]
            await MessagePass(other).run_once()
            sent = await _read(platform, B)
            assert (sent["owner_key"], sent["shown_at"]) == (LIVE_WRITER, None)
            assert sent["pass_seen_at"] is not None
            await _time_passes_for(platform, B, minutes=12)
            await _the_other_dies(platform)
        return await may_post(row)

    platform.may_post = while_the_other_sends
    await MessagePass(platform).run_once()
    assert (other.told_keys, platform.told_keys) == ([B], [A])
    assert (await _read(platform, B))["ending"] == "expired"


async def test_a_notice_made_in_a_visit_has_a_window_of_its_own(platform: StandIn) -> None:
    """The message's window had closed; the decision commits and only its answer is lost."""
    await _start(platform, {A: STAMPED_WAITING})
    since = await _now(platform)
    platform.database = [_nothing, _nothing, "commits, then raises"]
    with stopped_clock() as clock:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(_until(lambda: len(platform.order) == 3 and not platform.open))
        await clock.settle()
        await clock.advance(1.0)
        await clock.finish(round_)
    assert platform.calls == ["may_post", "tell failed"]
    await _assert_row(platform, since, {**STAMPED_WAITING, **FAILED})


# The pause before another try.


@pytest.mark.parametrize("within_s", [None, 3.0])
async def test_a_row_that_pauses_does_not_keep_a_close_waiting(
    platform: StandIn, within_s: float | None
) -> None:
    await _start(platform, {A: NOTICE})
    platform.database = [_nothing, _nothing, "raises"]
    messages = MessagePass(platform)
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(_until(lambda: len(platform.order) == 3))
        await clock.settle()
        assert platform.held.held(A)
        since = clock.now()
        assert await clock.finish(messages.close(within_s=within_s)) == Abandoned(0, 0)
        await clock.finish(round_)
        assert clock.now() == since
    assert platform.order == ["transaction"] * 3
    assert not platform.held.held(A)


async def test_a_look_that_fails_starts_the_count_of_misses_again(platform: StandIn) -> None:
    """A miss, a look that fails, a miss: only the failure pauses."""
    await _start(platform, {A: NOTICE})

    async def changes() -> None:
        async with platform.sessions.begin() as session:
            later = TABLE.c.decided_at + timedelta(seconds=1)
            await session.execute(update(TABLE).values(decided_at=later))

    platform.database = [_nothing, _nothing, changes, "raises", _nothing, changes]
    with stopped_clock() as clock:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(_until(lambda: len(platform.order) == 4))
        await clock.settle()
        await clock.advance(1.0)
        await clock.finish(round_)
    assert platform.calls == ["may_post", "tell failed"]


@pytest.mark.parametrize(
    ("start", "settings", "order"),
    [
        (NOTICE, {"permission": "unknown"}, ["may_post"]),
        (NOTICE, {"delivers": False}, ["may_post", "transaction", "tell failed"]),
        (WAITING, {"permission": "unknown"}, ["may_post"]),
        (WAITING, {"replays": True, "starts": False}, ["transaction", "replay", "transaction"]),
        (OFFERED, {"answer": "undecided"}, ["ask"]),
    ],
    ids=["may not say", "not delivered", "waiting, may not say", "not started", "undecided"],
)
async def test_a_row_left_for_the_next_round_is_visited_once(
    platform: StandIn, start: Mapping[str, Any], settings: Mapping[str, Any], order: list[str]
) -> None:
    for name, value in settings.items():
        setattr(platform, name, value)
    await _start(platform, {A: start})
    with stopped_clock() as clock:
        since = clock.now()
        await clock.finish(MessagePass(platform).run_once())
        assert clock.now() == since
    assert platform.order == ["transaction"] * 3 + order  # Standing, the scan, the stamp.


async def test_a_row_another_process_took_since_the_scan_is_looked_at_once_more(
    platform: StandIn,
) -> None:
    async def taken_over() -> None:
        async with platform.sessions.begin() as session:
            mine = TABLE.c.id == "a"
            await session.execute(update(TABLE).where(mine).values(owner_key=LIVE_WRITER))

    await _start(platform, {A: NOTICE})
    platform.database = ["answers", "answers", taken_over]
    with stopped_clock() as clock:
        since = clock.now()
        await clock.finish(MessagePass(platform).run_once())
        assert clock.now() == since
    assert platform.order == ["transaction"] * 4
    assert await _read(platform) == {**NOTICE, "owner_key": LIVE_WRITER}


async def test_a_row_that_changes_before_every_step_is_not_looked_at_without_pause(
    platform: StandIn,
) -> None:
    await _start(platform, {A: NOTICE})
    changed: list[float] = []
    tried: list[None] = []
    for number in range(3, 40, 2):  # The stamps; the looks are between them.
        platform.committed[number] = lambda: tried.append(None)
    with stopped_clock() as clock:
        start = clock.now()

        async def changes() -> None:
            changed.append(clock.now() - start)
            async with platform.sessions.begin() as session:
                later = TABLE.c.decided_at + timedelta(seconds=1)
                await session.execute(update(TABLE).values(decided_at=later))

        turns: list[Database | Gate] = ["answers", changes]
        platform.database = ["answers", *turns * 20]
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        for pauses, seconds in enumerate([1, 2, 4, *[5] * 9]):
            await clock.finish(_until(lambda done=pauses + 2: len(tried) == done))
            await clock.settle()
            await clock.advance(seconds)
        await clock.finish(round_)
    assert changed == pytest.approx([0, 0, 1, 3, 7, 12, 17, 22, 27, 32, 37, 42, 47, 52])
    assert (platform.calls, platform.held.held(A)) == ([], False)


async def test_a_pass_frozen_during_the_new_look_takes_no_further_step(platform: StandIn) -> None:
    await _start(platform, {A: NOTICE})
    platform.database = ["answers", "answers", "answers", "raises"]
    messages = MessagePass(platform)
    platform.committed[5] = messages.freeze
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(_until(lambda: platform.order[-2:] == ["may_post", "transaction"]))
        await clock.settle()
        await clock.advance(1.0)
        await clock.finish(round_)
    assert platform.order == ["transaction"] * 3 + ["may_post"] + ["transaction"] * 2


@pytest.mark.parametrize("cancels", [False, True], ids=["raises", "cancels its task"])
@pytest.mark.parametrize(
    ("start", "first"),
    [(MARKED, "ask"), ({**OFFERED, "owner_key": DEAD_WRITER}, "may_post")],
    ids=["window closed", "a dead writer's"],
)
async def test_a_reply_that_cannot_be_forgotten_does_not_hold_up_its_notice(
    platform: StandIn, start: Mapping[str, Any], first: str, cancels: bool
) -> None:
    await _start(platform, {A: start})
    forget = platform.forget

    def failing_forget(row: Owed) -> None:
        forget(row)
        task = asyncio.current_task()
        if not cancels or task is None:
            raise Refused
        task.cancel()

    platform.forget = failing_forget
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(_until(lambda: "forget" in platform.calls))
        await clock.settle()
        await clock.advance(1.0)
        await clock.finish(round_)
    error = "ConnectionAbortedError" if cancels else "Refused"
    assert [line["error_type"] for line in logs] == [error]
    assert platform.calls == [first, "forget", "may_post", "tell unknown"]


@pytest.mark.parametrize("passes", [True, False])
async def test_a_new_look_that_fails_is_logged_and_tried_again_only_if_that_can_help(
    platform: StandIn, passes: bool
) -> None:
    await _start(platform, {A: NOTICE})
    answers: list[Database | Gate] = ["answers"]
    platform.database = [*answers * 3, "raises", "raises" if passes else _refuses]
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(_until(lambda: len(platform.order) == 5))
        await clock.settle()
        await clock.advance(1.0)
        await clock.finish(_until(lambda: len(platform.order) == 6))
        await clock.settle()
        await clock.advance(2.0)
        await clock.finish(round_)
    assert [(line["event"], line["error_type"]) for line in logs] == [
        ("message_endings.row_failed", "DatabaseDown"),
        ("message_endings.row_failed", "DatabaseDown" if passes else "Refused"),
    ]
    assert platform.calls == ["may_post", *(["may_post", "tell failed"] if passes else [])]


async def test_a_notice_whose_confirmation_failed_is_not_sent_again_in_the_same_visit(
    platform: StandIn,
) -> None:
    await _start(platform, {A: NOTICE})
    platform.database = ["answers", "answers", "answers", "answers", "raises"]
    await MessagePass(platform).run_once()
    assert platform.calls == ["may_post", "tell failed"]
    assert (await _read(platform))["shown_at"] is None


@pytest.mark.parametrize("fails", FAILS)
async def test_an_offer_whose_reply_cannot_be_asked_still_ends(
    platform: StandIn, fails: str
) -> None:
    await _start(platform, {A: OFFERED})
    since = await _now(platform)
    ask = platform.ask

    async def failing_ask(row: Owed) -> Literal["taken", "not_taken", "undecided"]:
        await ask(row)
        await FAILS[fails]()
        return "taken"

    platform.ask = failing_ask
    with capture_logs() as logs:
        await MessagePass(platform).run_once()
        await _time_passes_for(platform, A)
        await MessagePass(platform).run_once()
    failed = {
        "event": "message_endings.ask_failed",
        "log_level": "warning",
        "key": ["s", "a"],
        "error_type": "Refused" if fails == "raises" else "ConnectionAbortedError",
    }
    assert logs == [failed, failed]
    assert platform.calls == ["ask", "ask", "forget", "may_post", "tell unknown"]
    await _assert_row(platform, since, {**OFFERED, **UNKNOWN})


@pytest.mark.parametrize("fails", ["is cancelled", "cancels its task"])
@pytest.mark.parametrize("call", ["tell", "replay"])
async def test_a_call_that_is_cancelled_from_inside_fails_its_row_aloud(
    platform: StandIn, call: str, fails: str
) -> None:
    await _start(platform, {A: WAITING, B: WAITING})
    platform.replays = call == "replay"
    setattr(platform, call, FAILS[fails])
    with capture_logs() as logs:
        await MessagePass(platform).run_once()
    assert [(line["event"], line["key"], line["error_type"]) for line in logs] == [
        ("message_endings.row_failed", ["s", key], "ConnectionAbortedError") for key in ("a", "b")
    ]
    assert (await _read(platform))["pass_seen_at"] is not None or call == "tell"


async def test_a_notice_that_was_not_delivered_is_sent_again(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    messages = MessagePass(platform)
    since = await _now(platform)
    platform.delivers = False
    await messages.run_once()
    owed = {**WAITING, "handled": True, "ending": "failed", "decided_at": JUST_NOW}
    await _assert_row(platform, since, {**owed, "pass_seen_at": JUST_NOW})
    platform.delivers = True
    await messages.run_once()
    await messages.run_once()
    assert platform.calls == ["may_post", "tell failed", "may_post", "tell failed"]
    await _assert_row(platform, since, {**WAITING, **FAILED})


async def test_an_offer_nobody_can_account_for_ends_as_unknown(platform: StandIn) -> None:
    await _start(platform, {A: OFFERED})
    since = await _now(platform)
    await MessagePass(platform).run_once()
    await MessagePass(platform).run_once()
    assert platform.calls == ["ask", "ask"]
    await _time_passes_for(platform, A)
    await MessagePass(platform).run_once()
    assert platform.calls == ["ask", "ask", "ask", "forget", "may_post", "tell unknown"]
    await _assert_row(platform, since, {**OFFERED, **UNKNOWN})


async def test_the_platform_hears_which_offers_are_still_open(platform: StandIn) -> None:
    await _start(
        platform,
        {
            A: OFFERED,
            B: {**OFFERED, "owner_key": DEAD_WRITER},
            C: WAITING,
            ("s", "taken"): {**OFFERED, "handled": True, "ending": "taken"},
        },
    )
    await MessagePass(platform).run_once()
    assert platform.swept == [{A}]


@pytest.mark.parametrize("why", ["the first read fails", "the scan fails", "counts as dead"])
async def test_without_a_scan_no_offer_is_swept(platform: StandIn, why: str) -> None:
    await _start(platform, {A: OFFERED})
    if why == "counts as dead":
        await _me(platform, alive=False)
        await MessagePass(platform).run_once()
    else:
        platform.database = ["raises"] if why == "the first read fails" else ["answers", "raises"]
        messages = MessagePass(platform)
        with pytest.raises(DatabaseDown):
            await messages.run_once()
        assert (platform.calls, platform.swept) == ([], [])
        await messages.run_once()
        assert platform.swept == [{A}], "the next round starts afresh"
        return
    assert platform.swept == []


@pytest.mark.parametrize("hangs", [True, False])
async def test_a_sweep_that_fails_costs_the_rows_nothing(platform: StandIn, hangs: bool) -> None:
    await _start(platform, {A: NOTICE})

    cancelled: list[bool] = []

    async def fail() -> None:
        try:
            if hangs:
                await asyncio.Event().wait()
            raise DatabaseDown
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    platform.sweeping = fail
    with stopped_clock() as clock:
        working = asyncio.create_task(MessagePass(platform).run_once())
        await clock.finish(_until(lambda: platform.swept == [set()]))
        await clock.advance(60.0 if hangs else 0.0)
        await clock.finish(working)
    assert platform.told_keys == [A]
    assert cancelled == ([True] if hangs else [])


async def test_a_stuck_row_costs_the_others_nothing(platform: StandIn) -> None:
    await _start(platform, {A: OFFERED, B: NOTICE})
    may_answer, asked = asyncio.Event(), 0

    async def stuck(row: Owed) -> Literal["taken", "not_taken", "undecided"]:
        nonlocal asked
        asked += 1
        await may_answer.wait()
        return "taken"

    platform.ask = stuck
    messages = MessagePass(platform)
    with stopped_clock() as clock:
        first = asyncio.create_task(messages.run_once())
        await clock.finish(_until(lambda: asked == 1))
        await clock.advance(60.0)
        await clock.finish(first)
        assert platform.told_keys == [B]
        assert platform.held.held(A), "its own task still has it"
        await clock.finish(messages.run_once())
        assert asked == 1, "a later round leaves it alone"
        may_answer.set()
        await clock.finish(_until(lambda: not platform.held.held(A)))
    assert (await _read(platform, A))["ending"] == "taken"


async def _until(happened: Callable[[], bool]) -> None:
    while not happened():
        await asyncio.sleep(0)


async def test_a_second_round_at_the_same_time_does_nothing(platform: StandIn) -> None:
    await _start(platform, {A: NOTICE})
    platform.may_answer.clear()
    messages = MessagePass(platform)
    with stopped_clock() as clock:
        first = asyncio.create_task(messages.run_once())
        await clock.finish(platform.asked_to_post.wait())
        before = list(platform.order)
        await clock.finish(messages.run_once())
        assert platform.order == before
        platform.may_answer.set()
        await clock.finish(first)
    assert platform.calls == ["may_post", "tell failed"]


@pytest.mark.parametrize("moment", ["the first read", "the scan", "the sweep", "a row"])
async def test_a_cancelled_round_leaves_the_next_one_its_work(
    platform: StandIn, moment: str
) -> None:
    await _start(platform, {A: NOTICE})
    messages = MessagePass(platform)
    reached = asyncio.Event()

    async def never() -> None:
        reached.set()
        await asyncio.Event().wait()

    if moment == "the first read":
        platform.database = [never]
    elif moment == "the scan":
        platform.database = ["answers", never]
    elif moment == "the sweep":
        platform.sweeping = never
    else:
        reached = platform.asked_to_post
        platform.may_answer.clear()
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(reached.wait())
        round_.cancel()
        with pytest.raises(asyncio.CancelledError):
            await clock.finish(round_)
        assert platform.held.held(A) is (moment == "a row"), "a row's own task goes on"
        platform.sweeping = _nothing
        await clock.finish(messages.run_once())
        if moment == "a row":
            assert platform.calls == ["may_post"], "the next round leaves it alone"
            closing = await _start_closing(platform, messages)
            platform.may_answer.set()
            await clock.finish(closing)
            assert platform.order[-4:] == ["transaction", "tell failed", "transaction", "closed"]
    assert platform.calls == ["may_post", "tell failed"]


# A backlog, read page by page.


def _keys(names: str) -> list[Key]:
    return [("s", name) for name in names]


async def _start_backlog(
    platform: StandIn, names: str, row: Mapping[str, Any] = NOTICE, *, apart: bool = True
) -> None:
    """These messages in this order of arrival, or all from one moment."""
    days = {key: _day(n if apart else 1) for n, key in enumerate(_keys(names), start=1)}
    await _start(platform, {key: {**row, "created_at": day} for key, day in days.items()})


@contextmanager
def _rows_read(platform: StandIn) -> Iterator[list[int]]:
    """How many messages each statement that reads their words returned, in order."""
    sizes: list[int] = []

    def reached(_connection: object, cursor: Any, statement: str, *_: object) -> None:
        if f"{TABLE.name}.body" in statement.partition(" FROM ")[0]:
            sizes.append(cursor.rowcount)

    engine, name = platform.sessions.kw["bind"].sync_engine, "after_cursor_execute"
    event.listen(engine, name, reached)
    try:
        yield sizes
    finally:
        event.remove(engine, name, reached)


@pytest.mark.parametrize(
    ("names", "apart"),
    [("ebdacgf", True), ("abcdefg", False)],
    ids=["one after another", "in one moment"],
)
async def test_a_backlog_is_visited_page_by_page_oldest_first(
    platform: StandIn, names: str, apart: bool
) -> None:
    """Each message takes two steps, so its visit also reads it anew, whatever its page."""
    await _start_backlog(platform, names, OFFERED, apart=apart)
    platform.answer = "not_taken"
    with _rows_read(platform) as sizes:
        await MessagePass(platform, page_rows=3).run_once()
    assert platform.told_keys == _keys(names)
    assert platform.calls == ["ask", "forget", "may_post", "tell failed"] * 7
    assert sizes == [3, 1, 1, 1, 3, 1, 1, 1, 1, 1], "a page, then each of its messages"
    assert platform.swept == [set(_keys(names[:3]))], "once in a round"


@pytest.mark.parametrize(("names", "pages"), [("", [0]), ("a", [1]), ("ab", [2, 0])])
async def test_only_a_full_page_is_followed_by_another(
    platform: StandIn, names: str, pages: list[int]
) -> None:
    await _start_backlog(platform, names)
    with _rows_read(platform) as sizes:
        await MessagePass(platform, page_rows=2).run_once()
    assert (sizes, platform.asked_to_scan) == (pages, len(pages))
    assert (platform.told_keys, platform.swept) == (_keys(names), [set()])


async def test_held_messages_that_fill_a_page_stop_nobody_behind_them(platform: StandIn) -> None:
    await _start_backlog(platform, "abcde")
    messages = MessagePass(platform, page_rows=2)
    holding: Bag[None] = platform.held.bag()
    for key in _keys("abc"):
        holding.put(key, None)
    await messages.run_once()
    assert platform.told_keys == _keys("de")
    holding.clear()
    await messages.run_once()
    assert platform.told_keys == _keys("deabc")


@pytest.mark.parametrize(
    "arrived", [{}, {"created_at": _day(1)}], ids=["since the round began", "behind its place"]
)
async def test_what_arrives_during_a_round_waits_for_the_next(
    platform: StandIn, arrived: Mapping[str, Any]
) -> None:
    """One more with every notice, so a round that took them in would never end."""
    await _start_backlog(platform, "abc")
    tell, new = platform.tell, iter(_keys("uvwxyz"))

    async def another_arrives(row: Owed, notice: Notice) -> bool:
        await _start(platform, {next(new): {**NOTICE, **arrived}})
        return await tell(row, notice)

    platform.tell = another_arrives
    messages = MessagePass(platform, page_rows=2)
    await messages.run_once()
    assert platform.told_keys == _keys("abc")
    platform.tell = tell
    await messages.run_once()
    assert platform.told_keys == _keys("abcuvw")


async def test_a_message_from_before_the_round_that_is_committed_late_joins_it(
    platform: StandIn,
) -> None:
    """Its `created_at` is before the round and ahead of the cursor: here of B, the last row of
    the first page."""
    await _start_backlog(platform, "abc")
    tell = platform.tell

    async def another_is_committed(row: Owed, notice: Notice) -> bool:
        if row.key == A:
            await _start(platform, {("s", "late"): {**NOTICE, "created_at": _day(3)}})
        return await tell(row, notice)

    platform.tell = another_is_committed
    await MessagePass(platform, page_rows=2).run_once()
    assert platform.told_keys == [A, B, C, ("s", "late")]


@pytest.mark.parametrize("rows", [0, -1])
async def test_a_page_has_at_least_one_row(platform: StandIn, rows: int) -> None:
    with pytest.raises(ValueError, match="page_rows"):
        MessagePass(platform, page_rows=rows)


#: Two notices take two reads and three transactions each, so the second page comes after these.
_ONE_PAGE = 2 + 2 * 3


@pytest.mark.parametrize("when", ["the last row", "standing", "asking the platform", "the read"])
async def test_a_round_frozen_between_two_pages_visits_no_more(
    platform: StandIn, when: str
) -> None:
    await _start_backlog(platform, "abc", OWED_SINCE_NOW)
    messages = MessagePass(platform, page_rows=2)
    tell = platform.tell

    async def then_freeze(row: Owed, notice: Notice) -> bool:
        if row.key == B:
            messages.freeze()
        return await tell(row, notice)

    async def freeze_the_second_time() -> bool:
        if platform.asked_to_scan == 2:
            messages.freeze()
        return True

    if when == "the last row":
        platform.tell = then_freeze
    elif when == "asking the platform":
        platform.scanning = freeze_the_second_time
    else:
        platform.committed[_ONE_PAGE + (1 if when == "standing" else 2)] = messages.freeze
    with _rows_read(platform) as sizes:
        await messages.run_once()
    assert platform.told_keys == [A, B]
    assert sizes == ([2, 1] if when == "the read" else [2])
    more = {"the last row": 0, "standing": 1, "asking the platform": 1, "the read": 2}
    assert platform.order.count("transaction") == _ONE_PAGE + more[when]
    assert platform.asked_to_scan == (2 if when in ("asking the platform", "the read") else 1)
    platform.order.clear()
    await messages.run_once()
    assert platform.order == ["transaction"], "standing alone"


@pytest.mark.parametrize("what", ["standing", "asking the platform", "the read"])
async def test_a_second_page_that_fails_ends_the_round_and_the_next_starts_at_the_beginning(
    platform: StandIn, what: str
) -> None:
    await _start_backlog(platform, "abc", OWED_SINCE_NOW)
    platform.delivers = False  # What was visited stays owed, and takes a transaction less.
    messages = MessagePass(platform, page_rows=2)

    async def fail_the_second_time() -> bool:
        if platform.asked_to_scan == 2:
            raise DatabaseDown
        return True

    if what == "asking the platform":
        platform.scanning = fail_the_second_time
    else:
        before = _ONE_PAGE - 2 + (0 if what == "standing" else 1)
        platform.database = [*["answers"] * before, "raises"]
    with capture_logs() as logs, pytest.raises(DatabaseDown):
        await messages.run_once()
    assert logs == [
        {
            "event": "message_endings.round_failed",
            "page": 2,
            "error_type": "DatabaseDown",
            "log_level": "warning",
        }
    ]
    assert platform.told_keys == [A, B]
    await messages.run_once()
    assert platform.told_keys == [A, B, A, B, C]


@pytest.mark.parametrize("ends", ["cancelled", "out of time"])
@pytest.mark.parametrize("what", ["standing", "asking the platform", "the read"])
async def test_a_round_that_hangs_between_two_pages_leaves_the_next_one_everything(
    platform: StandIn, what: str, ends: str
) -> None:
    await _start_backlog(platform, "abc", OWED_SINCE_NOW)
    platform.delivers = False  # What was visited stays owed, and takes a transaction less.
    messages = MessagePass(platform, page_rows=2)

    async def hang_the_second_time() -> bool:
        if platform.asked_to_scan == 2:
            await platform._hang()
        return True

    if what == "asking the platform":
        platform.scanning = hang_the_second_time
    else:
        before = _ONE_PAGE - 2 + (0 if what == "standing" else 1)
        platform.database = [*["answers"] * before, "hangs"]
    with capture_logs() as logs:
        if ends == "out of time":
            await _through_a_hang(platform, messages.run_once())
        else:
            round_ = asyncio.create_task(messages.run_once())
            async with hang_limit("the second page to hang"):
                await platform.hanging.wait()
            round_.cancel()
            with pytest.raises(asyncio.CancelledError):
                await round_
    assert platform.hung_cancelled.is_set()
    timed_out = {"event": "message_endings.round_timed_out", "page": 2, "log_level": "warning"}
    assert logs == ([timed_out] if ends == "out of time" else [])
    assert platform.told_keys == [A, B]
    await messages.run_once()
    assert platform.told_keys == [A, B, A, B, C]


@pytest.mark.parametrize("page", [1, 2])
async def test_a_platform_is_asked_before_each_page_whether_to_go_on(
    platform: StandIn, page: int
) -> None:
    await _start_backlog(platform, "abc")
    await _start(platform, {("s", "failed here"): AT_CARD})

    async def until_then() -> bool:
        return platform.asked_to_scan < page

    platform.scanning = until_then
    messages = MessagePass(platform, page_rows=2)
    messages.keep_unresolved([("s", "failed here")], told=True, bodies=None)
    with _rows_read(platform) as sizes:
        await messages.run_once()
    assert (platform.told_keys, sizes) == (([], []) if page == 1 else ([A, B], [2]))
    assert len(platform.swept) == page - 1
    assert (await _read(platform, ("s", "failed here")))["ending"] == "failed", "what happened"


async def test_a_process_that_comes_to_count_as_dead_reads_no_further_page(
    platform: StandIn,
) -> None:
    await _start_backlog(platform, "abc")
    tell = platform.tell

    async def then_die(row: Owed, notice: Notice) -> bool:
        if row.key == B:
            await _me(platform, alive=False)
        return await tell(row, notice)

    platform.tell = then_die
    with _rows_read(platform) as sizes:
        await MessagePass(platform, page_rows=2).run_once()
    assert (platform.told_keys, sizes, platform.asked_to_scan) == ([A, B], [2], 1)


async def test_a_notice_whose_window_closes_behind_a_page_is_still_sent(platform: StandIn) -> None:
    """Its window is open when the round begins and over when its own page is read."""
    await _start_backlog(platform, "ab", OWED_SINCE_NOW)
    may_post = platform.may_post

    async def slow_may_post(row: Owed) -> Literal["yes", "no", "unknown"]:
        if row.key == A:
            await _seen(platform, B, 10)
        return await may_post(row)

    platform.may_post = slow_may_post
    with capture_logs() as logs:
        await MessagePass(platform, page_rows=1).run_once()
    assert (platform.told_keys, logs) == ([A, B], [])


def _while_a_is_told(platform: StandIn, meanwhile: Gate) -> None:
    may_post = platform.may_post

    async def slow_may_post(row: Owed) -> Literal["yes", "no", "unknown"]:
        if row.key == A:
            await meanwhile()
        return await may_post(row)

    platform.may_post = slow_may_post


def _adoptions(sent: Sequence[str]) -> list[str]:
    """The writes that take a notice over as it is; to close one names its ending too."""
    sets = [statement.split(" FROM ")[0] for statement in sent if "SET owner_key" in statement]
    assert sets, "none of the writes was recognized"
    return [one for one in sets if "ending=" not in one]


async def test_what_a_process_leaves_behind_during_a_round_waits_for_the_next(
    platform: StandIn,
) -> None:
    """B is older than C, whose window runs: C is not held up by it."""
    await _start(
        platform,
        {
            A: {**NOTICE, "created_at": _day(1)},
            B: {**NOTICE, "created_at": _day(2), "owner_key": LIVE_WRITER},
            C: {**OWED_SINCE_NOW, "created_at": _day(3)},
        },
    )
    _while_a_is_told(platform, lambda: _the_other_dies(platform))
    messages = MessagePass(platform, page_rows=1)
    await messages.run_once()
    assert platform.told_keys == [A, C]
    await messages.run_once()
    assert platform.told_keys == [A, C, B]


async def test_a_notice_that_a_process_stamped_before_it_died_during_a_round_is_not_sent_again(
    platform: StandIn,
) -> None:
    """It may have sent it, and died before it could say so. This round leaves it alone, and for
    the next one its window, here of no length, is over."""
    await _start(
        platform,
        {
            A: {**NOTICE, "created_at": _day(1)},
            B: {**NOTICE, "created_at": _day(2), "owner_key": LIVE_WRITER},
        },
    )

    async def stamps_and_dies() -> None:
        await _seen(platform, B, 0)
        await _the_other_dies(platform)

    _while_a_is_told(platform, stamps_and_dies)
    messages = MessagePass(platform, window_s=0, page_rows=1)
    await messages.run_once()
    left = await _read(platform, B)
    assert (left["owner_key"], left["ending"]) == (LIVE_WRITER, NOTICE["ending"])
    assert left["pass_seen_at"] is not None
    with statements(platform.sessions.kw["bind"]) as sent:
        await messages.run_once()
    assert B not in platform.told_keys
    assert (await _read(platform, B))["ending"] == "expired"
    assert _adoptions(sent) == []


async def test_a_stamp_from_during_the_round_is_judged_on_its_own_clock(platform: StandIn) -> None:
    """Another process put it on a dead one's notice. The window, of no length, is over at once,
    which as of the round's first page it would not be."""
    await _start(
        platform,
        {
            A: {**NOTICE, "created_at": _day(1)},
            B: {**NOTICE, "created_at": _day(2), "owner_key": DEAD_WRITER},
        },
    )
    _while_a_is_told(platform, lambda: _seen(platform, B, 0))
    with statements(platform.sessions.kw["bind"]) as sent:
        await MessagePass(platform, window_s=0, page_rows=1).run_once()
    assert B not in platform.told_keys
    assert (await _read(platform, B))["ending"] == "expired"
    assert _adoptions(sent) == []


async def test_a_failure_is_recorded_once_in_a_round_of_several_pages(platform: StandIn) -> None:
    await _start_backlog(platform, "abc")
    await _start(platform, {("s", "failed here"): AT_CARD})
    messages = MessagePass(platform, page_rows=1)
    messages.keep_unresolved([("s", "failed here")], told=True, bodies=None)
    platform.database = ["answers", "raises"]
    await messages.run_once()
    assert platform.told_keys == _keys("abc")
    assert platform.held.held(("s", "failed here")), "the next round tries it again"
    await messages.run_once()
    assert not platform.held.held(("s", "failed here"))


# The retry list.


async def test_a_told_failure_is_recorded_by_a_later_round(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: WAITING})
    messages = MessagePass(platform)
    since = await _now(platform)
    messages.keep_unresolved([A, B], told=True, bodies={A: BODY, B: BODY})
    platform.database = ["answers", "raises"]
    await messages.run_once()
    assert platform.order == ["transaction", "transaction", "transaction"], "no row was touched"
    assert (platform.held.held(A), platform.held.held(B)) == (True, True)
    assert (await _read(platform, A), await _read(platform, B)) == (AT_CARD, WAITING)

    platform.order.clear()
    await messages.run_once()
    assert platform.order == ["transaction"] * 4, "standing, A, B and the scan"
    assert (platform.held.held(A), platform.held.held(B)) == (False, False)
    await _assert_row(platform, since, {**AT_CARD, **FAILED}, A)
    await _assert_row(platform, since, {**WAITING, **FAILED}, B)


@pytest.mark.parametrize("first", ["raises", "commits, then raises"])
async def test_an_untold_failure_is_recorded_and_then_told_once(
    platform: StandIn, first: Database
) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=False, bodies={A: BODY})
    platform.database = ["answers", first]
    await messages.run_once()
    assert platform.calls == []
    assert platform.held.held(A)

    bodies: list[Any] = []
    tell = platform.tell

    async def reading_tell(row: Owed, notice: Notice) -> bool:
        bodies.append((row.body, (await _read(platform))["body"]))
        return await tell(row, notice)

    platform.tell = reading_tell
    since = await _now(platform)
    await messages.run_once()
    await messages.run_once()
    assert platform.calls == ["may_post", "tell failed"]
    assert bodies == [(BODY, BODY)], "the notice has the inbound it is addressed by"
    assert not platform.held.held(A)
    row = await _read(platform)
    assert row.pop("shown_at") >= since
    assert row.pop("decided_at") > LONG_AGO
    assert row == {
        "owner_key": ME,
        "handled": True,
        "ending": "failed",
        "pass_seen_at": None,
        "offered_intent_id": None,
        "picker_id": None,
        "body": None,
        "intent_id": OFFER,
        "flag": True,
    }


async def _through_a_hang[T](platform: StandIn, work: Coroutine[Any, Any, T]) -> T:
    """What `work` returns when a database call of its hangs until the call's time is up."""
    with stopped_clock() as clock:
        task = asyncio.create_task(work)
        try:
            await clock.finish(platform.hanging.wait())
            await clock.advance(5.0)
            return await clock.finish(task)
        finally:
            task.cancel()


@pytest.mark.parametrize("first", ["raises", "hangs"])
async def test_the_retry_list_stops_at_its_first_failure(
    platform: StandIn, first: Database
) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD, C: NOTICE})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.database = ["answers", first]
    round_ = messages.run_once()
    await (_through_a_hang(platform, round_) if first == "hangs" else round_)
    assert (await _read(platform, A), await _read(platform, B)) == (AT_CARD, AT_CARD)
    assert (platform.held.held(A), platform.held.held(B)) == (True, True)
    assert platform.told_keys == [C], "the scan still ran"


async def _blocked(platform: StandIn, holder: int, *, besides: Collection[int] = ()) -> set[int]:
    """The backends PostgreSQL reports as waiting for `holder`, once there is a new one."""
    waiting = select(text("pid")).select_from(text("pg_stat_activity"))
    waiting = waiting.where(text(":holder = ANY(pg_blocking_pids(pid))"))
    while True:
        async with platform.sessions() as watcher:
            found = set((await watcher.execute(waiting, {"holder": holder})).scalars())
        if found - set(besides):
            return found


@asynccontextmanager
async def _a_locked(platform: StandIn) -> AsyncIterator[int]:
    """Another transaction holds A's row; its backend."""
    async with platform.sessions() as holder:
        await holder.execute(select(TABLE.c.id).where(TABLE.c.id == "a").with_for_update())
        yield await backend(holder)


async def test_messages_that_stay_locked_keep_no_others_waiting(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    with stopped_clock() as clock:
        async with _a_locked(platform) as holder:
            waiting: set[int] = set()
            for transactions in (2, 6):  # Standing, A; the scan, standing, B, A.
                round_ = asyncio.create_task(messages.run_once())
                waiting |= await clock.finish(_blocked(platform, holder, besides=waiting))
                assert len(platform.order) == transactions
                await clock.advance(5.0)
                await clock.finish(round_)
            endings = [(await _read(platform, key))["ending"] for key in (A, B)]
            assert endings == ["card", "failed"]
            assert (platform.held.held(A), platform.held.held(B)) == (True, False)
        await clock.finish(_until(lambda: platform.open == 0))


async def test_a_lock_on_one_message_costs_a_closing_pass_no_other(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    since = await _now(platform)
    messages = MessagePass(platform)
    messages.keep_unresolved([A, B], told=False, bodies={A: BODY, B: BODY})
    with stopped_clock() as clock:
        async with _a_locked(platform) as holder:
            closing = asyncio.create_task(messages.close(within_s=3.0))
            both = await clock.finish(_blocked(platform, holder))
            await clock.advance(1.0)
            await clock.finish(_blocked(platform, holder, besides=both))
            assert platform.order == ["transaction"] * 2, "both, then A"
            await clock.advance(1.0)
            assert await clock.finish(closing) == Abandoned(unrecorded=1, rows=0)
            assert platform.order == ["transaction"] * 3
            assert await _read(platform, A) == AT_CARD
        await clock.finish(_until(lambda: platform.open == 0))
    owed = {**AT_CARD, "ending": "failed", "decided_at": JUST_NOW, "pass_seen_at": None}
    await _assert_row(platform, since, {**owed, "body": BODY}, B)


async def test_a_batch_that_failed_is_tried_by_message_in_later_rounds(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A, B], told=True, bodies=None)
    rounds: list[tuple[int, list[Database | Gate], list[str]]] = [
        (3, ["answers", "raises"], ["card", "card"]),  # Standing, both, the scan.
        (3, ["answers", "raises"], ["card", "card"]),  # Standing, A, the scan.
        (4, ["answers", "answers", "raises"], ["card", "failed"]),  # Standing, B, A, the scan.
    ]
    for transactions, database, endings in rounds:
        platform.order.clear()
        platform.database = database
        await messages.run_once()
        assert platform.order == ["transaction"] * transactions
        assert [(await _read(platform, key))["ending"] for key in (A, B)] == endings
    assert (platform.held.held(A), platform.held.held(B)) == (True, False)


@pytest.mark.parametrize("closes", [False, True])
async def test_one_body_that_cannot_be_written_holds_back_no_other_message(
    platform: StandIn, closes: bool
) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    since = await _now(platform)
    messages = MessagePass(platform)
    messages.keep_unresolved([A, B], told=False, bodies={A: {"text": object()}, B: BODY})
    if closes:
        await messages.close()
        assert platform.order == ["transaction"] * 3, "both, then A, then B"
    else:
        await messages.run_once()
        assert await _read(platform, B) == AT_CARD
        assert (platform.held.held(A), platform.held.held(B)) == (True, True)
        await messages.run_once()
        assert platform.calls == ["may_post", "tell failed"]
        assert platform.told_keys == [B]
    assert await _read(platform, A) == AT_CARD
    owed = {**AT_CARD, "ending": "failed", "decided_at": JUST_NOW, "pass_seen_at": None}
    await _assert_row(platform, since, {**owed, "body": BODY} if closes else {**owed, **SHOWN}, B)
    assert (platform.held.held(A), platform.held.held(B)) == (not closes, False)


async def test_a_batch_that_cannot_be_written_blocks_no_other(platform: StandIn) -> None:
    unwritable = {A: {"text": object()}}
    await _start(platform, {A: AT_CARD, B: AT_CARD, C: AT_CARD})
    since = await _now(platform)
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=False, bodies=unwritable)
    messages.keep_unresolved([B], told=True, bodies=None)
    with capture_logs() as logs:
        await messages.run_once()
    assert logs == [
        {
            "event": "message_endings.record_refused",
            "log_level": "error",
            "error_type": "StatementError",
            "messages": 1,
        }
    ]
    await _assert_row(platform, since, {**AT_CARD, **FAILED}, key=B)
    assert await _read(platform, A) == AT_CARD
    assert (platform.held.held(A), platform.held.held(B)) == (True, False)

    platform.order.clear()
    messages.keep_unresolved([C], told=True, bodies=None)
    await messages.run_once()
    assert platform.order == ["transaction"] * 4, "standing, A, C and the scan"
    assert (await _read(platform, C))["ending"] == "failed"
    assert await _read(platform, A) == AT_CARD
    assert platform.held.held(A)
    assert platform.calls == []


@pytest.mark.parametrize("read", ["standing", "scan"])
async def test_a_read_that_hangs_ends_its_round_and_not_the_next(
    platform: StandIn, read: str
) -> None:
    await _start(platform, {A: NOTICE})
    since = await _now(platform)
    platform.database = ["hangs"] if read == "standing" else ["answers", "hangs"]
    messages = MessagePass(platform)
    with capture_logs() as logs:
        await _through_a_hang(platform, messages.run_once())
    assert logs == [{"event": "message_endings.round_timed_out", "page": 1, "log_level": "warning"}]
    assert (platform.calls, platform.swept) == ([], [])
    assert not platform.hung_ended.is_set(), "its connection is still closing"
    await messages.run_once()
    assert platform.calls == ["may_post", "tell failed"]
    await _assert_row(platform, since, {**NOTICE, **SHOWN})


async def test_a_process_that_counts_as_dead_only_works_its_retry_list(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: WAITING, C: {**NOTICE, "owner_key": DEAD_WRITER}})
    await _me(platform, alive=False)
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    since = await _now(platform)
    await messages.run_once()
    assert platform.order == ["transaction", "transaction"], "standing and one record call"
    await _assert_row(platform, since, {**AT_CARD, **FAILED}, A)
    assert await _read(platform, B) == WAITING
    assert await _read(platform, C) == {**NOTICE, "owner_key": DEAD_WRITER}
    assert not platform.held.held(A)


@pytest.mark.parametrize("database", ["answers", "raises", "hangs"])
async def test_closing_tries_once_more_and_lets_go(platform: StandIn, database: Database) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.database = [database]
    platform.socket_closes.set()
    closing = messages.close()
    await (_through_a_hang(platform, closing) if database == "hangs" else closing)
    assert (platform.held.held(A), platform.held.held(B)) == (False, False)
    ending = "failed" if database == "answers" else "card"
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == [ending, "failed"]
    assert platform.order == ["transaction", "transaction"], "each batch has one try"
    assert platform.calls == []
    messages.keep_unresolved([C], told=True, bodies=None)
    assert not platform.held.held(C), "there is no later round to record it"


async def _start_closing(platform: StandIn, messages: MessagePass) -> asyncio.Task[None]:
    """`close`, run up to its first wait; "closed" joins the order when it returns."""
    began, freeze = asyncio.Event(), messages.freeze

    def freeze_and_say_so() -> None:
        freeze()
        began.set()

    async def close() -> None:
        await messages.close()
        platform.order.append("closed")

    messages.freeze = freeze_and_say_so
    closing = asyncio.create_task(close())
    async with hang_limit("the pass to begin to close"):
        await began.wait()
    return closing


@pytest.mark.parametrize(
    ("first", "transactions"), [("answers", 3), ("hangs", 4), ("is cancelled", 4)]
)
async def test_closing_during_a_retry_waits_for_it_and_does_the_rest(
    platform: StandIn, first: str, transactions: int
) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    retrying, may_go_on = asyncio.Event(), asyncio.Event()

    async def slow() -> None:
        retrying.set()
        await may_go_on.wait()

    platform.database = ["answers", slow]
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(retrying.wait())
        closing = await _start_closing(platform, messages)
        assert platform.order == ["transaction"] * 2, "it does not work the list beside the round"
        if first == "answers":
            may_go_on.set()
        elif first == "hangs":
            await clock.advance(5.0)
        else:
            round_.cancel()
        await clock.finish(closing)
        await clock.finish(asyncio.gather(round_, return_exceptions=True))
    assert platform.order == [*["transaction"] * transactions, "closed"]
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == ["failed", "failed"]
    assert (platform.held.held(A), platform.held.held(B)) == (False, False)


async def test_the_list_is_worked_by_one_drain_at_a_time(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    trying, may_go_on = asyncio.Event(), asyncio.Event()

    async def slow() -> None:
        trying.set()
        await may_go_on.wait()

    platform.database = [slow]
    with stopped_clock() as clock:
        drains = [asyncio.create_task(messages._retry_records(final=True)) for _ in range(2)]
        await clock.finish(trying.wait())
        await clock.settle()
        assert platform.order == ["transaction"]
        may_go_on.set()
        await clock.finish(asyncio.gather(*drains))
    assert platform.order == ["transaction"] * 2
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == ["failed", "failed"]


@pytest.mark.parametrize("sooner", ["another close", "its caller is cancelled"])
async def test_a_close_that_must_end_sooner_still_tries_every_batch(
    platform: StandIn, sooner: str
) -> None:
    """A is locked by another transaction; its try had 5 s when the time became 1.5 s."""
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    since = await _now(platform)
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=False, bodies={A: BODY})
    messages.keep_unresolved([B], told=False, bodies={B: BODY})
    left = Abandoned(unrecorded=1, rows=0)
    with stopped_clock() as clock:
        async with _a_locked(platform) as holder:
            first = asyncio.create_task(messages.close())
            await clock.finish(_blocked(platform, holder))
            if sooner == "another close":
                second = asyncio.create_task(messages.close(within_s=1.5))
            else:
                first.cancel()
                second = asyncio.create_task(messages.close())
            await clock.settle()
            assert platform.order == ["transaction"], "A still has half of what is left"
            await clock.advance(0.75)
            assert await clock.finish(second) == left
            if sooner == "another close":
                assert await clock.finish(first) == left
            else:
                with pytest.raises(asyncio.CancelledError):
                    await clock.finish(first)
        await clock.finish(_until(lambda: platform.open == 0))
    assert platform.order == ["transaction"] * 2
    assert await _read(platform, A) == AT_CARD
    owed = {**AT_CARD, "ending": "failed", "decided_at": JUST_NOW, "pass_seen_at": None}
    await _assert_row(platform, since, {**owed, "body": BODY}, B)
    await _me(platform, alive=False)
    successor = StandIn(platform.sessions)
    successor.me = LIVE_WRITER
    for _ in range(2):
        await MessagePass(successor).run_once()
    assert (successor.calls, successor.told_keys) == (["may_post", "tell failed"], [B])


async def test_a_second_cancel_ends_the_waiting_and_not_the_close(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    trying, may_go_on = asyncio.Event(), asyncio.Event()

    async def is_down() -> None:
        trying.set()
        await may_go_on.wait()
        raise DatabaseDown

    platform.database = [is_down]
    with stopped_clock() as clock:
        first, second = [asyncio.create_task(messages.close()) for _ in range(2)]
        await clock.finish(trying.wait())
        second.cancel()
        await clock.settle()
        assert not second.done(), "it waits for the close, for at most 1.5 s"
        second.cancel()
        with pytest.raises(asyncio.CancelledError):
            await clock.finish(second)
        assert (messages.closed, platform.order) == (False, ["transaction"])
        may_go_on.set()
        assert await clock.finish(first) == Abandoned(unrecorded=1, rows=0)
        await clock.settle()
    assert platform.order == ["transaction"] * 2, "one try for each, by the one close"
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == ["card", "failed"]
    assert _held(platform.held) == [False, False, False]


@pytest.mark.parametrize("again", [None, 0.75], ids=["once", "twice"])
async def test_a_close_that_must_end_sooner_gives_the_try_under_way_no_more_time(
    platform: StandIn, again: float | None
) -> None:
    """A is locked and has until 1.0 of 2.0; B needs 0.6 s, and a longer A would cost it that."""
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    since = await _now(platform)
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=False, bodies={A: BODY})
    messages.keep_unresolved([B], told=False, bodies={B: BODY})
    reached, slowly = asyncio.Event(), asyncio.Event()

    async def slow() -> None:
        reached.set()
        await slowly.wait()

    platform.database = ["answers", slow]
    left = Abandoned(unrecorded=1, rows=0)
    with stopped_clock() as clock:
        async with _a_locked(platform) as holder:
            closes = [asyncio.create_task(messages.close(within_s=2.0))]
            await clock.finish(_blocked(platform, holder))
            await clock.advance(0.875)
            closes.append(asyncio.create_task(messages.close(within_s=1.0)))
            await clock.advance(0.0625)
            if again is not None:
                closes.append(asyncio.create_task(messages.close(within_s=again)))
            await clock.settle()
            assert platform.order == ["transaction"]
            await clock.advance(0.0625)
            await clock.finish(reached.wait())
            await clock.advance(0.6)
            slowly.set()
            assert await clock.finish(asyncio.gather(*closes)) == [left] * len(closes)
        await clock.finish(_until(lambda: platform.open == 0))
    assert await _read(platform, A) == AT_CARD
    owed = {**AT_CARD, "ending": "failed", "decided_at": JUST_NOW, "pass_seen_at": None}
    await _assert_row(platform, since, {**owed, "body": BODY}, B)


async def test_a_limit_at_the_zero_of_the_clock_is_a_limit(
    platform: StandIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    platform.database = ["hangs"]
    platform.socket_closes.set()
    clock = StoppedClock(-1.5)
    monkeypatch.setattr(asyncio.get_running_loop(), "time", clock.now)
    closing = asyncio.create_task(messages.close(within_s=1.5))
    await clock.finish(platform.hanging.wait())
    await clock.advance(1.0)
    closing.cancel()
    await clock.settle()
    assert not closing.done()
    await clock.advance(0.5)
    with pytest.raises(asyncio.CancelledError):
        await clock.finish(closing)
    assert messages.closed


@pytest.mark.parametrize("within_s", [0.0, 3.0])
async def test_no_last_try_starts_once_the_time_is_gone(platform: StandIn, within_s: float) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD, C: AT_CARD})
    final_calls: list[asyncio.Task[Any]] = []

    class ObservedPass(MessagePass):
        def start_call[T](
            self, work: Coroutine[Any, Any, T], *, final: bool = False
        ) -> asyncio.Task[T]:
            task = super().start_call(work, final=final)
            if final:
                final_calls.append(task)
            return task

    messages = ObservedPass(platform)
    for key in (A, B, C):
        messages.keep_unresolved([key], told=True, bodies=None)
    platform.database = ["hangs"]
    tried = int(within_s > 0)
    with stopped_clock() as clock:
        closing = asyncio.create_task(messages.close(within_s=within_s))
        if tried:
            await clock.finish(platform.hanging.wait())
            await clock.advance(within_s)  # The loop was busy until then.
        assert await clock.finish(closing) == Abandoned(unrecorded=3, rows=0, calls=tried)
    assert len(final_calls) == tried
    assert platform.order == ["transaction"] * tried
    assert _held(platform.held) == [False, False, False]


@pytest.mark.parametrize("moment", ["before it starts", "at its checkout"])
async def test_a_last_try_that_gets_going_too_late_asks_the_database_nothing(
    platform: StandIn, moment: str
) -> None:
    """The loop was busy between the last look at the clock and the try's own step."""
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    ran = _watch(platform, _nothing)
    with stopped_clock() as clock:
        if moment == "at its checkout":

            async def busy() -> None:
                clock._now += 1.5

            platform.database = [busy]
        else:
            start_call = messages.start_call

            def busy_start(work: Coroutine[Any, Any, Any], *, final: bool = False) -> Any:
                clock._now += 1.5
                return start_call(work, final=final)

            messages.start_call = busy_start
        left = await clock.finish(messages.close(within_s=1.5))
    opened = int(moment == "at its checkout")
    assert (left, ran) == (Abandoned(unrecorded=1, rows=0, calls=opened), [])
    assert platform.order == ["transaction"] * opened
    assert await _read(platform) == AT_CARD


@pytest.mark.parametrize("started", [False, True], ids=["before its first step", "in a try"])
async def test_a_closing_task_that_is_cancelled_lets_go_and_says_so(
    platform: StandIn, started: bool
) -> None:
    """Every caller hears that the close was broken off, and not that it was cancelled itself."""
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.database = ["hangs"]
    with stopped_clock() as clock:
        closes = [asyncio.create_task(messages.close()) for _ in range(2)]
        if started:
            await clock.finish(platform.hanging.wait())
        else:
            await asyncio.sleep(0)
        closing = messages._closing
        assert closing is not None
        ended: list[tuple[bool, list[bool]]] = []
        closing.add_done_callback(lambda _: ended.append((messages.closed, _held(platform.held))))
        closing.cancel()
        told = await clock.finish(asyncio.gather(*closes, return_exceptions=True))
        with pytest.raises(CloseAborted):
            await clock.finish(messages.close())
    assert ended == [(True, [False, False, False])], "whether or not a caller still waits"
    left = Abandoned(unrecorded=2, rows=0, calls=int(started))
    assert [(type(error), getattr(error, "left", None)) for error in told] == [
        (CloseAborted, left)
    ] * 2
    assert platform.order == ["transaction"] * int(started)
    assert messages.closed
    assert _held(platform.held) == [False, False, False]


async def test_a_closing_task_cancelled_before_its_cut_cancels_and_counts_what_runs(
    platform: StandIn,
) -> None:
    await _start(platform, {A: NOTICE})
    messages = MessagePass(platform)
    platform.may_answer.clear()
    work: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    messages.join_at_close(work)
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.asked_to_post.wait())
        closing = asyncio.create_task(messages.close())
        await clock.settle()
        assert messages._closing is not None
        messages._closing.cancel()
        with pytest.raises(CloseAborted) as aborted:
            await clock.finish(closing)
        await clock.finish(round_)
    assert aborted.value.left == Abandoned(unrecorded=0, rows=1)
    assert work.cancelled()
    assert (platform.calls, platform.held.held(A)) == (["may_post"], False)


class _Stop(BaseException):
    """What is not caught as an ordinary error."""


@contextmanager
def _log_breaks(error: BaseException) -> Iterator[None]:
    def broken(*_: object) -> NoReturn:
        raise error

    processors = structlog.get_config()["processors"]
    before = list(processors)
    processors[:] = [broken]
    try:
        yield
    finally:
        processors[:] = before


async def test_a_broken_log_costs_no_message_its_record(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD, C: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.database = ["raises"]
    with _log_breaks(BrokenPipeError()), stopped_clock() as clock:
        failure = start_live_failure(
            platform, messages, [C], say=platform.say(Refused()), commit_raised=False
        )
        await clock.finish(failure)
        assert platform.held.held(C), "kept, although neither failure could be logged"
        assert await clock.finish(messages.close()) == Abandoned(unrecorded=0, rows=0)
    assert [(await _read(platform, key))["ending"] for key in (A, B, C)] == ["failed"] * 3


async def test_a_batch_stays_listed_when_its_round_breaks_off(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A, B], told=True, bodies=None)
    platform.database = ["answers", "raises"]
    with _log_breaks(_Stop()), pytest.raises(_Stop):
        await messages.run_once()
    assert _held(platform.held) == [True, True, False]
    assert await messages.close() == Abandoned(unrecorded=0, rows=0)
    assert _held(platform.held) == [False, False, False]
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == ["failed", "failed"]


@pytest.mark.parametrize("error", [Refused, asyncio.CancelledError])
async def test_work_that_cannot_be_cancelled_does_not_stop_the_last_tries(
    platform: StandIn, error: type[BaseException]
) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    work: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    asked = 0

    def refuses() -> NoReturn:
        nonlocal asked
        asked += 1
        raise error

    messages.join_at_close(work, cancel=refuses)
    with stopped_clock() as clock, capture_logs() as logs:
        closing = asyncio.create_task(messages.close(within_s=1.5))
        await clock.advance(0.5)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=0)
    work.cancel()
    assert asked == 1
    assert [(line["event"], line["error_type"]) for line in logs] == [
        ("message_endings.cancel_failed", error.__name__)
    ]
    assert (await _read(platform))["ending"] == "failed"


@pytest.mark.parametrize("where", ["a row", "a handler's telling", "joined work", "the sweep"])
async def test_a_close_from_inside_what_it_waits_for_is_refused(
    platform: StandIn, where: str
) -> None:
    """It would wait for itself. The pass is as it was, and the right caller can close it."""
    await _start(platform, {A: WAITING if where == "a handler's telling" else NOTICE})
    messages = MessagePass(platform)
    refused: list[str] = []

    async def closes(*_: object) -> bool:
        try:
            await messages.close()
        except RuntimeError as error:
            refused.append(str(error))
        return True

    with stopped_clock() as clock:
        if where == "a handler's telling":
            await clock.finish(end(platform, [A], "failed", say=closes, joined_by=messages))
        elif where == "joined work":
            work = asyncio.create_task(closes())
            messages.join_at_close(work)
            await clock.finish(work)
        else:
            setattr(platform, "tell" if where == "a row" else "sweep", closes)
            await clock.finish(messages.run_once())
        assert refused == [
            "close() waits for the work that called it; signal the task that closes the pass"
        ]
        assert (messages.cut_off, messages._frozen) == (False, False)
        assert await clock.finish(messages.close()) == Abandoned(unrecorded=0, rows=0)


@pytest.mark.parametrize("within_s", [3.0, None])
async def test_a_try_that_is_cancelled_from_inside_does_not_end_the_last_tries(
    platform: StandIn, within_s: float | None
) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.database = [_cancels_itself]
    with stopped_clock() as clock:
        closing = messages.close(within_s=within_s)
        assert await clock.finish(closing) == Abandoned(unrecorded=1, rows=0)
    assert platform.order == ["transaction"] * 2
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == ["card", "failed"]


async def test_a_read_that_is_cancelled_from_inside_does_not_look_like_a_shutdown(
    platform: StandIn,
) -> None:
    """A cancellation out of a round would end the loop that runs the rounds."""
    platform.database = [_cancels_itself]
    with pytest.raises(ConnectionAbortedError):
        await MessagePass(platform).run_once()


async def _never() -> None:
    await asyncio.Event().wait()


async def test_a_close_with_little_time_gives_up_a_hung_row_and_still_records(
    platform: StandIn,
) -> None:
    await _start(platform, {A: NOTICE, B: AT_CARD, C: NOTICE})
    since = await _now(platform)
    messages = MessagePass(platform)
    telling, ended = asyncio.Event(), asyncio.Event()
    tell = platform.tell

    async def hung_tell(row: Owed, notice: Notice) -> bool:
        await tell(row, notice)
        telling.set()
        try:
            await _never()
        finally:
            ended.set()
        return True

    platform.tell = hung_tell
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(telling.wait())
        messages.keep_unresolved([B], told=True, bodies=None)
        platform.order.clear()
        closing = asyncio.create_task(messages.close(within_s=3.0))
        await clock.advance(1.25)
        assert (closing.done(), ended.is_set(), platform.order) == (False, False, [])
        await clock.advance(0.25)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=1)
        await clock.finish(round_)
    assert ended.is_set()
    assert platform.order == ["transaction"], "one record, and no send after the cut"
    assert platform.told_keys == [A]
    await _assert_row(platform, since, {**AT_CARD, **FAILED}, B)
    assert (await _read(platform, A))["shown_at"] is None, "its next owner sends it"
    assert _held(platform.held) == [False, False, False]


async def _deaf(platform: StandIn) -> None:
    """Goes on when it is told to, whoever cancels it before."""
    platform.deaf.set()
    while not platform.deaf_may_go_on.is_set():
        with suppress(asyncio.CancelledError):
            await platform.deaf_may_go_on.wait()


#: Where a row is when it does not hear its cancel: the row, the platform's call, its answer.
DEAF: dict[str, tuple[Mapping[str, Any], str, object]] = {
    "it may tell": (NOTICE, "may_post", "yes"),
    "it may not tell": (NOTICE, "may_post", "no"),
    "it may decide": (WAITING, "may_post", "yes"),
    "it was told": (NOTICE, "tell", True),
    "its offer was taken": (OFFERED, "ask", "taken"),
    "it was not replayed": ({**WAITING, "pass_seen_at": JUST_NOW}, "replay", False),
}


@pytest.mark.parametrize("within_s", [3.0, None])
@pytest.mark.parametrize("where", DEAF)
async def test_a_row_that_does_not_end_is_given_up_and_starts_nothing_more(
    platform: StandIn, where: str, within_s: float | None
) -> None:
    start, call, answer = DEAF[where]
    await _start(platform, {A: start, B: AT_CARD})
    since = await _now(platform)
    platform.replays = call == "replay"
    messages = MessagePass(platform, row_s=60.0)

    async def deaf(*_: object) -> object:
        await _deaf(platform)
        return answer

    setattr(platform, call, deaf)
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.deaf.wait())
        messages.keep_unresolved([B], told=True, bodies=None)
        left = await _read(platform, A)
        platform.order.clear()
        platform.calls.clear()
        closing = asyncio.create_task(messages.close(within_s=within_s))
        for seconds in (60.0 if within_s is None else 1.5, 0.25):
            await clock.advance(seconds)
        assert (closing.done(), platform.order) == (False, [])
        assert messages.cut_off
        with pytest.raises(asyncio.CancelledError):
            messages.start_call(_nothing())
        await clock.advance(0.25)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=1)
        assert platform.order == ["transaction"], "one record"
        platform.deaf_may_go_on.set()
        await clock.finish(round_)
        await clock.finish(_until(lambda: not platform.held.held(A)))
        await clock.settle()
    assert platform.order == ["transaction"], "no send and no transaction"
    assert await _read(platform, A) == left
    await _assert_row(platform, since, {**AT_CARD, **FAILED}, B)


async def test_every_close_gives_the_one_result(platform: StandIn) -> None:
    """Two at once, over one row that hangs and one batch that fails, and one afterwards."""
    await _start(platform, {A: NOTICE, B: AT_CARD})
    messages = MessagePass(platform)

    async def deaf(row: Owed) -> Literal["yes", "no", "unknown"]:
        await _deaf(platform)
        return "yes"

    platform.may_post = deaf
    left = Abandoned(unrecorded=1, rows=1)
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.deaf.wait())
        messages.keep_unresolved([B], told=True, bodies=None)
        platform.order.clear()
        platform.database = ["raises"]
        closes = [asyncio.create_task(messages.close(within_s=limit)) for limit in (None, 3.0)]
        await clock.advance(1.5)
        await clock.advance(0.5)
        assert await clock.finish(asyncio.gather(*closes)) == [left, left]
        assert await clock.finish(messages.close(within_s=3.0)) == left
        platform.deaf_may_go_on.set()
        await clock.finish(round_)
    assert platform.order == ["transaction"], "the batch had one try"


@pytest.mark.parametrize("within_s", [3.0, None])
async def test_a_transaction_that_gets_its_connection_after_the_cut_runs_nothing(
    platform: StandIn, within_s: float | None
) -> None:
    await _start(platform, {A: NOTICE})
    messages = MessagePass(platform, deadline_s=90.0)
    platform.database = ["answers", "answers", lambda: _deaf(platform)]
    ran = _watch(platform, _nothing)
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.deaf.wait())
        ran.clear()
        closing = asyncio.create_task(messages.close(within_s=within_s))
        for seconds in (60.0, 0.5, 90.0) if within_s is None else (1.5, 0.5, 1.0):
            await clock.advance(seconds)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=1, calls=1)
        platform.deaf_may_go_on.set()
        await clock.finish(round_)
        await clock.finish(_until(lambda: platform.open == 0))
        await clock.settle()
    assert (ran, platform.order) == ([], ["transaction"] * 3)
    assert await _read(platform) == NOTICE


@pytest.mark.parametrize("within_s", [3.0, None])
async def test_a_row_that_goes_on_during_the_last_tries_starts_nothing(
    platform: StandIn, within_s: float | None
) -> None:
    await _start(platform, {A: NOTICE, B: AT_CARD})
    messages = MessagePass(platform)

    async def deaf(row: Owed) -> Literal["yes", "no", "unknown"]:
        await _deaf(platform)
        return "yes"

    async def meanwhile() -> None:
        platform.deaf_may_go_on.set()
        await _until(lambda: not platform.held.held(A))

    platform.may_post = deaf
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.deaf.wait())
        messages.keep_unresolved([B], told=True, bodies=None)
        platform.order.clear()
        platform.database = [meanwhile]
        closing = asyncio.create_task(messages.close(within_s=within_s))
        for seconds in (60.0 if within_s is None else 1.5, 0.5):
            await clock.advance(seconds)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=1)
        await clock.finish(round_)
    assert platform.order == ["transaction"], "the last try of B"


def _cut_after(platform: StandIn, messages: MessagePass, number: int) -> None:
    """The cut falls once this transaction's call has ended and before its caller wakes.

    It is the cut alone: a close would cancel the caller too, in the same step.
    """
    transaction = platform.transaction

    @asynccontextmanager
    async def watched() -> AsyncIterator[AsyncSession]:
        async with transaction() as session:
            if platform.order.count("transaction") == number:
                call = asyncio.current_task()
                assert call is not None
                call.add_done_callback(lambda _: messages._cut())
            yield session

    platform.transaction = watched


#: What a row would do next: the row, the last transaction before it, all it did until then.
NEXT: dict[str, tuple[Mapping[str, Any], int, list[str]]] = {
    "ask to post, for a notice": (NOTICE, 3, ["transaction"] * 3),
    "ask to post, for a decision": (WAITING, 3, ["transaction"] * 3),
    "ask the reply": (OFFERED, 3, ["transaction"] * 3),
    "tell": (NOTICE, 4, ["transaction"] * 3 + ["may_post", "transaction"]),
    "forget": (OFFERED, 4, ["transaction"] * 3 + ["ask", "transaction"]),
    "replay": (WAITING, 4, ["transaction"] * 4),
}


def _as_it_is_scheduled(messages: MessagePass, number: int, happens: Callable[[], object]) -> None:
    """`happens` runs once the task of this platform call exists and before its first step."""
    platform_call, calls = messages._platform_call, 0

    async def watched(call: Callable[[], Awaitable[Any]]) -> Any:
        nonlocal calls
        calls += 1
        if calls == number:
            asyncio.get_running_loop().call_soon(happens)
        return await platform_call(call)

    messages._platform_call = watched


@pytest.mark.parametrize("scheduled", [False, True], ids=["before the call", "as it starts"])
@pytest.mark.parametrize("step", NEXT)
async def test_nothing_a_row_would_do_next_starts_after_the_cut(
    platform: StandIn, step: str, scheduled: bool
) -> None:
    start, number, done = NEXT[step]
    await _start(platform, {A: start})
    platform.answer, platform.replays = "taken", step == "replay"
    messages = MessagePass(platform)
    if scheduled:
        _as_it_is_scheduled(messages, 1 if done[-2] == "transaction" else 2, messages._cut)
    else:
        _cut_after(platform, messages, number)
    await messages.run_once()
    assert messages.cut_off
    assert platform.order == done


async def test_a_handler_cut_off_after_its_decision_says_nothing(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    messages = MessagePass(platform)
    _cut_after(platform, messages, 1)
    with pytest.raises(asyncio.CancelledError):
        await end(platform, [A], "failed", say=_short(platform, True), joined_by=messages)
    assert platform.order == ["transaction"]
    assert (await _read(platform))["ending"] == "failed", "its notice is owed"


async def test_a_record_that_gets_its_connection_after_the_cut_writes_nothing(
    platform: StandIn,
) -> None:
    """The live failure's own record, let in while the close makes its last try."""
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    trying, may_fail = asyncio.Event(), asyncio.Event()

    async def is_down() -> None:
        trying.set()
        await may_fail.wait()
        raise DatabaseDown

    platform.database = [lambda: _deaf(platform), is_down]
    ran = _watch(platform, _nothing)
    with stopped_clock() as clock:
        start_live_failure(platform, messages, [A], say=platform.say(), commit_raised=False)
        await clock.finish(platform.deaf.wait())
        closing = asyncio.create_task(messages.close(within_s=1.5))
        await clock.finish(trying.wait())
        platform.deaf_may_go_on.set()
        await clock.settle()
        await clock.finish(_until(lambda: platform.open == 0))
        assert (messages.cut_off, messages.closed, ran) == (True, False, [])
        may_fail.set()
        assert await clock.finish(closing) == Abandoned(unrecorded=1, rows=0)
    assert ran == []
    assert await _read(platform) == AT_CARD


async def test_a_last_try_that_gets_its_connection_after_the_close_writes_nothing(
    platform: StandIn,
) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    platform.database = [lambda: _deaf(platform)]
    ran = _watch(platform, _nothing)
    with stopped_clock() as clock:
        closing = asyncio.create_task(messages.close(within_s=1.5))
        await clock.finish(platform.deaf.wait())
        await clock.advance(1.5)
        assert await clock.finish(closing) == Abandoned(unrecorded=1, rows=0, calls=1)
        platform.deaf_may_go_on.set()
        await clock.settle()
        await clock.finish(_until(lambda: platform.open == 0))
    assert ran == []
    assert await _read(platform) == AT_CARD


@pytest.mark.parametrize("where", ["standing", "scan", "sweep"])
async def test_a_round_that_the_cut_interrupts_ends_quietly(platform: StandIn, where: str) -> None:
    """It neither raises nor looks cancelled, and what it was in is not left running."""
    await _start(platform, {A: NOTICE})
    messages = MessagePass(platform)
    reached, ended = asyncio.Event(), asyncio.Event()

    async def hangs() -> None:
        reached.set()
        try:
            await _never()
        finally:
            ended.set()

    until_then: dict[str, list[Database | Gate]] = {
        "standing": [hangs],
        "scan": ["answers", hangs],
        "sweep": [],
    }
    platform.database = until_then[where]
    platform.sweeping = hangs
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(reached.wait())
        assert await clock.finish(messages.close()) == Abandoned(unrecorded=0, rows=0)
        await clock.finish(ended.wait())
        await clock.finish(round_)
    assert (platform.calls, logs) == ([], [])
    assert await _read(platform) == NOTICE


@pytest.mark.parametrize("ends", [True, False], ids=["rolls back", "goes on rolling back"])
@pytest.mark.parametrize("within_s", [3.0, None])
@pytest.mark.parametrize("whose", ["a row's", "a handler's"])
async def test_a_close_waits_for_the_roll_back_of_what_it_cancelled(
    platform: StandIn, whose: str, within_s: float | None, ends: bool
) -> None:
    """The adapter closes its database next; the stand-in's barrier holds the roll-back up."""
    await _start(platform, {A: NOTICE if whose == "a row's" else WAITING})
    messages = MessagePass(platform, deadline_s=90.0, row_s=60.0)
    say = _short(platform, True)
    if whose == "a row's":
        platform.database = ["answers", "answers", "hangs"]
        work: Coroutine[Any, Any, object] = messages.run_once()
    else:
        platform.database = ["hangs"]
        work = end(platform, [A], "failed", say=say, joined_by=messages, deadline_s=60.0)
    with stopped_clock() as clock:
        task = asyncio.create_task(work)
        await clock.finish(platform.hanging.wait())
        closing = asyncio.create_task(messages.close(within_s=within_s))
        await clock.advance(60.0 if within_s is None else 1.5)
        await clock.settle()
        assert (platform.hung_cancelled.is_set(), closing.done()) == (True, False)
        if ends:
            platform.socket_closes.set()
        else:
            await clock.advance(89.75 if within_s is None else 1.25)
            assert not closing.done()
            await clock.advance(0.25)
        given_up = Abandoned(unrecorded=0, rows=int(whose == "a row's"), calls=int(not ends))
        assert await clock.finish(closing) == given_up
        assert platform.hung_ended.is_set() == ends
        await clock.finish(asyncio.wait([task]))
    assert platform.calls == []


@pytest.mark.parametrize("ends", [True, False])
async def test_a_close_waits_for_a_session_that_is_letting_go(
    platform: StandIn, ends: bool
) -> None:
    """SQLAlchemy ends a session in a task of its own; a cancel would only lose sight of it."""
    await _start(platform, {A: NOTICE})
    messages = MessagePass(platform)
    platform.database = ["answers", "answers", "ends late"]
    with stopped_clock() as clock:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.hanging.wait())
        closing = asyncio.create_task(messages.close(within_s=3.0))
        await clock.advance(1.5)
        await clock.advance(1.25)
        assert (closing.done(), platform.open) == (False, 1)
        if ends:
            platform.socket_closes.set()
        else:
            await clock.advance(0.25)
        left = Abandoned(unrecorded=0, rows=1, calls=int(not ends))
        assert await clock.finish(closing) == left
        await clock.finish(round_)
        assert (await _read(platform))["pass_seen_at"] is not None or not ends
        platform.socket_closes.set()
    assert platform.calls == []


async def test_a_pass_that_closed_starts_no_round_and_ends_nothing(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    messages = MessagePass(platform)
    await messages.close()
    await messages.run_once()
    with pytest.raises(asyncio.CancelledError):
        await end(platform, [A], "failed", say=_short(platform, True), joined_by=messages)
    assert platform.order == []
    assert await _read(platform) == WAITING


async def test_a_close_with_little_time_says_what_the_database_refused(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    platform.database = ["raises"]
    with stopped_clock() as clock:
        assert await clock.finish(messages.close(within_s=3.0)) == Abandoned(unrecorded=1, rows=0)
        assert not platform.held.held(A)
        platform.order.clear()
        assert await clock.finish(messages.close(within_s=3.0)) == Abandoned(unrecorded=1, rows=0)
    assert platform.order == [], "a second close tells the same and tries nothing"


async def test_the_last_tries_share_the_time_that_is_left(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.database = ["hangs"]
    platform.socket_closes.set()
    with stopped_clock() as clock:
        closing = asyncio.create_task(messages.close(within_s=3.0))
        await clock.finish(platform.hanging.wait())
        await clock.advance(1.5)
        assert await clock.finish(closing) == Abandoned(unrecorded=1, rows=0)
    assert platform.order == ["transaction", "transaction"]
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == ["card", "failed"]


@pytest.mark.parametrize("within_s", [3.0, None])
async def test_a_close_cancelled_while_it_waits_cuts_at_once_and_still_records(
    platform: StandIn, within_s: float | None
) -> None:
    await _start(platform, {A: NOTICE, B: AT_CARD, C: AT_CARD})
    messages = MessagePass(platform)

    async def hangs(wording: Literal["failed", "uncertain"]) -> bool:
        platform.order.append("say")
        await _never()
        return True

    with stopped_clock() as clock:
        async with _round_waiting_at_a(platform, messages):
            messages.keep_unresolved([B], told=True, bodies=None)
            platform.order.clear()
            closing = asyncio.create_task(messages.close(within_s=within_s))
            await clock.settle()
            closing.cancel()
            work = start_live_failure(platform, messages, [C], say=hangs, commit_raised=False)
            with pytest.raises(asyncio.CancelledError):
                await clock.finish(closing)
            assert messages.closed
            assert _held(platform.held) == [False, False, False]
            await clock.finish(work)
    done = ["say", "transaction", "transaction"]
    assert platform.order == done, "the send began before the cut, and only the records after it"
    assert (await _read(platform, A))["shown_at"] is None
    shown = [(await _read(platform, key))["shown_at"] is not None for key in (B, C)]
    assert shown == [True, False]
    assert (await _read(platform, C))["ending"] == "failed"


async def test_a_live_failure_that_starts_after_the_cut_sends_nothing(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([B], told=True, bodies=None)
    works: list[asyncio.Future[None]] = []

    async def meanwhile() -> None:
        work = start_live_failure(platform, messages, [A], say=platform.say(), commit_raised=False)
        works.append(work)
        await asyncio.wait(works)

    platform.database = [meanwhile]
    with stopped_clock() as clock:
        closing = messages.close(within_s=3.0)
        assert await clock.finish(closing) == Abandoned(unrecorded=1, rows=0)
    assert platform.order == ["transaction"], "the last try of B"
    assert not platform.held.held(A)


async def test_a_live_failure_told_as_the_close_cuts_it_off_is_not_told_again(
    platform: StandIn,
) -> None:
    """The cut and the cancel fall once the send has ended and before anybody has read it."""
    await _start(platform, {A: AT_CARD})
    since = await _now(platform)
    messages = MessagePass(platform)
    works: list[asyncio.Future[None]] = []

    def cut_off(send: asyncio.Task[Any]) -> None:
        assert send.result() is True
        messages._cut()
        works[0].cancel()

    async def say(wording: Literal["failed", "uncertain"]) -> bool:
        send = asyncio.current_task()
        assert send is not None
        send.add_done_callback(cut_off)
        return await platform.say()(wording)

    with stopped_clock() as clock:
        works.append(start_live_failure(platform, messages, [A], say=say, commit_raised=False))
        await clock.finish(works[0])
        assert platform.order == ["say failed"], "its record is left to the close"
        assert await clock.finish(messages.close(within_s=1.5)) == Abandoned(unrecorded=0, rows=0)
    assert platform.order == ["say failed", "transaction"]
    await _assert_row(platform, since, {**AT_CARD, **FAILED})
    await _me(platform, alive=False)
    successor = StandIn(platform.sessions)
    successor.me = LIVE_WRITER
    await MessagePass(successor).run_once()
    assert successor.calls == []


async def test_a_live_failure_cut_off_by_the_close_is_recorded_as_not_told(
    platform: StandIn,
) -> None:
    await _start(platform, {A: AT_CARD})
    since = await _now(platform)
    messages = MessagePass(platform)

    async def hangs(wording: Literal["failed", "uncertain"]) -> bool:
        await _never()
        return True

    with stopped_clock() as clock:
        work = start_live_failure(
            platform, messages, [A], say=hangs, commit_raised=False, bodies={A: BODY}
        )
        # No time to wait at all: the failure has not even had its first step.
        assert await clock.finish(messages.close(within_s=1.5)) == Abandoned(unrecorded=0, rows=0)
        await clock.finish(work)
    assert platform.order == ["transaction"]
    owed = {**AT_CARD, "ending": "failed", "decided_at": JUST_NOW, "pass_seen_at": None}
    await _assert_row(platform, since, {**owed, "body": BODY})
    assert not platform.held.held(A)


async def test_a_live_failure_cut_off_and_not_recorded_is_counted(platform: StandIn) -> None:
    """After the cut its only try is the close's own, which knows how much time is left."""
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    platform.database = ["hangs"]

    async def hangs(wording: Literal["failed", "uncertain"]) -> bool:
        await _never()
        return True

    with stopped_clock() as clock:
        work = start_live_failure(platform, messages, [A], say=hangs, commit_raised=False)
        closing = asyncio.create_task(messages.close(within_s=1.5))
        await clock.finish(platform.hanging.wait())
        await clock.advance(1.5)
        assert await clock.finish(closing) == Abandoned(unrecorded=1, rows=0, calls=1)
        await clock.finish(work)
    assert not platform.held.held(A)


async def test_a_handler_still_telling_is_cut_off_by_the_close(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    messages = MessagePass(platform)
    saying = asyncio.Event()

    async def hangs() -> bool:
        saying.set()
        await _never()
        return True

    with stopped_clock() as clock:
        handler = asyncio.create_task(end(platform, [A], "failed", say=hangs, joined_by=messages))
        await clock.finish(saying.wait())
        closing = asyncio.create_task(messages.close(within_s=3.0))
        await clock.advance(1.5)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=0)
        assert handler.cancelled()
    row = await _read(platform)
    assert (platform.order, row["ending"], row["shown_at"]) == (["transaction"], "failed", None)


async def test_a_handler_that_does_not_hear_its_cancel_confirms_nothing_late(
    platform: StandIn,
) -> None:
    await _start(platform, {A: WAITING})
    messages = MessagePass(platform)

    async def say() -> bool:
        await _deaf(platform)
        return True

    with stopped_clock() as clock:
        handler = asyncio.create_task(end(platform, [A], "failed", say=say, joined_by=messages))
        await clock.finish(platform.deaf.wait())
        closing = asyncio.create_task(messages.close(within_s=3.0))
        await clock.advance(1.5)
        await clock.advance(0.5)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=0)
        platform.deaf_may_go_on.set()
        assert await clock.finish(handler) == [A]
        await clock.settle()
    assert platform.order == ["transaction"], "the decision"
    assert (await _read(platform))["shown_at"] is None, "its next owner sends it"


async def test_a_retry_that_hangs_in_a_round_leaves_the_close_its_last_try(
    platform: StandIn,
) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    platform.database = ["answers", "hangs"]
    recorded = asyncio.Event()
    platform.committed = {3: recorded.set}
    with stopped_clock() as clock, capture_logs() as logs:
        round_ = asyncio.create_task(messages.run_once())
        await clock.finish(platform.hanging.wait())
        closing = asyncio.create_task(messages.close(within_s=3.0))
        await clock.advance(1.5)
        await clock.finish(round_)
        await clock.finish(recorded.wait())
        await clock.settle()
        assert not closing.done(), "the hung try's connection is still closing"
        await clock.advance(1.5)
        assert await clock.finish(closing) == Abandoned(unrecorded=0, rows=0, calls=1)
    assert logs == [], "the round leaves its try to the close"
    assert platform.order == ["transaction"] * 3, "standing, the hung try, the last try"
    assert (await _read(platform))["ending"] == "failed"


async def test_a_round_frozen_during_a_retry_leaves_the_rest_to_the_close(
    platform: StandIn,
) -> None:
    await _start(platform, {A: AT_CARD, B: AT_CARD})
    messages = MessagePass(platform)
    messages.keep_unresolved([A], told=True, bodies=None)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.committed[2] = messages.freeze
    await messages.run_once()
    assert platform.order == ["transaction"] * 2, "standing and A"
    assert (platform.held.held(A), platform.held.held(B)) == (False, True)
    await messages.close()
    assert [(await _read(platform, key))["ending"] for key in (A, B)] == ["failed", "failed"]


async def test_a_round_frozen_during_its_scan_does_nothing_more(platform: StandIn) -> None:
    await _start(platform, {A: OFFERED, B: NOTICE})
    messages = MessagePass(platform)
    platform.committed[2] = messages.freeze
    await messages.run_once()
    assert (platform.order, platform.swept) == (["transaction", "transaction"], [])


@pytest.mark.parametrize("scheduled", [False, True], ids=["before the call", "as it starts"])
@pytest.mark.parametrize("owner", [ME, DEAD_WRITER], ids=["mine", "a dead writer's"])
async def test_a_message_is_not_run_again_once_the_pass_is_frozen(
    platform: StandIn, owner: int, scheduled: bool
) -> None:
    """Frozen after the last look at the row and before the hand-over."""
    await _start(platform, {A: {**WAITING, "owner_key": owner, "pass_seen_at": JUST_NOW}})
    platform.replays = True
    messages = MessagePass(platform)
    if scheduled:
        _as_it_is_scheduled(messages, 1, messages.freeze)
    else:
        platform.committed[3] = messages.freeze
    await messages.run_once()
    assert platform.order == ["transaction"] * 3
    assert await _read(platform) == {**WAITING, "flag": owner == ME}


async def test_a_frozen_round_stops_after_the_row_it_is_on(platform: StandIn) -> None:
    await _start(platform, {A: NOTICE, B: NOTICE})
    messages = MessagePass(platform)
    async with _round_waiting_at_a(platform, messages):
        messages.freeze()
    assert platform.told_keys == [A]
    platform.order.clear()
    await messages.run_once()
    assert platform.order == ["transaction"], "standing alone: there is no new scan"


async def test_closing_waits_for_the_row_that_is_running(platform: StandIn) -> None:
    await _start(platform, {A: NOTICE})
    messages = MessagePass(platform)
    async with _round_waiting_at_a(platform, messages):
        platform.order.clear()
        closing = await _start_closing(platform, messages)
    async with hang_limit("the pass to close"):
        await closing
    assert platform.order == ["transaction", "tell failed", "transaction", "closed"]
    assert (await _read(platform, A))["shown_at"] is not None


async def test_closing_waits_for_the_row_and_the_live_failures_that_are_running(
    platform: StandIn,
) -> None:
    await _start(platform, {A: NOTICE, B: AT_CARD})
    messages = MessagePass(platform)
    saying, may_say = asyncio.Event(), asyncio.Event()

    async def slow(wording: Literal["failed", "uncertain"]) -> bool:
        saying.set()
        await may_say.wait()
        return await platform.say()(wording)

    with stopped_clock() as clock:
        async with _round_waiting_at_a(platform, messages):
            start_live_failure(platform, messages, [B], say=slow, commit_raised=False)
            platform.order.clear()
            closing = asyncio.create_task(messages.close())
            await clock.finish(saying.wait())
            assert not closing.done()
        assert platform.told_keys == [A]
        assert not closing.done(), "the live failure still tells"
        platform.database = ["raises"]
        may_say.set()
        await clock.finish(closing)
    assert platform.order == [
        "transaction",
        "tell failed",
        "transaction",
        "say failed",
        "transaction",
        "transaction",
    ]
    assert (await _read(platform, B))["shown_at"] is not None, "the last flush recorded it"
    assert not platform.held.held(B)


async def test_a_live_failure_after_the_pass_closed_is_refused_and_logged(
    platform: StandIn,
) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    await messages.close()
    with capture_logs() as logs:
        await start_live_failure(platform, messages, [A], say=platform.say(), commit_raised=False)
    assert logs[-1] == {
        "event": "message_endings.record_abandoned",
        "log_level": "warning",
        "messages": 1,
        "told": False,
    }
    assert platform.order == [], "its clients may be closed"
    assert not platform.held.held(A)


async def test_what_was_told_is_not_told_again_when_the_pass_closes_during_a_round(
    platform: StandIn,
) -> None:
    await _start(platform, {A: NOTICE, B: WAITING})
    messages = MessagePass(platform)
    messages.keep_unresolved([B], told=True, bodies=None)
    platform.database = ["answers", "raises"]
    async with _round_waiting_at_a(platform, messages):
        platform.database = ["answers", "answers", "raises"]
        closing = asyncio.create_task(messages.close())
    async with hang_limit("the pass to close"):
        await closing
    assert platform.told_keys == [A]
    assert not platform.held.held(B)
    assert await _read(platform, B) == WAITING


# What a handler calls.


def _short(platform: StandIn, delivered: bool) -> Callable[[], Awaitable[bool]]:
    async def say() -> bool:
        return await platform.say(delivered)("failed")

    return say


@pytest.mark.parametrize("delivered", [True, False])
async def test_a_handler_decides_then_tells_then_confirms(
    platform: StandIn, delivered: bool
) -> None:
    await _start(platform, {A: WAITING, B: MARKED})
    since = await _now(platform)
    decided = await end(
        platform, [A, B], "failed", say=_short(platform, delivered), joined_by=MessagePass(platform)
    )
    assert decided == [A]
    told = ["transaction", "say failed"]
    assert platform.order == ([*told, "transaction"] if delivered else told)
    owed = {
        **WAITING,
        "handled": True,
        "ending": "failed",
        "decided_at": JUST_NOW,
    }
    await _assert_row(platform, since, {**owed, **SHOWN} if delivered else owed)
    assert await _read(platform, B) == MARKED


async def test_a_handler_whose_messages_were_ended_elsewhere_says_nothing(
    platform: StandIn,
) -> None:
    await _start(platform, {A: {**WAITING, "owner_key": LIVE_WRITER}})
    assert (
        await end(
            platform, [A], "failed", say=_short(platform, True), joined_by=MessagePass(platform)
        )
        == []
    )
    assert platform.order == ["transaction"]


async def test_a_handler_can_end_a_message_with_nothing_owed(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    since = await _now(platform)
    assert await end(platform, [A], "refused", say=None, joined_by=MessagePass(platform)) == [A]
    assert platform.order == ["transaction"]
    await _assert_row(platform, since, {**WAITING, **FAILED, "ending": "refused"})


async def test_a_decision_that_cannot_be_written_is_not_told(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    platform.database = ["raises"]
    with pytest.raises(DatabaseDown):
        await end(
            platform, [A], "failed", say=_short(platform, True), joined_by=MessagePass(platform)
        )
    assert platform.calls == []
    assert await _read(platform) == WAITING


@pytest.mark.parametrize("ends_after", [0, 1])
async def test_a_handler_that_may_no_longer_act_leaves_it_to_the_pass(
    platform: StandIn, ends_after: int
) -> None:
    await _start(platform, {A: WAITING})
    answers = [True] * ends_after + [False]
    decided = await end(
        platform,
        [A],
        "failed",
        say=_short(platform, True),
        joined_by=MessagePass(platform),
        live=lambda: answers.pop(0),
    )
    assert (decided, answers) == ([A] if ends_after else [], [])
    assert platform.order == ["transaction"], "nothing is said"
    row = await _read(platform)
    assert (row["ending"], row["shown_at"]) == ("failed" if ends_after else None, None)


class WatchedSession:
    """A session that names the statements it runs and calls `locked` once a row is locked."""

    def __init__(self, session: AsyncSession, ran: list[str], locked: Gate) -> None:
        self._session, self._ran, self._locked = session, ran, locked
        self.flush = session.flush

    async def execute(self, statement: Any) -> Any:
        self._ran.append(type(statement).__name__)
        result = await self._session.execute(statement)
        if self._ran == ["Select"]:
            await self._locked()
        return result


def _watch(platform: StandIn, locked: Gate) -> list[str]:
    """The statements of the next transactions, with `locked` run after the first of them."""
    ran: list[str] = []
    transaction = platform.transaction

    @asynccontextmanager
    async def watched() -> AsyncIterator[Any]:
        async with transaction() as session:
            yield WatchedSession(session, ran, locked)

    platform.transaction = watched
    return ran


async def test_a_decision_does_not_start_once_its_handler_is_cancelled(platform: StandIn) -> None:
    """The write gets the row in the loop step of the cancel, before its handler wakes."""
    await _start(platform, {A: WAITING})
    locked, go_on = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        locked.set()
        await go_on.wait()

    ran = _watch(platform, hold)
    say, messages = _short(platform, True), MessagePass(platform)
    with stopped_clock() as clock:
        handler = asyncio.create_task(end(platform, [A], "failed", say=say, joined_by=messages))
        await clock.finish(locked.wait())
        go_on.set()
        handler.cancel()
        with pytest.raises(asyncio.CancelledError):
            await clock.finish(handler)
        await clock.finish(_until(lambda: platform.open == 0))
    assert ran == ["Select"]
    assert platform.calls == []
    assert await _read(platform) == WAITING


async def test_a_decision_does_not_start_after_its_time_is_up(
    platform: StandIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The row comes free when the time has passed and the loop has not fired its timer yet."""
    await _start(platform, {A: WAITING})
    loop = asyncio.get_running_loop()
    now = loop.time()

    async def time_passes() -> None:
        nonlocal now
        now += 5.0

    ran = _watch(platform, time_passes)
    with monkeypatch.context() as patch:
        patch.setattr(loop, "time", lambda: now)
        with pytest.raises(TimeoutError):
            await end(
                platform, [A], "failed", say=_short(platform, True), joined_by=MessagePass(platform)
            )
    async with hang_limit("the write that was given up to end"):
        await _until(lambda: platform.open == 0)
    assert ran == ["Select"]
    assert platform.calls == []
    assert await _read(platform) == WAITING


async def test_a_handler_can_end_its_messages_while_it_is_being_cancelled(
    platform: StandIn,
) -> None:
    await _start(platform, {A: WAITING})
    waiting = asyncio.Event()

    async def handle() -> list[Key]:
        try:
            waiting.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return await end(
                platform, [A], "failed", say=_short(platform, True), joined_by=MessagePass(platform)
            )
        return []

    handler = asyncio.create_task(handle())
    async with hang_limit("the cancelled handler"):
        await waiting.wait()
        handler.cancel()
        assert await handler == [A]
    assert platform.order == ["transaction", "say failed", "transaction"]


async def test_a_cancelled_handler_leaves_no_decision_running(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    platform.database = ["hangs"]
    say, messages = _short(platform, True), MessagePass(platform)
    with stopped_clock() as clock:
        handler = asyncio.create_task(end(platform, [A], "failed", say=say, joined_by=messages))
        await clock.finish(platform.hanging.wait())
        handler.cancel()
        await clock.finish(asyncio.wait([handler]))
        await clock.finish(platform.hung_cancelled.wait())
    assert platform.calls == []


async def test_a_handler_cancelled_after_its_telling_is_still_confirmed(
    platform: StandIn,
) -> None:
    await _start(platform, {A: WAITING})
    since = await _now(platform)
    messages = MessagePass(platform)
    told, may_commit = asyncio.Event(), asyncio.Event()
    transaction = platform.transaction

    @asynccontextmanager
    async def slow_after_the_telling() -> AsyncIterator[AsyncSession]:
        if platform.calls:
            told.set()
            await may_commit.wait()
        async with transaction() as session:
            yield session

    platform.transaction = slow_after_the_telling
    with stopped_clock() as clock:  # The confirmation's own time must not run out here.
        with platform.held.hold(A):
            handler = asyncio.create_task(
                end(platform, [A], "failed", say=_short(platform, True), joined_by=messages)
            )
            await clock.finish(told.wait())
            handler.cancel()
            with pytest.raises(asyncio.CancelledError):
                await clock.finish(handler)
        assert platform.held.held(A), "the confirmation keeps the pass away"
        closing = await _start_closing(platform, messages)
        may_commit.set()
        await clock.finish(closing)
    assert platform.order == ["transaction", "say failed", "transaction", "closed"]
    await _assert_row(platform, since, {**WAITING, **FAILED})
    assert not platform.held.held(A)


async def test_closing_waits_for_a_handler_that_is_telling(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    since = await _now(platform)
    messages = MessagePass(platform)
    saying, may_say = asyncio.Event(), asyncio.Event()

    async def slow() -> bool:
        saying.set()
        await may_say.wait()
        return await platform.say()("failed")

    handler = asyncio.create_task(end(platform, [A], "failed", say=slow, joined_by=messages))
    async with hang_limit("the handler, then the pass to close"):
        await saying.wait()
        closing = await _start_closing(platform, messages)
        may_say.set()
        await closing
        assert await handler == [A]
    assert platform.order == ["transaction", "say failed", "transaction", "closed"]
    await _assert_row(platform, since, {**WAITING, **FAILED})


async def test_a_telling_that_raises_leaves_the_notice_to_the_pass(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    messages = MessagePass(platform)

    async def fails() -> bool:
        return await platform.say(Refused())("failed")

    with pytest.raises(Refused):
        await end(platform, [A], "failed", say=fails, joined_by=messages)
    assert platform.order == ["transaction", "say failed"]
    assert (await _read(platform))["shown_at"] is None
    await messages.run_once()
    assert platform.calls == ["say failed", "may_post", "tell failed"]
    async with hang_limit("the pass to close"):
        await messages.close()


async def test_a_handler_cancelled_during_its_telling_confirms_nothing(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    messages = MessagePass(platform)
    saying = asyncio.Event()

    async def hangs() -> bool:
        saying.set()
        await asyncio.Event().wait()
        return True

    handler = asyncio.create_task(end(platform, [A], "failed", say=hangs, joined_by=messages))
    async with hang_limit("the cancelled handler"):
        await saying.wait()
        handler.cancel()
        with pytest.raises(asyncio.CancelledError):
            await handler
    assert platform.order == ["transaction"]
    row = await _read(platform)
    assert (row["ending"], row["shown_at"]) == ("failed", None)
    await messages.run_once()
    assert platform.calls == ["may_post", "tell failed"]


async def test_a_telling_that_hangs_counts_as_not_told(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD})
    saying = asyncio.Event()

    async def hangs(wording: Literal["failed", "uncertain"]) -> bool:
        saying.set()
        await asyncio.Event().wait()
        return True

    with stopped_clock() as clock:
        work = start_live_failure(
            platform, MessagePass(platform), [A], say=hangs, commit_raised=False
        )
        await clock.finish(saying.wait())
        await clock.advance(10.0)
        await clock.finish(work)
    row = await _read(platform)
    assert (row["ending"], row["shown_at"]) == ("failed", None)


async def test_a_decision_that_hangs_is_given_up_and_not_told(platform: StandIn) -> None:
    await _start(platform, {A: WAITING})
    platform.database = ["hangs"]
    with pytest.raises(TimeoutError):
        await _through_a_hang(
            platform,
            end(
                platform, [A], "failed", say=_short(platform, True), joined_by=MessagePass(platform)
            ),
        )
    assert platform.calls == []


@pytest.mark.parametrize("database", ["raises", "hangs"])
async def test_a_confirmation_that_is_lost_leaves_the_notice_to_the_pass(
    platform: StandIn, database: Database
) -> None:
    await _start(platform, {A: WAITING})
    platform.database = ["answers", database]
    work = end(platform, [A], "failed", say=_short(platform, True), joined_by=MessagePass(platform))
    assert await (_through_a_hang(platform, work) if database == "hangs" else work) == [A]
    row = await _read(platform)
    assert (row["ending"], row["shown_at"]) == ("failed", None)
    await MessagePass(platform).run_once()
    assert platform.calls == ["say failed", "may_post", "tell failed"]


@pytest.mark.parametrize(
    ("replays", "judged_dead", "commit_raised", "wording"),
    [
        (False, False, False, "failed"),
        (False, True, False, "uncertain"),
        (True, False, True, "uncertain"),
        (True, False, False, "failed"),
        (False, False, True, "failed"),
    ],
)
async def test_a_live_failure_is_told_before_the_database_is_asked(
    platform: StandIn, replays: bool, judged_dead: bool, commit_raised: bool, wording: str
) -> None:
    await _start(platform, {A: AT_CARD})
    platform.replays, platform.judged_dead = replays, judged_dead
    await start_live_failure(
        platform,
        MessagePass(platform),
        [A],
        say=platform.say(),
        commit_raised=commit_raised,
        deadline_s=7.0,
        say_s=4.0,
    )
    assert platform.order == [f"say {wording}", "transaction"]
    assert platform.margins == [11.0], "the telling can take its time, and then the record its own"


@pytest.mark.parametrize("start", [AT_CARD, WAITING], ids=["at its card", "still waiting"])
@pytest.mark.parametrize(
    "delivered", [True, False, RuntimeError("refused"), asyncio.CancelledError()]
)
async def test_a_live_failure_is_recorded_as_it_was_told(
    platform: StandIn, start: Mapping[str, Any], delivered: bool | BaseException
) -> None:
    await _start(platform, {A: start})
    since = await _now(platform)
    await start_live_failure(
        platform,
        MessagePass(platform),
        [A],
        say=platform.say(delivered),
        commit_raised=False,
        bodies={A: BODY},
    )
    owed = {
        **start,
        "handled": True,
        "ending": "failed",
        "decided_at": JUST_NOW,
        "pass_seen_at": None,
        "body": BODY,
    }
    await _assert_row(platform, since, {**owed, **SHOWN} if delivered is True else owed)
    assert not platform.held.held(A)


async def test_a_live_failure_keeps_the_inbounds_its_caller_lets_go_of(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD})
    bodies = {A: deepcopy(BODY)}
    work = start_live_failure(
        platform,
        MessagePass(platform),
        [A],
        say=platform.say(False),
        commit_raised=False,
        bodies=bodies,
    )
    bodies[A].clear()
    bodies.clear()
    await work
    assert (await _read(platform))["body"] == BODY


@pytest.mark.parametrize(
    "start", [{A: {**AT_CARD, "owner_key": LIVE_WRITER}}, {}], ids=["someone else's", "no row"]
)
async def test_a_live_failure_with_nothing_of_its_own_to_record_is_over(
    platform: StandIn, start: Mapping[Key, Mapping[str, Any]]
) -> None:
    await _start(platform, start)
    await start_live_failure(
        platform, MessagePass(platform), [A], say=platform.say(), commit_raised=False
    )
    assert platform.order == ["say failed", "transaction"]
    assert not platform.held.held(A)
    for key, row in start.items():
        assert await _read(platform, key) == row


@pytest.mark.parametrize("delivered", [True, False, RuntimeError("refused")])
async def test_a_live_failure_that_cannot_be_recorded_is_kept_as_it_was_told(
    platform: StandIn, delivered: bool | BaseException
) -> None:
    await _start(platform, {A: AT_CARD})
    messages = MessagePass(platform)
    platform.database = ["raises"]
    with platform.held.hold(A):
        await start_live_failure(
            platform,
            messages,
            [A],
            say=platform.say(delivered),
            commit_raised=False,
            bodies={A: BODY},
        )
    assert platform.held.held(A), "the retry list has a token of its own"
    await messages.run_once()
    assert platform.calls == (
        ["say failed"] if delivered is True else ["say failed", "may_post", "tell failed"]
    )
    assert (await _read(platform))["ending"] == "failed"
    assert not platform.held.held(A)


async def test_a_record_call_that_hangs_is_given_up_and_not_waited_for(platform: StandIn) -> None:
    await _start(platform, {A: AT_CARD})
    platform.database = ["hangs"]

    async def live_failure() -> None:
        await start_live_failure(
            platform, MessagePass(platform), [A], say=platform.say(), commit_raised=False
        )

    await _through_a_hang(platform, live_failure())
    assert platform.held.held(A)
    async with hang_limit("the cancel to reach the hung call"):
        await platform.hung_cancelled.wait()
    assert not platform.hung_ended.is_set(), "its connection is still closing"


async def test_a_cancelled_caller_stops_neither_the_telling_nor_the_record(
    platform: StandIn,
) -> None:
    await _start(platform, {A: AT_CARD})
    since = await _now(platform)
    saying, may_say = asyncio.Event(), asyncio.Event()

    async def slow(wording: Literal["failed", "uncertain"]) -> bool:
        saying.set()
        await may_say.wait()
        return await platform.say()(wording)

    work: list[asyncio.Future[None]] = []

    async def caller() -> None:
        with platform.held.hold(A):
            work.append(
                start_live_failure(
                    platform, MessagePass(platform), [A], say=slow, commit_raised=False
                )
            )
        assert platform.held.held(A), "there is no moment without a token"
        await asyncio.shield(work[0])

    with stopped_clock() as clock:
        handler = asyncio.create_task(caller())
        await clock.finish(saying.wait())
        handler.cancel()
        with pytest.raises(asyncio.CancelledError):
            await clock.finish(handler)
        assert platform.held.held(A)
        may_say.set()
        await clock.finish(work[0])
        await clock.settle()
    assert not platform.held.held(A)
    await _assert_row(platform, since, {**AT_CARD, **FAILED})


async def test_a_live_failure_cancelled_before_it_starts_gives_its_tokens_back(
    platform: StandIn,
) -> None:
    work = start_live_failure(
        platform, MessagePass(platform), [A], say=platform.say(), commit_raised=False
    )
    assert platform.held.held(A)
    work.cancel()
    await asyncio.gather(work, return_exceptions=True)
    assert not platform.held.held(A)
    assert platform.order == []


async def test_a_live_failure_cancelled_while_it_records_leaves_what_it_told_to_the_pass(
    platform: StandIn,
) -> None:
    await _start(platform, {A: AT_CARD})
    platform.database = ["hangs"]
    messages = MessagePass(platform)
    with stopped_clock() as clock:
        work = start_live_failure(platform, messages, [A], say=platform.say(), commit_raised=False)
        await clock.finish(platform.hanging.wait())
        work.cancel()
        await clock.finish(asyncio.gather(work, return_exceptions=True))
    assert platform.held.held(A)
    await messages.run_once()
    assert platform.calls == ["say failed"], "nothing is told again"
    row = await _read(platform)
    assert (row["ending"], row["shown_at"] is None) == ("failed", False)


async def test_a_send_with_a_time_out_of_its_own_ends_all_the_same(platform: StandIn) -> None:
    """Both limits are due in one step, the pass's first. The send's own has then asked for a
    cancel that it takes back, and the send would go on beside the pass's notice."""
    await _start(platform, {A: AT_CARD})
    messages, ended, may_land = MessagePass(platform), asyncio.Event(), asyncio.Event()

    async def tries_twice(wording: Literal["failed", "uncertain"]) -> bool:
        try:
            with suppress(TimeoutError):
                async with asyncio.timeout(10.0):
                    await _never()
            await may_land.wait()
            return await platform.say()(wording)
        finally:
            ended.set()

    with stopped_clock() as clock:
        work = start_live_failure(
            platform, messages, [A], say=tries_twice, commit_raised=False, say_s=9.9
        )
        await clock.advance(10.0)
        await clock.finish(work)
        await clock.settle()
        assert ended.is_set(), "the pass gave the send up, so it must not land any more"
        await clock.finish(messages.run_once())
        may_land.set()
        await clock.settle()
    assert platform.calls == ["may_post", "tell failed"]


# One bounded call.


async def test_a_bounded_call_tells_its_own_deadline_from_a_cancel() -> None:
    ended = asyncio.Event()

    async def hangs() -> None:
        try:
            await _never()
        finally:
            ended.set()

    with stopped_clock() as clock:
        late = asyncio.create_task(within(2.0, hangs()))
        await clock.advance(2.0)
        with pytest.raises(TimeoutError):
            await clock.finish(late)
        assert ended.is_set()
        ended.clear()
        called_off = asyncio.create_task(within(2.0, hangs()))
        await clock.settle()
        called_off.cancel()
        with pytest.raises(asyncio.CancelledError):
            await clock.finish(called_off)
        await clock.finish(ended.wait())
        with pytest.raises(ConnectionAbortedError):
            await clock.finish(within(2.0, _cancels_itself()))


# Tokens.


def test_a_token_is_given_back_when_the_block_raises() -> None:
    held = HeldKeys()
    with held.hold(A):
        with pytest.raises(ValueError), held.hold(A):
            raise ValueError
        assert held.held(A), "the outer token is still out"
    assert not held.held(A)


async def test_a_token_is_given_back_when_the_task_is_cancelled() -> None:
    held, holding = HeldKeys(), asyncio.Event()

    async def hold() -> None:
        with held.hold(A):
            holding.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(hold())
    async with hang_limit("the task to hold and to be cancelled"):
        await holding.wait()
        assert held.held(A)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert not held.held(A)


def _held(held: HeldKeys, keys: Sequence[Key] = (A, B, C)) -> list[bool]:
    return [held.held(key) for key in keys]


def test_a_holder_can_ask_whether_anybody_else_holds_its_message() -> None:
    held = HeldKeys()
    bag: Bag[None] = held.bag()
    with held.hold(A):
        assert not held.held_by_others(A)
        bag.put(A, None)
        assert held.held_by_others(A)
        bag.clear()
        assert not held.held_by_others(A)
    assert not held.held(A)


def test_a_bag_moved_to_itself_keeps_its_messages() -> None:
    held = HeldKeys()
    bag: Bag[int] = held.bag()
    bag.put(A, 1)
    bag.move_to(bag)
    assert (list(bag.items()), held.held(A)) == ([(A, 1)], True)
    bag.clear()
    assert not held.held(A)


def test_a_bag_holds_what_is_in_it() -> None:
    held = HeldKeys()
    bag: Bag[str] = held.bag()
    bag.put(B, "first")
    bag.put(A, "second")
    bag.put(B, "replaced")
    assert list(bag.items()) == [(B, "replaced"), (A, "second")]
    assert (len(bag), A in bag, C in bag) == (2, True, False)
    assert _held(held) == [True, True, False]
    assert bag.pop(B) == "replaced"
    assert _held(held) == [True, False, False], "replacing a value took no second token"
    bag.clear()
    assert (len(bag), _held(held)) == (0, [False, False, False])


def test_moving_a_bag_never_leaves_a_message_unheld() -> None:
    held = HeldKeys()
    waiting: Bag[str] = held.bag()
    running: Bag[str] = held.bag()
    for key, value in ((A, "a"), (B, "b")):
        waiting.put(key, value)
    running.put(B, "older")
    moved: object = waiting.move_to(running)
    assert moved is None, "a move that can be awaited lets another task see it half done"
    assert list(running.items()) == [(B, "b"), (A, "a")]
    assert (len(waiting), _held(held)) == (0, [True, True, False])
    running.clear()
    assert _held(held) == [False, False, False]
