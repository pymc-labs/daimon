"""The copy's runs over a provider held in memory, through the real store and its lease.

Each test names the model config it replays (`formal/data_copy/`). A run is held or killed at
its pause points; a lease lapses by a write of its `lease_until`, never by waiting; a run's
budget is given per worker (0 s: one unit a run). Days are a few days before the schedule's
clock, so the daily re-check covers them.
"""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, date, datetime, time, timedelta

import pytest
import pytest_asyncio
from daimon.core.audience import scope
from daimon.core.directory import NO_DAY
from daimon.core.ids import RoomKey, SourceId, TenantId
from daimon.core.limits.discord_budget import bot_id
from daimon.data.copy import (
    MARK_WAIT_MAX,
    NEW_EVERY,
    REWALK_DAYS,
    REWALK_EVERY,
    SWEEP_GAP,
    SWEEP_REST,
    Lease,
    PausePoint,
    Store,
)
from daimon.data.copy.deadline import Deadline
from daimon.data.copy.schema import built_head
from daimon.data.marks import MarkIn, write_marks
from daimon.testing.copy_env import SETTINGS, Clock, CopyEnv, Hold, Killed, make_copy_env
from daimon.testing.copy_runner import WorldRun
from daimon.testing.copy_world import GUILD, Provider, Room
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb
from daimon.testing.migrations import load_migration
from sqlalchemy import event, text
from sqlalchemy.engine import ExceptionContext
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from structlog.testing import capture_logs

TODAY = Clock().now().date()
#: What a worker logs when the database is not at the version it was built for.
WRONG = "data.copy.wrong_database_version"
#: What a run logs once it has its source.
TOOK = "data.copy.took"
D1, D2, D3, D4 = (TODAY - timedelta(days=n) for n in (5, 4, 3, 2))


@pytest_asyncio.fixture
async def env(app: AsyncEngine, owner: AsyncEngine) -> CopyEnv:
    return await make_copy_env(app, owner)


def general(world: Provider, *days: date) -> Room:
    room = world.channel("general")
    room.created = D1
    for day in days:
        world.post(room, day, f"hello on {day}")
    return room


async def marks(env: CopyEnv) -> list[tuple[str, date, str, bool]]:
    return [
        (m.channel_id, m.day, m.kind, m.refused_at is not None) for m in (await env.debts()).marks
    ]


async def test_a_clean_copy_equals_the_provider(env: CopyEnv) -> None:
    """Two rooms, a forum with an archived post and an active thread: one settle copies every
    day, owes nothing, and the next pass is idle. A run logs one line when it takes the source,
    with its server and whether its first copy runs, and one when it ends."""
    room = general(env.world, D1, D2, D3)
    env.world.post(room, D3, "a second line")
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    post = env.world.thread(forum, "a question")
    env.world.post(post, D2, "how do I")
    post.archived_at = env.clock.now() - timedelta(days=1)
    live = env.world.thread(room, "a thread")
    env.world.post(live, D4, "in a thread")
    with capture_logs() as logs:
        ends = await env.settle()
    assert await env.stored() == env.world.expected()
    assert (await env.debts()).none() and ends[-1] == "idle"
    assert [e["event"] for e in logs] == [TOOK, "data.copy.run"], "one at the take, one at the end"
    took = [(e["source"], e["guild"], e["state"], e["worker"]) for e in logs if e["event"] == TOOK]
    assert took == [(str(env.source), GUILD, "first_copy", "w1")]
    env.clock.advance(NEW_EVERY)
    with capture_logs() as later:
        assert await env.settle() == ["done", "idle"]
    assert [e["state"] for e in later if e["event"] == TOOK] == ["after_first_copy"]


@pytest.mark.parametrize("fenced", [True, False])
async def test_slow_worker_past_its_lease_commits_nothing(env: CopyEnv, fenced: bool) -> None:
    """`NoFence`, `StaleOverwrite`: a run held before its commit loses its lease; the next run
    copies the edited day; the slow run's old day lands only when its write is not fenced."""
    room = general(env.world, D1)
    hold = Hold("commit")
    slow = env.worker("slow", hold=hold)
    if not fenced:

        async def unfenced(conn: AsyncConnection, lease: Lease) -> None:
            await scope(conn, lease.tenant)  # the workspace, with no check of the number

        slow.store.fence = unfenced  # pyright: ignore[reportAttributeAccessIssue]
    lease = await slow.store.take(env.tenant, env.source, "slow")
    assert lease is not None
    task = asyncio.create_task(slow.run(lease))
    await hold.reached.wait()
    env.world.edit(room, D1, "edited")
    await env.expire()
    assert await env.once("fast") == "done"
    hold.release()
    end = await task
    stored = (await env.stored())[(room.key, D1)]
    if fenced:
        assert (end, stored) == ("lost", ["edited"])
    else:
        assert stored == [f"hello on {D1}"], "the witness: an unfenced write lands over the newer"


@pytest.mark.parametrize("taken", [False, True])
async def test_an_expired_lease_stops_its_run_only_once_another_run_takes_it(
    env: CopyEnv, taken: bool
) -> None:
    """The fence checks the lease's number, not its time: a unit may outlive `lease_until`
    while it waits out a long rate limit. A run held before its commit while its lease lapses
    commits when nobody took the source, and commits nothing when another run did."""
    room = general(env.world, D1)
    hold = Hold("commit")
    slow = env.worker("slow", hold=hold)
    lease = await slow.store.take(env.tenant, env.source, "slow")
    assert lease is not None
    task = asyncio.create_task(slow.run(lease))
    await hold.reached.wait()
    await env.expire()
    if taken:
        assert await env.store().take(env.tenant, env.source, "next") is not None
    hold.release()
    end = await task
    if taken:
        assert (end, await env.stored()) == ("lost", {})
    else:
        assert end == "done" and (await env.stored())[(room.key, D1)] == [f"hello on {D1}"]


async def test_two_workers_whose_clocks_disagree_by_minutes_share_one_lease(env: CopyEnv) -> None:
    """The lease's times are the database's: a worker whose clock runs 20 minutes ahead (past
    the 10 minute lease) still finds the lease held."""
    general(env.world, D1)
    hold = Hold("inventory")
    first = env.worker("behind", hold=hold)
    first.store.now = lambda: env.clock.now() - timedelta(minutes=20)
    lease = await first.store.take(env.tenant, env.source, "behind")
    assert lease is not None
    task = asyncio.create_task(first.run(lease))
    await hold.reached.wait()
    ahead = Store(
        env.app, first.store.settings, now=lambda: env.clock.now() + timedelta(minutes=20)
    )
    assert (env.tenant, env.source) not in await ahead.due()
    assert await ahead.take(env.tenant, env.source, "ahead") is None
    hold.release()
    assert await task == "done"


@pytest.mark.parametrize("unit", ["scan", "rewalk"])
async def test_an_edit_before_the_day_is_stored_is_kept(env: CopyEnv, unit: str) -> None:
    """`DropUnstored`: an edit lands while its day is being read, before the day is stored
    (the first copy) or stored again (the daily re-check). Its mark is kept, and the next run
    reads the edit."""
    room = general(env.world, D1)
    if unit == "rewalk":
        await env.settle()
        env.clock.advance(REWALK_EVERY + NEW_EVERY)
    for _ in range(4):  # one unit a run: the passes' own starts read nothing
        await continued(env)
        hold = Hold("response")
        task = asyncio.create_task(env.once(hold=hold, budget=0))
        if await hold.arrived(task):
            break
    else:
        raise AssertionError("no run read the day")
    env.world.edit(room, D1, "edited while read")
    await env.mark("edit", room.channel_id, D1)
    hold.release()
    assert await task == "continue"
    assert (await env.stored())[(room.key, D1)] == [f"hello on {D1}"]
    assert (room.channel_id, D1, "edit", False) in await marks(env)
    await env.settle()
    assert (await env.stored())[(room.key, D1)] == ["edited while read"]
    assert await marks(env) == []


async def test_a_mark_newer_than_the_read_survives_its_commit(env: CopyEnv) -> None:
    """`ConsumeAll`: a day's re-read is held after its answer; the day is edited again and
    marked again; the commit deletes only marks older than its read."""
    room = general(env.world, D1)
    await env.settle()
    env.world.edit(room, D1, "first edit")
    await env.mark("edit", room.channel_id, D1)
    hold = Hold("response")
    task = asyncio.create_task(env.once(hold=hold, budget=0))
    await hold.reached.wait()
    env.world.edit(room, D1, "second edit")
    await env.mark("edit", room.channel_id, D1)
    hold.release()
    await task
    assert (await env.stored())[(room.key, D1)] == ["first edit"]
    assert await marks(env) == [(room.channel_id, D1, "edit", False)]
    await env.settle()
    assert (await env.stored())[(room.key, D1)] == ["second edit"]


async def test_head_is_written_only_by_the_last_day(env: CopyEnv) -> None:
    """`EarlyHead`: killed after its first day, a scan has written no head, so the next run
    reads on; with the head written early, the new pass would skip the room."""
    room = general(env.world, D1, D2, D3)
    env.world.page_size = 1
    with pytest.raises(Killed):
        await env.once(hold=Hold("committed", kill=True))
    head = "SELECT scanned_head FROM data.copy_positions WHERE source_id = :s"
    assert await env.value(head) is None
    await env.expire()
    await env.settle()
    assert await env.value(head) == room.head
    assert await env.stored() == env.world.expected()


async def test_the_rewalk_moves_forward_across_continuations(env: CopyEnv) -> None:
    """`RestartRewalk`, `Progress`: one unit a run; the re-check's position only moves on, it
    is owed while it runs, and it ends with nothing owed."""
    room, other = general(env.world, D1, D2), env.world.channel("random")
    other.created = D1
    env.world.post(other, D3, "elsewhere")
    await env.settle()
    env.clock.advance(REWALK_EVERY + NEW_EVERY)
    env.world.edit(room, D2, "changed while nobody watched")
    seen: list[tuple[str, date]] = []
    for _ in range(30):
        await env.once(budget=0)
        await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
        at = await env.value(
            "SELECT rewalk_room || '@' || coalesce(rewalk_day::text, '') "
            "FROM data.source_work WHERE source_id = :s"
        )
        if at is None and seen:
            break
        if at is not None:
            key, _, day = str(at).partition("@")
            if day and (key, date.fromisoformat(day)) not in seen[-1:]:  # a run of another kind
                seen.append((key, date.fromisoformat(day)))
            assert (await env.debts()).rewalking, "a re-check under way is owed"
    assert seen == sorted(seen) and len(set(seen)) == len(seen) > 2
    assert (await env.debts()).none()
    assert (await env.stored())[(room.key, D2)] == ["changed while nobody watched"]


POINTS: tuple[PausePoint, ...] = (
    "inventory", "request", "response", "commit", "committed", "listing_done",
)  # fmt: skip


@pytest.mark.parametrize("point", POINTS)
async def test_a_kill_at_any_step_resumes_to_the_same_store(
    env: CopyEnv, point: PausePoint
) -> None:
    """`Crash`: a run killed at a pause point, its lease lapsed, then runs to the end: the
    store equals the provider and nothing is owed. Each case copies a room, a forum post and
    a thread, about 1 s."""
    room = general(env.world, D1, D2)
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    post = env.world.thread(forum, "a question")
    env.world.post(post, D3, "asked")
    post.archived_at = env.clock.now() - timedelta(hours=1)
    env.world.post(env.world.thread(room, "live"), D4, "talk")
    with pytest.raises(Killed):
        await env.once(
            hold=Hold(point, nth=2 if point in ("request", "response") else 1, kill=True)
        )
    await env.expire()
    await env.settle()
    assert await env.stored() == env.world.expected()
    assert (await env.debts()).none()


async def walk_setup(env: CopyEnv) -> Room:
    """D1 and D2 copied in order; a message on D4 stored by its day mark, out of order."""
    room = general(env.world, D1, D2)
    await env.settle()
    env.world.post(room, D4, "late")
    await env.mark("edit", room.channel_id, D4)
    await env.settle()
    committed = "SELECT committed_day FROM data.copy_positions WHERE source_id = :s"
    assert await env.value(committed) == D2 and (room.key, D4) in await env.stored()
    return room


async def test_a_room_delete_walk_rereads_a_day_stored_out_of_order(env: CopyEnv) -> None:
    """`RoomWalkCommitted`: a whole-room delete reads every stored day, also D4, which a day
    mark stored past the scan's position; a walk up to that position leaves D4 readable."""
    room = await walk_setup(env)
    env.world.delete_day(room, D4)
    await env.mark("room_delete", room.channel_id)
    await env.settle()
    assert (room.key, D4) not in await env.stored()
    assert await env.stored() == env.world.expected() and await marks(env) == []


async def test_a_room_mark_during_its_walk_restarts_it_from_the_first_day(env: CopyEnv) -> None:
    """`RoomWalkAnySeq`, `RoomWalkNoReset`: a second room mark lands after the walk read D1;
    the walk's end keeps it and the walk starts again from D1."""
    room = general(env.world, D1, D2, D3)
    await env.settle()
    await env.mark("room_delete", room.channel_id)
    walked = "SELECT walked_through FROM data.day_marks WHERE source_id = :s"
    assert await env.once(budget=0) == "continue"  # the walk's start
    await continued(env)
    assert await env.once(budget=0) == "continue"  # D1
    assert await env.value(walked) == D1
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    env.world.delete_day(room, D1)
    await env.mark("room_delete", room.channel_id)
    await env.settle(budget=0)
    assert (room.key, D1) not in await env.stored()
    assert await env.stored() == env.world.expected() and await marks(env) == []


async def test_a_forum_whose_delete_is_refused_is_asked_once_a_try_of_its_mark(
    env: CopyEnv,
) -> None:
    """A forum the bot cannot read is deleted as a whole room while its post holds days, and
    its listing is due. Each try of the mark asks for the forum once, and its listing does not
    ask again in that run; until the mark may be tried again, nothing asks for the forum and
    the source is not due for it."""
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    post = env.world.thread(forum, "a question")
    env.world.post(post, D2, "asked")
    post.archived_at = env.clock.now() - timedelta(days=1)
    await env.settle()
    forum.refused = True
    await env.mark("room_delete", forum.channel_id)
    await env.sql("UPDATE data.parent_listings SET due = true WHERE source_id = :s")
    env.world.requests.clear()
    assert await env.once() == "held"  # refused once: tried again at the next run
    assert env.world.requests.count("channel") == 1
    ends: list[str] = []
    for _ in range(3):  # refused twice, then twice inside its wait of a minute
        await continued(env)
        ends.append(await env.once())
        env.clock.advance(timedelta(seconds=15))
    assert ends == ["held", "idle", "idle"]
    assert env.world.requests.count("channel") == 2
    env.clock.advance(MARK_WAIT_MAX)
    await continued(env)
    assert await env.once() == "held"
    assert env.world.requests.count("channel") == 3


async def test_a_room_walk_moves_forward_across_continuations(env: CopyEnv) -> None:
    """`RoomWalkInMemory`, `RoomWalkProgress`: one unit a run; `walked_through` is stored, so
    the walk moves on run by run and ends."""
    room = await walk_setup(env)
    await env.mark("room_edit", room.channel_id)
    walked = "SELECT walked_through FROM data.day_marks WHERE source_id = :s AND kind = 'room_edit'"
    seen: list[object] = []
    for _ in range(10):
        await env.once(budget=0)
        await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
        seen.append(await env.value(walked))
        if await marks(env) == []:
            break
    # One unit a run: the walk's start, D1, D2, D4 (stored out of order), then its end.
    assert seen == [None, D1, D2, D4, None]


async def test_a_day_larger_than_the_run_budget_is_written_whole(env: CopyEnv) -> None:
    """A run with no budget left still writes its first unit, a day of five pages, whole."""
    room = general(env.world)
    for n in range(9):
        env.world.post(room, D1, f"line {n}")
    env.world.page_size = 2
    assert await env.once(budget=0) == "continue"
    assert (await env.stored())[(room.key, D1)] == [f"line {n}" for n in range(9)]


@pytest.mark.parametrize("why", ["429", "budget"])
async def test_a_wait_past_the_deadline_continues_at_its_end(env: CopyEnv, why: str) -> None:
    """A wait longer than one wait may be (30 s) in the first unit ends the run, to continue
    at the wait's end; nothing is written."""
    general(env.world, D1)
    (env.world.waits if why == "429" else env.world.budget_waits).append(45.0)
    assert await env.once() == "continue"
    at = await env.value("SELECT continue_at FROM data.source_work WHERE source_id = :s")
    assert isinstance(at, datetime)
    assert timedelta(seconds=44) < at - env.clock.now() < timedelta(seconds=47)
    assert await env.stored() == {}
    assert (env.tenant, env.source) not in await env.store().due()


async def test_many_short_waits_in_the_first_unit_add_up_to_continue_at(env: CopyEnv) -> None:
    """Three waits of 25 s, each allowed alone, pass the first unit's 60 s together."""
    general(env.world, D1)
    env.world.waits.extend([25.0, 25.0, 25.0])
    assert await env.once() == "continue"
    at = await env.value("SELECT continue_at FROM data.source_work WHERE source_id = :s")
    assert isinstance(at, datetime)
    assert timedelta(seconds=24) < at - env.clock.now() < timedelta(seconds=27)


async def test_a_blocked_statement_ends_the_run_with_continue_at(env: CopyEnv) -> None:
    """The work row held by another transaction: the run's first write waits its statement
    limit (0.2 s here, 5 s in production) and the run ends, to continue."""
    general(env.world, D1)
    hold = Hold("inventory")
    worker = env.worker(hold=hold)
    worker.store.deadline = None
    lease = await worker.store.take(env.tenant, env.source, "w1")
    assert lease is not None
    worker.budget_seconds, worker.statement_floor = 0.2, 0.2
    task = asyncio.create_task(worker.run(lease))
    await hold.reached.wait()
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        await conn.execute(
            text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR UPDATE"),
            {"s": env.source},
        )
        hold.release()
        assert await asyncio.wait_for(task, 5) == "continue"
    assert await env.stored() == {}


#: How long a held-back release waits inside the database: past the 100 ms a statement has
#: once the run's deadline is gone.
RELEASE_HELD = 0.15


def held_releases(env: CopyEnv, monkeypatch: pytest.MonkeyPatch, *nth: int) -> list[bool]:
    """Every release of a lease from now on, by count from 1: the `nth` ones wait
    `RELEASE_HELD` seconds inside the database for the work row, which another transaction holds
    meanwhile, as on a loaded server. Returns what each release answered."""
    release, answers = Store.release, list[bool]()

    async def held(
        store: Store, lease: Lease, *, continue_at: datetime | None = None, wait: bool = False
    ) -> bool:
        give_back = release(store, lease, continue_at=continue_at, wait=wait)
        if len(answers) + 1 not in nth:
            answers.append(await give_back)
            return answers[-1]
        async with env.app.begin() as conn:
            await scope(conn, env.tenant)
            row = "SELECT 1 FROM data.source_work WHERE source_id = :s FOR UPDATE"
            await conn.execute(text(row), {"s": env.source})
            task = asyncio.create_task(give_back)
            await asyncio.sleep(RELEASE_HELD)
        answers.append(await task)
        return answers[-1]

    monkeypatch.setattr(Store, "release", held)
    return answers


async def test_a_release_the_database_holds_back_past_the_deadline_still_frees_the_lease(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run stops at its budget, and its release waits longer than the deadline's last 100 ms
    for the work row: it has the run's floor, so the lease is free when the run ends and the
    next run takes it at once, not `LEASE` later."""
    general(env.world, D1, D2, D3)
    answers = held_releases(env, monkeypatch, 1)
    assert await env.once(budget=0) == "continue"
    assert answers == [True]
    assert await env.value("SELECT lease_holder FROM data.source_work WHERE source_id = :s") is None
    await continued(env)
    assert await env.once(budget=0) == "continue"


async def test_past_the_deadline_only_the_writes_a_cancel_would_cost_keep_the_floor(
    env: CopyEnv,
) -> None:
    """Past the deadline a statement has 100 ms. Giving the lease back and Discord's limits on
    the bot, a cooldown and a refusal counted, have the run's floor: a cancel of one would
    hold the source for `LEASE`, or lose what keeps every taker within Discord's limits."""
    store = env.store()
    lease = await store.take(env.tenant, env.source, "w1")
    assert lease is not None
    store.deadline = Deadline(0.0, wall=env.clock.now)
    store.deadline.unit_done()
    timeouts: list[str] = []

    def seen(conn: object, cursor: object, statement: str, *rest: object) -> None:
        del conn, cursor, rest
        if statement.startswith("SET LOCAL statement_timeout"):
            timeouts.append(statement.rsplit(" ", 1)[1])

    bot = bot_id(str(10**17 + secrets.randbelow(9 * 10**17)))
    event.listen(env.app.sync_engine, "before_cursor_execute", seen)
    try:
        await store.work(lease)
        await store.cool(env.tenant, bot, on="global", seconds=1.0)
        await store.refusal(env.tenant, bot, 429)
        assert await store.release(lease)
    finally:
        event.remove(env.app.sync_engine, "before_cursor_execute", seen)
    assert timeouts == ["100", "5000", "5000", "5000"]


async def test_a_worker_with_the_feature_off_everywhere_asks_and_writes_nothing(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    env = await make_copy_env(app, owner, demo_chat=None)
    general(env.world, D1)
    assert await env.once() == "idle"
    assert env.world.requests == [] and await env.lease_epoch() == 0
    assert await env.stored() == {}


async def test_the_feature_on_in_one_workspace_only_copies_that_one(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    on, off = await make_copy_env(app, owner), await make_copy_env(app, owner, demo_chat="off")
    general(on.world, D1)
    general(off.world, D1)
    await on.settle()
    await off.settle()
    assert await on.stored() == on.world.expected() and await off.stored() == {}
    assert off.world.requests == [] and await off.lease_epoch() == 0


async def test_a_worker_built_for_another_database_version_does_no_work_and_says_why(
    env: CopyEnv,
) -> None:
    """A worker built for the version before the database's: each pass takes no source and asks
    the provider nothing, and it says once which version it was built for and which the
    database is at, then goes on waiting for a deploy to bring them together."""
    general(env.world, D1)
    worker = env.worker()
    worker.built_for = str(load_migration("data_scrub").down_revision)
    with capture_logs() as logs:
        assert await worker.once() == "idle"
        assert await worker.once() == "idle"
    assert env.world.requests == [] and await env.lease_epoch() == 0
    said = [(e["log_level"], e["built_for"], e["database"]) for e in logs if e["event"] == WRONG]
    assert said == [("warning", worker.built_for, built_head())]


async def test_switching_the_feature_off_stops_a_copy_at_the_next_request(env: CopyEnv) -> None:
    general(env.world, D1, D2)
    hold = Hold("request", nth=2)
    task = asyncio.create_task(env.once(hold=hold))
    await hold.reached.wait()
    await env.feature("off")
    hold.release()
    assert await task == "off"
    assert env.world.requests == ["inventory"] and await env.stored() == {}
    lease = "SELECT lease_until FROM data.source_work WHERE source_id = :s"
    assert await env.value(lease) is None


async def test_a_refused_rewalk_day_is_marked_and_read_once_discord_answers(env: CopyEnv) -> None:
    """`CopyDebtRefusedDay`: a re-check day refused gets its mark as the re-check moves past
    it; a run before the next re-check is refused again and keeps it; then it is read."""
    room = general(env.world, D1, D2, D3)
    await env.settle()
    env.clock.advance(REWALK_EVERY + NEW_EVERY)
    env.world.edit(room, D2, "edited unseen")
    env.world.refused_days[(room.channel_id, D2)] = None
    assert await env.once() == "held"
    assert await marks(env) == [(room.channel_id, D2, "edit", True)]
    assert not (await env.debts()).none()
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    assert await env.once() == "held"
    assert await marks(env) == [(room.channel_id, D2, "edit", True)]
    env.world.refused_days.clear()
    env.clock.advance(MARK_WAIT_MAX)  # a mark refused twice waits before its next read
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    await env.settle()
    assert (await env.stored())[(room.key, D2)] == ["edited unseen"]
    assert (await env.debts()).none()


async def continued(env: CopyEnv) -> None:
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")


async def refused(env: CopyEnv) -> None:
    """The page after D2's is refused, not for want of access: D2 (read in part) gets its mark
    with when and the position stays at D1. Once Discord answers, a run of one unit reads D2 by
    its mark and stops before D3."""
    room = general(env.world, D1, D2, D3)
    env.world.refused_days[(room.channel_id, D3)] = None
    assert await env.once() == "held"
    assert await marks(env) == [(room.channel_id, D2, "edit", True)]
    committed = "SELECT committed_day FROM data.copy_positions WHERE source_id = :s"
    assert await env.value(committed) == D1
    env.world.refused_days.clear()
    await continued(env)
    await env.once(budget=0)


async def listed_late(env: CopyEnv) -> None:
    """A room that appears in the listing after the first copy started is refused after its
    first day, then read by its mark only."""
    general(env.world, D1, D2)
    assert await env.once(budget=0) == "continue"
    late = env.world.channel("late")
    late.created = D1
    for day in (D1, D2, D3):
        env.world.post(late, day, f"late on {day}")
    env.world.refused_days[(late.channel_id, D3)] = None
    await continued(env)
    assert await env.once() == "held"
    env.world.refused_days.clear()
    await continued(env)
    await env.once(budget=0)


def other(world: Provider) -> Room:
    """A second room, read without trouble."""
    room = world.channel("other")
    room.created = D1
    world.post(room, D1, f"other on {D1}")
    return room


async def head_moved(env: CopyEnv) -> None:
    """The room is scanned to its newest message while another's first page is refused, so the
    first copy stays open; then a message arrives. The first copy ends with every room read
    through what its inventory listed; the pass for new messages reads the room to the new
    message once it is due."""
    room = general(env.world, D1, D2)
    late = other(env.world)
    env.world.refused_days[(late.channel_id, D1)] = None
    assert await env.once() == "held"
    env.world.post(room, D3, f"hello on {D3}")
    env.world.refused_days.clear()
    await continued(env)
    await env.once()
    env.clock.advance(NEW_EVERY)
    await continued(env)
    await env.once()


async def refused_then_left(env: CopyEnv) -> None:
    """A thread's first page is refused, not for want of access, before anything of it is
    stored; then it is archived, so the listing of active rooms leaves it out."""
    room = general(env.world)
    thread = env.world.thread(room, "a thread")
    env.world.post(thread, D1, f"thread on {D1}")
    env.world.refused_days[(thread.channel_id, D1)] = None
    assert await env.once() == "held"
    thread.archived_at = env.clock.now()
    await continued(env)
    await env.once()


async def left_the_listing(env: CopyEnv) -> None:
    """A thread scanned to D1 is archived, so the next listing of active rooms leaves it out
    while the bot may still read it."""
    room = general(env.world)
    thread = env.world.thread(room, "a thread")
    for day in (D1, D2, D3):
        env.world.post(thread, day, f"thread on {day}")
    assert await env.once(budget=0) == "continue"
    thread.archived_at = env.clock.now()
    await continued(env)
    await env.once()


async def emptied(env: CopyEnv) -> None:
    """D1 is copied, then every message of the room is deleted with no mark (the chat process
    was down): the room's newest message is none now."""
    room = general(env.world, D1, D2, D3)
    assert await env.once(budget=0) == "continue"
    room.messages.clear()
    await continued(env)
    await env.once()


async def no_access(env: CopyEnv) -> None:
    """D1 is copied, then Discord says the bot has no access to the room; another room is
    read. The room stays listed and the pass for new messages asks for it again, refused
    again, but a room the bot cannot read does not keep the source copying."""
    room = general(env.world, D1, D2, D3)
    other(env.world)
    env.world.refused_days[(room.channel_id, D3)] = "missing_access"
    assert await env.once() == "done"
    env.clock.advance(NEW_EVERY)
    asked = len(env.world.requests)
    await env.once()
    assert len(env.world.requests) > asked
    state = (
        "SELECT state || ' ' || listed_head FROM data.copy_positions "
        "WHERE source_id = :s AND channel_id = :c"
    )
    assert await env.value(state, c=room.channel_id) == f"cannot_read {room.head}"
    assert await env.value("SELECT data.still_copying(:s)") is False


async def no_room_read(env: CopyEnv) -> None:
    """Discord says the bot has no access to the only room."""
    room = general(env.world, D1, D2)
    env.world.refused_days[(room.channel_id, D1)] = "missing_access"
    assert await env.once() == "done"


async def server_lost(env: CopyEnv) -> None:
    """The room is scanned; then the bot loses the server, so Discord says it has no access to
    the other room, and the question just before the first copy's end is refused: nothing is
    published. Once the bot is back, the other room is copied before the first copy ends."""
    general(env.world, D1)
    other(env.world)
    hold = Hold("committed")
    run = asyncio.create_task(env.once(hold=hold))
    await hold.reached.wait()
    env.world.server_refused = "missing_access"
    hold.release()
    assert await run == "held"
    assert await env.store().publish(env.tenant, env.source, complete=True) is not None
    env.world.server_refused = None
    await continued(env)
    assert await env.once() == "done"
    assert (await env.debts()).cannot_read == ()


async def lost_while_listed(env: CopyEnv) -> None:
    """The bot loses its access to an empty room after the inventory lists it, so Discord says
    it has no access to it."""
    general(env.world, D1)
    quiet = env.world.channel("quiet")
    hold = Hold("inventory")
    run = asyncio.create_task(env.once(hold=hold))
    await hold.reached.wait()
    quiet.refused = True
    hold.release()
    assert await run == "done"


async def thread_lost(env: CopyEnv) -> None:
    """Discord says the bot has no access to a forum's archived post: the post's found row
    waits for it, owed by nobody, so no run is due for it."""
    general(env.world, D1)
    _, post = forum_with_post(env, env.clock.now() - timedelta(days=1))
    post.refused = True
    await env.settle()


async def thread_lost_on_recheck(env: CopyEnv) -> None:
    """A forum's archived post is copied; then the daily re-check hears that the bot has no
    access to it: the run asks a server-wide question at once, which confirms the answer, and
    its found row waits for it, owed by nobody."""
    general(env.world, D1)
    _, post = forum_with_post(env, env.clock.now() - timedelta(days=1))
    await env.settle()
    post.refused = True
    env.clock.advance(REWALK_EVERY)
    await env.settle()
    assert [c.channel_id for c in (await env.debts()).cannot_read] == [post.channel_id]


async def posted_at_commit(env: CopyEnv) -> None:
    """A message arrives after the scan read the room's last page and before its day is
    written: the next pass for new messages copies it."""
    room = general(env.world, D1)
    hold = Hold("response", nth=2)
    run = asyncio.create_task(env.once(hold=hold))
    await hold.reached.wait()
    env.world.post(room, D2, f"hello on {D2}")
    hold.release()
    assert await run == "done"
    env.clock.advance(NEW_EVERY)
    await continued(env)
    await env.once()


async def no_room_listed(env: CopyEnv) -> None:
    """The bot can see no channel of the server, so the inventory lists none."""
    general(env.world, D1).refused = True
    assert await env.once() == "done"


async def newest_deleted(env: CopyEnv) -> None:
    """The room's newest message is deleted with no mark, and Discord's pointer to the newest
    message stays on it: one run ends the first copy."""
    room = general(env.world, D1, D2)
    room.messages.pop()
    assert await env.once() == "done"


async def server_unseen(env: CopyEnv) -> None:
    """The first copy ends with nothing owed; then Discord refuses the bot the server's channel
    list for want of access."""
    general(env.world, D1)
    assert await env.once() == "done"
    env.world.server_refused = "missing_access"
    env.clock.advance(NEW_EVERY)
    assert await env.once() == "held"


@pytest.mark.parametrize(
    ("scenario", "held"),
    [
        pytest.param(scenario, held, id=scenario.__name__)
        for scenario, held in (
            (refused, "first_copy"),
            (listed_late, "first_copy"),
            (refused_then_left, "first_copy"),
            (head_moved, None),
            (left_the_listing, None),
            (emptied, None),
            (no_access, None),
            (no_room_read, "no_room_read"),
            (no_room_listed, "no_room_read"),
            (server_lost, None),
            (newest_deleted, None),
            (lost_while_listed, None),
            (thread_lost, None),
            (thread_lost_on_recheck, None),
            (posted_at_commit, None),
            (server_unseen, "server"),
        )
    ],
)
async def test_the_first_copy_ends_only_when_every_room_it_recorded_is_done(
    env: CopyEnv, scenario: Callable[[CopyEnv], Awaitable[None]], held: str | None
) -> None:
    """`CopyDebtFirstCopyRefused`, `CopyDebtInferFromInventory`, `CopyDebtInferEmpty`,
    `CopyDebtScannedAnyHead`, `CopyDebtCannotReadAny`, `CopyDebtNoneRead`,
    `CopyDebtNoServerCheck`, `CopyDebtCheckNoRevert`, `CopyDebtHeadRead`, `CopyDebtHeadAfter`,
    `CopyDebtThreadPendingOwed`, `CopyDebtThreadNeverRetried` and `CopyDebtServerEndsRooms`:
    each room the first copy recorded stays owed until its scan reaches the newest message the
    run's inventory lists, or until Discord says the bot has no access to it and a server-wide
    question just before the first copy's end is answered; a copy with no room read, or whose
    server the bot cannot see, waits; a found thread the bot cannot read waits, owed by nobody.
    A publication may follow each scenario only with every room copied as Discord holds it, or,
    for a room the bot cannot read, with its stored days hidden by a refused whole-room mark.
    Once Discord answers and the pass for new messages is due, everything is copied and
    nothing is owed."""
    env.world.page_size = 1
    await scenario(env)
    store = env.store()
    owed = await store.publish(env.tenant, env.source, complete=True)
    why = (
        None
        if owed is None
        else "server"
        if owed.server_cannot_read
        else "no_room_read"
        if owed.no_room_read
        else "first_copy"
        if owed.first_copy
        else "owes"
    )
    assert why == held
    if owed is not None:
        assert (owed.stop_line() is not None) == (held in ("server", "no_room_read"))
    else:
        hidden = {c.room_key for c in (await env.debts()).cannot_read}
        room_marks = await env.value(
            "SELECT count(*) FROM data.day_marks WHERE source_id = :s "
            "AND kind = 'room_edit' AND refused_at IS NOT NULL"
        )
        assert room_marks == len(hidden)
        stored = {k: v for k, v in (await env.stored()).items() if k[0] not in hidden}
        assert stored == {k: v for k, v in env.world.expected().items() if k[0] not in hidden}
    env.world.refused_days.clear()
    env.world.server_refused = None
    for room in env.world.rooms.values():
        room.refused = False
    env.clock.advance(NEW_EVERY)
    await env.settle()
    owed_now = await env.debts()
    assert owed_now.none() and owed_now.cannot_read == () and not owed_now.no_room_read
    assert await marks(env) == []
    assert await store.publish(env.tenant, env.source, complete=True) is None
    assert await env.stored() == env.world.expected()


def forum_with_post(env: CopyEnv, archived_at: datetime) -> tuple[Room, Room]:
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    post = env.world.thread(forum, "a question")
    env.world.post(post, D2, "asked")
    post.archived_at = archived_at
    return forum, post


async def test_the_listing_mark_uses_database_time_at_listing_start(env: CopyEnv) -> None:
    """The schedule's clock 3 hours ahead: the parent is listed through the database's clock
    read at the listing's start, not the worker's."""
    env.clock.advance(timedelta(hours=3))
    forum_with_post(env, Clock().now() - timedelta(days=1))
    before = await env.store().db_now()
    await env.settle()
    listed = await env.value("SELECT listed_through FROM data.parent_listings WHERE source_id = :s")
    assert isinstance(listed, datetime) and before <= listed < before + timedelta(minutes=1)


async def test_a_thread_archived_by_a_clock_behind_the_databases_is_still_found(
    env: CopyEnv,
) -> None:
    """`CopyDebtNoMargin`: after a complete listing, a thread is archived and stamped by
    Discord's clock 2 minutes behind, before the listing's mark. The daily listing asks back
    to the mark less 5 minutes and finds it."""
    forum, _ = forum_with_post(env, Clock().now() - timedelta(days=1))
    await env.settle()
    listed = await env.value("SELECT listed_through FROM data.parent_listings WHERE source_id = :s")
    assert isinstance(listed, datetime)
    late = env.world.thread(forum, "archived late")
    env.world.post(late, D3, "late words")
    late.archived_at = listed - timedelta(minutes=2)
    env.clock.advance(REWALK_EVERY + NEW_EVERY)
    await env.settle()
    assert (late.key, D3) in await env.stored()


async def test_a_long_first_unit_that_renews_keeps_its_lease(env: CopyEnv) -> None:
    """A day of many pages: each page renews the lease, so a second worker cannot take it
    while the unit runs, however long."""
    room = general(env.world)
    for n in range(8):
        env.world.post(room, D1, f"line {n}")
    env.world.page_size = 2
    until: list[object] = []
    lease_until = "SELECT lease_until FROM data.source_work WHERE source_id = :s"

    async def watch(point: PausePoint, info: Mapping[str, object]) -> None:
        del info
        if point == "request":
            until.append(await env.value(lease_until))
            assert await env.store().take(env.tenant, env.source, "second") is None

    worker = env.worker()
    worker.pause = watch
    lease = await worker.store.take(env.tenant, env.source, "w1")
    assert lease is not None and await worker.run(lease) == "done"
    pages = [u for u in until[1:] if isinstance(u, datetime)]
    assert len(pages) >= 4 and pages == sorted(pages) and len(set(pages)) == len(pages)


async def test_two_workers_racing_on_real_connections_take_one_lease(env: CopyEnv) -> None:
    """Eight takes at once, each on its own connection: one lease. Two whole workers at once:
    one runs, the other finds the lease held; the copy is whole."""
    general(env.world, D1, D2)
    stores = [env.store() for _ in range(8)]
    leases = await asyncio.gather(
        *(s.take(env.tenant, env.source, f"w{i}") for i, s in enumerate(stores))
    )
    assert sum(lease is not None for lease in leases) == 1
    await env.expire()
    ends = await asyncio.gather(env.once("a"), env.once("b"))
    assert sorted(ends) == ["done", "idle"]
    assert await env.stored() == env.world.expected()


# --- the order of work --------------------------------------------------------------------


async def scanned(env: CopyEnv, room: Room) -> bool:
    state = "SELECT state FROM data.copy_positions WHERE source_id = :s AND channel_id = :c"
    return await env.value(state, c=room.channel_id) == "scanned"


async def test_a_unit_killed_after_its_commit_keeps_its_stamp(env: CopyEnv) -> None:
    """A unit's outcome and its stamp are one transaction: killed just after a day committed,
    `copy` is at the back of the line and its position is on the room, and the next worker
    finishes the copy whole."""
    room = general(env.world, D1, D2)
    env.world.page_size = 1
    with pytest.raises(Killed):
        await env.once(hold=Hold("committed", kill=True))
    stamp = "SELECT served[3] || ' ' || copy_item FROM data.source_work WHERE source_id = :s"
    assert await env.value(stamp) == f"copy 1:{room.key}"
    await env.expire()
    await env.settle()
    assert await env.stored() == env.world.expected()


async def test_a_fresh_mark_before_every_run_cannot_starve_the_first_copy(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Marks go first, but never more than eight in a row while another kind has work: with a
    fresh mark before each one-unit run, the first copy still ends, and the count of marks in
    a row reaches eight and no more. The tenth run's release is held back in the database past
    the deadline's last 100 ms, and the next run still takes the lease."""
    room = general(env.world, D1, D2, D3)
    env.world.page_size = 1
    answers = held_releases(env, monkeypatch, 10)
    longest = 0
    for _ in range(80):
        await env.mark("edit", room.channel_id, D1)  # a new number: due again
        await continued(env)
        await env.once(budget=0)
        in_a_row = await env.value("SELECT mark_run FROM data.source_work WHERE source_id = :s")
        longest = max(longest, int(str(in_a_row)))
        if not (await env.debts()).first_copy:
            break
    assert not (await env.debts()).first_copy, "still copying after 80 runs"
    assert longest == 8 and len(answers) > 10 and all(answers)


async def test_threads_made_every_run_cannot_starve_the_room_after_them(env: CopyEnv) -> None:
    """`copy` works the list it froze when its pass began: a thread made under #general before
    each one-unit run sorts before #random, but waits for the next pass, so #random is
    reached; the next pass copies the threads."""
    parent = general(env.world, D1)
    later = env.world.channel("random")
    later.created = D1
    env.world.post(later, D1, "after the threads")
    made: list[Room] = []
    for n in range(1, 31):
        made.append(env.world.thread(parent, f"thread {n}"))
        env.world.post(made[-1], D1, f"in thread {n}")
        await continued(env)
        await env.once(budget=0)
        if await scanned(env, later):
            break
    assert await scanned(env, later), f"#random not reached after {len(made)} runs"
    assert not all([await scanned(env, t) for t in made])
    await env.settle()
    assert await env.stored() == env.world.expected()


async def test_a_busy_server_still_ends_its_first_copy(env: CopyEnv) -> None:
    """One unit a run, and a new day of news in every room already copied before each run: the
    rooms still copying are reached and the first copy ends, though the copied rooms are
    short of their newest message at every run's start."""
    rooms = [general(env.world, D1, D2), env.world.channel("random"), env.world.channel("third")]
    for room in rooms[1:]:
        room.created = D1
        env.world.post(room, D1, "first")
    runs = 0
    for runs in range(1, 61):
        for room in rooms:
            if await scanned(env, room):
                env.world.post(room, TODAY + timedelta(days=runs), f"news {runs}")
        await continued(env)
        await env.once(budget=0)
        if not (await env.debts()).first_copy:
            break
    assert (await env.debts()).first_copy is False, f"still copying after {runs} runs"


class _Abort(Exception):
    sqlstate = "40P01"


#: Where a write meets the mark writer: each write a deadlock aborts deletes marks, a day's
#: that its read answers, a found thread's, a finished walk's or a whole gone room's.
DELETE_MARKS = "DELETE FROM data.day_marks"


#: For each outcome whose write deadlocks: the unit it happens in, and the mark its refusal
#: delays (`edit` on D1 of the resumed room is the day's own debt: a scan selects no mark; a
#: room the re-check, the sweep or a parent's listing finds gone owes its whole deletion).
DEADLOCKS = (
    "day",
    "resume_day",
    "consume",
    "walk_end",
    "delete_room",
    "daily_gone",
    "sweep_gone",
    "list_gone",
)
#: The sweep reads one older day a minute: a run that took one has nothing after it.
LAST_UNIT = {"sweep_gone"}


@pytest.mark.parametrize("newer", [False, True], ids=["selected", "newer"])
@pytest.mark.parametrize("outcome", DEADLOCKS)
async def test_a_write_aborted_twice_refuses_its_mark_and_the_run_goes_on(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch, outcome: str, newer: bool
) -> None:
    """A unit's write that Postgres aborts as a deadlock is tried once more; a second abort
    refuses the mark the unit was chosen for, at the number it had then (a mark written again
    since keeps no refusal), stamps the unit, and skips the room for the rest of the run,
    through the re-check of many days and a pass for new messages. The next run reads it."""
    gone = env.world.channel("gone")  # the first room in order: the re-check's, the sweep's
    gone.created = D1
    for d in (D1, D2):
        env.world.post(gone, d, f"gone on {d}")
    room = general(env.world, D1, D2)
    thread = env.world.thread(room, "a thread")
    env.world.post(thread, D1, "in a thread")
    quiet = env.world.channel("quiet")  # no days: its walk starts and ends
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    post = env.world.thread(forum, "a question")
    env.world.post(post, D2, "how do I")
    post.archived_at = env.clock.now() - timedelta(days=1)
    await env.settle()
    target, kind, day = room, "edit", D1
    later = REWALK_EVERY + NEW_EVERY  # a re-check and a pass for new messages too
    if outcome.endswith("_gone"):
        target, kind, day = forum if outcome == "list_gone" else gone, "room_delete", NO_DAY
        target.gone = True
        if outcome == "sweep_gone":
            later = timedelta(days=30)  # every stored day is older than the re-check's window
    elif outcome == "day":
        env.world.edit(room, D1, "edited")
        await env.mark("edit", room.channel_id, D1)
    elif outcome == "resume_day":
        target = env.world.channel("late")
        target.created = D1
        for d in (D1, D2, D3):
            env.world.post(target, d, f"late on {d}")
        env.world.page_size = 1
        env.clock.advance(NEW_EVERY)  # the next inventory finds #late
        with pytest.raises(Killed):  # the scan of #late commits D1, then is killed
            await env.once(hold=Hold("committed", nth=1, kill=True))
        await env.expire()
    elif outcome in ("consume", "delete_room"):
        target, kind, day = thread, "thread_gone", NO_DAY
        thread.gone = outcome == "delete_room"
        await env.mark("thread_gone", thread.channel_id)
    else:
        target, kind, day = quiet, "room_edit", NO_DAY
        await env.mark("room_edit", quiet.channel_id)
    env.clock.advance(later)

    def chosen(store: Store) -> bool:
        unit = store.serving
        if unit is None:
            return False
        if outcome == "resume_day":
            return unit.kind == "copy" and unit.item == f"1:{target.key}"
        if outcome == "list_gone":
            return unit.item == f"2:{target.channel_id}"
        if outcome.endswith("_gone"):
            return unit.sweep == (outcome == "sweep_gone") and unit.item == target.key
        mark = unit.mark
        started = kind != "room_edit" or mark is not None and mark.walk_seq is not None
        return mark is not None and mark.kind == kind and started

    aborts: list[int] = []
    asked: list[str] = []
    written: list[int] = []
    fence = Store.fence
    worker = env.worker()

    def deadlocking(conn: object, cursor: object, statement: str, *rest: object) -> None:
        """The chosen unit's delete of marks aborts twice, as Postgres aborts a deadlock."""
        del conn, cursor, rest
        if statement.startswith(DELETE_MARKS) and chosen(worker.store) and len(aborts) < 2:
            aborts.append(len(asked))
            raise DBAPIError(statement, {}, _Abort())

    async def retried(store: Store, conn: AsyncConnection, lease: Lease) -> None:
        if newer and len(aborts) == 1 and not written:  # the write's second try
            written.append(await env.mark(kind, target.channel_id, day))  # since its choice
        await fence(store, conn, lease)

    async def ask(point: PausePoint, info: Mapping[str, object]) -> None:
        if point == "request":
            asked.append(str(info["channel"]))

    monkeypatch.setattr(Store, "fence", retried)
    event.listen(env.app.sync_engine, "before_cursor_execute", deadlocking)
    worker.pause = ask
    lease = await worker.store.take(env.tenant, env.source, "w1")
    assert lease is not None
    try:
        assert await worker.run(lease) in ("done", "held")
    finally:
        event.remove(env.app.sync_engine, "before_cursor_execute", deadlocking)
    assert len(aborts) == 2 and written == ([1] if newer else [])
    assert target.channel_id not in asked[aborts[1] :]
    assert asked[aborts[1] :] or outcome in LAST_UNIT, "the run went on with the other rooms"
    refusal = await env.value(
        "SELECT refusals || ' ' || (refused_at IS NOT NULL) FROM data.day_marks "
        "WHERE source_id = :s AND channel_id = :c AND kind = :k AND day = :d",
        c=target.channel_id,
        k=kind,
        d=day,
    )
    assert refusal == ("0 false" if newer else "1 true")
    monkeypatch.undo()
    await env.settle()
    assert await env.stored() == env.world.expected() and await marks(env) == []


#: The advisory lock that holds a delete of an `edit` mark inside its statement, the row
#: locked, until the test lets it go; Postgres's deadlock check, made quick for the test; and
#: a plan that reads the marks in the table's order, as one does where the planner prefers it
#: (an index scan takes them in key order, the writer's, and cannot deadlock with it).
_PAUSE = 71_000_001
_PAUSED = (
    "CREATE FUNCTION public.pause_edit_delete() RETURNS trigger LANGUAGE plpgsql AS "
    f"$$BEGIN PERFORM pg_advisory_xact_lock_shared({_PAUSE}); RETURN OLD; END$$",
    "CREATE TRIGGER pause_edit_delete BEFORE DELETE ON data.day_marks FOR EACH ROW "
    "WHEN (OLD.kind = 'edit') EXECUTE FUNCTION public.pause_edit_delete()",
    "ALTER DATABASE {db} SET deadlock_timeout = '100ms'",
    "ALTER DATABASE {db} SET enable_indexscan = off",
)
_UNPAUSED = (
    "DROP TRIGGER pause_edit_delete ON data.day_marks",
    "DROP FUNCTION public.pause_edit_delete()",
    "ALTER DATABASE {db} RESET deadlock_timeout",
    "ALTER DATABASE {db} RESET enable_indexscan",
)
_WAITING = (
    "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = :l "
    "AND pid IN (SELECT pid FROM pg_stat_activity WHERE datname = current_database())"
)


async def _waits_for(env: CopyEnv, locktype: str) -> None:
    for _ in range(1000):
        if await env.value(_WAITING, l=locktype):
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"no session of the test waits for a lock of {locktype}")


async def test_a_real_deadlock_with_the_mark_writer_is_tried_again_and_the_run_goes_on(
    env: CopyEnv, data_db: DataDb
) -> None:
    """The worker's day write deletes the day's read marks in the table's order, `edit`
    first, while the chat process's real writer (`hold_work`, then its marks in key order,
    `delete` first) writes both again: each holds the mark the other wants next. The writer has waited past its own
    deadlock check, so Postgres aborts the worker's transaction. The write is tried once more
    and commits with its stamp, keeping the writer's newer marks, and the run goes on to read
    them."""
    room = general(env.world, D1)
    await env.settle()
    env.world.edit(room, D1, "edited")
    await env.mark("edit", room.channel_id, D1)  # stored first: the delete reaches it first
    await env.mark("delete", room.channel_id, D1)
    errors: list[str] = []

    def seen(context: ExceptionContext) -> None:
        errors.append(str(getattr(context.original_exception, "sqlstate", None)))

    async with superuser(data_db.template.server, data_db.name) as su:
        for statement in _PAUSED:
            await su.execute(text(statement.format(db=data_db.name)))
        await env.app.dispose()  # new sessions take the quick deadlock check
        holder = await env.app.connect()
        event.listen(env.app.sync_engine, "handle_error", seen)
        try:
            await holder.execute(text(f"SELECT pg_advisory_lock({_PAUSE})"))
            worker = env.worker()
            lease = await worker.store.take(env.tenant, env.source, "w1")
            assert lease is not None
            run = asyncio.create_task(worker.run(lease))
            await _waits_for(env, "advisory")  # the worker holds `edit`
            again = [MarkIn(room.channel_id, "edit", D1), MarkIn(room.channel_id, "delete", D1)]
            writer = asyncio.create_task(
                write_marks(env.app, env.tenant, GUILD, again, SETTINGS, lock_wait_ms=10_000)
            )
            await _waits_for(env, "transactionid")  # the writer holds `delete`, waits for `edit`
            await asyncio.sleep(0.3)  # past the writer's one deadlock check, which finds none
            await holder.execute(text(f"SELECT pg_advisory_unlock({_PAUSE})"))
            assert await asyncio.wait_for(writer, 10) == 2
            assert await asyncio.wait_for(run, 10) == "done"
        finally:
            event.remove(env.app.sync_engine, "handle_error", seen)
            await holder.close()
            for statement in _UNPAUSED:
                await su.execute(text(statement.format(db=data_db.name)))
            await env.app.dispose()
    assert errors == ["40P01"], "one abort, and its write tried once more"
    assert await env.stored() == env.world.expected() and await marks(env) == []


@pytest.mark.parametrize("path", ["scan", "walk", "rewalk"])
async def test_a_refused_read_leaves_a_mark_written_during_it_as_it_is(
    env: CopyEnv, path: str
) -> None:
    """A read takes its number, a mark of the same day or room is written while it is out,
    and Discord then refuses the read: the refusal leaves that newer mark with no refusal, so
    it is read at the next run."""
    room = general(env.world, D1)
    kind, day = ("room_delete", NO_DAY) if path == "walk" else ("edit", D1)
    if path != "scan":
        await env.settle()
    if path == "walk":
        await env.mark("room_delete", room.channel_id)
    if path == "rewalk":  # the re-check's first day is D1
        env.clock.at = datetime.combine(D1 + timedelta(days=REWALK_DAYS), time(1), UTC)
    env.world.refused_days[(room.channel_id, D1)] = None
    written: list[int] = []

    async def mark_while_out(point: PausePoint, info: Mapping[str, object]) -> None:
        if point == "request" and info["channel"] == room.channel_id and not written:
            written.append(await env.mark(kind, room.channel_id, day))

    worker = env.worker()
    worker.pause = mark_while_out
    lease = await worker.store.take(env.tenant, env.source, "w1")
    assert lease is not None
    await worker.run(lease)
    assert written == [1]
    got = await env.value(
        "SELECT refusals || ' ' || (refused_at IS NULL) FROM data.day_marks "
        "WHERE source_id = :s AND kind = :k",
        k=kind,
    )
    assert got == "0 true"


async def test_the_loop_naps_while_discord_makes_it_wait_and_a_fresh_mark_waits_too(
    env: CopyEnv,
) -> None:
    """The real `Worker.loop`, its nap injected: Discord answers 429 with an hour's wait, so
    the run ends with nothing committed and the loop naps. A fresh mark written before every
    nap does not cut the wait short; once it is over, one run reads the edit."""
    room = general(env.world, D1)
    await env.settle()
    env.world.edit(room, D1, "edited")
    env.world.waits = [3600.0]
    stop = asyncio.Event()
    naps: list[float] = []

    async def nap(seconds: float) -> None:
        naps.append(seconds)
        if len(naps) < 3:
            await env.mark("edit", room.channel_id, D1)
        if len(naps) == 3:
            env.clock.advance(timedelta(hours=2))  # the wait is over
        if len(naps) == 5:
            stop.set()

    worker = env.worker()
    worker.nap = nap
    every = worker.store.due

    async def due() -> tuple[tuple[TenantId, SourceId], ...]:  # other tests' sources wait
        return tuple(d for d in await every() if d == (env.tenant, env.source))

    worker.store.due = due  # pyright: ignore[reportAttributeAccessIssue]
    await env.mark("edit", room.channel_id, D1)
    taken = await env.lease_epoch()
    await asyncio.wait_for(worker.loop(stop), 30)
    assert await env.lease_epoch() == taken + 2, "one run held by the wait, one after it"
    assert (await env.stored())[(room.key, D1)] == ["edited"] and await marks(env) == []


async def test_a_server_with_a_fresh_mark_every_run_cannot_keep_another_waiting(
    env: CopyEnv,
) -> None:
    """Of the sources with work due, the one whose last run ended longest ago goes first: a
    server whose every run ends done with a fresh mark already waiting does not keep another
    server's first copy, which continued earlier, from its turn within two runs."""
    other = await make_copy_env(env.app, env.owner)
    room = general(env.world, D1)
    general(other.world, D1)
    await env.settle()
    await other.sql(
        "UPDATE data.source_work SET continue_at = :c WHERE source_id = :s",
        c=env.clock.now() - timedelta(minutes=1),
    )
    worlds = {env.source: env.world, other.source: other.world}
    worker = env.worker()
    worker.runners = {"discord": lambda deps: WorldRun(deps, worlds[deps.lease.source])}
    every = worker.store.due

    async def due() -> tuple[tuple[TenantId, SourceId], ...]:  # other tests' sources wait
        return tuple(d for d in await every() if d[1] in worlds)

    worker.store.due = due  # pyright: ignore[reportAttributeAccessIssue]
    for _ in range(2):
        await env.mark("edit", room.channel_id, D1)
        assert await worker.once() == "done"
    assert await other.lease_epoch() == 1, "the other server's turn came"


# --- the slow sweep of older days ---------------------------------------------------------

#: The sweep's pass: its position, and whether one is under way.
SWEEP = (
    "SELECT coalesce(sweep_room || ' ' || sweep_day, '') || ' ' || (sweep_born IS NOT NULL) "
    "FROM data.source_work WHERE source_id = :s"
)


async def sweep_until(env: CopyEnv, done: Callable[[], Awaitable[bool]], minutes: int = 20) -> None:
    """Runs a minute apart, as time makes the sweep due, until `done`."""
    for _ in range(minutes):
        await env.settle()
        if await done():
            return
        env.clock.advance(SWEEP_GAP)
    raise AssertionError(f"not done after {minutes} minutes")


async def test_a_deletion_no_mark_announced_on_an_older_day_is_found_by_the_sweep(
    env: CopyEnv,
) -> None:
    """No mark was written for the deletion and its day is older than the re-check's window,
    so only the sweep finds it. A pass that has read every older day rests a day, then starts
    over and finds a deletion made behind it."""
    room = general(env.world, D1, D2, D3)
    await env.settle()
    env.clock.advance(timedelta(days=30))  # every stored day is older than the window
    env.world.delete_day(room, D2)

    async def gone(day: date) -> bool:
        return (room.key, day) not in await env.stored()

    await sweep_until(env, lambda: gone(D2))
    assert (room.key, D1) in await env.stored()
    env.world.delete_day(room, D1)  # behind the sweep

    async def resting() -> bool:
        return await env.value(SWEEP) == " false"

    await sweep_until(env, resting)
    assert not await gone(D1)
    env.clock.advance(SWEEP_REST)
    await sweep_until(env, lambda: gone(D1))
    assert await env.stored() == env.world.expected()


async def test_an_older_day_the_sweep_is_refused_keeps_its_mark_and_the_sweep_moves_on(
    env: CopyEnv,
) -> None:
    """Discord refuses the sweep's read of an older day edited with no mark: the day gets its
    refused mark in the write that moves the sweep past it, and is read once Discord
    answers."""
    room = general(env.world, D1, D2, D3)
    await env.settle()
    env.clock.advance(timedelta(days=30))
    env.world.edit(room, D2, "edited with no mark")
    env.world.refused_days[(room.channel_id, D2)] = None

    async def refused() -> bool:
        return (room.channel_id, D2, "edit", True) in await marks(env)

    await sweep_until(env, refused)
    assert await env.value(SWEEP) == f"{room.key} {D2} true"
    env.world.refused_days.clear()
    env.clock.advance(MARK_WAIT_MAX)
    await env.settle()
    assert (await env.stored())[(room.key, D2)] == ["edited with no mark"]
    assert await marks(env) == []


async def test_a_sweep_passes_over_a_room_found_or_removed_after_it_began(env: CopyEnv) -> None:
    """A room found after the sweep's pass began waits for the next pass; a room gone when
    the sweep reaches it is deleted, and the pass goes on to its end."""
    first, gone = general(env.world, D1, D2), env.world.channel("random")
    gone.created = D1
    env.world.post(gone, D1, "soon gone")
    await env.settle()
    env.clock.advance(timedelta(days=30))

    async def started() -> bool:
        return str(await env.value(SWEEP)).startswith(f"{first.key} {D1}")

    await sweep_until(env, started)
    late = env.world.channel("third")
    late.created = D1
    env.world.post(late, D1, "found late")
    gone.gone = True
    env.clock.advance(NEW_EVERY)
    await env.settle()  # the pass for new messages copies #third
    assert (late.key, D1) in await env.stored()
    env.world.delete_day(late, D1)

    async def resting() -> bool:
        return await env.value(SWEEP) == " false"

    await sweep_until(env, resting)
    stored = await env.stored()
    assert (late.key, D1) in stored, "#third waits for the next pass"
    assert not [k for k in stored if k[0] == gone.key]
    env.clock.advance(SWEEP_REST)
    await sweep_until(env, lambda: _lacks(env, (late.key, D1)))


async def _lacks(env: CopyEnv, key: tuple[RoomKey, date]) -> bool:
    return key not in await env.stored()


async def test_the_sweep_reads_an_older_day_after_four_of_the_recheck(env: CopyEnv) -> None:
    """While the re-check of the last days is under way, the sweep takes one older day after
    every four of the re-check's, and the re-check still ends."""
    room = general(env.world, D1, D2, D3)
    await env.settle()
    env.clock.advance(timedelta(days=30))
    today = env.clock.now().date()
    for n in range(1, REWALK_DAYS):
        env.world.post(room, today - timedelta(days=n), f"recent {n}")
    env.clock.advance(NEW_EVERY)
    await env.settle()  # the pass for new messages copies the recent days
    env.clock.advance(REWALK_EVERY)
    order: list[str] = []
    worker = env.worker()

    async def seen(point: PausePoint, info: Mapping[str, object]) -> None:
        unit = worker.store.serving
        if point == "commit" and info["unit"] == "rewalk" and unit is not None:
            order.append("S" if unit.sweep else "r")

    worker.pause = seen
    lease = await worker.store.take(env.tenant, env.source, "w1")
    assert lease is not None
    await worker.run(lease)
    swept = "".join(order).rstrip("r")
    assert "S" in swept and "rrrrr" not in swept, order
    assert await env.value("SELECT rewalk_room FROM data.source_work WHERE source_id = :s") is None
