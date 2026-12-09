"""The copy's runs over a provider held in memory, through the real store and its lease.

Each test names the model config it replays (`formal/data_copy/`). A run is held or killed at
its pause points; a lease lapses by a write of its `lease_until`, never by waiting; a run's
budget is given per worker (0 s: one unit a run). Days are a few days before the schedule's
clock, so the daily re-check covers them.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import date, datetime, timedelta

import pytest
import pytest_asyncio
from daimon.core.audience import scope
from daimon.data.copy import NEW_EVERY, REWALK_EVERY, PausePoint, Store
from daimon.testing.copy_env import Clock, CopyEnv, Hold, Killed, make_copy_env
from daimon.testing.copy_world import Provider, Room
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

TODAY = Clock().now().date()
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
    day, owes nothing, and the next pass is idle."""
    room = general(env.world, D1, D2, D3)
    env.world.post(room, D3, "a second line")
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    post = env.world.thread(forum, "a question")
    env.world.post(post, D2, "how do I")
    post.archived_at = env.clock.now() - timedelta(days=1)
    live = env.world.thread(room, "a thread")
    env.world.post(live, D4, "in a thread")
    ends = await env.settle()
    assert await env.stored() == env.world.expected()
    assert (await env.debts()).none() and ends[-1] == "idle"


@pytest.mark.parametrize("fenced", [True, False])
async def test_slow_worker_past_its_lease_commits_nothing(env: CopyEnv, fenced: bool) -> None:
    """`NoFence`, `StaleOverwrite`: a run held before its commit loses its lease; the next run
    copies the edited day; the slow run's old day lands only when its write is not fenced."""
    room = general(env.world, D1)
    hold = Hold("commit")
    slow = env.worker("slow", hold=hold)
    if not fenced:

        async def unfenced(conn: object, lease: object) -> None:
            del conn, lease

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
    hold = Hold("response")
    task = asyncio.create_task(env.once(hold=hold, budget=0))
    await hold.reached.wait()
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
            if day:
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
    assert await env.once(budget=0) == "continue"  # the walk's start, then D1
    assert await env.value(walked) == D1
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    env.world.delete_day(room, D1)
    await env.mark("room_delete", room.channel_id)
    await env.settle(budget=0)
    assert (room.key, D1) not in await env.stored()
    assert await env.stored() == env.world.expected() and await marks(env) == []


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
    # One day a run (the third reads D4, then finds no day after it and ends the walk).
    assert seen == [D1, D2, None]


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
    env.world.refused_days.add((room.channel_id, D2))
    assert await env.once() == "held"
    assert await marks(env) == [(room.channel_id, D2, "edit", True)]
    assert not (await env.debts()).none()
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    assert await env.once() == "held"
    assert await marks(env) == [(room.channel_id, D2, "edit", True)]
    env.world.refused_days.clear()
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    await env.settle()
    assert (await env.stored())[(room.key, D2)] == ["edited unseen"]
    assert (await env.debts()).none()


async def test_a_refused_scan_day_is_marked_before_the_position_moves(env: CopyEnv) -> None:
    """The page after D2's is refused: D2 (read in part, its page not known to be its last)
    gets its mark with when, the position stays at D1, and the source owes it. Once Discord
    answers, the mark reads D2 and the next pass for new messages reads on from D1."""
    room = general(env.world, D1, D2, D3)
    env.world.page_size = 1
    env.world.refused_days.add((room.channel_id, D3))
    assert await env.once() == "held"
    assert await marks(env) == [(room.channel_id, D2, "edit", True)]
    committed = "SELECT committed_day FROM data.copy_positions WHERE source_id = :s"
    assert await env.value(committed) == D1 and not (await env.debts()).none()
    env.world.refused_days.clear()
    env.clock.advance(NEW_EVERY)
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    await env.settle()
    assert await env.stored() == env.world.expected() and (await env.debts()).none()


async def test_a_refused_first_copy_is_owed_until_its_scan_reaches_the_head(env: CopyEnv) -> None:
    """`CopyDebtFirstCopyRefused`: D1 commits, D2 is read in part and the next page is
    refused. Once Discord answers, a run of one unit reads D2 by its mark and stops before D3.
    Nothing is marked or pending, yet the first copy is owed, so `publish` refuses; once the
    scan reaches the room's head, it publishes."""
    room = general(env.world, D1, D2, D3)
    env.world.page_size = 1
    env.world.refused_days.add((room.channel_id, D3))
    store = env.store()
    assert await env.once() == "held"
    env.world.refused_days.clear()
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    await env.once(budget=0)
    stored = await env.stored()
    assert (room.key, D2) in stored and (room.key, D3) not in stored and await marks(env) == []
    owed = await store.publish(env.tenant, env.source)
    assert owed is not None and owed.first_copy is True
    await env.settle()
    assert await store.publish(env.tenant, env.source) is None
    assert await env.stored() == env.world.expected()


async def test_a_room_listed_after_the_first_copy_started_is_owed_until_its_head(
    env: CopyEnv,
) -> None:
    """A room that appears in the listing after the first copy started, and whose scan is
    refused after its first day, keeps the first copy owed past its marked day's read, until
    its scan reaches its head."""
    general(env.world, D1, D2)
    env.world.page_size = 1
    assert await env.once(budget=0) == "continue"
    late = env.world.channel("late")
    late.created = D1
    for day in (D1, D2, D3):
        env.world.post(late, day, f"late on {day}")
    env.world.refused_days.add((late.channel_id, D3))
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    assert await env.once() == "held"
    env.world.refused_days.clear()
    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    await env.once(budget=0)
    assert (late.key, D3) not in await env.stored() and await marks(env) == []
    store = env.store()
    owed = await store.publish(env.tenant, env.source)
    assert owed is not None and owed.first_copy is True
    await env.settle()
    assert await store.publish(env.tenant, env.source) is None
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
