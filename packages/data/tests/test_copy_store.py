"""The copy's store: the publication boundary against the chat process's marks, Demo chat read
by main's rule, the lease's number, the bot's budget, and the rule that every write is fenced.

The two-connection tests hold a transaction open on one connection, start the other's step
and wait until the database shows that step waiting for the held lock (`waiting_on`); a lock
wait is 0.2 s here, in place of production's 2 s mark lock wait.
"""

from __future__ import annotations

import ast
import asyncio
import inspect
import time
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from daimon.core.audience import AccessExpr, room_holder, scope
from daimon.core.config import Settings
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace, resolve_one
from daimon.core.ids import RecordId, SourceId, TenantId, discord_room
from daimon.core.limits.discord_budget import Granted
from daimon.core.stores.feature_values import list_feature_values
from daimon.data.copy import (
    DayWrite,
    Debts,
    FeatureOff,
    Lease,
    NoStore,
    Store,
    Worker,
    publish,
    serve,
)
from daimon.data.copy.demo_chat import DEMO_CHAT
from daimon.data.copy.publication import KNOWN_KINDS
from daimon.data.runners import RUNNERS
from daimon.data.store import CHAT_WINDOW, RecordIn
from daimon.testing.copy_env import TOKEN, CopyEnv, make_copy_env
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, async_sessionmaker

TODAY = date.today()
WAIT = "SET LOCAL lock_timeout = '200ms'"
ROOM = discord_room("900000000000000001", "1")
_INSERT_MARK = (
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
    "VALUES (:s, :t, '1', :d, 'delete')"
)


@pytest_asyncio.fixture
async def env(app: AsyncEngine, owner: AsyncEngine) -> CopyEnv:
    return await make_copy_env(app, owner)


async def copied(env: CopyEnv) -> None:
    room = env.world.channel("general")
    room.created = TODAY - timedelta(days=2)
    env.world.post(room, TODAY - timedelta(days=1), "hello")
    await env.settle()


async def waiting_on(env: CopyEnv, holder: AsyncConnection) -> datetime:
    """Once another transaction waits for a lock `holder` holds: that transaction's start.
    Polls the server's own view of who blocks whom, for at most 2 s."""
    pid = (await holder.execute(text("SELECT pg_backend_pid()"))).scalar()
    blocked = text("SELECT xact_start FROM pg_stat_activity WHERE :p = ANY(pg_blocking_pids(pid))")
    async with env.app.connect() as watch:
        for _ in range(200):
            started = (await watch.execute(blocked, {"p": pid})).scalar()
            await watch.rollback()
            if isinstance(started, datetime):
                return started
            await asyncio.sleep(0.01)
    raise AssertionError("nothing waited for the held lock")


async def publication(env: CopyEnv) -> object:
    return await env.value("SELECT publication FROM data.sources WHERE id = :s")


async def test_a_mark_of_a_kind_this_copy_does_not_know_is_owed_not_an_error(
    env: CopyEnv,
) -> None:
    """A later version may write a kind of mark this copy does not settle: a run and `debts`
    read past it, it stays owed with its kind named, it does not make the source due, and
    `publish` refuses. The kinds this copy settles are the migration's."""
    kinds = load_migration("copy_work").MARK_KINDS
    assert {k.strip(" '") for k in kinds.strip("()").split(",")} == KNOWN_KINDS
    await copied(env)
    check = "ALTER TABLE data.day_marks {} CONSTRAINT day_marks_kind_check"
    async with env.owner.begin() as conn:
        await conn.execute(text(check.format("DROP")))
    try:
        await env.sql(_INSERT_MARK.replace("'delete'", "'held'"), t=env.tenant, d=TODAY)
        await env.settle()
        owed = await env.debts()
        assert (owed.unknown_kinds, owed.marks, owed.publishable()) == (("held",), (), False)
        assert await env.store().publish(env.tenant, env.source, complete=True) == owed
        assert await publication(env) == "started"
    finally:
        await env.sql("DELETE FROM data.day_marks WHERE source_id = :s AND kind = 'held'")
        async with env.owner.begin() as conn:
            await conn.execute(text(f"{check.format('ADD')} CHECK (kind IN {kinds})"))


async def test_publish_needs_the_first_copy_and_nothing_owed(env: CopyEnv) -> None:
    """`PublishedAtBoundary`: refused while the first copy runs, then published; a re-check due
    by the clock and not started is owed, so it refuses too."""
    store = env.store()
    owed = await store.publish(env.tenant, env.source, complete=True)
    assert owed is not None and owed.first_copy is True and await publication(env) == "started"
    await copied(env)
    env.clock.advance(timedelta(days=2))
    owed = await store.publish(env.tenant, env.source, complete=True)
    assert owed is not None and owed.recheck_due and not owed.none()
    env.clock.advance(timedelta(days=-2))
    assert await store.publish(env.tenant, env.source, complete=True) is None
    assert await publication(env) == "published"


@pytest.mark.parametrize("complete", [True, False], ids=["complete", "per room"])
async def test_publish_waits_for_a_mark_in_flight_before_it_touches_the_source(
    env: CopyEnv, complete: bool
) -> None:
    """`CopyDebtPublishUnlocked`, the fix, and `ReadReady.tla`'s `PublishWaits`: a mark's write
    holds the work row; `publish` waits for it with the source row untouched, then writes. With
    `complete` it reads the mark and is refused; per room it publishes after the mark."""
    await copied(env)
    async with env.app.connect() as marker:
        await marker.begin()
        await scope(marker, env.tenant)
        await marker.execute(
            text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR KEY SHARE"),
            {"s": env.source},
        )
        await marker.execute(
            text(
                "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
                "VALUES (:s, :t, '1', :d, 'delete')"
            ),
            {"s": env.source, "t": env.tenant, "d": TODAY},
        )
        publishing = asyncio.create_task(
            env.store().publish(env.tenant, env.source, complete=complete)
        )
        await waiting_on(env, marker)
        assert not publishing.done(), "publish waits for the mark's transaction"
        async with env.app.begin() as other:
            await scope(other, env.tenant)
            await other.execute(text(WAIT))
            await other.execute(
                text("SELECT 1 FROM data.sources WHERE id = :s FOR NO KEY UPDATE"),
                {"s": env.source},
            )  # the work row first: publish holds no lock on the source yet
        await marker.commit()
    owed = await publishing
    if complete:
        assert owed is not None and [m.kind for m in owed.marks] == ["delete"]
        assert await publication(env) == "started"
    else:
        assert owed is None and await publication(env) == "published"


async def _publishing(env: CopyEnv) -> AsyncConnection:
    """A connection in the source's workspace with its transaction open, as `Store.publish`
    opens it, for `publish` alone (its own lock, not the store's)."""
    conn = await env.app.connect()
    await conn.begin()
    await scope(conn, env.tenant)
    return conn


async def test_a_mark_with_no_hold_on_the_work_row_is_published_over(env: CopyEnv) -> None:
    """The witness, as `CopyDebtPublishUnlocked` runs it: a mark's write starts with no hold;
    `publish` takes its lock and checks (the mark is not committed, so it sees nothing); the
    mark commits; the publication commits. The source is published owing the mark."""
    await copied(env)
    async with env.app.connect() as marker:
        await marker.begin()
        await scope(marker, env.tenant)
        await marker.execute(text(_INSERT_MARK), {"s": env.source, "t": env.tenant, "d": TODAY})
        publisher = await _publishing(env)
        try:
            checking = publish(publisher, env.source, now=None, complete=True)
            checked = await asyncio.wait_for(checking, 2)
            assert checked is None, "the check saw no debt"
            await marker.commit()
            await publisher.commit()
        finally:
            await publisher.close()
    assert await publication(env) == "published" and not (await env.debts()).none()


async def test_publish_holds_the_work_row_so_a_mark_written_after_its_check_waits(
    env: CopyEnv,
) -> None:
    """`CopyDebtPublish`, with `publish` alone: it takes its lock and checks; a mark's write
    then waits on its FOR KEY SHARE until the publication commits, and commits after it, so
    the published source owes the mark. A weaker lock in `publish` lets the mark through."""
    await copied(env)
    publisher = await _publishing(env)
    try:
        assert await publish(publisher, env.source, now=None, complete=True) is None
        marking = asyncio.create_task(env.mark("delete", "1", TODAY))
        await waiting_on(env, publisher)
        assert not marking.done(), "the mark waits for the publication in flight"
        await publisher.commit()
    finally:
        await publisher.close()
    await asyncio.wait_for(marking, 2)
    assert await publication(env) == "published"
    assert [m.kind for m in (await env.debts()).marks] == ["delete"]


@pytest.mark.parametrize("decision", ["publish", "take"])
async def test_a_decision_under_the_work_row_lock_reads_the_clock_once_it_holds_it(
    env: CopyEnv, decision: str
) -> None:
    """`CopyDebtPublishClockAtStart`: the decision's transaction starts before the time it
    compares (0.3 s ahead on the database's clock), then waits on the work row until that time
    has passed. Once it holds the row it reads the clock again: `publish` owes the re-check
    that fell due while it waited, and `take` finds the lease that lapsed while it waited
    free."""
    await copied(env)
    store = env.store(now=False)
    column = "rewalk_due_at" if decision == "publish" else "lease_until"
    async with env.app.connect() as holder:
        await holder.begin()
        await scope(holder, env.tenant)
        set_at = await holder.execute(
            text(
                f"UPDATE data.source_work SET {column} = clock_timestamp() "
                f"+ interval '300 milliseconds' WHERE source_id = :s RETURNING {column}"
            ),
            {"s": env.source},
        )
        at = set_at.scalar_one()

        async def decide() -> object:
            if decision == "publish":
                return await store.publish(env.tenant, env.source, complete=True)
            return await store.take(env.tenant, env.source, "late")

        task = asyncio.create_task(decide())
        assert await waiting_on(env, holder) < at, "the decision's transaction began before"
        passed = text("SELECT clock_timestamp() > :a")
        while not (await holder.execute(passed, {"a": at})).scalar():
            await asyncio.sleep(0.02)
        assert not task.done(), "it waits for the work row"
        await holder.commit()
    got = await asyncio.wait_for(task, 2)
    if decision == "publish":
        assert isinstance(got, Debts) and got.recheck_due
        assert await publication(env) == "started"
    else:
        assert got is not None, "the lease lapsed while the take waited"


async def test_a_copied_sources_id_cannot_be_renumbered(env: CopyEnv, data_db: DataDb) -> None:
    """A day's record id derives from its source's id, so the copy's rows refuse a new one
    rather than follow it: even the server's superuser, past every row policy, cannot."""
    await copied(env)
    async with superuser(data_db.template.server, data_db.name) as su:
        with pytest.raises(DBAPIError, match="foreign key"):
            await su.execute(
                text("UPDATE data.sources SET id = gen_random_uuid() WHERE id = :s"),
                {"s": env.source},
            )
    assert await env.value("SELECT count(*) FROM data.sources WHERE id = :s") == 1


def _refused(**change: object) -> DayWrite:
    base: dict[str, object] = {
        "unit": "rewalk",
        "room": ROOM,
        "channel_id": "1",
        "day": TODAY,
        "read_seq": 1,
        "record": None,
        "refused": True,
        "rewalk": (ROOM, TODAY),
    }
    return DayWrite(**{**base, **change})  # pyright: ignore[reportArgumentType]


def _a_record() -> RecordIn:
    return RecordIn(
        id=RecordId(uuid.uuid4()),
        tenant_id=TenantId(uuid.uuid4()),
        source_id=SourceId(uuid.uuid4()),
        kind=CHAT_WINDOW,
        expr=AccessExpr.of([room_holder(ROOM)]),
        title="r",
        payload={},
        chunks=("words",),
        occurred_at=datetime.now(UTC),
    )


#: Every flag a refused day's write may not carry: a refused day writes its mark and moves
#: only the re-check past it.
CONTRADICTIONS: dict[str, dict[str, object]] = {
    "record": {"record": _a_record()},
    "empty_between": {"empty_between": (TODAY - timedelta(days=2), TODAY)},
    "last": {"last": True},
    "head": {"last": True, "head": "9"},
    "position_only": {"position_only": True},
    "thread_done": {"thread_done": "2"},
    "walk": {"walk": "room_edit"},
    "scan": {"unit": "scan", "rewalk": None},
    "mark": {"unit": "mark", "rewalk": None},
}


@pytest.mark.parametrize("flag", sorted(CONTRADICTIONS))
def test_a_refused_day_write_that_moves_or_deletes_anything_is_refused(flag: str) -> None:
    with pytest.raises(ValueError, match="refused"):
        _refused(**CONTRADICTIONS[flag])


def test_a_head_without_the_last_day_is_refused() -> None:
    with pytest.raises(ValueError, match="last day"):
        _refused(refused=False, unit="scan", rewalk=None, head="9")


async def test_a_refused_write_deletes_nothing_and_moves_only_the_recheck(env: CopyEnv) -> None:
    """A refused re-check day's write with every other flag planted past the constructor
    (`last`, `empty_between`, a head, a finished thread, the scan's unit): it writes the day's
    mark and the re-check's position, and deletes and moves nothing else."""
    room = env.world.channel("general")
    room.created = TODAY - timedelta(days=5)
    for n in (4, 3, 2):
        env.world.post(room, TODAY - timedelta(days=n), f"day {n}")
    await env.settle()
    stored, positions = await env.stored(), await _positions(env)
    await env.sql(
        "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name) "
        "VALUES (:s, :t, '2', '1', 'a thread')"
    )
    store = env.store()
    lease = await store.take(env.tenant, env.source, "w1")
    assert lease is not None
    first = TODAY - timedelta(days=4)
    write = _refused(room=room.key, channel_id=room.channel_id, day=first, rewalk=(room.key, first))
    for name, value in (
        ("unit", "scan"),
        ("last", True),
        ("head", "9"),
        ("empty_between", (first - timedelta(days=1), first)),
        ("thread_done", "2"),
    ):
        object.__setattr__(write, name, value)
    await store.commit_day(lease, write)
    assert await env.stored() == stored and await _positions(env) == positions
    assert await env.value("SELECT count(*) FROM data.pending_threads WHERE source_id = :s") == 1
    owed = await env.debts()
    assert [(m.day, m.refused_at is not None) for m in owed.marks] == [(first, True)]
    rewalk = "SELECT rewalk_room || '@' || rewalk_day FROM data.source_work WHERE source_id = :s"
    assert await env.value(rewalk) == f"{room.key}@{first.isoformat()}"


async def _positions(env: CopyEnv) -> list[tuple[object, ...]]:
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        got = await conn.execute(
            text(
                "SELECT room_key, committed_day, scanned_head FROM data.copy_positions "
                "WHERE source_id = :s ORDER BY room_key"
            ),
            {"s": env.source},
        )
        return [tuple(r) for r in got]


async def test_a_mark_waits_for_a_publication_in_flight_and_no_longer_than_its_bound(
    env: CopyEnv,
) -> None:
    """A publication holds the work row FOR UPDATE: a mark waits for it at most its lock wait,
    then fails (its flush keeps the batch); once the publication commits, the mark goes."""
    await copied(env)
    async with env.app.connect() as publisher:
        await publisher.begin()
        await scope(publisher, env.tenant)
        await publisher.execute(
            text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR UPDATE"),
            {"s": env.source},
        )
        start = time.perf_counter()
        with pytest.raises(DBAPIError, match="lock"):
            async with env.app.begin() as marker:
                await scope(marker, env.tenant)
                await marker.execute(text(WAIT))
                await marker.execute(
                    text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR KEY SHARE"),
                    {"s": env.source},
                )
        assert time.perf_counter() - start < 1.0
    await env.mark("delete", "1", TODAY)
    assert len((await env.debts()).marks) == 1


async def test_a_room_the_bot_cannot_read_hides_its_days_and_owes_nothing(env: CopyEnv) -> None:
    """`Store.cannot_read`, as a runner calls it on Discord's no-access answer: the room gets a
    refused whole-room mark, so its stored days stay hidden; its marks wait for it (not in a
    run's work, not owed, not due), and status names it with why. Until a server-wide question
    is answered the answer is owed, across the run's end: publication is refused, and the next
    run's refused question puts the room back to read (`CopyDebtRevertSameRun`); a later answer
    the server question confirms owes nothing."""
    await copied(env)
    room = next(iter(env.world.rooms.values()))
    await env.mark("edit", room.channel_id, TODAY - timedelta(days=1))
    store = env.store()

    async def no_access() -> Lease:
        lease = await store.take(env.tenant, env.source, "w1")
        assert lease is not None
        await store.cannot_read(lease, room.channel_id, room.key, "missing_permissions")
        return lease

    await store.release(await no_access())
    owed = await store.publish(env.tenant, env.source, complete=True)
    assert owed is not None and owed.unconfirmed == 1 and await publication(env) == "started"
    lease = await store.take(env.tenant, env.source, "w2")
    assert lease is not None
    await store.cannot_read_server(lease, "missing_access")
    assert (await env.debts()).cannot_read == ()
    await store.inventory(lease, {room.key: room.channel_id}, 1, all_excluded=False)
    await store.release(lease)

    lease = await no_access()
    assert (await store.work(lease)).marks == ()
    await store.inventory(lease, {room.key: room.channel_id}, 1, all_excluded=False)
    await store.release(lease)
    owed = await env.debts()
    assert owed.none() and owed.marks == ()
    assert [c.line(f"#{room.name}") for c in owed.cannot_read] == [
        "#general: the bot is not allowed to read this channel, so it is not copied. What was "
        "copied from it stays hidden until the bot can read it again."
    ]
    kinds = "SELECT string_agg(kind, ',' ORDER BY kind) FROM data.day_marks WHERE source_id = :s"
    assert await env.value(kinds) == "edit,room_edit"
    assert (env.tenant, env.source) not in await store.due()


async def test_the_lease_number_never_goes_back(env: CopyEnv) -> None:
    lease = await env.store().take(env.tenant, env.source, "w1")
    assert lease is not None and lease.epoch == 1
    with pytest.raises(DBAPIError, match="never goes back"):
        await env.sql("UPDATE data.source_work SET lease_epoch = 0 WHERE source_id = :s")


async def test_a_draw_with_demo_chat_off_spends_no_token(env: CopyEnv) -> None:
    store, bot = env.store(), env.world.bot
    bucket = text("SELECT tokens FROM discord_rate_buckets WHERE bot_id = :b AND draw = 'sync'")

    async def tokens() -> float | None:
        async with env.owner.begin() as conn:
            return (await conn.execute(bucket, {"b": bot})).scalar()

    assert isinstance(await store.draw(env.tenant, bot, "sync", route=None), Granted)
    after_one = await tokens()
    await env.feature("off")
    with pytest.raises(FeatureOff):
        await store.draw(env.tenant, bot, "sync", route=None)
    assert after_one is not None and await tokens() == after_one


@pytest.mark.parametrize("deployment", [None, "on", "off", "on:locked", "off:locked"])
@pytest.mark.parametrize("workspace", [None, ("on", False), ("off", False), ("on", True)])
@pytest.mark.parametrize("store_set", [True, False])
async def test_demo_chat_read_narrow_equals_mains_resolver_at_every_tier(
    env: CopyEnv,
    deployment: str | None,
    workspace: tuple[str, bool] | None,
    store_set: bool,
) -> None:
    """The copy's read of Demo chat (the store's view, in the take's own statement) against
    main's resolver over main's own rows, for the deployment's value, the workspace's row and
    the store set or not."""
    config: dict[str, object] = {"database": {"url": "postgresql+asyncpg://u:p@localhost/d"}}
    if store_set:
        config["data_store"] = {"url": "postgresql+asyncpg://data:p@localhost/d"}
    if deployment is not None:
        config["features"] = {DEMO_CHAT: deployment}
    settings = Settings.model_validate(config)
    async with env.owner.begin() as conn:
        await conn.execute(
            text("DELETE FROM feature_values WHERE tenant_id = :t"), {"t": env.tenant}
        )
        if workspace is not None:
            await conn.execute(
                text(
                    "INSERT INTO feature_values (tenant_id, tier, key, value, locked, surface) "
                    "VALUES (:t, 'workspace', :k, :v, :l, 'cli')"
                ),
                {"t": env.tenant, "k": DEMO_CHAT, "v": workspace[0], "l": workspace[1]},
            )
    async with async_sessionmaker(env.owner)() as session:
        main_rows = await list_feature_values(
            session, tenant_id=env.tenant, keys=[DEMO_CHAT], tier="workspace"
        )
    mains = resolve_one(
        FEATURES[DEMO_CHAT], settings, FeaturePlace(env.tenant, "discord"), main_rows
    )
    store = Store(env.app, settings)
    lease = await store.take(env.tenant, env.source, "narrow")
    assert (lease is not None) == mains.on


async def test_the_stores_login_cannot_read_mains_feature_table(env: CopyEnv) -> None:
    with pytest.raises(DBAPIError, match="permission denied"):
        await env.value("SELECT count(*) FROM public.feature_values")


async def test_a_retired_or_disabled_source_is_never_due(env: CopyEnv) -> None:
    store = env.store()
    assert (env.tenant, env.source) in await store.due()
    for change in ("publication = 'retired'", "status = 'disabled'"):
        await env.sql(f"UPDATE data.sources SET {change} WHERE id = :s")
        assert (env.tenant, env.source) not in await store.due()
        await env.sql(
            "UPDATE data.sources SET publication = 'started', status = 'active' WHERE id = :s"
        )


async def test_the_worker_needs_a_data_store_and_its_loop_ends_on_stop(env: CopyEnv) -> None:
    """With no store set the worker refuses to start; a loop told to stop returns at once."""
    no_store = Settings.model_validate({"database": {"url": "postgresql+asyncpg://u:p@h/d"}})
    with pytest.raises(NoStore):
        await serve(no_store, asyncio.Event(), RUNNERS)
    stop = asyncio.Event()
    stop.set()
    await asyncio.wait_for(Worker(env.store(), TOKEN).loop(stop), 1)


# --- the rules every write keeps, read from the code ------------------------------------

COPY = Path(inspect.getfile(Store)).parent
#: Store methods that open a transaction without the fence, and why.
UNFENCED = {
    "_begin": "the one place a transaction is opened, bounded to the run's deadline",
    "_fenced": "opens the fenced transaction: its first statement is `fence`",
    "take": "raises the lease's number: it is the take",
    "release": "gives the lease back, matching the lease's number in its own WHERE",
    "publish": "the boundary: holds the work row FOR UPDATE before it reads what is owed",
    "draw": "takes a token from the budget, in main's table; writes no row of the copy",
    "cool": "a 429's cooldown in the budget, in main's table; writes no row of the copy",
    "refusal": "counts a refused answer in the budget, in main's table; writes no row of the copy",
    "due": "reads ids only",
    "work": "reads only",
    "owed": "reads only",
    "next_stored_day": "reads only",
}
_WRITE = ("INSERT", "UPDATE", "DELETE")


def _sql_constants(tree: ast.Module) -> dict[str, str]:
    out: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            try:
                value = ast.literal_eval(node.value)
            except ValueError:
                continue
            if isinstance(value, str):
                out[node.targets[0].id] = value
    return out


def _store_methods() -> dict[str, ast.AsyncFunctionDef]:
    tree = ast.parse((COPY / "store.py").read_text())
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Store")
    return {f.name: f for f in cls.body if isinstance(f, ast.AsyncFunctionDef)}


def _opens(fn: ast.AST) -> list[str]:
    """What each `async with` in `fn` opens: `_fenced`, `_begin`, `engine.begin`, ..."""
    found: list[str] = []
    for node in ast.walk(fn):
        if isinstance(node, ast.AsyncWith):
            for item in node.items:
                call = item.context_expr
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute):
                    found.append(call.func.attr)
    return found


def test_every_write_of_a_run_is_fenced() -> None:
    """Every Store method that opens a transaction opens it with `_fenced`, unless listed with
    its reason; `_fenced` runs `fence` before it yields; nothing else in the copy's code opens
    the engine; the runner and the worker never open a transaction."""
    methods = _store_methods()
    unfenced = sorted(
        n
        for n, f in methods.items()
        if {"_begin", "begin", "connect"} & set(_opens(f)) and "_fenced" not in _opens(f)
    )
    assert set(unfenced) <= set(UNFENCED) | {"clock", "db_now", "next_seq", "debts"}, unfenced
    fenced = methods["_fenced"]
    calls = [
        n.func.attr
        for n in ast.walk(fenced)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
    ]
    assert calls[:2] == ["begin", "fence"]
    for name in ("worker.py", "deadline.py", "state.py"):
        source = (COPY / name).read_text()
        assert "engine.begin" not in source and "engine.connect" not in source, name


#: Every caller of `resolve_narrow`, which resolves a feature from a workspace's own rows (the
#: store's view of them), and why it may. Main resolves from its own tables.
NARROW_READERS = {
    "packages/data/daimon/data/copy/demo_chat.py": "the copy's take, fence, draw and publish read "
    "Demo chat in their own statement, through the store's view",
}


def test_resolve_narrow_is_called_only_from_listed_places() -> None:
    """A new reader of a feature from the store's view is seen in review."""
    root = COPY.parents[4]
    bases = (root / "packages/core/daimon", root / "packages/data/daimon")
    sources = {
        path: text
        for base in (*bases, *(root / "packages/adapters").glob("*/daimon"))
        for path in base.rglob("*.py")
        if path.name != "narrow.py" and "resolve_narrow" in (text := path.read_text())
    }
    found = {
        path.relative_to(root).as_posix()
        for path, text in sources.items()
        if any(
            isinstance(n, ast.Call)
            and getattr(n.func, "id", getattr(n.func, "attr", "")) == "resolve_narrow"
            for n in ast.walk(ast.parse(text))
        )
    }
    assert found == set(NARROW_READERS)


def test_every_debt_writer_holds_the_work_row() -> None:
    """Every SQL constant of `store.py` or `days.py` that writes a debt table (marks, pending
    threads, listing rows, the work row, positions) is used only by a Store method that opens
    `_fenced` (or `take` and `release`, whose own statement holds the work row), by `_set_work`,
    which only fenced methods call, or by a `days.py` function, which only fenced methods (and
    `delete_room` alone of them for `delete_room_rows`) call. It does not check SQL run
    outside these two modules."""
    store_sql = _sql_constants(ast.parse((COPY / "store.py").read_text()))
    days = ast.parse((COPY / "days.py").read_text())
    debt = (
        "data.day_marks",
        "data.pending_threads",
        "data.parent_listings",
        "data.source_work",
        "data.copy_positions",
    )
    writers = {
        k
        for k, v in (store_sql | _sql_constants(days)).items()
        if v.lstrip("( ").upper().startswith(_WRITE) and any(t in v for t in debt)
    }
    day_fns = {n.name for n in days.body if isinstance(n, ast.AsyncFunctionDef)}
    methods = _store_methods()

    def names(fn: ast.AST) -> set[str]:
        return {n.id for n in ast.walk(fn) if isinstance(n, ast.Name)}

    for name, fn in methods.items():
        if name != "_set_work" and names(fn) & (writers | day_fns):
            assert "_fenced" in _opens(fn) or name in {"take", "release"}, name
    setters = [
        n
        for n, f in methods.items()
        if any(isinstance(c, ast.Attribute) and c.attr == "_set_work" for c in ast.walk(f))
    ]
    assert setters and all("_fenced" in _opens(methods[c]) for c in setters), setters
    assert [c for c, f in methods.items() if "delete_room_rows" in names(f)] == ["delete_room"]
