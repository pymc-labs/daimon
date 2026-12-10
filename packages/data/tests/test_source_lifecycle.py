"""Retire, resume and purge a source (`daimon.data.sources.lifecycle`) against the copy's runs,
over the real store and the in-memory provider (`formal/data_lifecycle/Lifecycle.tla`).

Each test names the model config it replays; one marked unsafe runs the rejected design and
must see its failure. Runs and commands are held or killed at their named points; a test that
waits for a lock polls the database's own view of who waits, never a clock.
"""

from __future__ import annotations

import ast
import asyncio
import re
from datetime import timedelta
from pathlib import Path
from typing import Final, get_args

import daimon.data
import pytest
import pytest_asyncio
from daimon.core.audience import scope
from daimon.core.ids import SourceId, TenantId
from daimon.data.copy import LIVE, Lease, LeaseLost, NotStarted, Store
from daimon.data.sources import CLOSED, lifecycle, words
from daimon.data.sources.batches import BATCH_TRIES
from daimon.data.sources.lifecycle import PurgeStopped
from daimon.data.sources.plan import SourcePlan, start_discord_source
from daimon.data.sources.word_handling import (
    WordHandling,
    WordHandlingStopped,
    change_word_handling,
)
from daimon.data.store import Publication
from daimon.testing.copy_env import SETTINGS, Clock, CopyEnv, Hold, Killed, make_copy_env
from daimon.testing.copy_world import GUILD
from daimon.testing.data_template import migrate
from daimon.testing.data_world import DataDb
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

TODAY = Clock().now().date()
DAYS = [TODAY - timedelta(days=n) for n in range(7, 2, -1)]


@pytest_asyncio.fixture
async def env(app: AsyncEngine, owner: AsyncEngine) -> CopyEnv:
    return await make_copy_env(app, owner)


def general(env: CopyEnv) -> None:
    room = env.world.channel("general")
    room.created = DAYS[0]
    for day in DAYS:
        env.world.post(room, day, f"hello on {day}")


async def copied(env: CopyEnv) -> None:
    general(env)
    await env.settle()


async def publication(env: CopyEnv) -> object:
    return await env.value("SELECT publication FROM data.sources WHERE id = :s")


async def number(env: CopyEnv) -> int:
    got = await env.value("SELECT lifecycle_gen FROM data.sources WHERE id = :s")
    assert isinstance(got, int)
    return got


async def stored_days(env: CopyEnv) -> object:
    return await env.value("SELECT count(*) FROM data.records WHERE source_id = :s")


def ignore(line: str) -> None:
    del line


async def retire(env: CopyEnv) -> None:
    await lifecycle.retire(env.app, env.tenant, GUILD)


async def kill_at(point: str, at: str) -> None:
    if point == at:
        raise Killed(at)


async def purge_begun(env: CopyEnv) -> None:
    """A purge confirmed with the number shown, killed right after it wrote `purging`."""
    with pytest.raises(Killed):
        await lifecycle.purge(
            env.app,
            env.tenant,
            GUILD,
            say=ignore,
            confirm=await number(env),
            hook=lambda p: kill_at(p, "purge:begun"),
        )
    assert await publication(env) == "purging"


async def blocked(env: CopyEnv) -> None:
    """Once a session of this database waits for a lock another holds; at most 2 s."""
    waiting = text(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    async with env.app.connect() as watch:
        for _ in range(200):
            found = (await watch.execute(waiting)).scalar()
            await watch.rollback()
            if found:
                return
            await asyncio.sleep(0.01)
    raise AssertionError("nothing waited for the held lock")


async def lease_only(conn: AsyncConnection, lease: Lease) -> None:
    """The rejected fence: the lease's number, and no state."""
    await scope(conn, lease.tenant)
    got = await conn.execute(
        text(
            "UPDATE data.source_work SET lease_until = clock_timestamp() + interval '10 minutes' "
            "WHERE source_id = :s AND lease_epoch = :e RETURNING 1"
        ),
        {"s": lease.source, "e": lease.epoch},
    )
    if got.first() is None:
        raise LeaseLost(f"lease {lease.epoch}")


@pytest.mark.parametrize("design", ["retire", "state_check_alone", "life_only", "unsafe"])
async def test_retire_refuses_a_held_workers_write(env: CopyEnv, design: str) -> None:
    """`NoWriteAfterRetireOrPurge`: a run holds a day's answer at its commit and the source is
    retired and resumed; the run commits nothing and ends lost, since retire moved the lease's
    number. The fence's state check alone, after a retire that moved no lease number, refuses
    the write while the source is retired, but not once it is resumed (`LifecycleLifeOnly`).
    The rejected design, a retire that changes only the publication and a fence of the lease
    alone, writes on the retired source (`LifecycleRetireOnlyPublication`)."""
    general(env)
    hold = Hold("commit")
    worker = env.worker("held", hold=hold)
    if design == "unsafe":
        worker.store.fence = lease_only  # pyright: ignore[reportAttributeAccessIssue]
    lease = await worker.store.take(env.tenant, env.source, "held")
    assert lease is not None
    run = asyncio.create_task(worker.run(lease))
    await hold.reached.wait()
    if design == "retire":
        await retire(env)
        await lifecycle.resume(env.app, env.tenant, GUILD, say=ignore)
    else:
        await env.sql("UPDATE data.sources SET publication = 'retired' WHERE id = :s")
    if design == "life_only":
        await env.sql("UPDATE data.sources SET publication = 'started' WHERE id = :s")
    hold.release()
    end = await run
    if design in ("life_only", "unsafe"):
        assert await env.stored(), "the witness: a run from before the retire writes"
    else:
        assert (end, await env.stored()) == ("lost", {})


class JoinTake(Store):
    """The rejected take: the state joined into the lease's own UPDATE."""

    async def take(self, tenant: TenantId, source: SourceId, holder: str) -> Lease | None:
        async with self.engine.begin() as conn:
            await scope(conn, tenant)
            got = await conn.execute(
                text(
                    "UPDATE data.source_work w SET lease_epoch = w.lease_epoch + 1, "
                    "lease_holder = :h, lease_until = clock_timestamp() + interval '10 minutes' "
                    "FROM data.sources s WHERE w.source_id = :s AND s.id = w.source_id "
                    "AND s.publication IN ('started', 'published') "
                    "AND (w.lease_until IS NULL OR w.lease_until < clock_timestamp()) "
                    "RETURNING w.lease_epoch"
                ),
                {"h": holder, "s": source},
            )
            epoch = got.scalar()
        return None if epoch is None else Lease(tenant, source, epoch, holder)


@pytest.mark.parametrize("unsafe", [False, True])
async def test_a_take_that_waited_on_retire_sees_it(env: CopyEnv, unsafe: bool) -> None:
    """`TakeChecksLife` (`LifecycleLeaseOnly` when unsafe): a take waits on the work row a
    retire holds; once the retire commits the take finds the source retired and takes
    nothing. Joined into the take's UPDATE, the state is the one read before the wait: an
    UPDATE that waited re-reads only the row it updates."""
    general(env)
    locked, go = asyncio.Event(), asyncio.Event()

    async def hold(point: str) -> None:
        if point == "retire:locked":
            locked.set()
            await go.wait()

    retiring = asyncio.create_task(lifecycle.retire(env.app, env.tenant, GUILD, hook=hold))
    await locked.wait()
    store = JoinTake(env.app, SETTINGS) if unsafe else env.store()
    taking = asyncio.create_task(store.take(env.tenant, env.source, "late"))
    await blocked(env)
    go.set()
    await retiring
    assert (await taking is not None) is unsafe
    assert await env.once() == "idle"


async def source_row_free(env: CopyEnv) -> bool:
    """Whether another transaction can lock the source's row within 200 ms."""
    try:
        async with env.app.begin() as probe:
            await scope(probe, env.tenant)
            await probe.execute(text("SET LOCAL lock_timeout = '200ms'"))
            await probe.execute(
                text("SELECT 1 FROM data.sources WHERE id = :s FOR UPDATE"), {"s": env.source}
            )
    except DBAPIError:
        return False
    return True


async def test_start_waits_for_a_retire_before_it_touches_the_source(env: CopyEnv) -> None:
    """A `start` that leaves out a room of a source being retired waits for the work row the
    retire holds, with the source's row untouched, as every writer of both takes them; then it
    finds the source retired and writes nothing. The two never deadlock."""
    locked, go = asyncio.Event(), asyncio.Event()

    async def hold(point: str) -> None:
        if point == "retire:locked":
            locked.set()
            await go.wait()

    retiring = asyncio.create_task(lifecycle.retire(env.app, env.tenant, GUILD, hook=hold))
    await locked.wait()
    plan = SourcePlan(GUILD, "a server", (), frozenset({"1"}), members_listed=True)
    starting = asyncio.create_task(start_discord_source(env.app, SETTINGS, env.tenant, plan))
    await blocked(env)
    untouched = await source_row_free(env)
    go.set()
    await retiring
    with pytest.raises(NotStarted):
        await starting
    assert untouched, "start holds no lock on the source while it waits for the work row"
    excluded = await env.value("SELECT excluded FROM data.sources WHERE id = :s")
    assert (await publication(env), excluded) == ("retired", [])


#: A statement that writes or locks a source's row, and one that writes or locks its work row.
_SOURCE_ROW = re.compile(r"UPDATE data\.sources |FROM data\.sources .*FOR (NO KEY )?UPDATE", re.S)
_WORK_ROW = re.compile(
    r"(UPDATE|DELETE FROM) data\.source_work |FROM data\.source_work .*FOR ", re.S
)


def _shape(sql: str) -> str:
    """A statement without its parameters' names or numbers, nor its line breaks."""
    return " ".join(re.sub(r"\$\d+|:\w+", "?", sql).split())


def source_row_statements() -> set[str]:
    """Every statement of the data package that updates or locks a source's row: each string
    literal in its code that reads as one. An INSERT is left out (a new source has no work row
    to wait on), and so is a statement built from parts, which this cannot see."""
    strings = (
        node.value
        for path in Path(daimon.data.__file__).parent.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    )
    return {_shape(s) for s in strings if _SOURCE_ROW.search(s)}


async def test_every_writer_of_a_source_takes_its_work_row_first(env: CopyEnv) -> None:
    """One lock order, so no two commands deadlock: each transaction that writes or locks a
    source's row has taken the source's work row before it. Every such statement in the code
    is run here: start leaving a room out, publish, a change of word handling, retire, resume
    and purge."""
    await copied(env)
    transactions: list[list[str]] = []
    current: dict[int, list[str]] = {}

    def begun(conn: Connection) -> None:
        current[id(conn)] = []
        transactions.append(current[id(conn)])

    def executed(conn: Connection, *args: object) -> None:
        current[id(conn)].append(str(args[1]))

    engine = env.app.sync_engine
    event.listen(engine, "begin", begun)
    event.listen(engine, "before_cursor_execute", executed)
    try:
        plan = SourcePlan(GUILD, "a server", (), frozenset({"1"}), members_listed=True)
        await start_discord_source(env.app, SETTINGS, env.tenant, plan)
        await env.store().publish(env.tenant, env.source)
        await change_word_handling(env.app, env.tenant, GUILD, WordHandling.PLAIN, say=ignore)
        await retire(env)
        await lifecycle.resume(env.app, env.tenant, GUILD, say=ignore)
        await retire(env)
        await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore, confirm=await number(env))
    finally:
        event.remove(engine, "begin", begun)
        event.remove(engine, "before_cursor_execute", executed)
    ran: set[str] = set()
    for statements in transactions:
        source = [i for i, sql in enumerate(statements) if _SOURCE_ROW.search(sql)]
        work = [i for i, sql in enumerate(statements) if _WORK_ROW.search(sql)]
        if source:
            assert work and work[0] < source[0], statements
        ran |= {_shape(statements[i]) for i in source}
    assert ran == source_row_statements()


#: A statement trigger that Postgres aborts as a deadlock, while the sequence is under ``n``:
#: an abort cannot roll the sequence back, so each try counts.
_ABORTS = (
    "CREATE SEQUENCE data.test_aborts",
    """CREATE FUNCTION data.test_abort() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
  AS $$ BEGIN
  IF nextval('data.test_aborts') <= {n} THEN
    RAISE EXCEPTION 'deadlock detected' USING ERRCODE = '40P01';
  END IF;
  RETURN NULL;
END $$""",
    "CREATE TRIGGER test_abort BEFORE {op} ON data.{table} "
    "FOR EACH STATEMENT EXECUTE FUNCTION data.test_abort()",
)
_UNDO_ABORTS = (
    "DROP TRIGGER IF EXISTS test_abort ON data.{table}",
    "DROP FUNCTION IF EXISTS data.test_abort()",
    "DROP SEQUENCE IF EXISTS data.test_aborts",
)


async def purged_again(env: CopyEnv) -> object:
    await retire(env)
    return await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore, confirm=await number(env))


async def plain_again(env: CopyEnv) -> object:
    return await change_word_handling(env.app, env.tenant, GUILD, WordHandling.PLAIN, say=ignore)


#: Each command that works in batches, as run, the table its batch writes and how, what it
#: says done, and how it stops.
_BATCHED = {
    "purge": (purged_again, "records", "DELETE", PurgeStopped, words.purge_stopped(GUILD)),
    "word-handling": (
        plain_again,
        "chunks",
        "UPDATE",
        WordHandlingStopped,
        words.word_handling_clashed(GUILD, WordHandling.PLAIN),
    ),
}


@pytest.mark.parametrize("command", list(_BATCHED))
@pytest.mark.parametrize("aborts", [BATCH_TRIES - 1, BATCH_TRIES])
async def test_a_batch_postgres_aborts_as_a_deadlock_is_tried_again_then_stops_with_one_line(
    env: CopyEnv, command: str, aborts: int
) -> None:
    """Postgres aborts the command's first batch as a deadlock ``aborts`` times: tried that
    often, the batch is written and the command finishes; aborted on every try, the command
    stops with the one line that says to run it again, and run again it finishes."""
    await copied(env)
    run, table, op, stopped, line = _BATCHED[command]
    args = {"n": aborts, "op": op, "table": table}
    async with env.owner.begin() as conn:
        for statement in _ABORTS:
            await conn.execute(text(statement.format(**args)))
    try:
        if aborts < BATCH_TRIES:
            done = await run(env)
            assert isinstance(done, list) and "stopped" not in " ".join(done)
            return
        with pytest.raises(stopped) as raised:
            await run(env)
        assert str(raised.value) == line
    finally:
        async with env.owner.begin() as conn:
            for statement in _UNDO_ABORTS:
                await conn.execute(text(statement.format(**args)))
    if command == "purge":
        await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore)
        assert (await publication(env), await stored_days(env)) == ("purged", 0)
    else:
        assert await plain_again(env) != []


def test_every_command_that_works_in_batches_tries_a_deadlocked_batch_again() -> None:
    """The purge, word handling and the scrub each run their batches through the one rule
    (`daimon.data.sources.batches`), and no other module of `daimon.data.sources` handles
    Postgres's deadlock code itself."""
    sources = Path(daimon.data.__file__).parent / "sources"
    for name in ("lifecycle", "word_handling", "scrub"):
        assert "deadlock_retried(" in (sources / f"{name}.py").read_text(), name
    own = [p.name for p in sources.glob("*.py") if "40P01" in p.read_text()]
    assert own == ["batches.py"]


async def test_purge_names_what_it_deletes_resumes_and_is_terminal(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`PurgeCompletes`, `PurgeCannotRepublish`, `PurgeIsTerminal`, `PurgedIsEmpty`: a purge
    killed between batches stays `purging`; nothing resumes, publishes or takes it; running it
    again continues it, saying so, until nothing of it is stored."""
    await copied(env)
    assert await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore) == [
        f"Server {GUILD} is started. Retire it first: daimon sources retire --guild {GUILD}"
    ]
    await retire(env)
    monkeypatch.setattr(lifecycle, "BATCH", 2)
    batches = 0

    async def second_batch(point: str) -> None:
        nonlocal batches
        if point == "purge:batch":
            batches += 1
            if batches == 2:
                raise Killed(point)

    with pytest.raises(Killed):
        await lifecycle.purge(
            env.app,
            env.tenant,
            GUILD,
            say=ignore,
            confirm=await number(env),
            hook=second_batch,
        )
    assert (await publication(env), await stored_days(env)) == ("purging", 1)
    assert await lifecycle.resume(env.app, env.tenant, GUILD, say=ignore) == [
        f"Server {GUILD} is being purged or was purged; it cannot be resumed."
    ]
    with pytest.raises(NotStarted):
        await env.store().publish(env.tenant, env.source)
    epoch = await env.lease_epoch()
    assert await env.store().take(env.tenant, env.source, "w") is None
    assert await env.lease_epoch() == epoch, "a refused take moves no lease number"
    told: list[str] = []
    assert await lifecycle.purge(env.app, env.tenant, GUILD, say=told.append) == [
        f"Server {GUILD} is purged: 1 stored days deleted in this run. It cannot be undone."
    ]
    assert told == [f"Server {GUILD} is being purged; continuing. This cannot be undone."]
    assert (await publication(env), await stored_days(env)) == ("purged", 0)
    assert await env.once() == "idle"


async def test_purge_without_a_number_changes_nothing_and_prints_the_days_and_cannot_be_undone(
    env: CopyEnv,
) -> None:
    await copied(env)
    await retire(env)
    shown = await number(env)
    assert await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore) == [
        f"Server {GUILD} is retired and holds 5 stored days.",
        "Purging DELETES every one of them and cannot be undone: the copy cannot be brought "
        "back, and this server cannot be started again.",
        f"To purge server {GUILD}: daimon sources purge --guild {GUILD} --confirm {shown}",
    ]
    assert (await publication(env), await number(env), await stored_days(env)) == (
        "retired",
        shown,
        5,
    )


async def test_unsafe_resume_from_purging_undoes_it(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`PurgeIsTerminal` (`LifecyclePurgeNotTerminal`): a resume of a source that is being
    purged is refused and it stays `purging`; the rejected design, a resume allowed from
    `purging`, makes half a source live again."""
    await copied(env)
    await retire(env)
    await purge_begun(env)
    await lifecycle.resume(env.app, env.tenant, GUILD, say=ignore)
    assert await publication(env) == "purging"
    monkeypatch.setattr(lifecycle, "RESUMES_FROM", ("retired", "purging"))
    await lifecycle.resume(env.app, env.tenant, GUILD, say=ignore)
    assert await publication(env) == "started", "the witness: the purge is undone"


async def test_a_stale_purge_confirmation_is_refused(
    env: CopyEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`PurgeOfWhatWasShown` (`LifecyclePurgeStateOnly`): the operator is shown a number; the
    source is resumed and retired again; that number purges nothing, and the lifecycle number
    never goes back, so it never matches again. The rejected design checks the state alone and
    purges."""
    await copied(env)
    await retire(env)
    shown = await number(env)
    await lifecycle.resume(env.app, env.tenant, GUILD, say=ignore)
    await retire(env)
    assert await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore, confirm=shown) == [
        f"Server {GUILD} changed since you looked. Look again: daimon sources purge --guild {GUILD}"
    ]
    assert await publication(env) == "retired"
    with pytest.raises(DBAPIError, match="never goes back"):
        await env.sql("UPDATE data.sources SET lifecycle_gen = :g WHERE id = :s", g=shown)
    state_only = lifecycle._BEGIN_PURGE.replace(" AND lifecycle_gen = :g", "")  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(lifecycle, "_BEGIN_PURGE", state_only)
    with pytest.raises(Killed):
        await lifecycle.purge(
            env.app,
            env.tenant,
            GUILD,
            say=ignore,
            confirm=shown,
            hook=lambda p: kill_at(p, "purge:begun"),
        )
    assert await publication(env) == "purging", "the witness: an old number purges"


#: The row-exclusive lock an UPDATE, INSERT or DELETE takes on a table of the store, and the
#: row-share lock of a FOR UPDATE, held by another session of this database.
_HELD = text(
    "SELECT count(*) FILTER (WHERE l.mode = 'RowExclusiveLock') AS wrote, "
    "count(*) FILTER (WHERE l.mode = 'RowShareLock') AS locked "
    "FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
    "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'data' "
    "AND l.pid <> pg_backend_pid() "
    "AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())"
)


#: The tables a copy from the start sets back or keeps whole, named here and not read from
#: `RESET` so that a table dropped from it fails, and the columns of each it keeps, beside each
#: row's key and workspace: which room a position is of and when each row was made, what a
#: parent's last listing was refused and when it is due, a mark's change and walk, every found
#: thread, and the schedule, the order of the kinds, the lease and the server's answers, when
#: its last run ended (its place among the sources, not how far its copy got), and the
#: baseline of held deletion, which counts the stored days a copy from the start keeps.
_KEPT: Final = {
    "copy_positions": {"channel_id", "born"},
    "parent_listings": {"name", "due", "held_reason", "held_since", "access", "born"},
    "day_marks": {"seq", "walk_seq", "walked_through"},
    "pending_threads": {"parent_id", "name", "archived_at", "head", "refused_at", "born"},
    "source_work": {
        "new_due_at",
        "rewalk_due_at",
        "served",
        "new_pass",
        "lease_epoch",
        "lease_holder",
        "lease_until",
        "run_ended_at",
        "server_cannot_read",
        "server_channels",
        "all_excluded",
        "high_water",
    },
}
#: Each other column of those tables, with its default, from the catalog.
_PROGRESS = text(
    "SELECT c.relname AS tab, a.attname AS col, pg_get_expr(d.adbin, d.adrelid) AS dflt "
    "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'data' "
    "LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
    "WHERE c.relname = ANY(:tables) AND a.attnum > 0 AND NOT a.attisdropped "
    "AND a.attgenerated = '' AND a.attname <> 'tenant_id' AND NOT EXISTS (SELECT 1 FROM "
    "pg_index i WHERE i.indrelid = c.oid AND i.indisprimary AND a.attnum = ANY(i.indkey)) "
    "ORDER BY 1, 2"
)
#: A row of each table away from every default: a room the bot cannot read in a pass for new
#: messages, a parent listed in full and part way through another listing, a mark Discord
#: refused twice, and a schedule part way through every pass.
_AWAY = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, state, "
    "reason, unconfirmed, listed_head, new_pass) VALUES (:s, :t, 'discord:1:2', '2', "
    "'cannot_read', 'missing_access', true, '5', 1)",
    "INSERT INTO data.parent_listings (source_id, tenant_id, parent_id, full_listed, "
    "listed_through, list_before, list_started) VALUES (:s, :t, '3', true, now(), now(), "
    "now())",
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind, refused_at, "
    "refusals) VALUES (:s, :t, '2', CURRENT_DATE, 'edit', now(), 2)",
    "UPDATE data.source_work SET continue_at = now(), rewalk_since = CURRENT_DATE, "
    "rewalk_room = 'discord:1:2', rewalk_day = CURRENT_DATE, rewalk_born = 1, new_room = '', "
    "copy_item = '1:x', copy_born = 1, mark_run = 1, sweep_room = 'discord:1:2', "
    "sweep_day = CURRENT_DATE, sweep_upto = CURRENT_DATE, sweep_due_at = now(), "
    "sweep_born = 1, sweep_tick = 1, continue_wait = true, first_copy = false, "
    "high_water = 5 WHERE source_id = :s",
)


async def at_default(env: CopyEnv) -> dict[str, bool]:
    """For each column a copy from the start sets back: whether every row of the source holds
    the column's default."""
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        columns = (await conn.execute(_PROGRESS, {"tables": sorted(_KEPT)})).all()
        return {
            f"{c.tab}.{c.col}": bool(
                (
                    await conn.execute(
                        text(
                            f"SELECT bool_and({c.col} IS NOT DISTINCT FROM "
                            f"{c.dflt or 'NULL'}) FROM data.{c.tab} WHERE source_id = :s"
                        ),
                        {"s": env.source},
                    )
                ).scalar_one()
            )
            for c in columns
            if c.col not in _KEPT[c.tab]
        }


async def test_resume_prints_what_it_will_do_before_it_changes_anything(env: CopyEnv) -> None:
    """`resume` says what it will do and what it costs once it holds the work row and before
    its first write: held there, its transaction has locked the row and written to no table;
    let go, the source is `started` and copies from the start: every column of the tables
    `_KEPT` names, found from the catalog, holds its default again, but what a copy from the
    start keeps. A column a change adds there, or an entry it drops from `RESET`, fails here
    until the column is set back or named as kept."""
    await copied(env)
    for statement in _AWAY:
        await env.sql(statement)
    assert [column for column, held in (await at_default(env)).items() if held] == []
    await retire(env)
    told: list[str] = []
    said, go = asyncio.Event(), asyncio.Event()

    async def hold(point: str) -> None:
        if point == "resume:told":
            said.set()
            await go.wait()

    resuming = asyncio.create_task(
        lifecycle.resume(env.app, env.tenant, GUILD, say=told.append, hook=hold)
    )
    await said.wait()
    assert told == [
        f"Server {GUILD} will copy again from the start, as the first copy did. Nobody can read "
        "it until you publish it, and then each room only once its own copy is done. This "
        "takes as long as the first copy and uses Discord's request budget."
    ]
    async with env.app.connect() as watch:
        held = (await watch.execute(_HELD)).one()
    assert (held.wrote, held.locked > 0) == (0, True)
    go.set()
    assert await resuming == [
        f"Server {GUILD} is copying again, and nobody can read it yet.",
        "Let people read each room once its own copy is done: "
        f"daimon sources publish --guild {GUILD}",
    ]
    assert await publication(env) == "started"
    assert [column for column, held in (await at_default(env)).items() if not held] == []


async def publication_check(env: CopyEnv) -> str:
    return str(
        await env.value(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid = 'data.sources'::regclass AND contype = 'c' "
            "AND pg_get_constraintdef(oid) LIKE '%publication%'"
        )
    )


async def test_the_publication_check_lists_every_state_the_code_writes(
    env: CopyEnv, data_db: DataDb
) -> None:
    """The database's check on `data.sources.publication`, read from the catalog, allows
    exactly the publications the code names: the live ones, the closed ones and `shadow`. The
    downgrade, which puts back the check without `purging` and `purged`, is refused while a
    source is purged and changes nothing: the check, the lifecycle number and its trigger stay."""
    check = await publication_check(env)
    allowed = set(check.split("'")[1::2])
    assert allowed == set(get_args(Publication)) == {*LIVE, *CLOSED, "shadow"}
    await env.sql("UPDATE data.sources SET publication = 'purged', lifecycle_gen = 3 WHERE id = :s")
    before = str(load_migration("data_lifecycle").down_revision)
    with pytest.raises(DBAPIError, match="sources_publication_check"):
        await migrate(data_db.template, data_db.name, "downgrade", before)
    assert await publication_check(env) == check
    assert await env.value("SELECT lifecycle_gen FROM data.sources WHERE id = :s") == 3
    with pytest.raises(DBAPIError, match="never goes back"):
        await env.sql("UPDATE data.sources SET lifecycle_gen = 2 WHERE id = :s")


#: The tables a purge empties that no copy fills on its own, with a row of the source each.
_FILLED_BY_HAND = (
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
    "VALUES (:s, :t, '1', CURRENT_DATE, 'delete')",
    "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name) "
    "VALUES (:s, :t, '9', '1', 'a thread')",
    "INSERT INTO data.runs (id, tenant_id, source_id, started_at, status) "
    "VALUES (gen_random_uuid(), :t, :s, now(), 'ok')",
    "INSERT INTO data.sync_state (source_id, tenant_id, cursor, cursor_version, last_sync_at) "
    "VALUES (:s, :t, '{}', 1, now())",
    "INSERT INTO data.review_candidates (source_id, tenant_id, record_id, channel_id, day, why) "
    "SELECT source_id, tenant_id, id, payload->>'channel', CAST(payload->>'day' AS date), "
    "'empty_day' FROM data.records WHERE source_id = :s LIMIT 1",
    "INSERT INTO data.review_approvals (source_id, tenant_id, record_id, stage, approved_by) "
    "SELECT source_id, tenant_id, record_id, stage, 'a test' FROM data.review_candidates "
    "WHERE source_id = :s",
)
#: Each table with a foreign key to `data.sources`, and the column that names the source.
_SOURCE_TABLES = text(
    "SELECT conrelid::regclass::text AS tab, a.attname AS col FROM pg_constraint k "
    "JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = k.conkey[1] "
    "WHERE k.contype = 'f' AND k.confrelid = 'data.sources'::regclass ORDER BY 1"
)


async def rows_of(env: CopyEnv) -> dict[str, int]:
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        tables = (await conn.execute(_SOURCE_TABLES)).all()
        return {
            t.tab: int(
                (
                    await conn.execute(
                        text(f"SELECT count(*) FROM {t.tab} WHERE {t.col} = :s"),
                        {"s": env.source},
                    )
                ).scalar_one()
            )
            for t in tables
        }


async def test_purge_leaves_no_row_of_the_source_in_any_table(env: CopyEnv) -> None:
    """Every table with a foreign key to `data.sources`, found from the catalog, holds a row of
    the source before the purge and none after it: a table that a later change adds and the
    purge forgets fails here. The source's own row stays, `purged`."""
    general(env)
    forum = env.world.channel("help", holds_threads=True, has_days=False)
    env.world.post(env.world.thread(forum, "a post"), DAYS[1], "a question")
    await env.settle()
    for statement in _FILLED_BY_HAND:
        await env.sql(statement)
    before = await rows_of(env)
    assert all(before.values()), before
    await retire(env)
    await lifecycle.purge(env.app, env.tenant, GUILD, say=ignore, confirm=await number(env))
    assert await rows_of(env) == dict.fromkeys(before, 0)
    assert await publication(env) == "purged"
