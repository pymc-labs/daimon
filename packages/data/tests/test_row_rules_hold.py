"""Attempts to read past the row rules, each from a place the app's code could be: another
connection, the read role, a temporary object, a session setting, an expired context, and a
condition that would fail on a hidden row. Each attempt reads nothing it may not."""

from __future__ import annotations

from datetime import timedelta

import pytest
from daimon.core.audience import AccessExpr, scope
from daimon.data.store import (
    CHUNKS_VIEW,
    RECORDS_VIEW,
    Epochs,
    StaleRead,
    open_read,
    reader_role,
    stale_reads,
)
from daimon.testing.data_template import DataTemplate
from daimon.testing.data_world import World
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

PUBLIC = AccessExpr.of(["public"])
NOBODY = AccessExpr.of([])


async def _count(conn: AsyncConnection, view: str = RECORDS_VIEW) -> int | None:
    return (await conn.execute(text(f"SELECT count(*) FROM {view}"))).scalar()


async def test_another_backends_context_is_neither_seen_nor_taken(world: World) -> None:
    """A context counts for the backend and transaction that wrote it: another connection of
    the same login cannot see it, write one in its name, or take it over."""
    await world.write(PUBLIC)
    visible = await world.visible_to(set())
    async with world.engine.connect() as a, world.engine.connect() as b:
        await open_read(a, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(1))
        assert await _count(a) == 1
        holder = (await a.execute(text("SELECT pg_backend_pid()"))).scalar()
        # Were the holder's row in view, its lock would hold the writes below: fail, not wait.
        await b.execute(text("SET lock_timeout = '200ms'"))
        await b.commit()
        assert (await b.execute(text("SELECT count(*) FROM data.read_contexts"))).scalar() == 0
        moved = await b.execute(
            text("UPDATE data.read_contexts SET pid = pg_backend_pid() WHERE pid = :p"),
            {"p": holder},
        )
        assert moved.rowcount == 0
        await b.execute(text(f'SET LOCAL ROLE "{reader_role()}"'))
        assert await _count(b) == 0
        await b.rollback()
        with pytest.raises(DBAPIError, match="row-level security"):
            await b.execute(
                text(
                    "INSERT INTO data.read_contexts (pid, xact, tenant_id, content_epoch, acls, "
                    "acl_sources) SELECT :p, pg_current_xact_id(), tenant_id, content_epoch, "
                    "acls, acl_sources FROM (SELECT CAST(:t AS uuid) AS tenant_id, 1 AS "
                    "content_epoch, ARRAY[1] AS acls, ARRAY[CAST(:s AS uuid)] AS acl_sources) x"
                ),
                {"p": holder, "t": world.tenant_id, "s": world.source_id},
            )
        assert await _count(a) == 1, "the holder's own read is untouched"


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT data.ctx_row()",
        # A trigger function's result type is not one a query may return; call it in a block.
        "DO $$ BEGIN PERFORM data.bump_content_new(); END $$",
        "SELECT * FROM data.read_contexts",
        "SELECT * FROM data.sources",
        "SELECT * FROM data.access_exprs",
        "SELECT * FROM data.chunks",
        "SELECT * FROM public.tenants",
        "SELECT * FROM data.sync_state",
        "SELECT * FROM data.runs",
        "SELECT * FROM public.dir_rooms",
        "SELECT * FROM public.dir_room_readers",
        "SELECT * FROM public.dir_people",
        "SELECT * FROM public.dir_generations",
        "DO $$ BEGIN PERFORM public.dir_bump_generation(); END $$",
    ],
)
async def test_the_read_role_reaches_nothing_but_its_views_and_two_functions(
    world: World, sql: str
) -> None:
    await world.write(PUBLIC)
    visible = await world.visible_to(set())
    with pytest.raises(DBAPIError, match="permission denied|trigger functions"):
        async with world.engine.begin() as conn:
            await open_read(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(1))
            await conn.execute(text(sql))


async def test_a_condition_that_fails_on_a_hidden_row_raises_nothing(world: World) -> None:
    """The views are security barriers and the rows' rule runs first, so a condition that
    would fail on a hidden row's words never sees them: an error cannot tell they exist."""
    await world.write(PUBLIC, title="open", chunks=("open",))
    await world.write(NOBODY, title="hidden", chunks=("hidden",))
    visible = await world.visible_to(set())
    probe = "1 / (CASE WHEN {column} = 'hidden' THEN 0 ELSE 1 END) = 1"
    async with world.engine.begin() as conn:
        await open_read(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(1))
        for view, column in ((RECORDS_VIEW, "title"), (CHUNKS_VIEW, "text")):
            where = probe.format(column=column)
            found = await conn.execute(text(f"SELECT count(*) FROM {view} WHERE {where}"))
            assert found.scalar() == 1


async def test_the_app_login_cannot_become_an_owner_or_stop_the_triggers(
    world: World, data_template: DataTemplate
) -> None:
    """The login may switch only to the read role. It cannot take on the view owner's or the
    definer's rights, become another user, or turn off the triggers that move the epoch and
    the directory's generation, or the directory's row rules."""
    p = data_template.prefix
    for sql in (
        f'SET ROLE "{p}daimon_data_view_owner"',
        f'SET ROLE "{p}daimon_data_definer"',
        f'SET SESSION AUTHORIZATION "{data_template.migrate_role}"',
        "SET session_replication_role = replica",
        "ALTER TABLE data.records DISABLE TRIGGER records_content_u",
        "ALTER TABLE public.dir_room_readers DISABLE TRIGGER dir_room_readers_generation",
        "ALTER TABLE public.dir_generations NO FORCE ROW LEVEL SECURITY",
        "DROP POLICY tenant_write ON public.dir_rooms",
    ):
        with pytest.raises(DBAPIError, match="permission denied|must be owner"):
            async with world.engine.begin() as conn:
                await conn.execute(text(sql))


async def test_a_temporary_object_does_not_stand_in_for_what_the_rules_read(world: World) -> None:
    """The definer's functions read only schema-qualified objects with a fixed search path,
    so a temporary context, source or epoch table that lists every expression is ignored."""
    await world.write(PUBLIC)
    hidden = await world.write(NOBODY)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        for table in ("read_contexts", "sources", "workspace_content_epochs"):
            await conn.execute(
                text(f"CREATE TEMP TABLE {table} (LIKE data.{table} INCLUDING DEFAULTS)")
            )
        await conn.execute(
            text(
                "INSERT INTO pg_temp.read_contexts (pid, xact, tenant_id, content_epoch, acls, "
                "acl_sources) VALUES (pg_backend_pid(), pg_current_xact_id(), :t, 1, "
                "ARRAY[CAST(:a AS integer)], ARRAY[CAST(:s AS uuid)])"
            ),
            {"t": world.tenant_id, "a": hidden.acl, "s": world.source_id},
        )
        await conn.execute(text("SET LOCAL search_path = pg_temp, data, public"))
        await open_read(conn, tenant_id=world.tenant_id, visible=[], epochs=Epochs(1))
        await conn.execute(text("SET LOCAL search_path = pg_temp, data, public"))
        assert await _count(conn) == 0


async def test_a_context_past_its_time_is_stale(world: World) -> None:
    await world.write(PUBLIC)
    visible = await world.visible_to(set())
    with pytest.raises(StaleRead):
        async with stale_reads(), world.engine.begin() as conn:
            await open_read(
                conn,
                tenant_id=world.tenant_id,
                visible=visible,
                epochs=Epochs(1),
                valid_for=timedelta(0),
            )
            await _count(conn)
