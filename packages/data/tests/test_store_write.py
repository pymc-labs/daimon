"""The write entry, and what the app's login may and may not touch directly."""

from __future__ import annotations

import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from daimon.core.audience import AccessExpr, scope
from daimon.core.ids import RecordId, SourceId, TenantId
from daimon.data.store import (
    CHAT_WINDOW,
    Epochs,
    RecordIn,
    StoreRefused,
    content_epoch,
    intern,
    open_generic,
    replace_record,
    write_record,
)
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb, World, make_world
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError, ProgrammingError
from sqlalchemy.ext.asyncio import AsyncEngine

ROOM = "r:discord:1"


async def test_an_expression_is_stored_once_however_it_is_written(world: World) -> None:
    w, s = world.tenant_id, world.source_id
    async with world.engine.begin() as conn:
        a = await intern(conn, w, s, AccessExpr.of([ROOM, "g:b"], ["g:a"]))
        b = await intern(conn, w, s, AccessExpr.of(["g:a"], ["g:b", ROOM]))
        c = await intern(conn, w, s, AccessExpr.of(["g:a"]))
        rows = (await conn.execute(text("SELECT count(*) FROM data.access_exprs"))).scalar()
    assert a == b, "the same clauses in another order are one expression"
    assert c != a and rows == 2, "a different expression is another id"


async def test_a_record_and_its_chunks_are_written_together(world: World) -> None:
    written = await world.write(AccessExpr.of([ROOM]), chunks=("one", "two", "three"))
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        chunks = (
            await conn.execute(
                text("SELECT ord, text, acl FROM data.chunks WHERE record_id = :r ORDER BY ord"),
                {"r": written.id},
            )
        ).all()
    assert [(c[0], c[1]) for c in chunks] == [(0, "one"), (1, "two"), (2, "three")]
    assert {c[2] for c in chunks} == {written.acl}, "a chunk carries its record's list"


async def test_the_store_holds_one_kind_and_only_storable_lists(world: World) -> None:
    base = RecordIn(
        id=RecordId(uuid.uuid4()), tenant_id=world.tenant_id, source_id=world.source_id,
        kind=CHAT_WINDOW, expr=AccessExpr.of([ROOM]), title="t", payload={}, chunks=("x",),
        occurred_at=datetime(2026, 12, 1, tzinfo=UTC),
    )  # fmt: skip
    async with world.engine.begin() as conn:
        with pytest.raises(StoreRefused, match="chat.window") as kind:
            await write_record(conn, replace(base, kind="doc.page"))  # a caller with no types
        assert kind.value.code == "kind_not_held"
        with pytest.raises(StoreRefused, match="time-qualified") as timed:
            await write_record(
                conn, replace(base, expr=AccessExpr.of(["r:discord:1@2026-12-01T00:00:00Z"]))
            )
        assert timed.value.code == "expr_not_storable"


async def _as_stored(world: World, record_id: RecordId) -> tuple[object, ...]:
    """The record's own columns and its chunks, as the store holds them."""
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        record = (
            await conn.execute(
                text(
                    "SELECT title, occurred_at, payload::text, body::text, acl "
                    "FROM data.records WHERE id = :r"
                ),
                {"r": record_id},
            )
        ).one()
        chunks = (
            await conn.execute(
                text("SELECT ord, text FROM data.chunks WHERE record_id = :r ORDER BY ord"),
                {"r": record_id},
            )
        ).all()
    return (tuple(record), [tuple(c) for c in chunks])


async def test_a_replacement_that_cannot_be_serialized_keeps_the_record_and_its_chunks(
    world: World,
) -> None:
    """A replacement whose facts cannot be written as JSON fails before it deletes or updates
    the record: a caller that catches the error and commits leaves the record and its chunks as
    they were. Its access expression may already be interned; this does not check that."""
    written = await world.write(AccessExpr.of([ROOM]), chunks=("one", "two"))
    before = await _as_stored(world, written.id)
    unserializable = RecordIn(
        id=written.id, tenant_id=world.tenant_id, source_id=world.source_id, kind=CHAT_WINDOW,
        expr=AccessExpr.of([ROOM]), title="new", payload={"value": object()}, chunks=("three",),
        occurred_at=datetime(2026, 12, 2, tzinfo=UTC),
    )  # fmt: skip
    async with world.engine.begin() as conn:
        with pytest.raises(TypeError):
            await replace_record(conn, unserializable)
    assert await _as_stored(world, written.id) == before


async def test_a_record_cannot_name_a_list_from_another_source(world: World) -> None:
    other = await world.add_source()
    async with world.engine.begin() as conn:
        theirs = await intern(conn, world.tenant_id, other, AccessExpr.of([ROOM]))
    with pytest.raises(IntegrityError):
        async with world.engine.begin() as conn:
            await scope(conn, world.tenant_id)
            await conn.execute(
                text(
                    "INSERT INTO data.records (id, tenant_id, source_id, kind, acl, occurred_at, title) "
                    "VALUES (gen_random_uuid(), :t, :s, 'chat.window', :a, now(), 'x')"
                ),
                {"t": world.tenant_id, "s": world.source_id, "a": theirs},
            )


async def test_a_writer_touches_only_the_workspace_it_names(world: World, app: AsyncEngine) -> None:
    other = await make_world(app, owner=world.owner)
    mine = await world.write(AccessExpr.of([ROOM]))
    theirs = await other.write(AccessExpr.of([ROOM]))
    async with app.begin() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM data.records"))).scalar() == 0, (
            "with no workspace named a writer reads nothing"
        )
        await scope(conn, world.tenant_id)
        ids = {r[0] for r in (await conn.execute(text("SELECT id FROM data.records"))).all()}
        assert mine.id in ids and theirs.id not in ids, "it reads only the workspace it named"
        deleted = await conn.execute(
            text("DELETE FROM data.records WHERE id = :i"), {"i": theirs.id}
        )
        assert deleted.rowcount == 0, "it cannot delete another workspace's record"
    with pytest.raises(DBAPIError, match="row-level security"):
        async with app.begin() as conn:
            await scope(conn, world.tenant_id)
            await conn.execute(
                text(
                    "INSERT INTO data.sources (id, tenant_id, kind, connection) "
                    "VALUES (gen_random_uuid(), :t, 'chat', 'x')"
                ),
                {"t": other.tenant_id},
            )


async def test_the_app_login_cannot_read_through_the_views_or_change_a_table_it_does_not_own(
    world: World, app: AsyncEngine
) -> None:
    await world.write(AccessExpr.of(["public"]))
    for sql in ("SELECT count(*) FROM data.records_v", "ALTER TABLE data.records ADD COLUMN x int"):
        with pytest.raises(ProgrammingError, match="permission denied|must be owner"):
            async with app.begin() as conn:
                await conn.execute(text(sql))


#: The copy's own tables: what a source's copy still owes, its lease and its marks.
COPY_TABLES: tuple[str, ...] = load_migration("copy_work").TABLES
#: The scrub's tables: the gate, the tombstones and who each day names.
SCRUB = load_migration("data_scrub")
SCRUB_TABLES: tuple[str, ...] = SCRUB.TABLES
#: The tables of the days held for review, each by source.
REVIEW_TABLES: tuple[str, ...] = load_migration("delete_review").SOURCE_TABLES
#: Each store table and the column that names its workspace.
STORE_TABLES = (
    "sources",
    "workspace_content_epochs",
    "access_exprs",
    "records",
    "chunks",
    "read_contexts",
    *COPY_TABLES,
    *SCRUB_TABLES,
    *REVIEW_TABLES,
)


async def _owe_something(w: World) -> None:
    """A work row and a mark for the world's source, so each copy table holds a row of it, a
    person scrubbed and named by a stored day, so each scrub table holds one too, and a day
    held for review and approved."""
    async with w.engine.begin() as conn:
        await scope(conn, w.tenant_id)
        args = {"s": w.source_id, "t": w.tenant_id}
        for sql in (
            "INSERT INTO data.source_work (source_id, tenant_id) VALUES (:s, :t)",
            "INSERT INTO data.parent_listings (source_id, tenant_id, parent_id) "
            "VALUES (:s, :t, '1')",
            "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id) "
            "VALUES (:s, :t, 'discord:1:1', '1')",
            "INSERT INTO data.pending_threads (source_id, tenant_id, thread_id, parent_id, name) "
            "VALUES (:s, :t, '2', '1', 'a thread')",
            "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind) "
            "VALUES (:s, :t, '1', DATE '2026-12-01', 'delete')",
            "INSERT INTO data.scrub_state (tenant_id, generation) VALUES (:t, 1)",
            "INSERT INTO data.tombstones (tenant_id, person_key, generation) "
            "VALUES (:t, 'person-1', 1)",
            "INSERT INTO data.record_people (record_id, tenant_id, source_id, revision, "
            "person_key, role, n) SELECT id, tenant_id, source_id, revision, 'person-2', "
            "'author', 1 FROM data.records WHERE tenant_id = :t ORDER BY id LIMIT 1",
            "INSERT INTO data.review_candidates (source_id, tenant_id, record_id, channel_id, "
            "day, why) SELECT source_id, tenant_id, id, '1', DATE '2026-12-01', 'empty_day' "
            "FROM data.records WHERE tenant_id = :t ORDER BY id LIMIT 1",
            "INSERT INTO data.review_approvals (source_id, tenant_id, record_id, stage, "
            "approved_by) SELECT source_id, tenant_id, record_id, stage, 'a test' "
            "FROM data.review_candidates WHERE tenant_id = :t",
        ):
            await conn.execute(text(sql), args)


async def _rows_by_table(data_db: DataDb, tenant_id: TenantId) -> dict[str, int]:
    """Every store row of a workspace, counted by the server's superuser, which no row rule
    hides anything from."""
    async with superuser(data_db.template.server, data_db.name) as su:
        return {
            table: int(
                (
                    await su.execute(
                        text(f"SELECT count(*) FROM data.{table} WHERE tenant_id = :t"),
                        {"t": tenant_id},
                    )
                ).scalar_one()
            )
            for table in STORE_TABLES
        }


async def test_a_workspace_deleted_takes_its_store_rows_with_it(
    world: World, data_db: DataDb
) -> None:
    """Main deletes a workspace by its `tenants` row; every store row of it goes too, whether
    or not its content epoch has moved yet, and other workspaces keep theirs. Main's login may
    own the tables or not: one workspace is deleted by the owner, one by a role with every
    right on main's tables and none on the store's, who runs the store's epoch triggers itself
    before Postgres 18."""
    moved = world
    still = await _second_world(world)
    kept = await _second_world(world)
    for w in (moved, still, kept):
        await w.write(AccessExpr.of(["public"]))
        await w.write(AccessExpr.of([ROOM]))
        await _owe_something(w)
        async with w.engine.begin() as conn:  # a read context the backend leaves behind
            await open_generic(conn, tenant_id=w.tenant_id, visible=[], epochs=Epochs(1))
    async with moved.engine.begin() as conn:  # moves the epoch: its row now exists
        await scope(conn, moved.tenant_id)
        await conn.execute(
            text("DELETE FROM data.records WHERE acl = (SELECT min(acl) FROM data.records)")
        )
    assert (await _rows_by_table(data_db, moved.tenant_id))["workspace_content_epochs"] == 1
    assert (await _rows_by_table(data_db, still.tenant_id))["workspace_content_epochs"] == 0
    await world.as_owner("DELETE FROM tenants WHERE id = :t", {"t": moved.tenant_id})
    main = f"{data_db.template.prefix}main_{uuid.uuid4().hex[:6]}"
    async with superuser(data_db.template.server, data_db.name) as su:
        await su.execute(text(f'CREATE ROLE "{main}" NOLOGIN'))
        try:
            for kind in ("TABLES", "SEQUENCES"):
                await su.execute(text(f'GRANT ALL ON ALL {kind} IN SCHEMA public TO "{main}"'))
            await su.execute(text(f'SET ROLE "{main}"'))
            await su.execute(text("DELETE FROM tenants WHERE id = :t"), {"t": still.tenant_id})
        finally:
            await su.execute(text("RESET ROLE"))
            await su.execute(text(f'DROP OWNED BY "{main}"'))
            await su.execute(text(f'DROP ROLE "{main}"'))
    for gone in (moved, still):
        assert set((await _rows_by_table(data_db, gone.tenant_id)).values()) == {0}
    left = await _rows_by_table(data_db, kept.tenant_id)
    assert left == {
        **left,
        "sources": 1,
        "access_exprs": 2,
        "records": 2,
        "chunks": 2,
        **dict.fromkeys(COPY_TABLES, 1),
        **dict.fromkeys(SCRUB_TABLES, 1),
        **dict.fromkeys(REVIEW_TABLES, 1),
    }


#: Deleting every workspace whole, as a superuser: main's own tables' triggers are off (one
#: refuses a TRUNCATE itself), in this transaction only, so only a store table the cascade
#: reaches can refuse.
_TRUNCATE_ALL_WORKSPACES = """DO $$ DECLARE t regclass; BEGIN
  FOR t IN SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND n.nspname = 'public' LOOP
    EXECUTE format('ALTER TABLE %s DISABLE TRIGGER USER', t);
  END LOOP;
  TRUNCATE public.tenants CASCADE;
END $$"""


async def test_no_one_truncates_the_stores_tables(world: World, data_db: DataDb) -> None:
    """A TRUNCATE runs no row trigger and row security does not stop it, so it would remove
    who may read, or set the content epoch back, without moving the epoch. It is refused on
    every store table: by the tables' owner, and when a cascade from main's `tenants` reaches
    one."""
    await world.write(AccessExpr.of(["public"]))
    await _owe_something(world)
    rows = await _rows_by_table(data_db, world.tenant_id)
    moves = "delete its rows, which moves the content epoch"
    instead = dict.fromkeys(STORE_TABLES, moves) | {
        "workspace_content_epochs": "its rows go only with their workspace",
        "read_contexts": "delete its rows",
        "chunks": "delete its rows",
        **dict.fromkeys(COPY_TABLES, "delete its rows"),
        **SCRUB.INSTEAD,
        **dict.fromkeys(REVIEW_TABLES, "delete its rows"),
    }
    for table in STORE_TABLES:
        message = f"data.{table} is never truncated: {instead[table]}"
        with pytest.raises(DBAPIError, match=re.escape(message) + r"\n"):
            await world.as_owner(f"TRUNCATE data.{table} RESTART IDENTITY CASCADE", {})
    async with superuser(data_db.template.server, data_db.name) as su:
        with pytest.raises(DBAPIError, match=r"data\.[a-z_]+ is never truncated"):
            await su.execute(text(_TRUNCATE_ALL_WORKSPACES))
    assert await _rows_by_table(data_db, world.tenant_id) == rows


async def test_the_stores_login_cannot_reset_an_id_sequence(world: World, app: AsyncEngine) -> None:
    """An expression's id comes from its table's identity, which only the tables' owner may
    alter; the write group holds USAGE on the title versions' sequence and on the days'
    revisions', which draws the next value and sets none: a revision is never drawn twice."""
    await world.write(AccessExpr.of(["public"]))
    for sql in (
        "SELECT setval(pg_get_serial_sequence('data.access_exprs', 'id'), 1)",
        "ALTER TABLE data.access_exprs ALTER COLUMN id RESTART WITH 1",
        "SELECT setval('data.record_versions', 1)",
        "ALTER SEQUENCE data.record_versions RESTART",
        "SELECT setval('data.content_rev_seq', 1)",
        "ALTER SEQUENCE data.content_rev_seq RESTART",
    ):
        with pytest.raises(ProgrammingError, match="permission denied|must be owner"):
            async with app.begin() as conn:
                await conn.execute(text(sql))


async def test_a_source_deleted_takes_its_lists_records_and_chunks(
    world: World, data_db: DataDb
) -> None:
    """The store's login deletes a source of its workspace: its expressions, records and
    chunks go with it, under the row rules, and the content epoch moves (by one from Postgres
    18, where the records' cascade runs as the tables' owner; by two before)."""
    other = await world.add_source()
    await world.write(AccessExpr.of(["public"]))
    kept = await world.write(AccessExpr.of(["public"]), source_id=other)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(text("DELETE FROM data.sources WHERE id = :s"), {"s": world.source_id})
    left = await _rows_by_table(data_db, world.tenant_id)
    assert left == {**left, "sources": 1, "access_exprs": 1, "records": 1, "chunks": 1}
    async with world.engine.begin() as conn:
        assert await content_epoch(conn, world.tenant_id) > 1
        await scope(conn, world.tenant_id)
        ids = (await conn.execute(text("SELECT id FROM data.records"))).scalars().all()
    assert ids == [kept.id]


async def _second_world(world: World) -> World:
    tenant_id = await world.other_workspace()
    w = World(world.engine, world.owner, tenant_id, SourceId(uuid.uuid4()))
    return World(world.engine, world.owner, tenant_id, await w.add_source())
