"""The embeddings' tables, as the store's roles meet them before anything stores a vector.

The read role reads one thing of them: its own workspace's active specification, through
`data.embedding_pin_v`. The write role lists the workspaces to embed through
`data.embedding_due()`, and a workspace's rows go with it. Where pgvector is installed the
migrate step adds the vectors' column, of no fixed width.
"""

from __future__ import annotations

import pytest
from daimon.core.audience import AccessExpr, room_holder, scope
from daimon.core.ids import TenantId
from daimon.data.store import install_optional
from daimon.testing.data_search import has_vectors, open_reader
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb, World
from daimon.testing.migrations import load_migration
from daimon.testing.world import WORLD
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

TABLES: tuple[str, ...] = load_migration("data_embeddings").TABLES
OPEN = room_holder(WORLD.general)


async def pin(
    world: World,
    tenant: TenantId,
    active: str,
    building: str | None = None,
    previous: str | None = None,
) -> None:
    """``tenant``'s specifications and its pin, written as the write role."""
    async with world.engine.begin() as conn:
        await scope(conn, tenant)
        for spec in filter(None, (active, building, previous)):
            await conn.execute(
                text(
                    "INSERT INTO data.embedding_specs (tenant_id, id, body) VALUES (:t, :s, '{}')"
                ),
                {"t": tenant, "s": spec},
            )
        await conn.execute(
            text(
                "INSERT INTO data.embedding_pin (tenant_id, active, building, previous) "
                "VALUES (:t, :a, :b, :p)"
            ),
            {"t": tenant, "a": active, "b": building, "p": previous},
        )


async def test_the_reader_reads_only_its_own_workspaces_active_specification(
    world: World,
) -> None:
    """In a read context the read role sees its workspace's active specification, and not
    the specification being built, the previous one, or another workspace's. Every table of
    the embeddings, and the listing of workspaces to embed, are refused to it."""
    other = await world.other_workspace()
    await pin(world, world.tenant_id, "e1-mine", building="e1-next", previous="e1-old")
    await pin(world, other, "e1-theirs")
    async with world.engine.connect() as conn, conn.begin():
        await open_reader(conn, world.tenant_id, {OPEN})
        found = await conn.execute(text("SELECT * FROM data.embedding_pin_v"))
        assert list(found.keys()) == ["tenant_id", "active"]
        assert found.tuples().all() == [(world.tenant_id, "e1-mine")]
    for refused in (*(f"data.{t}" for t in TABLES), "data.embedding_due()"):
        with pytest.raises(DBAPIError, match="permission denied"):
            async with world.engine.connect() as conn, conn.begin():
                await open_reader(conn, world.tenant_id, {OPEN})
                await conn.execute(text(f"SELECT * FROM {refused}"))


async def test_the_workspaces_to_embed_are_those_with_a_live_source(world: World) -> None:
    """Across workspaces, as the write role: each workspace with a started or published
    source that is active, with its pin where it has one; ids only."""
    pinned, unpinned, retired = [await world.other_workspace() for _ in range(3)]
    await pin(world, pinned, "e1-a", building="e1-b")
    for tenant, publication in ((pinned, "started"), (unpinned, "published"), (retired, "retired")):
        async with world.engine.begin() as conn:
            await scope(conn, tenant)
            await conn.execute(
                text(
                    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
                    "VALUES (gen_random_uuid(), :t, 'chat', 'c', :p)"
                ),
                {"t": tenant, "p": publication},
            )
    async with world.engine.connect() as conn:
        found = await conn.execute(text("SELECT * FROM data.embedding_due()"))
        due = {row[0]: tuple(row[1:]) for row in found.tuples()}
    assert {t: due.get(t) for t in (pinned, unpinned, retired)} == {
        pinned: ("e1-a", "e1-b"),
        unpinned: (None, None),
        retired: None,
    }


async def test_a_deleted_workspace_takes_its_embedding_rows_with_it(
    world: World, data_db: DataDb, app: AsyncEngine
) -> None:
    """A row in each table of the embeddings, a vector among them where the database keeps
    vectors; main deletes the workspace, and every one of them goes."""
    await pin(world, world.tenant_id, "e1-a", building="e1-b", previous="e1-c")
    day = await world.write(AccessExpr.of([OPEN]), chunks=("alpha",))
    column, value = (", vec", ", CAST('[1,0,0]' AS vector)") if await has_vectors(app) else ("", "")
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text(
                "INSERT INTO data.chunk_embeddings (chunk_id, tenant_id, spec, record_id, "
                f"source_id, revision{column}) SELECT id, tenant_id, 'e1-a', record_id, "
                f"source_id, 1{value} FROM data.chunks WHERE record_id = :r"
            ),
            {"r": day.id},
        )
        for table in ("embedding_counts", "embedding_progress"):
            hour = ", hour" if table == "embedding_counts" else ""
            now = ", date_trunc('hour', now())" if hour else ""
            await conn.execute(
                text(f"INSERT INTO data.{table} (tenant_id, spec{hour}) VALUES (:t, 'e1-a'{now})"),
                {"t": world.tenant_id},
            )
    count = " UNION ALL ".join(
        f"SELECT '{t}', count(*) FROM data.{t} WHERE tenant_id = :t" for t in TABLES
    )

    async def rows() -> dict[str, int]:
        async with superuser(data_db.template.server, data_db.name) as su:
            found = await su.execute(text(count), {"t": world.tenant_id})
            return dict(found.tuples().all())

    assert await rows() == {t: 3 if t == "embedding_specs" else 1 for t in TABLES}
    await world.as_owner("DELETE FROM tenants WHERE id = :t", {"t": world.tenant_id})
    assert await rows() == dict.fromkeys(TABLES, 0)


async def test_the_migrate_step_gives_the_vectors_a_column_of_no_fixed_width(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    """Where pgvector is installed the vectors' column is the extension's type with no width,
    and never null; the step run again finds it as it would make it and changes nothing."""
    if not await has_vectors(app):
        pytest.skip("this server does not offer pgvector")
    async with owner.connect() as conn:
        found = await conn.execute(
            text(
                "SELECT format_type(atttypid, atttypmod), "
                "(SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                " WHERE conrelid = attrelid AND conname = 'chunk_embeddings_vec') "
                "FROM pg_attribute WHERE attrelid = 'data.chunk_embeddings'::regclass "
                "AND attname = 'vec' AND NOT attisdropped"
            )
        )
        assert found.tuples().all() == [("vector", "CHECK ((vec IS NOT NULL))")]
    async with owner.begin() as conn:
        assert await conn.run_sync(install_optional) == []
