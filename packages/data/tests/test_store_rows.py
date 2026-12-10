"""The store under row rules, as the app's test login (not a superuser, not an owner).

Every read goes through the read entry (``open_generic``): a reader gets only the rows its
context allows.
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from collections.abc import Sequence, Set

import pytest
from daimon.core.audience import AccessExpr, scope
from daimon.core.ids import HolderKey, SourceId
from daimon.data.store import (
    CHUNKS_VIEW,
    RECORDS_VIEW,
    Epochs,
    StaleRead,
    Visible,
    content_epoch,
    intern,
    open_generic,
    reader_role,
    stale_reads,
)
from daimon.testing.data_world import DataDb, World, reads
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, ProgrammingError
from sqlalchemy.ext.asyncio import AsyncEngine

ROOM = "r:discord:1"
ALICE = "p:discord:g:alice"
BOB = "p:discord:g:bob"
CAROL = "p:discord:g:carol"
STAFF = "g:staff"

EXPRS = {
    "public": AccessExpr.of(["public"]),
    "room": AccessExpr.of([ROOM]),
    "alice": AccessExpr.of([ALICE]),
    "alice_or_bob": AccessExpr.of([ALICE, BOB]),
    "room_and_staff": AccessExpr.of([ROOM], [STAFF]),
    "nobody": AccessExpr.of([]),
}
HOLDINGS: list[set[HolderKey]] = [
    set(),
    {ROOM},
    {ALICE},
    {BOB, ROOM},
    {ROOM, STAFF},
    {ALICE, BOB, ROOM, STAFF},
]


async def read_ids(world: World, held: Set[HolderKey], view: str = RECORDS_VIEW) -> set[uuid.UUID]:
    visible = await world.visible_to(held)
    epoch = await _epoch(world)
    async with world.engine.begin() as conn:
        await open_generic(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(epoch))
        rows = await conn.execute(text(f"SELECT id FROM {view}"))
        return {r[0] for r in rows.all()}


async def test_a_reader_gets_only_the_rows_its_context_allows(world: World) -> None:
    written = {name: await world.write(expr, title=name) for name, expr in EXPRS.items()}
    mine = {name: w.id for name, w in written.items()}
    for held in HOLDINGS:
        want = {mine[n] for n, e in EXPRS.items() if reads(e, held)}
        assert await read_ids(world, held) == want, f"records for {sorted(held)}"
        # A row carries its own expression id, so a reader learns only the ids of rows it reads.
        visible = await world.visible_to(held)
        async with world.engine.begin() as conn:
            await open_generic(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(1))
            rows = await conn.execute(text(f"SELECT id, acl FROM {RECORDS_VIEW}"))
            got = {r[0]: r[1] for r in rows.all()}
        assert got == {w.id: w.acl for w in written.values() if w.id in want}
        assert set(got.values()) <= {v.expr_id for v in visible}
    assert mine["nobody"] not in await read_ids(world, HOLDINGS[-1])


async def test_chunks_follow_their_record(world: World) -> None:
    ids = {n: (await world.write(e, chunks=(n, n + " again"))).id for n, e in EXPRS.items()}
    by_record: defaultdict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        for chunk_id, record_id in (
            await conn.execute(text("SELECT id, record_id FROM data.chunks"))
        ).all():
            by_record[record_id].add(chunk_id)
    for held in HOLDINGS:
        got = await read_ids(world, held, CHUNKS_VIEW)
        want = {c for n, e in EXPRS.items() if reads(e, held) for c in by_record[ids[n]]}
        assert got == want, f"chunks for {sorted(held)}"


async def test_no_context_reads_nothing_and_the_reader_holds_no_table(world: World) -> None:
    await world.write(EXPRS["public"])
    async with world.engine.begin() as conn:
        await open_generic(conn, tenant_id=world.tenant_id, visible=[], epochs=Epochs(1))
        assert (await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))).scalar() == 0
    async with world.engine.connect() as conn:
        await conn.execute(text(f'SET ROLE "{reader_role()}"'))
        assert (await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))).scalar() == 0
        await conn.rollback()
    with pytest.raises(ProgrammingError, match="permission denied"):
        async with world.engine.begin() as conn:
            await open_generic(conn, tenant_id=world.tenant_id, visible=[], epochs=Epochs(1))
            await conn.execute(text("SELECT count(*) FROM data.records"))


async def test_a_context_for_another_workspace_reads_nothing(
    world: World, app: AsyncEngine
) -> None:
    await world.write(EXPRS["public"])
    visible = await world.visible_to(set())
    other = await world.other_workspace()
    async with app.begin() as conn:
        await open_generic(conn, tenant_id=other, visible=visible, epochs=Epochs(1))
        assert (await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))).scalar() == 0


async def test_a_source_that_is_not_published_hides_its_records(world: World) -> None:
    shadow = await world.add_source("shadow")
    kept = await world.write(EXPRS["public"])
    hidden = await world.write(EXPRS["public"], source_id=shadow, title="shadow")
    got = await read_ids(world, set())
    assert kept.id in got and hidden.id not in got, "a shadow source's record is unreadable"


#: How a context may name an expression with a source other than the one the store holds it
#: under: the true one is shadow or disabled, or the named one is of another workspace, does
#: not exist, or is another published source of the workspace.
NAMED_WRONGLY = ("shadow", "disabled", "another workspace", "missing", "another published")


@pytest.mark.parametrize("wrong", NAMED_WRONGLY)
async def test_a_context_names_each_expression_with_the_source_that_holds_it(
    world: World, wrong: str
) -> None:
    """The store takes an expression's source from its own rows, not from the context: an
    expression named beside a source that does not hold it reads nothing, so the records of a
    shadow or disabled source stay hidden whatever source the context names for them."""
    kept = await world.write(EXPRS["public"])
    holder = await world.add_source("shadow" if wrong == "shadow" else "published")
    hidden = await world.write(EXPRS["public"], source_id=holder, title="hidden")
    if wrong == "disabled":
        async with world.engine.begin() as conn:
            await scope(conn, world.tenant_id)
            await conn.execute(
                text("UPDATE data.sources SET status = 'disabled' WHERE id = :s"), {"s": holder}
            )
    named = world.source_id
    if wrong == "another workspace":
        other = World(world.engine, world.owner, await world.other_workspace(), named)
        named = await other.add_source()
    elif wrong == "missing":
        named = SourceId(uuid.uuid4())
    visible = [Visible(kept.acl, world.source_id), Visible(hidden.acl, named)]
    epoch = await _epoch(world)
    async with world.engine.begin() as conn:
        await open_generic(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(epoch))
        records = (await conn.execute(text(f"SELECT id FROM {RECORDS_VIEW}"))).scalars().all()
        chunks = (await conn.execute(text(f"SELECT record_id FROM {CHUNKS_VIEW}"))).scalars()
        assert set(records) == {kept.id}, wrong
        assert set(chunks.all()) == {kept.id}, wrong


async def test_the_context_is_good_for_one_transaction_only(world: World) -> None:
    await world.write(EXPRS["public"])
    visible = await world.visible_to(set())
    async with world.engine.connect() as conn:
        await open_generic(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(1))
        assert (await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))).scalar() == 1
        await conn.commit()
        await conn.execute(text(f'SET ROLE "{reader_role()}"'))
        assert (await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))).scalar() == 0
        await conn.rollback()


async def test_a_pooled_connection_serves_one_workspace_after_another(
    world: World, data_db: DataDb
) -> None:
    engine = data_db.engine(connections=1)
    try:
        other = World(engine, world.owner, await world.other_workspace(), SourceId(uuid.uuid4()))
        other = World(engine, world.owner, other.tenant_id, await other.add_source())
        a = (await world.write(EXPRS["public"])).id
        b = (await other.write(EXPRS["public"])).id
        for _ in range(2):  # the one connection reads A, then B, then A again
            for owner, mine, theirs in ((world, a, b), (other, b, a)):
                visible = await owner.visible_to(set())
                async with engine.begin() as conn:
                    await open_generic(
                        conn, tenant_id=owner.tenant_id, visible=visible, epochs=Epochs(1)
                    )
                    got = {
                        r[0]
                        for r in (await conn.execute(text(f"SELECT id FROM {RECORDS_VIEW}"))).all()
                    }
                assert mine in got and theirs not in got
    finally:
        await engine.dispose()


async def test_a_change_to_a_record_or_source_makes_an_open_context_stale(world: World) -> None:
    """Every change of who may read a record moves the workspace's content epoch, so a context
    worked out before it does not read: one built earlier, and a reader's transaction kept
    open across another connection's commit."""
    written = await world.write(EXPRS["public"])
    rid, public = written.id, written.acl
    renamed = (await world.write(EXPRS["public"], title="renamed")).id
    assert await _epoch(world) == 1
    stale = await _open(world)
    async with world.engine.connect() as reader:
        await open_generic(reader, tenant_id=world.tenant_id, visible=stale[0], epochs=Epochs(1))
        assert (await reader.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))).scalar() == 2
        # A writer moves a record to another list: contexts built before it must not read.
        async with world.engine.begin() as conn:
            alice = await intern(conn, world.tenant_id, world.source_id, AccessExpr.of([ALICE]))
            await conn.execute(
                text("UPDATE data.records SET acl = :a WHERE id = :i"), {"a": alice, "i": rid}
            )
        with pytest.raises(DBAPIError, match="stale read context"):
            await reader.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))
    assert await _epoch(world) == 2
    with pytest.raises(DBAPIError, match="stale read context"):
        await _read_with(world, stale)
    # The same, with the record's id changed in the same statement.
    stale = await _open(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text("UPDATE data.records SET id = :n, acl = :a WHERE id = :i"),
            {"n": uuid.uuid4(), "a": alice, "i": renamed},
        )
    with pytest.raises(DBAPIError, match="stale read context"):
        await _read_with(world, stale)
    # An expression's clauses rewritten in place: its id and every record's list stay.
    rid, bob = (await world.write(EXPRS["public"])).id, AccessExpr.of([BOB])
    stale = await _open(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text(
                "UPDATE data.access_exprs SET clauses = CAST(:c AS jsonb), key_hash = :k "
                "WHERE id = :e"
            ),
            {"c": bob.canonical_json(), "k": bob.key_hash(world.source_id), "e": public},
        )
    with pytest.raises(DBAPIError, match="stale read context"):
        await _read_with(world, stale)
    # An expression moved to another source takes its records with it, their list unchanged.
    moved_to = await world.add_source()
    stale = await _open(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text("UPDATE data.access_exprs SET source_id = :s WHERE id = :e"),
            {"s": moved_to, "e": public},
        )
    with pytest.raises(DBAPIError, match="stale read context"):
        await _read_with(world, stale)
    stale = await _open(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(text("DELETE FROM data.records WHERE id = :i"), {"i": rid})
    with pytest.raises(DBAPIError, match="stale read context"):
        await _read_with(world, stale)
    stale = await _open(world)
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text("UPDATE data.sources SET publication = 'retired' WHERE id = :s"),
            {"s": world.source_id},
        )
    with pytest.raises(StaleRead) as went:
        async with stale_reads():
            await _read_with(world, stale)
    assert went.value.code == "stale_context"


async def _epoch(world: World) -> int:
    async with world.engine.begin() as conn:
        return await content_epoch(conn, world.tenant_id)


async def _open(world: World) -> tuple[list[Visible], int]:
    return await world.visible_to(set()), await _epoch(world)


async def _read_with(world: World, built: tuple[Sequence[Visible], int]) -> None:
    visible, epoch = built
    async with world.engine.begin() as conn:
        await open_generic(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(epoch))
        await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))


async def _ids_read_with(world: World, built: tuple[Sequence[Visible], int]) -> set[uuid.UUID]:
    visible, epoch = built
    async with world.engine.begin() as conn:
        await open_generic(conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(epoch))
        return set((await conn.execute(text(f"SELECT id FROM {RECORDS_VIEW}"))).scalars().all())


async def _refused(world: World, sql: str, refusal: str, *, owner: bool = False) -> None:
    """The store's login tries ``sql`` in its workspace, or the tables' owner does, and is
    refused with the refusal the store means to give."""
    with pytest.raises(DBAPIError, match=refusal):
        async with (world.owner if owner else world.engine).begin() as conn:
            if not owner:
                await scope(conn, world.tenant_id)
            await conn.execute(text(sql), {"t": world.tenant_id} if ":t" in sql else {})


async def test_an_old_read_never_gets_an_expression_id_given_again_to_someone_else(
    world: World,
) -> None:
    """An expression's id restarted by a TRUNCATE would be given to a new list while a read
    worked out before still names it at the same epoch. The TRUNCATE is refused, so the
    new list gets a new id and the old read never sees what was written for it."""
    alices = (await world.write(EXPRS["alice"])).id
    before = await world.visible_to({ALICE}), await _epoch(world)
    await _refused(
        world, "TRUNCATE data.access_exprs RESTART IDENTITY CASCADE", "never truncated", owner=True
    )
    await world.write(AccessExpr.of([BOB]))
    assert await _ids_read_with(world, before) == {alices}


async def _hand_to(world: World, rid: uuid.UUID, holder: HolderKey) -> None:
    """Rewrite the clauses of the record's expression in place, to ``holder`` only."""
    expr = AccessExpr.of([holder])
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text(
                "UPDATE data.access_exprs SET clauses = CAST(:c AS jsonb), key_hash = :k "
                "WHERE id = (SELECT acl FROM data.records WHERE id = :r)"
            ),
            {"c": expr.canonical_json(), "k": expr.key_hash(world.source_id), "r": rid},
        )


async def test_an_old_read_never_matches_an_epoch_set_back(world: World) -> None:
    """A workspace's content epoch only goes up, so a read worked out before a change of who
    may read never matches it again: no TRUNCATE by the tables' owner, and no row the store's
    login starts below the first epoch, lowers or deletes, sets it back. Alice's read is
    worked out at the first epoch, Bob's at the second; the record then goes to Carol."""
    rid = (await world.write(EXPRS["alice"])).id
    alices = await world.visible_to({ALICE}), await _epoch(world)
    await _refused(
        world,
        "INSERT INTO data.workspace_content_epochs (tenant_id, content_epoch) VALUES (:t, 0)",
        "violates check constraint",
    )
    await _hand_to(world, rid, BOB)
    with pytest.raises(DBAPIError, match="stale read context"):
        await _ids_read_with(world, alices)
    bobs = await world.visible_to({BOB}), await _epoch(world)
    await _hand_to(world, rid, CAROL)
    await _refused(
        world, f"UPDATE data.workspace_content_epochs SET content_epoch = {bobs[1]}", "goes back"
    )
    await _refused(world, "DELETE FROM data.workspace_content_epochs", "permission denied")
    await _refused(world, "TRUNCATE data.workspace_content_epochs", "never truncated", owner=True)
    for before in (alices, bobs):
        with pytest.raises(DBAPIError, match="stale read context"):
            await _ids_read_with(world, before)


async def test_a_read_needs_read_committed(world: World) -> None:
    await world.write(EXPRS["public"])
    visible = await world.visible_to(set())
    with pytest.raises(DBAPIError, match="read committed"):
        async with world.engine.connect() as conn:
            conn = await conn.execution_options(isolation_level="REPEATABLE READ")
            async with conn.begin():
                await open_generic(
                    conn, tenant_id=world.tenant_id, visible=visible, epochs=Epochs(1)
                )
                await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))
