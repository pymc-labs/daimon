"""The change journal's table: who may read and write its rows, the states and columns its
checks allow, and the index that lets a change have one undo.

A row is the workspace's: the table's row rule shows and takes only the workspace a transaction
names, for the app's group alone, so the tables' owner reads none either. The app's group may
add and settle rows, never delete one, and no one truncates it. An undo's row is its claim: a
second claim of the same change waits for the first and is refused once it commits, in any
state but failed.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Mapping

import pytest
from daimon.core.audience import scope
from daimon.core.changes.journal import Entry, UndoOf, claim_undo, record
from daimon.core.ids import ChangeId, RecordId, TenantId
from daimon.testing.data_template import DataTemplate
from daimon.testing.data_world import DataDb, World
from daimon.testing.migrations import load_migration
from daimon.testing.sources.chat_world import NOW, person
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

JOURNAL = load_migration("change_journal")
TABLE: str = JOURNAL.TABLE
#: The store's groups, as `data_store` names them.
GROUPS: tuple[str, ...] = load_migration("data_store").GROUPS
#: Every right a role may hold on a table.
TABLE_RIGHTS = ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")
_COUNT = text(f"SELECT count(*) FROM {TABLE}")


class Seen(BaseModel):
    title: str


def entry(tenant_id: TenantId, *, undoes: ChangeId | None = None) -> Entry[BaseModel]:
    intent: BaseModel = UndoOf(undoes=undoes) if undoes else Seen(title="Kickoff")
    return Entry(
        tenant_id, "rename_server_history_day", "rename", RecordId(uuid.uuid4()), person("alice"),
        "none" if undoes else "restore", intent, NOW, undoes=undoes,
    )  # fmt: skip


async def a_change(engine: AsyncEngine, tenant_id: TenantId) -> ChangeId:
    """A confirmed change journaled in its own transaction."""
    async with engine.begin() as conn:
        return await record(
            conn, entry(tenant_id), state="confirmed", before=Seen(title="a"), after=Seen(title="b")
        )


async def test_the_journal_is_walled_by_workspace(world: World) -> None:
    """Another workspace, and a transaction that names none, read no row of this one's, and a
    row written for this workspace under another's name is refused."""
    mine = await a_change(world.engine, world.tenant_id)
    other = await world.other_workspace()
    async with world.engine.begin() as conn:
        assert (await conn.execute(_COUNT)).scalar() == 0, "no workspace named, no row"
        await scope(conn, other)
        assert (await conn.execute(_COUNT)).scalar() == 0
        settled = await conn.execute(
            text(f"UPDATE {TABLE} SET error = 'x' WHERE id = :i"), {"i": mine}
        )
        assert settled.rowcount == 0, "nor settles one"
    with pytest.raises(DBAPIError, match="row-level security"):
        async with world.engine.begin() as conn:
            await scope(conn, other)
            await conn.execute(
                text(
                    f"INSERT INTO {TABLE} (id, tenant_id, tool, op, target, maker, undo_how, "
                    "state, created_at) VALUES (gen_random_uuid(), :t, 'x', 'x', 'x', 'x', "
                    "'none', 'confirmed', now())"
                ),
                {"t": world.tenant_id},
            )
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        assert (await conn.execute(_COUNT)).scalar() == 1


async def test_only_the_apps_group_holds_rights_on_the_journal_and_none_to_delete(
    world: World, data_template: DataTemplate, data_db: DataDb
) -> None:
    """The app's group (and the login, through it) may read, add and settle rows; no role of
    the store's may delete, truncate, reference or trigger on them, and the read role a read
    context switches to holds nothing, so a read never sees the journal. The app's DELETE and
    TRUNCATE are refused, and the owner's TRUNCATE is refused with what to do instead."""
    await a_change(world.engine, world.tenant_id)
    p = data_template.prefix
    roles = (data_template.app_role, *(f"{p}{g}" for g in GROUPS))
    async with world.engine.connect() as conn:
        held = await conn.execute(
            text(
                "SELECT r.who, x.priv FROM unnest(CAST(:roles AS text[])) AS r(who), "
                "unnest(CAST(:rights AS text[])) AS x(priv) "
                "WHERE has_table_privilege(r.who, CAST(:table AS regclass), x.priv)"
            ),
            {"roles": list(roles), "rights": list(TABLE_RIGHTS), "table": TABLE},
        )
        got = {(who.removeprefix(p), priv) for who, priv in held.all()}
    may = {"SELECT", "INSERT", "UPDATE"}
    assert got == {(who, priv) for who in ("daimon_app_test", "daimon_app") for priv in may}
    for sql in (f"DELETE FROM {TABLE}", f"TRUNCATE {TABLE}"):
        with pytest.raises(DBAPIError, match="permission denied"):
            async with world.engine.begin() as conn:
                await scope(conn, world.tenant_id)
                await conn.execute(text(sql))
    owner = data_db.engine(data_template.migrate_role)
    refused = re.escape(f"{TABLE} is never truncated: its rows go only with their workspace")
    try:
        with pytest.raises(DBAPIError, match=refused):
            async with owner.begin() as conn:
                await conn.execute(text(f"TRUNCATE {TABLE}"))
    finally:
        await owner.dispose()


async def test_the_owner_reads_and_writes_no_journal_row(world: World, owner: AsyncEngine) -> None:
    await a_change(world.engine, world.tenant_id)
    async with owner.begin() as conn:
        await scope(conn, world.tenant_id)
        assert (await conn.execute(_COUNT)).scalar() == 0
    with pytest.raises(DBAPIError, match="row-level security"):
        async with owner.begin() as conn:
            await scope(conn, world.tenant_id)
            await record(conn, entry(world.tenant_id), state="confirmed", before=None, after=None)


async def _waiting(engine: AsyncEngine) -> None:
    """Until a transaction of this login's on this database waits for a lock. It returns as
    soon as one does; the ten seconds are only a loaded runner's bound. Each look is its own
    transaction: Postgres keeps one snapshot of ``pg_stat_activity`` per transaction, so a
    look inside one would never see a wait that began after the first."""
    waiting = text(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
        "AND usename = current_user AND wait_event_type = 'Lock'"
    )
    async with engine.connect() as conn:
        for _ in range(1000):
            waits = await conn.scalar(waiting)
            await conn.rollback()
            if waits:
                return
            await asyncio.sleep(0.01)
    raise AssertionError("no claim waited")


async def _claim(engine: AsyncEngine, tenant_id: TenantId, change: ChangeId) -> ChangeId | None:
    async with engine.begin() as conn:
        return await claim_undo(conn, entry(tenant_id, undoes=change), before=Seen(title="b"))


async def _hold(conn: AsyncConnection, tenant_id: TenantId, change: ChangeId, state: str) -> None:
    """An undo of ``change`` in ``state``, written in ``conn``'s open transaction."""
    await scope(conn, tenant_id)
    await conn.execute(
        text(
            f"INSERT INTO {TABLE} (id, tenant_id, tool, op, target, maker, undo_how, state, "
            "undoes, created_at) VALUES (gen_random_uuid(), :t, 'rename_server_history_day', "
            "'rename', 'x', 'x', 'none', :state, :u, now())"
        ),
        {"t": tenant_id, "state": state, "u": change},
    )


@pytest.mark.parametrize(
    ("first", "then", "second_claims"),
    [
        ("confirmed", "commit", False),
        ("confirmed", "rollback", True),
        ("failed", "commit", True),
    ],
    ids=["confirmed", "first-rolled-back", "first-failed"],
)
async def test_a_second_undo_of_a_change_waits_for_the_first_and_claims_only_if_it_did_not(
    world: World, first: str, then: str, second_claims: bool
) -> None:
    """Two undos of one change at once, in two real transactions: the second's claim waits for
    the first. It is refused once the first commits, and goes ahead when the first rolled back
    or failed."""
    change = await a_change(world.engine, world.tenant_id)
    async with world.engine.connect() as holder:
        await holder.begin()
        await _hold(holder, world.tenant_id, change, first)
        second = asyncio.create_task(_claim(world.engine, world.tenant_id, change))
        if first != "failed":
            await _waiting(world.engine)
        await (holder.commit() if then == "commit" else holder.rollback())
        claimed = await second
    assert (claimed is not None) is second_claims
    assert await _claim(world.engine, world.tenant_id, change) is None, "a third never claims"


_ROW = (
    f"INSERT INTO {TABLE} (id, tenant_id, tool, op, target, maker, undo_how, state, outside, "
    "settled_at, approval, approved_by, created_at) VALUES (gen_random_uuid(), :t, 'x', 'x', "
    "'x', 'x', :how, :state, CAST(:outside AS jsonb), :settled, :approval, :by, now())"
)
_OK: Mapping[str, object] = {
    "how": "restore", "state": "confirmed", "outside": None, "settled": None, "approval": None,
    "by": None,
}  # fmt: skip


@pytest.mark.parametrize(
    ("row", "allowed"),
    [
        ({}, True),
        ({"state": "intended", "outside": "{}"}, True),
        ({"state": "unknown", "outside": "{}"}, True),
        ({"outside": "{}", "settled": NOW}, True),
        ({"approval": uuid.uuid4(), "by": "x"}, True),
        ({"state": "done"}, False),
        ({"how": "later"}, False),
        ({"state": "intended"}, False),
        ({"outside": "{}"}, False),
        ({"state": "intended", "outside": "{}", "settled": NOW}, False),
        ({"approval": uuid.uuid4()}, False),
        ({"by": "x"}, False),
    ],
    ids=[
        "confirmed", "intended-outside", "unknown-outside", "settled-outside", "approved",
        "no-such-state", "no-such-undo", "intended-inside", "outside-unsettled",
        "open-but-settled", "approval-alone", "approver-alone",
    ],
)  # fmt: skip
async def test_the_journals_checks_allow_four_states_and_the_columns_they_need(
    world: World, row: Mapping[str, object], allowed: bool
) -> None:
    """The four states, an act outside Daimon that settles later and an approval, as the
    table's checks hold them. The application writes only confirmed and failed rows, with
    neither of the last two."""
    try:
        async with world.engine.begin() as conn:
            await scope(conn, world.tenant_id)
            await conn.execute(text(_ROW), {**_OK, **row, "t": world.tenant_id})
    except DBAPIError as refused:
        assert not allowed and "check constraint" in str(refused)
    else:
        assert allowed
