"""The read receipt a call of server history's read leaves, written with the read's rows in the
read's own transaction, and kept by main's login: retention and erasure.

On the store's database migrated through `receipt_accounts`, with the test world's directory and
one stored day each of alice's direct chat, team and general. The receipt's way through the
tool (refusals, a failed receipt, a cancelled call) is proven in
`packages/adapters/mcp/tests/test_demo_workspace_tool.py`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import timedelta

import pytest
from daimon.core._models import Tenant
from daimon.core.audience import AudienceContext, as_given, scope
from daimon.core.config import Settings
from daimon.core.directory import AskedFrom, build_audience
from daimon.core.ids import AccountId
from daimon.core.purge import (
    _purge_account_transaction,  # pyright: ignore[reportPrivateUsage]
    purge_account,
)
from daimon.core.retention import rules
from daimon.core.stores import workspace_file_revisions as revisions
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.privacy_session_deletes import lock_account
from daimon.data.read_tool import read_demo_records
from daimon.data.store import (
    RECORDS_VIEW,
    CallReceipt,
    ReceiptItem,
    StaleRead,
    commit_with_receipt,
    content_epoch,
    read_for,
    reader_role,
    write_read_receipt,
)
from daimon.testing.data_world import StoredItem, World, add_workspace, stored_receipts
from daimon.testing.factories import make_account
from daimon.testing.sources.chat_world import NOW, Publication, at, publish, publish_rooms, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

DM = WORLD.room("5000")
HOW = Publication(readers={DM: ("alice",)})


async def stored(world: World) -> MadeUpChat:
    """The world's directory with alice's direct chat, and a day stored in it, team and
    general, each saying ``said in <room>``."""
    chat = MadeUpChat()
    chat.add_room(DM, "alice-dm", kind="dm")
    for key in (DM, WORLD.team, WORLD.general):
        chat.say(key, at(5), "alice", f"said in {chat.room(key).name}")
    await publish(world, chat, HOW)
    await run(world, chat)
    return chat


async def alice_in_her_dm(world: World) -> AudienceContext:
    asked = AskedFrom("discord", WORLD.guild, "5000", None, WORLD.people["alice"].discord_id)
    audience = await build_audience(world.engine, world.tenant_id, asked, now=NOW, rebuild=as_given)
    assert audience is not None
    return audience


async def applied(owner: AsyncEngine, world: World, count: int) -> None:
    """``count`` revisions of the workspace file, each applied by main's login."""
    async with async_sessionmaker(owner).begin() as session:
        for revision in range(1, count + 1):
            new = revisions.NewRevision(
                tenant_id=world.tenant_id, revision=revision, parent=revision - 1 or None,
                body={}, groups={}, readers={}, people={}, digest=f"d{revision}",
                applied_by="test",
            )  # fmt: skip
            assert await revisions.add_revision(session, new)


async def as_owner(owner: AsyncEngine, sql: str, params: Mapping[str, object]) -> int:
    """One number, from ``sql`` run and committed by main's login."""
    async with owner.begin() as conn:
        return int((await conn.execute(text(sql), dict(params))).scalar_one())


@pytest.mark.parametrize(("file", "revision"), [("no file", None), ("two revisions", 2)])
async def test_a_receipt_after_the_rows_with_the_read_context_still_valid(
    world: World, owner: AsyncEngine, file: str, revision: int | None
) -> None:
    """A read and a search each leave one receipt in their own transaction: ``released``, the
    epoch and the directory generation the read was opened at, the workspace file's head
    revision it was decided under (none before the first apply), one item per record shown,
    in its order, with the expression that let alice read it. No title and no words. A read
    that shows nothing leaves ``nothing``, with no item. After the role is reset and the
    receipt written, the read role still reads in that transaction: the context holds."""
    await stored(world)
    await applied(owner, world, 0 if revision is None else revision)
    alice = await alice_in_her_dm(world)
    async with world.engine.connect() as conn:  # as the store's login, under its row rules
        epoch = await content_epoch(conn, world.tenant_id)
        rows = await conn.execute(text("SELECT id, acl FROM data.records"))
        acl: dict[uuid.UUID, int] = dict(rows.tuples().all())
    shown = {
        query: await read_demo_records(world.engine, alice, receipt=world.call(), query=query)
        for query in (None, "said in team", "nothing says this")
    }
    newest, searched, nothing = await stored_receipts(owner, world.tenant_id)
    for receipt, records in ((newest, shown[None]), (searched, shown["said in team"])):
        assert receipt.items == [
            StoredItem(ref=str(r.id), why="expression", expr_id=acl[r.id], label=None,
                       owner_account_id=None)
            for r in records
        ]  # fmt: skip
        assert (receipt.outcome, receipt.attempts) == ("released", 1), file
        assert receipt.file_revision == revision, file
        assert (receipt.content_epoch, receipt.directory_generation) == (epoch, alice.generation)
    assert len(newest.items) == 3 and len(searched.items) == 1
    assert (nothing.outcome, nothing.items) == ("nothing", [])
    assert "said in" not in repr([newest, searched]) and "team" not in repr([newest, searched])

    # Rolled back: never committed.
    async with world.engine.connect() as conn, read_for(conn, alice, clock=alice.use_time):
        await write_read_receipt(conn, world.call(), outcome="nothing")
        await conn.execute(text(f'SET LOCAL ROLE "{reader_role()}"'))
        again = await conn.execute(text(f"SELECT count(*) FROM {RECORDS_VIEW}"))
        assert again.scalar_one() == 3


async def test_the_store_login_cannot_change_or_delete_a_receipt(
    world: World, owner: AsyncEngine
) -> None:
    """The store's login inserts and reads receipts, and is refused any change, delete or
    TRUNCATE of either table. Main's login, which owns them, still holds the receipt."""
    await stored(world)
    await read_demo_records(world.engine, await alice_in_her_dm(world), receipt=world.call())
    async with world.engine.connect() as conn:
        for sql in (
            "UPDATE data.read_receipts SET account_id = NULL",
            "UPDATE data.read_receipt_items SET expr_id = NULL",
            "DELETE FROM data.read_receipts",
            "DELETE FROM data.read_receipt_items",
            "TRUNCATE data.read_receipts CASCADE",
            "TRUNCATE data.read_receipt_items",
        ):
            with pytest.raises(DBAPIError, match="permission denied"):
                async with conn.begin():
                    await scope(conn, world.tenant_id)
                    await conn.execute(text(sql))
    assert len(await stored_receipts(owner, world.tenant_id)) == 1


async def test_a_stale_attempt_leaves_no_receipt_and_the_retry_writes_one(
    world: World, owner: AsyncEngine
) -> None:
    """A read whose audience the directory moved past (ted now reads team) rolls back with
    its receipt; the same call's next attempt writes the call's one receipt, which counts
    both attempts."""
    chat = await stored(world)
    before = await alice_in_her_dm(world)
    readers = {**HOW.readers, WORLD.team: ("alice", "bob", "mara", "ted")}
    await publish_rooms(world, chat, replace(HOW, readers=readers))
    call = world.call()
    with pytest.raises(StaleRead):
        await read_demo_records(world.engine, before, receipt=call)
    assert await stored_receipts(owner, world.tenant_id) == [] and not call.written
    call.attempts = 2
    await read_demo_records(world.engine, await alice_in_her_dm(world), receipt=call)
    [receipt] = await stored_receipts(owner, world.tenant_id)
    assert (receipt.outcome, receipt.attempts, call.written) == ("released", 2, True)


async def test_cost_of_the_receipt_per_call(world: World) -> None:
    """The receipt adds three statements to a read that shows something (the role reset, the
    receipt, its items) and reads nothing back. Run with ``-s`` to see the counts."""
    await stored(world)
    alice = await alice_in_her_dm(world)
    ran: list[str] = []

    def count(_c: object, _cur: object, statement: str, *_: object) -> None:
        ran.append(statement)

    event.listen(world.engine.sync_engine, "before_cursor_execute", count)
    try:
        await read_demo_records(world.engine, alice, receipt=world.call())
    finally:
        event.remove(world.engine.sync_engine, "before_cursor_execute", count)
    # The receipt starts at its own role reset, the last: the read's release resets it first.
    receipt = ran[len(ran) - 1 - ran[::-1].index("RESET ROLE") :]
    print(f"\nread: {len(ran) - len(receipt)} statements; its receipt: {len(receipt)}")
    assert len(receipt) == 3 and not any(s.lstrip().upper().startswith("SELECT") for s in receipt)


async def test_erasing_a_person_clears_them_from_every_receipt(
    world: World, owner: AsyncEngine
) -> None:
    """alice asked once, and an item she owns was released to bob. Erasing alice clears her
    account from her receipt and from bob's item, which keeps why it was readable; bob's own
    receipt still names him."""
    main = async_sessionmaker(owner, expire_on_commit=False)
    async with main.begin() as session:
        tenant = TenantRow.model_validate(await session.get(Tenant, world.tenant_id))
        alice = AccountId((await make_account(session, tenant=tenant)).id)
        bob = AccountId((await make_account(session, tenant=tenant)).id)
    for asker, items in (
        (alice, ()),
        (bob, (ReceiptItem("n-1", "owner", owner_account_id=alice),)),
    ):
        call = world.call()
        call.account_id = asker
        async with world.engine.connect() as conn:
            await scope(conn, world.tenant_id)
            await write_read_receipt(conn, call, outcome="released", items=items)
            await commit_with_receipt(conn, call)
    await purge_account(sm=main, account_id=alice)
    hers, his = await stored_receipts(owner, world.tenant_id)
    assert hers.account_id is None
    assert his.account_id == bob
    assert his.items == [
        StoredItem(ref="n-1", why="owner", expr_id=None, label=None, owner_account_id=None)
    ]


async def test_retention_removes_receipts_older_than_the_security_audits_days(
    world: World, owner: AsyncEngine
) -> None:
    """The security audit's retention rule removes a receipt older than its days, with its
    items, as main's login, and keeps a newer one."""
    await stored(world)
    alice = await alice_in_her_dm(world)
    for _ in range(2):
        await read_demo_records(world.engine, alice, receipt=world.call())
    settings = Settings.model_validate({"database": {"url": "postgresql+asyncpg://u:p@h/d"}})
    days = settings.retention.security_audit_days
    old = await as_owner(
        owner,
        "UPDATE data.read_receipts SET created_at = :at WHERE id = (SELECT id FROM "
        "data.read_receipts WHERE tenant_id = :t ORDER BY created_at LIMIT 1) RETURNING 1",
        {"at": NOW - timedelta(days=days, seconds=1), "t": world.tenant_id},
    )
    assert old == 1
    [security] = [run for name, _, run, _ in rules(settings) if name == "security_audit"]
    await security(async_sessionmaker(owner), settings, NOW)
    [kept] = await stored_receipts(owner, world.tenant_id)
    left = await as_owner(
        owner, "SELECT count(*) FROM data.read_receipt_items WHERE tenant_id = :t",
        {"t": world.tenant_id},
    )  # fmt: skip
    assert left == len(kept.items), "the old receipt's items went with it"


#: The advisory locks waited for, and those held, by each backend but the asker's own.
_WAITING = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
_HELD_BY = (
    "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
    "WHERE l.locktype = 'advisory' AND l.granted AND a.application_name = :app"
)


async def _until(check: Callable[[], Awaitable[bool]]) -> None:
    """Until ``check`` holds: a state the test waits for, never a timeout it waits out."""
    async with asyncio.timeout(5):
        while not await check():
            await asyncio.sleep(0.01)


async def _someone_waits(owner: AsyncEngine) -> None:
    async def waits() -> bool:
        async with owner.connect() as conn:
            return bool((await conn.execute(text(_WAITING))).scalar())

    await _until(waits)


async def _people(owner: AsyncEngine, world: World, n: int) -> list[AccountId]:
    async with async_sessionmaker(owner, expire_on_commit=False).begin() as session:
        tenant = TenantRow.model_validate(await session.get(Tenant, world.tenant_id))
        return [AccountId((await make_account(session, tenant=tenant)).id) for _ in range(n)]


def _call(world: World, asker: AccountId) -> CallReceipt:
    call = world.call()
    call.account_id = asker
    return call


async def _receipt(
    world: World, call: CallReceipt, items: Sequence[ReceiptItem], app: str = "receipt"
) -> None:
    """``call``'s receipt and ``items``, written and committed as a read writes them."""
    async with world.engine.connect() as conn:
        await conn.execute(text("SELECT set_config('application_name', :a, false)"), {"a": app})
        await scope(conn, world.tenant_id)
        await write_read_receipt(conn, call, outcome="released", items=items)
        await commit_with_receipt(conn, call)


async def test_a_receipt_written_while_its_accounts_purge_runs_keeps_no_id(
    world: World, owner: AsyncEngine
) -> None:
    """alice's purge has taken her lock and cleared her receipts, and has not committed.
    A read's receipt naming her, as the asker and as an item's owner, waits for it; once the
    purge commits, the receipt is written without her id, in either column: the check that
    she still exists runs after the wait, so it sees the purge's commit."""
    alice, bob = await _people(owner, world, 2)
    items = [ReceiptItem("n-1", "owner", owner_account_id=alice)]
    async with AsyncSession(owner, expire_on_commit=False) as purge, purge.begin():
        await _purge_account_transaction(purge, account_id=alice)
        hers = asyncio.create_task(_receipt(world, _call(world, alice), items))
        await _someone_waits(owner)
        assert not hers.done()
    await hers
    await _receipt(world, _call(world, bob), [])
    stored = await stored_receipts(owner, world.tenant_id)
    assert [(r.account_id, [i.owner_account_id for i in r.items]) for r in stored] == [
        (None, [None]),
        (bob, []),
    ]


async def test_a_purge_waits_for_a_receipt_written_first_and_then_clears_it(
    world: World, owner: AsyncEngine
) -> None:
    """A read's receipt naming alice is written and not yet committed when her purge starts:
    the purge cannot commit between the receipt's insert and its commit, since it waits for
    her lock, which the receipt holds until its transaction ends; then it clears what the
    receipt committed, in both columns."""
    [alice] = await _people(owner, world, 1)
    call = _call(world, alice)
    async with world.engine.connect() as conn:
        await scope(conn, world.tenant_id)
        await write_read_receipt(
            conn, call, outcome="released",
            items=[ReceiptItem("n-1", "owner", owner_account_id=alice)],
        )  # fmt: skip
        purge = asyncio.create_task(purge_account(sm=async_sessionmaker(owner), account_id=alice))
        await _someone_waits(owner)
        assert not purge.done()
        await commit_with_receipt(conn, call)
    await purge
    [stored] = await stored_receipts(owner, world.tenant_id)
    assert (stored.account_id, [i.owner_account_id for i in stored.items]) == (None, [None])


async def test_a_receipt_keeps_no_id_of_an_account_of_another_workspace(
    world: World, owner: AsyncEngine
) -> None:
    """A receipt naming, as the asker and as an item's owner, an account that exists only in
    another workspace keeps neither id: a receipt holds ids of its own workspace's accounts
    alone, so what it stores says nothing about any other workspace."""
    elsewhere = await add_workspace(owner)
    async with async_sessionmaker(owner, expire_on_commit=False).begin() as session:
        tenant = TenantRow.model_validate(await session.get(Tenant, elsewhere))
        stranger = AccountId((await make_account(session, tenant=tenant)).id)
    items = [ReceiptItem("n-1", "owner", owner_account_id=stranger)]
    await _receipt(world, _call(world, stranger), items)
    [stored] = await stored_receipts(owner, world.tenant_id)
    assert (stored.account_id, [i.owner_account_id for i in stored.items]) == (None, [None])


async def test_a_receipt_holds_its_accounts_in_the_order_of_their_ids(
    world: World, owner: AsyncEngine
) -> None:
    """A receipt names two people, the asker with the greater id. While another transaction
    holds the lesser one's lock, as `lock_people` holds several in the order of their ids, the
    receipt waits for it holding neither: it takes them in that order, the asker's after, so
    it never holds one of them while waiting for another that a holder of both takes first."""
    low, high = sorted(await _people(owner, world, 2))
    items = [ReceiptItem("n-1", "owner", owner_account_id=low)]
    async with AsyncSession(owner) as holder, holder.begin():
        await lock_account(holder, account_id=low)
        written = asyncio.create_task(_receipt(world, _call(world, high), items, "ordered"))
        await _someone_waits(owner)
        async with owner.connect() as conn:
            held = (await conn.execute(text(_HELD_BY), {"app": "ordered"})).scalar()
        assert held == 0, "the asker's lock was taken before the lesser id's"
    await written
