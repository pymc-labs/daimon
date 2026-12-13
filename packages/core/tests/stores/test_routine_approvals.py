"""A routine's approvals: one live per routine and tool, even under concurrent approvals,
superseded by a new revision, replaced after its approver is gone, carried by the rewording
step, pinned to one vendor account, imported once, gone with the routine, and cleared of the
person at erasure."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime

from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import prompt_backups, routines
from daimon.core.stores import routine_approvals as store
from daimon.core.stores.prompt_backups import Rewrite
from daimon.core.stores.routine_approvals import RoutineApproval
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
)
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

TOOL = "hubspot_create_note"


async def _approve(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    revision: str,
    *,
    tool: str = TOOL,
    by: uuid.UUID | None = None,
    imported_from: str | None = None,
    approved_at: datetime | None = None,
) -> RoutineApproval | None:
    return await store.approve(
        session,
        tenant_id=tenant_id,
        routine_id=routine_id,
        tool=tool,
        routine_revision=revision,
        approved_by_account_id=by,
        imported_from=imported_from,
        approved_at=approved_at,
    )


async def _live(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    revision: str,
    *,
    tool: str = TOOL,
) -> RoutineApproval | None:
    return await store.live_approval(
        session, tenant_id=tenant_id, routine_id=routine_id, tool=tool, routine_revision=revision
    )


async def test_an_approval_holds_at_its_revision_only_and_a_new_one_supersedes_it(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    routine = await make_routine(db_session, tenant=tenant)
    t, r = tenant.id, routine.id

    first = await _approve(db_session, t, r, "rev-1", by=admin.id)
    assert first is not None and first.approved_by_account_id == admin.id
    assert await _live(db_session, t, r, "rev-1") == first
    assert await _live(db_session, t, r, "rev-2") is None
    assert await _live(db_session, t, r, "rev-1", tool="hubspot_create_deal") is None, "per tool"
    other = await make_tenant(db_session)
    assert await _live(db_session, other.id, r, "rev-1") is None, "per workspace"
    assert await _approve(db_session, t, r, "rev-1", by=admin.id) is None, "already approved"

    second = await _approve(db_session, t, r, "rev-2", by=admin.id)
    assert second is not None
    assert await _live(db_session, t, r, "rev-1") is None
    assert await _live(db_session, t, r, "rev-2") == second

    removed = await store.remove(db_session, tenant_id=t, routine_id=r, removed_by_account_id=None)
    assert removed == 1
    assert await _live(db_session, t, r, "rev-2") is None


async def test_the_rewording_step_carries_approvals_to_the_new_revision_and_back(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    routine = await make_routine(db_session, tenant=tenant)
    t, r = tenant.id, routine.id
    tools = (TOOL, "notion_create_page")
    for tool in tools:
        await _approve(db_session, t, r, "old", tool=tool, by=admin.id)

    async def move(old: str, new: str, ids: list[uuid.UUID] | None = None) -> list[uuid.UUID]:
        return await store.move_revision(
            db_session, tenant_id=t, routine_id=r, old_revision=old, new_revision=new, ids=ids
        )

    moved = await move("old", "new")
    assert len(moved) == 2
    for tool in tools:
        assert await _live(db_session, t, r, "new", tool=tool)
        assert not await _live(db_session, t, r, "old", tool=tool)
    assert await move("new", "old") == moved
    for tool in tools:
        assert await _live(db_session, t, r, "old", tool=tool)

    # With ids, only those still live at the revision move: not a later approval of another
    # tool, and not one withdrawn since.
    first = await move("old", "new")
    later = await _approve(db_session, t, r, "new", tool="hubspot_update", by=admin.id)
    assert later is not None
    await store.remove(
        db_session, tenant_id=t, routine_id=r, tool=tools[1], removed_by_account_id=admin.id
    )
    kept = await _live(db_session, t, r, "new", tool=TOOL)
    assert kept is not None
    still = await store.live_at(db_session, tenant_id=t, routine_id=r, revision="new", ids=first)
    assert still == [kept.id]
    assert await store.pin_vendor_account(
        db_session, tenant_id=t, approval_id=kept.id, vendor_account="team@example.com"
    )
    assert await move("new", "old", first) == still
    back = await _live(db_session, t, r, "old", tool=TOOL)
    assert back is not None
    assert (back.id, back.vendor_account, back.approved_by_account_id) == (
        kept.id, "team@example.com", admin.id,
    ), "the same approval, its vendor account and approver kept"  # fmt: skip
    assert await _live(db_session, t, r, "new", tool="hubspot_update"), "not moved: not ours"
    assert not await _live(db_session, t, r, "old", tool=tools[1]), "withdrawn stays withdrawn"


async def test_an_approval_acts_as_the_first_vendor_account_only(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    routine = await make_routine(db_session, tenant=tenant)
    approval = await _approve(db_session, tenant.id, routine.id, "rev")
    assert approval is not None

    async def pin(tenant_id: uuid.UUID, account: str) -> bool:
        return await store.pin_vendor_account(
            db_session, tenant_id=tenant_id, approval_id=approval.id, vendor_account=account
        )

    assert await pin(tenant.id, "team@example.com")
    assert await pin(tenant.id, "team@example.com")
    assert not await pin(tenant.id, "me@example.com")
    other = await make_tenant(db_session)
    assert not await pin(other.id, "team@example.com"), "per workspace"


async def test_an_import_runs_once_even_after_its_approval_is_withdrawn(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    routine = await make_routine(db_session, tenant=tenant)
    then = datetime(2026, 11, 2, tzinfo=UTC)
    made = await _approve(
        db_session, tenant.id, routine.id, "rev", imported_from="old-7", approved_at=then
    )
    assert made is not None and made.approved_at == then
    await store.remove(
        db_session, tenant_id=tenant.id, routine_id=routine.id, removed_by_account_id=None
    )
    again = await _approve(
        db_session, tenant.id, routine.id, "rev", imported_from="old-7", approved_at=then
    )
    assert again is None


async def test_approvals_go_with_the_routine_and_erasure_keeps_them_without_the_person(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    kept = await make_routine(db_session, tenant=tenant)
    gone = await make_routine(db_session, tenant=tenant)
    for routine in (kept, gone):
        await _approve(db_session, tenant.id, routine.id, "rev-1", by=ana.id)
    # Ben approves the next revision: Ana's approval is withdrawn by him.
    await _approve(db_session, tenant.id, kept.id, "rev-2", by=ben.id)
    await routines.delete_routine(db_session, gone.id, tenant_id=tenant.id)
    count = "SELECT count(*) FROM routine_tool_approvals WHERE routine_id = :r"
    assert await db_session.scalar(text(count), {"r": gone.id}) == 0

    assert await store.count_for_account(db_session, account_id=ana.id) == 1
    assert await store.count_for_account(db_session, account_id=ben.id) == 2
    assert await store.erase_for_account(db_session, account_id=ben.id) == 2
    assert await store.count_for_account(db_session, account_id=ben.id) == 0
    rows = await db_session.execute(
        text(
            "SELECT routine_revision, approved_by_account_id, removed_by_account_id,"
            " removed_at IS NULL FROM routine_tool_approvals WHERE routine_id = :r"
            " ORDER BY routine_revision"
        ),
        {"r": kept.id},
    )
    assert [tuple(r) for r in rows] == [("rev-1", ana.id, None, False), ("rev-2", None, None, True)]
    assert await store.erase_for_account(db_session, account_id=uuid.uuid4()) == 0
    assert await _live(db_session, tenant.id, kept.id, "rev-2") is None, (
        "no approver: no longer counts"
    )


async def test_purging_an_account_counts_and_clears_its_approval_marks_and_own_backups(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="730000000000000011", tenant=tenant, account=ana
    )
    ben = await make_account(db_session, tenant=tenant)
    routine = await make_routine(db_session, tenant=tenant)
    await _approve(db_session, tenant.id, routine.id, "rev-1", by=ana.id)
    await _approve(db_session, tenant.id, routine.id, "rev-2", by=ben.id)
    await _approve(db_session, tenant.id, routine.id, "rev-1", tool="dub_create_link", by=ana.id)
    run = uuid.uuid4()
    await prompt_backups.record_run(
        db_session,
        tenant_id=tenant.id,
        run_id=run,
        rewrites=[
            Rewrite("agent a", "x", "y"),
            Rewrite("personal memory a1", "x", "y", ana.id),
            Rewrite("personal memory b1", "x", "y", ben.id),
        ],
    )
    await db_session.flush()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (await purge_account(sm=db_session_factory, account_id=ana.id)).db
    assert (preview.routine_tool_approvals.count, preview.prompt_rewrite_backups.count) == (2, 1)
    assert (report.routine_tool_approvals, report.prompt_rewrite_backups) == (2, 1)
    assert await store.count_for_account(db_session, account_id=ana.id) == 0
    assert await _live(db_session, tenant.id, routine.id, "rev-2") is not None, "Ben's stays"
    assert await _live(db_session, tenant.id, routine.id, "rev-1", tool="dub_create_link") is None
    left = await prompt_backups.load_run(db_session, tenant_id=tenant.id, run_id=run)
    assert [r.place for r in left] == ["agent a", "personal memory b1"]


async def _rows(session: AsyncSession, routine_id: uuid.UUID) -> set[tuple[object, ...]]:
    """(revision, approver, import receipt, live) of each of the routine's rows."""
    rows = await session.execute(
        text(
            "SELECT routine_revision, approved_by_account_id, imported_from, removed_at IS NULL"
            " FROM routine_tool_approvals WHERE routine_id = :r"
        ),
        {"r": routine_id},
    )
    return {tuple(r) for r in rows}


async def test_concurrent_approvals_of_one_routine_leave_one_live(
    db_committing_engine: AsyncEngine,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        admin = await make_account(db, tenant=tenant)
        routine = await make_routine(db, tenant=tenant)
    waiter: list[int] = []

    async def second() -> RoutineApproval | None:
        async with sessions.begin() as db:
            waiter.append(await db.scalar(select(func.pg_backend_pid())) or 0)
            return await _approve(db, tenant.id, routine.id, "rev-2", by=admin.id)

    task: asyncio.Task[RoutineApproval | None] | None = None
    try:
        async with asyncio.timeout(10):
            async with sessions.begin() as first:
                assert await _approve(first, tenant.id, routine.id, "rev-1", by=admin.id)
                task = asyncio.create_task(second())
                async with sessions() as probe:
                    # Returns as soon as the second approval waits on the routine's lock.
                    while not waiter or not await probe.scalar(
                        select(func.cardinality(func.pg_blocking_pids(waiter[0])))
                    ):
                        await asyncio.sleep(0.01)
            assert await task is not None
    finally:
        if task is not None and not task.done():
            task.cancel()
    async with sessions() as db:
        assert await _rows(db, routine.id) == {
            ("rev-1", admin.id, None, False),
            ("rev-2", admin.id, None, True),
        }


async def test_an_admin_can_approve_again_once_the_approver_is_gone(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    erased = await make_routine(db_session, tenant=tenant)
    unmatched = await make_routine(db_session, tenant=tenant)
    await _approve(db_session, tenant.id, erased.id, "rev", by=ana.id)
    await store.erase_for_account(db_session, account_id=ana.id)
    await _approve(db_session, tenant.id, unmatched.id, "rev", imported_from="src-1")
    for routine in (erased, unmatched):
        assert await _live(db_session, tenant.id, routine.id, "rev") is None
        again = await _approve(db_session, tenant.id, routine.id, "rev", by=ben.id)
        assert again is not None and await _live(db_session, tenant.id, routine.id, "rev") == again
    assert await _rows(db_session, unmatched.id) == {
        ("rev", None, "src-1", False),
        ("rev", ben.id, None, True),
    }, "the import's receipt stays on the row it replaced"
    assert await _approve(db_session, tenant.id, unmatched.id, "rev", imported_from="src-1") is None


async def test_an_import_meeting_an_approval_leaves_its_receipt_so_a_withdrawal_holds(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    routine = await make_routine(db_session, tenant=tenant)
    t, r = tenant.id, routine.id
    assert await _approve(db_session, t, r, "rev", by=admin.id)
    assert await _approve(db_session, t, r, "rev", by=admin.id, imported_from="src-1") is None
    assert await _approve(db_session, t, r, "rev", by=admin.id, imported_from="src-2") is None
    assert await _rows(db_session, r) == {
        ("rev", admin.id, "src-1", True),
        ("rev", admin.id, "src-2", False),
    }, "the second receipt is kept on a row withdrawn at once"
    await store.remove(db_session, tenant_id=t, routine_id=r, removed_by_account_id=admin.id)
    for receipt in ("src-1", "src-2"):
        assert await _approve(db_session, t, r, "rev", by=admin.id, imported_from=receipt) is None
    assert await _live(db_session, t, r, "rev") is None, "the withdrawal holds"


async def test_an_import_at_another_revision_leaves_a_persons_approval(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    routine = await make_routine(db_session, tenant=tenant)
    t, r = tenant.id, routine.id
    given = await _approve(db_session, t, r, "rev-b", by=admin.id)
    assert given is not None
    assert await _approve(db_session, t, r, "rev-a", by=admin.id, imported_from="src-1") is None
    assert await _live(db_session, t, r, "rev-b") == given
    assert await _live(db_session, t, r, "rev-a") is None
    assert await _approve(db_session, t, r, "rev-a", by=admin.id, imported_from="src-1") is None
    assert await _rows(db_session, r) == {
        ("rev-b", admin.id, None, True),
        ("rev-a", admin.id, "src-1", False),
    }, "the receipt is kept on a row withdrawn at once"
