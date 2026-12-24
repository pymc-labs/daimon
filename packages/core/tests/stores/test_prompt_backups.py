"""The rewording step's backups: a run recorded once in order, each change's progress, the
latest run, dropping a run, and erasure of a person's own text."""

from __future__ import annotations

import uuid

from daimon.core.stores import prompt_backups as store
from daimon.core.stores.prompt_backups import Rewrite
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession


async def test_a_run_is_recorded_once_in_order_and_keeps_each_changes_progress(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    run = uuid.uuid4()
    plan = [
        Rewrite("routine r1", "use old_tool", "use new_tool"),
        Rewrite("personal memory m1", "old_tool works", "new_tool works", ana.id),
    ]
    assert await store.record_run(db_session, tenant_id=tenant.id, run_id=run, rewrites=plan) == 2
    t = tenant.id
    assert await store.mark(
        db_session,
        tenant_id=t,
        run_id=run,
        place="routine r1",
        status="written",
        undo_facts={"revision": [1, 2]},
    )
    again = await store.record_run(db_session, tenant_id=t, run_id=run, rewrites=plan)
    assert again == 0, "a second record adds nothing"
    assert not await store.mark(
        db_session, tenant_id=t, run_id=run, place="routine r9", status="written"
    )

    loaded = await store.load_run(db_session, tenant_id=t, run_id=run)
    assert [(r.place, r.status, dict(r.undo_facts)) for r in loaded] == [
        ("routine r1", "written", {"revision": [1, 2]}),
        ("personal memory m1", "planned", {}),
    ]
    assert loaded[1].owner_account_id == ana.id
    other = await make_tenant(db_session)
    assert await store.load_run(db_session, tenant_id=other.id, run_id=run) == [], "per workspace"
    assert await store.latest_run(db_session, tenant_id=other.id) is None

    assert await store.mark(
        db_session, tenant_id=t, run_id=run, place="routine r1", status="planned"
    ), "the recorded place was marked planned"
    loaded = await store.load_run(db_session, tenant_id=t, run_id=run)
    assert loaded[0].status == "planned", "the journal retained the planned status"
    assert await store.mark(
        db_session, tenant_id=t, run_id=run, place="routine r1", status="undone"
    ), "the recorded place was marked undone"
    await db_session.commit()
    loaded = await store.load_run(db_session, tenant_id=t, run_id=run)
    assert loaded[0].status == "undone", "the journal retained the undone status"


async def test_the_latest_run_is_found_and_a_dropped_run_is_gone(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    first, second = uuid.uuid4(), uuid.uuid4()
    for run in (first, second):
        await store.record_run(
            db_session, tenant_id=tenant.id, run_id=run, rewrites=[Rewrite("agent a", "x", "y")]
        )
    assert await store.latest_run(db_session, tenant_id=tenant.id) == second
    assert await store.delete_run(db_session, tenant_id=tenant.id, run_id=second) == 1
    assert await store.latest_run(db_session, tenant_id=tenant.id) == first


async def test_erasure_removes_only_the_persons_own_text(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    ben = await make_account(db_session, tenant=tenant)
    run = uuid.uuid4()
    await store.record_run(
        db_session,
        tenant_id=tenant.id,
        run_id=run,
        rewrites=[
            Rewrite("agent a", "x", "y"),
            Rewrite("personal memory a1", "x", "y", ana.id),
            Rewrite("personal memory b1", "x", "y", ben.id),
        ],
    )
    assert await store.count_for_account(db_session, account_id=ana.id) == 1
    assert await store.erase_for_account(db_session, account_id=ana.id) == 1
    assert await store.count_for_account(db_session, account_id=ana.id) == 0
    left = await store.load_run(db_session, tenant_id=tenant.id, run_id=run)
    assert [r.place for r in left] == ["agent a", "personal memory b1"]
