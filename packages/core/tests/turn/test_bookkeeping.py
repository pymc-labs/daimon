"""A turn's marker through its one write and one release, and orphan recovery, which keeps an
unconfirmed MA session out of reuse."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from daimon.core.stores.thread_sessions import (
    clear_active_turn_if_message_id,
    create_thread_session,
    get_live_thread_session,
    get_thread_session_by_id,
    mark_turn_active,
)
from daimon.core.turn.bookkeeping import (
    TurnMarker,
    orphan_scope,
    recover_orphan_marker,
    release_turn_marker,
    write_turn_marker,
)
from daimon.core.turn.running import RunningTurns
from daimon.testing.builders import new_thread_session
from daimon.testing.db_faults import connection_refused
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize("interrupt_succeeded", [False, True])
async def test_orphan_interrupt_controls_session_reuse(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    interrupt_succeeded: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await new_thread_session(
        db_session,
        tenant_id=tenant.id,
        thread_id="orphan-recovery",
        account_id=account.id,
        ma_session_id="sess_busy",
    )
    await mark_turn_active(
        db_session, id=row.id, active_turn_message_id="card-old", now=datetime.now(UTC)
    )
    await db_session.commit()
    row = (await get_thread_session_by_id(db_session, id=row.id)) or row
    interrupt = AsyncMock(return_value=interrupt_succeeded)

    assert await recover_orphan_marker(
        db_session_factory, row, clear=clear_active_turn_if_message_id, interrupt=interrupt
    )
    interrupt.assert_awaited_once_with(session_id="sess_busy")
    async with db_session_factory() as session:
        old = await get_thread_session_by_id(session, id=row.id)
        live = await get_live_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="orphan-recovery",
            account_id=account.id,
        )
    assert old is not None and old.active_turn_message_id is None
    if interrupt_succeeded:
        assert live is not None and live.id == row.id
    else:
        assert old.status == "dead"
        assert live is None, "the next preparation must create a fresh MA session"


async def test_moved_orphan_marker_leaves_new_owner_alone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await new_thread_session(
        db_session,
        tenant_id=tenant.id,
        thread_id="moved-orphan",
        account_id=account.id,
        ma_session_id="sess_live",
    )
    await mark_turn_active(
        db_session, id=row.id, active_turn_message_id="card-old", now=datetime.now(UTC)
    )
    await db_session.commit()
    stale = (await get_thread_session_by_id(db_session, id=row.id)) or row
    await mark_turn_active(
        db_session, id=row.id, active_turn_message_id="card-new", now=datetime.now(UTC)
    )
    await db_session.commit()
    interrupt = AsyncMock(return_value=False)

    assert not await recover_orphan_marker(
        db_session_factory, stale, clear=clear_active_turn_if_message_id, interrupt=interrupt
    )
    interrupt.assert_not_awaited()
    async with db_session_factory() as session:
        current = await get_thread_session_by_id(session, id=row.id)
    assert current is not None and current.status == "live"
    assert current.active_turn_message_id == "card-new"


async def test_failed_detach_rolls_back_marker_clear(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await new_thread_session(
        db_session,
        tenant_id=tenant.id,
        thread_id="rollback-orphan",
        account_id=account.id,
        ma_session_id="sess_busy",
    )
    await mark_turn_active(
        db_session, id=row.id, active_turn_message_id="card-old", now=datetime.now(UTC)
    )
    await db_session.commit()
    snapshot = (await get_thread_session_by_id(db_session, id=row.id)) or row

    async def fail_detach(_session: AsyncSession, *, id: object) -> None:
        raise RuntimeError("database detach failed")

    monkeypatch.setattr("daimon.core.turn.bookkeeping.mark_dead", fail_detach)
    with pytest.raises(RuntimeError, match="database detach failed"):
        await recover_orphan_marker(
            db_session_factory,
            snapshot,
            clear=clear_active_turn_if_message_id,
            interrupt=AsyncMock(return_value=False),
        )
    async with db_session_factory() as session:
        current = await get_thread_session_by_id(session, id=row.id)
    assert current is not None and current.status == "live"
    assert current.active_turn_message_id == "card-old", "the next sweep can retry"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams", "web"])
async def test_orphan_scope_names_the_sweep_and_needs_an_account(
    db_session: AsyncSession, platform: str
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id=f"scope-{platform}",
        account_id=account.id,
        ma_session_id="sess_scope",
    )
    scope = orphan_scope(row, platform=platform)
    assert scope is not None and scope.authorization_id == f"{platform}-orphan-sweep"
    assert scope.account_id == str(account.id) and scope.principal_id == "daimon"
    assert orphan_scope(row.model_copy(update={"account_id": None}), platform=platform) is None


async def _write(factory: async_sessionmaker[AsyncSession], marker: TurnMarker, id: UUID) -> None:
    now = datetime.now(UTC)
    await write_turn_marker(factory, marker, id, now=now, deadline=now + timedelta(minutes=45))


@pytest.mark.parametrize(
    "ends_first",
    [
        "earlier-writer",
        pytest.param(
            "later-writer",
            marks=pytest.mark.xfail(
                strict=True,
                raises=AssertionError,
                reason="one marker slot per record",
            ),
        ),
    ],
)
async def test_a_running_turns_record_names_a_marker_when_another_turn_there_ends(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    ends_first: str,
) -> None:
    """A Discord form and a mention may run on one record at once (`wizard_submit.py`)."""
    record = await make_thread_session(db_session, tenant=await make_tenant(db_session))
    await db_session.commit()
    earlier, later = TurnMarker("earlier-card"), TurnMarker("later-card")
    await _write(db_session_factory, earlier, record.id)
    await _write(db_session_factory, later, record.id)

    ended = earlier if ends_first == "earlier-writer" else later
    await release_turn_marker(db_session_factory, RunningTurns(), ended, turn_finished=False)

    async with db_session_factory() as session:
        after = await get_thread_session_by_id(session, id=record.id)
    if after is None:
        pytest.fail("the record is gone")
    assert after.active_turn_message_id is not None, "the other turn still runs there"


async def test_a_refused_connection_for_one_record_still_releases_the_other(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    records = [
        await make_thread_session(db_session, tenant=tenant, thread_id=f"refused-{n}")
        for n in range(2)
    ]
    await db_session.commit()
    marker = TurnMarker("card-1")
    for record in records:
        await _write(db_session_factory, marker, record.id)

    with connection_refused() as refused, pytest.raises(ConnectionRefusedError):
        await release_turn_marker(db_session_factory, RunningTurns(), marker, turn_finished=False)

    assert refused == ["connection"]
    async with db_session_factory() as session:
        after = [await get_thread_session_by_id(session, id=record.id) for record in records]
    assert sorted(str(row and row.active_turn_message_id) for row in after) == ["None", "card-1"]
