"""Eval spend reaches the run's workspace: each amount once, late ones too, partial spend on a
stop, and no item starts once the workspace's credits are used up."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from daimon.core._models import UsageEvent
from daimon.core.evals import billing
from daimon.core.evals.access import Subject
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID, eval_tenant, item_channel
from daimon.core.evals.format import Run
from daimon.core.evals.runner.item import ItemDeps, TurnRequest
from daimon.core.evals.runner.worker import run_next
from daimon.core.evals.runs import RunService
from daimon.core.evals.world.dispatch import FakeWorld
from daimon.core.stores import eval_runs, tenant_ledger, tenants, usage_events
from daimon.testing.factories import make_ledger_entry, make_usage_event
from mux.testing.fake_model_server import FakeModelServer
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .test_runner import ModelTurns, _start


async def _debit(sessions: async_sessionmaker[AsyncSession], item_id: uuid.UUID, key: str) -> None:
    async with sessions.begin() as session:
        await tenant_ledger.insert_entry(
            session, tenant_id=EVAL_TENANT_ID, delta_usd=Decimal("-0.25"), reason="turn_debit",
            idempotency_key=key, channel_id=item_channel(item_id),
        )  # fmt: skip


async def _rows(session: AsyncSession, tenant_id: uuid.UUID) -> dict[str, Decimal]:
    rows = await tenant_ledger.list_for_tenant(session, tenant_id=tenant_id)
    return {r.idempotency_key: r.delta_usd for r in rows if r.reason != "topup"}


async def test_bill_item_when_run_twice_then_each_debit_lands_once_and_late_ones_are_caught(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    _, alex, _, _ = await _start(db_session, db_session_factory, repeats=1)
    await eval_tenant(db_session_factory)
    async with db_session_factory.begin() as session:
        now = datetime.now(UTC)
        item = await eval_runs.claim_item(session, now=now, stale_before=now)
    assert item is not None
    eval_row = await tenants.get_tenant(db_session, EVAL_TENANT_ID)
    assert eval_row is not None
    # A session no list names (a recovered or retried turn's) is billed by its channel.
    used = await make_usage_event(db_session, tenant=eval_row, platform_user_id=None,
                                  managed_session_id="recovered", channel_id=item_channel(item.id))  # fmt: skip
    await _debit(db_session_factory, item.id, "turn:1")
    await billing.bill_item(db_session_factory, item.id)
    await billing.bill_item(db_session_factory, item.id)
    assert await _rows(db_session, alex.tenant_id) == {"eval:turn:1": Decimal("-0.25")}
    # A late revision: an adjusting debit and more tokens, after the item settled.
    await _debit(db_session_factory, item.id, "adjust:turn:1")
    await db_session.execute(
        update(UsageEvent).where(UsageEvent.id == used.id).values(output_tokens=500)
    )
    await billing.bill_unsettled(db_session_factory)
    assert await _rows(db_session, alex.tenant_id) == {
        "eval:turn:1": Decimal("-0.25"), "eval:adjust:turn:1": Decimal("-0.25"),
    }, "the late debit is billed by the worker's pass"  # fmt: skip
    assert await tenant_ledger.unsettled_channels(db_session, tenant_id=EVAL_TENANT_ID) == []
    copies = await usage_events.list_for_tenant(db_session, tenant_id=alex.tenant_id)
    assert [(c.platform_user_id, c.output_tokens) for c in copies] == [("alex", 500)], (
        "the usage copy is the starter's and takes the new tokens"
    )


class CancelledTurns:
    """A turn that spends on its item's channel, then has its run cancelled under it."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], runs: RunService,
                 actor: Subject, run_id: str) -> None:  # fmt: skip
        self._sessions, self._runs, self._actor, self._run_id = sessions, runs, actor, run_id

    async def turn(self, request: TurnRequest) -> None:
        await _debit(self._sessions, request.item_id, f"turn:{request.item_id}")
        await self._runs.cancel(self._actor, self._run_id)
        await request.cancel.wait()

    async def close(self, item_id: uuid.UUID) -> None:
        return None


async def test_cancel_when_an_item_has_spent_then_its_workspace_pays_the_partial_spend(
    db_committing_engine: AsyncEngine, db_clean: None, tmp_path: Path
) -> None:
    # The worker may cancel its watcher with a transaction still open.
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as session:
        runs, actor, run_id, _ = await _start(session, sessions, repeats=1, commit=True)
    await eval_tenant(sessions)
    turns = CancelledTurns(sessions, runs, actor, run_id)
    world = FakeWorld(sessions, None, tmp_path)
    # A lost watcher signal must fail this test, not stall the job.
    async with asyncio.timeout(10):
        item = await run_next(ItemDeps(sessions, turns, world, poll_s=0))
    assert item and not isinstance(item, bool)
    assert item.status == "cancelled"
    assert item.error is None
    run = await runs.status(actor, run_id)
    assert isinstance(run, Run) and run.status == "cancelled", run.status
    async with sessions() as session:
        assert list((await _rows(session, actor.tenant_id)).values()) == [Decimal("-0.25")]
        assert await tenant_ledger.unsettled_channels(session, tenant_id=EVAL_TENANT_ID) == []


async def test_hold_when_the_workspace_runs_out_of_credits_then_the_run_ends_partial(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    runs, alex, run_id, per_item = await _start(db_session, db_session_factory, repeats=2)
    tenant = await tenants.get_tenant(db_session, alex.tenant_id)
    assert tenant is not None
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("-100000"),
                            reason="turn_debit")  # fmt: skip
    world = FakeWorld(db_session_factory, None, tmp_path)
    deps = ItemDeps(db_session_factory, ModelTurns(FakeModelServer(), world, per_item), world)
    assert await run_next(deps) is None, "no item starts"
    run = await runs.status(alex, run_id)
    assert isinstance(run, Run) and run.status == "partial", run.status


async def test_start_when_a_member_sets_a_large_cap_then_it_starts_billed_to_them(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    runs, sam, run_id, _ = await _start(db_session, db_session_factory, repeats=1,
                                        cap_items=10_000, role="member")  # fmt: skip
    run = await runs.status(sam, run_id)
    assert isinstance(run, Run) and run.status == "approved", run.status
    assert run.ext and run.ext[billing.BILLED_TO] == {"platform_user_id": "alex", "platform": "web"}


async def test_bill_unsettled_when_an_item_is_gone_then_the_eval_tenant_absorbs_it_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await eval_tenant(db_session_factory)
    gone, failing = uuid.uuid4(), uuid.uuid4()
    await _debit(db_session_factory, gone, "turn:gone")
    await _debit(db_session_factory, failing, "turn:failing")
    real = billing.bill_item

    async def bill_item(sessions: async_sessionmaker[AsyncSession], item_id: uuid.UUID) -> None:
        if item_id == failing:
            raise RuntimeError("boom")
        await real(sessions, item_id)

    monkeypatch.setattr(billing, "bill_item", bill_item)
    await billing.bill_unsettled(db_session_factory)
    await billing.bill_unsettled(db_session_factory)
    assert await tenant_ledger.unsettled_channels(db_session, tenant_id=EVAL_TENANT_ID) == [
        item_channel(failing)
    ], "a failing channel leaves the others billed"
    rows = await tenant_ledger.list_for_tenant(db_session, tenant_id=EVAL_TENANT_ID)
    assert [r.delta_usd for r in rows if r.reason == billing.EVAL_UNBILLED] == [Decimal("0.25")]
