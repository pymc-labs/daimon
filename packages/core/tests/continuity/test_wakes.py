"""The durable wake queue (`daimon.core.continuity.wakes`) against real Postgres.

The properties that matter: a wake outlives the process that queued it and
runs exactly once; a lease that expires before the turn started is retried; a
lease that expires after it started is settled, never re-run.
"""

from __future__ import annotations

import ast
import asyncio
import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from daimon.core.continuity.continuation import (
    ContinuationRequest,
    claim_continuation,
    record_continuation,
)
from daimon.core.continuity.dispatch import dispatch_pending_continuations
from daimon.core.continuity.wakes import (
    WAKE_CLAIM_LEASE,
    WAKE_MAX_ATTEMPTS,
    WAKE_RUN_LEASE,
    WAKE_UNAVAILABLE_DELAY,
    WakeThread,
    abandon_interrupted_wakes,
    cancel_wake,
    claim_wake,
    enqueue_wake,
    keep_wake,
    list_due_wake_threads,
    poll_wakes_once,
    release_wake,
    settle_wake,
    skip_thread_wakes,
    start_wake,
)
from daimon.core.stores.domain import TaskContinuationRow
from daimon.core.stores.task_continuations import (
    cancel_wake_row,
    get_continuation,
    list_pending_continuations,
)
from daimon.testing.factories import make_account, make_tenant
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ..shared_fakes import wake_origin

_NOW = datetime(2026, 9, 28, 12, 0, tzinfo=UTC)


def _request(tenant_id: uuid.UUID, *, thread_id: str = "thread-1") -> ContinuationRequest:
    return ContinuationRequest(
        tenant_id=tenant_id,
        platform="discord",
        parent_channel_id="channel-1",
        thread_id=thread_id,
        requester_account_id=uuid.uuid4(),
        requester_external_user_id="discord-user-1",
        target_ma_agent_id="agent_stats",
        target_name="stats-bot",
        requested_work="check whether the nightly build went green",
        reason="task_handoff",
        idempotency_key=uuid.uuid4(),
    )


async def _tenant(sessionmaker: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    async with sessionmaker.begin() as session:
        return (await make_tenant(session)).id


async def _read(
    sessionmaker: async_sessionmaker[AsyncSession], key: uuid.UUID
) -> TaskContinuationRow:
    async with sessionmaker() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    return row


async def test_a_wake_is_not_claimable_or_polled_before_it_is_due(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    request = _request(await _tenant(db_session_factory))
    await enqueue_wake(db_session_factory, request, available_at=_NOW + timedelta(hours=2))

    assert await list_due_wake_threads(db_session_factory, platform="discord", now=_NOW) == []
    assert (
        await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=_NOW)
        is None
    )

    due = _NOW + timedelta(hours=2)
    threads = await list_due_wake_threads(db_session_factory, platform="discord", now=due)
    assert [t.thread_id for t in threads] == ["thread-1"]
    assert await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=due)


async def test_a_handoff_without_available_at_is_left_to_the_next_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The poller never opens a thread for a plain handoff row; its behaviour is unchanged."""
    request = _request(await _tenant(db_session_factory))
    await record_continuation(db_session_factory, request)

    assert await list_due_wake_threads(db_session_factory, platform="discord", now=_NOW) == []


async def test_an_expired_unstarted_claim_is_retried_and_a_started_one_is_not(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    unstarted = _request(tenant_id, thread_id="thread-a")
    started = _request(tenant_id, thread_id="thread-b")
    for request in (unstarted, started):
        await enqueue_wake(db_session_factory, request, available_at=_NOW)

    first = await claim_wake(
        db_session_factory, idempotency_key=unstarted.idempotency_key, now=_NOW
    )
    assert first is not None
    other = await claim_wake(db_session_factory, idempotency_key=started.idempotency_key, now=_NOW)
    assert other is not None
    assert await start_wake(db_session_factory, other, now=_NOW)

    live = _NOW + WAKE_CLAIM_LEASE - timedelta(seconds=1)
    assert (
        await claim_wake(db_session_factory, idempotency_key=unstarted.idempotency_key, now=live)
        is None
    )

    expired = _NOW + WAKE_CLAIM_LEASE + timedelta(seconds=1)
    takeover = await claim_wake(
        db_session_factory, idempotency_key=unstarted.idempotency_key, now=expired
    )
    assert takeover is not None and takeover.owner != first.owner
    assert takeover.attempts == 2

    # The dead owner comes back: every write it tries is refused.
    assert not await start_wake(db_session_factory, first, now=expired)
    assert not await settle_wake(db_session_factory, first, status="delivered", now=expired)

    after_run_lease = _NOW + WAKE_RUN_LEASE + timedelta(seconds=1)
    assert (
        await claim_wake(
            db_session_factory, idempotency_key=started.idempotency_key, now=after_run_lease
        )
        is None
    ), "a started claim is never taken over, however stale"
    abandoned = await abandon_interrupted_wakes(
        db_session_factory, platform="discord", now=after_run_lease
    )
    assert [row.idempotency_key for row in abandoned] == [started.idempotency_key]
    row = await _read(db_session_factory, started.idempotency_key)
    assert row.status == "skipped" and row.skip_reason == "interrupted"


async def test_a_running_turn_renews_its_lease_and_a_dead_one_settles_within_it(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A turn may run its whole time limit; a process that stops renewing loses the row."""
    from daimon.core.continuity import wakes

    monkeypatch.setattr(wakes, "WAKE_RENEW_INTERVAL", timedelta(milliseconds=20))
    tenant_id = await _tenant(db_session_factory)
    request = _request(tenant_id)
    await enqueue_wake(db_session_factory, request, available_at=_NOW)
    claim = await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=_NOW)
    assert claim is not None, "the due wake is claimed"
    assert await start_wake(db_session_factory, claim, now=_NOW), "the fence commits"
    clock = [_NOW]
    async with keep_wake(db_session_factory, claim, now=lambda: clock[0]):
        # Three hours into the turn, well past one lease.
        clock[0] = _NOW + timedelta(hours=3)
        await asyncio.sleep(0.2)
        assert not await abandon_interrupted_wakes(
            db_session_factory, platform="discord", now=clock[0] + WAKE_RUN_LEASE / 2
        ), "a renewed lease keeps a long turn's row"
    # The renewals stop, as when the process dies mid-turn.
    late = clock[0] + WAKE_RUN_LEASE + timedelta(seconds=1)
    abandoned = await abandon_interrupted_wakes(db_session_factory, platform="discord", now=late)
    assert [row.idempotency_key for row in abandoned] == [request.idempotency_key], (
        "an unrenewed row settles within one lease"
    )
    row = await _read(db_session_factory, request.idempotency_key)
    assert (row.status, row.skip_reason) == ("skipped", "interrupted"), "never run again"


async def test_a_lost_row_stops_the_renewals(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Once the row is settled elsewhere, the running turn renews nothing."""
    from daimon.core.continuity import wakes

    monkeypatch.setattr(wakes, "WAKE_RENEW_INTERVAL", timedelta(milliseconds=20))
    tenant_id = await _tenant(db_session_factory)
    request = _request(tenant_id)
    await enqueue_wake(db_session_factory, request, available_at=_NOW)
    claim = await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=_NOW)
    assert claim is not None, "the due wake is claimed"
    assert await start_wake(db_session_factory, claim, now=_NOW), "the fence commits"
    async with keep_wake(db_session_factory, claim, now=lambda: _NOW + timedelta(hours=1)):
        await abandon_interrupted_wakes(
            db_session_factory, platform="discord", now=_NOW + WAKE_RUN_LEASE * 2
        )
        await asyncio.sleep(0.1)
    row = await _read(db_session_factory, request.idempotency_key)
    assert (row.status, row.lease_expires_at) == ("skipped", None), "the settled row stays settled"


async def test_a_kept_wake_names_the_one_turn_it_starts(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The first origin opened while a wake is kept takes the claim's owner as its id.

    The row keeps that owner as `lease_owner`, so a tool can tell the wake's own
    turn from any other (`stores.compute_tasks.wake_turn_of`).
    """
    async with db_session_factory.begin() as session:
        account = await make_account(session)
    request = _request(account.tenant_id)
    await enqueue_wake(db_session_factory, request, available_at=_NOW)
    claim = await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=_NOW)
    assert claim is not None and await start_wake(db_session_factory, claim, now=_NOW)
    row = await _read(db_session_factory, request.idempotency_key)

    def origin(**fields: object):
        return wake_origin(db_session_factory, row, account.id, **fields)

    async with origin() as before:
        pass
    async with (
        keep_wake(db_session_factory, claim, now=lambda: _NOW),
        origin() as turn,
        origin(helper_of=turn.id) as helper,
        origin() as second,
    ):
        pass
    async with origin() as after:
        pass
    assert turn.id.hex == claim.owner == row.lease_owner
    others = {before.id, helper.id, second.id, after.id}
    assert len(others) == 4 and turn.id not in others


#: Callers of `start_wake` that start no turn, with the reason.
_STARTS_NO_TURN = {
    "testing/daimon/testing/turn_conformance.py": "drives the lease ladder itself; runs no turn",
}


def test_every_wake_dispatch_site_binds_the_turn_it_starts() -> None:
    """Found by AST: a function that fences a wake (`start_wake`) runs its turn inside
    `keep_wake` or `wake_turn`, which bind the turn's origin to the claim. A dispatcher
    that skips this starts a turn no wake-only read recognises."""
    packages = Path(__file__).resolve().parents[3]
    sites: dict[str, bool] = {}
    for path in [*packages.glob("*/daimon/**/*.py"), *packages.glob("adapters/*/daimon/**/*.py")]:
        where = path.relative_to(packages).as_posix()
        source = path.read_text()
        if where in _STARTS_NO_TURN or "start_wake(" not in source:
            continue
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            called = {
                getattr(call.func, "id", None) or getattr(call.func, "attr", None)
                for call in ast.walk(node)
                if isinstance(call, ast.Call)
            }
            if "start_wake" in called:
                sites[f"{where}:{node.name}"] = bool(called & {"keep_wake", "wake_turn"})
    assert {
        "core/daimon/core/continuity/dispatch.py:dispatch_pending_continuations",
        "core/daimon/core/continuity/scope_timers.py:dispatch_scope_timer",
        "core/daimon/core/continuity/watch_reports.py:dispatch_watch_report",
    } <= set(sites), "the scan finds the dispatchers"
    assert [site for site, bound in sites.items() if not bound] == []


async def test_a_release_refunds_its_claim_so_waiting_never_exhausts_the_row(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    request = _request(await _tenant(db_session_factory))
    await enqueue_wake(db_session_factory, request, available_at=_NOW)

    at = _NOW
    for _ in range(WAKE_MAX_ATTEMPTS * 3):
        claim = await claim_wake(
            db_session_factory, idempotency_key=request.idempotency_key, now=at
        )
        assert claim is not None and claim.attempts == 1
        assert await start_wake(db_session_factory, claim, now=at)
        at = at + timedelta(minutes=1)
        assert await release_wake(db_session_factory, claim, retry_at=at)
        row = await _read(db_session_factory, request.idempotency_key)
        assert row.status == "pending" and row.attempts == 0 and row.started_at is None
        assert row.available_at == at


async def test_a_handoff_release_without_retry_at_keeps_waiting_for_a_turn_tail(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    request = _request(await _tenant(db_session_factory))
    await record_continuation(db_session_factory, request)
    claim = await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=_NOW)
    assert claim is not None

    assert await release_wake(db_session_factory, claim, retry_at=None)
    row = await _read(db_session_factory, request.idempotency_key)
    assert row.status == "pending" and row.available_at is None
    assert await list_due_wake_threads(db_session_factory, platform="discord", now=_NOW) == []


async def test_crashed_claims_exhaust_the_row_after_max_attempts(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    request = _request(await _tenant(db_session_factory))
    await enqueue_wake(db_session_factory, request, available_at=_NOW)

    at = _NOW
    for attempt in range(1, WAKE_MAX_ATTEMPTS + 1):
        claim = await claim_wake(
            db_session_factory, idempotency_key=request.idempotency_key, now=at
        )
        assert claim is not None and claim.attempts == attempt
        at = at + WAKE_CLAIM_LEASE + timedelta(seconds=1)  # the holder died; lease runs out
    assert (
        await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=at)
        is None
    )
    await abandon_interrupted_wakes(db_session_factory, platform="discord", now=at)
    row = await _read(db_session_factory, request.idempotency_key)
    assert row.status == "skipped" and row.skip_reason == "attempts_exhausted"


async def test_legacy_claim_and_list_never_hand_out_a_future_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An adapter still on the pre-queue API cannot run a scheduled wake early."""
    tenant_id = await _tenant(db_session_factory)
    request = _request(tenant_id)
    tomorrow = datetime.now(UTC) + timedelta(days=1)
    await enqueue_wake(db_session_factory, request, available_at=tomorrow)

    async with db_session_factory() as session:
        listed = await list_pending_continuations(
            session, tenant_id=tenant_id, platform="discord", thread_id="thread-1"
        )
    assert listed == []
    assert not await claim_continuation(
        db_session_factory, idempotency_key=request.idempotency_key, now=datetime.now(UTC)
    )
    assert await claim_continuation(
        db_session_factory, idempotency_key=request.idempotency_key, now=tomorrow
    )


async def test_a_cancelled_wake_can_never_be_claimed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    request = _request(tenant_id)
    await enqueue_wake(db_session_factory, request, available_at=_NOW)

    assert not await cancel_wake(
        db_session_factory, tenant_id=uuid.uuid4(), idempotency_key=request.idempotency_key
    ), "another tenant cannot cancel it"
    assert await cancel_wake(
        db_session_factory, tenant_id=tenant_id, idempotency_key=request.idempotency_key
    )
    assert (
        await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=_NOW)
        is None
    )
    assert await list_due_wake_threads(db_session_factory, platform="discord", now=_NOW) == []
    assert (await _read(db_session_factory, request.idempotency_key)).status == "cancelled"


async def test_a_claimed_wake_cannot_be_cancelled(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    request = _request(tenant_id)
    await enqueue_wake(db_session_factory, request, available_at=_NOW)
    assert await claim_wake(db_session_factory, idempotency_key=request.idempotency_key, now=_NOW)

    assert not await cancel_wake(
        db_session_factory, tenant_id=tenant_id, idempotency_key=request.idempotency_key
    )


@pytest.mark.parametrize(
    ("reached", "after"),
    [
        ("pending", "cancelled"),
        ("claimed", "cancelled"),
        ("started", "claimed"),
        ("delivered", "delivered"),
    ],
)
async def test_a_wake_can_be_withdrawn_until_its_turn_starts(
    db_session_factory: async_sessionmaker[AsyncSession], reached: str, after: str
) -> None:
    tenant_id = await _tenant(db_session_factory)
    request = _request(tenant_id)
    key = request.idempotency_key
    await enqueue_wake(db_session_factory, request, available_at=_NOW)
    if reached != "pending":
        claim = await claim_wake(db_session_factory, idempotency_key=key, now=_NOW)
        assert claim is not None
        if reached != "claimed":
            assert await start_wake(db_session_factory, claim, now=_NOW)
        if reached == "delivered":
            assert await settle_wake(db_session_factory, claim, status="delivered", now=_NOW)

    async with db_session_factory.begin() as session:
        withdrawn = await cancel_wake_row(
            session, tenant_id=tenant_id, idempotency_key=key, until_started=True
        )

    assert withdrawn == (after == "cancelled")
    assert (await _read(db_session_factory, key)).status == after


async def test_skip_thread_wakes_settles_every_due_wake_in_the_thread(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    due, later = _request(tenant_id), _request(tenant_id)
    await enqueue_wake(db_session_factory, due, available_at=_NOW)
    await enqueue_wake(db_session_factory, later, available_at=_NOW + timedelta(days=1))
    thread = WakeThread(
        tenant_id=tenant_id,
        platform="discord",
        parent_channel_id="channel-1",
        thread_id="thread-1",
        requester_account_id=due.requester_account_id,
    )

    [skipped] = await skip_thread_wakes(
        db_session_factory, thread=thread, reason="thread_unavailable", now=_NOW
    )
    assert skipped.idempotency_key == due.idempotency_key
    assert (
        await _read(db_session_factory, due.idempotency_key)
    ).skip_reason == "thread_unavailable"
    assert (await _read(db_session_factory, later.idempotency_key)).status == "pending"


async def test_poll_opens_each_due_thread_once_and_defers_a_failing_opener(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    for thread_id in ("thread-a", "thread-a", "thread-b"):
        await enqueue_wake(
            db_session_factory, _request(tenant_id, thread_id=thread_id), available_at=_NOW
        )
    opened: list[str] = []

    async def _open(thread: WakeThread) -> bool:
        opened.append(thread.thread_id)
        if thread.thread_id == "thread-a":
            raise RuntimeError("platform down")
        return True

    count = await poll_wakes_once(
        db_session_factory, platform="discord", open_thread=_open, now=_NOW
    )
    assert count == 1
    assert sorted(opened) == ["thread-a", "thread-b"]
    due = await list_due_wake_threads(db_session_factory, platform="discord", now=_NOW)
    assert [t.thread_id for t in due] == ["thread-b"], "the failed thread is pushed back"
    later = _NOW + WAKE_UNAVAILABLE_DELAY
    due = await list_due_wake_threads(db_session_factory, platform="discord", now=later)
    assert sorted(t.thread_id for t in due) == ["thread-a", "thread-b"]


async def test_a_thread_with_many_rows_takes_one_slot_in_the_batch(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    for _ in range(150):
        await enqueue_wake(
            db_session_factory, _request(tenant_id, thread_id="busy"), available_at=_NOW
        )
    await enqueue_wake(
        db_session_factory, _request(tenant_id, thread_id="quiet"), available_at=_NOW
    )

    due = await list_due_wake_threads(db_session_factory, platform="discord", now=_NOW)
    assert sorted(t.thread_id for t in due) == ["busy", "quiet"]


@pytest.mark.parametrize("unavailable", ["opener"])
async def test_unopenable_threads_do_not_starve_the_101st(
    db_session_factory: async_sessionmaker[AsyncSession],
    unavailable: str,
) -> None:
    """100 threads the adapter cannot open (no token, archived) ahead of a healthy one.

    Each poll offers at most 100 threads, oldest first. The unavailable ones
    are pushed back, so the very next poll reaches thread 101.
    """
    tenant_id = await _tenant(db_session_factory)
    dead_keys: list[uuid.UUID] = []
    for n in range(100):
        dead = _request(tenant_id, thread_id=f"dead-{n:03d}")
        dead_keys.append(dead.idempotency_key)
        await enqueue_wake(db_session_factory, dead, available_at=_NOW - timedelta(minutes=10))
    healthy = _request(tenant_id, thread_id="healthy")
    await enqueue_wake(db_session_factory, healthy, available_at=_NOW)
    reached: list[str] = []

    async def forbidden(*args):
        raise AssertionError("An unbound completion must not look up history, send or post")

    async def _open(thread: WakeThread) -> bool:
        if thread.thread_id.startswith("dead-"):
            if unavailable == "opener":
                return False
            async with build_fake_anthropic(forbidden) as client:
                await dispatch_pending_continuations(
                    db_session_factory,
                    client,
                    tenant_id=tenant_id,
                    platform="discord",
                    thread_id=thread.thread_id,
                    run_follow_up=forbidden,
                    post_notice=forbidden,
                    latest_user_message_at=forbidden,
                    now=lambda: _NOW,
                )
            return True
        reached.append(thread.thread_id)
        return True

    await poll_wakes_once(db_session_factory, platform="discord", open_thread=_open, now=_NOW)
    assert reached == [], "the first batch is the 100 older, unopenable threads"
    await poll_wakes_once(
        db_session_factory, platform="discord", open_thread=_open, now=_NOW + timedelta(seconds=15)
    )
    assert reached == ["healthy"], "the next poll reaches row 101"
    deferred = await _read(db_session_factory, dead_keys[0])
    assert deferred.status == "pending", "unopenable threads are deferred, never dropped"
    assert deferred.available_at == _NOW + WAKE_UNAVAILABLE_DELAY
    assert deferred.attempts == 0 and deferred.started_at is None


def _concurrency_dsn() -> str:
    """The real test DSN, for tests that need separate engines (separate processes)."""
    url = os.environ.get("DAIMON_DATABASE__TEST_URL")
    if not url:
        pytest.skip("DAIMON_DATABASE__TEST_URL must be set for the multi-engine tests")
    return url


async def test_a_wake_survives_a_restart_and_two_pollers_run_it_exactly_once() -> None:
    """Queue in one "process", die, then two fresh "processes" race to run it.

    Each engine is its own connection pool, standing in for a process: the
    first is disposed before anyone polls, so only the committed row carries
    the wake across the restart. Default schema with a fresh tenant, so
    parallel workers cannot collide.
    """
    dsn = _concurrency_dsn()
    before = create_async_engine(dsn)
    try:
        factory = async_sessionmaker(before, expire_on_commit=False)
        tenant_id = await _tenant(factory)
        request = _request(tenant_id, thread_id=f"thread-{uuid.uuid4()}")
        await enqueue_wake(factory, request, available_at=_NOW)
    finally:
        await before.dispose()

    engine_a, engine_b = create_async_engine(dsn), create_async_engine(dsn)
    factory_a = async_sessionmaker(engine_a, expire_on_commit=False)
    factory_b = async_sessionmaker(engine_b, expire_on_commit=False)
    turns: list[str] = []
    try:

        def _opener(factory: async_sessionmaker[AsyncSession], name: str):
            async def _open(thread: WakeThread) -> bool:
                if thread.thread_id != request.thread_id:
                    return True
                claim = await claim_wake(factory, idempotency_key=request.idempotency_key, now=_NOW)
                if claim is None or not await start_wake(factory, claim, now=_NOW):
                    return True
                turns.append(name)
                await settle_wake(factory, claim, status="delivered", now=_NOW)
                return True

            return _open

        async def _poll(factory: async_sessionmaker[AsyncSession], name: str) -> None:
            await poll_wakes_once(
                factory, platform="discord", open_thread=_opener(factory, name), now=_NOW
            )

        await asyncio.gather(_poll(factory_a, "a"), _poll(factory_b, "b"))
        await asyncio.gather(_poll(factory_a, "a"), _poll(factory_b, "b"))

        assert len(turns) == 1, f"exactly one turn may run for one wake, got {turns}"
        row = await _read(factory_a, request.idempotency_key)
        assert row.status == "delivered" and row.attempts == 1
    finally:
        await engine_a.dispose()
        await engine_b.dispose()


async def test_enqueued_wake_rolls_back_with_its_callers_transaction(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.tenants import get_tenant

    tenant_id: uuid.UUID | None = None
    request: ContinuationRequest | None = None
    async with db_session_factory() as session:
        with pytest.raises(RuntimeError, match="abort state transition"):
            async with session.begin():
                tenant = await make_tenant(session)
                tenant_id = tenant.id
                request = _request(tenant.id)
                await enqueue_wake(session, request, available_at=_NOW)
                assert await get_continuation(session, idempotency_key=request.idempotency_key)
                raise RuntimeError("abort state transition")
    assert tenant_id is not None and request is not None
    async with db_session_factory() as session:
        assert await get_tenant(session, tenant_id) is None
        assert await get_continuation(session, idempotency_key=request.idempotency_key) is None


async def test_enqueuing_with_a_session_requires_the_owners_active_transaction(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    request = _request(await _tenant(db_session_factory))
    async with db_session_factory() as session:
        assert not session.in_transaction()
        with pytest.raises(ValueError, match="requires an active transaction"):
            await enqueue_wake(session, request, available_at=_NOW)
        assert not session.in_transaction()
        assert await get_continuation(session, idempotency_key=request.idempotency_key) is None


async def test_enqueued_wake_commits_once_with_its_callers_transaction(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.tenants import get_tenant

    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session)
        request = _request(tenant.id)
        await enqueue_wake(session, request, available_at=_NOW)
        assert session.in_transaction(), "enqueue must not commit its owner's transaction"
        queued = await get_continuation(session, idempotency_key=request.idempotency_key)
        assert queued is not None
        assert queued.status == "pending" and queued.attempts == 0
    async with db_session_factory() as session:
        assert await get_tenant(session, tenant.id) is not None
        committed = await get_continuation(session, idempotency_key=request.idempotency_key)
        assert committed == queued, "the committed wake retains its single durable identity"


def test_every_skip_settle_names_its_row_so_a_failed_skip_is_reported() -> None:
    """Found by AST: each `settle_wake` (and the dispatcher's `_settle`) that can skip passes
    `row`; one that only ever delivers needs none."""
    packages = Path(__file__).resolve().parents[3]
    missing: list[str] = []
    for path in [*packages.glob("*/daimon/**/*.py"), *packages.glob("adapters/*/daimon/**/*.py")]:
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if name != "settle_wake" and not (name == "_settle" and path.name == "dispatch.py"):
                continue
            keywords = {k.arg: k.value for k in node.keywords}
            status = keywords.get("status")
            delivers = isinstance(status, ast.Constant) and status.value == "delivered"
            if not delivers and "row" not in keywords:
                missing.append(f"{path.name}:{node.lineno}")
    assert missing == [], "a skip settled without its row is never reported as wake.failed"
