"""Contention with an independent PostgreSQL connection must release headroom."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from daimon.core import session_fence_retry as fences
from daimon.core import session_mutation, session_preparation_gate
from daimon.core.db import build_engine
from daimon.core.turn.errors import SessionBusyError
from daimon.testing.db import build_test_engine
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker


@pytest.mark.parametrize("timeout", [False, True], ids=["proceeds", "busy"])
async def test_remote_fence_waiter_releases_permit_and_connection(
    db_committing_engine, db_test_schema, monkeypatch, timeout
):
    engine = build_test_engine(
        db_committing_engine.url.render_as_string(hide_password=False),
        db_test_schema,
        pool_size=5,
        max_overflow=10,
    )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    attempted = asyncio.Event()
    backoff = asyncio.Event()
    resume = asyncio.Event()
    original_lock = session_mutation.lock_session_mutation
    original_sleep = asyncio.sleep
    waiter = None

    async def observed_lock(*args, **kwargs):
        attempted.set()
        return await original_lock(*args, **kwargs)

    async def observed_sleep(delay, *args, **kwargs):
        if asyncio.current_task() is waiter:
            backoff.set()
            await resume.wait()
        return await original_sleep(delay, *args, **kwargs)

    async def send():
        async with session_mutation.session_mutation_fence(factory, "remote-holder", check=False):
            return "sent"

    monkeypatch.setattr(session_mutation, "lock_session_mutation", observed_lock)
    monkeypatch.setattr(asyncio, "sleep", observed_sleep)
    try:
        # A separate engine/connection has no knowledge of this process's gates.
        async with db_committing_engine.begin() as remote:
            await remote.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": "session_mutation:remote-holder"},
            )
            waiter = asyncio.create_task(send())
            await asyncio.wait_for(attempted.wait(), 2)
            # Retry sleep starts only after transaction and gate teardown.
            await asyncio.wait_for(backoff.wait(), 2)
            assert not waiter.done()
            assert engine.pool.checkedout() == 0
            assert session_preparation_gate._pool_gates[engine.pool]._value == 5
            assert backoff.is_set(), "waiter must release resources before its retry sleep"
            # Unrelated fences still acquire while the remote owner holds its lock.
            async with asyncio.timeout(1):
                async with session_mutation.session_mutation_fence(
                    factory, "unrelated", check=False
                ):
                    pass
            if timeout:
                # Hold the external fence beyond the actual production wait bound.
                from daimon.core.turn.ceiling import TURN_CEILING_S

                loop = asyncio.get_running_loop()
                original_time = loop.time
                monkeypatch.setattr(loop, "time", lambda: original_time() + TURN_CEILING_S + 1)
                resume.set()
                with pytest.raises(SessionBusyError) as error:
                    await asyncio.wait_for(waiter, 1)
                assert error.value.pending_reasons == ("session_unavailable",)
                assert engine.pool.checkedout() == 0
        if not timeout:
            resume.set()
            assert await asyncio.wait_for(waiter, 1) == "sent"
    finally:
        resume.set()
        if waiter is not None:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
        await engine.dispose()


@pytest.mark.parametrize("capacity", [2, 3])
def test_small_pool_rejected_at_engine_startup(capacity):
    with pytest.raises(ValueError, match=r"pool_size \+ max_overflow >= 4"):
        build_engine(
            "postgresql+asyncpg://u:p@localhost:1/test",
            pool_size=capacity,
            max_overflow=0,
        )


async def test_a_fence_that_runs_out_names_which_acquisition_failed():
    """Fresh-eyes cause 1: advisory contention, a NOWAIT row, the pool and the deadline all
    surfaced as the same "session busy". When retry_fences gives up it logs the caller's
    fixed label and the reasons it saw; the error raised is unchanged."""
    from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
    from daimon.core.turn.errors import SessionBusyError
    from structlog.testing import capture_logs

    async def busy_row():
        raise FenceUnavailable(asyncio.get_running_loop().time() - 1, "row_nowait")

    with capture_logs() as logs, pytest.raises(SessionBusyError):
        await retry_fences(busy_row, label="gemini_state:records")
    assert [
        (e["label"], e["reasons"], e["last"])
        for e in logs
        if e["event"] == "session_fence.unavailable"
    ] == [("gemini_state:records", ["row_nowait"], "row_nowait")]


@pytest.mark.parametrize("busy", [False, True])
async def test_driver_timeout_policy(monkeypatch, busy):
    error = TimeoutError("driver")
    db = SimpleNamespace(execute=AsyncMock(side_effect=error))
    sleeps = []

    async def resume(delay):
        assert busy and not sleeps and db.execute.await_count == 1
        sleeps.append(delay)
        db.execute.side_effect = None
        db.execute.return_value = SimpleNamespace(scalar_one=lambda: True)

    monkeypatch.setattr(
        fences,
        "asyncio",
        SimpleNamespace(
            get_running_loop=asyncio.get_running_loop,
            timeout_at=asyncio.timeout_at,
            sleep=resume,
        ),
    )
    reasons = []

    async def attempt():
        acquire = fences.try_fence_or_busy if busy else fences.try_fence
        try:
            await acquire(db, "k", timeout_s=10)
        except fences.FenceUnavailable as miss:
            assert miss.__cause__ is error
            reasons.append(miss.reason)
            raise

    if busy:
        await fences.retry_fences(attempt)
        assert reasons == ["query_timeout"]
        assert len(sleeps) == 1 and db.execute.await_count == 2
    else:
        with pytest.raises(TimeoutError) as caught:
            await fences.retry_fences(attempt)
        assert caught.value is error
        assert not reasons and not sleeps and db.execute.await_count == 1


@pytest.mark.parametrize("acquire", [fences.try_fence, fences.try_fence_or_busy])
async def test_own_timer_expires(acquire):
    async def pending(*args):
        await asyncio.Future()

    db = SimpleNamespace(execute=AsyncMock(side_effect=pending))
    with pytest.raises(fences.FenceUnavailable) as caught:
        await acquire(db, "k", timeout_s=0)
    assert caught.value.reason == "deadline"
    db.execute.assert_awaited_once()


@pytest.mark.parametrize("acquire", [fences.try_fence, fences.try_fence_or_busy])
async def test_false_means_contention(acquire):
    result = SimpleNamespace(scalar_one=lambda: False)
    db = SimpleNamespace(execute=AsyncMock(return_value=result))
    with pytest.raises(fences.FenceUnavailable) as caught:
        await acquire(db, "k", timeout_s=10)
    assert caught.value.reason == "advisory"
    db.execute.assert_awaited_once()


@pytest.mark.parametrize("acquire", [fences.try_fence, fences.try_fence_or_busy])
async def test_external_cancellation(acquire):
    entered = asyncio.Event()

    async def pending(*args):
        entered.set()
        await asyncio.Future()

    db = SimpleNamespace(execute=AsyncMock(side_effect=pending))
    task = asyncio.create_task(acquire(db, "k", timeout_s=10))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert task.cancelled()
    db.execute.assert_awaited_once()
