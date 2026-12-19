"""Faults at the original exits and real PostgreSQL transaction boundaries."""

import asyncio
import uuid
from contextlib import ExitStack
from types import SimpleNamespace

import httpx
import pytest
from daimon.core import github_app_session, memory_resource
from daimon.core.config import GithubAppSettings
from daimon.core.github_requester_access import PermissionCache
from daimon.core.session_exit import (
    ReleaseFailed,
    creation_sessions,
    finish_door_recovery,
    on_engine,
    ordinary_factory,
)
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
from daimon.testing.crypto import make_fernet
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.factories import make_tenant
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction, async_sessionmaker

from ..test_github_app_mint_failures import _two_groups
from .evidence import baseline, join, observe, wait
from .test_recovery import (
    exercise_helper,
    exercise_primary,
    exercise_registration,
    exercise_vault,
    masked_operation,
    patch_public_transaction,
)

pytestmark = pytest.mark.asyncio(loop_scope="session")


class ExitFault(Exception):
    pass


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize(
    "mode,code,verdict",
    [
        ("duplicate", "23505", "RELEASED"),
        ("row_lock", "55P03", "RELEASED"),
        ("deferred", "23505", "STOPPED"),
    ],
)
async def test_statement_rejection_recovers_after_observed_rollback(
    bounded_engine,
    mode,
    code,
    verdict,
    record_property,
):
    engine = bounded_engine
    inspector = sibling_nullpool_engine(engine)
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(async_sessionmaker(engine)))
    trace = []
    listener = None

    def rollback(_):
        trace.append("ROLLBACK")

    async def run():
        nonlocal listener
        with boundary:
            async with factory.begin() as db:
                connection = await db.connection()
                listener = connection.sync_connection
                event.listen(listener, "rollback", rollback)
                if mode == "row_lock":
                    await db.execute(text("SELECT * FROM exit_row_lock FOR UPDATE NOWAIT"))
                else:
                    constraint = "DEFERRABLE INITIALLY DEFERRED" if mode == "deferred" else ""
                    await db.execute(
                        text(
                            f"CREATE TEMP TABLE exit_duplicates (id int UNIQUE {constraint}) ON COMMIT DROP"
                        )
                    )
                    await db.execute(text("INSERT INTO exit_duplicates VALUES (1), (1)"))
                    trace.append("INSERT returned")

    try:
        if mode == "row_lock":
            async with inspector.begin() as control:
                await control.execute(text("CREATE TABLE exit_row_lock(id int)"))
                await control.execute(text("INSERT INTO exit_row_lock VALUES (1)"))
            async with inspector.begin() as holder:
                await holder.execute(text("SELECT * FROM exit_row_lock FOR UPDATE"))
                result = await observe(engine, factory, run)
        else:
            result = await observe(engine, factory, run)
        result.record(record_property, f"SQLSTATE={code}; driver sequence={trace}")
        assert isinstance(result.error, DBAPIError) and result.error.orig.sqlstate == code
        assert result.status == ("ORDINARY" if baseline() else verdict)
        if mode != "deferred":
            assert trace == ["ROLLBACK"]
    finally:
        if listener is not None:
            event.remove(listener, "rollback", rollback)
        if mode == "row_lock":
            async with inspector.begin() as control:
                await control.execute(text("DROP TABLE IF EXISTS exit_row_lock"))
        await inspector.dispose()


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("form", ["maker", "standalone"])
@pytest.mark.parametrize("fault_at", ["none", "transaction", "session"])
async def test_entry_unwind_failure_closes_attempt(
    bounded_engine,
    form,
    fault_at,
    monkeypatch,
    record_property,
):
    engine = bounded_engine
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(async_sessionmaker(engine)))
    entered, parked = asyncio.Event(), asyncio.Event()
    cancellation = []
    exits = []
    subject = None
    original_start = AsyncSessionTransaction.start
    original_tx_exit = AsyncSessionTransaction.__aexit__
    original_session_exit = AsyncSession.__aexit__

    async def start(transaction, is_ctxmanager=False):
        nonlocal subject
        subject = transaction.session
        await original_start(transaction, is_ctxmanager=is_ctxmanager)
        assert await transaction.session.scalar(text("SELECT 1")) == 1
        entered.set()
        try:
            await wait(parked)
        except asyncio.CancelledError as error:
            cancellation.append(error)
            raise
        return transaction

    def exiting(name, original):
        async def exit_context(receiver, *triple):
            await original(receiver, *triple)
            exits.append((name, bool(cancellation) and triple[1] is cancellation[0]))
            if fault_at == name:
                raise ExitFault(name)

        return exit_context

    async def run():
        with boundary:
            context = factory.begin() if form == "maker" else factory().begin()
            async with context:
                pytest.fail("entry continued after cancellation")

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSessionTransaction, "start", start)
        patch.setattr(
            AsyncSessionTransaction, "__aexit__", exiting("transaction", original_tx_exit)
        )
        patch.setattr(AsyncSession, "__aexit__", exiting("session", original_session_exit))
        task = asyncio.create_task(observe(engine, factory, run, finished=lambda: len(exits) == 2))
        try:
            await wait(entered)
            assert task.cancel("entry after SQL")
            result = await join(task)
        finally:
            parked.set()
    if subject is not None and engine.pool.checkedout():
        await subject.close()
    result.record(record_property, f"entered SQL then cancelled; original triples={exits}")
    assert result.error is cancellation[0]
    if baseline():
        assert not exits  # The ordinary context never reached its exit after entry raised.
        return
    assert exits == [("transaction", True), ("session", True)]
    assert result.status == ("RELEASED" if fault_at == "none" else "STOPPED")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("resolution", ["commit", "rollback"])
async def test_explicit_commit_failure_cannot_be_swallowed(
    bounded_engine,
    resolution,
    monkeypatch,
    record_property,
):
    engine = bounded_engine
    inspector = sibling_nullpool_engine(engine)
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(async_sessionmaker(engine)))
    clone = on_engine(factory, engine)
    original_commit = AsyncSession.commit
    fault = ExitFault("reply lost")
    blocked = []

    async def commit(session):
        if resolution == "commit":
            await original_commit(session)
        else:
            await AsyncSession.rollback(session)
        raise fault

    async def forbidden():
        pytest.fail("recovery started")

    async def run():
        with boundary, monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "commit", commit)
            async with factory() as db:
                await db.execute(text("INSERT INTO exit_commit VALUES (1)"))
                with pytest.raises(ExitFault) as caught:
                    await db.commit()
                assert caught.value is fault
                if baseline():
                    assert await db.scalar(text("SELECT 1")) == 1
                    blocked.append("ordinary same-session query ran after the caught error")
                    return
                with pytest.raises(ReleaseFailed):
                    await db.scalar(text("SELECT 1"))
                blocked.append("same session")
                with pytest.raises(ReleaseFailed):
                    clone()
                blocked.append("clone")
                with pytest.raises(ReleaseFailed):
                    ordinary_factory(factory)
                blocked.append("restore")
                with pytest.raises(ReleaseFailed):
                    await finish_door_recovery(factory, forbidden)
                blocked.append("recovery")

    try:
        async with inspector.begin() as check:
            await check.execute(text("CREATE TABLE exit_commit(id int)"))
        result = await observe(engine, factory, run)
        async with inspector.begin() as check:
            rows = await check.scalar(text("SELECT count(*) FROM exit_commit"))
        result.record(record_property, f"{resolution} produced {rows} rows; blocked={blocked}")
        assert rows == (1 if resolution == "commit" else 0)
        if baseline():
            assert blocked == ["ordinary same-session query ran after the caught error"]
            return
        assert result.status == "STOPPED" and result.error is fault
        assert blocked == ["same session", "clone", "restore", "recovery"]
    finally:
        async with inspector.begin() as check:
            await check.execute(text("DROP TABLE IF EXISTS exit_commit"))
        await inspector.dispose()


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("fail_exit", [False, True])
async def test_cancellation_during_recovery_then_database_exit_failure(
    bounded_engine,
    fail_exit,
    monkeypatch,
    record_property,
):
    engine = bounded_engine
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(async_sessionmaker(engine)))
    held, proceed, first, second = (asyncio.Event() for _ in range(4))
    trace = []
    interruptions = []
    fault = ExitFault("later database exit")
    original_exit = AsyncSession.__aexit__
    original_shield = asyncio.shield
    task = None

    async def shield(awaitable):
        try:
            return await original_shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is task:
                interruptions.append(error)
                (first if len(interruptions) == 1 else second).set()
            raise

    async def close(session, *triple):
        await original_exit(session, *triple)
        trace.append("close returned")
        if fail_exit:
            raise fault

    async def recover():
        held.set()
        await wait(proceed)
        async with factory() as db:
            assert await db.scalar(text("SELECT 1")) == 1
            trace.append("SQL")
        trace.append("next cleanup")

    async def run():
        with boundary:
            try:
                raise ValueError("primary")
            except ValueError:
                await finish_door_recovery(factory, recover)

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSession, "__aexit__", close)
        patch.setattr(asyncio, "shield", shield)
        task = asyncio.create_task(observe(engine, factory, run))
        try:
            await wait(held)
            assert task.cancel("first")
            if not baseline():
                await wait(first)
                assert task.cancel("second")
                await wait(second)
                assert not task.done()
            else:
                await join(task)
        finally:
            proceed.set()
        result = await join(task)
    result.record(
        record_property, f"cancel args={[e.args for e in interruptions]}; actions={trace}"
    )
    if baseline():
        assert isinstance(result.error, asyncio.CancelledError)
        assert not trace  # Direct ordinary cleanup was cancelled before it did SQL.
        return
    assert result.error is interruptions[0] and result.error.args == ("first",)
    assert result.status == ("STOPPED" if fail_exit else "RELEASED")
    assert trace == (
        ["SQL", "close returned"] if fail_exit else ["SQL", "close returned", "next cleanup"]
    )


@pytest.mark.parametrize("mask", [False, True])
@pytest.mark.parametrize(
    ("owner", "bounded_engine"),
    [
        pytest.param("placement_switch", 1, id="placement_switch"),
        pytest.param("placement_snapshot", 1, id="placement_snapshot"),
        pytest.param("guardrail", 1, id="guardrail"),
        pytest.param("open_router", 1, id="open_router"),
        pytest.param("close_router", 1, id="close_router"),
        pytest.param("skill_name", 1, id="skill_name"),
        pytest.param("revoke_app", 1, id="revoke_app"),
        pytest.param("revoke_app_later", 1, id="revoke_app_later"),
        pytest.param("registration", 1, id="registration"),
        pytest.param("app_vault", 1, id="app_vault"),
        pytest.param("relay_vault", 1, id="relay_vault"),
        pytest.param("memory", 1, id="memory"),
        pytest.param("partial_mint", 1, id="partial_mint"),
        pytest.param("replacement", 2, id="replacement"),
        pytest.param("fence_retry", 1, id="fence_retry"),
    ],
    indirect=["bounded_engine"],
)
async def test_real_exit_failure_stops_every_cleanup_owner(
    bounded_engine,
    owner,
    mask,
    monkeypatch,
    record_property,
):
    engine = bounded_engine
    options = dict(public_exit=True, mask=mask)
    if owner == "registration":
        await exercise_registration(engine, monkeypatch, record_property, **options)
        return
    if owner in {"app_vault", "relay_vault"}:
        await exercise_vault(engine, owner, monkeypatch, record_property, **options)
        return
    if owner == "replacement":
        await exercise_primary(engine, monkeypatch, record_property, **options)
        return
    if owner not in {"memory", "partial_mint", "fence_retry"}:
        await exercise_helper(engine, owner, monkeypatch, record_property, **options)
        return

    source = async_sessionmaker(engine)
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(source))
    fault = ExitFault(owner)
    events = []
    faulted = []
    if owner == "memory":
        async with source.begin() as setup:
            tenant_id = (await make_tenant(setup)).id
        agent_id = uuid.uuid4()

        async def create(*args, **kwargs):
            events.append("create memory")
            return SimpleNamespace(id="memstore_test")

        async def delete(*args, **kwargs):
            events.append("delete memory")

        monkeypatch.setattr(memory_resource, "create_memory_store", create)
        monkeypatch.setattr(memory_resource, "delete_memory_store", delete)

        async def operation():
            await memory_resource.ensure_memory_store_and_mount(
                None,
                factory,
                tenant_id=tenant_id,
                agent_id=agent_id,
                agent_name="example",
            )

        expected_events = ["create memory"]
    elif owner == "partial_mint":
        tenant_id, agent_id = await _two_groups(source)
        monkeypatch.setattr(github_app_session, "build_app_jwt", lambda *_a, **_kw: "fixture")
        fernet = make_fernet()

        def respond(request):
            events.append(request.method)
            if events == ["POST"]:
                return httpx.Response(201, json={"token": "token-1"})
            if events == ["POST", "POST"]:
                return httpx.Response(503)
            return httpx.Response(204)

        async def operation():
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                await github_app_session.prepare_app_access(
                    factory,
                    client,
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    account_id=None,
                    provisional_session_id="test-session",
                    config=GithubAppSettings(app_id="123", private_key=SecretStr("fixture")),
                    fernet=fernet,
                    cache=PermissionCache(),
                )

        expected_events = ["POST", "POST"]
    else:
        primary = FenceUnavailable(asyncio.get_running_loop().time() + 1)

        async def fail_fence():
            async with factory.begin() as db:
                await db.scalar(text("SELECT 1"))
                events.append("fence acquisition")
                raise primary

        async def operation():
            await retry_fences(masked_operation(boundary, fail_fence, mask))

        expected_events = ["fence acquisition"]

    patch_public_transaction(
        monkeypatch,
        fault,
        lambda: events == expected_events,
        faulted,
        enabled=True,
    )
    operation_to_observe = (
        operation if owner == "fence_retry" else masked_operation(boundary, operation, mask)
    )
    result = await observe(engine, factory, operation_to_observe)
    result.record(record_property, f"owner={owner}; events={events}; fault hits={len(faulted)}")
    if baseline():
        assert len(faulted) == 1
        return
    assert result.status == "STOPPED" and events == expected_events and len(faulted) == 1
    if owner == "fence_retry":
        assert result.error is primary and isinstance(primary.__cause__, ReleaseFailed)
    elif owner == "partial_mint":
        assert isinstance(result.error, github_app_session.GitHubTokenMintUnavailable)
    else:
        assert result.error is fault


@pytest.mark.parametrize("bounded_engine", [1, 2], indirect=True)
async def test_availability_during_healthy_attempt(bounded_engine, monkeypatch, record_property):
    """Measure production-shaped sequential holders and a deliberately held public exit."""
    from contextlib import AsyncExitStack

    from daimon.core.session_exit import protect
    from daimon.core.session_preparation_stages import lock_preparation

    engine = bounded_engine
    source = async_sessionmaker(engine)
    maker = protect(source)
    reserved = engine.pool.size() - 1
    counts, peaks = [], []
    closing, proceed = asyncio.Event(), asyncio.Event()
    original_exit = AsyncSessionTransaction.__aexit__
    held_session = None

    def checkout(*_):
        peaks.append(engine.pool.checkedout())

    async def exit_transaction(transaction, *triple):
        if transaction.session is held_session:
            closing.set()
            await wait(proceed)
        await original_exit(transaction, *triple)

    async def run():
        nonlocal held_session
        async with maker() as db:
            for _ in range(2):
                assert await db.scalar(text("SELECT 1")) == 1
                await db.commit()
                counts.append(engine.pool.checkedout() - reserved)
        async with maker.begin() as held_session:
            assert await held_session.scalar(text("SELECT 1")) == 1

    event.listen(engine.pool, "checkout", checkout)
    try:
        async with AsyncExitStack() as stack:
            if reserved:
                holder = await stack.enter_async_context(source())
                await lock_preparation(
                    holder,
                    tenant_id=uuid.uuid4(),
                    platform="example",
                    thread_id="availability",
                    account_id=uuid.uuid4(),
                )
            with monkeypatch.context() as patch:
                patch.setattr(AsyncSessionTransaction, "__aexit__", exit_transaction)
                task = asyncio.create_task(observe(engine, maker, run, reserved=reserved))
                try:
                    await wait(closing)
                    during_exit = engine.pool.checkedout()
                    assert not task.done()
                finally:
                    proceed.set()
                result = await join(task)
    finally:
        event.remove(engine.pool, "checkout", checkout)

    result.record(
        record_property,
        f"holder={reserved}, during exit={during_exit}, between transactions={counts}, "
        f"checkout sequence (includes fresh probe)={peaks}, after holder={engine.pool.checkedout()}",
    )
    assert result.status == ("ORDINARY" if baseline() else "RELEASED")
    assert during_exit == reserved + 1 and counts == [0, 0]
    assert peaks == ([1] if reserved else []) + [reserved + 1] * 4
    assert engine.pool.checkedout() == 0
