"""Factory construction, placement rebind and ownership of test connections."""

import asyncio

import pytest
from daimon.core.db import build_session_factory, read_only_snapshot
from daimon.core.place_decision import _own_factory
from daimon.core.session_exit import on_engine, ordinary_factory, protect
from sqlalchemy import event, text
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

from .evidence import assert_permanent, baseline, observe, select_fresh

pytestmark = pytest.mark.asyncio(loop_scope="session")


class ExitFailure(Exception):
    pass


@pytest.mark.parametrize("shape", ["connection", "production", "committing"])
async def test_rebind_retains_protection(
    db_engine, db_session_factory, committing_sessionmaker, shape, monkeypatch, record_property
):
    if shape == "production":
        source = build_session_factory(db_engine, crypto_keys=("test-key",), allow_plaintext=False)
    elif shape == "committing":
        source = committing_sessionmaker
    else:
        source = db_session_factory

    guarded = protect(source)
    owned = _own_factory(guarded)
    if shape == "connection":
        assert owned is not guarded
        assert ordinary_factory(owned).kw["bind"] is db_engine
    else:
        assert owned is guarded
        owned = on_engine(owned, db_engine)
    assert owned.class_ is guarded.class_
    assert owned.kw["expire_on_commit"] is False
    if shape == "production":
        assert owned.kw["info"] == {"crypto_keys": ("test-key",), "crypto_allow_plaintext": False}

    async with asyncio.timeout(2), owned.begin() as session:
        maker_class = type(session) is owned.class_
        assert await session.scalar(text("SELECT 1")) == 1

    connection = None
    reserved = db_engine.pool.checkedout()

    subject = None
    original_close = AsyncSession.close

    async def fail(session):
        if session is subject:
            raise ExitFailure("session close")
        await original_close(session)

    def fail_return(*args, **kwargs):
        raise ExitFailure("physical return")

    async def run():
        nonlocal connection, subject
        async with read_only_snapshot(owned) as session:
            subject = session
            assert type(session) is owned.class_
            connection = await session.connection()
            patch.setattr(connection.sync_connection, "invalidate", fail_return)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "close", fail)
            result = await observe(db_engine, owned, run, reserved=reserved, fresh_limit=0.075)
        if result.status == "STOPPED":
            assert_permanent(owned, guarded)
    finally:
        if connection is not None:
            async with asyncio.timeout(2):
                await connection.close()
    result.record(
        record_property,
        f"maker.begin uses the guarded class={maker_class}, fixture close count={db_engine.pool.checkedout()}/{reserved}",
    )
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_rebind_preserves_typed_options(bounded_engine, record_property):
    source = async_sessionmaker(
        bounded_engine,
        class_=AsyncSession,
        autoflush=False,
        expire_on_commit=False,
        info={"crypto_keys": ("test-key",), "crypto_allow_plaintext": False},
    )
    guarded = protect(source)
    clone = on_engine(guarded, bounded_engine)
    async with asyncio.timeout(2), clone() as session:
        assert type(session) is guarded.class_
        assert session.bind is bounded_engine
        assert not session.autoflush
        assert not session.sync_session.expire_on_commit
        assert session.info == {"crypto_keys": ("test-key",), "crypto_allow_plaintext": False}
        assert await session.scalar(text("SELECT 1")) == 1
    assert bounded_engine.pool.checkedout() == 0
    assert await select_fresh(bounded_engine)
    record_property("outcome", "RELEASED")
    record_property(
        "detail",
        "Rebound session preserved bind, class, autoflush, expiration and crypto info and returned its checkout",
    )


async def test_refuses_custom_session_begin_before_acquiring(db_engine, record_property):
    class CustomSession(AsyncSession):
        def begin(self):
            raise AssertionError("custom begin must not run")

    source = async_sessionmaker(db_engine, class_=CustomSession)
    if baseline():
        with pytest.raises(AssertionError, match="custom begin must not run"):
            async with source.begin():
                pytest.fail("custom begin fault was bypassed")
        record_property("detail", "ordinary maker reached custom begin before checkout")
        return
    with pytest.raises(TypeError, match="unsupported session transaction implementation"):
        protect(source)
    record_property(
        "detail", "Custom AsyncSession.begin refused at protection before invocation or checkout"
    )


async def test_rebind_preserves_or_refuses_custom_factory_begin(db_engine, record_property):
    class CustomFactory(async_sessionmaker):
        def begin(self):
            raise ExitFailure("custom factory begin")

    async with asyncio.timeout(2), db_engine.connect() as connection:
        source = CustomFactory(connection)
        try:
            guarded = protect(source)
        except TypeError as error:
            record_property(
                "detail",
                f"Refused at protection with {error!s}, before custom begin or another checkout",
            )
            return
        with pytest.raises(ExitFailure, match="^custom factory begin$"):
            async with guarded.begin():
                pytest.fail("the source factory's custom begin was bypassed")
        if baseline():
            async with _own_factory(guarded).begin() as session:
                assert await session.scalar(text("SELECT 1")) == 1
            record_property(
                "detail", "ordinary custom begin raised; engine rebind ran one normal query"
            )
            return
        with pytest.raises((ExitFailure, TypeError)):
            async with _own_factory(guarded).begin() as session:
                assert await session.scalar(text("SELECT 1")) == 1
        record_property("detail", "Preserved custom begin both before and after the rebind")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_refuses_custom_factory_call_before_checkout(bounded_engine, record_property):
    calls = []

    class CustomFactory(async_sessionmaker):
        def __call__(self, **kw):
            calls.append("custom call")
            return super().__call__(**kw)

    try:
        guarded = protect(CustomFactory(bounded_engine))
    except TypeError as error:
        assert not calls and bounded_engine.pool.checkedout() == 0
        record_property(
            "detail",
            f"Refused at protection with {error!s}, without invoking custom call or checking out",
        )
        return
    async with asyncio.timeout(2), guarded.begin() as session:
        assert await session.scalar(text("SELECT 1")) == 1
    assert bounded_engine.pool.checkedout() == 0 and await select_fresh(bounded_engine)
    record_property("outcome", "RELEASED")
    record_property("detail", f"Factory accepted and returned the checkout, calls={calls}")
    assert baseline(), "custom factory was invoked instead of being refused at protection"


@pytest.mark.parametrize("mode", ["custom_router", "multiple_binds", "local_bind_override"])
@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_refuses_custom_sync_routing(bounded_engine, mode, record_property):
    route_calls = []

    class Router(Session):
        def get_bind(self, *args, **kwargs):
            route_calls.append("custom routing")
            return super().get_bind(*args, **kwargs)

    options = {
        "custom_router": {"sync_session_class": Router},
        "multiple_binds": {"binds": {Session: bounded_engine}},
        "local_bind_override": {},
    }
    source = async_sessionmaker(bounded_engine, **options[mode])
    try:
        guarded = protect(source)
        local_options = {"bind": bounded_engine} if mode == "local_bind_override" else {}
        session = guarded(**local_options)
    except TypeError as error:
        assert not route_calls and bounded_engine.pool.checkedout() == 0
        record_property("detail", f"Rejected bind at setup with {error!s}, no checkout")
        return
    async with asyncio.timeout(2), session:
        assert await session.scalar(text("SELECT 1")) == 1
    assert bounded_engine.pool.checkedout() == 0 and await select_fresh(bounded_engine)
    record_property("outcome", "RELEASED")
    record_property(
        "detail", f"Binding accepted and real query returned, routing calls={route_calls}"
    )
    assert baseline(), "custom binding was accepted instead of being refused"


async def test_borrowed_connection_survives_success(
    db_engine, db_session_factory, monkeypatch, record_property
):
    await borrowed_case(db_engine, db_session_factory, False, monkeypatch, record_property)


async def test_borrowed_exit_failure_stops_without_invalidation(
    db_engine, db_session_factory, monkeypatch, record_property
):
    await borrowed_case(db_engine, db_session_factory, True, monkeypatch, record_property)


async def borrowed_case(db_engine, db_session_factory, fault, monkeypatch, record_property):
    """The actual shared fixture connection remains the fixture's responsibility."""
    borrowed = db_session_factory.kw["bind"]
    reserved = db_engine.pool.checkedout()
    guarded = protect(db_session_factory)
    invalidations = []

    subject = None
    original_close = AsyncSession.close

    async def fail_close(session):
        if session is subject:
            raise ExitFailure("borrowed close")
        await original_close(session)

    async def invalidate(_):
        invalidations.append("invalidate")
        raise AssertionError("attempt must not invalidate a borrowed connection")

    async def run():
        nonlocal subject
        async with guarded() as session:
            subject = session
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert await borrowed.scalar(text("SELECT pg_backend_pid()")) == pid

    with monkeypatch.context() as patch:
        if fault:
            patch.setattr(AsyncSession, "close", fail_close)
        patch.setattr(AsyncSession, "invalidate", invalidate)
        result = await observe(db_engine, guarded, run, reserved=reserved)
    async with asyncio.timeout(2):
        assert not borrowed.closed and await borrowed.scalar(text("SELECT 1")) == 1
    result.record(
        record_property,
        "borrowed fixture transaction remains checked out, open and usable by its owner",
    )
    assert not invalidations
    if fault:
        assert result.status == ("ORDINARY" if baseline() else "STOPPED")
        assert_permanent(guarded)
    else:
        assert result.status == ("ORDINARY" if baseline() else "RELEASED")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_execution_releases_between_explicit_commits(bounded_engine, record_property):
    engine = bounded_engine
    guarded = protect(async_sessionmaker(engine))
    checkedout = []
    checkouts = []

    def acquired(*args):
        checkouts.append("checkout")

    event.listen(engine.pool, "checkout", acquired)
    try:
        async with asyncio.timeout(2), guarded() as session:
            for _ in range(2):
                assert await session.scalar(text("SELECT 1")) == 1
                await session.commit()
                checkedout.append(engine.pool.checkedout())
                assert await select_fresh(engine)
    finally:
        event.remove(engine.pool, "checkout", acquired)
    assert checkedout == [0, 0] and len(checkouts) == 4 and engine.pool.checkedout() == 0
    record_property("outcome", "RELEASED")
    record_property(
        "detail",
        "Both explicit commits returned their checkout before the next statement on the same session",
    )


async def test_borrowed_outer_transaction_survives_reset(
    db_engine, db_session_factory, monkeypatch, record_property
):
    borrowed = db_session_factory.kw["bind"]
    reserved = db_engine.pool.checkedout()
    guarded = protect(db_session_factory)
    await borrowed.execute(text("CREATE TEMP TABLE exit_sentinel(value int) ON COMMIT DROP"))
    await borrowed.execute(text("INSERT INTO exit_sentinel VALUES (42)"))
    transaction = borrowed.get_transaction()
    assert transaction is not None
    fault = ExitFailure("subject close")
    original_close = AsyncSession.close
    subject = None
    actions = []

    async def close(session):
        if session is subject:
            raise fault
        await original_close(session)

    def changes_owner(*_):
        actions.append("owner connection changed")

    async def run():
        nonlocal subject
        async with guarded() as subject:
            assert await subject.scalar(text("SELECT value FROM exit_sentinel")) == 42

    events = ("commit", "rollback")
    for event_name in events:
        event.listen(borrowed.sync_connection, event_name, changes_owner)
    event.listen(db_engine.pool, "invalidate", changes_owner)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "close", close)
            result = await observe(db_engine, guarded, run, reserved=reserved, recover=False)
        assert borrowed.get_transaction() is transaction and transaction.is_active
        assert await borrowed.scalar(text("SELECT value FROM exit_sentinel")) == 42
    finally:
        for event_name in events:
            event.remove(borrowed.sync_connection, event_name, changes_owner)
        event.remove(db_engine.pool, "invalidate", changes_owner)
    result.record(
        record_property,
        f"same close error={result.error is fault}, sentinel=42, owner changes={actions}",
    )
    assert result.status == ("ORDINARY" if baseline() else "STOPPED") and not actions


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_refuses_overlapping_attempt_contexts(bounded_engine, record_property):
    engine = bounded_engine
    factory = protect(async_sessionmaker(engine))
    clone = on_engine(factory, engine)
    counts = []
    checkouts = []

    def checkout(*_):
        checkouts.append(1)

    event.listen(engine.pool, "checkout", checkout)
    try:
        async with asyncio.timeout(1), factory() as first:
            assert await first.scalar(text("SELECT 1")) == 1
            for second in (factory, clone):
                if baseline():
                    with pytest.raises(PoolTimeout):
                        async with second.begin() as overlapping:
                            await overlapping.scalar(text("SELECT 1"))
                else:
                    with pytest.raises(RuntimeError, match="creation session still active"):
                        async with second.begin():
                            pytest.fail("overlapping context entered")
                counts.append(engine.pool.checkedout())
            assert checkouts == [1]
        counts.append(engine.pool.checkedout())
        async with asyncio.timeout(1), clone.begin() as next_session:
            assert await next_session.scalar(text("SELECT 1")) == 1
    finally:
        event.remove(engine.pool, "checkout", checkout)
    record_property(
        "detail",
        f"counts after both refusals, first exit, clone exit={counts + [engine.pool.checkedout()]}; "
        f"{'pool refused overlapping queries' if baseline() else 'guard refused before acquisition'}",
    )
    assert counts == [1, 1, 0] and checkouts == [1, 1] and engine.pool.checkedout() == 0
