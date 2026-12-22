"""The protected personal-read boundary on real, committing connections."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import pytest
from daimon.core import door_execution, session_fence_retry
from daimon.core._models import Account, ErasedAccount, PlatformPrincipal, Tenant
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.session_preparation_gate import pool_headroom
from daimon.core.stores.domain import Role
from daimon.core.stores.external_ids import ExternalId, link
from daimon.core.stores.identity import PersonalIdentity
from daimon.core.stores.workspace_members import replace_members
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import Connection, event, select, text, update
from sqlalchemy.exc import DBAPIError, MultipleResultsFound, OperationalError, ResourceClosedError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.util import greenlet_spawn

from .test_door_execution import _restart_driver

pytestmark = pytest.mark.asyncio(loop_scope="session")


@dataclass(frozen=True)
class _Probe:
    locked: door_execution.LockedPersonalRead
    outer: AsyncSession
    inner: AsyncSession

    @asynccontextmanager
    async def snapshot(self) -> AsyncIterator[AsyncSession]:
        async with self.locked.snapshot():
            yield self.inner


@dataclass(frozen=True)
class PersonalReader:
    engine: AsyncEngine
    sessions: door_execution.Sessions
    tenant_id: UUID
    account_id: UUID
    principal_id: UUID

    def open(self, *, user_id: str = "42", deadline: float | None = None):
        return door_execution.locked_personal_read(
            self.sessions,
            tenant_id=self.tenant_id,
            account_id=self.account_id,
            principal_id=self.principal_id,
            platform_user_id=user_id,
            deadline=asyncio.get_running_loop().time() + 3 if deadline is None else deadline,
        )

    @asynccontextmanager
    async def read(
        self, *, user_id: str = "42", deadline: float | None = None
    ) -> AsyncIterator[_Probe]:
        # Existing transaction tests deliberately damage the admitted reservations.
        context = self.open(user_id=user_id, deadline=deadline)
        async with context as locked:
            tx = context._use.transaction
            assert tx is not None and tx.state == "unused"
            yield _Probe(locked, tx.original.db, tx.inner)


@pytest.fixture
async def personal_reader(db_committing_engine: AsyncEngine, db_clean) -> PersonalReader:
    sessions = async_sessionmaker(db_committing_engine)
    async with sessions.begin() as writer:
        tenant = await make_tenant(writer, workspace_id="19")
        account = await make_account(writer, tenant=tenant)
        principal = await make_platform_principal(
            writer, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
    return PersonalReader(db_committing_engine, sessions, tenant.id, account.id, principal.id)


@pytest.fixture
async def two_connection_reader(personal_reader: PersonalReader, db_preflight, db_schema: str):
    engine = build_test_engine(db_preflight.url, db_schema, pool_size=2, max_overflow=0)
    try:
        yield replace(personal_reader, engine=engine, sessions=async_sessionmaker(engine))
    finally:
        await engine.dispose()


async def _try_erasure_lock(db: AsyncSession, subject: UUID) -> bool:
    return (
        await db.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"mux-erasure:{subject}"},
        )
    ) is True


async def _read_marker(locked: _Probe, account_id: UUID) -> str:
    async with locked.snapshot() as snapshot:
        return (
            await snapshot.execute(select(Account.role).where(Account.id == account_id))
        ).scalar_one()


async def _reuse(reader: PersonalReader) -> None:
    assert reader.engine.pool.checkedout() == 0, "Both connections must return to the pool"
    async with reader.read() as locked:
        assert await _read_marker(locked, reader.account_id) == "user", "A later read must succeed"


async def test_personal_read_reserves_both_connections_before_erasure_protection(
    personal_reader: PersonalReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = personal_reader
    decision = reader.read()
    second_checkout = asyncio.Event()
    release_checkout = asyncio.Event()
    start = door_execution._Attempt.checkout

    async def hold_second(connection, *args, **kwargs):
        if asyncio.current_task() is owner and reader.engine.pool.checkedout() == 1:
            second_checkout.set()
            await release_checkout.wait()
        return await start(connection, *args, **kwargs)

    async def read():
        async with decision as locked:
            assert await _read_marker(locked, reader.account_id) == "user", "The read must finish"

    monkeypatch.setattr(door_execution._Attempt, "checkout", hold_second)
    async with asyncio.timeout(3), asyncio.TaskGroup() as group:
        owner = group.create_task(read())
        await second_checkout.wait()
        try:
            async with reader.sessions.begin() as probe:
                assert await _try_erasure_lock(probe, reader.account_id), (
                    "The account erasure lock must still be free while checkout B is blocked"
                )
        finally:
            release_checkout.set()


async def test_personal_snapshot_starts_after_protection_and_sees_the_last_commit(
    personal_reader: PersonalReader,
) -> None:
    reader = personal_reader
    marker = select(Account.role).where(Account.id == reader.account_id)
    update_marker = update(Account).where(Account.id == reader.account_id)

    async with reader.read() as locked:
        assert await locked.outer.scalar(text("SHOW transaction_isolation")) == "read committed", (
            "The lock holder must see later commits"
        )
        assert await locked.outer.scalar(text("SHOW transaction_read_only")) == "off", (
            "The lock holder must be read-write"
        )
        async with reader.sessions.begin() as writer:
            await writer.execute(update_marker.values(role="admin"))
        async with locked.snapshot() as snapshot:
            connection = await snapshot.connection()
            assert await snapshot.scalar(text("SHOW transaction_isolation")) == "repeatable read", (
                "The snapshot must have repeatable-read isolation"
            )
            assert await snapshot.scalar(text("SHOW transaction_read_only")) == "on", (
                "The snapshot must be read-only"
            )
            assert await snapshot.scalar(marker) == "admin", (
                "The snapshot must see the latest commit"
            )
            async with reader.sessions.begin() as writer:
                await writer.execute(update_marker.values(role="user"))
            assert await snapshot.scalar(marker) == "admin", (
                "The snapshot must keep its original view"
            )
        assert not connection.in_transaction(), "The snapshot must end before confirmation"
        assert await locked.outer.scalar(marker) == "user", (
            "The lock holder must see the new commit"
        )


async def test_personal_read_locks_the_exact_principal_without_a_turn(
    personal_reader: PersonalReader,
) -> None:
    reader = personal_reader
    async with reader.read() as locked, reader.sessions() as probe:
        assert not await _try_erasure_lock(probe, reader.account_id), "Account erasure must wait"
        assert not await _try_erasure_lock(probe, reader.principal_id), (
            "Principal erasure must wait"
        )
        principal = select(PlatformPrincipal.id).where(PlatformPrincipal.id == reader.principal_id)
        tenant = select(Tenant.id).where(Tenant.id == reader.tenant_id)
        assert await probe.scalar(tenant.with_for_update(skip_locked=True)) is None, (
            "A concurrent writer must skip the protected tenant"
        )
        assert await probe.scalar(principal.with_for_update(skip_locked=True)) is None, (
            "A concurrent writer must skip the original principal"
        )
        assert await _read_marker(locked, reader.account_id) == "user", "No turn is needed to read"

    with pytest.raises(door_execution.ExecutionRefused) as refused:
        async with reader.read(user_id="43"):
            pytest.fail("A different external user must be refused before yield")
    assert refused.value.reason == "changed", "The exact external user must match"
    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with reader.read(deadline=float("nan")):
            pytest.fail("A nonfinite deadline must fail before yield")

    async with reader.sessions.begin() as writer:
        writer.add(ErasedAccount(account_id=reader.account_id))
    with pytest.raises(door_execution.ExecutionRefused, match="^changed$"):
        async with reader.read():
            pytest.fail("An erased account must fail before yield")
    assert reader.engine.pool.checkedout() == 0, "Failed acquisition must release both connections"


@pytest.mark.parametrize("stage", ["snapshot", "body"])
@pytest.mark.parametrize("kind", ["ordinary", "database", "timeout", "lookup", "fence"])
async def test_personal_read_preserves_caller_failure(
    two_connection_reader: PersonalReader, stage: str, kind: str
) -> None:
    reader = two_connection_reader
    error = {
        "ordinary": ValueError("caller"),
        "database": OperationalError("caller calculation", {}, RuntimeError("fixture")),
        "timeout": TimeoutError("caller deadline"),
        "lookup": MultipleResultsFound("caller lookup"),
        "fence": FenceUnavailable(asyncio.get_running_loop().time() + 3),
    }[kind]
    marker = select(Tenant.last_reconcile_error).where(Tenant.id == reader.tenant_id)
    with pytest.raises(type(error)) as raised:
        async with reader.read() as locked:
            await locked.outer.execute(
                update(Tenant)
                .where(Tenant.id == reader.tenant_id)
                .values(last_reconcile_error=kind)
            )
            async with locked.snapshot() as snapshot:
                assert await snapshot.scalar(text("SELECT 42")) == 42, "B must be usable"
                if stage == "snapshot":
                    raise error
            raise error
    assert raised.value is error, "Propagate the caller's own exception"
    await _reuse(reader)
    async with reader.sessions() as observer:
        assert await observer.scalar(marker) is None, "A caller failure must roll back A"


@pytest.mark.parametrize(
    "use",
    [
        "skipped",
        "second",
        "concurrent",
        "child-first",
        "child-session",
        "child-connection",
        "child-exit",
        "child-throw",
        "child-outer",
        "child-commit",
        "child-commit-outer",
        "child-commit-snapshot",
        "during-commit",
        "late-connection",
        "caught",
        "outer-during",
        "outer-rollback",
        "outer-restart",
        "rollback",
        "retired",
        "aborted",
    ],
)
async def test_personal_snapshot_has_one_owner_and_one_completed_entry(
    personal_reader: PersonalReader, use: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = personal_reader
    if use == "retired":
        async with reader.read() as locked:
            await _read_marker(locked, reader.account_id)
        with pytest.raises(door_execution.ExecutionRefused) as refused:
            await _read_marker(locked, reader.account_id)
    else:
        with pytest.raises(door_execution.ExecutionRefused) as refused:
            async with reader.read() as locked:
                if use in {"child-first", "concurrent", "child-exit", "child-throw"}:
                    owner = asyncio.current_task()
                    end = door_execution._Side.end

                    def checked_end(side):
                        if side.db is locked.inner and side.sync.disposer is None:
                            assert asyncio.current_task() is owner
                        return end(side)

                    monkeypatch.setattr(door_execution._Side, "end", checked_end)
                if use == "second":
                    await _read_marker(locked, reader.account_id)
                    with pytest.raises(door_execution.ExecutionRefused) as entry:
                        await _read_marker(locked, reader.account_id)
                    assert entry.value.reason == "invalid", "A second entry must be refused"
                if use == "concurrent":
                    async with locked.snapshot():
                        with pytest.raises(door_execution.ExecutionRefused) as entry:
                            await asyncio.create_task(_read_marker(locked, reader.account_id))
                        assert entry.value.reason == "invalid", "A second task must be refused"
                if use == "child-first":

                    def no_begin(*_args: object) -> None:
                        pytest.fail("A child must be refused before B begins")

                    with monkeypatch.context() as patch:
                        patch.setattr(AsyncSession, "begin", no_begin)
                        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                            await asyncio.create_task(_read_marker(locked, reader.account_id))
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        await _read_marker(locked, reader.account_id)
                if use in {"child-session", "child-connection"}:
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        async with locked.snapshot() as snapshot:
                            assert await snapshot.scalar(text("SELECT 42")) == 42, "Owner reads B"
                            db = snapshot if use == "child-session" else await snapshot.connection()
                            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                                await asyncio.create_task(db.scalar(text("SELECT 43")))
                if use in {"child-exit", "child-throw"}:
                    context = locked.locked.snapshot()
                    await context.__aenter__()

                    async def finish() -> str | None:
                        try:
                            if use == "child-throw":
                                await context.__aexit__(ValueError, ValueError("child"), None)
                            else:
                                await context.__aexit__(None, None, None)
                        except door_execution.ExecutionRefused as error:
                            return error.reason
                        return None

                    def no_probe(*_args: object) -> None:
                        pytest.fail("A failed snapshot must not reach the probe")

                    with monkeypatch.context() as patch:
                        patch.setattr(AsyncSession, "execute", no_probe)
                        assert await asyncio.create_task(finish()) == "invalid"
                        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                            await context.__aexit__(None, None, None)
                if use.startswith("child-commit"):
                    await locked.outer.execute(
                        update(Tenant)
                        .where(Tenant.id == reader.tenant_id)
                        .values(last_reconcile_error=use)
                    )
                if use in {"child-commit-outer", "child-commit-snapshot"}:
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        async with locked.snapshot() as snapshot:
                            db = locked.outer if use == "child-commit-outer" else snapshot
                            connection = await db.connection()
                            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                                await asyncio.create_task(connection.commit())
                if use in {"child-outer", "child-commit", "late-connection"}:
                    async with locked.snapshot() as snapshot:
                        saved = await snapshot.connection()
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        if use == "late-connection":
                            await saved.scalar(text("SELECT 43"))
                        elif use == "child-commit":
                            await asyncio.create_task(locked.outer.commit())
                        else:
                            await asyncio.create_task(locked.outer.scalar(text("SELECT 43")))
                if use == "during-commit":
                    await _read_marker(locked, reader.account_id)
                    commit = AsyncSession.commit

                    async def commit_and_share(db: AsyncSession) -> None:
                        await commit(db)
                        if db is not locked.outer:
                            return
                        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                            await asyncio.create_task(_read_marker(locked, reader.account_id))

                    monkeypatch.setattr(AsyncSession, "commit", commit_and_share)
                if use == "caught":
                    with pytest.raises(ValueError, match="^caller$"):
                        async with locked.snapshot():
                            raise ValueError("caller")
                if use == "outer-during":
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        async with locked.snapshot():
                            await locked.outer.rollback()
                if use in {"outer-rollback", "outer-restart"}:
                    await _read_marker(locked, reader.account_id)
                    if use == "outer-rollback":
                        await locked.outer.rollback()
                    else:
                        connection = await locked.outer.connection()
                        await connection.rollback()
                        await connection.begin()
                if use in {"rollback", "aborted"}:
                    with pytest.raises(door_execution.ExecutionRefused) as exit_refused:
                        async with locked.snapshot() as snapshot:
                            if use == "rollback":
                                await snapshot.rollback()
                            else:
                                with pytest.raises(DBAPIError):
                                    await snapshot.execute(text("SELECT 1 / 0"))
                    assert exit_refused.value.reason == "invalid", "A lost snapshot must be refused"
    assert refused.value.reason == "invalid", "Misuse must invalidate the read"
    await _reuse(reader)
    if use.startswith("child-commit"):
        marker = select(Tenant.last_reconcile_error).where(Tenant.id == reader.tenant_id)
        async with reader.sessions() as observer:
            assert await observer.scalar(marker) is None, "A refused commit must leave no write"


@pytest.mark.parametrize("dirty", [False, True])
async def test_personal_fence_retry_releases_every_resource_first(
    two_connection_reader: PersonalReader, monkeypatch: pytest.MonkeyPatch, dirty: bool
) -> None:
    reader = two_connection_reader
    engine = reader.engine
    deadline = asyncio.get_running_loop().time() + 3
    attempts = 0
    retries = 0
    end = AsyncSession.close
    victim = None

    async def close_session(db):
        await end(db)
        if dirty and db.bind.sync_connection is victim:
            await victim.connection.driver_connection.execute("BEGIN")

    monkeypatch.setattr(AsyncSession, "close", close_session)

    def fail_first_fence(_conn, _cursor, statement, _parameters, _context, _executemany):
        nonlocal attempts, victim
        if "pg_try_advisory_xact_lock_shared" in statement:
            attempts += 1
            if attempts == 1:
                victim = _conn
                raise FenceUnavailable(deadline)

    async def retry_now(_delay: float) -> None:
        nonlocal retries
        retries += 1
        assert engine.pool.checkedout() == 0, "Both checkouts must end before retry"
        async with pool_headroom(reader.sessions):
            assert engine.pool.checkedout() == 0, "The single headroom permit must be available"

    event.listen(engine.sync_engine, "before_cursor_execute", fail_first_fence)
    monkeypatch.setattr(
        session_fence_retry,
        "asyncio",
        SimpleNamespace(
            timeout_at=asyncio.timeout_at,
            get_running_loop=asyncio.get_running_loop,
            sleep=retry_now,
        ),
    )
    if dirty:
        with pytest.raises(door_execution.ExecutionRefused, match="^unavailable$"):
            async with reader.read(deadline=deadline):
                pytest.fail("An unsafe release must stop retry")
        assert (attempts, retries) == (1, 0)
        assert victim.closed and engine.pool.checkedout() == 0
    else:
        async with reader.read(deadline=deadline) as locked:
            assert await _read_marker(locked, reader.account_id) == "user", "The retry must succeed"
        assert (attempts, retries) == (2, 1), "Only the failed acquisition may retry"


async def test_personal_uncertain_commit_never_returns_or_retries(
    personal_reader: PersonalReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = personal_reader
    marker = select(Tenant.last_reconcile_error).where(Tenant.id == reader.tenant_id)
    commit = AsyncSession.commit
    transaction = None
    acquisitions = 0
    commits = 0
    positive = False

    def count_acquisition(_conn, _cursor, statement, _parameters, _context, _executemany):
        nonlocal acquisitions
        if statement.startswith("/* READ COMMITTED */"):
            acquisitions += 1

    async def lose_acknowledgement(db: AsyncSession) -> None:
        nonlocal commits
        await commit(db)
        if db is transaction:
            commits += 1
            raise OperationalError("commit", {}, RuntimeError("acknowledgement lost"))

    monkeypatch.setattr(AsyncSession, "commit", lose_acknowledgement)
    event.listen(reader.engine.sync_engine, "before_cursor_execute", count_acquisition)
    try:
        outcome = None
        try:
            async with reader.read() as locked:
                transaction = locked.outer
                await _read_marker(locked, reader.account_id)
                await transaction.execute(
                    update(Tenant)
                    .where(Tenant.id == reader.tenant_id)
                    .values(last_reconcile_error="committed")
                )
            positive = True
        except door_execution.ExecutionRefused as refused:
            outcome = refused.reason
    finally:
        event.remove(reader.engine.sync_engine, "before_cursor_execute", count_acquisition)

    async with reader.sessions() as observer:
        assert await observer.scalar(marker) == "committed", "The database accepted the commit"
    assert (acquisitions, commits) == (1, 1), "An uncertain commit must never cause another attempt"
    assert (outcome, positive) == ("unavailable", False), (
        "An unacknowledged commit must refuse without returning a positive result"
    )


@pytest.mark.parametrize("stage", ["before-commit", "commit", "cleanup"])
async def test_personal_deadline_covers_commit_and_cleanup(
    two_connection_reader: PersonalReader, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    reader = two_connection_reader
    loop = asyncio.get_running_loop()
    time = loop.time
    deadline = time() + 3
    expired = False
    attempted = False
    outer = outer_connection = None
    commit = AsyncSession.commit
    close = AsyncConnection.close

    async def commit_and_advance(db: AsyncSession) -> None:
        nonlocal attempted, expired
        if db is outer:
            attempted = True
        await commit(db)
        if db is outer and stage == "commit":
            expired = True

    async def close_and_advance(connection: AsyncConnection) -> None:
        nonlocal expired
        await close(connection)
        if connection is outer_connection and stage == "cleanup":
            expired = True

    decision = reader.read(deadline=deadline)
    with monkeypatch.context() as patch:
        patch.setattr(loop, "time", lambda: deadline if expired else time())
        patch.setattr(AsyncSession, "commit", commit_and_advance)
        patch.setattr(AsyncConnection, "close", close_and_advance)
        with pytest.raises(door_execution.ExecutionRefused) as refused:
            async with decision as locked:
                outer = locked.outer
                outer_connection = await outer.connection()
                await _read_marker(locked, reader.account_id)
                if stage == "before-commit":
                    await outer.execute(
                        update(Tenant)
                        .where(Tenant.id == reader.tenant_id)
                        .values(last_reconcile_error="late")
                    )
                    expired = True
        assert expired, f"The clock must reach the deadline at {stage}"
    assert refused.value.reason == "unavailable", f"The deadline includes {stage}"
    # Refusal at the deadline can leave disposal finishing in the background.
    async with asyncio.timeout(3), pool_headroom(reader.sessions):
        assert reader.engine.pool.checkedout() == 0, "Disposal must return both checkouts"
    if stage == "before-commit":
        assert not attempted, "An expired read must not even attempt commit"
        marker = select(Tenant.last_reconcile_error).where(Tenant.id == reader.tenant_id)
        async with reader.sessions() as observer:
            assert await observer.scalar(marker) is None, "The expired write must roll back"


@pytest.mark.parametrize("stage", ["second-checkout", "snapshot", "close"])
async def test_personal_cancelled_owner_releases_both_connections(
    personal_reader: PersonalReader, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    reader = personal_reader
    decision = reader.read()
    reached = asyncio.Event()
    resume = asyncio.Event()
    start = door_execution._Attempt.checkout
    close = AsyncConnection.close
    outer_connection = None

    async def hold():
        reached.set()
        await resume.wait()

    async def hold_checkout(connection, *args, **kwargs):
        if stage == "second-checkout" and reader.engine.pool.checkedout() == 1:
            await hold()
        return await start(connection, *args, **kwargs)

    async def hold_close(connection: AsyncConnection) -> None:
        if stage == "close" and connection is outer_connection:
            await hold()
        await close(connection)

    async def read():
        nonlocal outer_connection
        async with decision as locked:
            outer_connection = await locked.outer.connection()
            async with locked.snapshot() as snapshot:
                assert await snapshot.scalar(text("SELECT 42")) == 42, "The snapshot must be open"
                if stage == "snapshot":
                    await hold()

    with monkeypatch.context() as patch:
        patch.setattr(door_execution._Attempt, "checkout", hold_checkout)
        patch.setattr(AsyncConnection, "close", hold_close)
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            owner = group.create_task(read())
            await reached.wait()
            owner.cancel()
            resume.set()
            with pytest.raises(asyncio.CancelledError):
                await owner
    await _reuse(reader)


@pytest.mark.parametrize("cancel", [False, True])
async def test_refused_commit_during_query(personal_reader, cancel):
    reader = personal_reader
    reached = asyncio.Event()
    refused = asyncio.Event()
    key = "hashtextextended(current_schema() || 'child-commit', 0)"

    def notice(_raw, message):
        if message.message == "owner running":
            reached.set()

    async with reader.sessions() as blocker:
        await blocker.execute(text(f"SELECT pg_advisory_xact_lock({key})"))
        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
            async with reader.read() as locked:
                await _read_marker(locked, reader.account_id)
                conn = await locked.outer.connection()
                raw = (await conn.get_raw_connection()).driver_connection
                raw.add_log_listener(notice)

                async def child():
                    await reached.wait()
                    if cancel:
                        asyncio.get_running_loop().call_soon(asyncio.current_task().cancel)
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        await conn.commit()
                    assert not raw.is_closed() and raw.is_in_transaction()
                    refused.set()
                    if cancel:
                        await asyncio.Future()

                async def release():
                    try:
                        task = asyncio.create_task(child())
                        if cancel:
                            with pytest.raises(asyncio.CancelledError):
                                await task
                        else:
                            await task
                    finally:
                        await blocker.rollback()

                waiter = asyncio.create_task(release())
                try:
                    await conn.execute(
                        text(
                            "DO $$ BEGIN RAISE INFO 'owner running'; "
                            f"PERFORM pg_advisory_xact_lock({key}); END; $$"
                        )
                    )
                finally:
                    raw.remove_log_listener(notice)
                    if not reached.is_set():
                        waiter.cancel()
                    await waiter
                assert refused.is_set(), "The refusal must precede the next suspension"
                await conn.rollback()
                with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                    await conn.scalar(text("SELECT 1"))
        assert raw.is_closed()
    await _reuse(reader)


@pytest.mark.parametrize("side", ["outer", "snapshot"])
async def test_child_session_cannot_start_flush(personal_reader, side):
    reader = personal_reader
    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with reader.read() as locked, locked.snapshot() as snapshot:
            db = locked.outer if side == "outer" else snapshot
            conn = await db.connection()
            db.add(ErasedAccount(account_id=reader.account_id))

            def fail_flush(*_args):
                pytest.fail("A child reached flush")

            event.listen(db.sync_session, "before_flush", fail_flush)
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await asyncio.create_task(db.commit())
            assert conn.in_transaction()
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await conn.scalar(text("SELECT 1"))
    await _reuse(reader)


@pytest.mark.parametrize(
    "fault",
    [
        "inactive",
        "server",
        "registered",
        "adapter",
        "early-close",
        "lost",
        "invalidate",
        "cancel-discard",
        "cancel-close",
        "dirty-snapshot",
    ],
)
async def test_reserved_return(personal_reader, monkeypatch, fault):
    reader = personal_reader
    close = AsyncConnection.close
    invalidate = AsyncConnection.invalidate
    fired = False

    async def interrupt(conn, *args, **kwargs):
        nonlocal fired
        if conn is target and not fired:
            fired = True
            if fault == "cancel-discard":
                fired = raw.is_closed()  # Must be dead before pool bookkeeping.
            raise asyncio.CancelledError
        original = close if fault == "cancel-close" else invalidate
        await original(conn, *args, **kwargs)

    with pytest.raises(door_execution.ExecutionRefused):
        async with reader.read() as locked:
            if fault == "dirty-snapshot":
                async with locked.snapshot() as snapshot:
                    target = await snapshot.connection()
                    raw = (await target.get_raw_connection()).driver_connection
                    end = AsyncSession.close

                    async def leave_open(db):
                        await end(db)
                        if db is snapshot:
                            await raw.execute("BEGIN")

                    monkeypatch.setattr(AsyncSession, "close", leave_open)
                pytest.fail("B must be clean before A can commit")

            await _read_marker(locked, reader.account_id)
            target = await locked.outer.connection()
            proxy = await target.get_raw_connection()
            raw = proxy.driver_connection
            if fault == "cancel-close":
                monkeypatch.setattr(AsyncConnection, "close", interrupt)
            elif fault == "lost":
                raw.terminate()
            elif fault == "invalidate":
                await target.invalidate()
                await target.rollback()
                with pytest.raises(ResourceClosedError):
                    await target.scalar(text("SELECT 1"))
            else:
                if fault in {"inactive", "server", "registered", "adapter"}:
                    await target.rollback()
                    if fault == "inactive":
                        await target.begin()
                    elif fault == "server":
                        await raw.execute("BEGIN")
                    elif fault == "registered":
                        raw._top_xact = raw.transaction()
                    else:
                        proxy.dbapi_connection._transaction = raw.transaction()
                if fault in {"inactive", "early-close", "cancel-discard"}:
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        await asyncio.create_task(target.commit())
                if fault == "early-close":
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        await target.close()
                    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                        await target.run_sync(lambda sync: sync.close())
                    assert proxy.is_valid
                if fault == "cancel-discard":
                    monkeypatch.setattr(AsyncConnection, "invalidate", interrupt)
    assert fired == fault.startswith("cancel-")
    assert raw.is_closed(), "An unsafe checkout must be discarded"
    await _reuse(reader)


@pytest.mark.parametrize("operation", ["begin", "statement", "commit", "rollback"])
@pytest.mark.parametrize("cancel", [False, True])
async def test_interrupted_driver_call(personal_reader, monkeypatch, operation, cancel):
    reader = personal_reader
    reached = False
    raw = None

    async def interrupt():
        nonlocal reached
        reached = True
        if cancel:
            asyncio.get_running_loop().call_soon(asyncio.current_task().cancel)
            await asyncio.Future()
        raise OperationalError(operation, {}, RuntimeError("fixture"))

    async def read():
        nonlocal raw
        async with reader.read() as locked:
            await _read_marker(locked, reader.account_id)
            conn = await locked.outer.connection()
            proxy = await conn.get_raw_connection()
            raw = proxy.driver_connection
            adapter = proxy.dbapi_connection
            execute = type(raw).execute
            prepare = type(adapter)._prepare

            async def fail_control(driver, query, *args, **kwargs):
                if driver is raw and query.lower().startswith(operation):
                    await interrupt()
                return await execute(driver, query, *args, **kwargs)

            async def fail_statement(db, *args, **kwargs):
                if db is adapter:
                    await interrupt()
                return await prepare(db, *args, **kwargs)

            monkeypatch.setattr(type(raw), "execute", fail_control)
            if operation == "statement":
                monkeypatch.setattr(type(adapter), "_prepare", fail_statement)
            if operation in {"begin", "rollback"}:
                await conn.rollback()
            if operation == "begin":
                # Exercise a driver BEGIN failure without asking the owner to
                # admit caller SQL on a replacement SQLAlchemy transaction.
                cursor = adapter.cursor()
                try:
                    await greenlet_spawn(cursor.execute, "SELECT 1")
                finally:
                    cursor.close()
            elif operation == "commit":
                await conn.commit()
            else:
                await conn.execute(text("SELECT 1"))

    with pytest.raises(asyncio.CancelledError if cancel else OperationalError):
        await asyncio.create_task(read())
    assert reached
    assert raw.is_closed() or (not raw.is_in_transaction() and raw._top_xact is None)
    if operation in {"begin", "commit", "rollback"}:
        assert raw.is_closed()
    await _reuse(reader)


@pytest.mark.parametrize("kind", ["batch", "cursor", "savepoint", "flush"])
async def test_refused_statement_paths(personal_reader, kind):
    reader = personal_reader
    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with reader.read() as locked:
            await _read_marker(locked, reader.account_id)
            conn = await locked.outer.connection()
            raw = (await conn.get_raw_connection()).driver_connection

            async def child():
                if kind == "batch":
                    await conn.execute(
                        ErasedAccount.__table__.insert().returning(ErasedAccount.account_id),
                        [{"account_id": UUID(int=i)} for i in (1, 2)],
                    )
                elif kind == "cursor":
                    await conn.run_sync(
                        lambda c: c._cursor_execute(c.connection.cursor(), "SELECT 1", ())
                    )
                elif kind == "savepoint":
                    await conn.begin_nested()
                else:
                    locked.outer.add(ErasedAccount(account_id=reader.account_id))
                    await locked.outer.flush()

            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await asyncio.create_task(child())
    assert raw.is_closed() or (not raw.is_in_transaction() and raw._top_xact is None)
    await _reuse(reader)


def _identity(reader: PersonalReader) -> PersonalIdentity:
    return PersonalIdentity(
        reader.tenant_id, reader.account_id, reader.principal_id, "discord", "19", "42"
    )


async def test_personal_identity_lock(personal_reader: PersonalReader) -> None:
    reader = personal_reader
    async with reader.sessions.begin() as writer:
        await replace_members(
            writer,
            tenant_id=reader.tenant_id,
            members={"42": False},
            workspace_name="Example",
            now=datetime(2026, 12, 13, tzinfo=UTC),
        )
    async with reader.open() as locked:
        public = {name for name in dir(locked) if not name.startswith("_")}
        assert public == {
            "lock_key",
            "lock_cli",
            "lock_hub",
            "lock_identity",
            "snapshot",
            "evidence",
        }
        await locked.lock_identity(_identity(reader))
        async with reader.sessions() as probe:
            account = select(Account.id).where(Account.id == reader.account_id)
            assert await probe.scalar(account.with_for_update(skip_locked=True)) is None
        async with locked.snapshot() as snapshot:
            assert await snapshot.role() is Role.USER
            assert await snapshot.email() is None
    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        await snapshot.role()

    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with reader.open() as locked:
            other = replace(_identity(reader), principal_id=UUID(int=0))
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await locked.lock_identity(other)
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                async with locked.snapshot():
                    pytest.fail("A mismatched identity must prevent snapshot entry")


async def test_personal_credential_requires_original_transaction(personal_reader, monkeypatch):
    async def unexpected(_session):
        pytest.fail("A credential reached the database clock after rollback")

    refused = door_execution.ExecutionRefused
    with pytest.raises(refused, match="^invalid$"):
        async with personal_reader.read() as probe:
            await probe.outer.rollback()
            with monkeypatch.context() as patch, pytest.raises(refused, match="^invalid$"):
                patch.setattr(door_execution.mux_state, "database_clock", unexpected)
                await probe.locked.lock_hub(datetime(2099, 1, 1, tzinfo=UTC))
    await _reuse(personal_reader)


async def test_personal_snapshot_surface(personal_reader, monkeypatch):
    reader = personal_reader
    address = "member@example.org"

    def unexpected(*_args, **_kwargs):
        pytest.fail("A saved operation reached the database API")

    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with reader.open() as locked:
            async with locked.snapshot() as snapshot:
                public = {name for name in dir(snapshot) if not name.startswith("_")}
                assert public == {"role", "email"}
                saved = snapshot.role
                assert await saved() is Role.USER
                async with reader.sessions.begin() as writer:
                    change = update(Account).where(Account.id == reader.account_id)
                    await writer.execute(change.values(role="admin"))
                    await link(
                        writer,
                        tenant_id=reader.tenant_id,
                        account_id=reader.account_id,
                        tie=ExternalId(
                            "email", address, "imported", platform="discord", platform_user_id="42"
                        ),
                    )
                assert await saved() is Role.USER
                assert await snapshot.email() is None
            with monkeypatch.context() as patch:
                patch.setattr(AsyncSession, "execute", unexpected)
                with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                    await saved()
    async with reader.open() as fresh, fresh.snapshot() as view:
        assert await view.role() is Role.ADMIN
        assert await view.email() == address


@pytest.mark.parametrize("name", ["lock_identity", "role", "email", "evidence"])
async def test_personal_child_stops_before_query(personal_reader, monkeypatch, name):
    from daimon.core.personal_access import PersonalEvidenceRequest

    from .test_personal_access import _request_values

    reader = personal_reader
    identity = _identity(reader)
    async with reader.sessions.begin() as writer:
        await replace_members(
            writer,
            tenant_id=reader.tenant_id,
            members={"42": False},
            workspace_name="Example",
            now=datetime(2026, 12, 13, tzinfo=UTC),
        )

    def unexpected(*_args, **_kwargs):
        pytest.fail("A child reached the database API")

    async def child(target, *args):
        method = getattr(target, name, None)
        assert callable(method), f"Missing owned operation {name}"
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "execute", unexpected)
            patch.setattr(AsyncSession, "begin", unexpected)
            patch.setattr(asyncpg.Connection, "fetchval", unexpected)
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await asyncio.create_task(method(*args))

    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with reader.open() as locked:
            await locked.lock_identity(identity)
            if name in ("lock_identity", "evidence"):
                argument = (
                    identity
                    if name == "lock_identity"
                    else PersonalEvidenceRequest(**_request_values(identity))
                )
                await child(locked, argument)
                with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                    async with locked.snapshot():
                        pytest.fail("Child misuse must prevent snapshot entry")
            else:
                with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                    async with locked.snapshot() as snapshot:
                        await child(snapshot)
    await _reuse(reader)


@pytest.mark.parametrize(
    "stage",
    ["credential", "role", "outer-during", "snapshot", "outer", "null", "aborted"],
)
async def test_personal_driver_restart(two_connection_reader: PersonalReader, stage: str) -> None:
    reader = two_connection_reader
    connections: dict[str, Connection] = {}
    statements: list[str] = []

    def observe(
        connection: Connection,
        cursor: object,
        statement: str,
        params: object,
        context: object,
        many: bool,
    ) -> None:
        statements.append(statement)
        if statement.startswith("/* READ COMMITTED */"):
            connections["outer"] = connection
        elif statement.startswith("/* REPEATABLE READ */"):
            connections["snapshot"] = connection

    engine = reader.engine.sync_engine
    event.listen(engine, "after_cursor_execute", observe)
    try:
        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
            async with reader.open() as locked:
                outer = connections["outer"]
                if stage == "credential":
                    await greenlet_spawn(_restart_driver, outer)
                    before = len(statements)
                    try:
                        await locked.lock_hub(datetime(2099, 1, 1, tzinfo=UTC))
                        pytest.fail("The replacement acquired a credential")
                    finally:
                        assert len(statements) == before

                async with locked.snapshot() as view:
                    inner = connections["snapshot"]
                    assert inner is not outer
                    if stage in ("role", "outer-during"):
                        target = inner if stage == "role" else outer
                        await greenlet_spawn(_restart_driver, target)
                        before = len(statements)
                        try:
                            await view.role()
                            pytest.fail("The replacement returned the account role")
                        finally:
                            assert len(statements) == before
                    assert await view.role() is Role.USER
                    if stage == "snapshot":
                        await greenlet_spawn(_restart_driver, inner)

                if stage == "snapshot":
                    pytest.fail("The replacement snapshot completed")
                if stage in ("outer", "null"):
                    await greenlet_spawn(_restart_driver, outer, stage == "outer")
                elif stage == "aborted":
                    with pytest.raises(DBAPIError):
                        await greenlet_spawn(outer.exec_driver_sql, "SELECT 1 / 0")
    finally:
        event.remove(engine, "after_cursor_execute", observe)

    assert reader.engine.pool.checkedout() == 0
    async with reader.open() as locked, locked.snapshot() as view:
        assert await view.role() is Role.USER
    assert reader.engine.pool.checkedout() == 0
