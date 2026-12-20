"""The protected personal-read boundary on real, committing connections."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from types import SimpleNamespace
from uuid import UUID

import pytest
from daimon.core import door_execution, session_fence_retry
from daimon.core._models import Account, ErasedAccount, PlatformPrincipal, Tenant
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.session_preparation_gate import pool_headroom
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import DBAPIError, MultipleResultsFound, OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

pytestmark = pytest.mark.asyncio(loop_scope="session")


@dataclass(frozen=True)
class PersonalReader:
    engine: AsyncEngine
    sessions: door_execution.Sessions
    tenant_id: UUID
    account_id: UUID
    principal_id: UUID

    def read(self, *, user_id: str = "42", deadline: float | None = None):
        return door_execution.locked_personal_read(
            self.sessions,
            tenant_id=self.tenant_id,
            account_id=self.account_id,
            principal_id=self.principal_id,
            platform_user_id=user_id,
            deadline=asyncio.get_running_loop().time() + 3 if deadline is None else deadline,
        )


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


async def _read_marker(locked: door_execution.LockedPersonalRead, account_id: UUID) -> str:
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
    start = AsyncConnection.start

    async def hold_second(connection, *args, **kwargs):
        if asyncio.current_task() is owner and reader.engine.pool.checkedout() == 1:
            second_checkout.set()
            await release_checkout.wait()
        return await start(connection, *args, **kwargs)

    async def read():
        async with decision as locked:
            assert await _read_marker(locked, reader.account_id) == "user", "The read must finish"

    monkeypatch.setattr(AsyncConnection, "start", hold_second)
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
        "child-outer",
        "child-commit",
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
                if use == "child-exit":
                    context = locked.snapshot()
                    await context.__aenter__()

                    async def finish() -> None:
                        await context.__aexit__(None, None, None)

                    def no_probe(*_args: object) -> None:
                        pytest.fail("A child must be refused before the probe")

                    with monkeypatch.context() as patch:
                        patch.setattr(AsyncSession, "execute", no_probe)
                        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                            await asyncio.create_task(finish())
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


async def test_personal_fence_retry_releases_every_resource_first(
    two_connection_reader: PersonalReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = two_connection_reader
    engine = reader.engine
    deadline = asyncio.get_running_loop().time() + 3
    attempts = 0
    retries = 0

    def fail_first_fence(_conn, _cursor, statement, _parameters, _context, _executemany):
        nonlocal attempts
        if "pg_try_advisory_xact_lock_shared" in statement:
            attempts += 1
            if attempts == 1:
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
        if statement == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE":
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
    start = AsyncConnection.start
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
        patch.setattr(AsyncConnection, "start", hold_checkout)
        patch.setattr(AsyncConnection, "close", hold_close)
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            owner = group.create_task(read())
            await reached.wait()
            owner.cancel()
            resume.set()
            with pytest.raises(asyncio.CancelledError):
                await owner
    await _reuse(reader)
