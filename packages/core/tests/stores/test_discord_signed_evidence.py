import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from secrets import randbits
from uuid import UUID

import pytest
from daimon.core.member_reloads import MemberState
from daimon.core.signed_contents import ScanFacts
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.discord_gateway_lease import DISCORD_GATEWAY_LOCK_KEY
from daimon.core.stores.discord_raw_facts import Member, RawFacts, replace_raw_facts
from daimon.core.stores.discord_signed_evidence import (
    CertificationSample,
    EvidenceRefusal,
    grant,
    mirror_matches,
    renew,
    sample,
    withdraw,
)
from daimon.core.stores.workspace_members import replace_members, upsert_member
from daimon.testing.factories import make_tenant
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_DIGEST = bytes.fromhex("01" * 32)
type _Checkpoint = Callable[[str, datetime | None], Awaitable[None]]


def _at(seconds: int) -> datetime:
    return _NOW + timedelta(seconds=seconds)


async def _clock(session: AsyncSession, seconds: int) -> None:
    await session.execute(
        text("""
        SELECT set_config('search_path', current_schema() || ', pg_catalog, public', true),
               set_config('test.evidence_clock', :now, true)
    """),
        {"now": _at(seconds).isoformat()},
    )


@pytest.fixture
async def sessions(
    db_clean: None, db_committing_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        await session.execute(
            text("""
            CREATE OR REPLACE FUNCTION clock_timestamp() RETURNS timestamptz LANGUAGE sql
            AS $$ SELECT current_setting('test.evidence_clock')::timestamptz $$
        """)
        )
    return sessions


@pytest.fixture
async def installation(sessions: async_sessionmaker[AsyncSession]) -> tuple[UUID, int]:
    owner = randbits(62)
    async with sessions.begin() as seed:
        tenant = await make_tenant(seed, workspace_id="10")
        generation = await publish_facts(
            seed, tenant_id=tenant.id, rooms={}, now=_at(-2), fresh_until=_at(400)
        )
        assert generation == 1, "the first ordinary publication uses generation one"
        await replace_raw_facts(
            seed,
            tenant_id=tenant.id,
            generation=generation,
            facts=RawFacts("10", "2"),
            now=_at(-2),
        )
        await seed.execute(
            text("""
            INSERT INTO discord_gateway_lease (id, holder_owner_key, acquired_at)
            VALUES (1, :owner, :acquired)
        """),
            {"owner": owner, "acquired": _at(-1)},
        )
    return tenant.id, owner


@pytest.fixture
async def authority(
    sessions: async_sessionmaker[AsyncSession], installation: tuple[UUID, int]
) -> AsyncIterator[tuple[UUID, int]]:
    _, owner = installation
    async with sessions.begin() as backend:
        await backend.execute(
            text("SELECT pg_advisory_xact_lock(:gateway), pg_advisory_xact_lock(:owner)"),
            {"gateway": DISCORD_GATEWAY_LOCK_KEY, "owner": owner},
        )
        yield installation


async def _sample(
    sessions: async_sessionmaker[AsyncSession], owner: int, seconds: int = 0
) -> CertificationSample:
    async with sessions.begin() as session:
        await _clock(session, seconds)
        basis = await sample(session, owner_key=owner)
        assert isinstance(basis, CertificationSample), "the owner can start a fresh scan"
        assert basis.scan_started_at == _at(seconds), "the scan uses the sampled database clock"
        return basis


async def _grant(
    session: AsyncSession,
    authority: tuple[UUID, int],
    basis: CertificationSample,
    seconds: int = 2,
    **options: _Checkpoint,
) -> EvidenceRefusal | None:
    tenant_id, owner = authority
    return await grant(
        session,
        tenant_id=tenant_id,
        sample=basis,
        generation=1,
        owner_key=owner,
        bot_user_id="11",
        contents_sha256=_DIGEST,
        scan_facts=ScanFacts({"20": "100"}, ()),
        confirmed_at=_at(seconds),
        **options,
    )


async def _renew(
    session: AsyncSession,
    authority: tuple[UUID, int],
    certification: int,
    seconds: int,
    **options: _Checkpoint,
) -> EvidenceRefusal | None:
    tenant_id, owner = authority
    return await renew(
        session,
        tenant_id=tenant_id,
        certification=certification,
        generation=1,
        owner_key=owner,
        confirmed_at=_at(seconds),
        **options,
    )


async def _row(sessions: async_sessionmaker[AsyncSession], tenant_id: UUID) -> tuple[object, ...]:
    async with sessions() as session:
        row = (
            await session.execute(
                text("""
            SELECT certification, generation, holder_owner_key, bot_user_id, contents_sha256,
                   scan_facts, scan_started_at, confirmed_at, scan_facts IS NULL
            FROM discord_signed_evidence WHERE tenant_id = :tenant
        """),
                {"tenant": tenant_id},
            )
        ).one()
        return tuple(row)


@pytest.mark.parametrize("defect", ["split", "shared"])
async def test_gateway_and_owner_locks_must_be_exclusive_on_one_backend(
    sessions: async_sessionmaker[AsyncSession], installation: tuple[UUID, int], defect: str
) -> None:
    _, owner = installation
    async with sessions.begin() as gateway, sessions.begin() as worker, sessions.begin() as check:
        await gateway.execute(
            text("SELECT pg_advisory_xact_lock(:key)"), {"key": DISCORD_GATEWAY_LOCK_KEY}
        )
        if defect == "split":
            await worker.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": owner})
        else:
            await gateway.execute(text("SELECT pg_advisory_xact_lock_shared(:key)"), {"key": owner})
        await _clock(check, 0)
        assert await sample(check, owner_key=owner) is EvidenceRefusal.OWNER, (
            "neither a shared lock nor a second backend proves exclusive ownership"
        )


async def test_positive_operations_refuse_repeatable_read(
    sessions: async_sessionmaker[AsyncSession], authority: tuple[UUID, int]
) -> None:
    _, owner = authority
    basis = await _sample(sessions, owner)
    async with sessions.begin() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        await _clock(session, 5)
        assert await sample(session, owner_key=owner) is EvidenceRefusal.OWNER, (
            "the lease check needs a new statement snapshot"
        )
        assert await _grant(session, authority, basis) is EvidenceRefusal.OWNER, (
            "grant refuses the caller's isolation"
        )
        assert await _renew(session, authority, basis.certification, 5) is EvidenceRefusal.OWNER, (
            "renewal refuses the caller's isolation"
        )


@pytest.mark.parametrize(
    "change",
    [
        "UPDATE discord_guild_facts SET generation = 2 WHERE tenant_id = :tenant",
        "UPDATE discord_audience_state SET complete = false WHERE tenant_id = :tenant",
        "UPDATE discord_audience_state SET fresh_until = updated_at WHERE tenant_id = :tenant",
    ],
    ids=["different-raw-generation", "incomplete", "expired"],
)
async def test_positive_writes_require_current_raw_and_ordinary_state(
    sessions: async_sessionmaker[AsyncSession], authority: tuple[UUID, int], change: str
) -> None:
    tenant_id, owner = authority
    basis = await _sample(sessions, owner)
    later = await _sample(sessions, owner, 1)
    async with sessions.begin() as session:
        await _clock(session, 2)
        assert await _grant(session, authority, basis) is None, "seed the proof before invalidation"
    async with sessions.begin() as session:
        await session.execute(text(change), {"tenant": tenant_id})
    async with sessions.begin() as session:
        await _clock(session, 5)
        assert await _grant(session, authority, later) is EvidenceRefusal.NOT_CURRENT, (
            "grant requires live matching generations"
        )
        assert (
            await _renew(session, authority, basis.certification, 5) is EvidenceRefusal.NOT_CURRENT
        ), "renewal requires live matching generations"
    assert (await _row(sessions, tenant_id))[-2] == _at(2), "the last confirmation is preserved"


@pytest.mark.parametrize("cutoff", ["withdraw", "new-grant"])
async def test_delayed_writer_cannot_replace_the_committed_cutoff(
    sessions: async_sessionmaker[AsyncSession], authority: tuple[UUID, int], cutoff: str
) -> None:
    tenant_id, owner = authority
    older = await _sample(sessions, owner)
    ready = asyncio.Event()
    release = asyncio.Event()

    async def write_late() -> None:
        async with sessions.begin() as session:
            await _clock(session, 5)
            ready.set()
            await release.wait()
            assert await _grant(session, authority, older) is EvidenceRefusal.NOT_CURRENT, (
                "strict sequence ordering refuses the delayed grant"
            )
            assert (
                await _renew(session, authority, older.certification, 3)
                is EvidenceRefusal.NOT_CURRENT
            ), "renewal cannot revive an earlier grant or a tombstone"
            if cutoff == "new-grant":
                assert (
                    await withdraw(session, tenant_id=tenant_id, certification=older.certification)
                    is EvidenceRefusal.NOT_CURRENT
                ), "an old withdrawal cannot clear a newer grant"

    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        tasks.create_task(write_late())
        await ready.wait()
        if cutoff == "withdraw":
            async with sessions.begin() as session:
                assert (
                    await withdraw(session, tenant_id=tenant_id, certification=older.certification)
                    is None
                ), "withdrawal records a cutoff even on an empty table"
            expected = (older.certification, None, None, None, None, None, None, None, True)
        else:
            newer = await _sample(sessions, owner, 1)
            assert newer.certification > older.certification, "allocation orders concurrent scans"
            async with sessions.begin() as session:
                await _clock(session, 4)
                assert await _grant(session, authority, newer, 4) is None, (
                    "newer grant commits first"
                )
            expected = (
                newer.certification,
                1,
                owner,
                "11",
                _DIGEST,
                {
                    "v": 3,
                    "categories": {"20": "100"},
                    "preview_features": [],
                },
                _at(1),
                _at(4),
                False,
            )
        release.set()
    assert await _row(sessions, tenant_id) == expected, "the first committed cutoff survives"


@pytest.mark.parametrize(
    ("scan_at", "previous_at", "now", "confirmed_at", "outcome"),
    [
        (0, 2, 5, 5, None),
        (0, 2, 5, 2, EvidenceRefusal.NOT_CURRENT),
        (0, 2, 22, 21, EvidenceRefusal.NOT_CURRENT),
        (0, 350, 360, 359, EvidenceRefusal.NOT_CURRENT),
    ],
    ids=["success", "non-increasing", "old-confirmation-expired", "scan-expired"],
)
async def test_renewal_preserves_scan_time_and_requires_both_old_deadlines(
    sessions: async_sessionmaker[AsyncSession],
    authority: tuple[UUID, int],
    scan_at: int,
    previous_at: int,
    now: int,
    confirmed_at: int,
    outcome: EvidenceRefusal | None,
) -> None:
    tenant_id, owner = authority
    basis = await _sample(sessions, owner, scan_at)
    async with sessions.begin() as session:
        await _clock(session, previous_at)
        assert await _grant(session, authority, basis, previous_at) is None, "seed a current grant"
    before = await _row(sessions, tenant_id)
    async with sessions.begin() as session:
        await _clock(session, now)
        assert await _renew(session, authority, basis.certification, confirmed_at) is outcome, (
            "the deadline check uses the previous confirmation and original scan"
        )
    after = await _row(sessions, tenant_id)
    assert (*after[:-2], after[-1]) == (*before[:-2], before[-1]), (
        "renewal preserves every other stored field"
    )
    assert after[-2] == _at(confirmed_at if outcome is None else previous_at), (
        "only a successful renewal advances confirmation"
    )


class _PausingSession(AsyncSession):
    """Stop at a database response while another session commits."""

    def __init__(self, *, observed: asyncio.Event, resume: asyncio.Event, **kwargs: object) -> None:
        super().__init__(**kwargs)
        self.observed = observed
        self.resume = resume

    async def scalar(self, statement, params=None, **kwargs):
        result = await super().scalar(statement, params, **kwargs)
        if "pg_locks" in str(statement):
            self.observed.set()
            await self.resume.wait()
        return result


@pytest.mark.parametrize("operation", ["sample", "grant", "renew"])
async def test_lease_advance_after_the_lock_observation_refuses_positive_work(
    sessions: async_sessionmaker[AsyncSession], authority: tuple[UUID, int], operation: str
) -> None:
    tenant_id, owner = authority
    basis = await _sample(sessions, owner)
    if operation == "renew":
        async with sessions.begin() as session:
            await _clock(session, 2)
            assert await _grant(session, authority, basis) is None, "seed the renewable row"
    observed = asyncio.Event()
    resume = asyncio.Event()

    async def attempt():
        async with (
            _PausingSession(bind=sessions.kw["bind"], observed=observed, resume=resume) as session,
            session.begin(),
        ):
            await _clock(session, 5)
            if operation == "sample":
                return await sample(session, owner_key=owner)
            if operation == "grant":
                return await _grant(session, authority, basis)
            return await _renew(session, authority, basis.certification, 5)

    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        writing = tasks.create_task(attempt())
        await observed.wait()
        async with sessions.begin() as session:
            await session.execute(
                text("""
                UPDATE discord_gateway_lease SET acquired_at = :acquired WHERE id = 1
            """),
                {"acquired": _at(5)},
            )
        resume.set()
    assert writing.result() is (
        EvidenceRefusal.OWNER if operation == "sample" else EvidenceRefusal.NOT_CURRENT
    ), "lease authority uses a fresh snapshot"
    if operation == "renew":
        assert (await _row(sessions, tenant_id))[-2] == _at(2), "the old proof was never renewed"


async def test_withdrawal_wins_while_renewal_is_in_flight(
    sessions: async_sessionmaker[AsyncSession], authority: tuple[UUID, int]
) -> None:
    tenant_id, owner = authority
    basis = await _sample(sessions, owner)
    async with sessions.begin() as session:
        await _clock(session, 2)
        assert await _grant(session, authority, basis) is None, "seed the proof to withdraw"
    observed = asyncio.Event()
    resume = asyncio.Event()

    async def renewal() -> EvidenceRefusal | None:
        async with (
            _PausingSession(bind=sessions.kw["bind"], observed=observed, resume=resume) as session,
            session.begin(),
        ):
            await _clock(session, 5)
            return await _renew(session, authority, basis.certification, 5)

    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        renewing = tasks.create_task(renewal())
        await observed.wait()
        async with sessions.begin() as session:
            assert (
                await withdraw(session, tenant_id=tenant_id, certification=basis.certification)
                is None
            ), "the withdrawal replaces the exact certification"
        resume.set()
    assert renewing.result() is EvidenceRefusal.NOT_CURRENT, (
        "the row changed while renewal was in flight"
    )
    assert await _row(sessions, tenant_id) == (basis.certification, *(None,) * 7, True), (
        "withdrawal clears every positive field"
    )


@pytest.mark.parametrize("defect", ["incomplete", "missing", "extra", "null", "different", None])
async def test_mirror_matches_the_complete_human_roster(
    sessions: async_sessionmaker[AsyncSession], defect: str | None
) -> None:
    members = (Member("2", ("4", "3")), Member("5", ()), Member("11", ("4",), is_bot=True))
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        mirror = {"2": MemberState(False, ("3", "4", "4")), "5": MemberState(False, ())}
        if defect == "missing":
            del mirror["5"]
        elif defect == "extra":
            mirror["9"] = MemberState(False, ())
        elif defect == "null":
            mirror["5"] = MemberState(False, None)
        elif defect == "different":
            mirror["2"] = MemberState(False, ("3",))
        if defect == "incomplete":
            for member_id, state in mirror.items():
                await upsert_member(
                    session,
                    tenant_id=tenant.id,
                    platform_user_id=member_id,
                    is_admin=state.is_admin,
                    role_ids=state.role_ids,
                    now=_NOW,
                )
        else:
            await replace_members(
                session, tenant_id=tenant.id, members=mirror, workspace_name="example", now=_NOW
            )
    async with sessions() as session:
        assert await mirror_matches(session, tenant.id, members) is (defect is None), (
            "the entire synchronized mirror must agree, including users outside any subset"
        )


async def _checkpoint_operation(session, authority, basis, operation, **options):
    if operation == "sample":
        return await sample(session, owner_key=authority[1], **options)
    if operation == "grant":
        return await _grant(session, authority, basis, 5, **options)
    return await _renew(session, authority, basis.certification, 5, **options)


@pytest.mark.parametrize(
    ("operation", "expected", "statement_count"),
    [
        ("sample", [("sample_clock", _at(5), 1), ("owner", None, 2)], 3),
        ("grant", [("write", None, 1)], 2),
        ("renew", [("owner", None, 1), ("write", None, 2)], 3),
    ],
)
async def test_checkpoint_order_and_unchanged_default_sql(
    sessions, authority, operation, expected, statement_count
):
    basis = await _sample(sessions, authority[1])
    statements = []
    checkpoints = []

    def record(conn, cursor, statement, params, context, executemany):
        statements.append((statement, params))

    async def checkpoint(stage, value):
        checkpoints.append((stage, value, len(statements)))

    async def attempt(**options):
        async with sessions() as session:
            await _clock(session, 5)
            if operation == "renew":
                assert await _grant(session, authority, basis, 2) is None, "seed the proof"
            conn = await session.connection()
            event.listen(conn.sync_connection, "before_cursor_execute", record)
            try:
                return await _checkpoint_operation(session, authority, basis, operation, **options)
            finally:
                event.remove(conn.sync_connection, "before_cursor_execute", record)

    default_result = await attempt()
    default_statements = statements.copy()
    statements.clear()
    result = await attempt(checkpoint=checkpoint)

    assert checkpoints == expected, "callbacks follow the corresponding completed statements"
    assert statements == default_statements, "the optional callbacks preserve SQL and binds"
    assert len(statements) == statement_count, "the store keeps its successful SQL budget"
    if operation == "sample":
        assert isinstance(result, CertificationSample) and isinstance(
            default_result, CertificationSample
        )
        assert result.scan_started_at == default_result.scan_started_at == _at(5)
    else:
        assert default_result is result is None, "both callers achieve the same positive outcome"


class ObservationCrossed(Exception):
    pass


@pytest.mark.parametrize(
    ("operation", "stop_stage", "statement_count"),
    [
        ("sample", "sample_clock", 1),
        ("sample", "owner", 2),
        ("grant", "write", 1),
        ("renew", "owner", 1),
        ("renew", "write", 2),
    ],
)
async def test_checkpoint_failure_prevents_positive_statement(
    sessions, authority, operation, stop_stage, statement_count
):
    basis = await _sample(sessions, authority[1])
    statements = []

    def record(conn, cursor, statement, params, context, executemany):
        statements.append(statement)

    async def checkpoint(stage, value):
        if stage == stop_stage:
            raise ObservationCrossed

    error = None
    try:
        async with sessions.begin() as session:
            await _clock(session, 5)
            if operation == "renew":
                assert await _grant(session, authority, basis, 2) is None, "seed the proof"
            conn = await session.connection()
            event.listen(conn.sync_connection, "before_cursor_execute", record)
            try:
                await _checkpoint_operation(
                    session, authority, basis, operation, checkpoint=checkpoint
                )
            finally:
                event.remove(conn.sync_connection, "before_cursor_execute", record)
    except ObservationCrossed as caught:
        error = caught

    assert len(statements) == statement_count, "no SQL follows the crossed checkpoint"
    assert isinstance(error, ObservationCrossed), "the caller receives the observation failure"


async def test_renew_checks_observation_after_waiting_for_row(sessions, authority):
    tenant_id, owner = authority
    basis = await _sample(sessions, owner)
    async with sessions.begin() as session:
        await _clock(session, 2)
        assert await _grant(session, authority, basis) is None, "seed the renewable row"

    entered_row_lock = asyncio.Event()
    crossed = asyncio.Event()
    checkpoints = []

    def record(conn, cursor, statement, params, context, executemany):
        if "FOR UPDATE" in statement:
            entered_row_lock.set()

    async def checkpoint(stage, value):
        checkpoints.append(stage)
        if crossed.is_set():
            raise ObservationCrossed

    async def attempt():
        try:
            async with sessions.begin() as session:
                await _clock(session, 5)
                conn = await session.connection()
                event.listen(conn.sync_connection, "before_cursor_execute", record)
                try:
                    await _renew(session, authority, basis.certification, 5, checkpoint=checkpoint)
                finally:
                    event.remove(conn.sync_connection, "before_cursor_execute", record)
        except ObservationCrossed:
            return

    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        async with sessions.begin() as holding:
            await holding.execute(
                text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id = :tenant FOR UPDATE"),
                {"tenant": tenant_id},
            )
            tasks.create_task(attempt())
            await entered_row_lock.wait()
            crossed.set()

    assert (await _row(sessions, tenant_id))[-2] == _at(2), "the crossed renewal cannot write"
    assert checkpoints == ["owner", "write"], "the write checkpoint follows the row lock"


async def test_checkpoint_cancellation_rolls_back_without_changing_refusals(sessions, authority):
    tenant_id, owner = authority
    basis = await _sample(sessions, owner)
    async with sessions.begin() as session:
        await _clock(session, 2)
        assert await _grant(session, authority, basis) is None, "seed the renewable row"

    reached = asyncio.Event()

    async def checkpoint(stage, value):
        if stage == "write":
            reached.set()
            await asyncio.Future()

    async def attempt():
        async with sessions.begin() as session:
            await _clock(session, 5)
            await _renew(session, authority, basis.certification, 5, checkpoint=checkpoint)

    async with asyncio.timeout(3):
        task = asyncio.create_task(attempt())
        try:
            await reached.wait()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert (await _row(sessions, tenant_id))[-2] == _at(2), (
        "cancellation leaves the old confirmation"
    )
    async with sessions.begin() as session:
        await _clock(session, 5)
        assert await _renew(session, authority, basis.certification, 5) is None, (
            "the caller released the row lock during rollback"
        )


@pytest.mark.parametrize(
    ("operation", "missing", "expected", "stages"),
    [
        ("sample", "owner", EvidenceRefusal.OWNER, ["sample_clock"]),
        ("grant", "owner", EvidenceRefusal.OWNER, []),
        ("renew", "owner", EvidenceRefusal.OWNER, []),
        ("renew", "row", EvidenceRefusal.NOT_CURRENT, ["owner"]),
    ],
)
async def test_failed_prerequisite_skips_later_checkpoint(
    sessions, authority, operation, missing, expected, stages
):
    tenant_id, owner = authority
    basis = await _sample(sessions, owner)
    checkpoints = []

    async def checkpoint(stage, value):
        checkpoints.append(stage)

    async with sessions.begin() as session:
        await _clock(session, 5)
        result = await _checkpoint_operation(
            session,
            (tenant_id, owner + 1) if missing == "owner" else authority,
            basis,
            operation,
            checkpoint=checkpoint,
        )
    assert result is expected, "the store preserves the corresponding refusal"
    assert checkpoints == stages, "refusal skips checkpoints that require successful prerequisites"
