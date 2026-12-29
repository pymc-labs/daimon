"""Private named holds stay invisible to the existing intake paths."""

from __future__ import annotations

import ast
import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from cryptography.fernet import Fernet
from daimon.core._models import (
    LeadIntakeFailure,
    LeadIntakeRecord,
    LeadMailboxMessageRecord,
    LeadNamedHold,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import (
    IntakeConfig,
    LeadEvidence,
    LeadSource,
    LeadSourceKind,
    LeadSubmission,
)
from daimon.core.lead_intake_notices import due_lead_notices
from daimon.core.stores.lead_intake import (
    IntakeStore,
    count_named_holds_for_user,
    erase_named_holds_for_user,
)
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, and_, case, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import wait_for_pg_blocker


def test_capture_has_no_product_callers() -> None:
    root = Path(__file__).parents[3] / "packages"
    callers = []
    for path in root.rglob("*.py"):
        if "tests" in path.parts:
            continue
        source = path.read_text()
        if "capture_named_hold" not in source:
            continue
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "capture_named_hold"
            ):
                callers.append(str(path.relative_to(root)))
    assert callers == []


def _config() -> IntakeConfig:
    return IntakeConfig(
        agent_id=uuid4(),
        mode="active",
        guild_id="1",
        channel_id="2",
        gmail_mailbox="owner@example.test",
        source_connection_id="gmail-1",
        crm_connection_id="crm-1",
        portal_id="3",
        recipients=("sales@example.test",),
        notifier_user_ids=("7",),
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )


def _install_named_hold_migration(connection: Connection) -> None:
    migration = load_migration("named_mail_holds")
    connection.execute(
        text("DROP TRIGGER IF EXISTS lead_failure_settled_mail ON lead_intake_failures")
    )
    connection.execute(text("DROP TRIGGER IF EXISTS lead_intake_settled_mail ON lead_intakes"))
    connection.execute(text("DROP TABLE IF EXISTS lead_named_holds"))
    with Operations.context(MigrationContext.configure(connection)):
        migration.upgrade()


# Frozen selection from main 266ea6b29c832820a0a0a5d2c6243f5c7a900268,
# stores/lead_intake.py. An old scanner must skip the expired tombstone before
# adding the unread id to its result; even a stale conflict update cannot reopen it.
async def _main_seen_source(store: IntakeStore, config: IntakeConfig, message_id: str) -> bool:
    digest = store.source_digest(config, message_id)
    async with store.sessions() as session:
        accepted = await session.scalar(
            select(LeadIntakeRecord.id).where(
                LeadIntakeRecord.tenant_id == store.tenant_id,
                LeadIntakeRecord.source_digest == digest,
            )
        )
        expired_discovery = await session.scalar(
            select(LeadMailboxMessageRecord.source_digest).where(
                LeadMailboxMessageRecord.tenant_id == store.tenant_id,
                LeadMailboxMessageRecord.source_digest == digest,
                LeadMailboxMessageRecord.expires_at <= datetime.now(UTC),
            )
        )
        return accepted is not None or expired_discovery is not None


async def _main_record_discovered(
    store: IntakeStore, config: IntakeConfig, message_id: str
) -> None:
    async with store.sessions() as session, session.begin():
        await session.execute(
            insert(LeadMailboxMessageRecord)
            .values(
                tenant_id=store.tenant_id,
                source_digest=store.source_digest(config, message_id),
                mailbox_key=store.mailbox_key(config),
                encrypted_message_id=store.seal(message_id),
                disposition="discovered",
                discovered_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=config.retention_days),
            )
            .on_conflict_do_update(
                index_elements=["tenant_id", "source_digest"],
                set_={
                    "discovered_at": func.coalesce(
                        LeadMailboxMessageRecord.discovered_at, datetime.now(UTC)
                    )
                },
            )
        )


async def _main_public_selection(
    store: IntakeStore,
) -> tuple[dict[str, int], int, int, int, int, int]:
    """Frozen main 266ea6 queries: health, notifier candidates and archiver selection."""
    now = datetime.now(UTC)
    async with store.sessions() as session:
        status = case(
            (LeadIntakeRecord.expires_at <= now, "expired"),
            ((LeadIntakeRecord.status == "rejected") & LeadIntakeRecord.needs_person, "held"),
            else_=LeadIntakeRecord.status,
        )
        counts = dict(
            (
                await session.execute(
                    select(status, func.count())
                    .where(LeadIntakeRecord.tenant_id == store.tenant_id)
                    .group_by(status)
                )
            )
            .tuples()
            .all()
        )
        unclassified = int(
            await session.scalar(
                select(func.count()).where(
                    LeadMailboxMessageRecord.tenant_id == store.tenant_id,
                    LeadMailboxMessageRecord.disposition == "discovered",
                    LeadMailboxMessageRecord.expires_at > now,
                )
            )
            or 0
        )
        failed = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeFailure.tenant_id == store.tenant_id,
                    LeadIntakeFailure.at > now - timedelta(days=1),
                )
            )
            or 0
        )
        notices = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeRecord.tenant_id == store.tenant_id,
                    LeadIntakeRecord.expires_at > now,
                    LeadIntakeRecord.encrypted_payload.is_not(None),
                    or_(
                        and_(LeadIntakeRecord.status == "rejected", LeadIntakeRecord.needs_person),
                        LeadIntakeRecord.status == "review",
                    ),
                )
            )
            or 0
        )
        archive = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeRecord.tenant_id == store.tenant_id,
                    LeadIntakeRecord.archive_due.is_(True),
                    LeadIntakeRecord.expires_at > now,
                )
            )
            or 0
        )
        decided = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeRecord.tenant_id == store.tenant_id,
                )
            )
            or 0
        )
    return counts, unclassified, failed, notices, archive, decided


async def test_named_hold_erasure_belongs_to_recipients(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="shared"
    )
    await store.capture_named_hold(config, source, "legal", ("8", "10"))
    await store.capture_named_hold(config, source, "other_kind", ("9",))
    async with sessions() as session, session.begin():
        assert await count_named_holds_for_user(session, tenant.id, "9") == 0
        assert await count_named_holds_for_user(session, tenant.id, "8") == 1
        assert await erase_named_holds_for_user(session, tenant.id, "9") == 0
        assert await erase_named_holds_for_user(session, tenant.id, "8") == 1
    async with sessions() as session:
        row = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.tenant_id == tenant.id)
        )
        assert row is not None and row.recipient_ids == ["10"] and row.kind == "legal"
        assert set(LeadNamedHold.__table__.columns.keys()) == {
            "tenant_id",
            "source_digest",
            "encrypted_link",
            "guild_id",
            "kind",
            "recipient_ids",
            "deliveries",
            "created_at",
            "expires_at",
        }
        assert row.encrypted_link != b"shared"
        assert "shared" in store.open(row.encrypted_link)


@pytest.mark.fresh_schema
@pytest.mark.parametrize("first", ["ordinary", "named"])
async def test_main_accept_and_named_capture_cannot_both_represent_a_source(
    db_nullpool_engine: AsyncEngine, db_clean: None, first: str
) -> None:
    """`IntakeStore.accept` is the unchanged real acceptance path from main at MAIN."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    async with db_nullpool_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=first)
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="ordinary mail"),
        classification="other",
        opportunity_description="Ordinary",
        thread_title="Ordinary",
        thread_content="Ordinary",
        reason="other",
    )

    async def ordinary() -> object:
        return await store.accept(config, submission, "9")

    async def named() -> object:
        return await store.capture_named_hold(config, source, "legal", ("8",))

    if first == "ordinary":
        await ordinary()
        await named()
    else:
        await named()
        with pytest.raises(NoResultFound):
            await ordinary()
    async with sessions() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(LeadIntakeRecord)
                .where(LeadIntakeRecord.tenant_id == tenant.id)
            )
        ) + (
            await session.scalar(
                select(func.count())
                .select_from(LeadNamedHold)
                .where(LeadNamedHold.tenant_id == tenant.id)
            )
        ) == 1


@pytest.mark.fresh_schema
@pytest.mark.parametrize("prior_discovery", [False, True])
async def test_main_accept_overlaps_named_capture_with_or_without_prior_ledger(
    db_nullpool_engine: AsyncEngine, db_clean: None, prior_discovery: bool
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    async with db_nullpool_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="race")
    if prior_discovery:
        await _main_record_discovered(store, config, source.message_id)
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="ordinary mail"),
        classification="other",
        opportunity_description="Ordinary",
        thread_title="Ordinary",
        thread_content="Ordinary",
        reason="other",
    )
    ready = asyncio.Event()
    calls = 0

    async def start_together(_session: AsyncSession) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            ready.set()
        await ready.wait()

    competing = IntakeStore(sessions, fernet, tenant.id, before_decision=start_together)
    capture = asyncio.create_task(competing.capture_named_hold(config, source, "legal", ("8",)))
    ordinary = asyncio.create_task(competing.accept(config, submission, "9"))
    async with hang_limit("competing mail decisions"):
        results = await asyncio.gather(capture, ordinary, return_exceptions=True)
    assert not all(isinstance(result, Exception) for result in results)
    async with sessions() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(LeadIntakeRecord)
                .where(LeadIntakeRecord.tenant_id == tenant.id)
            )
        ) + (
            await session.scalar(
                select(func.count())
                .select_from(LeadNamedHold)
                .where(LeadNamedHold.tenant_id == tenant.id)
            )
        ) == 1


@pytest.mark.fresh_schema
async def test_downgrade_refuses_undelivered_named_holds_before_dropping(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    migration = load_migration("named_mail_holds")
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="downgrade"
    )

    # A fresh-schema test contains ORM tables but not migration triggers.
    async with db_nullpool_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    await store.capture_named_hold(config, source, "legal", ("8",))

    def downgrade(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()

    with pytest.raises(RuntimeError, match="undelivered"):
        async with db_nullpool_engine.begin() as connection:
            await connection.run_sync(downgrade)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 1


@pytest.mark.fresh_schema
async def test_downgrade_waits_for_an_overlapping_capture(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    async with db_nullpool_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
        await connection.execute(
            text("""
            CREATE FUNCTION pause_named_hold_insert() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              PERFORM pg_advisory_xact_lock(884114);
              RETURN NEW;
            END $$
        """)
        )
        await connection.execute(
            text("""
            CREATE TRIGGER pause_named_hold BEFORE INSERT ON lead_named_holds
            FOR EACH ROW EXECUTE FUNCTION pause_named_hold_insert()
        """)
        )
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="race")
    migration = load_migration("named_mail_holds")

    def downgrade(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()

    async def run_downgrade() -> None:
        async with db_nullpool_engine.begin() as connection:
            await connection.run_sync(downgrade)

    capture: asyncio.Task[object] | None = None
    rollback: asyncio.Task[None] | None = None
    async with sessions() as blocker, blocker.begin():
        blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
        await blocker.execute(text("SELECT pg_advisory_xact_lock(884114)"))
        capture = asyncio.create_task(store.capture_named_hold(config, source, "legal", ("8",)))
        assert blocker_pid is not None
        await wait_for_pg_blocker(
            sessions, blocker=blocker_pid, work=capture, boundary="capture insert"
        )
        rollback = asyncio.create_task(run_downgrade())
        async with hang_limit("downgrade waits for capture"):
            while True:
                async with sessions() as watcher:
                    waiting = await watcher.scalar(
                        text("""
                        SELECT query FROM pg_stat_activity
                        WHERE wait_event_type = 'Lock'
                          AND (
                            query LIKE 'LOCK TABLE lead_named_holds%'
                            OR query LIKE 'DROP TRIGGER%'
                            OR query LIKE 'DROP INDEX%'
                            OR query LIKE 'DROP TABLE%'
                          )
                        LIMIT 1
                    """)
                    )
                if waiting:
                    break
                await asyncio.sleep(0.01)
    assert waiting.startswith("LOCK TABLE lead_named_holds"), waiting
    assert capture is not None and rollback is not None
    async with hang_limit("capture finishes before downgrade checks"):
        await capture
        with pytest.raises(RuntimeError, match="undelivered"):
            await rollback
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 1


@pytest.mark.fresh_schema
async def test_main_scanner_submit_and_health_cannot_expose_a_named_hold(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    """Use main's selection and the migration guard against a captured row."""
    async with db_nullpool_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="private-2"
    )
    await store.capture_named_hold(config, source, "legal", ("8",))
    digest = store.digest_of(source)

    assert await _main_seen_source(store, config, source.message_id), (
        "main must skip the unread mail before making a scan result"
    )
    new_ids = [
        message
        for message in [source.message_id]
        if not await _main_seen_source(store, config, message)
    ]
    assert new_ids == [], "main's scan result has no private message id or extra count"
    await _main_record_discovered(store, config, source.message_id)
    assert await store.waiting(config, [digest]) == set(), "main's next selection cannot decide it"
    assert await store.discovered_message(config, digest) is None
    assert await store.decided(digest) is None, "main's decision retry has no ordinary record"
    assert not await store.list(archive_due_only=True), "main's archiver has no record"
    assert not await due_lead_notices(sessions, store.fernet, now=datetime.now(UTC))
    assert await _main_public_selection(store) == ({}, 0, 0, 0, 0, 0)
    health = await store.health()
    assert health["status_counts"] == {} and health["unclassified_count"] == 0
    assert health["failed_submits_last_day"] == 0
    async with sessions() as session, session.begin():
        inserted = await session.scalar(
            insert(LeadIntakeRecord)
            .values(
                tenant_id=tenant.id,
                id=uuid4(),
                source_digest=digest,
                status="rejected",
                encrypted_payload=b"old release",
                created_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=1),
                raw_expires_at=datetime.now(UTC) + timedelta(days=1),
                destination_guild_id="1",
                destination_channel_id="2",
            )
            .returning(LeadIntakeRecord.id)
        )
        assert inserted is None, "main's direct submit is stopped in the database"
        failed_insert = await session.scalar(
            insert(LeadIntakeFailure)
            .values(
                tenant_id=tenant.id,
                id=uuid4(),
                at=datetime.now(UTC),
                source_digest=digest,
                reason="old_release_submit_refused",
            )
            .returning(LeadIntakeFailure.id)
        )
        assert failed_insert is None, "main's error path cannot put a reason in health"
    assert await store.health() == health, "the blocked old write leaves no public trace"
    assert await _main_public_selection(store) == ({}, 0, 0, 0, 0, 0)
    await store.purge(datetime.now(UTC) + timedelta(days=91))
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0
        ledger = await session.scalar(
            select(LeadMailboxMessageRecord).where(LeadMailboxMessageRecord.tenant_id == tenant.id)
        )
        assert ledger is not None and ledger.disposition == "expired"


@pytest.mark.fresh_schema
@pytest.mark.parametrize("disposition", ["expired", "discovered"])
async def test_guard_also_drops_a_direct_submit_of_ordinary_expired_undecided_mail(
    db_nullpool_engine: AsyncEngine, db_clean: None, disposition: str
) -> None:
    async with db_nullpool_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="old")
    await _main_record_discovered(store, config, source.message_id)
    digest = store.digest_of(source)
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == digest,
            )
            .values(
                disposition=disposition,
                encrypted_message_id=None,
                expires_at=datetime(1970, 1, 1, tzinfo=UTC),
            )
        )
    async with sessions() as session, session.begin():
        inserted = await session.scalar(
            insert(LeadIntakeRecord)
            .values(
                tenant_id=tenant.id,
                id=uuid4(),
                source_digest=digest,
                status="rejected",
                encrypted_payload=b"old",
                created_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=1),
                raw_expires_at=datetime.now(UTC) + timedelta(days=1),
                destination_guild_id="1",
                destination_channel_id="2",
            )
            .returning(LeadIntakeRecord.id)
        )
        assert inserted is None
    async with sessions() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(LeadNamedHold)
                .where(LeadNamedHold.tenant_id == tenant.id)
            )
            == 0
        )


async def test_capture_refuses_expired_discovery_before_purge(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="old")
    await _main_record_discovered(store, config, source.message_id)
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
            .values(expires_at=datetime(1970, 1, 1, tzinfo=UTC))
        )
    with pytest.raises(ValueError, match="mail_already_settled"):
        await store.capture_named_hold(config, source, "legal", ("8",))
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0


async def test_capture_checks_expiry_after_decision_locks(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="edge")
    await _main_record_discovered(store, config, source.message_id)

    async def expire_during_decision(session: AsyncSession) -> None:
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
            .values(expires_at=datetime.now(UTC))
        )

    deciding = IntakeStore(sessions, fernet, tenant.id, before_decision=expire_during_decision)
    with pytest.raises(ValueError, match="mail_already_settled"):
        await deciding.capture_named_hold(config, source, "legal", ("8",))
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0
