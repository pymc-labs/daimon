"""Named held mail stays outside ordinary intake records across release versions."""

from __future__ import annotations

import asyncio
import base64
import importlib.util
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from typing import cast
from uuid import uuid4

import httpx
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
    HeldKind,
    IntakeConfig,
    IntakePolicy,
    IntakeRecord,
    IntakeRoute,
    LeadDraft,
    LeadEvidence,
    LeadSource,
    LeadSourceKind,
    LeadSubmission,
    NamedHoldReceipt,
)
from daimon.core.lead_intake_notices import due_lead_notices
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_intake_service import IntakeAccess, IntakeService, VerifiedSource
from daimon.core.lead_named_hold_notices import poll_named_holds_once
from daimon.core.lead_source import EmailAttachment, decode_email
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.lead_intake import (
    IntakeStore,
    count_named_holds_for_user,
    erase_named_holds_for_user,
)
from daimon.core.stores.lead_named_holds import claim, due, issues, settle
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, and_, case, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import wait_for_pg_blocker

MAIN = "266ea6b29c832820a0a0a5d2c6243f5c7a900268"
FROZEN = Path(__file__).parent / "fixtures/lead_intake/main_lead_source_266ea6.py"


def _main_decode(raw: str) -> str:
    spec = importlib.util.spec_from_file_location("main_lead_source_266ea6", FROZEN)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    import sys

    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module.decode_email(raw).text


def _mail(shape: str) -> str:
    mail = EmailMessage()
    mail["From"] = "Person <person@example.test>"
    mail["To"] = "sales@example.test"
    mail["Subject"] = "A mail"
    if shape == "html":
        mail.set_content("<p>Short HTML</p>", subtype="html")
    elif shape == "table":
        mail.set_content("<table><tr><td>Short</td><td>note</td></tr></table>", subtype="html")
    else:
        mail.set_content(
            ""
            if shape == "blank_plain_html"
            else "Please scope a demand forecasting project. Person, Synthetic synthetic.example "
            * 5
            if shape == "long_enquiry"
            else "Short plain"
        )
    if shape in {"plain_html", "blank_plain_html", "split_inline"}:
        mail.add_alternative("<p>" + "Long markup " * 80 + "</p>", subtype="html")
    if shape == "split_inline":
        cast("list[EmailMessage]", mail.get_payload())[1].add_related(
            b"image", maintype="image", subtype="png", cid="inline"
        )
    if shape in {"pdf", "plain_html", "html", "table", "split_inline", "long_enquiry"}:
        mail.add_attachment(
            b"%PDF-1.4", maintype="application", subtype="pdf", filename="terms.pdf"
        )
    if shape == "unnamed_pdf":
        mail.add_attachment(
            b"%PDF-1.4", maintype="application", subtype="pdf", disposition="inline"
        )
        del cast("list[EmailMessage]", mail.get_payload())[-1]["Content-Disposition"]
    return base64.urlsafe_b64encode(mail.as_bytes()).decode()


@pytest.mark.parametrize(
    "shape",
    [
        "plain",
        "html",
        "table",
        "plain_html",
        "blank_plain_html",
        "split_inline",
        "pdf",
        "unnamed_pdf",
    ],
)
def test_decoder_text_matches_frozen_main_for_mail_shapes(shape: str) -> None:
    """The decoder's model-facing text is byte-for-byte main's for these MIME shapes."""
    raw = _mail(shape)
    assert decode_email(raw).text == _main_decode(raw), (MAIN, shape)


def test_unchosen_alternative_is_not_an_attachment_and_unnamed_pdf_is() -> None:
    alternative = decode_email(_mail("plain_html"))
    assert alternative.visible_body == "Short plain\n"
    assert [(a.name, a.kind) for a in alternative.attachments] == [("terms.pdf", "application/pdf")]
    unnamed = decode_email(_mail("unnamed_pdf"))
    assert [(a.name, a.kind) for a in unnamed.attachments] == [(None, "application/pdf")]
    assert unnamed.attachments[0].is_document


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


async def test_named_hold_is_private_settled_mail_and_delivery_is_fixed(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="private-1"
    )
    result = await store.capture_named_hold(config, source, HeldKind.LEGAL, ("8",))
    assert isinstance(result, NamedHoldReceipt)
    assert await store.seen_source(config, source.message_id)
    assert isinstance(await store.decided(store.digest_of(source)), NamedHoldReceipt)
    async with sessions() as session:
        ledger = await session.scalar(
            select(LeadMailboxMessageRecord).where(LeadMailboxMessageRecord.tenant_id == tenant.id)
        )
        assert ledger is not None
        assert ledger.disposition == "expired" and ledger.intake_id is None
        assert ledger.encrypted_message_id is None
        assert ledger.mailbox_key == "" and ledger.expires_at <= datetime.now(UTC)
        assert await session.scalar(select(func.count()).select_from(LeadIntakeRecord)) == 0
        named = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.tenant_id == tenant.id)
        )
        assert named is not None and named.recipient_ids == ["8"]
        assert named.expires_at > datetime.now(UTC) + timedelta(days=89)
    assert not await due_lead_notices(sessions, fernet, now=datetime.now(UTC))
    assert await due(sessions, datetime.now(UTC)) == [(tenant.id, store.digest_of(source), "8")]
    item = await claim(sessions, tenant.id, store.digest_of(source), "8", datetime.now(UTC))
    assert item is not None
    await settle(sessions, item, "refused", "Subject: private contract", datetime.now(UTC))
    assert (await issues(sessions, tenant.id))[0][3] == "Private message could not be delivered"
    assert not await due(sessions, datetime.now(UTC))
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadNamedHold)
            .where(LeadNamedHold.tenant_id == tenant.id)
            .values(kind="future_kind")
        )
    assert (await issues(sessions, tenant.id))[0][0] == "future_kind", "later kinds load safely"
    async with sessions() as session, session.begin():
        assert await count_named_holds_for_user(session, tenant.id, "8") == 1
        assert await erase_named_holds_for_user(session, tenant.id, "8") == 1
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0
        assert await session.scalar(select(func.count()).select_from(LeadMailboxMessageRecord)) == 1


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
    await store.capture_named_hold(config, source, HeldKind.LEGAL, ("8", "10"))
    async with sessions() as session, session.begin():
        assert await count_named_holds_for_user(session, tenant.id, "9") == 0
        assert await count_named_holds_for_user(session, tenant.id, "8") == 1
        assert await erase_named_holds_for_user(session, tenant.id, "9") == 0
        assert await erase_named_holds_for_user(session, tenant.id, "8") == 1
    async with sessions() as session:
        row = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.tenant_id == tenant.id)
        )
        assert row is not None and row.recipient_ids == ["10"]
    assert await due(sessions, datetime.now(UTC)) == [(tenant.id, store.digest_of(source), "10")]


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
        return await store.capture_named_hold(config, source, HeldKind.LEGAL, ("8",))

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
async def test_main_accept_overlaps_named_capture_with_no_prior_ledger(
    db_nullpool_engine: AsyncEngine, db_clean: None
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
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="ordinary mail"),
        classification="other",
        opportunity_description="Ordinary",
        thread_title="Ordinary",
        thread_content="Ordinary",
        reason="other",
    )
    parked, release = asyncio.Event(), asyncio.Event()
    pid: int | None = None
    calls = 0

    async def pause_first(session: AsyncSession) -> None:
        nonlocal pid, calls
        calls += 1
        if calls == 1:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            parked.set()
            await release.wait()

    competing = IntakeStore(sessions, fernet, tenant.id, before_decision=pause_first)
    capture = asyncio.create_task(
        competing.capture_named_hold(config, source, HeldKind.LEGAL, ("8",))
    )
    ordinary: asyncio.Task[IntakeRecord] | None = None
    try:
        async with hang_limit("named capture holds its source lock"):
            await parked.wait()
        assert pid is not None
        ordinary = asyncio.create_task(competing.accept(config, submission, "9"))
        await wait_for_pg_blocker(sessions, blocker=pid, work=ordinary, boundary="ordinary submit")
    finally:
        release.set()
    assert ordinary is not None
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
    await store.capture_named_hold(config, source, HeldKind.LEGAL, ("8",))

    def downgrade(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()

    with pytest.raises(RuntimeError, match="undelivered"):
        async with db_nullpool_engine.begin() as connection:
            await connection.run_sync(downgrade)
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
    await store.capture_named_hold(config, source, HeldKind.LEGAL, ("8",))
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("10",)}))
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
async def test_guard_also_drops_a_direct_submit_of_ordinary_expired_undecided_mail(
    db_nullpool_engine: AsyncEngine, db_clean: None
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
                disposition="expired",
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


@pytest.mark.parametrize("shape", ["plain_html", "html", "unnamed_pdf", "long_enquiry"])
async def test_real_mime_through_port_and_coordinator_uses_visible_body_only_for_document_floor(
    db_nullpool_engine: AsyncEngine, db_clean: None, shape: str
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    raw = _mail(shape)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("profile"):
            return httpx.Response(200, json={"emailAddress": config.gmail_mailbox})
        return httpx.Response(
            200,
            json={
                "id": shape,
                "raw": raw,
                "internalDate": str(int(datetime.now(UTC).timestamp() * 1000)),
                "labelIds": ["INBOX", "UNREAD"],
            },
        )

    async def allow(_: object) -> None:
        pass

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        intake = IntakeService(store, ports, allow, authorize_read=allow)
        source = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=shape
        )
        verified = await ports.source(config, source, "8")
        assert "visible_body" not in verified.model_dump(), "the measure is service-only"
        if shape == "long_enquiry":
            draft = dict(
                classification="project",
                opportunity_description="Forecasting",
                thread_content="DRAFT: Please send details",
                enquirer_email="person@example.test",
                company_name="Synthetic",
                company_domain="synthetic.example",
                enquirer_evidence="From: Person <person@example.test>",
                company_evidence="Person, Synthetic synthetic.example",
            )
        else:
            draft = dict(classification="other", reason="not a lead")
        record = await intake.decide(
            LeadDraft(source=source, **draft),
            "8",
        )
    assert not isinstance(record, NamedHoldReceipt)
    if shape == "long_enquiry":
        assert record.status == "pending" and record.submission is not None
        assert record.submission.needs_person is False
    else:
        assert record.status == "rejected" and record.submission is not None
        assert record.submission.needs_person is True


async def test_named_delivery_retries_and_uses_captured_recipients(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="retry-1"
    )
    await store.capture_named_hold(config, source, HeldKind.LEGAL, ("8",))
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("10",)}))
    calls: list[tuple[str, str, str]] = []

    async def send(_tenant: object, guild: str, person: str, url: str) -> tuple[str, str | None]:
        calls.append((guild, person, url))
        return ("retry", None) if len(calls) == 1 else ("sent", None)

    now = datetime.now(UTC)
    async with sessions() as session, session.begin():
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    assert await poll_named_holds_once(sessions, fernet, send, now=now) == 0
    assert calls == []
    async with sessions() as session, session.begin():
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    assert await poll_named_holds_once(sessions, fernet, send, now=now) == 0
    assert await poll_named_holds_once(sessions, fernet, send, now=now + timedelta(seconds=10)) == 0
    assert len(calls) == 1
    assert await poll_named_holds_once(sessions, fernet, send, now=now + timedelta(minutes=2)) == 1
    assert len(calls) == 2
    assert calls[0] == ("1", "8", "https://mail.google.com/mail/u/owner@example.test/#all/retry-1")
    assert await issues(sessions, tenant.id) == []


@pytest.mark.parametrize("kind, named", [("legal", True), ("future", False), (None, False)])
async def test_only_a_known_model_hold_with_captured_people_uses_private_table(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
    kind: str | None,
    named: bool,
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}, owner_user_ids=("7",)))
    raw = _mail("pdf")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("profile"):
            return httpx.Response(200, json={"emailAddress": config.gmail_mailbox})
        return httpx.Response(
            200,
            json={
                "id": "model-hold",
                "raw": raw,
                "internalDate": str(int(datetime.now(UTC).timestamp() * 1000)),
            },
        )

    async def allow(_: object) -> None:
        pass

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        intake = IntakeService(
            store,
            HttpIntakePorts(
                client,
                gmail_token="synthetic",
                hubspot_token="synthetic",
                discord_token="synthetic",
            ),
            allow,
            authorize_read=allow,
        )
        result = await intake.decide(
            LeadDraft(
                message_id="model-hold",
                classification="needs_person",
                held_kind=kind,
                reason="Contract text with secret details",
            ),
            "9",
        )
    assert isinstance(result, NamedHoldReceipt) is named
    async with sessions() as session:
        held = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.tenant_id == tenant.id)
        )
        ordinary = await session.scalar(
            select(LeadIntakeRecord).where(LeadIntakeRecord.tenant_id == tenant.id)
        )
    if named:
        assert held is not None and ordinary is None
        assert held.recipient_ids == ["8"]
        sealed = store.open(held.encrypted_link)
        assert "Contract text" not in sealed and "terms.pdf" not in sealed
        assert "model-hold" in sealed
        assert not await due_lead_notices(sessions, fernet, now=datetime.now(UTC))
        emitted = capsys.readouterr()
        log_text = caplog.text + emitted.out + emitted.err
        assert all(
            secret not in log_text
            for secret in ("person@example.test", "terms.pdf", "Contract text with secret details")
        )
    else:
        assert held is None and ordinary is not None


@pytest.mark.parametrize(
    "case",
    [
        "provider_notice",
        "sent_elsewhere",
        "too_long",
        "not_in_mail",
        "closed_route",
        "document_only",
    ],
)
async def test_service_decided_holds_ignore_the_models_legal_kind(
    db_nullpool_engine: AsyncEngine, db_clean: None, case: str
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    await store.set_policy(
        IntakePolicy(
            held_user_ids={"legal": ("8",)},
            routes=(IntakeRoute(name="course", channel_id="3"),) if case == "closed_route" else (),
        )
    )
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=case)
    text_value = "From: Person <person@example.test>\nTo: sales@example.test\n\nPerson, Synthetic synthetic.example asks for forecasting."
    if case == "too_long":
        text_value += " " * 100_001
    verified = VerifiedSource(
        source=source,
        text=text_value,
        visible_body="See attached" if case == "document_only" else text_value,
        recipients=("outsider@example.test",)
        if case == "sent_elsewhere"
        else ("sales@example.test",),
        attachments=(EmailAttachment(name=None, kind="application/pdf"),)
        if case == "document_only"
        else (),
        sender_address="workspace-noreply@google.com"
        if case == "provider_notice"
        else "person@example.test",
    )

    class SourcePort:
        async def source(
            self, _config: IntakeConfig, _source: LeadSource, _actor: str | None
        ) -> VerifiedSource:
            return verified

    async def allow(access: IntakeAccess) -> None:
        if case == "closed_route" and access.channel_id == "3":
            raise PermissionError("route closed")

    async def allow_read(_: object) -> None:
        pass

    draft = LeadDraft(
        source=source,
        classification="needs_person"
        if case == "provider_notice"
        else "other"
        if case == "document_only"
        else "routed"
        if case == "closed_route"
        else "project",
        held_kind="legal",
        route="course" if case == "closed_route" else None,
        opportunity_description="Forecasting",
        thread_content="DRAFT: reply",
        enquirer_email="wrong@example.test" if case == "not_in_mail" else "person@example.test",
        company_name="Synthetic",
        company_domain="synthetic.example",
        enquirer_evidence="From: Person <person@example.test>",
        company_evidence="Person, Synthetic synthetic.example",
    )
    record = await IntakeService(
        store,
        SourcePort(),  # pyright: ignore[reportArgumentType]
        allow,
        authorize_read=allow_read,
    ).decide(draft, "9")
    assert not isinstance(record, NamedHoldReceipt)
    assert record.submission is not None and record.submission.needs_person
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0
        assert await session.scalar(select(func.count()).select_from(LeadIntakeRecord)) == 1
