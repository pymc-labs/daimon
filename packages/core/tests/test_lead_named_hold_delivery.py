"""Named held mail has its own delivery path and stays out of intake readers."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from cryptography.fernet import Fernet
from daimon.core._models import LeadNamedHold, Tenant
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig, LeadSource, LeadSourceKind
from daimon.core.lead_named_hold_notices import poll_named_holds_once
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.lead_intake import IntakeStore, erase_named_holds_for_user
from daimon.core.stores.lead_named_holds import claim, due, issues, settle
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker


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


async def test_two_workers_claim_one_delivery_and_expired_mail_stays_unseen(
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
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-1"
    )
    await store.capture_named_hold(config, source, "legal", ("8",))
    now = datetime.now(UTC)
    assert len(await due(sessions, now)) == 1
    first, second = await asyncio.gather(
        claim(sessions, tenant.id, store.digest_of(source), "8", now),
        claim(sessions, tenant.id, store.digest_of(source), "8", now),
    )
    assert sum(item is not None for item in (first, second)) == 1
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        row.expires_at = now - timedelta(seconds=1)
    assert await due(sessions, now) == []
    assert await claim(sessions, tenant.id, store.digest_of(source), "8", now) is None
    assert await issues(sessions, tenant.id) == []


async def test_retry_is_bounded_and_refusal_is_the_operator_issue(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-2"
    )
    await store.capture_named_hold(config, source, "legal", ("8",))
    now = datetime.now(UTC)
    times = [now]
    calls: list[tuple[str, str]] = []

    async def send(
        _tenant: object, _guild: str, person: str, url: str, nonce: str
    ) -> tuple[str, str | None]:
        calls.append((person, nonce))
        assert url.endswith("/#all/hold-2")
        return "retry", None

    for attempt in range(5):
        assert (
            await poll_named_holds_once(
                sessions, fernet, send, clock=lambda: times[0], retry_after=timedelta(seconds=1)
            )
            == 0
        )
        if attempt + 1 < 5:
            assert await issues(sessions, tenant.id) == []
        times[0] += timedelta(seconds=2)
    assert len(calls) == 5
    assert len({nonce for _, nonce in calls}) == 1
    rows = await issues(sessions, tenant.id)
    assert len(rows) == 1
    kind, at, person, reason = rows[0]
    assert (kind, person, reason) == (
        "legal",
        "8",
        "Private message did not arrive after five tries",
    )
    assert at == times[0] - timedelta(seconds=2)
    assert await poll_named_holds_once(sessions, fernet, send, clock=lambda: times[0]) == 0
    assert len(calls) == 5
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == "refused"
        assert row.deliveries["8"]["reason"] == reason
        assert "hold-2" not in str(row.deliveries)


async def test_erased_recipient_and_archived_workspace_are_never_claimed(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-3"
    )
    await store.capture_named_hold(config, source, "legal", ("8", "9"))
    now = datetime.now(UTC)
    async with sessions() as session, session.begin():
        assert await erase_named_holds_for_user(session, tenant.id, "8") == 1
    assert await claim(sessions, tenant.id, store.digest_of(source), "8", now) is None
    assert await due(sessions, now) == [(tenant.id, store.digest_of(source), "9")]
    async with sessions() as session, session.begin():
        row = await session.get(Tenant, tenant.id)
        assert row is not None
        row.archived_at = now
    assert await due(sessions, now) == []
    assert await claim(sessions, tenant.id, store.digest_of(source), "9", now) is None


async def test_crashed_send_reuses_nonce_and_a_late_batch_gets_a_fresh_claim_time(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    for message in ("hold-4", "hold-5"):
        await store.capture_named_hold(
            config,
            LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message),
            "legal",
            ("8",),
        )
    now = datetime.now(UTC)
    times = [now]
    sends: list[tuple[str, str]] = []

    async def send(
        _tenant: object, _guild: str, _person: str, url: str, nonce: str
    ) -> tuple[str, str | None]:
        sends.append((url, nonce))
        if url.endswith("hold-4"):
            times[0] += timedelta(minutes=6)
        return "sent", None

    assert await poll_named_holds_once(sessions, fernet, send, clock=lambda: times[0]) == 2
    assert len(sends) == 2
    second = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-5"
    )
    async with sessions() as session:
        row = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.source_digest == store.digest_of(second))
        )
        assert row is not None
        assert row.deliveries["8"]["at"] == times[0].isoformat()

    first = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-4")
    async with sessions() as session, session.begin():
        row = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.source_digest == store.digest_of(first))
        )
        assert row is not None
        row.deliveries = {}
    claim_one = await claim(sessions, tenant.id, store.digest_of(first), "8", times[0])
    assert claim_one is not None
    # The process dies after the platform receives the DM, before settlement.
    visible_messages = {claim_one.nonce}
    assert await claim(sessions, tenant.id, store.digest_of(first), "8", times[0]) is None
    recovered = await claim(
        sessions, tenant.id, store.digest_of(first), "8", times[0] + timedelta(minutes=6)
    )
    assert recovered is not None and recovered.nonce == claim_one.nonce
    visible_messages.add(recovered.nonce)
    assert len(visible_messages) == 1, "the platform deduplicates a repeated nonce in its window"
    await settle(sessions, recovered, "sent", None, times[0] + timedelta(minutes=6))
    assert (
        await claim(
            sessions, tenant.id, store.digest_of(first), "8", times[0] + timedelta(minutes=12)
        )
        is None
    )


async def test_two_pollers_send_only_once_while_a_delivery_is_in_flight(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-6"
    )
    await store.capture_named_hold(config, source, "legal", ("8",))
    entered, finish = asyncio.Event(), asyncio.Event()
    sends: list[str] = []

    async def send(
        _tenant: object, _guild: str, _person: str, _url: str, nonce: str
    ) -> tuple[str, str | None]:
        sends.append(nonce)
        entered.set()
        await finish.wait()
        return "sent", None

    now = datetime.now(UTC)
    first = asyncio.create_task(poll_named_holds_once(sessions, fernet, send, clock=lambda: now))
    try:
        async with hang_limit("first delivery reaches the platform"):
            await entered.wait()
        assert await poll_named_holds_once(sessions, fernet, send, clock=lambda: now) == 0
        assert len(sends) == 1
    finally:
        finish.set()
    async with hang_limit("first delivery settles"):
        assert await first == 1
    assert await poll_named_holds_once(sessions, fernet, send, clock=lambda: now) == 0
    assert len(sends) == 1
