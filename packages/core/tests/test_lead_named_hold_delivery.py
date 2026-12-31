"""Named held mail has its own delivery path and stays out of intake readers."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import uuid4

import discord
import pytest
import structlog.testing
from aiohttp import ClientConnectionError
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.discord.lead_notice import discord_named_hold_notifier
from daimon.core._models import LeadNamedHold, Tenant
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig, IntakePolicy, LeadSource, LeadSourceKind
from daimon.core.lead_named_hold_notices import (
    poll_interval,
    poll_named_holds_once,
    run_named_hold_poller,
)
from daimon.core.stores import lead_named_holds as hold_data
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.lead_intake import IntakeStore, erase_named_holds_for_user
from daimon.core.stores.lead_named_holds import (
    OUTCOME_BY_CONDITION,
    Condition,
    Outcome,
    claim,
    due,
    enter_send,
    issues,
    ready_for_send,
    settle,
)
from daimon.testing.discord_surface import OfflineDiscordGateway
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .conftest import wait_for_pg_blocker


def _prepare(send):
    """Adapt a test transport to the production prepare/attempt boundary."""

    async def prepare(tenant, guild, person):
        async def attempt(url, nonce, should_stop):
            if should_stop():
                return Outcome.GIVE_BACK, None
            return await send(tenant, guild, person, url, nonce)

        return attempt

    return prepare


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


async def _held(
    db_nullpool_engine: AsyncEngine, message: str, recipients: tuple[str, ...] = ("8",)
) -> tuple[async_sessionmaker[AsyncSession], TenantRow, MultiFernet, IntakeStore, LeadSource]:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    await store.set_policy(IntakePolicy(held_user_ids={"legal": recipients}))
    await store.capture_named_hold(config, source, "legal")
    return sessions, tenant, fernet, store, source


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
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    await store.capture_named_hold(config, source, "legal")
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
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    await store.capture_named_hold(config, source, "legal")
    now = datetime.now(UTC)
    times = [now]
    calls: list[tuple[str, str]] = []

    async def send(
        _tenant: object,
        _guild: str,
        person: str,
        url: str,
        nonce: str,
    ) -> tuple[Outcome, str | None]:
        calls.append((person, nonce))
        assert url.endswith("/#all/hold-2")
        return Outcome.RETRY, None

    for attempt in range(5):
        assert (
            await poll_named_holds_once(
                sessions,
                fernet,
                _prepare(send),
                clock=lambda: times[0],
                retry_after=timedelta(seconds=1),
            )
            == 0
        )
        if attempt + 1 < 5:
            assert await issues(sessions, tenant.id) == []
            async with sessions() as session:
                row = await session.scalar(select(LeadNamedHold))
                assert row is not None and row.deliveries["8"]["attempts"] == attempt + 1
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
    assert (
        await poll_named_holds_once(sessions, fernet, _prepare(send), clock=lambda: times[0]) == 0
    )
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
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8", "9")}))
    await store.capture_named_hold(config, source, "legal")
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


@pytest.mark.parametrize(("elapsed_s", "delivered"), [(130, 1), (190, 2)])
async def test_crash_after_accepted_send_reuses_nonce_within_window_and_retries_after_it(
    db_nullpool_engine: AsyncEngine, db_clean: None, elapsed_s: int, delivered: int
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-crash")
    start = datetime.now(UTC)
    elapsed = [0.0]
    gateway = OfflineDiscordGateway(
        evidence_id="held-mail",
        channel_id=108,
        clock=lambda: elapsed[0],
        nonce_window_s=OfflineDiscordGateway.NONCE_WINDOW_S,
    )
    client = discord.Client(intents=discord.Intents.none())
    client._connection.http = cast(Any, gateway)  # pyright: ignore[reportPrivateUsage]
    channel = discord.PartialMessageable(state=client._connection, id=108)  # pyright: ignore[reportPrivateUsage]

    async def open_dm(_guild: int, _user: int) -> discord.abc.Messageable:
        return channel

    notifier = discord_named_hold_notifier(open_dm, lambda: False, {})
    first = await claim(sessions, tenant.id, _store.digest_of(_source), "8", start)
    assert first is not None
    assert await enter_send(sessions, first, start)
    prepared = await notifier(first.tenant_id, first.guild_id, "8")
    assert callable(prepared)
    assert await prepared(
        "https://mail.google.com/mail/u/owner@example.test/#all/hold-crash",
        first.nonce,
        lambda: False,
    ) == (Outcome.SENT, None)
    # The process dies before settlement. Its durable claim is all recovery has.
    assert len(gateway.events) == 1
    elapsed[0] = float(elapsed_s)
    assert (
        await poll_named_holds_once(
            sessions, fernet, notifier, clock=lambda: start + timedelta(seconds=elapsed[0])
        )
        == 1
    )
    assert len(gateway.events) == delivered
    assert all("subject from mail" not in event.message.payload_json for event in gateway.events)
    assert all("body from mail" not in event.message.payload_json for event in gateway.events)
    assert await issues(sessions, tenant.id) == []


async def test_second_poller_finishes_another_hold_while_first_is_in_flight(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, _tenant, fernet, store, _source = await _held(db_nullpool_engine, "hold-worker-1")
    config, _ = await store.configuration()
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("9",)}))
    await store.capture_named_hold(
        config,
        LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-worker-2"
        ),
        "legal",
    )
    entered, finish = asyncio.Event(), asyncio.Event()
    sends: list[str] = []

    async def send(
        _tenant: object,
        _guild: str,
        person: str,
        _url: str,
        _nonce: str,
    ) -> tuple[Outcome, str | None]:
        sends.append(person)
        if person == "8":
            entered.set()
            await finish.wait()
        return Outcome.SENT, None

    now = datetime.now(UTC)
    first = asyncio.create_task(
        poll_named_holds_once(sessions, fernet, _prepare(send), clock=lambda: now)
    )
    try:
        async with hang_limit("first delivery reaches the platform"):
            await entered.wait()
            second = asyncio.create_task(
                poll_named_holds_once(sessions, fernet, _prepare(send), clock=lambda: now)
            )
            assert await second == 1
        assert sends == ["8", "9"]
    finally:
        finish.set()
    assert await first == 1
    assert await poll_named_holds_once(sessions, fernet, _prepare(send), clock=lambda: now) == 0
    assert sends == ["8", "9"]


@pytest.mark.parametrize("last_recipient", [False, True])
async def test_account_erasure_completes_while_private_channel_opens(
    db_nullpool_engine: AsyncEngine, db_clean: None, last_recipient: bool
) -> None:
    from daimon.core.purge import purge_account
    from daimon.testing.factories import make_account, make_platform_principal

    recipients = ("8",) if last_recipient else ("8", "9")
    sessions, tenant, fernet, store, source = await _held(
        db_nullpool_engine, "hold-erase", recipients
    )
    async with sessions() as session, session.begin():
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="8", tenant=tenant, account=account
        )
    entered, finish = asyncio.Event(), asyncio.Event()
    sends: list[int] = []

    async def open_dm(_guild: int, user: int) -> Any:
        if user == 8:
            entered.set()
            await finish.wait()

        class Channel:
            async def send(self, **_: object) -> None:
                sends.append(user)

        return Channel()

    worker = asyncio.create_task(
        poll_named_holds_once(
            sessions,
            fernet,
            discord_named_hold_notifier(open_dm, lambda: False, {}),
            should_stop=lambda: bool(sends),
        )
    )
    async with hang_limit("private channel opening"):
        await entered.wait()
        await purge_account(doors=(), confirmation=None, sm=sessions, account_id=account.id)
    finish.set()
    assert await worker == (0 if last_recipient else 1)
    assert sends == ([] if last_recipient else [9])
    assert await claim(sessions, tenant.id, store.digest_of(source), "8", datetime.now(UTC)) is None
    if last_recipient:
        async with sessions() as session:
            assert await session.scalar(select(LeadNamedHold)) is None


async def test_expiry_during_private_channel_open_prevents_outbound_request(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, _tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-expire")
    start = datetime.now(UTC)
    now = [start]
    entered, finish = asyncio.Event(), asyncio.Event()
    sends: list[int] = []

    async def open_dm(_guild: int, _user: int) -> Any:
        entered.set()
        await finish.wait()

        class Channel:
            async def send(self, **_: object) -> None:
                sends.append(1)

        return Channel()

    notifier = discord_named_hold_notifier(open_dm, lambda: False, {})
    worker = asyncio.create_task(
        poll_named_holds_once(sessions, fernet, notifier, clock=lambda: now[0])
    )
    async with hang_limit("private channel opening"):
        await entered.wait()
    now[0] += timedelta(days=91)
    finish.set()
    assert await worker == 0
    assert sends == []


async def test_workspace_dm_switch_is_rechecked_after_channel_open(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-dm-off")
    entered, release = asyncio.Event(), asyncio.Event()
    sends: list[int] = []

    async def open_dm(_guild: int, _user: int) -> Any:
        entered.set()
        await release.wait()

        class Channel:
            async def send(self, **_: object) -> None:
                sends.append(1)

        return Channel()

    worker = asyncio.create_task(
        poll_named_holds_once(
            sessions, fernet, discord_named_hold_notifier(open_dm, lambda: False, {})
        )
    )
    async with hang_limit("private channel opens before the final switch check"):
        await entered.wait()
        async with sessions() as session, session.begin():
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    release.set()
    assert await worker == 0
    assert sends == []
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == "retry"
        assert row.deliveries["8"]["attempts"] == 1
        assert row.deliveries["8"]["nonce"]


async def test_private_channel_transport_timeout_retries(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-open-timeout")

    async def open_dm(_guild: int, _user: int) -> Any:
        raise TimeoutError("synthetic transport timeout")

    assert (
        await poll_named_holds_once(
            sessions, fernet, discord_named_hold_notifier(open_dm, lambda: False, {})
        )
        == 0
    )
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == "retry"
        assert row.deliveries["8"]["attempts"] == 1
    assert await issues(sessions, tenant.id) == []


async def test_five_channel_open_failures_refuse_and_list_the_notice(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-open-five")
    now = [datetime.now(UTC)]

    async def open_dm(_guild: int, _user: int) -> Any:
        raise TimeoutError("synthetic transport timeout")

    notifier = discord_named_hold_notifier(open_dm, lambda: False, {})
    nonces: list[str] = []
    for attempt in range(5):
        assert (
            await poll_named_holds_once(
                sessions,
                fernet,
                notifier,
                clock=lambda: now[0],
                retry_after=timedelta(seconds=1),
            )
            == 0
        )
        async with sessions() as session:
            row = await session.scalar(select(LeadNamedHold))
            assert row is not None
            if attempt < 4:
                assert await issues(sessions, tenant.id) == []
                assert row.deliveries["8"]["state"] == "retry"
                assert row.deliveries["8"]["attempts"] == attempt + 1
                nonces.append(row.deliveries["8"]["nonce"])
            else:
                assert row.deliveries["8"]["state"] == "refused"
        now[0] += timedelta(seconds=2)
    assert len(set(nonces)) == 1
    assert [
        (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
    ] == [("legal", "8", "Private message did not arrive after five tries")]


@pytest.mark.parametrize(
    ("opening", "prior_spent", "expected_reason"),
    [
        ("timeout", 4, "Private message did not arrive after five tries"),
        ("refused", 0, "Discord could not deliver a private message"),
        ("stop_before", 2, None),
    ],
)
async def test_stop_never_replaces_an_opening_outcome(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
    opening: str,
    prior_spent: int,
    expected_reason: str | None,
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-stop-open")
    now = datetime.now(UTC)
    previous = {
        "state": "retry",
        "at": (now - timedelta(minutes=5)).isoformat(),
        "attempts": prior_spent,
        "nonce": "42",
    }
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.deliveries = {"8": previous}
    stop = [False]
    checks = [0]

    def should_stop() -> bool:
        checks[0] += 1
        return stop[0] or (opening == "stop_before" and checks[0] >= 2)

    async def open_dm(_guild: int, _user: int) -> Any:
        assert opening != "stop_before", "a stopped worker must not open the channel"
        stop[0] = True
        if opening == "timeout":
            raise TimeoutError("synthetic channel timeout")
        raise discord.Forbidden(MagicMock(status=403, reason="Forbidden"), "closed")

    assert (
        await poll_named_holds_once(
            sessions,
            fernet,
            discord_named_hold_notifier(open_dm, lambda: False, {}),
            clock=lambda: now,
            should_stop=should_stop,
        )
        == 0
    )
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        if expected_reason is None:
            assert row.deliveries["8"]["state"] == "retry"
            assert row.deliveries["8"]["attempts"] == 3
            assert row.deliveries["8"]["nonce"] == "42"
        else:
            assert row.deliveries["8"]["state"] == "refused"
            assert row.deliveries["8"]["attempts"] == prior_spent + 1
    listed = [
        (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
    ]
    assert listed == ([] if expected_reason is None else [("legal", "8", expected_reason)])
    if expected_reason is None:
        next_claim = await claim(sessions, tenant.id, _store.digest_of(_source), "8", now)
        assert next_claim is not None and next_claim.nonce == "42"
        async with sessions() as session:
            row = await session.scalar(select(LeadNamedHold))
            assert row is not None and row.deliveries["8"]["attempts"] == 4


async def test_mixed_claims_count_once_and_pre_entry_release_still_counts(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-mixed")
    digest = store.digest_of(source)
    now = datetime.now(UTC)
    nonce: str | None = None
    for index, entered in enumerate((False, True, None, False, True)):
        at = now + timedelta(minutes=index)
        item = await claim(sessions, tenant.id, digest, "8", at)
        assert item is not None
        if nonce is None:
            nonce = item.nonce
        assert item.nonce == nonce
        if entered:
            assert await enter_send(sessions, item, at)
        await settle(
            sessions, item, Outcome.GIVE_BACK if entered is None else Outcome.RETRY, None, at
        )
        if index < 4:
            async with sessions() as session:
                row = await session.scalar(select(LeadNamedHold))
                assert row is not None
                assert row.deliveries["8"]["state"] == "retry"
                assert row.deliveries["8"]["attempts"] == index + 1
                assert row.deliveries["8"]["nonce"] == nonce
            assert await issues(sessions, tenant.id) == []
    assert [
        (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
    ] == [("legal", "8", "Private message did not arrive after five tries")]
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == "refused"
        assert row.deliveries["8"]["attempts"] == 5
        assert row.deliveries["8"]["nonce"] == nonce


@pytest.mark.parametrize("settlement_lost", [False, True])
@pytest.mark.parametrize(
    ("entered", "outcome"),
    [
        (True, Outcome.SENT),
        (False, Outcome.RETRY),
        (True, Outcome.RETRY),
        (False, Outcome.REFUSED),
        (False, Outcome.GIVE_BACK),
    ],
)
async def test_claim_spends_once_for_every_outcome_even_if_settlement_is_lost(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
    entered: bool,
    outcome: Outcome,
    settlement_lost: bool,
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-cost")
    now = datetime.now(UTC)
    digest = store.digest_of(source)
    item = await claim(sessions, tenant.id, digest, "8", now)
    assert item is not None
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["attempts"] == 1
        assert row.deliveries["8"]["nonce"] == item.nonce
    if entered:
        assert await enter_send(sessions, item, now)
        async with sessions() as session:
            row = await session.scalar(select(LeadNamedHold))
            assert row is not None and row.deliveries["8"]["attempts"] == 1
    if settlement_lost:
        recovered = await claim(sessions, tenant.id, digest, "8", now + timedelta(minutes=3))
        assert recovered is not None and recovered.nonce == item.nonce
        async with sessions() as session:
            row = await session.scalar(select(LeadNamedHold))
            assert row is not None and row.deliveries["8"]["attempts"] == 2
        return
    await settle(
        sessions,
        item,
        outcome,
        "Recipient is unavailable" if outcome == Outcome.REFUSED else None,
        now,
    )
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == (
            "retry" if outcome == Outcome.GIVE_BACK else outcome.value
        )
        assert row.deliveries["8"]["attempts"] == 1
        assert row.deliveries["8"]["nonce"] == item.nonce
    if outcome == Outcome.REFUSED:
        assert [reason for _, _, _, reason in await issues(sessions, tenant.id)] == [
            "Recipient is unavailable"
        ]
    if outcome == Outcome.GIVE_BACK:
        released = await claim(sessions, tenant.id, digest, "8", now, timedelta(hours=1))
        assert released is not None and released.nonce == item.nonce
        async with sessions() as session:
            row = await session.scalar(select(LeadNamedHold))
            assert row is not None and row.deliveries["8"]["attempts"] == 2


async def test_five_lost_settlements_refuse_without_a_sixth_claim(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-lost-five")
    now = datetime.now(UTC)
    digest = store.digest_of(source)
    nonce: str | None = None
    for number in range(1, 6):
        at = now + timedelta(minutes=3 * (number - 1))
        item = await claim(sessions, tenant.id, digest, "8", at)
        assert item is not None
        nonce = nonce or item.nonce
        assert item.nonce == nonce
        if number % 2:
            assert await enter_send(sessions, item, at)
        async with sessions() as session:
            row = await session.scalar(select(LeadNamedHold))
            assert row is not None and row.deliveries["8"]["attempts"] == number
            assert row.deliveries["8"]["nonce"] == nonce
    recovered_at = now + timedelta(minutes=15)
    assert await claim(sessions, tenant.id, digest, "8", recovered_at) is None
    assert await claim(sessions, tenant.id, digest, "8", recovered_at) is None
    assert await due(sessions, recovered_at) == []
    assert [reason for _, _, _, reason in await issues(sessions, tenant.id)] == [
        "Private message delivery could not be confirmed"
    ]
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["state"] == "refused"
        assert row.deliveries["8"]["attempts"] == 5
        assert row.deliveries["8"]["nonce"] == nonce


@pytest.mark.parametrize(("prior_spent", "stopping"), [(0, True), (4, True), (4, False)])
async def test_entered_connection_error_spends_attempt_even_during_shutdown(
    db_nullpool_engine: AsyncEngine, db_clean: None, prior_spent: int, stopping: bool
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-fifth-error")
    now = datetime.now(UTC)
    if prior_spent:
        async with sessions() as session, session.begin():
            row = await session.scalar(select(LeadNamedHold).with_for_update())
            assert row is not None
            row.deliveries = {
                "8": {
                    "state": "retry",
                    "at": (now - timedelta(minutes=5)).isoformat(),
                    "attempts": prior_spent,
                    "nonce": "42",
                }
            }
    stop = [False]

    async def open_dm(_guild: int, _user: int) -> Any:
        class Channel:
            async def send(self, **_: object) -> None:
                stop[0] = stopping
                raise ClientConnectionError("connection closed")

        return Channel()

    assert (
        await poll_named_holds_once(
            sessions,
            fernet,
            discord_named_hold_notifier(open_dm, lambda: False, {}),
            clock=lambda: now,
            should_stop=lambda: stop[0],
        )
        == 0
    )
    if prior_spent == 4:
        assert [
            (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
        ] == [("legal", "8", "Private message did not arrive after five tries")]
    else:
        assert await issues(sessions, tenant.id) == []
        async with sessions() as session:
            row = await session.scalar(select(LeadNamedHold))
            assert row is not None
            assert row.deliveries["8"]["state"] == "retry"
            assert row.deliveries["8"]["attempts"] == 1


@pytest.mark.parametrize("spent_before_open", [0, 4])
async def test_slow_channel_open_restarts_stale_clock_before_send(
    db_nullpool_engine: AsyncEngine, db_clean: None, spent_before_open: int
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-slow-open")
    now = [datetime.now(UTC)]
    if spent_before_open:
        async with sessions() as session, session.begin():
            row = await session.scalar(select(LeadNamedHold).with_for_update())
            assert row is not None
            row.deliveries = {
                "8": {
                    "state": "retry",
                    "at": (now[0] - timedelta(minutes=5)).isoformat(),
                    "attempts": spent_before_open,
                    "nonce": "42",
                }
            }
    entered, finish = asyncio.Event(), asyncio.Event()

    async def open_dm(_guild: int, _user: int) -> Any:
        now[0] += timedelta(seconds=125)

        class Channel:
            async def send(self, **_: object) -> None:
                entered.set()
                await finish.wait()

        return Channel()

    notifier = discord_named_hold_notifier(open_dm, lambda: False, {})
    first = asyncio.create_task(
        poll_named_holds_once(sessions, fernet, notifier, clock=lambda: now[0])
    )
    try:
        async with hang_limit("slow-open send enters the transport"):
            await entered.wait()
            now[0] += timedelta(milliseconds=10)
            assert await due(sessions, now[0]) == []
            assert (
                await poll_named_holds_once(sessions, fernet, notifier, clock=lambda: now[0]) == 0
            )
            assert await issues(sessions, tenant.id) == []
    finally:
        finish.set()
    assert await first == 1
    assert await issues(sessions, tenant.id) == []


async def test_erasure_after_final_read_does_not_wait_or_restore_the_row(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    from daimon.core.purge import purge_account
    from daimon.testing.factories import make_account, make_platform_principal

    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-send-purge")
    async with sessions() as session, session.begin():
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="8", tenant=tenant, account=account
        )
    gateway = OfflineDiscordGateway(evidence_id="purge", channel_id=108, clock=lambda: 0.0)
    client = discord.Client(intents=discord.Intents.none())
    client._connection.http = cast(Any, gateway)  # pyright: ignore[reportPrivateUsage]
    channel = discord.PartialMessageable(state=client._connection, id=108)  # pyright: ignore[reportPrivateUsage]

    async def open_dm(_guild: int, _user: int) -> discord.abc.Messageable:
        return channel

    entered, release = asyncio.Event(), asyncio.Event()
    gateway.pause_next_send(entered, release)
    with structlog.testing.capture_logs() as logs:
        worker = asyncio.create_task(
            poll_named_holds_once(
                sessions, fernet, discord_named_hold_notifier(open_dm, lambda: False, {})
            )
        )
        async with hang_limit("outbound attempt reaches transport"):
            await entered.wait()
            await purge_account(doors=(), confirmation=None, sm=sessions, account_id=account.id)
        assert gateway.events == []
        release.set()
        assert await worker == 1
    assert len(gateway.events) == 1
    async with sessions() as session:
        assert await session.scalar(select(LeadNamedHold)) is None
    assert all(value != "8" for entry in logs for value in entry.values())


async def test_successful_send_settles_after_a_long_platform_wait(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    from daimon.testing.stopped_clock import stopped_clock

    sessions, _tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-slow")
    entered, release = asyncio.Event(), asyncio.Event()

    async def send(
        _tenant: object,
        _guild: str,
        _person: str,
        _url: str,
        _nonce: str,
    ) -> tuple[Outcome, str | None]:
        entered.set()
        await release.wait()
        return Outcome.SENT, None

    with stopped_clock() as stopped:
        worker = asyncio.create_task(poll_named_holds_once(sessions, fernet, _prepare(send)))
        async with hang_limit("outbound attempt starts"):
            await entered.wait()
        await stopped.advance(3)
        release.set()
        assert await worker == 1
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["state"] == "sent"


async def test_lost_claim_before_send_still_spends_an_attempt(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-unstarted")
    now = datetime.now(UTC)
    first = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
    assert first is not None
    recovered = await claim(
        sessions, tenant.id, store.digest_of(source), "8", now + timedelta(minutes=3)
    )
    assert recovered is not None
    assert recovered.nonce == first.nonce
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["attempts"] == 2


@pytest.mark.parametrize("prior_spent", [0, 4])
async def test_lost_started_claim_counts_one_unconfirmed_attempt(
    db_nullpool_engine: AsyncEngine, db_clean: None, prior_spent: int
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-started")
    now = datetime.now(UTC)
    if prior_spent:
        async with sessions() as session, session.begin():
            row = await session.scalar(select(LeadNamedHold).with_for_update())
            assert row is not None
            row.deliveries = {
                "8": {
                    "state": "retry",
                    "at": (now - timedelta(minutes=5)).isoformat(),
                    "attempts": prior_spent,
                    "nonce": "42",
                }
            }
    first = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
    assert first is not None
    assert await enter_send(sessions, first, now - timedelta(seconds=30))
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["at"] == now.isoformat()
    recovered = await claim(
        sessions, tenant.id, store.digest_of(source), "8", now + timedelta(minutes=3)
    )
    if prior_spent:
        assert recovered is None
        assert [
            (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
        ] == [("legal", "8", "Private message delivery could not be confirmed")]
        return
    assert recovered is not None
    assert recovered.nonce == first.nonce
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["attempts"] == prior_spent + 2


async def test_first_release_spends_claim_and_keeps_nonce_across_claims(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(
        db_nullpool_engine, "hold-first-giveback"
    )
    now = datetime.now(UTC)
    digest = store.digest_of(source)
    first = await claim(sessions, tenant.id, digest, "8", now)
    assert first is not None
    await settle(sessions, first, Outcome.GIVE_BACK, None, now)
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["attempts"] == 1
        assert row.deliveries["8"]["nonce"] == first.nonce
    for spent in range(1, 4):
        item = await claim(sessions, tenant.id, digest, "8", now + timedelta(minutes=spent))
        assert item is not None and item.nonce == first.nonce
        assert await enter_send(sessions, item, now + timedelta(minutes=spent))
        await settle(sessions, item, Outcome.RETRY, None, now + timedelta(minutes=spent))
    last = await claim(sessions, tenant.id, digest, "8", now + timedelta(minutes=4))
    assert last is not None and last.nonce == first.nonce
    assert await enter_send(sessions, last, now + timedelta(minutes=4))
    await settle(sessions, last, Outcome.SENT, None, now + timedelta(minutes=4))
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["state"] == "sent"
        assert row.deliveries["8"]["attempts"] == 5


async def test_old_claim_cannot_settle_a_recovered_claim(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-reclaimed")
    now = datetime.now(UTC)
    first = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
    assert first is not None
    recovered_at = now + timedelta(minutes=3)
    second = await claim(sessions, tenant.id, store.digest_of(source), "8", recovered_at)
    assert second is not None
    await settle(sessions, first, Outcome.SENT, None, recovered_at)
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == "sending"
        assert row.deliveries["8"]["token"] == second.token


async def test_exhausted_stale_claim_refuses_once_under_two_workers(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-stale")
    now = datetime.now(UTC)
    claims = []
    for attempt in range(5):
        item = await claim(
            sessions,
            tenant.id,
            store.digest_of(source),
            "8",
            now + timedelta(minutes=3 * attempt),
        )
        assert item is not None
        assert await enter_send(sessions, item, now + timedelta(minutes=3 * attempt))
        claims.append(item)
    assert len({item.nonce for item in claims}) == 1
    recovered_at = now + timedelta(minutes=15)
    recovered = await asyncio.gather(
        claim(sessions, tenant.id, store.digest_of(source), "8", recovered_at),
        claim(sessions, tenant.id, store.digest_of(source), "8", recovered_at),
    )
    assert recovered == [None, None]
    assert [
        (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
    ] == [("legal", "8", "Private message delivery could not be confirmed")]


async def test_stopping_worker_releases_claim_without_retry_wait(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, store, source = await _held(db_nullpool_engine, "hold-stop")
    stop = [False]
    now = datetime.now(UTC)
    previous = {
        "state": "retry",
        "at": (now - timedelta(hours=2)).isoformat(),
        "attempts": 3,
        "nonce": "42",
    }
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.deliveries = {"8": previous}

    async def prepare(_tenant: object, _guild: str, _person: str):
        stop[0] = True

        async def attempt(_url: str, _nonce: str, _should_stop):
            pytest.fail("a stopping worker must not start a send")

        return attempt

    assert (
        await poll_named_holds_once(
            sessions,
            fernet,
            prepare,
            clock=lambda: now,
            retry_after=timedelta(hours=1),
            should_stop=lambda: stop[0],
        )
        == 0
    )
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == "retry"
        assert row.deliveries["8"]["attempts"] == 4
        assert row.deliveries["8"]["nonce"] == "42"
    next_claim = await claim(
        sessions, tenant.id, store.digest_of(source), "8", now, timedelta(hours=1)
    )
    assert next_claim is not None and next_claim.nonce == "42"
    assert await enter_send(sessions, next_claim, now)
    await settle(sessions, next_claim, Outcome.RETRY, None, now)
    assert [
        (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
    ] == [("legal", "8", "Private message did not arrive after five tries")]


@pytest.mark.parametrize(
    ("spent_before", "stopping", "lost"),
    [
        (0, True, None),
        (4, True, None),
        (0, False, None),
        (0, False, "messages"),
        (0, False, "workspace"),
    ],
)
async def test_sibling_lock_wait_does_not_decide_send_or_hide_a_late_stop(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    spent_before: int,
    stopping: bool,
    lost: str | None,
) -> None:
    sessions, tenant, fernet, store, source = await _held(
        db_nullpool_engine, "hold-sibling-lock", ("8", "9")
    )
    normal_lock_timeout = hold_data.PURGE_LOCK_TIMEOUT
    normal_attempts = hold_data.PURGE_ATTEMPTS
    # Each lock retry judges the workspace again, so its loss must land within one wait.
    if lost != "workspace":
        monkeypatch.setattr(hold_data, "PURGE_LOCK_TIMEOUT", "10ms")
        monkeypatch.setattr(hold_data, "PURGE_ATTEMPTS", 500)
    now = datetime.now(UTC)
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.deliveries = {
            "9": {"state": "sent", "at": now.isoformat(), "attempts": 1, "nonce": "sibling"},
            **(
                {
                    "8": {
                        "state": "retry",
                        "at": (now - timedelta(minutes=5)).isoformat(),
                        "attempts": spent_before,
                        "nonce": "first-nonce",
                    }
                }
                if spent_before
                else {}
            ),
        }
    stop = [False]
    sends: list[str] = []
    claimed: list[tuple[int, str]] = []
    entered_after_lock: list[str] = []
    locker = sessions()
    locker_pid: list[int] = []

    def server_of(guild_id: str) -> None:
        # The adapter calls this only after enter_send has committed.
        entered_after_lock.append(guild_id)

    async def open_dm(_guild: int, _user: int) -> Any:
        await locker.begin()
        locker_pid.append((await locker.execute(select(func.pg_backend_pid()))).scalar_one())
        row = await locker.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        delivery = row.deliveries["8"]
        claimed.append((int(delivery["attempts"]), str(delivery["nonce"])))
        # A short transaction for the sibling holds the shared row.
        row.deliveries = {**row.deliveries, "9": {**row.deliveries["9"], "at": now.isoformat()}}

        class Channel:
            async def send(self, **kwargs: object) -> None:
                sends.append(str(kwargs["nonce"]))

        return Channel()

    notifier = discord_named_hold_notifier(open_dm, lambda: False, {}, server_of=server_of)
    with structlog.testing.capture_logs() as logs:
        worker = asyncio.create_task(
            poll_named_holds_once(
                sessions,
                fernet,
                notifier,
                clock=lambda: now,
                should_stop=lambda: stop[0],
            )
        )
        try:

            async def entry_waited() -> bool:
                return any(entry["event"] == "lead_named_hold.enter_lock_retry" for entry in logs)

            async def locked() -> bool:
                return bool(claimed)

            async with hang_limit("send entry waits for the sibling's row lock"):
                assert await eventually(locked if lost == "workspace" else entry_waited)
            if lost == "workspace":
                await wait_for_pg_blocker(
                    sessions,
                    blocker=locker_pid[0],
                    work=worker,
                    boundary="send entry waits once for the sibling's row lock",
                )
            stop[0] = stopping
            if lost is not None:
                async with sessions() as session, session.begin():
                    if lost == "messages":
                        await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
                    else:
                        workspace = await session.get(Tenant, tenant.id)
                        assert workspace is not None
                        workspace.archived_at = now
            await locker.commit()
            async with hang_limit("send entry and settlement finish"):
                assert await worker == (0 if stopping or lost else 1)
        finally:
            await locker.rollback()
            await locker.close()
    monkeypatch.setattr(hold_data, "PURGE_LOCK_TIMEOUT", normal_lock_timeout)
    monkeypatch.setattr(hold_data, "PURGE_ATTEMPTS", normal_attempts)
    assert len(claimed) == 1
    if lost == "workspace":
        assert not any(entry["event"] == "lead_named_hold.enter_lock_retry" for entry in logs)
    assert entered_after_lock == ([] if lost else ["1"])
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        delivery = row.deliveries["8"]
        assert delivery["attempts"] == claimed[0][0] == spent_before + 1
        assert delivery["nonce"] == claimed[0][1]
        assert delivery["state"] == (
            "refused" if spent_before == 4 else "retry" if stopping or lost else "sent"
        )
        if (stopping or lost) and spent_before == 0:
            assert delivery["at"] == datetime.fromtimestamp(0, UTC).isoformat()
    assert sends == ([] if stopping or lost else [claimed[0][1]])
    if stopping and spent_before == 0:
        reclaimed = await claim(
            sessions,
            tenant.id,
            store.digest_of(source),
            "8",
            now,
            timedelta(hours=1),
        )
        assert reclaimed is not None and reclaimed.nonce == claimed[0][1]
    if spent_before == 4:
        assert [reason for _, _, _, reason in await issues(sessions, tenant.id)] == [
            "Private message did not arrive after five tries"
        ]
    elif not stopping:
        assert await issues(sessions, tenant.id) == []


async def test_stop_during_an_attempts_pre_call_wait_prevents_the_send(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-attempt-wait")
    entered, release = asyncio.Event(), asyncio.Event()
    stop = [False]
    sends: list[str] = []

    async def open_dm(_guild: int, _user: int) -> Any:
        class Channel:
            async def send(self, **kwargs: object) -> None:
                sends.append(str(kwargs["nonce"]))

        return Channel()

    real_prepare = discord_named_hold_notifier(open_dm, lambda: False, {})

    async def prepare(tenant_id, guild_id, person):
        prepared = await real_prepare(tenant_id, guild_id, person)
        assert callable(prepared)

        async def attempt(url, nonce, should_stop):
            entered.set()
            await release.wait()
            return await prepared(url, nonce, should_stop)

        return attempt

    worker = asyncio.create_task(
        poll_named_holds_once(sessions, fernet, prepare, should_stop=lambda: stop[0])
    )
    try:
        async with hang_limit("attempt reaches its pre-call wait"):
            await entered.wait()
        stop[0] = True
    finally:
        release.set()
    assert await worker == 0
    assert sends == []
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["state"] == "retry"
        assert row.deliveries["8"]["attempts"] == 1
    assert await issues(sessions, tenant.id) == []


@pytest.mark.parametrize("release_after_first_retry", [True, False])
async def test_stopping_release_lock_wait_keeps_claim_spent(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    release_after_first_retry: bool,
) -> None:
    sessions, tenant, fernet, store, source = await _held(db_nullpool_engine, "hold-stop-lock")
    normal_lock_timeout = hold_data.PURGE_LOCK_TIMEOUT
    normal_attempts = hold_data.PURGE_ATTEMPTS
    monkeypatch.setattr(hold_data, "PURGE_LOCK_TIMEOUT", "10ms")
    if release_after_first_retry:
        monkeypatch.setattr(hold_data, "PURGE_ATTEMPTS", 500)
    now = datetime.now(UTC)
    previous = {
        "state": "retry",
        "at": (now - timedelta(hours=2)).isoformat(),
        "attempts": 3,
        "nonce": "42",
    }
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.deliveries = {"8": previous}
    stop = [False]
    first_prepare = [True]
    locker = sessions()

    async def prepare(_tenant: object, _guild: str, _person: str):
        if first_prepare[0]:
            first_prepare[0] = False
            await locker.begin()
            row = await locker.scalar(select(LeadNamedHold).with_for_update())
            assert row is not None
            stop[0] = True

        async def attempt(_url: str, _nonce: str, _should_stop):
            assert not stop[0]
            return Outcome.SENT, None

        return attempt

    with structlog.testing.capture_logs() as logs:
        worker = asyncio.create_task(
            poll_named_holds_once(
                sessions, fernet, prepare, clock=lambda: now, should_stop=lambda: stop[0]
            )
        )
        try:
            if release_after_first_retry:

                async def retried() -> bool:
                    return any(
                        entry["event"] == "lead_named_hold.settle_lock_retry" for entry in logs
                    )

                assert await eventually(retried)
                await locker.rollback()
            async with hang_limit("give-back lock retry finishes"):
                assert await worker == 0
        finally:
            await locker.rollback()
            await locker.close()
    monkeypatch.setattr(hold_data, "PURGE_LOCK_TIMEOUT", normal_lock_timeout)
    monkeypatch.setattr(hold_data, "PURGE_ATTEMPTS", normal_attempts)
    assert any(entry["event"] == "lead_named_hold.settle_lock_retry" for entry in logs)
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["attempts"] == 4
        if release_after_first_retry:
            assert row.deliveries["8"]["state"] == "retry"
            assert row.deliveries["8"]["nonce"] == "42"
        else:
            assert row.deliveries["8"]["state"] == "sending"
    stop[0] = False
    later = now + timedelta(minutes=3)
    assert (
        await poll_named_holds_once(
            sessions, fernet, prepare, clock=lambda: later, should_stop=lambda: stop[0]
        )
        == 1
    )
    assert await issues(sessions, tenant.id) == []
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["state"] == "sent"
        assert row.deliveries["8"]["attempts"] == 5


async def test_failed_release_before_entry_recovers_with_spent_attempt(
    db_nullpool_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions, tenant, fernet, store, source = await _held(db_nullpool_engine, "hold-mark-giveback")
    normal_lock_timeout = hold_data.PURGE_LOCK_TIMEOUT
    normal_retry_pause = hold_data.LOCK_RETRY_S
    monkeypatch.setattr(hold_data, "PURGE_LOCK_TIMEOUT", "10ms")
    monkeypatch.setattr(hold_data, "LOCK_RETRY_S", 0.0)
    now = datetime.now(UTC)
    previous = {
        "state": "retry",
        "at": (now - timedelta(minutes=5)).isoformat(),
        "attempts": 3,
        "nonce": "42",
    }
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.deliveries = {"8": previous}
    item = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
    assert item is not None
    locker = sessions()
    try:
        await locker.begin()
        assert await locker.scalar(select(LeadNamedHold).with_for_update()) is not None
        with pytest.raises(DBAPIError), structlog.testing.capture_logs():
            await settle(sessions, item, Outcome.GIVE_BACK, None, now)
    finally:
        await locker.rollback()
        await locker.close()
    monkeypatch.setattr(hold_data, "PURGE_LOCK_TIMEOUT", normal_lock_timeout)
    monkeypatch.setattr(hold_data, "LOCK_RETRY_S", normal_retry_pause)
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None
        assert row.deliveries["8"]["attempts"] == 4
    later = now + timedelta(minutes=3)

    async def send(
        _tenant: object,
        _guild: str,
        _person: str,
        _url: str,
        _nonce: str,
    ) -> tuple[Outcome, str | None]:
        return Outcome.SENT, None

    assert await poll_named_holds_once(sessions, fernet, _prepare(send), clock=lambda: later) == 1
    assert await issues(sessions, tenant.id) == []
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries["8"]["state"] == "sent"
        assert row.deliveries["8"]["attempts"] == 5


def test_every_delivery_condition_has_one_outcome() -> None:
    assert set(OUTCOME_BY_CONDITION) == set(Condition)


def test_only_claim_writes_the_delivery_attempt_count() -> None:
    import ast
    from pathlib import Path

    tree = ast.parse(Path(hold_data.__file__).read_text())
    writers: list[str] = []
    for function in tree.body:
        if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        for node in ast.walk(function):
            if isinstance(node, ast.Dict) and any(
                isinstance(key, ast.Constant) and key.value == "attempts" for key in node.keys
            ):
                writers.append(function.name)
            if isinstance(node, ast.Call) and any(
                keyword.arg == "attempts" for keyword in node.keywords
            ):
                writers.append(function.name)
            if isinstance(node, ast.Assign | ast.AnnAssign):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                if any(
                    isinstance(target, ast.Subscript)
                    and isinstance(target.slice, ast.Constant)
                    and target.slice.value == "attempts"
                    for target in targets
                ):
                    writers.append(function.name)
    assert writers == ["claim"]
    assert OUTCOME_BY_CONDITION == {
        Condition.DELIVERED: Outcome.SENT,
        Condition.TEMPORARY_FAILURE: Outcome.RETRY,
        Condition.PERMANENT_FAILURE: Outcome.REFUSED,
        Condition.POLICY_BLOCKED: Outcome.REFUSED,
        Condition.WORKER_STOPPING: Outcome.GIVE_BACK,
        Condition.NO_LONGER_ELIGIBLE: Outcome.GIVE_BACK,
        Condition.ATTEMPTS_EXHAUSTED: Outcome.REFUSED,
    }


def test_short_retry_controls_poll_cadence() -> None:
    assert poll_interval(10) == 10
    assert poll_interval(300) == 60


async def test_expired_refusal_disappears_before_retention_purge(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-old")
    now = datetime.now(UTC)
    item = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
    assert item is not None
    await settle(sessions, item, Outcome.REFUSED, "Recipient is unavailable", now)
    assert len(await issues(sessions, tenant.id, now)) == 1
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.expires_at = now - timedelta(seconds=1)
    assert await issues(sessions, tenant.id, now) == []


def test_every_delivery_read_uses_the_live_hold_rule() -> None:
    import ast
    from pathlib import Path

    root = Path(__file__).parents[1] / "daimon" / "core"
    # These operations deliberately include expired rows: capture checks a
    # unique key, and purge, privacy counting and erasure must reach old rows.
    # Decision recovery checks for a receipt until the row is purged.
    all_ages = {
        ("stores/lead_intake.py", "_capture"),
        ("stores/lead_intake.py", "_settled"),
        ("stores/lead_intake.py", "named_receipt"),
        ("stores/lead_intake.py", "_purge"),
        ("stores/lead_intake.py", "count_named_holds_for_user"),
        ("stores/lead_intake.py", "erase_named_holds_for_user"),
    }
    found: set[tuple[str, str]] = set()
    for path in root.rglob("*.py"):
        source = path.read_text()
        if "LeadNamedHold" not in source:
            continue
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            calls = [child for child in ast.walk(node) if isinstance(child, ast.Call)]
            if not any(
                isinstance(call.func, ast.Name) and call.func.id == "select" for call in calls
            ):
                continue
            if not any(
                isinstance(child, ast.Name) and child.id == "LeadNamedHold"
                for child in ast.walk(node)
            ):
                continue
            key = (str(path.relative_to(root)), node.name)
            found.add(key)
            if key not in all_ages:
                assert any(
                    isinstance(call.func, ast.Name) and call.func.id == "live_hold"
                    for call in calls
                ), key
    assert all_ages <= found
    assert {name for path, name in found if path == "stores/lead_named_holds.py"} == {
        "due",
        "claim",
        "ready_for_send",
        "enter_send",
        "write_entry",
        "settle",
        "write_settlement",
        "issues",
    }


def test_who_is_told_and_the_workspace_switch_are_each_read_under_the_lock() -> None:
    import ast
    from pathlib import Path

    stores = Path(hold_data.__file__).parent

    def functions(name: str) -> dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
        return {
            node.name: node
            for node in ast.walk(ast.parse((stores / name).read_text()))
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }

    def calls(function: ast.AST, name: str) -> list[ast.Call]:
        return [
            node
            for node in ast.walk(function)
            if isinstance(node, ast.Call)
            and (
                (isinstance(node.func, ast.Name) and node.func.id == name)
                or (isinstance(node.func, ast.Attribute) and node.func.attr == name)
            )
        ]

    intake = functions("lead_intake.py")
    assert {
        name
        for name, function in intake.items()
        if any(
            isinstance(node, ast.Attribute) and node.attr == "held_user_ids"
            for node in ast.walk(function)
        )
    } == {"_held_people", "accept"}
    assert len(calls(intake["_held_people"], "_current")) == 1
    assert len(calls(intake["accept"], "_current")) == 1
    # `notice_accounts`, outside the store, locks the same row to answer who gets a notice.
    (store,) = (
        node
        for node in ast.parse((stores / "lead_intake.py").read_text()).body
        if isinstance(node, ast.ClassDef) and node.name == "IntakeStore"
    )
    assert {
        function.name
        for function in store.body
        if isinstance(function, ast.AsyncFunctionDef)
        and any(
            isinstance(node, ast.Attribute) and ast.unparse(node) == "LeadIntakeConfig.policy"
            for node in ast.walk(function)
        )
        and any(
            keyword.arg == "read"
            and isinstance(keyword.value, ast.Constant)
            and keyword.value.value is True
            for call in calls(function, "with_for_update")
            for keyword in call.keywords
        )
    } == {"_current"}

    entry = functions("lead_named_holds.py")["write_entry"]
    (lock,) = calls(entry, "with_for_update")
    (switch,) = calls(entry, "dm_enabled")
    # The locking query judges the workspace before it waits; only a later read counts.
    _, live = sorted(calls(entry, "live_tenant_ids"), key=lambda call: call.lineno)
    assert lock.end_lineno is not None
    assert switch.lineno > lock.end_lineno and live.lineno > lock.end_lineno


async def test_stopping_worker_does_not_claim_rest_of_batch(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, store, _source = await _held(db_nullpool_engine, "hold-batch-1")
    config, _ = await store.configuration()
    second_source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-batch-2"
    )
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    await store.capture_named_hold(config, second_source, "legal")
    stop = [False]
    seen: list[str] = []

    async def send(
        _tenant: object,
        _guild: str,
        _person: str,
        url: str,
        _nonce: str,
    ) -> tuple[Outcome, str | None]:
        seen.append(url)
        stop[0] = True
        return Outcome.SENT, None

    now = datetime.now(UTC)
    assert (
        await poll_named_holds_once(
            sessions, fernet, _prepare(send), clock=lambda: now, should_stop=lambda: stop[0]
        )
        == 1
    )
    assert len(seen) == 1
    assert len(await due(sessions, now)) == 1
    async with sessions() as session:
        rows = (await session.scalars(select(LeadNamedHold))).all()
    assert sorted(row.deliveries.get("8", {}).get("state", "") for row in rows) == ["", "sent"]
    assert await issues(sessions, tenant.id) == []


async def test_policy_block_becomes_a_fixed_operator_issue(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    from daimon.core.config import DirectMessagePolicy

    sessions, tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-policy")

    async def open_dm(_guild: int, _user: int) -> Any:
        pytest.fail("policy-blocked delivery must not open a private channel")

    notifier = discord_named_hold_notifier(
        open_dm, lambda: False, {tenant.id: DirectMessagePolicy(mode="disabled")}
    )
    assert await poll_named_holds_once(sessions, fernet, notifier) == 0
    assert [
        (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
    ] == [("legal", "8", "Private message blocked by delivery policy")]


async def test_erasure_after_claim_invalidates_the_send_boundary(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-claimed")
    now = datetime.now(UTC)
    item = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
    assert item is not None
    async with sessions() as session, session.begin():
        assert await erase_named_holds_for_user(session, tenant.id, "8") == 1
    assert not await ready_for_send(sessions, item, now)


async def test_stopped_poller_exits_before_a_long_interval(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    calls = [0]

    def should_stop() -> bool:
        calls[0] += 1
        return calls[0] > 1

    async def send(
        _tenant: object,
        _guild: str,
        _person: str,
        _url: str,
        _nonce: str,
    ) -> tuple[Outcome, str | None]:
        pytest.fail("there is no held mail")

    async with hang_limit("stopped poller exits before another interval"):
        await run_named_hold_poller(
            sessions,
            build_multifernet((Fernet.generate_key().decode(),)),
            _prepare(send),
            should_stop=should_stop,
            stop_event=asyncio.Event(),
            interval_s=3600,
        )
    assert calls == [2]
