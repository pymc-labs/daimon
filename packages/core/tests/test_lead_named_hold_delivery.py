"""Named held mail has its own delivery path and stays out of intake readers."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import uuid4

import discord
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.discord.lead_notice import discord_named_hold_notifier
from daimon.core._models import LeadNamedHold, Tenant
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig, LeadSource, LeadSourceKind
from daimon.core.lead_named_hold_notices import (
    poll_interval,
    poll_named_holds_once,
    run_named_hold_poller,
)
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.lead_intake import IntakeStore, erase_named_holds_for_user
from daimon.core.stores.lead_named_holds import (
    OUTCOME_BY_CONDITION,
    Condition,
    Outcome,
    claim,
    due,
    issues,
    lock_for_send,
    settle,
)
from daimon.testing.discord_surface import OfflineDiscordGateway
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker


def _prepare(send):
    """Adapt a test transport to the production prepare/attempt boundary."""

    async def prepare(tenant, guild, person):
        async def attempt(url, nonce, permitted):
            return await send(tenant, guild, person, url, nonce, permitted)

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
) -> tuple[async_sessionmaker, object, object, object, LeadSource]:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    await store.capture_named_hold(config, source, "legal", recipients)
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
        _tenant: object,
        _guild: str,
        person: str,
        url: str,
        nonce: str,
        permitted: Callable[[], bool],
    ) -> tuple[Outcome, str | None]:
        calls.append((person, nonce))
        assert url.endswith("/#all/hold-2")
        assert permitted()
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
    accepted, release = asyncio.Event(), asyncio.Event()

    async def die_after_accept(tenant_id: object, guild: str, person: str):
        prepared = await notifier(tenant_id, guild, person)
        assert callable(prepared)

        async def attempt(url: str, nonce: str, permitted: Callable[[], bool]):
            result = await prepared(url, nonce, permitted)
            accepted.set()
            await release.wait()
            return result

        return attempt

    first = asyncio.create_task(
        poll_named_holds_once(
            sessions, fernet, die_after_accept, clock=lambda: start + timedelta(seconds=elapsed[0])
        )
    )
    async with hang_limit("Discord accepts the first private card"):
        await accepted.wait()
    assert len(gateway.events) == 1
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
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
    config = _config()
    await store.capture_named_hold(
        config,
        LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-worker-2"
        ),
        "legal",
        ("9",),
    )
    entered, finish = asyncio.Event(), asyncio.Event()
    sends: list[str] = []

    async def send(
        _tenant: object,
        _guild: str,
        person: str,
        _url: str,
        _nonce: str,
        permitted: Callable[[], bool],
    ) -> tuple[Outcome, str | None]:
        assert permitted()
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


async def test_private_channel_timeout_is_a_bounded_retry(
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


async def test_account_erasure_completes_when_send_hits_its_lock_budget(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    from daimon.core.purge import purge_account
    from daimon.testing.factories import make_account, make_platform_principal
    from daimon.testing.stopped_clock import stopped_clock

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
    with stopped_clock() as stopped:
        worker = asyncio.create_task(
            poll_named_holds_once(
                sessions, fernet, discord_named_hold_notifier(open_dm, lambda: False, {})
            )
        )
        async with hang_limit("outbound attempt reaches transport"):
            await entered.wait()
        erasure = asyncio.create_task(
            purge_account(doors=(), confirmation=None, sm=sessions, account_id=account.id)
        )
        await stopped.advance(3)
        async with hang_limit("erasure completes inside its real lock timeout"):
            assert await worker == 0
            await erasure
    assert gateway.events == []


async def test_expiry_during_rate_limited_transport_sends_no_link(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    from daimon.testing.stopped_clock import stopped_clock

    sessions, _tenant, fernet, _store, _source = await _held(db_nullpool_engine, "hold-rate-limit")
    start = datetime.now(UTC)
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.expires_at = start + timedelta(seconds=1)
    now = [start]
    gateway = OfflineDiscordGateway(evidence_id="expiry", channel_id=108, clock=lambda: 0.0)
    client = discord.Client(intents=discord.Intents.none())
    client._connection.http = cast(Any, gateway)  # pyright: ignore[reportPrivateUsage]
    channel = discord.PartialMessageable(state=client._connection, id=108)  # pyright: ignore[reportPrivateUsage]

    async def open_dm(_guild: int, _user: int) -> discord.abc.Messageable:
        return channel

    entered, release = asyncio.Event(), asyncio.Event()
    gateway.pause_next_send(entered, release)
    with stopped_clock() as stopped:
        worker = asyncio.create_task(
            poll_named_holds_once(
                sessions,
                fernet,
                discord_named_hold_notifier(open_dm, lambda: False, {}),
                clock=lambda: now[0],
            )
        )
        async with hang_limit("rate-limited outbound attempt"):
            await entered.wait()
        now[0] += timedelta(seconds=2)
        await stopped.advance(2)
        assert await worker == 0
    assert gateway.events == []


async def test_exhausted_stale_claim_refuses_once_under_two_workers(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, _fernet, store, source = await _held(db_nullpool_engine, "hold-stale")
    now = datetime.now(UTC)
    first = await claim(sessions, tenant.id, store.digest_of(source), "8", now)
    assert first is not None
    async with sessions() as session, session.begin():
        row = await session.scalar(select(LeadNamedHold).with_for_update())
        assert row is not None
        row.deliveries = {
            "8": {
                "state": "sending",
                "at": (now - timedelta(minutes=3)).isoformat(),
                "token": first.token,
                "nonce": first.nonce,
                "attempts": 5,
            }
        }
    recovered = await asyncio.gather(
        claim(sessions, tenant.id, store.digest_of(source), "8", now),
        claim(sessions, tenant.id, store.digest_of(source), "8", now),
    )
    assert recovered == [None, None]
    assert [
        (kind, person, reason) for kind, _, person, reason in await issues(sessions, tenant.id)
    ] == [("legal", "8", "Private message delivery could not be confirmed")]


async def test_stopping_worker_gives_back_claim_without_wait_or_attempt(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, store, source = await _held(db_nullpool_engine, "hold-stop")
    stop = [False]
    now = datetime.now(UTC)

    async def stopping_send(
        _tenant: object,
        _guild: str,
        _person: str,
        _url: str,
        _nonce: str,
        _permitted: Callable[[], bool],
    ) -> tuple[Outcome, str | None]:
        stop[0] = True
        return Outcome.GIVE_BACK, None

    assert (
        await poll_named_holds_once(
            sessions,
            fernet,
            _prepare(stopping_send),
            clock=lambda: now,
            retry_after=timedelta(hours=1),
            should_stop=lambda: stop[0],
        )
        == 0
    )
    async with sessions() as session:
        row = await session.scalar(select(LeadNamedHold))
        assert row is not None and row.deliveries == {}
    assert (
        await claim(sessions, tenant.id, store.digest_of(source), "8", now, timedelta(hours=1))
        is not None
    )


def test_every_delivery_condition_has_one_outcome() -> None:
    assert set(OUTCOME_BY_CONDITION) == set(Condition)
    assert OUTCOME_BY_CONDITION == {
        Condition.DELIVERED: Outcome.SENT,
        Condition.TEMPORARY_FAILURE: Outcome.RETRY,
        Condition.UNCONFIRMED_TIMEOUT: Outcome.RETRY,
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
    all_ages = {
        ("stores/lead_intake.py", "capture_named_hold"),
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
        "lock_for_send",
        "settle",
        "issues",
    }


async def test_stopping_worker_does_not_claim_rest_of_batch(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions, tenant, fernet, store, _source = await _held(db_nullpool_engine, "hold-batch-1")
    config = _config()
    second_source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="hold-batch-2"
    )
    await store.capture_named_hold(config, second_source, "legal", ("8",))
    stop = [False]
    seen: list[str] = []

    async def send(
        _tenant: object,
        _guild: str,
        _person: str,
        url: str,
        _nonce: str,
        permitted: Callable[[], bool],
    ) -> tuple[Outcome, str | None]:
        assert permitted()
        seen.append(url)
        stop[0] = True
        return Outcome.GIVE_BACK, None

    now = datetime.now(UTC)
    assert (
        await poll_named_holds_once(
            sessions, fernet, _prepare(send), clock=lambda: now, should_stop=lambda: stop[0]
        )
        == 0
    )
    assert len(seen) == 1
    assert len(await due(sessions, now)) == 2
    async with sessions() as session:
        rows = (await session.scalars(select(LeadNamedHold))).all()
    assert all(row.deliveries == {} for row in rows)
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
    async with sessions() as session, session.begin():
        assert await lock_for_send(session, item, now) is None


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
        _permitted: Callable[[], bool],
    ) -> tuple[Outcome, str | None]:
        pytest.fail("there is no held mail")

    async with hang_limit("stopped poller exits before another interval"):
        await run_named_hold_poller(
            sessions,
            build_multifernet((Fernet.generate_key().decode(),)),
            _prepare(send),
            should_stop=should_stop,
            interval_s=3600,
        )
    assert calls == [2]
