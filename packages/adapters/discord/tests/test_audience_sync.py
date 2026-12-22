"""Room facts come from one REST reconcile per server and fail closed: unknown whenever a
change, an outage or a stuck read means they cannot be vouched for. Discord is a fake
(`audience_fakes.RestDiscord`); the clock is simulated and real waits are milliseconds."""

from __future__ import annotations

import asyncio
import threading
import types
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from daimon.adapters.discord import audience_sync
from daimon.adapters.discord.audience_fold import RoomRow, more_open_facts, rows_of
from daimon.adapters.discord.audience_rest import rooms_from_snapshot, snapshot_from_payloads
from daimon.adapters.discord.audience_shadow import ShadowReport
from daimon.adapters.discord.audience_sync import AudienceSync
from daimon.adapters.discord.member_sync import tenant_of
from daimon.adapters.discord.signed_events import ReadyAllocation
from daimon.adapters.discord.signed_worker import Offered
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import UNKNOWN_FACTS, RoomFacts
from daimon.core.channel_audience import settled_audience
from daimon.core.stores import audience_facts as store
from daimon.core.stores.access_policy import AccessPolicyUnreadable, set_access_policy
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from sqlalchemy import event as sa_event
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session
from structlog.testing import capture_logs

from . import audience_fakes as fake
from . import test_audience_fold as model
from .signed_support import OWNER, ActiveHandle, Probe, connect, controlled_waits, drain, hold_exit
from .signed_support import Clock as ElapsedClock

START = datetime(2026, 5, 1, tzinfo=UTC)
TENANT = tenant_of(fake.GUILD)
ROLES = (str(fake.CORE), str(fake.FRIEND))


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


async def _setup(
    session: AsyncSession,
    *,
    internal: tuple[str, ...] = ROLES,
    team: tuple[str, ...] = (str(fake.CORE),),
    guild_id: int = fake.GUILD,
) -> None:
    await make_tenant(session, platform="discord", workspace_id=str(guild_id))
    await set_access_policy(
        session,
        tenant_id=tenant_of(guild_id),
        policy=TenantAccessPolicy(internal_role_ids=internal, team_role_ids=team),
    )
    await session.commit()


async def _fact(
    factory: async_sessionmaker[AsyncSession],
    clock: Clock,
    channel_id: str,
    *,
    guild_id: int = fake.GUILD,
) -> RoomFacts:
    async with factory() as session:
        return await store.read_channel_facts(
            session, tenant_id=tenant_of(guild_id), channel_id=channel_id, now=clock.now
        )


async def _status(
    factory: async_sessionmaker[AsyncSession], clock: Clock, guild_id: int = fake.GUILD
) -> store.AudienceStatus | None:
    async with factory() as session:
        return await store.read_status(session, tenant_id=tenant_of(guild_id), now=clock.now)


class World:
    """One fictional server, Discord's REST API for it, and the bot's view of it."""

    def __init__(self, *guild_ids: int) -> None:
        self.servers = [fake.RestServer(g) for g in (guild_ids or (fake.GUILD,))]
        self.server = self.servers[0]
        self.discord = fake.RestDiscord(*self.servers)
        self.guilds = [fake.gateway_guild(g) for g in (guild_ids or (fake.GUILD,))]
        self.guild = self.guilds[0]

    def sync(
        self,
        factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        *,
        reader: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> AudienceSync:
        options: dict[str, Any] = {
            "clock": clock,
            "fresh_for_s": 180,
            "debounce_s": 0,
            "reconcile_every_s": 300,
            "reconcile_limit_s": 600,
            **kwargs,
        }
        reader_options = {"retry_backoff_s": 0, **(reader or {})}
        return AudienceSync(factory, reader=self.discord.reader(**reader_options), **options)


class ReadGate(asyncio.Event):
    def __init__(self, entered: asyncio.Event | None = None) -> None:
        super().__init__()
        self.entered = asyncio.Event() if entered is None else entered

    async def hold(self, _request: httpx.Request) -> None:
        self.entered.set()
        await self.wait()


def _gate(
    server: fake.RestServer, route: str = "members", *, entered: asyncio.Event | None = None
) -> ReadGate:
    gate = ReadGate(entered)
    server.hooks[route] = gate.hold
    return gate


@pytest.fixture
async def pooled(
    db_clean: None, db_committing_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    """Separate pooled connections, for tests that read the facts while the publisher
    writes in the background (the shared test connection takes one statement at a time)."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory() as session:
        await _setup(session)
    return factory


def _open_room_one(server: fake.RestServer) -> None:
    """Discord now lets the outsider into room 1."""
    server.channels[0]["permission_overwrites"].append(
        fake.rest_overwrite(fake.OUTSIDER, member=True, allow=fake.VIEW_BIT)
    )


def _spy(monkeypatch: pytest.MonkeyPatch, name: str) -> list[dict[str, Any]]:
    """Record the keyword arguments of each call to one store write; it still writes."""
    calls: list[dict[str, Any]] = []
    real = getattr(store, name)

    async def recording(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        return await real(*args, **kwargs)

    monkeypatch.setattr(store, name, recording)
    return calls


async def _writes_done(audience: AudienceSync) -> None:
    """Wait for every closing write and unknown mark, not for reads: one may be held."""
    while tasks := [
        *audience._closers.values(),  # pyright: ignore[reportPrivateUsage]
        *audience._writers.values(),  # pyright: ignore[reportPrivateUsage]
    ]:
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_a_reconcile_publishes_what_discord_says_and_a_disconnect_withdraws_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)

    assert await _fact(db_session_factory, clock, "2") == UNKNOWN_FACTS, "nothing before a read"
    assert await audience.reconcile(world.guild)
    assert await _fact(db_session_factory, clock, "1") == RoomFacts(False, False)
    assert await _fact(db_session_factory, clock, "2") == RoomFacts(True, False)
    assert await _fact(db_session_factory, clock, "3") == RoomFacts(False, True), "private thread"

    await audience.disconnected([world.guild])
    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS, "gateway lost"
    await audience.resumed([world.guild])
    await audience.settle()
    assert await _fact(db_session_factory, clock, "2") == RoomFacts(True, False), "reconciled"


@pytest.mark.parametrize(
    "outcome, sequence, stored",
    [
        ("no_reader", "", None),
        ("unavailable_guild", "", None),
        ("missing_tenant", "take read parsed enter commit abandon", None),
        ("archived_tenant", "take read parsed enter commit abandon", None),
        ("no_internal_roles", "take read parsed enter retirement T+ commit T- abandon", (2, False)),
        ("busy_policy_fence", "take read parsed enter retirement T+ commit T- abandon", (2, False)),
        (
            "changed_policy_roles",
            "take read parsed enter retirement T+ commit T- abandon",
            (3, False),
        ),
        (
            "changed_team_room",
            "take read parsed enter retirement T+ commit T- abandon",
            (3, False),
        ),
        ("absent_ticket", "read enter R+ commit R- R0 ordinary", (1, True)),
        ("missing_parsed_callback", "take read enter R+ commit R- R0 abandon ordinary", (1, True)),
        ("failed_parsed_callback", "take read enter R+ commit R- R0", (1, True)),
        (
            "duplicate_callback",
            "take read parsed enter R+ commit R- R0 abandon ordinary",
            (1, True),
        ),
        (
            "mismatched_snapshot",
            "take read parsed enter R+ commit R- R0 abandon ordinary",
            (1, True),
        ),
        ("reservation_exhaustion", "take read enter R+ commit R- R0 abandon ordinary", (1, True)),
        ("raw_switch_off", "take read parsed enter commit R0 abandon ordinary", (1, True)),
        ("raw_replay_refusal", "take read parsed enter commit R0 abandon ordinary", (1, True)),
        ("pre_commit_crossing", "take read parsed enter R+ rollback R- abandon", None),
        (
            "cancelled_before_transaction",
            "take read parsed rollback commit_uncertain abandon",
            None,
        ),
        (
            "cancelled_raw_replacement",
            "take read parsed enter R+ rollback commit_uncertain R- abandon",
            None,
        ),
        (
            "cancelled_direct_retirement_commit",
            "take read parsed enter retirement T+ rollback commit_uncertain T- abandon",
            (2, False),
        ),
        (
            "commit_failure",
            "take read parsed enter R+ rollback commit_uncertain T0 R- abandon",
            None,
        ),
        (
            "raw_commit_error",
            "take read parsed enter R+ commit commit_uncertain T0 R- abandon",
            (1, True),
        ),
        (
            "post_commit_crossing",
            "take read parsed enter R+ commit R- R0 commit_uncertain retirement T0 abandon",
            (1, True),
        ),
        (
            "post_commit_processing_failure",
            "take read parsed enter R+ commit R- R0 commit_uncertain abandon",
            (1, True),
        ),
        ("without_renewal_record", "take read parsed enter R+ commit R- R0 published", (1, True)),
        ("untracked_tenant", "read enter R+ commit R- R0 ordinary", (1, True)),
        ("raw_success", "take read parsed enter R+ commit R- R0 published", (1, True)),
    ],
)
async def test_signed_observations_cover_each_ordinary_publication_exit(
    pooled, monkeypatch, outcome, sequence, stored
):
    from daimon.adapters.discord import signed_worker
    from daimon.adapters.discord.signed_events import ScanTicket, WriterState
    from daimon.core.session_fence_retry import FenceUnavailable
    from daimon.core.stores.tenants import set_provision_status

    clock = Clock()
    guild_id = fake.GUILD + 1 if outcome == "missing_tenant" else fake.GUILD
    world = World(guild_id)
    tenant = tenant_of(guild_id)
    observer = ActiveHandle(
        OWNER, clock=ElapsedClock(), guilds=() if outcome == "untracked_tenant" else (guild_id,)
    )
    client, _, _ = await connect(observer, bot_user_id=str(fake.BOT))
    observer.ownership_restored()
    inbox = observer.bind(asyncio.get_running_loop())
    Probe().drain(inbox)
    inbox.worker_at = 0.0
    ready = ReadyAllocation(tenant, 1, START, 1, observer.socket_epoch, OWNER, str(fake.BOT))
    if outcome not in {"absent_ticket", "untracked_tenant"}:
        assert inbox.put_ready(guild_id, Offered(ready, 0.0)), (
            "the actual mailbox has an allocation"
        )
    held = None
    if outcome == "reservation_exhaustion":
        monkeypatch.setattr(signed_worker, "SIGNED_SCAN_SLOTS", 1)
        other = replace(ready, t=tenant_of(guild_id + 1))
        held = ScanTicket(1, guild_id + 1, other.t, other)
        assert inbox.reserve_scan(held), "another tenant owns the sole reservation"

    seed = outcome in {
        "no_internal_roles",
        "busy_policy_fence",
        "changed_policy_roles",
        "changed_team_room",
        "cancelled_direct_retirement_commit",
    }
    if seed:
        assert await world.sync(pooled, clock).reconcile(world.guild), (
            "there is a generation to retire"
        )
        world.discord.log.clear()
    if outcome == "archived_tenant":
        await set_provision_status(pooled, tenant_id=tenant, archive=True)
    async with pooled.begin() as session:
        if outcome in {"no_internal_roles", "cancelled_direct_retirement_commit"}:
            await set_access_policy(session, tenant_id=tenant, policy=TenantAccessPolicy())
        elif outcome not in {"raw_switch_off", "missing_tenant"}:
            await set_feature_value(
                session,
                tenant_id=tenant,
                target=FeatureTarget("workspace"),
                key="spaces",
                value="on",
                set_by=None,
                surface="chat",
            )

    audience = world.sync(pooled, clock, signed_observer=observer)
    reader = audience._reader
    timeline, notifications = [], []
    attempt = None
    writer_release = asyncio.Event()
    error = RuntimeError("post-commit processing failed")
    cancelled = asyncio.CancelledError("publication cancelled")
    offer = inbox.offer
    step, read, run_slot = audience._step, reader.read, audience._run_slot
    raw_replace = audience_sync.raw_store.replace_raw_facts
    raw_published = audience._raw_published
    previous = observer.writers.get(tenant, WriterState(0, 0, 0, False, 0, 0, False, 0, False, 0))
    before_exit = []
    at_mark = []
    at_uncertainty = []
    mark = store.mark_unknown

    async def observed_mark(session, **kwargs):
        if asyncio.current_task() is attempt:
            state = observer.writers[tenant]
            at_mark.append((timeline.count("retirement"), state.retirement_active))
        return await mark(session, **kwargs)

    monkeypatch.setattr(store, "mark_unknown", observed_mark)
    invalidate = observer.invalidate

    def observed_invalidation(actual, reason):
        if reason == "commit_uncertain" and asyncio.current_task() is attempt:
            state = observer.writers[actual]
            at_uncertainty.append((state.raw_active, state.retirement_active, tuple(timeline)))
        invalidate(actual, reason)

    monkeypatch.setattr(observer, "invalidate", observed_invalidation)

    def observe(notice):
        nonlocal previous
        accepted = offer(notice)
        if asyncio.current_task() is not attempt or attempt is None:
            return accepted
        notifications.append((notice, accepted))
        if notice.kind == "writers_changed":
            state = notice.payload
            if state.raw_version != previous.raw_version:
                label = (
                    "R+"
                    if state.raw_active > previous.raw_active
                    else ("R-" if state.raw_active < previous.raw_active else "R0")
                )
            else:
                label = (
                    "T+"
                    if state.retirement_active > previous.retirement_active
                    else ("T-" if state.retirement_active < previous.retirement_active else "T0")
                )
            previous = state
        elif notice.kind == "invalidate":
            label = notice.payload
        elif notice.kind == "published" and notice.payload.ticket is None:
            label = "ordinary"
        else:
            label = notice.kind
        timeline.append(label)
        return accepted

    async def observe_slot(*args):
        nonlocal attempt
        attempt = asyncio.current_task()
        await run_slot(*args)

    async def read_at_boundary(*args, **kwargs):
        callback = kwargs.pop("on_parsed", None)
        if callback is not None and outcome != "missing_parsed_callback":

            def parsed(scan):
                callback(scan)
                if outcome == "duplicate_callback":
                    callback(scan)

            kwargs["on_parsed"] = parsed
        snapshot = await read(*args, **kwargs)
        if outcome == "raw_replay_refusal":
            assert audience._note(tenant, "GUILD_MEMBER_UPDATE", world.server.members[0])
        return replace(snapshot) if outcome == "mismatched_snapshot" else snapshot

    async def observe_read(_request):
        timeline.append("read")

    def reject_parsed(*args):
        raise error

    @asynccontextmanager
    async def transaction(actual):
        if asyncio.current_task() is not attempt:
            await writer_release.wait()
            async with step(actual) as session:
                yield session
            return
        try:
            if outcome == "cancelled_before_transaction":
                raise cancelled
            async with step(actual) as session:
                timeline.append("enter")
                yield session
                before_exit.append(tuple(timeline))
                if outcome == "cancelled_direct_retirement_commit":
                    raise cancelled
                if outcome == "commit_failure":
                    raise SQLAlchemyError("commit failed")
                if outcome == "post_commit_crossing":
                    audience._note(tenant, "CHANNEL_DELETE", {})
                if outcome == "without_renewal_record":
                    audience._changes[tenant] += 1
        except BaseException:
            timeline.append("rollback")
            raise
        timeline.append("commit")
        if outcome == "raw_commit_error":
            raise SQLAlchemyError("commit acknowledgement lost")

    async def replace_raw(*args, **kwargs):
        if outcome == "cancelled_raw_replacement":
            raise cancelled
        await raw_replace(*args, **kwargs)
        if outcome == "pre_commit_crossing":
            audience._note(tenant, "CHANNEL_DELETE", {})

    def prune(*args, **kwargs):
        raw_published(*args, **kwargs)
        if outcome == "post_commit_processing_failure":
            raise error

    async def policy_fence(*args, **kwargs):
        if outcome == "busy_policy_fence":
            raise FenceUnavailable(0.0, "advisory")
        changed = TenantAccessPolicy(internal_role_ids=(ROLES[0],))
        if outcome == "changed_team_room":
            changed = TenantAccessPolicy(
                internal_role_ids=ROLES,
                team_role_ids=(str(fake.CORE),),
                team_room_ids=("2",),
            )
        async with pooled.begin() as session:
            await set_access_policy(session, tenant_id=tenant, policy=changed)
        await real_fence(*args, **kwargs)

    monkeypatch.setattr(inbox, "offer", observe)
    monkeypatch.setattr(reader, "read", read_at_boundary)
    monkeypatch.setattr(audience, "_run_slot", observe_slot)
    monkeypatch.setattr(audience, "_step", transaction)
    monkeypatch.setattr(audience_sync.raw_store, "replace_raw_facts", replace_raw)
    monkeypatch.setattr(audience, "_raw_published", prune)
    if outcome in {"busy_policy_fence", "changed_policy_roles", "changed_team_room"}:
        real_fence = audience_sync.lock_policy_writes_shared
        monkeypatch.setattr(audience_sync, "lock_policy_writes_shared", policy_fence)
    if outcome == "failed_parsed_callback":
        monkeypatch.setattr(observer, "parsed", reject_parsed)
    if outcome == "raw_replay_refusal":

        def malformed_change(*args):
            raise audience_sync.ReadFailed("raw replay refused")

        monkeypatch.setattr(audience_sync, "raw_change", malformed_change)
    if outcome == "no_reader":
        audience._reader = None
    if outcome == "unavailable_guild":
        world.guild.unavailable = True
    world.server.hooks["guild"] = observe_read
    try:
        if outcome.startswith("cancelled_") or outcome == "post_commit_processing_failure":
            # The public waiter returns False after a failed slot. Inspect the
            # actual worker task for the separate exception identity assertion.
            audience._request(world.guild, fresh=True)
            task = audience._slots[tenant].task
            assert task is not None, "the reconcile task owns the attempt"
            expected = error if outcome == "post_commit_processing_failure" else cancelled
            with pytest.raises(type(expected)) as caught:
                await asyncio.wait_for(task, 5)
            assert caught.value is expected, "the ordinary exception propagates intact"
        else:
            ordinary = await asyncio.wait_for(audience.reconcile(world.guild), 5)
            assert ordinary is (
                "published" in sequence
                or "ordinary" in sequence
                or outcome == "failed_parsed_callback"
            ), "the signed path does not choose the ordinary return"

        if outcome in {"busy_policy_fence", "changed_policy_roles", "changed_team_room"}:
            assert at_mark == [(1, 1)], "retirement invalidation and activity precede mark_unknown"
        if outcome == "raw_success":
            assert before_exit == [("take", "read", "parsed", "enter", "R+")], (
                "the publication has not escaped before transaction acknowledgement"
            )
        if outcome == "post_commit_crossing":
            assert "published" not in timeline and "ordinary" not in timeline, (
                "a crossed committed generation never transfers"
            )
        if outcome == "raw_commit_error":
            assert at_uncertainty == [
                (1, 0, ("take", "read", "parsed", "enter", "R+", "commit"))
            ], "raw activity remains live at commit uncertainty"
        if outcome == "cancelled_direct_retirement_commit":
            assert at_uncertainty == [
                (0, 1, ("take", "read", "parsed", "enter", "retirement", "T+", "rollback"))
            ], "direct retirement remains active at commit uncertainty"
        if outcome == "raw_success":
            transfers = [
                n.payload for n, accepted in notifications if accepted and n.kind == "published"
            ]
            assert len(transfers) == 1
            publication = transfers[0]
            assert publication.raw and publication.rooms is not None
            expected_rows = rows_of(publication.rooms)
            async with pooled() as session:
                committed_rows = await store.read_channel_rows(
                    session,
                    tenant_id=tenant,
                    channel_ids=set(publication.rooms),
                    now=clock.now,
                )
            assert committed_rows == expected_rows, "the notice carries the committed room inputs"

        assert timeline == sequence.split(), (
            "publication keeps the exact observation and commit order"
        )
        assert world.discord.log == (
            []
            if outcome in {"no_reader", "unavailable_guild"}
            else [f"{guild_id}:{route}" for route in ("guild", "channels", "threads", "members")]
        ), "the ordinary REST request inventory is unchanged"
        status = await _status(pooled, clock, guild_id)
        assert (None if status is None else (status.generation, status.complete)) == stored
        assert not observer._reads, "no gateway-owned record survives the attempt"
        published = [
            notice.payload
            for notice, accepted in notifications
            if notice.kind == "published" and accepted
        ]
        for publication in published:
            assert publication.generation == stored[0]
            assert publication.raw is (outcome not in {"raw_switch_off", "raw_replay_refusal"})
            if publication.ticket is not None:
                ticket = publication.ticket
                assert inbox._reservations[tenant].ticket is ticket, (
                    "only the accepted worker owns it"
                )
                inbox.release_scan(ticket)
        assert set(inbox._reservations) == (set() if held is None else {held.tenant_id})
        if outcome == "without_renewal_record":
            assert tenant not in audience._published, "publication does not depend on renewal"
        if outcome == "failed_parsed_callback":
            assert observer.lost_through > inbox.base_issued, "the callback failure is numbered"
        if outcome in {"raw_commit_error", "post_commit_crossing", "commit_failure"}:
            writer_release.set()
            await asyncio.wait_for(_writes_done(audience), 5)
            retired = await _status(pooled, clock, guild_id)
            assert (None if retired is None else (retired.generation, retired.complete)) == (
                None if outcome == "commit_failure" else (2, False)
            ), "a committed generation retires and a rolled-back generation never appears"
    finally:
        writer_release.set()
        if held is not None:
            inbox.release_scan(held)
        await asyncio.wait_for(_writes_done(audience), 5)
        observer.stop()
        await client.close()


@pytest.mark.parametrize(
    "failure,repopulate",
    [
        ("cancelled", True),
        ("cancelled", False),
        ("unexpected", True),
        ("unexpected", False),
        ("sql", False),
    ],
    ids=["cancelled_repopulated", "cancelled", "unexpected_repopulated", "unexpected", "sql_retry"],
)
async def test_unknown_retry_remains_observed_between_writer_tasks(
    pooled, monkeypatch, failure, repopulate
):
    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    drain(inbox)
    audience = world.sync(pooled, clock, signed_observer=observer, reader={"retry_backoff_s": 0})
    if failure == "sql":
        assert await audience.reconcile(world.guild), (
            "there is a generation for the retry to retire"
        )
    entered, finish = asyncio.Event(), asyncio.Event()
    retry_entered, retry_finished = asyncio.Event(), asyncio.Event()
    error = RuntimeError("retire failed")
    completions = []
    offer = inbox.offer
    retire = store.retire_facts
    attempts = 0

    def observe(notice):
        if notice.kind == "writers_changed" and notice.payload.retirement_active == 0:
            completions.append(observer.lost_through)
        return offer(notice)

    async def fail(session, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            retired = await retire(session, **kwargs)
            retry_entered.set()
            await retry_finished.wait()
            return retired
        entered.set()
        await finish.wait()
        if failure == "sql":
            raise SQLAlchemyError("retire transaction failed")
        raise error

    monkeypatch.setattr(inbox, "offer", observe)
    monkeypatch.setattr(store, "retire_facts", fail)
    audience._invalidate(TENANT, guild_id=fake.GUILD, cause="channel_changed")
    task = audience._writers[TENANT]
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert observer.writers[TENANT].retirement_active == 1, "dequeued retirement remains active"
        if repopulate:
            audience._invalidate(TENANT, guild_id=fake.GUILD, cause="member_changed")
            assert audience._writers[TENANT] is task and TENANT in audience._unknown_due
        completions.clear()
        before = observer.issued
        if failure == "cancelled":
            task.cancel()
        else:
            finish.set()
        if failure == "sql":
            await asyncio.wait_for(task, 5)
            state = observer.writers[TENANT]
            assert state.retirement_due and state.retirement_active == 0
            assert audience._withdraw_cause[TENANT] == (fake.GUILD, "channel_changed")
            assert TENANT in audience._unknown_failed and TENANT not in audience._writers
            assert observer.lost_through == 0, "ordinary retry retains responsibility without loss"
            clock.now += timedelta(seconds=60)
            await asyncio.wait_for(audience.tick([]), 5)
            retry = audience._writers[TENANT]
            await asyncio.wait_for(retry_entered.wait(), 5)
            assert observer.writers[TENANT].retirement_active == 1
            assert (await _status(pooled, clock)).complete, (
                "the reader still sees the previous commit"
            )
            retry_finished.set()
            await asyncio.wait_for(retry, 5)
            state = observer.writers[TENANT]
            assert not state.retirement_due and state.retirement_active == 0
            assert observer.lost_through == 0 and attempts == 2
            assert not (await _status(pooled, clock)).complete, "the retry committed the retirement"
            return
        with pytest.raises(
            asyncio.CancelledError if failure == "cancelled" else RuntimeError
        ) as raised:
            await asyncio.wait_for(task, 5)
        if failure == "unexpected":
            assert raised.value is error, "ordinary error propagates intact"
        assert completions == [before + 2], "invalidation and permanent loss precede completion"
        assert observer.writers[TENANT].retirement_active == 0
        assert (TENANT in audience._unknown_due) is repopulate and TENANT not in audience._writers
    finally:
        finish.set()
        retry_finished.set()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        await asyncio.wait_for(_writes_done(audience), 5)
        observer.stop()


WRITER_EXITS = {
    # family: (writer task, active field, active count at the transaction exit, failure reason)
    "raw_batch": ("discord.audience_raw_facts", "raw_active", 1, "raw_failed"),
    "stale_mark": ("discord.audience_raw_facts", "raw_active", 2, "raw_failed"),
    "queued_retirement": ("discord.audience_unknown", "retirement_active", 1, "retirement"),
    "direct_no_roles": ("discord.audience_reconcile", "retirement_active", 1, "commit_uncertain"),
    "direct_busy_fence": (
        "discord.audience_reconcile",
        "retirement_active",
        1,
        "commit_uncertain",
    ),
    "closure": ("discord.audience_close", "closure_active", 1, "closure"),
}


@pytest.mark.parametrize(
    "family,exit",
    [
        (family, exit)
        for family in WRITER_EXITS
        for exit in ("normal", "early_return", "sql", "timeout", "cancelled", "lost_ack")
        if exit != "early_return" or family in {"raw_batch", "closure"}
    ]
    + [("direct_raw", "commit_cancel"), ("stale_mark", "pre_pop_cancel")],
)
async def test_writer_completion_covers_every_transaction_exit(pooled, monkeypatch, family, exit):
    from daimon.core.session_fence_retry import FenceUnavailable

    if family == "direct_raw":
        task_name, field, active_at_exit, reason = (
            "discord.audience_reconcile",
            "raw_active",
            1,
            "commit_uncertain",
        )
    else:
        task_name, field, active_at_exit, reason = WRITER_EXITS[family]
    if exit == "pre_pop_cancel":
        active_at_exit = 1
    targets = []
    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    drain(inbox)
    async with pooled.begin() as session:
        await set_feature_value(
            session,
            tenant_id=TENANT,
            target=FeatureTarget("workspace"),
            key="spaces",
            value="on",
            set_by=None,
            surface="chat",
        )
    audience = world.sync(pooled, clock, signed_observer=observer)
    state = _watched(audience, world)
    if not family.startswith("direct_"):
        await audience.tick([world.guild])  # connects, publishes raw facts and keeps a basis
        await audience.settle()
        assert TENANT in audience._raw and TENANT in audience._stored
    gate = _gate(world.server)  # hold any read the writer asks for
    timeline = []
    offer = inbox.offer
    step = audience._step
    entries = 0
    injected = False
    failure = {
        "sql": SQLAlchemyError("transaction failed"),
        "timeout": TimeoutError(),
        "cancelled": asyncio.CancelledError("writer cancelled"),
        "pre_pop_cancel": asyncio.CancelledError("stale mark cancelled"),
        "lost_ack": SQLAlchemyError("commit acknowledgement lost"),
    }.get(exit)

    def observe(notice):
        accepted = offer(notice)
        if notice.tenant_id == TENANT and asyncio.current_task().get_name() == task_name:
            if notice.kind == "writers_changed":
                timeline.append(("active", getattr(notice.payload, field), observer.lost_through))
            elif notice.kind == "invalidate":
                timeline.append(("invalidate", notice.payload, observer.lost_through))
        return accepted

    @asynccontextmanager
    async def transaction(actual):
        nonlocal entries, injected
        chosen = False
        if exit == "pre_pop_cancel" and entries == 0:
            entries += 1
            assert audience._raw_due.get(TENANT)
            assert observer.writers[TENANT].raw_active == 0
            raise SQLAlchemyError("raw step failed before dequeue")
        async with step(actual) as session:
            if exit == "early_return" and asyncio.current_task().get_name() == task_name:
                if family == "raw_batch":
                    audience._raw.pop(TENANT)
                else:
                    audience._stored[TENANT] = replace(audience._stored[TENANT])
            yield session
            if injected or asyncio.current_task().get_name() != task_name:
                return
            entries += 1
            if family == "stale_mark" and entries == 1:
                raise SQLAlchemyError("raw batch failed")  # the stale mark follows
            injected = chosen = True
            targets.append(session)
            active = getattr(observer.writers[TENANT], field)
            timeline.append(("barrier", active, observer.lost_through))
            assert active == active_at_exit, "the writer is active through its transaction"
            if failure is not None and exit != "lost_ack":
                raise failure
        if chosen and exit == "lost_ack":
            raise failure

    monkeypatch.setattr(inbox, "offer", observe)
    monkeypatch.setattr(audience, "_step", transaction)
    try:
        if family in {"raw_batch", "stale_mark"}:
            audience._queue_raw(
                TENANT, "GUILD_MEMBER_UPDATE", {**_raw_member(fake.OUTSIDER), "nick": "example"}
            )
            task = audience._raw_writers[TENANT]
        elif family == "queued_retirement":
            audience._invalidate(TENANT, guild_id=fake.GUILD, cause="channel_changed")
            task = audience._writers[TENANT]
        elif family == "closure":
            _open_room_one(world.server)
            state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
            task = audience._closers[TENANT]
        else:
            if family == "direct_no_roles":
                async with pooled.begin() as session:
                    await set_access_policy(session, tenant_id=TENANT, policy=TenantAccessPolicy())
            elif family == "direct_busy_fence":

                async def busy(*args, **kwargs):
                    raise FenceUnavailable(0.0, "advisory")

                monkeypatch.setattr(audience_sync, "lock_policy_writes_shared", busy)
            gate.set()
            audience._request(world.guild, fresh=True)
            task = audience._slots[TENANT].task
        if exit == "commit_cancel":
            assert task is not None
            async with hold_exit(monkeypatch, task, lambda s: s in targets) as committing:
                assert injected and observer.writers[TENANT].raw_active == 1
                assert observer.lost_through == 0
                assert await _status(pooled, clock) is None
                await asyncio.wait_for(audience.disconnected([]), 5)
                assert task.cancelled() and not committing.done(), (
                    "disconnect returns while the database exit is still held"
                )
                barrier = next(i for i, item in enumerate(timeline) if item[0] == "barrier")
                completion = next(
                    item for item in timeline[barrier + 1 :] if item[:2] == ("active", 0)
                )
                assert completion[2] > inbox.base_issued, (
                    "an unresolved publication exit loses continuity before writer completion"
                )
                assert inbox.lost and not observer._eligible_for_service()
                assert await _status(pooled, clock) is None
            committed = await _status(pooled, clock)
            assert committed is not None and committed.complete and committed.generation == 1
            assert observer.writers[TENANT].raw_active == 0
            assert observer.lost_through > inbox.base_issued and not observer._reads
            assert TENANT not in audience._published
            assert all(n.kind != "published" for n in drain(inbox))
            return
        (outcome,) = await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        if exit in {"cancelled", "pre_pop_cancel"}:
            assert isinstance(outcome, asyncio.CancelledError), "the cancellation propagates"
        else:
            assert not isinstance(outcome, BaseException), "an expected exit is handled"
        assert injected, "the chosen transaction exit was reached"
        await asyncio.wait_for(_writes_done(audience), 5)  # follow-up withdrawals complete too
        assert getattr(observer.writers[TENANT], field) == 0, "every exit completes the writer"
        barrier = timeline.index(next(e for e in timeline if e[0] == "barrier"))
        after = timeline[barrier + 1 :]
        first_decrement = next(
            i for i, e in enumerate(after) if e[0] == "active" and e[1] < active_at_exit
        )
        failures = [e for e in after[:first_decrement] if e == ("invalidate", reason, e[2])]
        assert bool(failures) is (failure is not None), (
            "a failed exit invalidates before the decrement and a clean exit does not"
        )
        final = max(i for i, e in enumerate(after) if e[0] == "active" and e[1] == 0)
        losses = timeline[barrier][2] < after[final][2]
        if exit == "pre_pop_cancel":
            assert entries == 2 and TENANT not in audience._raw_due
            assert after[first_decrement][2] > timeline[barrier][2], (
                "the stale-mark writer owns loss even when the batch never dequeued"
            )
            assert inbox.lost and TENANT not in audience._raw_writers
        else:
            assert losses is (exit == "cancelled" and not family.startswith("direct_")), (
                "only abnormal propagation from a dequeued writer records loss before completion"
            )
    finally:
        gate.set()
        await asyncio.wait_for(_writes_done(audience), 5)
        await asyncio.wait_for(audience.settle(), 5)
        observer.stop()


@pytest.mark.parametrize("family", ["raw", "closure"])
@pytest.mark.parametrize("failure", ["normal", "cancelled", "unexpected"])
@pytest.mark.parametrize("again", [False, True])
async def test_dequeued_writer_owns_its_outcome(pooled, monkeypatch, family, failure, again):
    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    async with pooled.begin() as session:
        await set_feature_value(
            session,
            tenant_id=TENANT,
            target=FeatureTarget("workspace"),
            key="spaces",
            value="on",
            set_by=None,
            surface="chat",
        )
    audience = world.sync(pooled, clock, signed_observer=observer)
    state = _watched(audience, world)
    gate = await _held_read(audience, world)
    drain(inbox)
    entered, finish = asyncio.Event(), asyncio.Event()
    raw = family == "raw"
    registry = audience._raw_writers if raw else audience._closers
    reason = "raw_failed" if raw else "closure"
    field = "raw_active" if raw else "closure_active"
    error = RuntimeError("dequeued operation failed")
    original = audience_sync.raw_store.put_members if raw else store.close_rooms
    observed = []
    completions = []
    offer = inbox.offer
    first = True

    def record(notice):
        if notice.kind == "invalidate":
            observed.append(notice.payload)
        if notice.kind == "writers_changed" and getattr(notice.payload, field) == 0:
            completions.append(observer.lost_through)
        return offer(notice)

    async def write(*args, **kwargs):
        nonlocal first
        if first:
            first = False
            entered.set()
            await finish.wait()
            if failure == "unexpected":
                raise error
        return await original(*args, **kwargs)

    monkeypatch.setattr(inbox, "offer", record)
    if raw:
        monkeypatch.setattr(audience_sync.raw_store, "put_members", write)
    else:
        monkeypatch.setattr(store, "close_rooms", write)

    def admit():
        if raw:
            audience._queue_raw(TENANT, "GUILD_MEMBER_UPDATE", _raw_member(fake.OUTSIDER))
        else:
            audience._closing_due.add(TENANT)
            audience._start_closer(TENANT)

    if raw:
        admit()
    else:
        _open_room_one(world.server)
        state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
    task = registry[TENANT]
    try:
        await asyncio.wait_for(entered.wait(), 5)
        current = observer.writers[TENANT]
        if raw:
            assert not audience._raw_due.get(TENANT)
            assert (current.raw_due, current.raw_active) == (False, 1), (
                "a popped raw batch remains active at its first mutation"
            )
        else:
            assert observed.count("closure") == 1, "closure invalidation precedes close_rooms"
            assert (current.closure_due, current.closure_active) == (False, 1)
        if again:
            admit()
            assert registry[TENANT] is task
            current = observer.writers[TENANT]
            if raw:
                assert current.raw_due and current.raw_active == 1
            else:
                assert current.closure_due and current.closure_active == 1
        completions.clear()
        observed.clear()
        before = observer.issued
        if failure == "cancelled":
            task.cancel()
        else:
            finish.set()
        (result,) = await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        if failure == "normal":
            assert result is None and observer.lost_through == 0
        elif failure == "unexpected" and not raw:
            assert result is None, "the ordinary closer handles a computation or SQL fault"
            assert "closure" in observed
        else:
            if failure == "cancelled":
                assert isinstance(result, asyncio.CancelledError)
            else:
                assert result is error
            assert reason in observed
            assert completions and completions[0] > before, (
                "a dequeued failure records loss before completion despite later admissions"
            )
            due = bool(audience._raw_due.get(TENANT)) if raw else TENANT in audience._closing_due
            assert due is again
        assert TENANT not in registry
        assert getattr(observer.writers[TENANT], field) == 0
    finally:
        finish.set()
        gate.set()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        await asyncio.wait_for(audience.settle(), 5)
        observer.stop()


@pytest.mark.parametrize("failure", ["read", "unexpected"])
async def test_raw_construction_failure_precedes_the_ordinary_response(
    pooled, monkeypatch, failure
):
    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    drain(inbox)
    audience = world.sync(pooled, clock, signed_observer=observer)
    order = []
    offer = inbox.offer

    def record(notice):
        if notice.kind == "invalidate":
            order.append(notice.payload)
        return offer(notice)

    def broken(*args):
        if failure == "read":
            raise audience_sync.ReadFailed("roles_missing")
        raise RuntimeError("malformed change")

    def ordinary(*args, **kwargs):
        order.append("ordinary")

    logger = types.SimpleNamespace(warning=ordinary, exception=ordinary)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(inbox, "offer", record)
            patch.setattr(audience_sync, "raw_change", broken)
            patch.setattr(audience_sync, "log", logger)
            audience._queue_raw(TENANT, "GUILD_MEMBER_UPDATE", {})
        assert order == ["raw_failed", "ordinary"], "raw failure precedes the ordinary response"
        assert not audience._raw_due and not audience._raw_writers
    finally:
        observer.stop()


@pytest.mark.parametrize("mark_fails", [False, True])
async def test_raw_batch_failure_is_visible_before_each_fallback(pooled, monkeypatch, mark_fails):
    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    async with pooled.begin() as session:
        await set_feature_value(
            session,
            tenant_id=TENANT,
            target=FeatureTarget("workspace"),
            key="spaces",
            value="on",
            set_by=None,
            surface="chat",
        )
    audience = world.sync(pooled, clock, signed_observer=observer)
    gate = await _held_read(audience, world)
    drain(inbox)
    order = []
    offer = inbox.offer
    stale = audience_sync.raw_store.stale_raw_facts
    step = audience._step
    stale_session = None
    at_exit = []

    def record(notice):
        if notice.kind == "invalidate":
            order.append(notice.payload)
        return offer(notice)

    async def fail(*args, **kwargs):
        raise TimeoutError

    async def mark(session, **kwargs):
        nonlocal stale_session
        stale_session = session
        order.append("stale")
        if mark_fails:
            raise TimeoutError
        return await stale(session, **kwargs)

    @asynccontextmanager
    async def transaction(tenant):
        async with step(tenant) as session:
            try:
                yield session
            finally:
                if session is stale_session:
                    at_exit.append(observer.writers[TENANT].raw_active)

    monkeypatch.setattr(inbox, "offer", record)
    monkeypatch.setattr(audience_sync.raw_store, "put_members", fail)
    monkeypatch.setattr(audience_sync.raw_store, "stale_raw_facts", mark)
    monkeypatch.setattr(audience, "_step", transaction)
    try:
        audience._queue_raw(TENANT, "GUILD_MEMBER_UPDATE", _raw_member(fake.OUTSIDER))
        await asyncio.wait_for(audience._raw_writers[TENANT], 5)
        assert order[:2] == ["raw_failed", "stale"], "batch failure precedes stale marking"
        assert at_exit == [2]
        if mark_fails:
            assert order[2:4] == ["raw_failed", "retirement"], (
                "stale failure precedes ordinary retirement"
            )
    finally:
        gate.set()
        await asyncio.wait_for(audience.settle(), 5)
        observer.stop()


async def test_failed_closure_admits_retirement_before_quiet(pooled, monkeypatch):
    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    audience = world.sync(pooled, clock, signed_observer=observer)
    state = _watched(audience, world)
    gate = await _held_read(audience, world)
    drain(inbox)
    fallback = audience._withdraw_and_read
    overlap = []

    async def fail(*args, **kwargs):
        raise TimeoutError

    def withdraw(*args, **kwargs):
        fallback(*args, **kwargs)
        current = observer.writers[TENANT]
        overlap.append((current.closure_active, current.retirement_due))

    monkeypatch.setattr(store, "close_rooms", fail)
    monkeypatch.setattr(audience, "_withdraw_and_read", withdraw)
    try:
        _open_room_one(world.server)
        state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
        await asyncio.wait_for(_writes_done(audience), 5)
        assert overlap == [(1, True)], "retirement is due before closure becomes quiet"
        assert not (await _status(pooled, clock)).complete
    finally:
        gate.set()
        await asyncio.wait_for(audience.settle(), 5)
        observer.stop()
    assert (await _status(pooled, clock)).complete


@pytest.mark.parametrize("outcome", ["renewed", "refused", "replaced"])
async def test_renewal_invalidates_only_the_current_publication(pooled, monkeypatch, outcome):
    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    audience = world.sync(pooled, clock, signed_observer=observer)
    try:
        assert await audience.reconcile(world.guild)
        drain(inbox)
        original = audience._published[TENANT]
        renewed = store.renew_fresh_until

        async def renew(*args, **kwargs):
            if outcome == "renewed":
                return await renewed(*args, **kwargs)
            if outcome == "replaced":
                audience._published[TENANT] = replace(original)
            return False

        monkeypatch.setattr(store, "renew_fresh_until", renew)
        clock.now += timedelta(seconds=60)
        await audience._renew_one(TENANT, original)
        notices = drain(inbox)
        assert [(n.kind, n.payload) for n in notices] == (
            [("invalidate", "retirement")] if outcome == "refused" else []
        ), "only refusal of the current generation invalidates"
        assert (TENANT in audience._published) is (outcome != "refused")
        if outcome == "replaced":
            assert audience._published[TENANT] is not original
    finally:
        observer.stop()


@pytest.mark.parametrize("outcome", ["partial", "before_parse", "after_parse", "expired"])
async def test_interrupted_scan_abandons_only_its_own_ticket(pooled, monkeypatch, outcome):
    from daimon.adapters.discord.signed_events import ScanTicket

    clock, world = Clock(), World()
    observer = ActiveHandle(OWNER, clock=ElapsedClock(), guilds=(fake.GUILD,))
    client, _, _ = await connect(observer, bot_user_id=str(fake.BOT))
    observer.ownership_restored()
    inbox = observer.bind(asyncio.get_running_loop())
    Probe().drain(inbox)
    inbox.worker_at = 0.0
    ready = ReadyAllocation(TENANT, 1, START, 1, observer.socket_epoch, OWNER, str(fake.BOT))
    other = replace(ready, t=tenant_of(fake.GUILD + 1))
    held = ScanTicket(99, fake.GUILD + 1, other.t, other)
    assert inbox.reserve_scan(held)
    assert inbox.put_ready(fake.GUILD, Offered(ready, 0.0))
    audience = world.sync(pooled, clock, signed_observer=observer, reader={"attempts": 2})
    entered, finish = asyncio.Event(), asyncio.Event()
    read = audience._reader.read

    async def hold(*args, **kwargs):
        if outcome == "before_parse":
            entered.set()
            await finish.wait()
        snapshot = await read(*args, **kwargs)
        if outcome == "after_parse":
            entered.set()
            await finish.wait()
        if outcome == "expired":
            clock.now += timedelta(seconds=601)
        return snapshot

    if outcome == "partial":
        world.server.members += [fake.rest_member(1000 + n, fake.CORE) for n in range(1000)]

        async def fail_page(request):
            return httpx.Response(503) if request.url.params["after"] != "0" else None

        world.server.hooks["members"] = fail_page

    monkeypatch.setattr(audience._reader, "read", hold)
    audience.request_reconcile(world.guild)
    task = audience._slots[TENANT].task
    assert task is not None
    try:
        if outcome in {"before_parse", "after_parse"}:
            await asyncio.wait_for(entered.wait(), 5)
            assert (TENANT in inbox._reservations) is (outcome == "after_parse")
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 5)
        else:
            await asyncio.wait_for(task, 5)
        notices = drain(inbox)
        expected = ["take"]
        if outcome in {"after_parse", "expired"}:
            expected.append("parsed")
        assert [n.kind for n in notices] == [*expected, "abandon"], (
            "the interrupted read abandons exactly once without a publication or retirement"
        )
        assert notices[-1].payload is notices[0].payload.ticket
        assert not observer._reads
        assert set(inbox._reservations) == {other.t}
        assert inbox._reservations[other.t].ticket is held
        assert await _status(pooled, clock) is None
    finally:
        finish.set()
        if not task.done():
            task.cancel()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        inbox.release_scan(held)
        observer.stop()
        await client.close()


async def test_a_reconcile_corrects_a_missed_change_and_a_missed_leave(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()
    assert not (await _fact(db_session_factory, clock, "1")).contained

    _open_room_one(world.server)  # no event arrived
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await audience.settle()
    assert (await _fact(db_session_factory, clock, "1")).contained

    world.server.members = [m for m in world.server.members if m["user"]["id"] != "30"]
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await audience.settle()
    assert not (await _fact(db_session_factory, clock, "2")).contained, "the leaver is gone"


async def test_renewal_is_bounded_by_the_read_start_and_a_stalled_discord_lapses(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()

    for _ in range(4):
        clock.now += timedelta(seconds=60)
        await audience.tick([world.guild])
        await audience.settle()
    assert (await _fact(db_session_factory, clock, "2")).contained, "renewed past 180 s"
    assert world.server.reads["guild"] == 1, "renewal asks Discord nothing"

    async def down(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    world.server.hooks["guild"] = down  # from the 300 s reconcile on
    for _ in range(5):
        clock.now += timedelta(seconds=60)
        await audience.tick([world.guild])
        await audience.settle()
    assert clock.now - START == timedelta(seconds=540)
    assert (await _fact(db_session_factory, clock, "2")).contained, "one failed reconcile is safe"

    clock.now += timedelta(seconds=60)  # 600 s after the last good read started
    await audience.tick([world.guild])
    await audience.settle()
    clock.now += timedelta(seconds=1)
    assert await _fact(db_session_factory, clock, "2") == UNKNOWN_FACTS, "limit reached"


async def test_a_read_that_started_more_than_the_limit_ago_is_rejected(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    slow = [601]

    async def slow_read(_request: httpx.Request) -> None:
        clock.now += timedelta(seconds=slow[0])

    world.server.hooks["members"] = slow_read
    with capture_logs() as logs:
        assert not await audience.reconcile(world.guild)
    assert await _status(db_session_factory, clock) is None, "nothing written"
    assert "discord.audience.read_too_old" in [entry["event"] for entry in logs]

    slow[0] = 500  # within the limit: published, but fresh only to its read start + 600 s
    started = clock.now
    assert await audience.reconcile(world.guild)
    status = await _status(db_session_factory, clock)
    assert status is not None and status.fresh_until == started + timedelta(seconds=600)


def _burst(state: Any, server: fake.RestServer) -> None:
    """Five channel events in a row, each moving room 1: the outsider is let in, out, in,
    out and in again, as Discord now has it."""
    granted = server.channels[0]["permission_overwrites"]
    kept = [o for o in granted if o["id"] != str(fake.OUTSIDER)]
    for n in range(5):
        overwrites = granted if n % 2 == 0 else kept
        state.parsers["CHANNEL_UPDATE"](_raw_channel(server, 0, permission_overwrites=overwrites))


async def test_with_in_place_off_an_event_makes_the_whole_server_unknown_and_one_read_follows(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """Today's withdrawal, which every fallback of the in-place path takes."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock, in_place=False)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    assert await _fact(pooled, clock, "1") == RoomFacts(False, False)

    gate = _gate(world.server)
    _open_room_one(world.server)
    _burst(state, world.server)

    await _writes_done(audience)
    assert await _fact(pooled, clock, "2") == UNKNOWN_FACTS
    assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "every room"
    gate.set()
    await audience.settle()
    assert (await _fact(pooled, clock, "1")).contained
    assert world.server.reads["guild"] == 2, "five events share one read"


async def test_a_closing_event_closes_its_rooms_at_once_and_leaves_the_others(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    before = await _status(pooled, clock)
    closes = _spy(monkeypatch, "close_rooms")

    gate = _gate(world.server)
    _open_room_one(world.server)
    with capture_logs() as logs:
        state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
        await _writes_done(audience)
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False), "closed before any read"
    assert await _fact(pooled, clock, "3") == RoomFacts(True, True), "its private thread too"
    assert await _fact(pooled, clock, "2") == RoomFacts(True, False), "as before"
    [(rows, removed)] = [(c["rows"], c["removed"]) for c in closes]
    assert (sorted(rows), removed) == (["1", "3"], []), "no other row is written"
    after = await _status(pooled, clock)
    assert before is not None and after is not None
    assert (after.generation, after.complete, after.usable) == (before.generation, True, True)
    [closed] = [e for e in logs if e["event"] == "discord.audience.closed"]
    assert (closed["guild_id"], closed["closed"], closed["removed"]) == (str(fake.GUILD), 2, 0)
    assert "discord.audience.withdrawn" not in [e["event"] for e in logs], "nothing opens"

    gate.set()
    await audience.settle()
    assert world.server.reads["guild"] == 2, "the read that follows"
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False)


async def test_an_opening_event_withdraws_the_server_and_a_reader_waits_for_the_read(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The outsider is let out of room 2. Its stored row still says contained, and a
    reader takes a known answer without waiting, so the whole server is withdrawn: a
    reader waits for the read and gets its open answer. The read the event asked for
    starts while the rows are computed and the withdrawal blocks it, so one more read
    follows, and it publishes."""
    clock, world = Clock(), World()
    clock.now = datetime.now(UTC)  # the reader below judges by the real clock
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    assert await _fact(pooled, clock, "2") == RoomFacts(True, False)
    closes = _spy(monkeypatch, "close_rooms")
    reader_paused, reader_released = asyncio.Event(), asyncio.Event()
    reader_clock = ElapsedClock()

    async def pause(delay):
        assert delay == store.FACTS_WAIT_POLL_S, "the real reader reached its poll"
        reader_paused.set()
        await reader_released.wait()
        reader_clock.now += delay

    monkeypatch.setattr(store, "_pause", pause)
    monkeypatch.setattr(store, "_clock", reader_clock)

    gate, reading = asyncio.Event(), threading.Event()

    async def hold(_request: httpx.Request) -> None:
        reading.set()
        await gate.wait()

    world.server.hooks["members"] = hold
    real_rows = audience_sync._rows  # pyright: ignore[reportPrivateUsage]

    def rows_once_the_read_runs(*args: Any) -> dict[str, RoomRow]:
        assert reading.wait(timeout=1), "the read started while the rows were computed"
        return real_rows(*args)

    monkeypatch.setattr(audience_sync, "_rows", rows_once_the_read_runs)

    async def reader() -> tuple[bool, bool]:
        async with pooled() as session:
            audience = await settled_audience(
                session,
                tenant_id=TENANT,
                platform="discord",
                channel_id="2",
                wait=True,
                mode="on",
                budget_s=5,
            )
        return audience.known, audience.contained

    world.server.channels[1]["permission_overwrites"] = fake.rest_internal_only()
    with capture_logs() as logs:
        state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 1))  # the outsider is let out
        await _writes_done(audience)
        assert closes == [], "no write that may only close"
        assert await _fact(pooled, clock, "2") == UNKNOWN_FACTS, "it waits for the read"
        assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "and so does every room"
        answer = asyncio.create_task(reader())
        try:
            await asyncio.wait_for(reader_paused.wait(), 5)
            assert not answer.done(), "the reader waits"
            gate.set()
            await asyncio.wait_for(audience.settle(), 5)
            reader_released.set()
            assert await asyncio.wait_for(answer, 5) == (True, False), (
                "the reader sees the open answer"
            )
        finally:
            gate.set()
            reader_released.set()
            if not answer.done():
                answer.cancel()
                await asyncio.gather(answer, return_exceptions=True)
    [withdrawn] = [e for e in logs if e["event"] == "discord.audience.withdrawn"]
    assert (withdrawn["guild_id"], withdrawn["cause"]) == (str(fake.GUILD), "opens_a_room")
    assert _outcomes(logs) == ["discord.audience.read_crossed", "discord.audience.published"]
    assert await _fact(pooled, clock, "2") == RoomFacts(False, False)


@pytest.mark.parametrize("together", [True, False], ids=["one-compute", "close-then-open"])
async def test_a_burst_that_opens_one_room_and_closes_another_never_shows_it_open(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, together: bool
) -> None:
    """Room 1 lets the outsider in (it closes) and room 2 lets them out (it opens): folded
    into one computation, or the second after the first one's close. The withdrawal covers
    room 1 too, so it never reads open again; room 2 opens with the read."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    assert await _fact(pooled, clock, "1") == RoomFacts(False, False)
    closes, published = _spy(monkeypatch, "close_rooms"), _spy(monkeypatch, "publish_facts")

    gate = _gate(world.server)
    _open_room_one(world.server)
    world.server.channels[1]["permission_overwrites"] = fake.rest_internal_only()
    with capture_logs() as logs:
        state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))  # closes room 1
        if not together:
            await _writes_done(audience)
            assert await _fact(pooled, clock, "1") == RoomFacts(True, False), "closed in place"
        state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 1))  # opens room 2
        await _writes_done(audience)
        assert len(closes) == (0 if together else 1)
        assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "unknown counts as contained"
        assert await _fact(pooled, clock, "2") == UNKNOWN_FACTS
        gate.set()
        await audience.settle()
    causes = [e["cause"] for e in logs if e["event"] == "discord.audience.withdrawn"]
    assert causes == ["opens_a_room"]
    assert [p["rooms"]["1"].facts.contained for p in published] == [True], "never published open"
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False)
    assert await _fact(pooled, clock, "2") == RoomFacts(False, False), "the read opens room 2"


async def test_the_bots_own_role_removal_withdraws_the_server_and_keeps_in_place_on(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the bot sees may move, so the event is not folded and the server is withdrawn.
    The shadow cannot fold it either: its report for the next read is `unfoldable`, which
    compares nothing and stops nothing, so the next closing event still closes in place."""
    clock, world = Clock(), World()
    extra = 4104
    world.server.roles[extra] = 0
    world.server.members[-1] = fake.rest_member(fake.BOT, fake.BOT_ROLE, extra, bot=True)
    audience = world.sync(pooled, clock)
    shadow = audience._shadow  # pyright: ignore[reportPrivateUsage]
    assert shadow is not None
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    await shadow.settle()

    world.server.members[-1] = fake.rest_member(fake.BOT, fake.BOT_ROLE, bot=True)
    raw = _raw_member(fake.BOT, fake.BOT_ROLE)
    with capture_logs() as logs:
        state.parsers["GUILD_MEMBER_UPDATE"]({**raw, "user": {**raw["user"], "bot": True}})
        await audience.settle()
        await shadow.settle()
    causes = [e["cause"] for e in logs if e["event"] == "discord.audience.withdrawn"]
    assert causes == ["GUILD_MEMBER_UPDATE"]
    [line] = [e for e in logs if e["event"] == "discord.audience.shadow_fold"]
    assert (line["status"], line["unfoldable"]) == ("unfoldable", {"own_view": 1})
    assert "discord.audience.in_place_stopped" not in [e["event"] for e in logs]
    assert (await _fact(pooled, clock, "1")).known, "the read published"

    _gate(world.server)
    closes, retires = _spy(monkeypatch, "close_rooms"), _spy(monkeypatch, "retire_facts")
    _open_room_one(world.server)
    state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
    await _writes_done(audience)
    assert (len(closes), len(retires)) == (1, 0), "still closed in place"
    await audience.disconnected([world.guild])  # ends the held read


async def test_a_burst_of_events_is_one_closing_write_and_one_read(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    closes = _spy(monkeypatch, "close_rooms")

    gate = _gate(world.server)
    _open_room_one(world.server)
    _burst(state, world.server)
    await _writes_done(audience)
    assert len(closes) == 1, "one closing write"
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False)
    gate.set()
    await audience.settle()
    assert world.server.reads["guild"] == 2, "and one read"
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False)


async def test_a_room_the_bot_can_no_longer_view_loses_its_row_and_its_threads_rows(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """The gateway sends such a room masked (flag 1 << 17) and a read omits it."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    before = await _status(pooled, clock)

    gate = _gate(world.server)
    hidden = world.server.channels.pop(0)
    world.server.threads.clear()
    masked = [fake.rest_overwrite(fake.GUILD, deny=fake.VIEW_BIT)]
    state.parsers["CHANNEL_UPDATE"](
        {**hidden, "guild_id": str(fake.GUILD), "flags": 1 << 17, "permission_overwrites": masked}
    )
    await _writes_done(audience)
    assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS
    assert await _fact(pooled, clock, "3") == UNKNOWN_FACTS, "its thread"
    assert await _fact(pooled, clock, "2") == RoomFacts(True, False), "the others keep theirs"
    after = await _status(pooled, clock)
    assert before is not None and after is not None and after.generation == before.generation

    gate.set()
    await audience.settle()
    assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "the read omits it too"


async def test_after_an_in_place_event_nothing_renews_and_failed_reads_let_the_facts_lapse(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])  # fresh until START + 180 s
    await audience.settle()
    renewals = _spy(monkeypatch, "renew_fresh_until")

    async def down(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    world.server.hooks["guild"] = down
    _open_room_one(world.server)
    state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
    await audience.settle()
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False), "closed in place"
    for seconds in (60, 60, 59):
        clock.now += timedelta(seconds=seconds)
        await audience.tick([world.guild])  # each asks for a read, and each read fails
        await audience.settle()
    assert await _fact(pooled, clock, "2") == RoomFacts(True, False), "fresh to START + 180 s"
    clock.now += timedelta(seconds=1)
    assert renewals == [], "nothing renews facts an event touched"
    assert await _fact(pooled, clock, "2") == UNKNOWN_FACTS, "lapsed at fresh_until"
    status = await _status(pooled, clock)
    assert status is not None and status.complete and not status.usable, "lapsed, not retired"


def _truth(server: fake.RestServer, now: datetime) -> dict[str, RoomRow]:
    """Each room's row as Discord has it now, through the read's own parser and room rule."""
    snapshot = snapshot_from_payloads(
        str(server.guild_id),
        guild=server.payload("guild", {}),
        channels=server.payload("channels", {}),
        threads=server.payload("threads", {}),
        member_pages=[server.payload("members", {"after": "0", "limit": "1000"})],
        now=now,
    )
    rooms = rooms_from_snapshot(snapshot, internal_role_ids=ROLES, team_role_ids=ROLES[:1])
    return rows_of(rooms)


async def _stored_rows(factory: async_sessionmaker[AsyncSession]) -> dict[str, RoomRow]:
    async with factory() as session:
        listed = await store.list_channel_facts(session, tenant_id=TENANT)
    return {f.channel_id: RoomRow(f.contained, f.narrow, f.team_by_mark) for f in listed}


def _strip_role(server: fake.RestServer, role_id: int) -> None:
    """Discord's role delete: the role leaves the list, every member and every overwrite."""
    del server.roles[role_id]
    for member in server.members:
        member["roles"] = [r for r in member["roles"] if r != str(role_id)]
    for channel in server.channels:
        channel["permission_overwrites"] = [
            o for o in channel["permission_overwrites"] if o["id"] != str(role_id)
        ]


_Step = tuple[str, Callable[[], dict[str, Any]], Callable[[fake.RestServer], object], str | None]
"""An event kind, its payload, Discord's change, and the cause of the withdrawal it takes
(None: it is applied in place)."""


async def test_each_event_kind_in_place_leaves_every_room_at_least_as_closed_as_discord(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """Each of the ten kinds once, as Discord applies it and sends it. One that only closes
    rooms closes them in the same set. One after which the read would open a room (a room
    with no row too), or that may change which rooms the bot sees, withdraws the server.
    Either way, before the read it asks for, every stored row is at least as closed as
    Discord's truth; after the read, the rows are the truth."""
    clock, world = Clock(), World()
    server = world.server
    lobby = [  # everyone may view, but the outsider is blocked by name
        fake.rest_overwrite(fake.GUILD, allow=fake.VIEW_BIT | fake.READ_BIT),
        fake.rest_overwrite(fake.OUTSIDER, member=True, deny=fake.VIEW_BIT),
    ]
    server.channels += [
        {"id": "5", "type": 0, "name": "lobby", "permission_overwrites": lobby},
        {"id": "6", "type": 0, "name": "notes", "permission_overwrites": []},
    ]
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    new: dict[str, Any] = {"id": "8", "type": 0, "name": "new", "permission_overwrites": []}
    raw_new: dict[str, Any] = {**new, "guild_id": str(fake.GUILD), "position": 0}
    everyone = fake.VIEW_BIT | fake.READ_BIT
    in_place: str | None = None
    steps: list[_Step] = [
        # Joins with no role and sees the lobby: it closes.
        (
            "GUILD_MEMBER_ADD",
            lambda: _raw_member(50),
            lambda s: s.members.append(fake.rest_member(50)),
            in_place,
        ),
        # Becomes internal: the lobby opens, so every room waits for the read.
        (
            "GUILD_MEMBER_UPDATE",
            lambda: _raw_member(50, fake.FRIEND),
            lambda s: s.members.__setitem__(-1, fake.rest_member(50, fake.FRIEND)),
            "opens_a_room",
        ),
        # Nobody holds it: no room moves.
        (
            "GUILD_ROLE_CREATE",
            lambda: _raw_role(60, everyone),
            lambda s: s.roles.update({60: everyone}),
            in_place,
        ),
        # @everyone may view: the outsider sees the notes room. The bot holds @everyone
        # too, so what it sees may move.
        (
            "GUILD_ROLE_UPDATE",
            lambda: _raw_role(fake.GUILD, everyone),
            lambda s: s.roles.update({fake.GUILD: everyone}),
            "GUILD_ROLE_UPDATE",
        ),
        # The friend role goes: its two holders are outsiders and see the lobby.
        (
            "GUILD_ROLE_DELETE",
            lambda: {"guild_id": str(fake.GUILD), "role_id": str(fake.FRIEND)},
            lambda s: _strip_role(s, fake.FRIEND),
            in_place,
        ),
        ("CHANNEL_UPDATE", lambda: _raw_channel(server, 0), _open_room_one, in_place),
        # A new room has no row: only the read may give it one.
        (
            "CHANNEL_CREATE",
            lambda: raw_new,
            lambda s: s.channels.append(dict(new)),
            "opens_a_room",
        ),
        ("CHANNEL_DELETE", lambda: raw_new, lambda s: s.channels.pop(), in_place),
        # The outsider leaves: room 1 opens.
        (
            "GUILD_MEMBER_REMOVE",
            lambda: {"guild_id": str(fake.GUILD), "user": _raw_member(fake.OUTSIDER)["user"]},
            lambda s: s.members.pop(6),
            "opens_a_room",
        ),
        # An outsider owns the server and sees every room.
        ("GUILD_UPDATE", lambda: _raw_guild(50), lambda s: setattr(s, "owner_id", 50), in_place),
    ]
    assert {kind for kind, _, _, _ in steps} == audience_sync.AUDIENCE_EVENTS
    with capture_logs() as logs:
        for kind, payload, change, withdrawn in steps:
            before = await _status(pooled, clock)
            gate = _gate(server)
            change(server)
            mark = len(logs)
            state.parsers[kind](payload())
            await _writes_done(audience)
            after = await _status(pooled, clock)
            assert before is not None and after is not None, kind
            causes = [e["cause"] for e in logs[mark:] if e["event"] == "discord.audience.withdrawn"]
            if withdrawn is None:
                assert after.usable and causes == [], f"{kind}: in place"
                assert after.generation == before.generation, f"{kind}: the same set"
            else:
                assert not after.complete and causes == [withdrawn], f"{kind}: withdrawn"
            stored, truth = await _stored_rows(pooled), _truth(server, clock.now)
            for room in stored.keys() | truth.keys():
                assert not more_open_facts(stored.get(room), truth.get(room)), (kind, room)
            gate.set()
            await audience.settle()
            assert await _stored_rows(pooled) == _truth(server, clock.now), f"{kind}: read"
            crossed = "discord.audience.read_crossed" in [e["event"] for e in logs[mark:]]
            assert not (crossed and withdrawn is None), f"{kind}: in place crosses no read"
    closed = [e for e in logs if e["event"] == "discord.audience.closed"]
    assert len(closed) == 5 and sum(e["removed"] for e in closed) == 1
    assert "discord.audience.in_place_stopped" not in [e["event"] for e in logs]


async def _held_read(audience: AudienceSync, world: World) -> asyncio.Event:
    """Publish, then hold every later read at the member list."""
    await audience.tick([world.guild])
    await audience.settle()
    return _gate(world.server)


async def _published_then(audience: AudienceSync, world: World, clock: Clock, case: str) -> bool:
    """Set up one fallback. Whether a set stood until the event."""
    if case == "start":
        _gate(world.server)
        await audience.tick([world.guild])  # tracked; its read never ends
        return False
    if case == "not_tracked":
        assert await audience.reconcile(world.guild)  # no tick: not tracked
        _gate(world.server)
        return True
    await _held_read(audience, world)
    if case in ("after_disconnect", "disconnected"):
        await audience.disconnected([world.guild])
        if case == "after_disconnect":
            await audience.resumed([world.guild])
        return False
    if case == "after_unavailable":
        await audience.mark_unknown(world.guild)
        audience.request_reconcile(world.guild)
        return False
    if case == "lapsed":  # renewal finds the set lapsed: this process stops standing behind it
        clock.now += timedelta(seconds=181)
        await audience.tick([world.guild])
        return True
    return True


@pytest.mark.parametrize(
    "case",
    [
        "start",
        "after_disconnect",
        "after_unavailable",
        "disconnected",
        "unfoldable",
        "lapsed",
        "no_cached_server",
        "not_tracked",
        "in_place_off",
        "no_shadow",
        "bot_not_cached",
    ],
)
async def test_each_fallback_withdraws_the_whole_server(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    clock, world = Clock(), World()
    options: dict[str, dict[str, Any]] = {
        "in_place_off": {"in_place": False},
        "no_shadow": {"shadow": False},
    }
    if case == "bot_not_cached":  # what the bot sees cannot be known: nothing folds
        world.guild.me = None
    audience = world.sync(pooled, clock, **options.get(case, {}))
    stood = await _published_then(audience, world, clock, case)
    await _writes_done(audience)
    closes, retires = _spy(monkeypatch, "close_rooms"), _spy(monkeypatch, "retire_facts")

    _open_room_one(world.server)
    if case == "unfoldable":  # a role the basis lacks
        data = _raw_member(fake.OUTSIDER, 77)
        audience.gateway_event("GUILD_MEMBER_UPDATE", fake.GUILD, data, world.guild)
    else:
        guild = None if case == "no_cached_server" else world.guild
        data = _raw_channel(world.server, 0)
        audience.gateway_event("CHANNEL_UPDATE", fake.GUILD, data, guild)
    await _writes_done(audience)

    assert closes == [] and len(retires) == 1, "today's withdrawal, not a close"
    assert await _fact(pooled, clock, "2") == UNKNOWN_FACTS, "every room"
    status = await _status(pooled, clock)
    assert (status is not None) == (case not in ("start",))
    if stood:
        assert status is not None and not status.complete, "the set that stood is retired"
    await audience.disconnected([world.guild])  # ends the held read


@pytest.mark.parametrize("failure", ["database", "timeout"])
async def test_a_failed_close_withdraws_the_whole_server_and_a_fresh_read_follows(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """The read the event asked for may be running when the close fails. The withdrawal
    blocks it, so one more read follows without waiting for a tick, and it publishes."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    gate = await _held_read(audience, world)

    async def broken(*_args: Any, **_kwargs: Any) -> bool:
        if failure == "database":
            raise SQLAlchemyError("down")
        raise TimeoutError("closure deadline expired")

    monkeypatch.setattr(store, "close_rooms", broken)
    _open_room_one(world.server)
    with capture_logs() as logs:
        state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
        await _writes_done(audience)
    [warning] = [e for e in logs if e["event"] == "discord.audience.close_failed"]
    expected = "SQLAlchemyError" if failure == "database" else "TimeoutError"
    assert (warning["log_level"], warning["err_type"]) == ("warning", expected)
    assert await _fact(pooled, clock, "2") == UNKNOWN_FACTS, "every room"
    status = await _status(pooled, clock)
    assert status is not None and not status.complete
    gate.set()
    await audience.settle()
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False), "a read published"
    status = await _status(pooled, clock)
    assert status is not None and status.complete


async def test_a_policy_save_between_the_compute_and_the_close_makes_the_close_write_nothing(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The save retires the set in its own transaction; the close finds its set gone,
    writes nothing, and stops standing behind it, so the next event withdraws."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await _held_read(audience, world)
    real = store.close_rooms
    results: list[bool] = []

    async def save_then_close(session: AsyncSession, **kwargs: Any) -> bool:
        async with pooled() as other:
            await set_access_policy(
                other,
                tenant_id=TENANT,
                policy=TenantAccessPolicy(
                    internal_role_ids=ROLES, team_role_ids=ROLES[:1], team_room_ids=("1",)
                ),
            )
            await other.commit()
        results.append(await real(session, **kwargs))
        return results[-1]

    monkeypatch.setattr(store, "close_rooms", save_then_close)
    _open_room_one(world.server)
    state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
    await _writes_done(audience)
    assert results == [False]
    async with pooled() as session:
        contained = await session.scalar(
            text(
                "SELECT contained FROM discord_channel_audience"
                " WHERE tenant_id = :tenant AND channel_id = '1'"
            ),
            {"tenant": TENANT},
        )
    assert contained is False, "the close wrote nothing"
    assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "the save retired the set"

    retires = _spy(monkeypatch, "retire_facts")
    data = _raw_channel(world.server, 0, permission_overwrites=fake.rest_internal_only())
    state.parsers["CHANNEL_UPDATE"](data)
    await _writes_done(audience)
    assert results == [False] and len(retires) == 1, "the next event withdraws"
    await audience.disconnected([world.guild])  # ends the held read


async def test_a_read_that_fetched_older_data_never_publishes_over_a_close(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    published = _spy(monkeypatch, "publish_facts")

    gate = _gate(world.server)
    audience.refresh(world.guild)  # a read, while the facts are fresh
    await asyncio.wait_for(gate.entered.wait(), 5)  # it has the old channels
    _open_room_one(world.server)
    state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))
    await _writes_done(audience)
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False), "closed in place"
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert _outcomes(logs) == ["discord.audience.read_crossed", "discord.audience.published"]
    assert [p["rooms"]["1"].facts.contained for p in published] == [True], "never reopened"
    assert await _fact(pooled, clock, "1") == RoomFacts(True, False)


async def test_an_event_during_the_commit_that_contradicts_the_read_withdraws_it(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read sees the outsider in room 1; during its commit an event says room 1 also
    blocks the friend by name. The event is folded in place and withdraws nothing by
    itself, so the facts just committed, older than it, are withdrawn after the commit."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    _open_room_one(world.server)
    blocked = [
        *world.server.channels[0]["permission_overwrites"],
        fake.rest_overwrite(20, member=True, deny=fake.VIEW_BIT),
    ]
    armed, gates = [False], list[ReadGate]()
    crossing = asyncio.Event()
    real = store.publish_facts

    async def publish_then_arm(*args: Any, **kwargs: Any) -> Any:
        result = await real(*args, **kwargs)
        armed[0] = True
        return result

    def during_commit(_session: Any) -> None:
        if armed[0]:
            armed[0] = False
            monkeypatch.setattr(store, "publish_facts", real)  # only the first publish
            gates.append(_gate(world.server))  # the read the event asks for waits
            crossing.set()
            world.server.channels[0]["permission_overwrites"] = blocked  # Discord has it
            state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))

    monkeypatch.setattr(store, "publish_facts", publish_then_arm)
    sa_event.listen(Session, "before_commit", during_commit)
    try:
        with capture_logs() as logs:
            audience.refresh(world.guild)  # a read, while the facts are fresh
            await asyncio.wait_for(crossing.wait(), 5)
            await asyncio.wait_for(_writes_done(audience), 5)
            assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS
        assert gates, "the event came during the commit"
        assert "discord.audience.read_crossed" in [e["event"] for e in logs]
        clock.now += timedelta(seconds=60)
        await audience.tick([world.guild])
        assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "no renewal extends them"
        gates[0].set()
        await audience.settle()
    finally:
        sa_event.remove(Session, "before_commit", during_commit)
    assert await _fact(pooled, clock, "1") == RoomFacts(True, True), "the re-read lands"


@pytest.mark.usefixtures("db_clean")
async def test_a_read_that_disagrees_with_the_folded_events_stops_in_place_updates(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Guard: a missed change shows as a room where the folded events and the read
    disagree. That server withdraws whole for every later event; another is unaffected."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory() as session:
        await _setup(session)
        await _setup(session, guild_id=4001)
    clock, world = Clock(), World(fake.GUILD, 4001)
    audience = world.sync(factory, clock)
    shadow = audience._shadow  # pyright: ignore[reportPrivateUsage]
    assert shadow is not None

    async def read_all() -> list[Any]:
        with capture_logs() as logs:
            await audience.tick(world.guilds)
            await audience.settle()
            await shadow.settle()
        return [e for e in logs if e["event"] == "discord.audience.in_place_stopped"]

    assert await read_all() == []
    _open_room_one(world.servers[0])  # no event tells of it
    clock.now += timedelta(seconds=300)
    [stopped] = await read_all()
    assert (stopped["log_level"], stopped["guild_id"]) == ("warning", str(fake.GUILD))
    assert (stopped["why"], stopped["more_open"], stopped["more_closed"]) == (
        "read_disagrees",
        2,
        0,
    )
    world.servers[0].channels[0]["permission_overwrites"] = fake.rest_internal_only()
    clock.now += timedelta(seconds=300)
    assert await read_all() == [], "a later disagreement does not warn again"

    closes, retires = _spy(monkeypatch, "close_rooms"), _spy(monkeypatch, "retire_facts")
    for server, guild in zip(world.servers, world.guilds, strict=True):
        _gate(server)
        _open_room_one(server)
        data = {**server.channels[0], "guild_id": str(guild.id), "position": 0}
        audience.gateway_event("CHANNEL_UPDATE", guild.id, data, guild)
    await _writes_done(audience)
    assert [c["tenant_id"] for c in closes] == [tenant_of(4001)], "server two: in place"
    assert [r["tenant_id"] for r in retires] == [TENANT], "server one: the whole server"
    assert await _fact(factory, clock, "2") == UNKNOWN_FACTS
    assert await _fact(factory, clock, "1", guild_id=4001) == RoomFacts(True, False)
    await audience.disconnected(world.guilds)  # ends the held reads


async def test_a_measurement_that_fails_stops_in_place_updates(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Guard: in-place updates rest on each read being compared with the folded events.
    When that comparison itself fails, nothing vouches for the fold, so the server takes
    the whole-server withdrawal from then on."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    shadow = audience._shadow  # pyright: ignore[reportPrivateUsage]
    assert shadow is not None
    await audience.tick([world.guild])
    await audience.settle()
    await shadow.settle()

    async def broken(_job: Any) -> Any:
        raise RuntimeError("broken")

    monkeypatch.setattr(shadow, "_run", broken)
    clock.now += timedelta(seconds=300)
    with capture_logs() as logs:
        await audience.tick([world.guild])
        await audience.settle()
        await shadow.settle()
    [stopped] = [e for e in logs if e["event"] == "discord.audience.in_place_stopped"]
    assert (stopped["log_level"], stopped["why"]) == ("warning", "measurement_failed")

    _gate(world.server)
    closes, retires = _spy(monkeypatch, "close_rooms"), _spy(monkeypatch, "retire_facts")
    _open_room_one(world.server)
    data = _raw_channel(world.server, 0)
    audience.gateway_event("CHANNEL_UPDATE", fake.GUILD, data, world.guild)
    await _writes_done(audience)
    assert closes == [] and len(retires) == 1, "the whole server, not a close"
    await audience.disconnected([world.guild])  # ends the held read


@pytest.mark.parametrize(
    ("report", "why"),
    [
        (ShadowReport(status="failed"), "measurement_failed"),
        (ShadowReport(status="skipped"), "measurement_skipped"),
        (ShadowReport(status="lost", lost="too_many_events"), "events_not_kept"),
        (ShadowReport(status="lost", lost="shadow_failed"), "events_not_kept"),
        (ShadowReport(status="compared", more_closed=1), "read_disagrees"),
        (ShadowReport(status="compared"), None),
        (ShadowReport(status="no_read"), None),
        (ShadowReport(status="unfoldable"), None),
        (ShadowReport(status="lost", lost="disconnect"), None),
        (ShadowReport(status="lost", lost="unavailable"), None),
    ],
)
async def test_only_a_read_that_was_compared_and_agrees_keeps_in_place_updates_on(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    report: ShadowReport,
    why: str | None,
) -> None:
    """Guard: each report of the shadow either leaves in-place updates on or stops them.
    A read that was not compared stops them. A disconnect and an unavailable server do
    not: the sync dropped its basis and its set with them. An event that cannot be folded
    withdraws by itself."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    await _held_read(audience, world)
    with capture_logs() as logs:
        audience._measured(TENANT, report)  # pyright: ignore[reportPrivateUsage]
    stopped = [e["why"] for e in logs if e["event"] == "discord.audience.in_place_stopped"]
    assert stopped == ([] if why is None else [why])

    closes, retires = _spy(monkeypatch, "close_rooms"), _spy(monkeypatch, "retire_facts")
    _open_room_one(world.server)
    data = _raw_channel(world.server, 0)
    audience.gateway_event("CHANNEL_UPDATE", fake.GUILD, data, world.guild)
    await _writes_done(audience)
    assert (len(closes), len(retires)) == ((1, 0) if why is None else (0, 1))
    await audience.disconnected([world.guild])  # ends the held read


@pytest.mark.parametrize("task", ["unknown_writer", "closer"])
async def test_a_change_just_as_a_write_task_ends_still_gets_its_write(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, task: str
) -> None:
    """A server has one unknown writer and one closer, and a change that finds one running
    leaves its work to it. Each leaves its slot before it ends: a change that comes after
    the task's last check, and before the loop has run its done callbacks, starts a new one.
    (The writer used to leave in a done callback, and that change's mark was never written.)"""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    await _held_read(audience, world)
    loop = asyncio.get_running_loop()
    name = "_write_unknown" if task == "unknown_writer" else "_close_once"
    real = getattr(audience, name)
    runs: list[int] = []

    def change() -> None:
        if task == "unknown_writer":
            audience._invalidate(TENANT, guild_id=1, cause="test")  # pyright: ignore[reportPrivateUsage]
        else:
            audience._closing_due.add(TENANT)  # pyright: ignore[reportPrivateUsage]
            audience._start_closer(TENANT)  # pyright: ignore[reportPrivateUsage]

    async def then_a_change(tenant_id: Any) -> None:
        await real(tenant_id)
        runs.append(1)
        if len(runs) == 1:
            loop.call_soon(change)  # runs before the ending task's done callbacks

    monkeypatch.setattr(audience, name, then_a_change)
    change()
    await _writes_done(audience)
    await asyncio.sleep(0)
    await _writes_done(audience)
    assert len(runs) == 2, "the change that came as the first task ended has its own run"
    await audience.disconnected([world.guild])  # ends the held read


class _ModelRest(fake.RestServer):
    """Discord's REST API for the fold tests' model server (`test_audience_fold.Server`):
    it omits each room Daimon's bot cannot view, with its threads."""

    def __init__(self, server: model.Server) -> None:
        super().__init__(int(model.GUILD))
        self.server = server

    def payload(self, route: str, params: Mapping[str, str]) -> object:
        s = self.server
        if route == "guild":
            roles = [{"id": r, "permissions": str(b)} for r, b in s.roles.items()]
            return {"id": model.GUILD, "owner_id": s.owner, "roles": roles}
        if route == "channels":
            return [model.channel_payload(c, ch) for c, ch in s.listed().items()]
        if route == "threads":
            threads = [
                {"id": t, "type": kind, "name": "thread", "parent_id": parent}
                for t, (kind, parent) in s.listed_threads().items()
            ]
            return {"threads": threads, "members": []}
        after = int(params.get("after", "0"))
        ids = sorted((m for m in s.members if int(m) > after), key=int)
        return [model.member_payload(m, s.members[m]) for m in ids]


@pytest.fixture
async def model_tenant(
    db_clean: None, db_committing_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory() as session:
        await make_tenant(session, platform="discord", workspace_id=model.GUILD)
        await session.commit()
    return factory


@settings(
    max_examples=12,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)
@given(server=model.servers(), policy=model.policies(), data=st.data())
async def test_through_the_real_sync_no_room_is_left_more_open_than_discord(
    model_tenant: async_sessionmaker[AsyncSession],
    server: model.Server,
    policy: model.Policy,
    data: st.DataObject,
) -> None:
    """The fold tests' property, through the real sync, store and fake REST API: after each
    change and its closing write, and before the read it asks for, every stored room is at
    least as closed as Discord, in the set that was published or because the server was
    withdrawn; after the read, the rows are Discord's."""
    factory, tenant_id = model_tenant, tenant_of(int(model.GUILD))
    async with factory.begin() as session:
        for table in ("discord_channel_audience", "discord_audience_state"):
            await session.execute(
                text(f"DELETE FROM {table} WHERE tenant_id = :t"), {"t": tenant_id}
            )
        await set_access_policy(
            session,
            tenant_id=tenant_id,
            policy=TenantAccessPolicy(
                internal_role_ids=policy[0], team_role_ids=policy[1], team_room_ids=policy[2]
            ),
        )
    rest = _ModelRest(server)
    guild = fake.gateway_guild(int(model.GUILD), me=int(model.BOT))
    clock = Clock()
    clock.now = model.NOW
    audience = AudienceSync(
        factory, reader=fake.RestDiscord(rest).reader(retry_backoff_s=0), clock=clock, debounce_s=0
    )

    async def stored() -> tuple[store.AudienceStatus, dict[str, RoomRow]]:
        async with factory() as session:
            status = await store.read_status(session, tenant_id=tenant_id, now=clock.now)
            listed = await store.list_channel_facts(session, tenant_id=tenant_id)
        assert status is not None
        rows = {f.channel_id: RoomRow(f.contained, f.narrow, f.team_by_mark) for f in listed}
        return status, rows

    await audience.tick([guild])
    await audience.settle()
    status, rows = await stored()
    assert status.usable and rows == model.rooms(server.read(), policy)
    for _ in range(data.draw(st.integers(1, 4))):
        gate = _gate(rest)
        for kind, payload in model.operate(data, server):
            audience.gateway_event(kind, int(model.GUILD), payload, guild)
        await _writes_done(audience)
        truth = model.rooms(server.read(), policy)
        now, rows = await stored()
        if now.usable:
            assert now.generation == status.generation, "in place"
            for room in rows.keys() | truth.keys():
                assert not more_open_facts(rows.get(room), truth.get(room)), room
        else:
            assert not now.complete, "withdrawn: every room is unknown"
        gate.set()
        await audience.settle()
        status, rows = await stored()
        assert status.usable and rows == truth, "the read"


async def test_events_during_a_read_cross_it_and_one_more_read_follows(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()

    gate = _gate(world.server)
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])  # the periodic read starts and waits for members

    await asyncio.wait_for(gate.entered.wait(), 5)
    _open_room_one(world.server)
    for _ in range(3):
        audience.schedule(world.guild)
    await _writes_done(audience)
    assert world.server.reads["members"] == 2, "one read at a time: none starts beside it"
    with capture_logs() as logs:
        gate.set()
        await audience.settle()

    assert (await _fact(db_session_factory, clock, "1")).contained
    assert [e["event"] for e in logs].count("discord.audience.read_crossed") == 1
    assert world.server.reads["guild"] == 3, "the crossed read, then one more for three events"


@pytest.mark.parametrize(
    ("where", "name"),
    [
        (audience_sync, "get_tenant"),
        (audience_sync, "load_access_policy"),
        (audience_sync, "lock_policy_writes_shared"),
        (audience_sync, "_policy_roles"),
        (store, "publish_facts"),
        (audience_sync, "raw_facts_wanted"),
    ],
)
async def test_a_change_during_any_await_of_the_publish_rolls_it_back(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    where: object,
    name: str,
) -> None:
    """An event that lands while the facts are being written stops them before the
    commit: right after the publishing transaction, no reader sees the crossed read."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    await audience.tick([world.guild])  # the read is asked for; the policy was read
    real = getattr(where, name)
    armed = [True]
    seen: list[RoomFacts] = []

    async def event_then_real(*args: Any, **kwargs: Any) -> Any:
        if armed[0]:
            armed[0] = False
            audience.schedule(world.guild)
        return await real(*args, **kwargs)

    real_retire = store.retire_facts

    async def look_then_retire(*args: Any, **kwargs: Any) -> None:
        seen.append(await _fact(pooled, clock, "1"))  # what a reader sees between the two
        await real_retire(*args, **kwargs)

    monkeypatch.setattr(where, name, event_then_real)
    monkeypatch.setattr(store, "retire_facts", look_then_retire)
    with capture_logs() as logs:
        await audience.settle()

    assert not armed[0], "the event fired inside the publish"
    assert seen and all(f == UNKNOWN_FACTS for f in seen), "the crossed write never showed"
    assert "discord.audience.read_crossed" in [e["event"] for e in logs]
    assert await _fact(pooled, clock, "1") == RoomFacts(False, False), "the next read lands"


async def test_an_unavailable_server_stays_unknown_and_a_late_read_never_lands(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()

    gate = _gate(world.server)
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])

    await asyncio.wait_for(gate.entered.wait(), 5)
    world.guild.unavailable = True
    await audience.mark_unknown(world.guild)
    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS
    gate.set()
    await audience.settle()
    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS, "the late read is void"

    clock.now += timedelta(seconds=60)
    await audience.tick([world.guild])
    await audience.settle()
    assert world.server.reads["guild"] == 2, "no read while it is unavailable"

    world.guild.unavailable = False
    audience.request_reconcile(world.guild)  # what the member reload does when it returns
    await audience.settle()
    assert await _fact(db_session_factory, clock, "1") == RoomFacts(False, False)

    # A short outage that ends before the read does: the server is available again when
    # the read finishes, but the read spans the outage, so its result is void.
    gate = _gate(world.server)
    audience.request_reconcile(world.guild)
    await asyncio.wait_for(gate.entered.wait(), 5)
    world.guild.unavailable = True
    await audience.mark_unknown(world.guild)
    world.guild.unavailable = False
    audience.request_reconcile(world.guild)
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert [e["event"] for e in logs].count("discord.audience.read_crossed") == 1
    assert world.server.reads["guild"] == 5, "the void read, then one after the outage"


async def test_a_read_crossing_a_disconnect_never_lands(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A disconnect cancels our own read, and its epoch voids one that ends anyway."""
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    gate = _gate(world.server)
    audience.request_reconcile(world.guild)

    await asyncio.wait_for(gate.entered.wait(), 5)
    await audience.disconnected([world.guild])
    gate.set()
    await audience.settle()
    assert await _status(db_session_factory, clock) is None, "nothing published after it"


async def test_a_partial_member_scan_publishes_nothing_and_keeps_the_last_facts(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    world.server.members += [fake.rest_member(1000 + n, fake.CORE) for n in range(1000)]
    audience = world.sync(db_session_factory, clock, reader={"attempts": 2})
    await audience.tick([world.guild])
    await audience.settle()
    assert (await _fact(db_session_factory, clock, "2")).contained
    assert world.server.reads["members"] == 2, "1,008 members: two pages"

    async def second_page_down(request: httpx.Request) -> httpx.Response | None:
        return httpx.Response(503) if request.url.params["after"] != "0" else None

    world.server.hooks["members"] = second_page_down
    world.server.members = [m for m in world.server.members if m["user"]["id"] != "30"]
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await audience.settle()
    assert (await _fact(db_session_factory, clock, "2")).contained, "page one alone is not used"


async def test_a_member_holding_a_role_the_role_list_lacks_publishes_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """discord.py drops a role it has not cached from `Member.roles`; a role that grants
    viewing would then vanish and the room read closed. The raw ids are checked instead."""
    await _setup(db_session)
    clock, world = Clock(), World()
    world.server.channels[0]["permission_overwrites"].append(
        fake.rest_overwrite(50, allow=fake.VIEW_BIT)
    )
    world.server.members[6] = fake.rest_member(fake.OUTSIDER, 50)
    audience = world.sync(db_session_factory, clock)

    assert not await audience.reconcile(world.guild)
    assert await _status(db_session_factory, clock) is None

    world.server.roles[50] = 0
    assert await audience.reconcile(world.guild)
    assert (await _fact(db_session_factory, clock, "1")).contained, "role 50 lets them in"


async def test_the_owner_sees_every_room(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    world.server.owner_id = fake.OUTSIDER
    world.server.channels[1]["permission_overwrites"] = fake.rest_internal_only()
    audience = world.sync(db_session_factory, clock)
    assert await audience.reconcile(world.guild)
    assert (await _fact(db_session_factory, clock, "1")).contained
    assert (await _fact(db_session_factory, clock, "2")).contained


@pytest.mark.usefixtures("db_clean")
async def test_one_stuck_server_does_not_stop_the_others_renewing(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Server two's reads hang and its renewal's database step blocks. Server one keeps
    renewing and reconciling; server two lapses; no tick waits for either."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory() as session:
        await _setup(session)
        await _setup(session, guild_id=4001)
    clock, world = Clock(), World(fake.GUILD, 4001)
    audience = world.sync(factory, clock)
    await audience.tick(world.guilds)
    await audience.settle()
    assert (await _fact(factory, clock, "2", guild_id=4001)).contained

    stuck = _gate(world.servers[1], "guild")
    healthy = _gate(world.servers[0], "guild")
    healthy.set()
    real = store.renew_fresh_until
    deadlines = {}

    def timeout(delay):
        bound = asyncio.timeout(delay)
        if delay == audience._db_wait_s:
            deadlines[asyncio.current_task()] = bound
        return bound

    async def renew(session: AsyncSession, **kwargs: Any) -> bool:
        if kwargs["tenant_id"] == tenant_of(4001):
            deadlines[asyncio.current_task()].reschedule(asyncio.get_running_loop().time())
            await stuck.wait()
        return await real(session, **kwargs)

    monkeypatch.setattr(
        audience_sync, "asyncio", types.SimpleNamespace(**(vars(asyncio) | {"timeout": timeout}))
    )
    monkeypatch.setattr(store, "renew_fresh_until", renew)
    try:
        for _ in range(6):
            clock.now += timedelta(seconds=60)
            await asyncio.wait_for(audience.tick(world.guilds), 5)
        await asyncio.wait_for(healthy.entered.wait(), 5)
        await asyncio.wait_for(stuck.entered.wait(), 5)
        assert (await _fact(factory, clock, "2")).contained, "server one renewed throughout"
        assert world.servers[0].reads["guild"] == 2, "and got its 300 s reconcile"
        assert await _fact(factory, clock, "2", guild_id=4001) == UNKNOWN_FACTS, "two lapsed"
        assert not stuck.is_set(), "the healthy ticks completed before release of the stuck read"
        await asyncio.wait_for(audience.disconnected(world.guilds), 5)
    finally:
        stuck.set()
    assert all(slot.task is None for slot in audience._slots.values())  # pyright: ignore[reportPrivateUsage]


async def test_renewal_starts_at_once_and_a_tick_never_waits_for_a_read(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock, renew_every_s=3600)
    assert await audience.reconcile(world.guild)
    gate = _gate(world.server, "guild")
    audience.refresh(world.guild)  # a thread event: this read sticks
    clock.now += timedelta(seconds=120)

    idle = controlled_waits(monkeypatch, audience_sync)
    running = asyncio.create_task(audience.run(lambda: [world.guild]))
    try:
        await idle(3600)
        await asyncio.wait_for(gate.entered.wait(), 5)
        status = await _status(pooled, clock)
        assert status is not None and status.fresh_until == clock.now + timedelta(seconds=180)
        clock.now += timedelta(seconds=60)
        await asyncio.wait_for(audience.tick([world.guild]), 0.5)
        status = await _status(pooled, clock)
        assert status is not None and status.fresh_until == clock.now + timedelta(seconds=180)
        assert world.server.reads["guild"] == 2 and not gate.is_set(), "the read remains held"
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        try:
            await asyncio.wait_for(audience.disconnected([world.guild]), 5)
        finally:
            gate.set()


async def test_a_failed_publish_on_reconnect_recovers_at_the_next_tick(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()
    await audience.disconnected([world.guild])

    real = store.publish_facts
    monkeypatch.setattr(store, "publish_facts", AsyncMock(side_effect=SQLAlchemyError("down")))
    await audience.resumed([world.guild])
    await audience.settle()
    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS

    monkeypatch.setattr(store, "publish_facts", real)
    clock.now += timedelta(seconds=60)
    await audience.tick([world.guild])
    await audience.settle()
    assert await _fact(db_session_factory, clock, "1") == RoomFacts(False, False)


async def test_a_policy_set_or_changed_after_startup_is_picked_up_within_one_tick(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session, internal=(), team=())
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)

    async def tick() -> None:
        clock.now += timedelta(seconds=60)
        await audience.tick([world.guild])
        await audience.settle()

    await tick()
    assert world.server.reads["guild"] == 0, "no internal roles: no read"
    assert await _status(db_session_factory, clock) is None

    await set_access_policy(
        db_session,
        tenant_id=TENANT,
        policy=TenantAccessPolicy(internal_role_ids=ROLES, team_role_ids=(str(fake.CORE),)),
    )
    await db_session.commit()
    await tick()
    assert await _fact(db_session_factory, clock, "2") == RoomFacts(True, False), "set"

    # The friend role stops being internal: the friend now counts as an outsider.
    await set_access_policy(
        db_session, tenant_id=TENANT, policy=TenantAccessPolicy(internal_role_ids=(str(fake.CORE),))
    )
    await db_session.commit()
    await tick()
    assert (await _fact(db_session_factory, clock, "1")).contained, "the friend is an outsider"

    await set_access_policy(
        db_session, tenant_id=TENANT, policy=TenantAccessPolicy(internal_role_ids=())
    )
    await db_session.commit()
    await tick()
    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS, "retired"


async def test_losing_the_members_intent_marks_every_server_unknown(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    assert await world.sync(db_session_factory, clock).reconcile(world.guild)

    async with db_session_factory.begin() as session:
        await store.mark_all_unknown(session, now=clock.now)

    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS


async def test_the_policy_fence_is_held_from_the_roles_read_to_the_facts_written(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A policy write takes the same fence exclusively, so it cannot commit between the role
    lists the publisher read and the facts it writes from them. (The test connection is
    shared, so the order of the steps is checked, not the lock itself.)"""
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    steps: list[str] = []
    real_lock, real_load, real_publish = (
        audience_sync.lock_policy_writes_shared,
        audience_sync.load_access_policy,
        store.publish_facts,
    )

    async def lock(*args: Any, **kwargs: Any) -> None:
        steps.append("fence")
        await real_lock(*args, **kwargs)

    async def load(*args: Any, **kwargs: Any) -> TenantAccessPolicy:
        steps.append("roles")
        return await real_load(*args, **kwargs)

    async def publish(*args: Any, **kwargs: Any) -> int:
        steps.append("facts")
        return await real_publish(*args, **kwargs)

    monkeypatch.setattr(audience_sync, "lock_policy_writes_shared", lock)
    monkeypatch.setattr(audience_sync, "load_access_policy", load)
    monkeypatch.setattr(store, "publish_facts", publish)
    await audience.tick([world.guild])
    await audience.settle()
    assert steps[-3:] == ["fence", "roles", "facts"]


async def test_a_busy_fence_retires_the_facts_and_they_are_not_renewed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.session_fence_retry import FenceUnavailable

    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()
    assert await _fact(db_session_factory, clock, "2") == RoomFacts(True, False), "published"

    real = audience_sync.lock_policy_writes_shared
    busy = [True]

    async def lock(*args: Any, **kwargs: Any) -> None:
        if busy[0]:
            raise FenceUnavailable(0.0, "advisory")
        await real(*args, **kwargs)

    monkeypatch.setattr(audience_sync, "lock_policy_writes_shared", lock)
    assert await audience.reconcile(world.guild) is False
    assert await _fact(db_session_factory, clock, "2") == UNKNOWN_FACTS, "retired at once"
    assert TENANT not in audience._published  # pyright: ignore[reportPrivateUsage]

    busy[0] = False
    clock.now += timedelta(seconds=60)
    await audience.tick([world.guild])
    await audience.settle()
    assert await _fact(db_session_factory, clock, "2") == RoomFacts(True, False), "recomputed"


@pytest.mark.parametrize(
    ("changed", "room", "expected"),
    [
        (TenantAccessPolicy(internal_role_ids=(str(fake.CORE),)), "1", RoomFacts(True, False)),
        (
            TenantAccessPolicy(
                internal_role_ids=ROLES, team_role_ids=(str(fake.CORE),), team_room_ids=("2",)
            ),
            "2",
            RoomFacts(False, False, team_by_mark=True),
        ),
    ],
    ids=["roles", "team-room"],
)
async def test_role_lists_that_changed_before_the_publish_retire_the_facts(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    changed: TenantAccessPolicy,
    room: str,
    expected: RoomFacts,
) -> None:
    """A policy write lands after the roles were read and before the publish takes the
    fence: the facts computed from the old lists are never published. A team room set
    or cleared is such a write."""
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    real = audience_sync.lock_policy_writes_shared
    wrote = [False]

    async def lock(*args: Any, **kwargs: Any) -> None:
        if not wrote[0]:
            wrote[0] = True
            await set_access_policy(db_session, tenant_id=TENANT, policy=changed)
            await db_session.commit()
        await real(*args, **kwargs)

    monkeypatch.setattr(audience_sync, "lock_policy_writes_shared", lock)
    await audience.tick([world.guild])
    await audience.settle()
    assert wrote[0]
    assert await _fact(db_session_factory, clock, "2") == UNKNOWN_FACTS, "old lists never publish"
    clock.now += timedelta(seconds=60)
    await audience.tick([world.guild])
    await audience.settle()
    assert await _fact(db_session_factory, clock, room) == expected, "the new lists decide"


async def test_a_channel_type_the_rule_does_not_know_does_not_stop_the_facts(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    world.server.channels.append(
        {"id": "9", "type": 20, "name": "never logged", "permission_overwrites": []}
    )
    audience = world.sync(db_session_factory, clock)
    with capture_logs() as logs:
        assert await audience.reconcile(world.guild)

    assert await _fact(db_session_factory, clock, "1") == RoomFacts(False, False)
    assert await _fact(db_session_factory, clock, "9") == UNKNOWN_FACTS, "that room is unknown"
    assert "never logged" not in str(logs)


async def test_one_unreadable_policy_holds_back_no_other_servers_reconcile(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _setup(db_session)
    await _setup(db_session, guild_id=4001)
    clock, world = Clock(), World(fake.GUILD, 4001)
    audience = world.sync(db_session_factory, clock)
    real = audience_sync._policy_roles  # pyright: ignore[reportPrivateUsage]

    async def broken_for_one(session: AsyncSession, tenant_id: Any) -> Any:
        if tenant_id == TENANT:
            raise AccessPolicyUnreadable(tenant_id=tenant_id)
        return await real(session, tenant_id)

    monkeypatch.setattr(audience_sync, "_policy_roles", broken_for_one)
    with capture_logs() as logs:
        await audience.tick(world.guilds)
        await audience.settle()

    assert (await _fact(db_session_factory, clock, "2", guild_id=4001)).contained
    assert await _status(db_session_factory, clock) is None, "the unreadable one: nothing"
    failed = [e for e in logs if e["event"] == "discord.audience.policy_read_failed"]
    assert [e["tenant_id"] for e in failed] == [str(TENANT)]


def _gateway(guild_id: int = fake.GUILD) -> Any:
    """discord.py's own connection state and parsers, with one cached server and no
    cached members."""
    client = discord.Client(intents=discord.Intents(guilds=True, members=True))
    state = client._connection  # pyright: ignore[reportPrivateUsage]
    guild = discord.Guild(
        state=state,
        data=cast(
            "Any",
            {"id": str(guild_id), "name": "Sim", "owner_id": str(fake.OWNER), "roles": []},
        ),
    )
    state._add_guild(guild)  # pyright: ignore[reportPrivateUsage]
    return state


def _raw_member(user_id: int, *roles: int) -> dict[str, Any]:
    return {
        "guild_id": str(fake.GUILD),
        "user": {"id": str(user_id), "username": "someone", "discriminator": "0", "avatar": None},
        "roles": [str(r) for r in roles],
        "joined_at": "2026-04-01T00:00:00+00:00",
        "deaf": False,
        "mute": False,
        "flags": 0,
    }


def _raw_guild(owner_id: int) -> dict[str, Any]:
    return {"id": str(fake.GUILD), "name": "Sim", "owner_id": str(owner_id), "roles": []}


def _raw_role(role_id: int, permissions: int) -> dict[str, Any]:
    role = {"id": str(role_id), "name": "r", "permissions": str(permissions), "position": 1}
    return {"guild_id": str(fake.GUILD), "role": {**role, "color": 0, "hoist": False}}


def _raw_channel(server: fake.RestServer, index: int, **changes: Any) -> dict[str, Any]:
    return {**server.channels[index], "guild_id": str(fake.GUILD), "position": 0, **changes}


async def test_raw_gateway_events_withdraw_the_facts_even_for_a_member_not_in_the_cache(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """discord.py's real parsers, watched before they run. A member that is not cached
    dispatches no member update, yet gaining a role withdraws the facts (with in-place
    updates off, the path every fallback takes). An event that leaves every input of the
    last read as it was withdraws nothing."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock, in_place=False)
    state = _gateway()
    audience_sync.watch_gateway(
        state.parsers, lambda e, g, d: audience.gateway_event(e, g, d, world.guild)
    )
    await audience.tick([world.guild])
    await audience.settle()
    reads = world.server.reads["guild"]

    unchanged: list[tuple[str, dict[str, Any]]] = [
        ("GUILD_MEMBER_UPDATE", {**_raw_member(fake.OUTSIDER), "nick": "a new nickname"}),
        ("GUILD_ROLE_UPDATE", _raw_role(fake.CORE, fake.VIEW_BIT | fake.READ_BIT)),
        ("CHANNEL_UPDATE", _raw_channel(world.server, 0, topic="a new topic")),
        ("GUILD_UPDATE", _raw_guild(fake.OWNER)),
        ("CHANNEL_CREATE", {"id": "77", "type": 1, "recipients": []}),  # a DM: no room's
    ]
    with capture_logs() as quiet:
        for event, data in unchanged:
            state.parsers[event](data)
            await asyncio.wait_for(_writes_done(audience), 5)
            assert (await _fact(pooled, clock, "1")).known, event
    assert world.server.reads["guild"] == reads, "nothing moved, nothing read"
    assert not [e for e in quiet if e["event"] == "discord.audience.withdrawn"]

    changed: list[tuple[str, dict[str, Any]]] = [
        ("GUILD_MEMBER_UPDATE", _raw_member(fake.OUTSIDER, fake.FRIEND)),  # not cached
        ("GUILD_MEMBER_ADD", _raw_member(50)),
        ("GUILD_MEMBER_REMOVE", {"guild_id": str(fake.GUILD), "user": _raw_member(20)["user"]}),
        ("GUILD_ROLE_UPDATE", _raw_role(fake.FRIEND, fake.VIEW_BIT)),
        ("GUILD_ROLE_CREATE", _raw_role(60, 0)),
        ("GUILD_ROLE_DELETE", {"guild_id": str(fake.GUILD), "role_id": "60"}),
        (
            "CHANNEL_UPDATE",
            _raw_channel(world.server, 0, permission_overwrites=[]),
        ),
        ("CHANNEL_CREATE", _raw_channel(world.server, 1, id="8", name="new")),
        ("CHANNEL_DELETE", _raw_channel(world.server, 1)),  # one the last read has
        ("GUILD_UPDATE", _raw_guild(20)),
    ]

    with capture_logs() as logs:
        for event, data in changed:
            gate = _gate(world.server)
            state.parsers[event](data)
            await asyncio.wait_for(_writes_done(audience), 5)
            assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS
            gate.set()
            await audience.settle()
            assert (await _fact(pooled, clock, "1")).known, f"{event}: read again"
    # Each withdrawal says which server and which kind of event, and nothing more.
    assert [
        {k: v for k, v in e.items() if k != "log_level"}
        for e in logs
        if e["event"] == "discord.audience.withdrawn"
    ] == [
        {"event": "discord.audience.withdrawn", "guild_id": str(fake.GUILD), "cause": event}
        for event, _ in changed
    ]
    assert state._get_guild(fake.GUILD).get_member(fake.OUTSIDER) is not None, (  # pyright: ignore[reportPrivateUsage, reportOptionalMemberAccess]
        "the parser still ran"
    )

    def broken(_event: str, _guild_id: int, _data: object) -> None:
        raise RuntimeError("a broken watcher")

    other = _gateway()
    audience_sync.watch_gateway(other.parsers, broken)
    other.parsers["GUILD_MEMBER_UPDATE"](_raw_member(fake.OUTSIDER, fake.FRIEND))
    assert other._get_guild(fake.GUILD).get_member(fake.OUTSIDER) is not None, (  # pyright: ignore[reportPrivateUsage, reportOptionalMemberAccess]
        "a failing watcher never stops discord.py"
    )


# --- the bot's handlers -----------------------------------------------------------------


class _Recorder:
    """Stands in for AudienceSync or MemberSync on a bot stub and records each call."""

    _SYNC = frozenset({"schedule", "refresh", "request_reconcile", "gateway_event", "connected"})

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def __getattr__(self, name: str) -> Any:
        async def call(*args: Any) -> None:
            self.calls.append((name, args))

        def sync_call(*args: Any) -> None:
            self.calls.append((name, args))

        return sync_call if name in self._SYNC else call

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


def _bot_class() -> Any:
    from daimon.adapters.discord.bot import DaimonBot

    return DaimonBot


def _bot(
    *, allowed: bool = True, ready: bool = True, members_intent: bool = True
) -> types.SimpleNamespace:
    """The few attributes the audience handlers of DaimonBot read."""
    DaimonBot = _bot_class()
    guild = types.SimpleNamespace(id=1, members=[], channels=[], owner_id=7)
    bot = types.SimpleNamespace(
        intents=types.SimpleNamespace(members=members_intent),
        guilds=[guild],
        user=None,
        _allows_guild=MagicMock(return_value=allowed),
        _audience_sync=_Recorder(),
        _member_sync=_Recorder(),
        _audience_renewal=None,
        membership_resolver=MagicMock(),
        runtime=types.SimpleNamespace(sessionmaker=None),
        is_ready=lambda: ready,
        _spawn=asyncio.create_task,
        get_guild=MagicMock(return_value=guild),
        guild=guild,
    )
    bot._start_audience_renewal = types.MethodType(DaimonBot._start_audience_renewal, bot)
    bot._audience_event = types.MethodType(DaimonBot._audience_event, bot)
    return bot


@pytest.fixture(autouse=True)
def quiet_discord_side_effects(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("daimon.adapters.discord.bot.remember_guild_channels", MagicMock())
    monkeypatch.setattr("daimon.adapters.discord.bot.clear_webhook_backoff", MagicMock())
    monkeypatch.setattr("daimon.adapters.discord.bot.member_facts", MagicMock())
    monkeypatch.setattr("daimon.adapters.discord.bot.update_lifecycle", AsyncMock())


async def test_a_disconnect_keeps_the_renewal_loop_and_marks_every_server_unknown() -> None:
    DaimonBot = _bot_class()

    bot = _bot()
    bot._audience_renewal = asyncio.create_task(asyncio.Event().wait())
    renewal = bot._audience_renewal

    try:
        await asyncio.wait_for(DaimonBot.on_disconnect(bot), 5)
        assert not renewal.done() and not renewal.cancelling(), "the loop lives for the process"
        assert bot._audience_sync.calls == [("disconnected", ([bot.guild],))]
    finally:
        renewal.cancel()
        await asyncio.wait_for(asyncio.gather(renewal, return_exceptions=True), 5)


async def test_exactly_one_renewal_loop_runs_after_any_disconnect_and_resume_order() -> None:
    """A loop that was cancelled and is still cleaning up used to hide from the resume,
    which then started none. No disconnect cancels it now, so one loop always runs."""
    DaimonBot = _bot_class()

    bot = _bot()
    release, entered, cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()
    starts: list[int] = []

    async def run(_guilds: object) -> None:
        starts.append(1)
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()  # cleanup of a database step that has not ended yet
            raise

    bot._audience_sync.run = run
    existing = asyncio.all_tasks()
    bot._start_audience_renewal()
    original = bot._audience_renewal
    try:
        async with asyncio.timeout(5):
            await entered.wait()
            for _ in range(2):
                await DaimonBot.on_disconnect(bot)
                await DaimonBot.on_resumed(bot)
            await DaimonBot.on_disconnect(bot)
            assert not original.cancelling() and not cancelled.is_set()
            release.set()
            await DaimonBot.on_resumed(bot)
            loops = [
                task
                for task in asyncio.all_tasks() - existing
                if task.get_name() == "discord.audience_renewal" and not task.done()
            ]
            assert loops == [original]
            assert bot._audience_renewal is original and not original.cancelling()
            assert starts == [1]
    finally:
        release.set()
        owned = {
            task
            for task in asyncio.all_tasks() - existing
            if task.get_name() == "discord.audience_renewal"
        }
        owned.add(original)
        for task in owned:
            task.cancel()
        await asyncio.wait_for(asyncio.gather(*owned, return_exceptions=True), 5)


async def test_a_resume_restarts_the_renewal_first_and_reconciles_with_the_members_intent() -> None:
    DaimonBot = _bot_class()

    bot = _bot()
    renewed = asyncio.Event()

    async def run(_guilds: object) -> None:
        renewed.set()

    entered, finish = asyncio.Event(), asyncio.Event()

    async def stuck(_guilds: object) -> None:
        entered.set()
        await finish.wait()

    bot._audience_sync.run = run
    bot._audience_sync.resumed = stuck
    bot._audience_renewal = stopped = asyncio.create_task(asyncio.sleep(0))
    await asyncio.wait_for(stopped, 5)
    resuming = asyncio.create_task(DaimonBot.on_resumed(bot))
    try:
        async with asyncio.timeout(5):
            await entered.wait()
            await renewed.wait()
            assert bot._audience_renewal is not stopped
            assert not resuming.done(), "renewal runs even while the resume waits"
    finally:
        finish.set()
        await asyncio.wait_for(asyncio.gather(resuming, bot._audience_renewal), 5)

    bot = _bot()
    bot._audience_sync.run = run
    await asyncio.wait_for(DaimonBot.on_resumed(bot), 5)
    await asyncio.wait_for(bot._audience_renewal, 5)
    assert bot._audience_sync.calls == [("connected", ()), ("resumed", ([bot.guild],))]
    no_intent = _bot(members_intent=False)
    no_intent._audience_sync.run = run
    await asyncio.wait_for(DaimonBot.on_resumed(no_intent), 5)
    await asyncio.wait_for(no_intent._audience_renewal, 5)
    assert no_intent._audience_sync.calls == [("connected", ())], "no members intent, no read"


async def test_a_ready_marks_the_gateway_connected_and_renews_before_any_slower_step() -> None:
    DaimonBot = _bot_class()
    bot = _bot()
    bot.runtime = types.SimpleNamespace(
        settings=types.SimpleNamespace(
            environment=types.SimpleNamespace(name="test"),
            discord=types.SimpleNamespace(command_guild_ids=[]),
        ),
        sessionmaker=None,
    )
    bot._non_production = False
    renewing = asyncio.Event()

    async def run(_guilds: object) -> None:
        renewing.set()

    class Reached(Exception):
        pass

    async def retire_orphaned_turns() -> None:
        assert bot._audience_renewal is not None, "renewal was scheduled before slower work"
        await asyncio.wait_for(bot._audience_renewal, 5)
        assert renewing.is_set(), "the scheduled renewal ran"
        raise Reached

    bot._audience_sync.run = run
    bot._retire_orphaned_turns = retire_orphaned_turns
    with pytest.raises(Reached):
        await DaimonBot.on_ready(bot)
    assert bot._audience_sync.calls == [("connected", ())]


async def test_a_returning_server_reloads_and_an_unavailable_one_becomes_unknown() -> None:
    DaimonBot = _bot_class()

    bot = _bot()
    for each in (bot, _bot(ready=False), _bot(allowed=False), _bot(members_intent=False)):
        tasks = []

        def spawn(coro, owned=tasks):
            task = asyncio.create_task(coro)
            owned.append(task)
            return task

        each._spawn = spawn
        try:
            async with asyncio.timeout(5):
                await DaimonBot.on_guild_available(each, each.guild)
                await asyncio.gather(*tasks)
            if each is bot:
                assert len(tasks) == 1
                assert each._member_sync.calls == [("reload_all", ([each.guild],))]
            else:
                assert tasks == [] and each._member_sync.calls == []
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 5)

    await DaimonBot.on_guild_unavailable(bot, bot.guild)
    assert bot._audience_sync.calls == [("mark_unknown", (bot.guild,))]
    bot.membership_resolver.invalidate_guild.assert_called_once_with("1")


async def test_handlers_leave_withdrawal_to_the_raw_events_and_threads_only_refresh() -> None:
    """Role, member, channel and owner handlers still keep the member list, but never
    touch the room facts: the raw gateway event did that before they ran. Thread events
    only ask for a read."""
    DaimonBot = _bot_class()

    def member(bot: types.SimpleNamespace, role_count: int) -> Any:
        return types.SimpleNamespace(guild=bot.guild, id=5, roles=[object()] * role_count)

    def channel(bot: types.SimpleNamespace, **kw: Any) -> Any:
        base: dict[str, Any] = {"guild": bot.guild, "overwrites": {}, "name": "a", "type": 0}
        return types.SimpleNamespace(**{**base, **kw})

    def role(bot: types.SimpleNamespace, permissions: int = 0) -> Any:
        return types.SimpleNamespace(guild=bot.guild, members=[], permissions=permissions)

    bot = _bot()
    bot.runtime = types.SimpleNamespace(sessionmaker=MagicMock(return_value=AsyncMock()))
    new_owner = types.SimpleNamespace(**{**vars(bot.guild), "owner_id": 8})
    leaves = types.SimpleNamespace(guild_id=1, user=types.SimpleNamespace(id=5))
    for handler in [
        DaimonBot.on_guild_role_update(bot, role(bot, 0), role(bot, 8)),
        DaimonBot.on_guild_role_delete(bot, role(bot)),
        DaimonBot.on_member_join(bot, member(bot, 1)),
        DaimonBot.on_member_update(bot, member(bot, 1), member(bot, 2)),
        DaimonBot.on_raw_member_remove(bot, leaves),
        DaimonBot.on_guild_channel_update(bot, channel(bot), channel(bot, overwrites={1: 1})),
        DaimonBot.on_guild_update(bot, bot.guild, new_owner),
    ]:
        await handler
    assert bot._audience_sync.calls == []
    assert {"admins_changed", "joined", "left"} <= set(bot._member_sync.names())

    thread_update = types.SimpleNamespace(
        guild_id=1, parent_id=2, thread_id=3, data={"thread_metadata": {"archived": False}}
    )
    await DaimonBot.on_thread_create(bot, types.SimpleNamespace(guild=bot.guild))
    await DaimonBot.on_raw_thread_update(bot, thread_update)
    assert bot._audience_sync.calls == [("refresh", (bot.guild,)), ("refresh", (bot.guild,))]

    data = {"guild_id": "1"}
    bot._audience_event("GUILD_ROLE_CREATE", 1, data)
    assert bot._audience_sync.calls[-1] == (
        "gateway_event",
        ("GUILD_ROLE_CREATE", 1, data, bot.guild),
    )


async def test_a_built_bot_watches_the_raw_gateway_events() -> None:
    from daimon.testing.discord_builders import discord_runtime
    from daimon.testing.settings_mock import mock_settings

    runtime = discord_runtime(
        settings=mock_settings(), anthropic=AsyncMock(), sessionmaker=MagicMock()
    )
    bot = _bot_class()(runtime=runtime, intents=discord.Intents.default())
    bot._audience_sync = recorder = _Recorder()
    bot._allows_guild = MagicMock(return_value=True)
    data = {"guild_id": str(fake.GUILD), "role_id": "60"}
    bot._connection.parsers["GUILD_ROLE_DELETE"](data)  # pyright: ignore[reportPrivateUsage]
    assert recorder.calls == [("gateway_event", ("GUILD_ROLE_DELETE", fake.GUILD, data, None))]


async def test_events_of_a_server_the_bot_does_not_serve_are_ignored() -> None:
    DaimonBot = _bot_class()

    bot = _bot(allowed=False)
    guild = bot.guild
    bot._audience_event("CHANNEL_CREATE", 1, {"guild_id": "1"})
    await DaimonBot.on_thread_create(bot, types.SimpleNamespace(guild=guild))
    await DaimonBot.on_guild_unavailable(bot, guild)
    assert bot._audience_sync.calls == []


async def test_a_raw_event_on_the_bot_closes_and_rereads_the_real_facts(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A real AudienceSync behind the bot: an event closes a room's facts and a read
    publishes the change, and a disconnect withdraws them."""
    DaimonBot = _bot_class()

    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()
    bot = _bot()
    bot._audience_sync = audience
    bot.guilds = [world.guild]
    bot.get_guild = MagicMock(return_value=world.guild)
    _open_room_one(world.server)

    bot._audience_event("CHANNEL_UPDATE", fake.GUILD, _raw_channel(world.server, 0))
    await audience.settle()
    assert (await _fact(db_session_factory, clock, "1")).contained

    bot._audience_renewal = None
    await DaimonBot.on_disconnect(bot)
    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS


async def test_renewal_keeps_ticking_after_a_tick_fails() -> None:
    audience = AudienceSync(MagicMock(), renew_every_s=0)
    ticks: list[int] = []

    async def tick(_guilds: object) -> None:
        ticks.append(len(ticks))
        if len(ticks) == 1:
            raise AttributeError("a broken read")
        if len(ticks) == 3:
            raise asyncio.CancelledError

    audience.tick = tick  # type: ignore[method-assign]
    with pytest.raises(asyncio.CancelledError):
        await audience.run(lambda: [])

    assert ticks == [0, 1, 2], "the tick after a failure still runs; cancel still ends it"


async def test_nickname_events_during_every_read_after_a_real_change_never_starve_the_server(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """After a real role change the published facts are gone (in-place updates off), but
    the last read's inputs stay as the comparison: an event that states what they say
    crosses no read. Each read below gets one nickname-only member event and each
    publishes."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock, in_place=False)
    state = _gateway()
    audience_sync.watch_gateway(
        state.parsers, lambda e, g, d: audience.gateway_event(e, g, d, world.guild)
    )
    await audience.tick([world.guild])
    await audience.settle()
    assert (await _fact(pooled, clock, "1")).known

    gate = _gate(world.server)
    world.server.roles[fake.FRIEND] = fake.VIEW_BIT  # a real change, as Discord now has it
    state.parsers["GUILD_ROLE_UPDATE"](_raw_role(fake.FRIEND, fake.VIEW_BIT))
    for n in range(4):
        reading = asyncio.create_task(audience.reconcile(world.guild)) if n else None
        await asyncio.wait_for(gate.entered.wait(), 5)
        nick = {**_raw_member(fake.OUTSIDER), "nick": f"nickname {n}"}
        state.parsers["GUILD_MEMBER_UPDATE"](nick)
        gate.set()
        if reading is None:
            await audience.settle()
        else:
            assert await reading, f"read {n} published"
        assert (await _fact(pooled, clock, "1")).known, f"read {n} published"
        gate = _gate(world.server)
    assert world.server.reads["members"] == 5, "no read was crossed and read again"


async def test_a_real_change_during_a_read_prevents_its_publication(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """An event that differs from the basis and from what the read saw crosses the read."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    await audience.tick([world.guild])
    await audience.settle()
    state = _gateway()
    audience_sync.watch_gateway(
        state.parsers, lambda e, g, d: audience.gateway_event(e, g, d, world.guild)
    )

    gate = _gate(world.server)
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await asyncio.wait_for(gate.entered.wait(), 5)
    state.parsers["GUILD_MEMBER_UPDATE"](_raw_member(fake.OUTSIDER, fake.FRIEND))  # not read yet
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert [e["event"] for e in logs].count("discord.audience.read_crossed") == 1
    assert world.server.reads["guild"] == 3, "the crossed read, then one more"


async def test_an_event_that_states_what_the_read_saw_does_not_cross_it(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _gateway()
    audience_sync.watch_gateway(
        state.parsers, lambda e, g, d: audience.gateway_event(e, g, d, world.guild)
    )
    await audience.tick([world.guild])
    await audience.settle()

    world.server.roles[fake.FRIEND] = fake.VIEW_BIT
    gate = _gate(world.server)
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await asyncio.wait_for(gate.entered.wait(), 5)
    # The read already has the new bits; the event for them arrives after it began.
    state.parsers["GUILD_ROLE_UPDATE"](_raw_role(fake.FRIEND, fake.VIEW_BIT))
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    names = [e["event"] for e in logs]
    assert "discord.audience.read_crossed" not in names[: names.index("discord.audience.published")]


async def test_a_change_during_the_commit_leaves_the_facts_unknown_and_nothing_renews_them(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The last check comes before the commit. A change during it is withdrawn the moment
    the publisher releases its lock (one commit plus one withdrawal write is the window)
    and the facts are not renewed."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    await audience.tick([world.guild])
    await audience.settle()
    armed = [False]
    gates: list[ReadGate] = []
    crossing = asyncio.Event()
    real = store.publish_facts

    async def publish_then_arm(*args: Any, **kwargs: Any) -> Any:
        result = await real(*args, **kwargs)
        armed[0] = True
        return result

    def during_commit(_session: Any) -> None:
        if armed[0]:
            armed[0] = False
            monkeypatch.setattr(store, "publish_facts", real)  # only the first publish
            gates.append(_gate(world.server))  # the re-read the event asks for waits
            crossing.set()
            audience.schedule(world.guild)

    monkeypatch.setattr(store, "publish_facts", publish_then_arm)
    sa_event.listen(Session, "before_commit", during_commit)
    try:
        clock.now += timedelta(seconds=300)
        await audience.tick([world.guild])
        await asyncio.wait_for(crossing.wait(), 5)
        await asyncio.wait_for(gates[0].entered.wait(), 5)
        assert world.server.reads["members"] == 3, "the periodic read and its replacement"
        await asyncio.wait_for(_writes_done(audience), 5)
        assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS
        clock.now += timedelta(seconds=60)
        await audience.tick([world.guild])
        assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "no renewal extends them"
        assert gates, "the event came during the commit"
        gates[0].set()
        await audience.settle()
    finally:
        sa_event.remove(Session, "before_commit", during_commit)
    assert (await _fact(pooled, clock, "1")).known, "the re-read lands"


async def test_a_reconcile_asked_while_disconnected_reads_and_publishes_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await _setup(db_session)
    clock, world = Clock(), World()
    audience = world.sync(db_session_factory, clock)
    await audience.tick([world.guild])
    await audience.settle()
    reads = dict(world.server.reads)

    await audience.disconnected([world.guild])
    audience.request_reconcile(world.guild)  # a member reload that was still running
    audience.refresh(world.guild)
    audience.schedule(world.guild)
    assert not await audience.reconcile(world.guild)
    await audience.tick([world.guild])
    await audience.settle()
    assert world.server.reads == reads, "nothing was read"
    assert await _fact(db_session_factory, clock, "1") == UNKNOWN_FACTS

    audience.connected()
    assert await audience.reconcile(world.guild)
    assert world.server.reads["guild"] == reads["guild"] + 1


def _watched(audience: AudienceSync, world: World) -> Any:
    """discord.py's parsers with the publisher watching them, as in the bot."""
    state = _gateway()
    audience_sync.watch_gateway(
        state.parsers, lambda e, g, d: audience.gateway_event(e, g, d, world.guild)
    )
    return state


def _outcomes(logs: list[Any]) -> list[str]:
    return [
        str(e["event"])
        for e in logs
        if e["event"] in ("discord.audience.published", "discord.audience.read_crossed")
    ]


async def test_an_event_during_the_commit_that_states_the_basis_withdraws_a_read_that_differs(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A change was missed, so the read differs from the basis. An event that states the
    basis comes during the commit: it changes nothing against the basis and withdraws
    nothing by itself, so the publisher withdraws the facts and nothing renews them."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    old = list(world.server.channels[0]["permission_overwrites"])
    world.server.channels[0]["permission_overwrites"] = [
        *old,
        fake.rest_overwrite(fake.OUTSIDER, member=True, allow=fake.VIEW_BIT),
    ]  # missed by the gateway
    armed = [False]
    fired = [False]
    real = store.publish_facts

    async def publish_then_arm(*args: Any, **kwargs: Any) -> Any:
        result = await real(*args, **kwargs)
        armed[0] = True
        return result

    def during_commit(_session: Any) -> None:
        if armed[0]:
            armed[0] = False
            fired[0] = True
            monkeypatch.setattr(store, "publish_facts", real)  # only the first publish
            state.parsers["CHANNEL_UPDATE"](
                _raw_channel(world.server, 0, permission_overwrites=old, topic="a new topic")
            )  # equals the basis

    monkeypatch.setattr(store, "publish_facts", publish_then_arm)
    sa_event.listen(Session, "before_commit", during_commit)
    try:
        clock.now += timedelta(seconds=300)
        with capture_logs() as logs:
            await audience.tick([world.guild])
            await audience.settle()
        assert fired[0], "the event came during the commit"
        assert _outcomes(logs) == ["discord.audience.read_crossed"]
        assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS
        world.server.channels[0]["permission_overwrites"] = old  # the next read agrees
        gate = _gate(world.server)
        clock.now += timedelta(seconds=60)
        await audience.tick([world.guild])
        assert await _fact(pooled, clock, "1") == UNKNOWN_FACTS, "no renewal extends them"
        gate.set()
        await audience.settle()
    finally:
        sa_event.remove(Session, "before_commit", during_commit)


@pytest.mark.parametrize(
    ("in_place", "meanwhile"), [(False, UNKNOWN_FACTS), (True, RoomFacts(True, False))]
)
async def test_a_suppressed_event_still_constrains_the_read_that_is_running(
    pooled: async_sessionmaker[AsyncSession], in_place: bool, meanwhile: RoomFacts
) -> None:
    """A channel event grants the outsider a view; the next read still gets Discord's
    older overwrites. A topic-only event with the granted overwrites then equals the
    basis and changes nothing, but it says the read is stale: that read publishes nothing.
    Meanwhile room 1 is unknown, or closed in place."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock, in_place=in_place)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    old = list(world.server.channels[0]["permission_overwrites"])
    granted = [*old, fake.rest_overwrite(fake.OUTSIDER, member=True, allow=fake.VIEW_BIT)]

    gate = _gate(world.server)
    state.parsers["CHANNEL_UPDATE"](
        _raw_channel(world.server, 0, permission_overwrites=granted)
    )  # a real change; Discord's REST has not caught up
    await asyncio.wait_for(gate.entered.wait(), 5)
    state.parsers["CHANNEL_UPDATE"](
        _raw_channel(world.server, 0, permission_overwrites=granted, topic="a new topic")
    )
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert _outcomes(logs) == ["discord.audience.read_crossed"]
    assert await _fact(pooled, clock, "1") == meanwhile, "the stale read published nothing"

    world.server.channels[0]["permission_overwrites"] = granted
    assert await audience.reconcile(world.guild)
    assert (await _fact(pooled, clock, "1")).known
    assert (await _fact(pooled, clock, "1")).contained, "the grant shows in the facts"


async def test_an_event_that_states_the_basis_does_not_vouch_for_a_read_that_differs(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """A change was missed, so REST differs from the basis; an event then states the
    basis. The read and the event disagree, so the read publishes nothing."""
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    old = list(world.server.channels[0]["permission_overwrites"])
    world.server.channels[0]["permission_overwrites"] = [
        *old,
        fake.rest_overwrite(fake.OUTSIDER, member=True, allow=fake.VIEW_BIT),
    ]  # missed by the gateway

    gate = _gate(world.server)
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await asyncio.wait_for(gate.entered.wait(), 5)
    state.parsers["CHANNEL_UPDATE"](
        _raw_channel(world.server, 0, permission_overwrites=old, topic="a new topic")
    )  # equals the basis
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert _outcomes(logs) == ["discord.audience.read_crossed"]

    world.server.channels[0]["permission_overwrites"] = old
    assert await audience.reconcile(world.guild)


async def test_many_harmless_events_in_every_read_cannot_keep_a_server_without_a_basis_unknown(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    gate = _gate(world.server)
    await audience.tick([world.guild])  # no basis: nothing has been published
    await asyncio.wait_for(gate.entered.wait(), 5)
    for n in range(200):
        state.parsers["GUILD_MEMBER_UPDATE"]({**_raw_member(fake.OUTSIDER), "nick": f"nick {n}"})
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert _outcomes(logs)[0] == "discord.audience.published"
    assert "discord.audience.read_crossed" not in _outcomes(logs)
    assert (await _fact(pooled, clock, "1")).known
    assert audience._basis, "the first read set the basis"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    ("last_matches", "outcome"), [(True, "published"), (False, "read_crossed")]
)
async def test_only_the_last_event_per_entity_decides_whether_a_read_stands(
    pooled: async_sessionmaker[AsyncSession], last_matches: bool, outcome: str
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    gained, same = _raw_member(fake.OUTSIDER, fake.FRIEND), _raw_member(fake.OUTSIDER)

    gate = _gate(world.server)
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await asyncio.wait_for(gate.entered.wait(), 5)
    # The read saw the outsider with no role.
    for data in [gained, same] if last_matches else [same, gained]:
        state.parsers["GUILD_MEMBER_UPDATE"](data)
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert _outcomes(logs)[0] == f"discord.audience.{outcome}"


async def test_an_event_that_is_not_an_update_blocks_the_read_that_is_running(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()

    gate = _gate(world.server)
    clock.now += timedelta(seconds=300)
    await audience.tick([world.guild])
    await asyncio.wait_for(gate.entered.wait(), 5)
    state.parsers["GUILD_MEMBER_UPDATE"](_raw_member(fake.OUTSIDER))  # equals the read
    state.parsers["GUILD_MEMBER_ADD"](_raw_member(fake.OUTSIDER + 1))
    with capture_logs() as logs:
        gate.set()
        await audience.settle()
    assert _outcomes(logs)[0] == "discord.audience.read_crossed"


# --- the shadow measurement (`audience_shadow`) -------------------------------------------


_WRITES = ("publish_facts", "retire_facts", "mark_unknown", "renew_fresh_until", "close_rooms")


def _write(name: str, kwargs: dict[str, Any]) -> tuple[Any, ...]:
    """One store write without its session, comparable across runs."""
    facts = kwargs.get("rooms", {})
    rooms = sorted(
        (k, r.parent_id, r.facts.contained, r.facts.narrow, r.facts.team_by_mark, r.facts.known)
        for k, r in facts.items()
    )
    rest = sorted((k, v) for k, v in kwargs.items() if k != "rooms")
    return (name, tuple(rest), tuple(rooms))


async def _scripted(
    factory: async_sessionmaker[AsyncSession], *, shadow: bool
) -> tuple[list[Any], dict[str, int]]:
    """Every kind of audience event, before and during reads, a disconnect, renewals and a
    missed change. Returns the log lines and Discord's reads."""
    async with factory.begin() as session:
        for table in ("discord_channel_audience", "discord_audience_state"):
            await session.execute(text(f"DELETE FROM {table} WHERE tenant_id = :t"), {"t": TENANT})
    clock, world = Clock(), World()
    server = world.server
    audience = world.sync(factory, clock, shadow=shadow, in_place=False)
    state = _watched(audience, world)
    new = _raw_channel(server, 1, id="8", name="new")
    left = {"guild_id": str(fake.GUILD), "user": _raw_member(50)["user"]}
    steps: list[tuple[str, dict[str, Any], Callable[[fake.RestServer], object]]] = [
        ("GUILD_MEMBER_UPDATE", {**_raw_member(fake.OUTSIDER), "nick": "n"}, lambda s: None),
        (
            "GUILD_MEMBER_UPDATE",
            _raw_member(fake.OUTSIDER, fake.FRIEND),
            lambda s: s.members.__setitem__(6, fake.rest_member(fake.OUTSIDER, fake.FRIEND)),
        ),
        (
            "GUILD_ROLE_UPDATE",
            _raw_role(fake.FRIEND, fake.VIEW_BIT),
            lambda s: s.roles.update({fake.FRIEND: fake.VIEW_BIT}),
        ),
        (
            "CHANNEL_UPDATE",
            _raw_channel(server, 1, name="guest client"),
            lambda s: s.channels[1].update(name="guest client"),
        ),
        ("GUILD_MEMBER_ADD", _raw_member(50), lambda s: s.members.append(fake.rest_member(50))),
        ("GUILD_ROLE_CREATE", _raw_role(60, 0), lambda s: s.roles.update({60: 0})),
        (
            "GUILD_ROLE_DELETE",
            {"guild_id": str(fake.GUILD), "role_id": "60"},
            lambda s: s.roles.pop(60),
        ),
        ("CHANNEL_CREATE", new, lambda s: s.channels.append(dict(new))),
        ("CHANNEL_DELETE", new, lambda s: s.channels.pop()),
        ("GUILD_UPDATE", _raw_guild(20), lambda s: setattr(s, "owner_id", 20)),
        ("GUILD_MEMBER_REMOVE", left, lambda s: s.members.pop()),
    ]
    with capture_logs() as logs:
        await audience.tick([world.guild])
        await audience.settle()
        for event, data, change in steps:
            change(server)
            state.parsers[event](data)
            await audience.settle()
        for event, data in [
            ("GUILD_MEMBER_UPDATE", {**_raw_member(fake.OUTSIDER, fake.FRIEND), "nick": "m"}),
            ("GUILD_MEMBER_ADD", _raw_member(51)),  # never at Discord: it blocks the read
        ]:
            gate = _gate(server)
            clock.now += timedelta(seconds=300)
            await audience.tick([world.guild])
            await asyncio.wait_for(gate.entered.wait(), 5)
            state.parsers[event](data)
            gate.set()
            await audience.settle()
            server.hooks.clear()
        await audience.disconnected([world.guild])
        await audience.resumed([world.guild])
        await audience.settle()
        server.members[6] = fake.rest_member(fake.OUTSIDER)  # missed: no event for either
        _open_room_one(server)
        for seconds in (60, 300):
            clock.now += timedelta(seconds=seconds)
            await audience.tick([world.guild])
            await audience.settle()
        if audience._shadow is not None:  # pyright: ignore[reportPrivateUsage]
            await audience._shadow.settle()  # pyright: ignore[reportPrivateUsage]
    return logs, dict(server.reads)


async def test_with_in_place_off_the_shadow_changes_no_store_write_read_or_log_line(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same scripted events with the shadow on and off, in-place updates off: the same
    store writes in the same order, the same Discord reads, and the same log lines but the
    shadow's own."""
    writes: list[tuple[Any, ...]] = []
    for name in _WRITES:
        real = getattr(store, name)

        async def recording(*args: Any, _name: str = name, _real: Any = real, **kwargs: Any) -> Any:
            writes.append(_write(_name, kwargs))
            return await _real(*args, **kwargs)

        monkeypatch.setattr(store, name, recording)

    runs: list[tuple[list[tuple[Any, ...]], list[Any], dict[str, int]]] = []
    for shadow in (True, False):
        writes.clear()
        logs, reads = await _scripted(pooled, shadow=shadow)
        runs.append((list(writes), logs, reads))
    (on_writes, on_logs, on_reads), (off_writes, off_logs, off_reads) = runs

    def own(e: Any) -> bool:
        return str(e["event"]).startswith("discord.audience.shadow")

    assert len(on_writes) > 20 and on_writes == off_writes
    assert [e["event"] for e in on_logs if not own(e)] == [e["event"] for e in off_logs]
    assert on_reads == off_reads
    assert not [e for e in off_logs if own(e)]
    lines = [e for e in on_logs if e["event"] == "discord.audience.shadow_fold"]
    assert {kind for e in lines for kind in e["folded"]} == audience_sync.AUDIENCE_EVENTS
    assert [e["status"] for e in lines].count("lost") == 1, "the disconnect"
    # The missed change opens room 1 and its thread; room 2 is a client room already.
    assert [e["more_open"] for e in lines if e["status"] == "compared"][-1] == 2
    assert sum(e["more_open"] for e in lines) == 2 and all(e["unfoldable"] == {} for e in lines)
    assert "discord.audience.shadow_failed" not in [e["event"] for e in on_logs]


async def test_each_read_logs_how_the_folded_events_compare(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    shadow = audience._shadow  # pyright: ignore[reportPrivateUsage]
    assert shadow is not None
    state = _watched(audience, world)
    await audience.tick([world.guild])
    await audience.settle()
    await shadow.settle()

    _open_room_one(world.server)  # no event: the shadow is more open than the next read
    clock.now += timedelta(seconds=300)
    with capture_logs() as logs:
        await audience.tick([world.guild])
        await audience.settle()
        await shadow.settle()
    line = next(e for e in logs if e["event"] == "discord.audience.shadow_fold")
    assert (line["status"], line["events"], line["more_open"], line["equal"]) == (
        "compared",
        {},
        2,
        1,
    )
    warning = next(e for e in logs if e["event"] == "discord.audience.shadow_more_open")
    assert warning["log_level"] == "warning"
    assert warning["rooms"] == [
        {"room": "1", "facts": ["contained"]},
        {"room": "3", "facts": ["contained"]},
    ]

    world.server.members[6] = fake.rest_member(fake.OUTSIDER, fake.FRIEND)
    with capture_logs() as logs:
        state.parsers["GUILD_MEMBER_UPDATE"](_raw_member(fake.OUTSIDER, fake.FRIEND))
        await audience.settle()
        await shadow.settle()
    line = next(e for e in logs if e["event"] == "discord.audience.shadow_fold")
    assert line["folded"] == {"GUILD_MEMBER_UPDATE": 1}
    assert (line["more_open"], line["more_closed"], line["equal"]) == (0, 0, 3)
    assert (line["step2_fallback"], line["step2_closed"], line["step2_left_to_read"]) == (
        False,
        0,
        3,
    )
    assert set(line) == {
        "event",
        "log_level",
        "guild_id",
        "events",
        "ms",
        "skipped",
        "failures",
        "status",
        "lost",
        "folded",
        "unfoldable",
        "not_folded",
        "policy_changed",
        "rooms_compared",
        "more_open",
        "more_open_no_row",
        "more_closed",
        "equal",
        "threads_unmatched",
        "step2_fallback",
        "step2_closed",
        "step2_left_to_read",
        "step2_unsafe",
        "step2_exact",
        "computes",
    }, "counts, kinds and reasons only: no member, name or payload"


@pytest.mark.timeout(5)
async def test_settle_yields_to_a_finished_reconciles_removal(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A reconcile can be done while the callback that frees its slot is still queued."""
    world = World()
    audience = AudienceSync(db_session_factory, reader=None, clock=Clock(), debounce_s=0)
    audience.connected()
    before = asyncio.all_tasks()
    await audience.resumed([world.guild])
    (task,) = asyncio.all_tasks() - before
    while not task.done():
        await asyncio.sleep(0)
    await audience.settle()
