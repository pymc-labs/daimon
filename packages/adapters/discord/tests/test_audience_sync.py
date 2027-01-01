"""Room facts come from one REST reconcile per server and fail closed: unknown whenever a
change, an outage or a stuck read means they cannot be vouched for. Discord is a fake
(`audience_fakes.RestDiscord`); the clock is simulated and real waits are milliseconds."""

from __future__ import annotations

import asyncio
import threading
import types
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from daimon.adapters.discord import audience_sync
from daimon.adapters.discord.audience_fold import RoomRow, more_open_facts, rows_of
from daimon.adapters.discord.audience_shadow import ShadowReport
from daimon.adapters.discord.audience_sync import AudienceSync
from daimon.adapters.discord.member_sync import tenant_of
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import UNKNOWN_FACTS, RoomFacts
from daimon.core.channel_audience import settled_audience
from daimon.core.discord_rest import rooms_from_snapshot, snapshot_from_payloads
from daimon.core.stores import audience_facts as store
from daimon.core.stores.access_policy import AccessPolicyUnreadable
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.access_policy import seed_access_policy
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
from .shared_fakes import controlled_waits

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
    await seed_access_policy(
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


def _database_steps(
    monkeypatch: pytest.MonkeyPatch,
    factory: async_sessionmaker[AsyncSession],
    task_name: str,
    fail: Callable[[], BaseException | None],
    *,
    acknowledged: bool = False,
) -> None:
    """Make the transactions of one kind of task fail: before their commit, or, with
    `acknowledged`, after it, as when the answer to the commit is lost."""
    begin = factory.begin

    @asynccontextmanager
    async def failing():
        task = asyncio.current_task()
        error = fail() if task is not None and task.get_name() == task_name else None
        async with begin() as session:
            yield session
            if error is not None and not acknowledged:
                raise error
        if error is not None:
            raise error

    monkeypatch.setattr(factory, "begin", failing)


@pytest.mark.parametrize(
    "case,stored",
    [
        ("unavailable", None),
        ("missing_tenant", None),
        ("archived_tenant", None),
        ("no_internal_roles", (2, False)),
        ("commit_failed", (2, False)),
        ("commit_answer_lost", (3, False)),
        ("cancelled", (1, True)),
    ],
)
async def test_a_read_that_cannot_publish_leaves_no_newer_facts_standing(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    stored: tuple[int, bool] | None,
) -> None:
    """The stored set is the older one, or it is withdrawn. A commit whose answer was lost
    may have landed, so it is withdrawn too. A cancel comes from a disconnect, which does
    its own withdrawal."""
    guild_id = fake.GUILD + 1 if case == "missing_tenant" else fake.GUILD
    clock, world = Clock(), World(guild_id)
    audience = world.sync(pooled, clock)
    if stored is not None:
        assert await audience.reconcile(world.guild)
    if case == "unavailable":
        world.guild.unavailable = True
    elif case == "archived_tenant":
        await set_provision_status(pooled, tenant_id=TENANT, archive=True)
    elif case == "no_internal_roles":
        async with pooled.begin() as session:
            await seed_access_policy(session, tenant_id=TENANT, policy=TenantAccessPolicy())
    elif case != "missing_tenant":
        error = asyncio.CancelledError() if case == "cancelled" else SQLAlchemyError(case)
        _database_steps(
            monkeypatch,
            pooled,
            "discord.audience_reconcile",
            lambda: error,
            acknowledged=case == "commit_answer_lost",
        )
    assert await asyncio.wait_for(audience.reconcile(world.guild), 5) is False
    await asyncio.wait_for(_writes_done(audience), 5)
    status = await _status(pooled, clock, guild_id)
    assert (None if status is None else (status.generation, status.complete)) == stored


async def test_a_failed_unknown_mark_is_written_at_the_next_tick(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, world = Clock(), World()
    audience = world.sync(pooled, clock)
    assert await audience.reconcile(world.guild)
    failures = [SQLAlchemyError("down")]
    _database_steps(
        monkeypatch,
        pooled,
        "discord.audience_unknown",
        lambda: failures.pop() if failures else None,
    )
    await asyncio.wait_for(audience.mark_unknown(world.guild), 5)
    status = await _status(pooled, clock)
    assert not failures and status is not None and status.complete, "the mark did not land"

    clock.now += timedelta(seconds=60)
    await asyncio.wait_for(audience.tick([]), 5)
    await asyncio.wait_for(_writes_done(audience), 5)
    status = await _status(pooled, clock)
    assert status is not None and not status.complete


@pytest.mark.parametrize("family", ["raw", "closure"])
@pytest.mark.parametrize("failure", [asyncio.CancelledError, RuntimeError])
async def test_a_writer_that_dies_does_not_block_the_next_change(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    family: str,
    failure: type[BaseException],
) -> None:
    clock, world = Clock(), World()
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
    audience = world.sync(pooled, clock)
    state = _watched(audience, world)
    gate = await _held_read(audience, world)
    raw = family == "raw"
    writers = audience._raw_writers if raw else audience._closers
    failures = [failure("writer died")]
    _database_steps(
        monkeypatch,
        pooled,
        "discord.audience_raw_facts" if raw else "discord.audience_close",
        lambda: failures.pop() if failures else None,
    )

    def change() -> None:
        if raw:  # a nickname: the room rule does not see it, so nothing closes
            data = {**_raw_member(20, fake.FRIEND), "nick": "example"}
            state.parsers["GUILD_MEMBER_UPDATE"](data)
        else:
            _open_room_one(world.server)
            state.parsers["CHANNEL_UPDATE"](_raw_channel(world.server, 0))

    try:
        change()
        (task,) = writers.values()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        assert not failures and not writers, "the dead writer left its place"
        if raw:
            change()
            (task,) = writers.values()
            assert await asyncio.wait_for(task, 5) is None, "the next change gets its own writer"
        elif failure is RuntimeError:
            await asyncio.wait_for(_writes_done(audience), 5)
            assert await _fact(pooled, clock, "2") == UNKNOWN_FACTS, "the server is withdrawn"
    finally:
        gate.set()
        await asyncio.wait_for(audience.settle(), 5)
    assert await _fact(pooled, clock, "2") == RoomFacts(True, False)


async def test_facts_another_process_replaced_are_no_longer_renewed_but_read_again(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    clock, world = Clock(), World()
    old, new = world.sync(pooled, clock), world.sync(pooled, clock)
    for audience in (old, new):
        await audience.tick([world.guild])
        await audience.settle()
    clock.now += timedelta(seconds=60)
    await old.tick([world.guild])
    await old.settle()
    status = await _status(pooled, clock)
    assert status is not None and status.complete and status.generation == 3
    assert world.server.reads["guild"] == 3, "the refused renewal asked for a read"


async def test_a_refused_renewal_leaves_the_set_that_replaced_its_own(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A renewal that loses to a newer publish drops only the set it was renewing."""
    clock, world = Clock(), World()
    audience, newer = world.sync(pooled, clock), world.sync(pooled, clock)
    assert await audience.reconcile(world.guild)
    original = audience._published[TENANT]
    begin = pooled.begin
    entered, release = asyncio.Event(), asyncio.Event()

    @asynccontextmanager
    async def held():
        async with begin() as session:
            if asyncio.current_task() is not renewal:
                yield session
                return
            execute = session.execute

            async def execute_held(statement: Any, *args: Any, **kwargs: Any) -> Any:
                if str(statement).startswith("UPDATE discord_audience_state "):
                    entered.set()
                    await release.wait()
                return await execute(statement, *args, **kwargs)

            monkeypatch.setattr(session, "execute", execute_held)
            yield session

    monkeypatch.setattr(pooled, "begin", held)
    clock.now += timedelta(seconds=60)
    renewal = asyncio.create_task(audience._renew_one(TENANT, original))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert await newer.reconcile(world.guild)
        replacement = newer._published[TENANT]
        audience._published[TENANT] = replacement
    finally:
        release.set()
        await asyncio.wait_for(renewal, 5)
    assert audience._published.get(TENANT) is replacement, "only the refused set is dropped"
    status = await _status(pooled, clock)
    assert status is not None and status.complete and status.generation == 2
    await audience.tick([world.guild])
    await audience.settle()
    assert world.server.reads["guild"] == 2, "the newer set is current: nothing is read again"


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
    reader_clock = types.SimpleNamespace(now=0.0)

    async def pause(delay):
        assert delay == store.FACTS_WAIT_POLL_S, "the real reader reached its poll"
        reader_paused.set()
        await reader_released.wait()
        reader_clock.now += delay

    monkeypatch.setattr(store, "_pause", pause)
    monkeypatch.setattr(store, "_clock", lambda: reader_clock.now)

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
            await seed_access_policy(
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
        await seed_access_policy(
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

    await seed_access_policy(
        db_session,
        tenant_id=TENANT,
        policy=TenantAccessPolicy(internal_role_ids=ROLES, team_role_ids=(str(fake.CORE),)),
    )
    await db_session.commit()
    await tick()
    assert await _fact(db_session_factory, clock, "2") == RoomFacts(True, False), "set"

    # The friend role stops being internal: the friend now counts as an outsider.
    await seed_access_policy(
        db_session, tenant_id=TENANT, policy=TenantAccessPolicy(internal_role_ids=(str(fake.CORE),))
    )
    await db_session.commit()
    await tick()
    assert (await _fact(db_session_factory, clock, "1")).contained, "the friend is an outsider"

    await seed_access_policy(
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
            await seed_access_policy(db_session, tenant_id=TENANT, policy=changed)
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
    from daimon.adapters.discord.admission_events import AdmissionEvents, AdmissionInvalidations

    DaimonBot = _bot_class()
    guild = types.SimpleNamespace(id=1, members=[], channels=[], owner_id=7)
    bot = types.SimpleNamespace(
        intents=types.SimpleNamespace(members=members_intent),
        guilds=[guild],
        user=None,
        _allows_guild=MagicMock(return_value=allowed),
        _admission_events=AdmissionEvents(),
        _admission_invalidations=AdmissionInvalidations(),
        _invalidate_admission=AsyncMock(),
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

    event = "GUILD_MEMBER_UPDATE"
    payload = {"user": {"id": "42"}, "roles": []}
    assert bot._admission_events.is_material(event, 1, payload)
    assert not bot._admission_events.is_material(event, 1, payload)
    try:
        await asyncio.wait_for(DaimonBot.on_disconnect(bot), 5)
        assert bot._admission_events.is_material(event, 1, payload)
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
    bot._messages = types.SimpleNamespace(start_pass=lambda: None)
    bot._start_hold, bot._readies_before_scan = None, 0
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

    async def start_card_recovery() -> None:
        pass

    async def remember_served_channels() -> None:
        pass

    bot._audience_sync.run = run
    bot._remember_served_channels = remember_served_channels
    bot._start_room_write_card_recovery = start_card_recovery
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
    bot._invalidate_admission = AsyncMock()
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


async def test_admission_invalidation_retries_a_failed_write(monkeypatch):
    from daimon.adapters.discord import bot as bot_module

    invalidate = AsyncMock(side_effect=[RuntimeError("busy"), RuntimeError("busy"), None])
    pause = AsyncMock()
    monkeypatch.setattr(bot_module, "mark_material_change", invalidate)
    await bot_module.DaimonBot._invalidate_admission(_bot(), 1, pause=pause)
    assert invalidate.await_count == 3
    assert pause.await_count == 2


async def test_disconnect_limits_and_coalesces_admission_invalidations() -> None:
    DaimonBot = _bot_class()
    bot = _bot()
    bot.guilds = [types.SimpleNamespace(id=guild_id) for guild_id in range(12)]
    entered = asyncio.Queue()
    allow = asyncio.Event()
    seen = []
    second_disconnect = asyncio.Event()
    disconnects = 0
    active = 0
    peak = 0

    async def invalidate(guild_id):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        seen.append(guild_id)
        entered.put_nowait(guild_id)
        await allow.wait()
        active -= 1

    async def disconnected(guilds):
        nonlocal disconnects
        disconnects += 1
        if disconnects == 2:
            second_disconnect.set()

    bot._audience_sync.disconnected = disconnected
    bot._invalidate_admission = invalidate
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        tasks.create_task(DaimonBot.on_disconnect(bot))
        for _ in range(4):
            await entered.get()
        tasks.create_task(DaimonBot.on_disconnect(bot))
        await second_disconnect.wait()
        assert peak == 4
        allow.set()
    assert sorted(seen) == [0, 0, 1, 1, 2, 2, 3, 3, *range(4, 12)]
