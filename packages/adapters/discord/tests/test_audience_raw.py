# pyright: reportPrivateUsage=false
"""Discord's raw facts: written beside the room facts only while Spaces is Report only
or On, as a whole set with each publish and as single changes from each event
since. With it Off the sync writes and reads none of it. The tests use the fictional
Discord server from `test_audience_sync`."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Iterable
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.adapters.discord import audience_sync
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.stores import discord_raw_facts as raw_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.discord_raw_facts import (
    Channel,
    Member,
    Overwrite,
    RawFacts,
    StoredRawFacts,
    read_raw_facts,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import set_provision_status
from sqlalchemy import event as sa_event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from . import audience_fakes as fake
from . import test_audience_sync as sync

TENANT = sync.TENANT
UNTIL = "2026-05-02T00:00:00+00:00"
"""A time-out that ends a day after the simulated clock's start."""


async def _switch(factory: async_sessionmaker[AsyncSession], key: str, value: str) -> None:
    async with factory() as session, session.begin():
        await set_feature_value(
            session,
            tenant_id=TENANT,
            target=FeatureTarget("workspace"),
            key=key,
            value=value,
            set_by=None,
            surface="cli",
        )


@pytest.fixture
async def pooled(
    db_clean: None, db_committing_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    """The fictional workspace on pooled connections: the writers run in the background."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory() as session:
        await sync._setup(session)
    return factory


async def _published(
    pooled: async_sessionmaker[AsyncSession], **switches: str
) -> tuple[audience_sync.AudienceSync, sync.World, sync.Clock]:
    """One published read of the server, with `switches` set for the workspace. Member 20
    is timed out until `UNTIL`."""
    for key, value in switches.items():
        await _switch(pooled, key, value)
    clock, world = sync.Clock(), sync.World()
    world.server.members[5]["communication_disabled_until"] = UNTIL
    audience = world.sync(pooled, clock)
    await audience.tick([world.guild])  # tracks the server, so each event asks for a read
    await audience.settle()
    assert TENANT in audience._published
    return audience, world, clock


async def _raw(pooled: async_sessionmaker[AsyncSession]) -> StoredRawFacts | None:
    return await read_raw_facts(pooled, tenant_id=TENANT)


def _expected(server: fake.RestServer) -> RawFacts:
    """What the fictional server states, as raw facts."""

    def overwrites(raw: list[dict[str, Any]]) -> tuple[Overwrite, ...]:
        return _ordered(Overwrite(o["type"], o["id"], int(o["allow"]), int(o["deny"])) for o in raw)

    return RawFacts(
        guild_id=str(server.guild_id),
        owner_id=str(server.owner_id),
        roles={str(r): bits for r, bits in server.roles.items()},
        channels=(
            Channel(
                "1", 0, None, "planning", overwrites(server.channels[0]["permission_overwrites"])
            ),
            Channel("2", 0, None, "guest", overwrites(server.channels[1]["permission_overwrites"])),
            Channel("3", 12, "1", "thread"),
        ),
        members=tuple(
            Member(
                m["user"]["id"],
                tuple(m["roles"]),
                m["user"]["bot"],
                None
                if m["communication_disabled_until"] is None
                else datetime.fromisoformat(m["communication_disabled_until"]),
            )
            for m in server.members
        ),
    )


def _ordered(overwrites: Iterable[Overwrite]) -> tuple[Overwrite, ...]:
    return tuple(sorted(overwrites, key=lambda o: (o.target_type, o.target_id)))


def _sorted(facts: RawFacts) -> RawFacts:
    """`facts` with each channel's overwrites in one order, as the store reads them back."""
    return RawFacts(
        facts.guild_id,
        facts.owner_id,
        facts.roles,
        tuple(
            Channel(c.id, c.type, c.parent_id, c.name, _ordered(c.overwrites))
            for c in facts.channels
        ),
        facts.members,
    )


@pytest.mark.parametrize(
    ("key", "value"),
    [("spaces", "shadow"), ("spaces", "on")],
)
async def test_a_publish_writes_the_whole_set_for_its_own_generation(
    pooled: async_sessionmaker[AsyncSession], key: str, value: str
) -> None:
    _, world, clock = await _published(pooled, **{key: value})

    raw = await _raw(pooled)
    assert raw is not None
    assert _sorted(raw.facts) == _expected(world.server)
    assert raw.generation == raw.state_generation, "the generation the publish returned"
    assert raw.usable(clock.now)
    assert raw.snapshot(clock.now)["members"][5]["timed_out_until"] == UNTIL


async def test_with_both_switches_off_nothing_raw_is_read_written_or_queued(
    pooled: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Off is what the sync did before raw facts: no raw table is touched, no single change
    is queued and no writer runs, while the room facts are published and withdrawn as ever
    (the rest of `test_audience_sync` runs Off)."""
    statements: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        statements.append(statement)

    sa_event.listen(db_committing_engine.sync_engine, "before_cursor_execute", record)
    called: list[str] = []
    for name in (
        "replace_raw_facts",
        "put_members",
        "drop_members",
        "put_channels",
        "drop_channels",
        "put_roles",
        "drop_roles",
    ):

        async def refused(*_args: object, _name: str = name, **_kwargs: object) -> None:
            called.append(_name)

        monkeypatch.setattr(raw_store, name, refused)
    try:
        audience, world, clock = await _published(pooled)  # both Off, as by default
        for event, data in _events(world.server):
            audience.gateway_event(event, fake.GUILD, data, world.guild)
            assert not audience._raw_writers, event
        await audience.settle()
    finally:
        sa_event.remove(db_committing_engine.sync_engine, "before_cursor_execute", record)

    assert called == []
    assert not audience._raw and not audience._raw_due
    raw_tables = re.compile(r"discord_(guild|role|channel|overwrite|member)_facts")
    assert not [s for s in statements if raw_tables.search(s)]
    assert await _raw(pooled) is None
    assert (await sync._fact(pooled, clock, "1")).known, "the room facts were read again"


def _events(server: fake.RestServer) -> list[tuple[str, dict[str, Any]]]:
    """One of each audience event, with what Discord sends."""
    return [
        (
            "GUILD_MEMBER_ADD",
            {**sync._raw_member(50, fake.CORE), "communication_disabled_until": UNTIL},
        ),
        ("GUILD_MEMBER_UPDATE", sync._raw_member(fake.OUTSIDER, fake.FRIEND)),
        ("GUILD_MEMBER_REMOVE", {"guild_id": str(fake.GUILD), "user": {"id": "20"}}),
        ("GUILD_ROLE_CREATE", sync._raw_role(60, fake.VIEW_BIT)),
        ("GUILD_ROLE_UPDATE", sync._raw_role(fake.FRIEND, fake.VIEW_BIT)),
        ("GUILD_ROLE_DELETE", {"guild_id": str(fake.GUILD), "role_id": str(fake.CORE)}),
        ("CHANNEL_CREATE", sync._raw_channel(server, 1, id="8", name="new")),
        ("CHANNEL_UPDATE", sync._raw_channel(server, 0, permission_overwrites=[])),
        ("CHANNEL_DELETE", sync._raw_channel(server, 1)),
        ("GUILD_UPDATE", sync._raw_guild(20)),
    ]


def _member(raw: StoredRawFacts, user_id: object) -> Member | None:
    return next((m for m in raw.facts.members if m.id == str(user_id)), None)


def _channel(raw: StoredRawFacts, channel_id: str) -> Channel | None:
    return next((c for c in raw.facts.channels if c.id == channel_id), None)


def _check(raw: StoredRawFacts, before: StoredRawFacts, event: str) -> None:
    """What each event of `_events` changed in the raw facts, and nothing else moved."""
    core, friend = str(fake.CORE), str(fake.FRIEND)
    if event == "GUILD_MEMBER_ADD":
        assert _member(raw, 50) == Member("50", (core,), False, datetime.fromisoformat(UNTIL))
    elif event == "GUILD_MEMBER_UPDATE":
        assert _member(raw, fake.OUTSIDER) == Member(str(fake.OUTSIDER), (friend,))
    elif event == "GUILD_MEMBER_REMOVE":  # a person leaves
        assert _member(raw, 20) is None
        assert len(raw.facts.members) == len(before.facts.members) - 1
    elif event == "GUILD_ROLE_CREATE":
        assert raw.facts.roles["60"] == fake.VIEW_BIT
    elif event == "GUILD_ROLE_UPDATE":
        assert raw.facts.roles[friend] == fake.VIEW_BIT
    elif event == "GUILD_ROLE_DELETE":
        assert core not in raw.facts.roles
        assert all(core not in m.role_ids for m in raw.facts.members), "taken from every member"
        assert all(o.target_id != core for c in raw.facts.channels for o in c.overwrites)
    elif event == "CHANNEL_CREATE":
        created = _channel(raw, "8")
        assert created is not None and created.name == "new" and len(created.overwrites) == 4
    elif event == "CHANNEL_UPDATE":
        assert _channel(raw, "1") == Channel("1", 0, None, "planning")
    elif event == "CHANNEL_DELETE":
        assert _channel(raw, "2") is None
    else:  # GUILD_UPDATE: the store has no single write for the owner; the read replaces it
        assert raw.facts == before.facts


@pytest.mark.parametrize("index", range(10), ids=[e for e, _ in _events(fake.RestServer())])
async def test_each_event_is_one_single_change_to_the_raw_facts(
    pooled: async_sessionmaker[AsyncSession], index: int
) -> None:
    """Applied before the read the event asks for lands (held here), and only by the raw-facts
    writer: the event's own path never waits for the database."""
    audience, world, _ = await _published(pooled, spaces="shadow")
    before = await _raw(pooled)
    assert before is not None
    event, data = _events(world.server)[index]
    gate = sync._gate(world.server)

    audience.gateway_event(event, fake.GUILD, data, world.guild)
    writer = audience._raw_writers.get(TENANT)
    assert (writer is None) == (event == "GUILD_UPDATE")
    if writer is not None:
        await writer

    after = await _raw(pooled)
    assert after is not None
    assert after.generation == before.generation, "single changes keep the set's generation"
    _check(after, before, event)
    gate.set()
    await audience.settle()
    replaced = await _raw(pooled)
    assert replaced is not None and _sorted(replaced.facts) == _expected(world.server), (
        "the read the event asked for replaces the whole set"
    )


async def test_a_burst_of_changes_lands_in_order(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A person leaves and comes back with a new role: the store ends where Discord does."""
    audience, world, _ = await _published(pooled, spaces="on")
    gate = sync._gate(world.server)
    steps = sync._spy(monkeypatch, "publish_facts")
    burst = [
        ("GUILD_MEMBER_REMOVE", {"guild_id": str(fake.GUILD), "user": {"id": "20"}}),
        ("GUILD_MEMBER_ADD", sync._raw_member(20, fake.CORE)),
        ("GUILD_MEMBER_REMOVE", {"guild_id": str(fake.GUILD), "user": {"id": str(fake.OUTSIDER)}}),
    ]
    for event, data in burst:
        audience.gateway_event(event, fake.GUILD, data, world.guild)
    await audience._raw_writers[TENANT]

    raw = await _raw(pooled)
    assert raw is not None
    assert _member(raw, 20) == Member("20", (str(fake.CORE),))
    assert _member(raw, fake.OUTSIDER) is None
    assert steps == [], "no publish came between"
    gate.set()
    await audience.settle()


def _timeout(until: str) -> dict[str, Any]:
    """Member 20's update, timed out until `until`."""
    return {**sync._raw_member(20, fake.FRIEND), "communication_disabled_until": until}


async def test_a_change_applied_while_a_read_runs_outlives_that_reads_publish(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """Member 20's active time-out is extended while a read is held after fetching the
    older end. The writer commits the new end first; the publish's whole set states the old
    one, and the room rule cannot tell (timed out either way), so the read stands. The
    publish applies the change again on top of its set: the newest end stays."""
    audience, world, clock = await _published(pooled, spaces="shadow")
    later = "2026-05-03T00:00:00+00:00"
    entered = asyncio.Event()
    gate = sync._gate(world.server, entered=entered)
    audience.refresh(world.guild)  # a read starts and fetches the old end; held at members
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert world.server.reads["members"] == 2
        audience.gateway_event("GUILD_MEMBER_UPDATE", fake.GUILD, _timeout(later), world.guild)
        await asyncio.wait_for(audience._raw_writers[TENANT], 2)
        applied = await _raw(pooled)
        assert applied is not None
        assert _member(applied, 20) == Member(
            "20", (str(fake.FRIEND),), False, datetime.fromisoformat(later)
        )
    finally:
        with capture_logs() as logs:
            gate.set()
            await asyncio.wait_for(audience.settle(), 5)

    assert "discord.audience.published" in [e["event"] for e in logs], "the read stood"
    raw = await _raw(pooled)
    assert raw is not None and raw.generation > applied.generation, "a whole set was written"
    member = _member(raw, 20)
    assert member is not None and member.timed_out_until == datetime.fromisoformat(later)
    assert raw.usable(clock.now)


async def test_a_switch_turned_off_stops_the_writes_at_the_next_publish(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """The set already written stays, of an older generation, so it reads as stale."""
    audience, world, clock = await _published(pooled, spaces="shadow")
    await _switch(pooled, "spaces", "off")
    assert await audience.reconcile(world.guild)

    audience.gateway_event(
        "GUILD_MEMBER_REMOVE",
        fake.GUILD,
        {"guild_id": str(fake.GUILD), "user": {"id": "20"}},
        world.guild,
    )
    assert not audience._raw_writers
    raw = await _raw(pooled)
    assert raw is not None and not raw.usable(clock.now)
    await audience.settle()


async def test_an_unreadable_event_is_skipped_and_the_room_facts_still_withdraw(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    audience, world, clock = await _published(pooled, spaces="shadow")
    gate = sync._gate(world.server)
    with capture_logs() as logs:
        audience.gateway_event(
            "GUILD_MEMBER_UPDATE", fake.GUILD, {"guild_id": str(fake.GUILD)}, world.guild
        )
    assert not audience._raw_writers
    assert "discord.audience.raw_change_unreadable" in [e["event"] for e in logs]
    await sync._writes_done(audience)
    assert not (await sync._fact(pooled, clock, "1")).known
    gate.set()
    await audience.settle()


@pytest.mark.parametrize("mark_fails", [False, True], ids=["marked-stale", "mark-fails"])
async def test_a_lost_single_change_leaves_no_trusted_raw_facts_until_a_whole_set(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, mark_fails: bool
) -> None:
    """A time-out extension the room rule does not see is lost: the room facts stay and are
    renewed, but the raw facts read as stale from then on, renewal does not bring them
    back, and the read the loss asks for does. When even the mark fails, the server is
    withdrawn instead."""
    audience, world, clock = await _published(pooled, spaces="shadow")
    entered = asyncio.Event()
    gate = sync._gate(world.server, entered=entered)

    async def fails(*_args: Any, **_kwargs: Any) -> None:
        raise TimeoutError

    monkeypatch.setattr(raw_store, "put_members", fails)
    if mark_fails:
        monkeypatch.setattr(raw_store, "stale_raw_facts", fails)
    reads = world.server.reads["members"]
    audience.gateway_event(
        "GUILD_MEMBER_UPDATE", fake.GUILD, _timeout("2026-05-03T00:00:00+00:00"), world.guild
    )
    try:
        await asyncio.wait_for(audience._raw_writers[TENANT], 2)
        assert TENANT not in audience._raw
        await asyncio.wait_for(entered.wait(), 2)
        assert world.server.reads["members"] == reads + 1, "a read was asked for"

        await asyncio.wait_for(sync._writes_done(audience), 5)
        raw = await _raw(pooled)
        assert raw is not None and not raw.usable(clock.now), "behind, so not trusted"
        if mark_fails:
            assert not (await sync._fact(pooled, clock, "1")).known, "the server was withdrawn"
            assert TENANT not in audience._published, "nothing renews it"
        else:
            assert (await sync._fact(pooled, clock, "1")).known, "the room facts stand"
            await audience._renew({TENANT: world.guild})
            raw = await _raw(pooled)
            assert raw is not None and not raw.usable(clock.now), "renewal does not restore trust"
        audience.gateway_event("GUILD_ROLE_CREATE", fake.GUILD, sync._raw_role(60, 0), world.guild)
        assert not audience._raw_writers, "single changes stop"

    finally:
        monkeypatch.undo()
        gate.set()
        await asyncio.wait_for(audience.settle(), 5)
    assert TENANT in audience._raw, "the whole set was written again"
    raw = await _raw(pooled)
    assert raw is not None and raw.usable(clock.now)


@pytest.fixture
def retry_pauses(monkeypatch: pytest.MonkeyPatch) -> asyncio.Queue[tuple[float, asyncio.Event]]:
    pauses: asyncio.Queue[tuple[float, asyncio.Event]] = asyncio.Queue()

    async def sleep(delay: float) -> None:
        resume = asyncio.Event()
        pauses.put_nowait((delay, resume))
        await resume.wait()

    monkeypatch.setattr(
        audience_sync, "asyncio", SimpleNamespace(**(vars(asyncio) | {"sleep": sleep}))
    )
    return pauses


@pytest.mark.parametrize("during_pause", ["quiet", "change", "raw-only", "aged", "disconnect"])
async def test_a_stalled_switch_read_publishes_rooms_then_retries(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retry_pauses: asyncio.Queue[tuple[float, asyncio.Event]],
    during_pause: str,
) -> None:
    entered = asyncio.Event()
    switch_deadline = asyncio.timeout(None)
    timers = iter((switch_deadline,))
    wait = 2.0
    reads = 0

    def timeout(budget: float | None) -> asyncio.Timeout:
        return next(timers, asyncio.timeout(budget)) if budget == wait else asyncio.timeout(budget)

    async def read_switch(*_args: Any) -> bool:
        nonlocal reads
        reads += 1
        if reads == 1:
            entered.set()
            await asyncio.Event().wait()
        return True

    monkeypatch.setattr(audience_sync, "raw_facts_wanted", read_switch)
    monkeypatch.setattr(audience_sync.asyncio, "timeout", timeout)
    clock, world = sync.Clock(), sync.World()
    if during_pause == "raw-only":
        world.server.members[5]["communication_disabled_until"] = UNTIL
    audience = world.sync(pooled, clock, switch_wait_s=wait)
    with capture_logs() as logs:
        await audience.tick([world.guild])
        try:
            await asyncio.wait_for(entered.wait(), 2)
            switch_deadline.reschedule(asyncio.get_running_loop().time())
            delay, resume = await asyncio.wait_for(retry_pauses.get(), 2)
            assert 0 < delay < 10
            assert switch_deadline.expired()
            assert (await sync._fact(pooled, clock, "1")).known
            assert await _raw(pooled) is None

            if during_pause == "disconnect":
                await audience.disconnected([world.guild])
            elif during_pause in ("change", "raw-only"):
                later = "2026-05-03T00:00:00+00:00"
                world.server.members[5]["communication_disabled_until"] = later
                audience.gateway_event(
                    "GUILD_MEMBER_UPDATE", fake.GUILD, _timeout(later), world.guild
                )
            elif during_pause == "aged":
                clock.now += timedelta(seconds=audience_sync.RECONCILE_EVERY_S)
            if during_pause != "change":
                resume.set()
            await asyncio.wait_for(audience.settle(), 2)
            raw = await _raw(pooled)
            if during_pause == "disconnect":
                assert raw is None and reads == 1
                assert not (await sync._fact(pooled, clock, "1")).known
            else:
                assert raw is not None and raw.usable(clock.now)
                assert reads == 2
                assert _sorted(raw.facts) == _expected(world.server)
                assert world.server.reads["members"] == (1 if during_pause == "quiet" else 2)
        finally:
            await audience.disconnected([world.guild])

    events = [entry["event"] for entry in logs]
    assert [e["log_level"] for e in logs if e["event"] == "discord.audience.switch_unread"] == [
        "info"
    ], "one slow read is looked at again before it is a warning"
    assert events.count("discord.audience.switch_recovered") == (during_pause != "disconnect")
    assert [
        entry["raw_facts"] for entry in logs if entry["event"] == "discord.audience.published"
    ] == ([False] if during_pause == "disconnect" else [False, True])


async def test_unread_switch_retries_back_off_to_the_normal_reconcile_interval(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retry_pauses: asyncio.Queue[tuple[float, asyncio.Event]],
) -> None:
    reads = 0

    async def unread(*_args: Any) -> bool:
        nonlocal reads
        reads += 1
        raise TimeoutError

    monkeypatch.setattr(audience_sync, "raw_facts_wanted", unread)
    world = sync.World()
    audience = world.sync(pooled, sync.Clock(), reconcile_every_s=10)
    publishes = sync._spy(monkeypatch, "publish_facts")
    delays: list[float] = []
    with capture_logs() as logs:
        await audience.tick([world.guild])
        try:
            for attempt in range(5):
                delay, resume = await asyncio.wait_for(retry_pauses.get(), 2)
                assert reads == attempt + 1
                assert len(publishes) == world.server.reads["members"] == 1
                delays.append(delay)
                resume.set()
            assert 0 < delays[0] < delays[1] < delays[2] <= delays[3] == delays[4] == 10
        finally:
            await audience.disconnected([world.guild])
    levels = [e["log_level"] for e in logs if e["event"] == "discord.audience.switch_unread"]
    assert levels[:5] == ["info", *["warning"] * 4], "a read that keeps failing is a warning"


@pytest.mark.parametrize("failure", ["write", "replay"])
async def test_switch_recovery_waits_for_a_successful_raw_publish(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retry_pauses: asyncio.Queue[tuple[float, asyncio.Event]],
    failure: str,
) -> None:
    world, clock = sync.World(), sync.Clock()
    audience = world.sync(pooled, clock)
    reads = 0

    async def read_switch(*_args: Any) -> bool:
        nonlocal reads
        reads += 1
        if reads == 1:
            raise TimeoutError
        return True

    real_replace = raw_store.replace_raw_facts
    real_replay = audience._raw_replay

    async def replace(*args: Any, **kwargs: Any) -> None:
        if failure == "write" and reads == 2:
            raise TimeoutError
        await real_replace(*args, **kwargs)

    def replay(tenant_id: Any) -> Any:
        if failure == "replay" and reads == 2:
            return None
        return real_replay(tenant_id)

    monkeypatch.setattr(audience_sync, "raw_facts_wanted", read_switch)
    monkeypatch.setattr(raw_store, "replace_raw_facts", replace)
    monkeypatch.setattr(audience, "_raw_replay", replay)

    with capture_logs() as logs:
        assert await audience.reconcile(world.guild)
        try:
            _, resume = await asyncio.wait_for(retry_pauses.get(), 2)
            resume.set()
            task = audience._slots[TENANT].task
            assert task is not None
            await asyncio.wait_for(task, 2)
            assert not any(e["event"] == "discord.audience.switch_recovered" for e in logs)
            assert await _raw(pooled) is None

            _, resume = await asyncio.wait_for(retry_pauses.get(), 2)
            resume.set()
            await asyncio.wait_for(audience.settle(), 2)
            raw = await _raw(pooled)
            assert raw is not None and raw.usable(clock.now)
        finally:
            await audience.disconnected([world.guild])

    recovery = [i for i, e in enumerate(logs) if e["event"] == "discord.audience.switch_recovered"]
    raw_publish = [i for i, e in enumerate(logs) if e.get("raw_facts") is True]
    assert len(recovery) == len(raw_publish) == 1
    assert raw_publish[0] < recovery[0]


@pytest.mark.parametrize("pause", ["debounce", "switch"])
async def test_reconcile_waiter_sees_no_publish_when_a_disconnect_cancels_the_pause(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retry_pauses: asyncio.Queue[tuple[float, asyncio.Event]],
    pause: str,
) -> None:
    world = sync.World()
    audience = world.sync(pooled, sync.Clock(), debounce_s=1)
    if pause == "switch":

        async def unread(*_args: Any) -> bool:
            raise TimeoutError

        monkeypatch.setattr(audience_sync, "raw_facts_wanted", unread)
    assert await audience.reconcile(world.guild)
    if pause == "debounce":
        audience.refresh(world.guild)
    await asyncio.wait_for(retry_pauses.get(), 2)

    started = asyncio.Event()

    async def wait_for_publish() -> bool:
        started.set()
        return await audience.reconcile(world.guild)

    waiter = asyncio.create_task(wait_for_publish())
    await started.wait()
    await audience.disconnected([world.guild])
    assert not await waiter


@pytest.mark.parametrize("inactive", ["missing", "archived", "no-roles", "roles-removed"])
async def test_an_inactive_workspace_does_not_keep_retrying_its_switch(
    pooled: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    retry_pauses: asyncio.Queue[tuple[float, asyncio.Event]],
    inactive: str,
) -> None:
    world = sync.World(fake.GUILD + 1 if inactive == "missing" else fake.GUILD)
    audience = world.sync(pooled, sync.Clock())

    async def unread(_tenant_id: Any, *, again: bool) -> None:
        return None

    monkeypatch.setattr(audience, "_raw_wanted", unread)
    if inactive == "archived":
        await set_provision_status(pooled, tenant_id=TENANT, archive=True)
    if inactive == "roles-removed":
        assert await audience.reconcile(world.guild)
        await asyncio.wait_for(retry_pauses.get(), 2)
    if inactive in ("no-roles", "roles-removed"):
        async with pooled.begin() as session:
            await set_access_policy(session, tenant_id=TENANT, policy=TenantAccessPolicy())

    try:
        if inactive == "roles-removed":
            await audience.tick([world.guild])
        else:
            assert not await audience.reconcile(world.guild)
        slot = next(iter(audience._slots.values()))
        assert slot.switch_retry_s is None
        await asyncio.wait_for(audience.settle(), 2)
        assert world.server.reads["members"] == 1
        assert retry_pauses.empty()
    finally:
        await audience.disconnected([world.guild])


async def test_an_off_workspace_reads_the_switch_once(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    reads = 0
    real = audience_sync.raw_facts_wanted

    async def count(*args: Any) -> bool:
        nonlocal reads
        reads += 1
        return await real(*args)

    monkeypatch.setattr(audience_sync, "raw_facts_wanted", count)
    _, world, _ = await _published(pooled)

    assert reads == world.server.reads["members"] == 1
    assert await _raw(pooled) is None
