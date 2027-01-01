"""The admission reader asks Discord only about its own tenant's server."""

from __future__ import annotations

import asyncio
import os
import sys
from collections import defaultdict
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from types import SimpleNamespace

import httpx
import pytest
from daimon.core import discord_admission
from daimon.core._models import HubOAuthKv
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceRefused,
    SignedEvidence,
    confirm_signed_evidence,
    signed_evidence_in,
)
from daimon.core.stores import discord_admission_kv
from daimon.core.stores.discord_admission_kv import COLLECTION, ROW_CODEC, mark_material_change
from daimon.testing.settings_mock import bare_settings
from sqlalchemy import event, select
from structlog.testing import capture_logs

from packages.adapters.discord.tests.audience_fakes import rest_member

from .discord_admission import DiscordAPI, scan_failures
from .stores.test_discord_raw_facts import FACTS, GUILD
from .test_config import _personal_registration_settings
from .test_signed_evidence import (
    ASKER,
    GENERAL,
    OPERATION,
    SMALL,
    TEAM,
    THREAD,
    _install,
    _publication,
)
from .test_signed_evidence import _channel as amend_channel


async def test_live_discord_reads_only_the_tenants_server_with_a_token(
    monkeypatch, committing_sessionmaker
):
    settings = _personal_registration_settings([])
    unconfigured = DiscordAdmission(_personal_registration_settings([]), committing_sessionmaker)
    discord = DiscordAPI(monkeypatch, settings, FACTS, committing_sessionmaker)
    other = derive_tenant_uuid(platform="discord", workspace_id="4001")
    ready_by = asyncio.get_running_loop().time() + 5
    assert await discord.reader.read(tenant_id=other, guild_id=GUILD, ready_by=ready_by) == "denied"
    with capture_logs() as logs:
        assert await discord.observe(reader=unconfigured) == "unavailable"
    assert scan_failures(logs) == [("unavailable", "no_bot_token")]
    assert discord.bot_reads == 0


async def test_live_discord_nonproduction_reads_only_its_configured_servers(
    monkeypatch, committing_sessionmaker
):
    settings = _personal_registration_settings([])
    discord = DiscordAPI(monkeypatch, settings, FACTS, committing_sessionmaker)
    settings.environment.name = "staging"
    settings.discord.command_guild_ids = [4001]
    with capture_logs() as logs:
        assert await discord.observe() == "denied"
    assert scan_failures(logs) == [("denied", "server_not_allowed")]
    assert discord.bot_reads == 0
    settings.discord.command_guild_ids.append(int(GUILD))
    assert await discord.observe() != "denied"
    assert discord.bot_reads == 1


@pytest.fixture
def shared_discord(monkeypatch, committing_sessionmaker):
    settings = _personal_registration_settings([])
    discord = DiscordAPI(monkeypatch, settings, _publication(), committing_sessionmaker)
    now = datetime(2026, 1, 1, tzinfo=UTC)
    sends = defaultdict(list)

    async def db_now(session):
        return now

    monkeypatch.setattr(discord_admission_kv, "database_now", db_now)

    def advance(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)

    def readers():
        reader = DiscordAdmission(settings, committing_sessionmaker, db_now=db_now)
        reader._reader._retry_backoff_s = 0
        return reader

    async def limit(request):
        path = request.url.path
        if path.endswith("/channels"):
            count, window = 10, 60
        elif path.endswith("/members") and request.url.params.get("limit") == "1000":
            count, window = 10, 10
        elif "/members/" in path:
            count, window = 5, 1
            path = path.rsplit("/", 1)[0] + "/{user_id}"
        else:
            return None
        recent = [at for at in sends[path] if (now - at).total_seconds() < window]
        sends[path].append(now)
        if len(recent) >= count:
            retry_after = window - (now - recent[0]).total_seconds()
            return httpx.Response(429, headers={"Retry-After": str(retry_after)})
        return None

    discord.before = limit
    return discord, readers, advance, sends


@pytest.mark.parametrize(
    ("times", "expected_sends"),
    [([0] * 6, 2), ([0, 21, 42, 43, 44, 45], 6)],
)
async def test_shared_discord_freshness(shared_discord, times, expected_sends):
    discord, readers, advance, sends = shared_discord
    first, second = readers(), readers()
    previous = 0
    for index, at in enumerate(times):
        advance(at - previous)
        previous = at
        result = await discord.observe(reader=(first, second)[index % 2])
        assert isinstance(result, LiveGuild)
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == expected_sends


async def test_shared_discord_coalesces_a_hundred_reads(shared_discord):
    discord, readers, _, sends = shared_discord
    reader = readers()
    results = await asyncio.gather(*(discord.observe(reader=reader) for _ in range(100)))
    assert all(isinstance(result, LiveGuild) for result in results)
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == 2


@pytest.mark.parametrize("new_parent", [False, True])
async def test_shared_discord_waits_for_another_readers_claim(
    shared_discord, monkeypatch, new_parent
):
    discord, readers, _, sends = shared_discord
    first, second = readers(), readers()
    if new_parent:
        parent = discord.channel(SMALL)
        discord.server.channels.remove(parent)
        assert isinstance(await discord.observe(reader=first), LiveGuild)
        discord.server.channels.append(parent)

    async def read(reader):
        if not new_parent:
            return await discord.observe(reader=reader)
        return await _read_room(reader, None, parent_id=SMALL)

    entered, finish, polling, check = (asyncio.Event() for _ in range(4))

    async def hold(request):
        entered.set()
        await finish.wait()

    async def poll(delay):
        assert delay == 0.25
        polling.set()
        await check.wait()

    monkeypatch.setattr(discord_admission, "sleep", poll)
    discord.server.hooks["members"] = hold
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        claimed = tasks.create_task(read(first))
        await entered.wait()
        waiting = tasks.create_task(read(second))
        await polling.wait()
        finish.set()
        assert isinstance(await claimed, LiveGuild)
        check.set()
        assert isinstance(await waiting, LiveGuild)
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == (4 if new_parent else 2)
    assert not discord.thread_reads


async def _read_room(reader, thread_id=THREAD, *, parent_id=GENERAL):
    return await reader.read_for_room(
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id=GUILD),
        guild_id=GUILD,
        parent_id=parent_id,
        thread_id=thread_id,
        ready_by=asyncio.get_running_loop().time() + 5,
    )


async def _live_evidence(room, live):
    async with room.snapshot() as session:
        return await signed_evidence_in(session, caller=room.caller, operation=OPERATION, live=live)


async def _stored_admission(sessions):
    async with sessions() as session:
        query = select(HubOAuthKv.value).where(HubOAuthKv.collection == COLLECTION)
        return (await session.execute(query)).scalar_one()


@pytest.mark.parametrize(("archived", "thread_type"), [(False, 11), (True, 11), (True, 10)])
async def test_direct_thread_lookup_is_request_local(
    shared_discord, committing_sessionmaker, archived, thread_type
):
    discord, readers, advance, sends = shared_discord
    raw = _publication()
    if thread_type == 10:
        raw = amend_channel(amend_channel(raw, GENERAL, type=5), THREAD, type=10)
        discord.load(raw)
    room = await _install(committing_sessionmaker, 0, raw)
    reader = readers()
    thread = discord.server.threads.pop()
    initial = await discord.observe(reader=reader)
    assert isinstance(initial, LiveGuild)
    assert await _live_evidence(room, initial) == EvidenceRefused("not_public")
    stored = await _stored_admission(committing_sessionmaker)
    advance(2)

    if archived:

        async def answer(request):
            assert request.url.path == f"/api/v10/channels/{THREAD}"
            return httpx.Response(
                200,
                json=thread
                | {
                    "guild_id": GUILD,
                    "thread_metadata": {"archived": True},
                },
            )

        discord.before = answer
    else:
        discord.server.threads.append(thread)

    for count in (1, 2):
        result = await _read_room(reader)
        assert isinstance(result, LiveGuild)
        assert result.snapshot.channels[:-1] == initial.snapshot.channels
        assert result.snapshot.channels[-1].id == THREAD
        assert result.raw.channels[-1].id == THREAD
        assert result.scan == initial.scan
        evidence = await _live_evidence(room, result)
        assert isinstance(evidence, EvidenceCandidate), evidence
        assert evidence.facts.thread_id == THREAD
        assert evidence.facts.thread_type == thread_type
        assert discord.thread_reads == [THREAD] * count
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == 2
    assert await _stored_admission(committing_sessionmaker) == stored


@pytest.mark.parametrize(
    "fault",
    [
        "private",
        "non-thread",
        "wrong-parent",
        "wrong-guild",
        "wrong-id",
        "parent-type",
        "unknown-channel",
        "missing-access",
        "429",
        "overflowing-429",
        "503",
        "transport",
        "timeout",
    ],
)
async def test_direct_thread_lookup_refusals(
    shared_discord, committing_sessionmaker, monkeypatch, fault
):
    discord, readers, _, sends = shared_discord
    raw = _publication()
    if fault == "parent-type":
        raw = amend_channel(raw, GENERAL, type=5)
        discord.load(raw)
    room = await _install(committing_sessionmaker, 0, raw)
    reader = readers()
    payload = discord.server.threads.pop() | {"guild_id": GUILD}
    cached = await discord.observe(reader=reader)
    assert isinstance(cached, LiveGuild)
    stored = await _stored_admission(committing_sessionmaker)
    loop = asyncio.get_running_loop()
    now = loop.time()
    if fault == "timeout":
        monkeypatch.setattr(loop, "time", lambda: now)

    async def answer(request):
        nonlocal now
        assert request.url.path == f"/api/v10/channels/{THREAD}"
        match fault:
            case "429":
                return httpx.Response(429, json={"retry_after": 30})
            case "overflowing-429":
                return httpx.Response(429, json={"retry_after": 10**400})
            case "503":
                return httpx.Response(503)
            case "transport":
                raise httpx.ReadError("offline", request=request)
            case "timeout":
                now += 6
                await asyncio.Event().wait()
            case "unknown-channel":
                return httpx.Response(404, json={"code": 10003})
            case "missing-access":
                return httpx.Response(403, json={"code": 50001})
            case "private":
                payload["type"] = 12
            case "non-thread":
                payload["type"] = 0
            case "wrong-parent":
                payload["parent_id"] = SMALL
            case "wrong-guild":
                payload["guild_id"] = "4001"
            case "wrong-id":
                payload["id"] = SMALL
        return httpx.Response(200, json=payload)

    discord.before = answer
    result = await _read_room(reader)
    if fault in {"429", "overflowing-429", "503", "transport", "timeout"}:
        assert result == "unavailable"
    else:
        assert isinstance(result, LiveGuild)
        assert result.snapshot == cached.snapshot
        assert result.raw == cached.raw
        assert await _live_evidence(room, result) == EvidenceRefused("not_public")
    assert discord.thread_reads == [THREAD]
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == 2
    assert await _stored_admission(committing_sessionmaker) == stored


@pytest.mark.parametrize("parent_known", [True, False])
async def test_direct_thread_lookup_uses_the_shared_fallback(
    shared_discord, committing_sessionmaker, parent_known
):
    discord, readers, advance, sends = shared_discord
    first, second = readers(), readers()
    thread = discord.server.threads.pop()
    cached = await discord.observe(reader=first)
    assert isinstance(cached, LiveGuild)
    discord.server.threads.append(thread)

    async def limited(request):
        return httpx.Response(429, json={"retry_after": 30})

    advance(59)
    discord.server.hooks["channels"] = limited
    result = await _read_room(second, parent_id=GENERAL if parent_known else "99")
    if parent_known:
        assert isinstance(result, LiveGuild)
        assert result.snapshot.channels[:-1] == cached.snapshot.channels
        assert result.snapshot.channels[-1].id == THREAD
    else:
        assert result == "unavailable"
    expected_reads = [THREAD] if parent_known else []
    assert discord.thread_reads == expected_reads
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == 3

    tenant = derive_tenant_uuid(platform="discord", workspace_id=GUILD)
    await mark_material_change(committing_sessionmaker, tenant)
    assert await _read_room(second) == "unavailable"
    assert discord.thread_reads == expected_reads


async def test_polling_fallback_requires_the_parent(
    shared_discord, committing_sessionmaker, monkeypatch
):
    discord, readers, advance, sends = shared_discord
    room = await _install(committing_sessionmaker, 0, _publication())
    scanner, waiter = readers(), readers()
    cached = await discord.observe(reader=scanner)
    assert isinstance(cached, LiveGuild)
    advance(25)
    entered, finish = asyncio.Event(), asyncio.Event()

    async def hold(request):
        entered.set()
        await finish.wait()

    discord.server.hooks["members"] = hold
    # The waiting caller has less than one polling interval left.
    monkeypatch.setattr(discord_admission, "_POLL_S", 6)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        scanning = tasks.create_task(discord.observe(reader=scanner))
        await entered.wait()
        try:
            assert await _read_room(waiter, None, parent_id="99") == "unavailable"
            known = await _read_room(waiter, None)
            assert isinstance(known, LiveGuild)
            assert known.snapshot == cached.snapshot
            candidate = await _live_evidence(room, known)
            assert isinstance(candidate, EvidenceCandidate)
            async with room.outer() as session:
                # The scan is still waiting for Discord when the fallback is confirmed.
                confirmed = await confirm_signed_evidence(session, candidate=candidate)
                assert isinstance(confirmed, SignedEvidence)
            assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == 3
        finally:
            finish.set()
        assert isinstance(await scanning, LiveGuild)


async def test_open_confirmation_does_not_block_invalidation(
    shared_discord, committing_sessionmaker
):
    discord, readers, _, _ = shared_discord
    room = await _install(committing_sessionmaker, 0, _publication())
    live = await discord.observe(reader=readers())
    assert isinstance(live, LiveGuild)
    candidate = await _live_evidence(room, live)
    assert isinstance(candidate, EvidenceCandidate)

    async with room.outer() as first:
        assert isinstance(await confirm_signed_evidence(first, candidate=candidate), SignedEvidence)
        # Fail immediately if the decision holds a conflicting lock before trying the gateway path.
        async with committing_sessionmaker.begin() as writer:
            row = select(HubOAuthKv.key).where(
                HubOAuthKv.collection == COLLECTION, HubOAuthKv.key == str(room.tenant_id)
            )
            assert await writer.scalar(row.with_for_update(nowait=True)) == str(room.tenant_id)
        await mark_material_change(committing_sessionmaker, room.tenant_id)
        async with room.outer() as second:
            assert await confirm_signed_evidence(second, candidate=candidate) == EvidenceRefused(
                "unavailable"
            )


async def test_confirmation_reads_while_a_scan_holds_the_admission_row(
    shared_discord, committing_sessionmaker
):
    discord, readers, _, _ = shared_discord
    reader = readers()
    room = await _install(committing_sessionmaker, 0, _publication())
    live = await discord.observe(reader=reader)
    assert isinstance(live, LiveGuild)
    candidate = await _live_evidence(room, live)
    assert isinstance(candidate, EvidenceCandidate)

    engine = committing_sessionmaker.kw["bind"].sync_engine
    selects = []

    def before_execute(conn, cursor, statement, params, context, many):
        if "hub_oauth_kv" in statement:
            assert "FOR SHARE" not in statement and "FOR UPDATE" not in statement
            selects.append(statement)

    async with reader._shared._store.lock(room.tenant_id):
        event.listen(engine, "before_cursor_execute", before_execute)
        try:
            async with room.outer() as session:
                assert isinstance(
                    await confirm_signed_evidence(session, candidate=candidate), SignedEvidence
                )
        finally:
            event.remove(engine, "before_cursor_execute", before_execute)
    assert len(selects) == 1


async def test_unstored_live_observation_keeps_its_local_deadline(
    shared_discord, committing_sessionmaker
):
    discord, readers, _, _ = shared_discord
    reader = readers()
    room = await _install(committing_sessionmaker, 0, _publication())
    live = await discord.observe(reader=reader)
    assert isinstance(live, LiveGuild)
    unstored = replace(live, snapshot_at=None, _store=None)
    candidate = await _live_evidence(room, unstored)
    assert isinstance(candidate, EvidenceCandidate)
    await mark_material_change(committing_sessionmaker, room.tenant_id)
    async with room.outer() as session:
        assert isinstance(
            await confirm_signed_evidence(session, candidate=candidate), SignedEvidence
        )


async def test_missing_parent_can_use_two_reserved_sends_on_a_busy_server(shared_discord):
    discord, readers, advance, sends = shared_discord
    first, second = readers(), readers()
    channel_sends = sends[f"/api/v10/guilds/{GUILD}/channels"]
    parent = discord.channel(SMALL)
    discord.server.channels.remove(parent)

    assert isinstance(await discord.observe(reader=first), LiveGuild)
    for _ in range(2):
        advance(20.1)
        assert isinstance(await discord.observe(reader=first), LiveGuild)
    assert len(channel_sends) == 6

    advance(4.8)
    discord.server.channels.append(parent)
    result = await _read_room(second, None, parent_id=SMALL)
    assert isinstance(result, LiveGuild)
    assert any(channel.id == SMALL for channel in result.snapshot.channels)
    assert len(channel_sends) == 8
    assert not discord.thread_reads

    advance(16)
    await mark_material_change(
        first._shared._store._sessions, derive_tenant_uuid(platform="discord", workspace_id=GUILD)
    )
    assert await discord.observe(reader=first) == "unavailable"
    assert len(channel_sends) == 8, "ordinary scans still need two slots within six"


async def test_budget_exhaustion_only_blocks_the_missing_room(shared_discord):
    discord, readers, _, sends = shared_discord
    reader = readers()
    channel_sends = sends[f"/api/v10/guilds/{GUILD}/channels"]
    assert isinstance(await discord.observe(reader=reader), LiveGuild)
    store = reader._shared._store
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=GUILD)
    async with store.lock(tenant_id) as (row, now):
        row.send_timestamps = [now] * 8

    known, unknown = await asyncio.gather(
        _read_room(reader), _read_room(reader, None, parent_id="720000000000000099")
    )
    assert isinstance(known, LiveGuild)
    assert unknown == "unavailable"
    assert len(channel_sends) == 2
    assert not discord.thread_reads


async def test_bot_refusal_reaches_another_readers_waiter(shared_discord, monkeypatch):
    discord, readers, advance, _ = shared_discord
    first, second = readers(), readers()
    entered, finish, polling, check = (asyncio.Event() for _ in range(4))

    async def refuse(request):
        entered.set()
        await finish.wait()
        return _refusal(403)

    async def poll(delay):
        polling.set()
        await check.wait()

    monkeypatch.setattr(discord_admission, "sleep", poll)
    discord.server.hooks["members"] = refuse
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        claimed = tasks.create_task(discord.observe(reader=first))
        await entered.wait()
        waiting = tasks.create_task(discord.observe(reader=second))
        await polling.wait()
        finish.set()
        assert await claimed == "bot_refused"
        check.set()
        assert await waiting == "bot_refused"

    discord.server.hooks.clear()
    assert await discord.observe(reader=second) == "unavailable"
    advance(21)
    assert isinstance(await discord.observe(reader=second), LiveGuild)


async def test_store_samples_time_after_waiting_for_a_row_lock(committing_sessionmaker):
    from sqlalchemy import event, func

    locking = asyncio.Event()
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=GUILD)
    store = discord_admission_kv.DiscordAdmissionStore(committing_sessionmaker)
    engine = committing_sessionmaker.kw["bind"].sync_engine

    def before_execute(conn, cursor, statement, params, context, many):
        if "FOR UPDATE" in statement:
            locking.set()

    async def read_time():
        async with store.lock(tenant_id) as (_, sampled):
            return sampled

    async with store.lock(tenant_id):
        pass
    statement = select(HubOAuthKv).where(HubOAuthKv.collection == COLLECTION).with_for_update()
    async with (
        asyncio.timeout(3),
        asyncio.TaskGroup() as tasks,
        committing_sessionmaker.begin() as writer,
    ):
        await writer.execute(statement)
        event.listen(engine, "before_cursor_execute", before_execute)
        try:
            read = tasks.create_task(read_time())
            await locking.wait()
            while_locked = (await writer.execute(select(func.clock_timestamp()))).scalar_one()
        finally:
            event.remove(engine, "before_cursor_execute", before_execute)
    assert read.result() >= while_locked


@pytest.mark.parametrize(("delay", "completes"), [(0.5, True), (1.1, False)])
async def test_reservation_database_bound_and_no_stale_fallback(
    shared_discord, monkeypatch, delay, completes
):
    discord, readers, advance, sends = shared_discord
    first, second = readers(), readers()
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    advance(25)

    store = second._shared._store
    real_clock = store._now
    entered, finish = asyncio.Event(), asyncio.Event()
    loop = asyncio.get_running_loop()
    now = loop.time()
    monkeypatch.setattr(loop, "time", lambda: now)
    calls = 0

    async def reserve_clock(session):
        nonlocal calls
        calls += 1
        if calls == 2:
            entered.set()
            await finish.wait()
        return await real_clock(session)

    monkeypatch.setattr(store, "_now", reserve_clock)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        refreshed = tasks.create_task(discord.observe(reader=second))
        await entered.wait()
        now += delay
        if completes:
            finish.set()
        result = await refreshed
    if completes:
        assert isinstance(result, LiveGuild)
    else:
        assert result == "unavailable"
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == (4 if completes else 2)


async def test_expired_caller_does_not_acquire_the_store(shared_discord, monkeypatch):
    discord, readers, _, _ = shared_discord
    reader = readers()
    locked = False
    original = reader._shared._store.lock

    def lock(*args, **kwargs):
        nonlocal locked
        locked = True
        return original(*args, **kwargs)

    monkeypatch.setattr(reader._shared._store, "lock", lock)
    assert await discord.observe(reader=reader, ready_by=0) == "unavailable"
    assert not locked


async def test_stalled_settlement_releases_the_coordinator(shared_discord, monkeypatch):
    discord, readers, advance, sends = shared_discord
    reader = readers()
    store = reader._shared._store
    loop = asyncio.get_running_loop()
    now = loop.time()
    monkeypatch.setattr(loop, "time", lambda: now)
    entered = asyncio.Event()
    real_clock = store._now
    stall = True

    async def clock(session):
        if stall and len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == 2:
            entered.set()
            await asyncio.Event().wait()
        return await real_clock(session)

    monkeypatch.setattr(store, "_now", clock)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        first = tasks.create_task(discord.observe(reader=reader))
        await entered.wait()
        now += 1.5
        assert await first == "unavailable"
    stall = False
    advance(11)
    assert isinstance(await discord.observe(reader=reader), LiveGuild)


@pytest.mark.parametrize("event", ["outage", "removed", "quick_rejoin"])
async def test_gateway_outage_invalidates_and_forgets_member_state(
    shared_discord, monkeypatch, event
):
    from contextlib import nullcontext
    from unittest.mock import AsyncMock

    from daimon.adapters.discord import bot as bot_module
    from daimon.adapters.discord.admission_events import AdmissionEvents, AdmissionInvalidations

    DaimonBot = bot_module.DaimonBot
    archive = AsyncMock()
    monkeypatch.setattr(bot_module, "set_provision_status", archive)

    discord, readers, advance, _ = shared_discord
    first, second = readers(), readers()
    guild = SimpleNamespace(id=int(GUILD), name="Example")
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=GUILD)
    store = first._shared._store
    spawned = []

    async def invalidate(guild_id):
        await mark_material_change(store._sessions, tenant_id)

    host = SimpleNamespace(
        guilds=[guild],
        _allows_guild=lambda guild_id: True,
        runtime=SimpleNamespace(sessionmaker=store._sessions, settings=bare_settings()),
        _admission_events=AdmissionEvents(),
        _admission_invalidations=AdmissionInvalidations(),
        _invalidate_admission=invalidate,
        _audience_sync=SimpleNamespace(
            disconnected=AsyncMock(), mark_unknown=AsyncMock(), gateway_event=lambda *args: None
        ),
        _spawn=lambda coroutine: spawned.append(asyncio.create_task(coroutine)),
        get_guild=lambda guild_id: guild if event == "quick_rejoin" else None,
        _provision_joined_guild=AsyncMock(return_value=None),
        _guild_lifecycle_lock_for=lambda guild_id: nullcontext(),
        _member_sync=SimpleNamespace(removed=AsyncMock()),
        membership_resolver=SimpleNamespace(invalidate_guild=lambda guild_id: None),
        is_ready=lambda: False,
    )
    payload = {"user": {"id": ASKER}, "roles": []}
    discord.member(ASKER)["roles"] = []
    assert host._admission_events.is_material("GUILD_MEMBER_UPDATE", guild.id, payload)
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    advance(5)
    await DaimonBot.on_disconnect(host)
    async with store.lock(tenant_id) as (row, _):
        assert row.observation is None

    advance(60)
    assert host._admission_events.is_material("GUILD_MEMBER_UPDATE", guild.id, payload)
    assert not host._admission_events.is_material("GUILD_MEMBER_UPDATE", guild.id, payload)
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    advance(5)
    if event == "outage":
        await DaimonBot.on_guild_unavailable(host, guild)
    else:
        await DaimonBot.on_guild_remove(host, guild)
        assert archive.await_count == int(event == "removed")
    async with store.lock(tenant_id) as (row, _):
        assert row.observation is None
    assert host._admission_events.is_material("GUILD_MEMBER_UPDATE", guild.id, payload)
    discord.member(ASKER)["roles"] = [TEAM]
    advance(5)
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    advance(5)
    if event == "outage":
        await DaimonBot.on_guild_available(host, guild)
    else:
        await DaimonBot.on_guild_join(host, guild)
    async with store.lock(tenant_id) as (row, _):
        assert row.observation is None
    advance(1)
    granted = await discord.observe(reader=second)
    assert isinstance(granted, LiveGuild)
    assert TEAM in next(
        member.role_ids for member in granted.snapshot.members if member.user_id == ASKER
    )
    discord.member(ASKER)["roles"] = []
    DaimonBot._audience_event(host, "GUILD_MEMBER_UPDATE", guild.id, payload)
    assert len(spawned) == 1
    await asyncio.gather(*spawned)
    assert await discord.observe(reader=second) == "unavailable"


async def test_shared_discord_cannot_publish_across_invalidation(
    shared_discord, committing_sessionmaker
):
    discord, readers, advance, _ = shared_discord
    entered, finish = asyncio.Event(), asyncio.Event()

    async def hold(request):
        entered.set()
        await finish.wait()

    discord.server.hooks["members"] = hold
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=GUILD)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        claimed = tasks.create_task(discord.observe(reader=readers()))
        await entered.wait()
        advance(1)
        await mark_material_change(committing_sessionmaker, tenant_id)
        finish.set()
        assert await claimed == "unavailable"
    async with discord_admission_kv.DiscordAdmissionStore(committing_sessionmaker).lock(
        tenant_id
    ) as (row, _):
        assert row.claim_id is None
        assert row.snapshot_at is None
        assert row.observation is None


def _refusal(status):
    return httpx.Response(status, json={"code": 50013}, headers={"Retry-After": "30"})


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        ("429", None),
        ("transport", None),
        ("coded_403", "bot_refused"),
        ("coded_404", "bot_refused"),
        ("uncoded_403", "unavailable"),
        ("schema", "unavailable"),
    ],
)
async def test_shared_discord_fallback_and_hard_failures(
    shared_discord, committing_sessionmaker, failure, expected
):
    discord, readers, advance, _ = shared_discord
    first, second = readers(), readers()
    old = await discord.observe(reader=first)
    assert isinstance(old, LiveGuild)

    async def fail(request):
        if failure == "transport":
            raise httpx.ReadError("offline", request=request)
        if failure == "schema":
            return httpx.Response(200, json={"invalid": "channels"})
        if failure == "coded_404":
            return httpx.Response(404, json={"code": 10004})
        if failure == "uncoded_403":
            return httpx.Response(403, json={})
        return _refusal(429 if failure == "429" else 403)

    advance(25)
    discord.server.hooks["channels"] = fail
    results = await asyncio.gather(*(discord.observe(reader=second) for _ in range(2)))
    soft = expected is None
    if soft:
        assert all(
            isinstance(result, LiveGuild) and result.snapshot == old.snapshot for result in results
        )
    else:
        assert results == [expected, expected]
    query = select(HubOAuthKv.value).where(HubOAuthKv.collection == COLLECTION)
    async with committing_sessionmaker() as session:
        row = ROW_CODEC.validate_python((await session.execute(query)).scalar_one())
        assert (row.observation is not None) == soft
        assert (row.snapshot_at is not None) == soft
        assert (row.snapshot_claim_id is not None) == soft
        if soft:
            assert row.snapshot_at == datetime(2026, 1, 1, tzinfo=UTC)
    advance(36)
    assert await discord.observe(reader=first) == (expected or "unavailable")


async def test_shared_discord_counts_each_retry_and_429(shared_discord):
    discord, readers, advance, sends = shared_discord
    first, second = readers(), readers()
    channel_sends = sends[f"/api/v10/guilds/{GUILD}/channels"]
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    assert len(channel_sends) == 2

    async def flaky(request):
        if len(channel_sends) <= 5:
            return httpx.Response(503)
        return None

    advance(21)
    discord.server.hooks["channels"] = flaky
    assert isinstance(await discord.observe(reader=second), LiveGuild)
    assert len(channel_sends) == 6
    advance(21)
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    assert len(channel_sends) == 6

    async def limit_second_structure(request):
        if len(channel_sends) == 8:
            return _refusal(429)
        return None

    advance(19)
    discord.server.hooks["channels"] = limit_second_structure
    assert await discord.observe(reader=first) == "unavailable"
    assert len(channel_sends) == 8
    advance(21)
    discord.server.hooks.clear()
    assert await discord.observe(reader=second) == "unavailable", "the 429 cooldown is shared"
    assert len(channel_sends) == 8
    advance(9)
    assert isinstance(await discord.observe(reader=second), LiveGuild)
    assert len(channel_sends) == 10
    for sent in channel_sends:
        assert sum(timedelta(0) <= sent - at < timedelta(seconds=60) for at in channel_sends) <= 6


async def test_channel_budget_covers_time_between_reservation_and_dispatch(shared_discord):
    discord, readers, advance, sends = shared_discord
    first, second = readers(), readers()
    channel_sends = sends[f"/api/v10/guilds/{GUILD}/channels"]
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    # Simulate both initial request dispatches landing just after their committed reservations.
    for index in range(2):
        channel_sends[index] += timedelta(seconds=0.9)
    for _ in range(2):
        advance(21)
        assert isinstance(await discord.observe(reader=second), LiveGuild)
    assert len(channel_sends) == 6

    advance(18.8)
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=GUILD)
    await mark_material_change(first._shared._store._sessions, tenant_id)
    assert await discord.observe(reader=first) == "unavailable"
    assert len(channel_sends) == 6
    advance(0.3)
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    assert len(channel_sends) == 8
    for sent in channel_sends:
        assert sum(timedelta(0) <= sent - at < timedelta(seconds=60) for at in channel_sends) <= 6


@pytest.mark.parametrize("event", ["revoked", "joined", "timed_out"])
async def test_raw_gateway_invalidates_admission_in_another_process(
    shared_discord, db_schema, event
):
    discord, readers, advance, sends = shared_discord
    first, second = readers(), readers()
    assert isinstance(await discord.observe(reader=first), LiveGuild)
    advance(10)
    if event == "joined":
        discord.server.members.append(rest_member(int(_GUEST)))
    elif event == "revoked":
        discord.member(ASKER)["roles"] = []
    else:
        discord.member(ASKER)["communication_disabled_until"] = _TIMED_OUT_UNTIL
    gateway = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "packages.core.tests.test_discord_admission",
        db_schema,
        event,
    )
    try:
        assert await asyncio.wait_for(gateway.wait(), 10) == 0
    finally:
        if gateway.returncode is None:
            gateway.terminate()
            await gateway.wait()
    advance(1)

    async def limited(request):
        return _refusal(429)

    discord.server.hooks["channels"] = limited
    assert await discord.observe(reader=second) == "unavailable"
    assert len(sends[f"/api/v10/guilds/{GUILD}/channels"]) == 3


_GUEST = "730000000000000099"
_TIMED_OUT_UNTIL = "2099-01-01T00:00:00+00:00"


async def _gateway(schema, change):
    """Run the gateway side against the same schema with its own process and pool."""
    from daimon.adapters.discord.admission_events import AdmissionEvents, AdmissionInvalidations
    from daimon.adapters.discord.audience_sync import watch_gateway
    from daimon.adapters.discord.bot import DaimonBot
    from daimon.testing.db import build_test_engine
    from sqlalchemy.ext.asyncio import async_sessionmaker

    assert "mux.drivers.gemini" not in sys.modules, "gateway invalidation does not load Gemini"

    async def clock(session):
        return datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=10)

    discord_admission_kv.database_now = clock
    engine = build_test_engine(os.environ["DAIMON_DATABASE__TEST_URL"], schema)
    tasks = []

    def spawn(coroutine):
        tasks.append(asyncio.create_task(coroutine))

    host = SimpleNamespace(
        _allows_guild=lambda guild_id: True,
        _admission_events=AdmissionEvents(),
        _admission_invalidations=AdmissionInvalidations(),
        runtime=SimpleNamespace(sessionmaker=async_sessionmaker(engine)),
        _spawn=spawn,
        get_guild=lambda guild_id: None,  # The member is absent from the SDK cache.
        _audience_sync=SimpleNamespace(gateway_event=lambda *args: None),
    )
    host._invalidate_admission = partial(DaimonBot._invalidate_admission, host)
    added = "GUILD_MEMBER_ADD"
    updated = "GUILD_MEMBER_UPDATE"
    parsers = {added: lambda payload: None, updated: lambda payload: None}
    watch_gateway(parsers, partial(DaimonBot._audience_event, host))
    user_id = _GUEST if change == "joined" else ASKER
    payload = {"guild_id": GUILD, "user": {"id": user_id}, "roles": [], "nick": "Changed"}
    try:
        if change == "timed_out":
            assert host._admission_events.is_material(added, int(GUILD), payload)
            parsers[updated](payload)
            assert not tasks, "a known cosmetic update must preserve the snapshot"
            payload["communication_disabled_until"] = _TIMED_OUT_UNTIL
        parsers[added if change == "joined" else updated](payload)
        assert len(tasks) == 1
        await asyncio.gather(*tasks)
    finally:
        await engine.dispose()


def test_stored_admission_row_golden_json():
    golden = {
        "v": 1,
        "claim_id": None,
        "claim_expires_at": None,
        "last_started_at": "2026-01-01T00:00:00Z",
        "next_allowed_start_at": None,
        "send_timestamps": ["2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z"],
        "snapshot_at": "2026-01-01T00:00:00Z",
        "snapshot_claim_id": "74f767fb-3292-4c54-9d02-91696dac09c8",
        "invalidated_at": None,
        "bot_refused_claims": {},
        "missing_room_ids": ["6"],
        "observation": {
            "snapshot": {
                "guild_id": "1",
                "owner_id": "2",
                "role_permissions": {"1": 1024},
                "channels": [
                    {"id": "4", "type": 0, "name": "room", "parent_id": None, "overwrites": []},
                    {"id": "5", "type": 11, "name": "thread", "parent_id": "4", "overwrites": []},
                ],
                "members": [
                    {
                        "user_id": "2",
                        "role_ids": [],
                        "is_bot": False,
                        "is_owner": True,
                        "timed_out": True,
                    },
                    {
                        "user_id": "3",
                        "role_ids": ["1"],
                        "is_bot": True,
                        "is_owner": False,
                        "timed_out": False,
                    },
                ],
                "member_pages": 1,
                "timeouts": {"2": "2026-01-01T00:15:00Z"},
            },
            "categories": {},
            "preview_features": [],
            "bot_user_id": "3",
        },
    }
    assert ROW_CODEC.dump_python(ROW_CODEC.validate_python(golden), mode="json") == golden


if __name__ == "__main__":
    asyncio.run(_gateway(*sys.argv[1:]))
