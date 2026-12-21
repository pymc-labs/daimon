"""Committing qualification tests with an independent database reader."""

from __future__ import annotations

import ast
import asyncio
import inspect
import json
import threading
from contextlib import AsyncExitStack, asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from secrets import randbits

import pytest
from daimon.adapters.discord import audience_rest
from daimon.adapters.discord import signed_proof as proof
from daimon.adapters.discord import signed_worker as worker
from daimon.adapters.discord.audience_raw import raw_facts_of
from daimon.adapters.discord.audience_rest import rooms_from_snapshot
from daimon.adapters.discord.member_sync import tenant_of
from daimon.adapters.discord.signed_events import CertifiedProjection
from daimon.core import signed_evidence as evidence_reader
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.call_place import CallPlace
from daimon.core.db import read_only_snapshot
from daimon.core.member_reloads import MemberState
from daimon.core.place_decision import Operation
from daimon.core.signed_contents import ScanFacts
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceRefused,
    SignedEvidence,
    confirm_signed_evidence,
    signed_evidence_in,
)
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import discord_signed_evidence as evidence_store
from daimon.core.stores.access_policy import load_access_policy_and_revision, set_access_policy
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.discord_raw_facts import replace_raw_facts
from daimon.core.stores.discord_signed_evidence import (
    EvidenceRefusal,
    ProofConfirmation,
    ProofReadRefusal,
    ProofSnapshot,
    confirm_proof_in,
    read_proof_in,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.mux_state import database_clock
from daimon.core.stores.spaces import put_named_spaces
from daimon.core.stores.tenants import set_provision_status
from daimon.core.stores.workspace_members import apply_changes, replace_members
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import require_owned_sessionmaker
from daimon.testing.factories import make_account, make_tenant
from discord.gateway import DiscordWebSocket
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from . import audience_fakes as fake
from .signed_support import (
    HANG_S,
    ActiveHandle,
    Clock,
    ObservedWorker,
    PrimaryClock,
    WorkerSteps,
    _SocketTransport,
    connect,
    private_gateway_key,
    wait_thread,
)

TENANT = tenant_of(fake.GUILD)
ROLES = ((str(fake.CORE), str(fake.FRIEND)), (str(fake.CORE),), ("2",))


class Installation:
    def __init__(self, sessions, clock, primary, started, handle, server, signal):
        self.sessions = sessions
        self.clock = clock
        self.primary = primary
        self.started = started
        self.handle = handle
        self.server = server
        self.api = fake.RestDiscord(server)
        self.signal = signal
        self.sql = []
        self.driver = None
        self.offers = []

    async def evidence(self):
        async with self.sessions() as session:
            return (
                await session.execute(
                    text("""
                        SELECT certification, generation, scan_started_at, confirmed_at
                        FROM discord_signed_evidence WHERE tenant_id=:tenant
                    """),
                    {"tenant": TENANT},
                )
            ).one_or_none()

    async def wait_for(self, condition):
        try:
            async with asyncio.timeout(HANG_S):
                while True:
                    self.signal.clear()
                    value = await condition()
                    if value:
                        return value
                    assert not self.handle._inbox.failed, (
                        f"worker failed before {condition.__name__}"
                    )
                    await self.signal.wait()
        except TimeoutError as error:
            raise AssertionError(
                f"worker never reached {condition.__name__}: "
                f"phase={self.driver._phase}, processed={self.driver.processed}, "
                f"issued={self.handle.issued}, lost={self.driver._lost}"
            ) from error

    async def take(self):
        async def take_ready():
            return self.handle.take_ready_allocation(fake.GUILD, TENANT)

        return await self.wait_for(take_ready)

    async def publish(self, ticket, *, raw=True, before_commit=None, now=None):
        now = self.started if now is None else now
        reader = self.api.reader(request_timeout_s=HANG_S)
        if ticket is None:
            snapshot = await reader.read(fake.GUILD, now=now)
        else:
            snapshot = await reader.read(
                fake.GUILD, now=now, on_parsed=self.handle.on_parsed(ticket)
            )
        rooms = rooms_from_snapshot(snapshot, internal_role_ids=ROLES[0], team_role_ids=ROLES[1])
        async with self.sessions.begin() as session:
            generation = await publish_facts(
                session,
                tenant_id=TENANT,
                rooms=rooms,
                now=now,
                fresh_until=now + timedelta(seconds=400),
            )
            if raw:
                await replace_raw_facts(
                    session,
                    tenant_id=TENANT,
                    generation=generation,
                    facts=raw_facts_of(snapshot),
                    now=now,
                )
            if before_commit is not None:
                await before_commit()
        self.handle.published(TENANT, ticket, generation, raw, ROLES, rooms, snapshot)
        return generation

    async def confirm(self, generation):
        await self.steps.idle()
        row = await self.evidence()
        assert row is not None and row.generation == generation
        assert row.confirmed_at is not None, "confirmation_committed"
        current = self.driver._guilds[TENANT].proof
        assert current is not None and current.publication.generation == generation
        return row

    async def withdrawn(self):
        await self.steps.idle()
        row = await self.evidence()
        assert row is not None and row.confirmed_at is None, "withdrawal_committed"
        return row

    async def several_passes(self):
        for _ in range(5):
            await self.steps.idle()

    async def switch(self, value):
        async with self.sessions.begin() as session:
            await set_feature_value(
                session,
                tenant_id=TENANT,
                target=FeatureTarget("workspace"),
                key="spaces",
                value=value,
                set_by=None,
                surface="cli",
            )

    async def advance(self, seconds, *, service=True, settle=True):
        if service and settle:
            await self.steps.idle()

        elapsed = self.clock.now + seconds
        await self.primary.set(self.started + timedelta(seconds=elapsed))
        self.clock.now = elapsed
        self.handle._emit_report()

        if service:
            await self.steps.tick()
            if settle:
                await self.steps.idle()

    async def step_to(self, seconds, step=1.9):
        await self.steps.idle()
        while self.clock.now < seconds:
            await self.advance(
                min(step, seconds - self.clock.now),
                settle=False,
            )
            await self.steps.idle()

    async def applied(self):
        through = self.handle.issued

        async def processed():
            return self.driver.processed >= through

        await self.wait_for(processed)

    def dispatch(self, name, payload):
        self.handle.frame(json.dumps({"op": 0, "t": name, "s": 2, "d": payload}))


@pytest.fixture
async def installation(
    db_clean,
    db_preflight,
    db_schema,
    db_engine,
    db_committing_engine,
    db_nullpool_engine,
    monkeypatch,
):
    for engine in (db_committing_engine, db_nullpool_engine):
        require_owned_sessionmaker(engine)
    owner_key = randbits(62)
    gateway_key = await private_gateway_key(db_engine, db_schema, monkeypatch)
    primary = PrimaryClock(db_schema, db_engine)
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    clock = Clock()
    handle = ActiveHandle(owner_key, clock=clock, guilds=(fake.GUILD,))
    bot, _, _ = await connect(handle, bot_user_id=str(fake.BOT))
    signal = asyncio.Event()
    ready = asyncio.Event()
    loop = asyncio.get_running_loop()
    server = fake.RestServer()
    server.channels[0]["parent_id"] = "8"
    server.channels.append(
        {
            "id": "8",
            "name": "item-a",
            "type": 4,
            "parent_id": None,
            "permission_overwrites": [],
        }
    )
    async with db_nullpool_engine.begin() as owner:
        await owner.execute(
            text("SELECT pg_advisory_xact_lock(:gateway), pg_advisory_xact_lock(:owner)"),
            {"gateway": gateway_key, "owner": owner_key},
        )
        async with sessions.begin() as session:
            tenant = await make_tenant(session, platform="discord", workspace_id=str(fake.GUILD))
            assert tenant.id == TENANT, "worker uses the real Discord tenant identity"
            await set_access_policy(
                session,
                tenant_id=TENANT,
                policy=TenantAccessPolicy(
                    internal_role_ids=ROLES[0], team_role_ids=ROLES[1], team_room_ids=ROLES[2]
                ),
            )
            await replace_members(
                session,
                tenant_id=TENANT,
                members={
                    m["user"]["id"]: MemberState(False, tuple(m["roles"]))
                    for m in server.members
                    if not m["user"]["bot"]
                },
                workspace_name="example",
                now=datetime.now(UTC),
            )
            await session.execute(
                text("""
                    INSERT INTO discord_gateway_lease (id, holder_owner_key, acquired_at)
                    VALUES (1, :owner, pg_catalog.clock_timestamp())
                """),
                {"owner": owner_key},
            )
        started = await primary.install()
        case = Installation(sessions, clock, primary, started, handle, server, signal)
        await case.switch("on")
        monkeypatch.setattr(evidence_reader, "_monotonic", clock)
        monkeypatch.setattr(evidence_store, "_monotonic", clock)
        case.maintain_once = proof.SignedProof._maintain
        case.steps = WorkerSteps(monkeypatch, handle, proof, signal)
        handle.ownership_restored()
        inbox = handle.bind(loop)
        put_ready = inbox.put_ready

        def offered(guild, offered):
            result = put_ready(guild, offered)
            if result:
                case.offers.append(offered)
                loop.call_soon_threadsafe(ready.set)
                loop.call_soon_threadsafe(signal.set)
            return result

        monkeypatch.setattr(inbox, "put_ready", offered)

        def engine_for(config, timeout_s):
            engine = primary.engine(config, timeout_s)

            @event.listens_for(engine.sync_engine, "before_cursor_execute")
            def record(conn, cursor, statement, params, context, executemany):
                case.sql.append(statement)
                loop.call_soon_threadsafe(signal.set)

            @event.listens_for(engine.sync_engine, "checkin")
            def checked_in(conn, record):
                loop.call_soon_threadsafe(signal.set)

            return engine

        daemon = ObservedWorker(
            worker.WorkerConfig(db_preflight.url, (), True, owner_key),
            inbox,
            runner=proof.run_proof,
            engine_factory=engine_for,
        )
        daemon.start()
        try:
            async with asyncio.timeout(HANG_S):
                await ready.wait()
            case.driver = case.steps.driver
            await case.steps.idle()
            yield case
        finally:
            handle.stop()
            daemon.stop()
            await wait_thread(daemon)
            await bot.close()


async def test_allocation_precedes_rest_and_is_consumed_once(installation):
    case = installation
    ticket = case.handle.take_ready_allocation(fake.GUILD, TENANT)
    assert ticket is not None, "an acknowledged allocation is available before REST"
    assert case.api.log == [], "allocation is available before the first REST call"
    assert case.handle.take_ready_allocation(fake.GUILD, TENANT) is None, (
        "an unprocessed take cannot issue a second ticket"
    )
    await case.primary.set(case.started + timedelta(seconds=2))
    generation = await case.publish(ticket)
    row = await case.confirm(generation)
    assert case.api.log == ["4000:guild", "4000:channels", "4000:threads", "4000:members"]
    assert row.scan_started_at == ticket.allocation.S == case.started, (
        "stored evidence keeps the clock sampled before REST"
    )
    assert row.confirmed_at == case.started + timedelta(seconds=2), (
        "the confirmation is frozen after the ordinary publication"
    )
    assert row.certification == ticket.allocation.k, "the grant consumes the original allocation"


async def test_postcommit_only_and_every_replacement_supersedes(installation):
    case = installation

    async def before_commit():
        assert await case.evidence() is None, "an uncommitted ordinary write has no proof"

    generation = await case.publish(await case.take(), before_commit=before_commit)
    first = await case.confirm(generation)
    await case.publish(None, raw=False)
    tombstone = await case.withdrawn()
    assert tombstone.certification == first.certification, (
        "a ticketless publication retires the old proof"
    )


async def test_completed_mirror_write_between_reports_invalidates(installation):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    case.handle.writers[TENANT] = replace(case.handle.writers[TENANT], mirror_version=2)
    case.handle._emit_report()
    assert (await case.withdrawn()).certification == first.certification, (
        "a completed mirror entry withdraws even when the report remains quiet"
    )


@pytest.mark.parametrize("change", ["off", "unreadable", "rooms", "rooms_with_retry"])
async def test_renew_rereads_eligibility_after_its_frozen_clock(installation, monkeypatch, change):
    case = installation
    first = await _fresh(case)
    guild = case.driver._guilds[TENANT]
    old = guild.offered
    assert old is not None
    refusals = _record_refusals(monkeypatch)

    async def unreadable(session, *, tenant_id):
        raise proof.AccessPolicyUnreadable(tenant_id=tenant_id)

    if change == "rooms_with_retry":
        await case.step_to(4.5)

        async def fail_sample(session, **kwargs):
            raise ConnectionError

        with monkeypatch.context() as patch:
            patch.setattr(proof, "sample", fail_sample)
            assert (await case.take()).allocation is old.allocation
            await case.steps.idle()
            assert guild.allocate_due == 5.5

    if change == "off":
        await case.switch("off")
        expected = ("ineligible", "spaces_not_on")
    elif change == "unreadable":
        monkeypatch.setattr(proof, "load_access_policy_and_revision", unreadable)
        expected = ("policy", "unreadable")
    else:
        async with case.sessions.begin() as session:
            await set_access_policy(
                session,
                tenant_id=TENANT,
                policy=TenantAccessPolicy(
                    internal_role_ids=ROLES[0], team_role_ids=ROLES[1], team_room_ids=("1",)
                ),
            )
        expected = ("policy", "tuples_changed")

    await case.step_to(5.0)
    assert (await case.withdrawn()).certification == first.certification
    assert ("renew", *expected, None) in refusals
    assert not any("SET confirmed_at" in statement for statement in case.sql)
    assert guild.proof is None and fake.GUILD not in case.driver._projections
    assert guild.withdraw_through is None
    assert guild.taken is None
    if change in ("off", "unreadable"):
        assert guild.offered is None and guild.allocate_due == 10.0
        return
    if change == "rooms_with_retry":
        assert guild.offered is None and guild.allocate_due == 5.5
        await case.step_to(5.5)

    fresh = guild.offered
    assert fresh is not None, f"missing offer at {case.clock.now}, due={guild.allocate_due}"
    assert fresh.sampled_at == (5.5 if change == "rooms_with_retry" else 5.0)
    assert fresh.allocation.k > old.allocation.k
    assert fresh.allocation.epoch == guild.epoch > old.allocation.epoch
    assert guild.roles == (ROLES[0], ROLES[1], ("1",))
    assert guild.allocate_due == 0.0
    ticket = case.handle.take_ready_allocation(fake.GUILD, TENANT)
    assert ticket is not None and ticket.allocation is fresh.allocation
    case.handle.abandon(ticket)


async def test_stored_policy_tuples_match_ordinary_publication(installation):
    case = installation
    async with case.sessions() as session:
        policy, base = await load_access_policy_and_revision(session, tenant_id=TENANT)
    assert (policy.internal_role_ids, policy.team_role_ids, policy.team_room_ids) == ROLES
    assert base.rev == 1, "qualification uses the stored policy revision without advancing it"
    assert any("FROM selfhosted_setups" in statement for statement in case.sql), (
        "qualification reads the live tenant-default input"
    )


class PhaseGate:
    def __init__(self):
        self.gateway = asyncio.get_running_loop()
        self.entered = asyncio.Event()
        self.future = None

    async def hold(self):
        self.future = asyncio.get_running_loop().create_future()
        self.gateway.call_soon_threadsafe(self.entered.set)
        await asyncio.shield(self.future)

    async def wait(self):
        async with asyncio.timeout(HANG_S):
            await self.entered.wait()

    async def wait_at(self, case, operation):
        try:
            await self.wait()
        except TimeoutError as error:
            driver = case.driver
            raise AssertionError(
                f"worker never reached {operation}: phase={driver._phase}, "
                f"processed={driver.processed}, issued={case.handle.issued}, lost={driver._lost}"
            ) from error

    def release(self):
        if self.future is not None:
            future = self.future
            future.get_loop().call_soon_threadsafe(future.set_result, None)


G = str(fake.GUILD)


def _thread(i="5", parent="1", *, archived=False, kind=11):
    return {
        "id": i,
        "type": kind,
        "name": "topic",
        "parent_id": parent,
        "thread_metadata": {"archived": archived},
    }


def _audit(action, target, *changes):
    return {
        "id": "900",
        "guild_id": G,
        "user_id": None,
        "action_type": action,
        "target_id": target,
        "changes": [{"key": key, "old_value": old, "new_value": new} for key, old, new in changes],
    }


def _interaction(**fields):
    return {
        "guild_id": G,
        "id": "901",
        "application_id": "40",
        "type": 2,
        **fields,
    }


def _nested(path, thread):
    msg = {"id": "902", "channel_id": thread["parent_id"], "thread": thread}
    if path == "reply":
        return "MESSAGE_CREATE", {
            "guild_id": G,
            "id": "903",
            "channel_id": "1",
            "referenced_message": msg,
        }
    if path == "update":
        return "MESSAGE_UPDATE", dict(msg, guild_id=G)
    if path == "interaction":
        return "INTERACTION_CREATE", _interaction(channel=thread)
    if path == "resolved":
        return "INTERACTION_CREATE", _interaction(
            data={"resolved": {"channels": {thread["id"]: thread}}}
        )
    if path == "resolved_message":
        return "INTERACTION_CREATE", _interaction(data={"resolved": {"messages": {"902": msg}}})
    assert path == "thread"
    return "THREAD_UPDATE", dict(thread, guild_id=G)


def _frame_effect(case, name, payload, expected):
    frame = json.dumps({"op": 0, "t": name, "s": 2, "d": payload})
    assert proof.classify_frame(frame, case.driver._projections) == (
        proof.EventEffect(fake.GUILD, expected),
    )
    case.dispatch(name, payload)


def _allocation_count(case):
    return sum("nextval" in sql for sql in case.sql)


async def _settled(case):
    await case.applied()
    await case.several_passes()
    assert not case.handle.inbox.lost
    assert not case.handle.inbox.failed


async def _installed(case, generation):
    return await case.confirm(generation)


async def _fresh(case):
    return await _installed(case, await case.publish(await case.take()))


async def _assert_effect(case, first, name, payload, expected):
    guild = case.driver._guilds[TENANT]
    projection = case.driver._projections[fake.GUILD]
    epoch = guild.epoch
    reads = case.server.reads.copy()
    _frame_effect(case, name, payload, expected)
    await _settled(case)
    assert case.server.reads == reads
    if expected == "no":
        assert guild.epoch == epoch
        assert case.driver._projections.get(fake.GUILD) is projection
        assert (await case.evidence()).confirmed_at == first.confirmed_at
        return first
    assert guild.epoch > epoch
    assert fake.GUILD not in case.driver._projections
    assert (await case.withdrawn()).certification == first.certification
    replacement = await _fresh(case)
    assert replacement.certification > first.certification
    assert replacement.generation == first.generation + 1
    return replacement


@pytest.mark.parametrize("failure", [False, True])
async def test_processed_advances_only_after_classification(monkeypatch, failure):
    clock = Clock()
    handle = ActiveHandle(7, clock=clock, guilds=(fake.GUILD,))
    handle.ownership_restored()
    inbox = handle.bind(asyncio.get_running_loop())
    driver = proof.SignedProof(worker.WorkerConfig("", (), True, 7), inbox, async_sessionmaker())
    driver._watchdog()
    assert driver._watchdog_handle is not None
    driver._watchdog_handle.cancel()
    try:
        await driver._drain()
        previous = driver.processed
        entered = []

        def classifier(frame, projections):
            entered.append(driver.processed)
            if failure:
                raise ValueError("fixture classification failure")
            return (proof.EventEffect(fake.GUILD, "no"),)

        monkeypatch.setattr(proof, "classify_frame", classifier)
        handle.frame("{}")
        await driver._drain()
        assert entered == [previous], "a popped receipt has not been applied inside classification"
        assert driver.processed == previous + (not failure), (
            "only successful classification advances the prefix"
        )
        assert inbox.lost == failure, "a classifier failure latches loss"
    finally:
        handle.stop()


async def test_crossing_and_consumption_replace_without_waiting_for_pass(installation):
    case = installation
    first = await case.take()
    second = await case.take()
    assert second.allocation.k > first.allocation.k, (
        "consumption immediately produces a replacement"
    )
    case.handle.invalidate(TENANT, "retirement")
    await case.applied()
    third = await case.take()
    assert third.allocation.epoch > second.allocation.epoch, (
        "crossing immediately replaces the allocation"
    )
    assert case.clock.now == 0, "neither replacement depends on a periodic refresh"


@pytest.mark.parametrize(
    ("due", "active"),
    [(True, 0), (False, 1), (True, 1)],
    ids=["queued", "popped", "queued_and_popped"],
)
async def test_popped_raw_batch_blocks_comparison_and_renewal(installation, due, active):
    case = installation
    handle = case.handle

    def raw(version, pending, running):
        handle.writers_changed(
            TENANT,
            replace(
                handle.writers[TENANT],
                raw_version=version,
                raw_due=pending,
                raw_active=running,
            ),
        )

    ticket = await case.take()
    raw(1, due, active)
    generation = await case.publish(ticket)
    await _settled(case)
    assert not case.driver._guilds[TENANT].quiet
    assert not any("REPEATABLE READ" in sql for sql in case.sql)
    assert await case.evidence() is None

    raw(2, False, 0)
    first = await _installed(case, generation)
    raw(3, due, active)
    await case.step_to(5)
    await _settled(case)
    assert not any("FOR UPDATE" in sql for sql in case.sql)
    assert (await case.evidence()).confirmed_at == first.confirmed_at

    raw(4, False, 0)

    async def renewed():
        row = await case.evidence()
        return row if row and row.confirmed_at > first.confirmed_at else None

    assert (await case.wait_for(renewed)).certification == first.certification


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("mirror_active", 1),
        ("raw_due", True),
        ("raw_active", 1),
        ("retirement_due", True),
        ("retirement_active", 1),
        ("closure_due", True),
        ("closure_active", 1),
    ],
)
def test_each_writer_state_independently_prevents_quiet(field, value):
    handle = ActiveHandle(7, guilds=(fake.GUILD,))
    state = handle.writers[TENANT]
    guild = proof._Guild(fake.GUILD, TENANT)
    assert not guild.quiet
    guild.writers = state
    assert guild.quiet
    guild.writers = replace(state, **{field: value})
    assert not guild.quiet


async def test_mirror_compares_every_human_and_normalizes_everyone(installation):
    case = installation
    async with case.sessions.begin() as session:
        await replace_members(
            session,
            tenant_id=TENANT,
            workspace_name="example",
            now=case.started,
            members={
                m["user"]["id"]: MemberState(False, tuple(m["roles"]))
                for m in case.server.members
                if not m["user"]["bot"] and m["user"]["id"] != "30"
            },
        )
    generation = await case.publish(await case.take())

    async def compared():
        return any("workspace_member_sync" in sql for sql in case.sql)

    await case.wait_for(compared)

    async def handled():
        state = case.driver._guilds[TENANT]
        return state.last_refusal == ("mirror", None, None) or state.proof is not None

    await case.wait_for(handled)
    assert await case.evidence() is None, "the missing outsider prevents any grant"
    async with case.sessions.begin() as session:
        await replace_members(
            session,
            tenant_id=TENANT,
            workspace_name="example",
            now=case.started,
            members={
                m["user"]["id"]: MemberState(False, tuple(m["roles"]))
                for m in case.server.members
                if not m["user"]["bot"]
            },
        )
    case.server.members[0]["roles"].append(str(fake.GUILD))
    row = await case.confirm(await case.publish(await case.take()))
    assert row.generation == generation + 1, (
        "implicit everyone role is normalized for the complete roster"
    )


async def test_compare_is_one_snapshot_and_grant_is_fresh_read_committed(installation, monkeypatch):
    case = installation
    actual_rows = proof.list_channel_facts
    actual_grant = proof.grant
    observations = []

    async def observe(session, label):
        result = await session.execute(
            text(
                "SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only'), txid_current()"
            )
        )
        observations.append((label, tuple(result.one())))

    async def channel_facts(session, **kwargs):
        await observe(session, "ordinary rows")
        return await actual_rows(session, **kwargs)

    actual_raw = proof.raw_facts_in

    async def raw_facts(session, tenant):
        await observe(session, "raw facts")
        return await actual_raw(session, tenant)

    async def grant_in(session, **kwargs):
        await observe(session, "grant")
        return await actual_grant(session, **kwargs)

    monkeypatch.setattr(proof, "list_channel_facts", channel_facts)
    monkeypatch.setattr(proof, "raw_facts_in", raw_facts)
    monkeypatch.setattr(proof, "grant", grant_in)
    generation = await case.publish(await case.take())

    async def checked():
        return any(label == "grant" for label, _ in observations) or (
            case.driver._guilds[TENANT].last_refusal is not None
        )

    await case.wait_for(checked)
    assert [(label, value[:2]) for label, value in observations] == [
        ("raw facts", ("repeatable read", "on")),
        ("ordinary rows", ("repeatable read", "on")),
        ("grant", ("read committed", "off")),
    ], "comparing uses read-only repeatable read and grant uses a fresh writable transaction"
    assert observations[0][1][2] == observations[1][1][2] != observations[2][1][2], (
        "both comparison reads use the same transaction, separate from the grant"
    )
    assert (await case.confirm(generation)).generation == generation


async def test_new_grant_clears_older_failed_withdrawal(installation, monkeypatch):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    real_withdraw = proof.withdraw
    cutoffs = []

    async def fail_once(session, *, tenant_id, certification):
        cutoffs.append(certification)
        if len(cutoffs) == 1:
            raise ConnectionError
        return await real_withdraw(session, tenant_id=tenant_id, certification=certification)

    monkeypatch.setattr(proof, "withdraw", fail_once)
    case.handle.invalidate(TENANT, "raw_failed")
    await case.applied()
    second = await case.confirm(await case.publish(await case.take()))
    assert second.certification > first.certification
    await case.advance(2)

    async def passed_retries():
        return case.driver._guilds[TENANT].withdraw_through is None

    await case.wait_for(passed_retries)
    assert cutoffs == [first.certification], (
        "acknowledging a newer grant clears the obsolete withdrawal"
    )
    assert (await case.evidence()).certification == second.certification


async def test_withdrawal_keeps_highest_submitted_number(installation, monkeypatch):
    case = installation
    ticket = await case.take()
    statement_finished = PhaseGate()
    actual_grant = proof.grant

    async def wait_after_statement(session, **kwargs):
        result = await actual_grant(session, **kwargs)
        await statement_finished.hold()
        return result

    monkeypatch.setattr(proof, "grant", wait_after_statement)
    await case.publish(ticket)
    try:
        await statement_finished.wait()
        assert case.offers[-1].allocation.k > ticket.allocation.k, (
            "a newer unused allocation exists"
        )
        case.handle.invalidate(TENANT, "raw_failed")
    finally:
        statement_finished.release()
    row = await case.withdrawn()
    assert row.certification == ticket.allocation.k, (
        "withdrawal covers the highest submitted certification only"
    )


async def test_report_cannot_restore_failed_ownership(installation):
    case = installation
    initial = await case.confirm(await case.publish(await case.take()))
    case.handle.ownership_probe_failed()
    assert (await case.withdrawn()).certification == initial.certification
    case.handle.verified_owner_key = case.handle.owner_key
    before = len(case.sql)
    case.handle._emit_report()
    await case.applied()
    await case.several_passes()
    assert not any("nextval" in statement for statement in case.sql[before:]), (
        "a complete healthy report cannot restore failed ownership"
    )
    assert case.handle.take_ready_allocation(fake.GUILD, TENANT) is None
    case.handle.ownership_restored()
    assert (await case.take()).allocation.k > initial.certification


@pytest.mark.parametrize("stalled", ["gateway", "worker"])
async def test_service_gap_precedes_overdue_renewal(installation, monkeypatch, stalled):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    if stalled == "gateway":
        await case.advance(5.1)
    else:
        watchdog = proof.SignedProof._watchdog
        entered = asyncio.Event()
        completed = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def stall(driver):
            loop.call_soon_threadsafe(entered.set)
            release.wait()
            watchdog(driver)
            loop.call_soon_threadsafe(completed.set)

        monkeypatch.setattr(proof.SignedProof, "_watchdog", stall)
        case.steps.loop.call_soon_threadsafe(case.driver._watchdog)
        try:
            async with asyncio.timeout(HANG_S):
                await entered.wait()
            for _ in range(5):
                await case.advance(1, service=False)
            await case.advance(0.1, service=False)
        finally:
            release.set()
        async with asyncio.timeout(HANG_S):
            await completed.wait()
        monkeypatch.setattr(proof.SignedProof, "_watchdog", watchdog)
    tombstone = await case.withdrawn()
    assert tombstone.certification == first.certification, (
        "a service gap withdraws before overdue renewal"
    )
    assert not any(
        "UPDATE discord_signed_evidence AS proof SET confirmed_at" in sql for sql in case.sql
    )


async def test_eligibility_change_after_read_cannot_move_confirmation_past_loss(
    installation, monkeypatch
):
    case = installation
    ticket = await case.take()
    actual_eligible = proof.SignedProof._eligible
    gate = PhaseGate()

    async def pause(driver, *args):
        roles = await actual_eligible(driver, *args)
        if driver._phase == "grant":
            await gate.hold()
        return roles

    monkeypatch.setattr(proof.SignedProof, "_eligible", pause)
    generation = await case.publish(ticket)
    try:
        await gate.wait()
        loss_at = case.started + timedelta(seconds=3)
        await case.primary.set(loss_at)
        await case.switch("off")
    finally:
        gate.release()
    row = await case.confirm(generation)
    assert row.confirmed_at == case.started < loss_at, (
        "the frozen confirmation precedes the eligibility loss"
    )


async def _install_reader(case):
    policy = TenantAccessPolicy(
        **from_yaml_spaces(
            {
                "north": {
                    "member_roles": list(ROLES[0]),
                    "rooms": ["1"],
                    "mcp_servers": ["tools"],
                }
            }
        ),
        internal_role_ids=ROLES[0],
        team_role_ids=ROLES[1],
        team_room_ids=ROLES[2],
    )
    async with case.sessions.begin() as session:
        tenant = await proof.get_tenant(session, TENANT)
        account = await make_account(session, tenant=tenant)
        await set_access_policy(session, tenant_id=TENANT, policy=policy)
        await put_named_spaces(session, tenant_id=TENANT, rooms={"north": ("1",)})
    return CallPlace(
        TENANT,
        "turn",
        "discord",
        "channel",
        account.id,
        "11",
        "1",
        "5",
        public_thread=True,
        attended=True,
    )


@asynccontextmanager
async def _room_reader(case, db_preflight):
    engine = case.primary.engine(worker.WorkerConfig(db_preflight.url, (), True, 1), 2.0)
    sessions = async_sessionmaker(engine, autoflush=False, expire_on_commit=False)
    operation = Operation(
        "agent_example", "tools", "https://app.example/mcp-identity/tools", "read"
    )

    async def candidate(caller):
        async with read_only_snapshot(sessions) as session:
            return await signed_evidence_in(session, caller=caller, operation=operation)

    async def confirm(value):
        async with sessions.begin() as session:
            return await confirm_signed_evidence(session, candidate=value)

    try:
        yield candidate, confirm
    finally:
        await engine.dispose()


@pytest.mark.parametrize("initial", [0, 32], ids=["gain", "loss"])
@pytest.mark.parametrize("source", ["role", "inventory", "audit"])
async def test_manage_server_change_withdraws_authorizing_publication(
    installation, db_preflight, monkeypatch, initial, source
):
    case = installation
    caller = await _install_reader(case)
    case.server.threads.append(_thread())
    base = fake.VIEW_BIT | fake.READ_BIT
    original = base | initial
    changed = base | (32 ^ initial)
    case.server.roles[fake.CORE] = original
    case.server.roles[fake.BOT_ROLE] = 40
    first = await _fresh(case)
    guild = case.driver._guilds[TENANT]

    def role(bits, target=fake.CORE):
        return {
            "guild_id": G,
            "role": {"id": str(target), "permissions": str(bits)},
        }

    def report(old, new):
        if source == "role":
            return "GUILD_ROLE_UPDATE", role(new)
        if source == "inventory":
            body = case.server.payload("guild", {})
            for item in body["roles"]:
                if item["id"] == str(fake.CORE):
                    item["permissions"] = str(new)
            return "GUILD_UPDATE", body
        return "GUILD_AUDIT_LOG_ENTRY_CREATE", _audit(
            31, str(fake.CORE), ("permissions", str(old), str(new))
        )

    async with _room_reader(case, db_preflight) as (candidate, confirm):
        old = await candidate(caller)
        assert isinstance(old, EvidenceCandidate), old
        assert old.facts.asker_id == "11"
        assert old.facts.asker_platform_admin is bool(initial)
        accepted = await confirm(old)
        assert isinstance(accepted, SignedEvidence), accepted
        assert accepted.asker_platform_admin is bool(initial)

        await _assert_effect(case, first, "GUILD_ROLE_UPDATE", role(41, fake.BOT_ROLE), "no")
        room = deepcopy(case.server.channels[0])
        room["permission_overwrites"][0]["allow"] = "32"
        await _assert_effect(case, first, "CHANNEL_UPDATE", dict(room, guild_id=G), "no")

        name, payload = report(original, changed)
        frame = json.dumps({"op": 0, "t": name, "s": 2, "d": payload})
        projection = case.driver._projections[fake.GUILD]
        assert proof.classify_frame(frame, case.driver._projections) == (
            proof.EventEffect(fake.GUILD, "yes"),
        ), f"{source} must detect the Manage Server change before renewal"

        gate = PhaseGate()
        actual_renew = proof.renew

        async def held(session, **kwargs):
            result = await actual_renew(session, **kwargs)
            await gate.hold()
            return result

        monkeypatch.setattr(proof, "renew", held)
        await case.step_to(4)
        await case.advance(1, settle=False)
        try:
            await gate.wait_at(case, f"renewal before {source} change")
            assert guild.submitted == first.certification
            assert case.driver._projections[fake.GUILD] is projection
            case.handle.frame(frame)
            name, payload = report(changed, original)
            case.dispatch(name, payload)
        finally:
            gate.release()
        monkeypatch.setattr(proof, "renew", actual_renew)
        await _settled(case)
        assert guild.proof is None and guild.submitted is None
        assert not case.driver._projections
        tombstone = await case.withdrawn()
        assert tombstone.certification == first.certification
        assert isinstance(await confirm(old), EvidenceRefused)
        assert isinstance(await candidate(caller), EvidenceRefused)

        case.server.roles[fake.CORE] = changed
        next_ticket = await case.take()
        assert next_ticket.allocation.k > first.certification
        second = await _installed(case, await case.publish(next_ticket))
        assert second.generation == first.generation + 1
        updated = await candidate(caller)
        assert isinstance(updated, EvidenceCandidate), updated
        assert updated.facts.certification == second.certification
        assert updated.facts.asker_platform_admin is not bool(initial)
        accepted = await confirm(updated)
        assert isinstance(accepted, SignedEvidence), accepted
        assert accepted.asker_platform_admin is not bool(initial)
        assert isinstance(await confirm(old), EvidenceRefused)


@pytest.mark.parametrize(
    "path",
    ["reply", "update", "interaction", "resolved", "resolved_message", "thread"],
)
async def test_unprojected_archived_thread_pauses_until_fresh_publication(installation, path):
    case = installation
    case.server.threads.append(_thread())
    first = await _fresh(case)

    for thread in (
        _thread("3", kind=12, archived=True),
        _thread("9"),
    ):
        name, payload = _nested(path, thread)
        await _assert_effect(case, first, name, payload, "no")

    bare = {
        "guild_id": G,
        "id": "800",
        "channel_id": "1",
        "message_reference": {"channel_id": "9", "message_id": "801"},
    }
    await _assert_effect(case, first, "MESSAGE_CREATE", bare, "no")

    name, payload = _nested(path, _thread(archived=True))
    first = await _assert_effect(case, first, name, payload, "yes")

    name, payload = _nested(path, _thread("9", archived=True))
    for _ in range(2):
        before = case.server.reads["guild"]
        previous = first
        first = await _assert_effect(case, previous, name, payload, "unknown")
        assert case.server.reads["guild"] == before + 1
        assert first.generation == previous.generation + 1
        assert first.certification > previous.certification
        assert case.clock.now == 0.0


@pytest.mark.parametrize(
    ("parents", "present", "expected"),
    [
        (["99"], False, "unknown"),
        (["99"], True, "unknown"),
        (["6", "99"], False, "unknown"),
        (["6", "99"], True, "unknown"),
        (["8"], False, "unknown"),
        (["5"], False, "unknown"),
        (["3"], False, "unknown"),
        ([], False, "no"),
        (None, False, "yes"),
        (None, True, "no"),
        (["6"], False, "yes"),
        (["6"], True, "no"),
        (["1"], False, "no"),
    ],
)
async def test_thread_list_unknown_parent_withdraws_even_with_known_threads(
    installation, parents, present, expected
):
    case = installation
    case.server.channels.append({**deepcopy(case.server.channels[0]), "id": "6", "name": "another"})
    known = _thread(parent="6")
    case.server.threads.append(known)
    first = await _fresh(case)
    assert case.driver._projections[fake.GUILD].channels["5"][:2] == (11, "6")
    payload = {
        "guild_id": G,
        "threads": [deepcopy(known)] if present else [],
        "members": [],
    }
    if parents is not None:
        payload["channel_ids"] = parents
    await _assert_effect(case, first, "THREAD_LIST_SYNC", payload, expected)


@pytest.mark.parametrize(
    ("case_name", "expected"),
    [
        ("reply", "yes"),
        ("interaction", "yes"),
        ("resolved_archive", "yes"),
        ("audit_type", "yes"),
        ("audit_channel_missing", "unknown"),
        ("audit_role_missing", "unknown"),
        ("audit_topic", "no"),
        ("integration_null_role", "no"),
        ("audit_null_actor", "no"),
    ],
)
async def test_stricter_classifier_results_drive_worker_invalidation(
    installation, case_name, expected
):
    case = installation
    case.server.threads.append(_thread())
    first = await _fresh(case)
    reported = _message(1, fake.FRIEND)
    name, payload = {
        "reply": (
            "MESSAGE_CREATE",
            {
                "guild_id": G,
                "id": "903",
                "channel_id": "1",
                "referenced_message": reported,
            },
        ),
        "interaction": ("INTERACTION_CREATE", _interaction(message=reported)),
        "resolved_archive": _nested("resolved_message", _thread(archived=True)),
        "audit_type": (
            "GUILD_AUDIT_LOG_ENTRY_CREATE",
            _audit(11, "1", ("type", 0, 5)),
        ),
        "audit_channel_missing": (
            "GUILD_AUDIT_LOG_ENTRY_CREATE",
            _audit(11, "1"),
        ),
        "audit_role_missing": (
            "GUILD_AUDIT_LOG_ENTRY_CREATE",
            _audit(31, str(fake.CORE)),
        ),
        "audit_topic": (
            "GUILD_AUDIT_LOG_ENTRY_CREATE",
            {**_audit(11, "1", ("topic", "old", "new")), "user_id": "11"},
        ),
        "integration_null_role": (
            "INTEGRATION_UPDATE",
            {"id": "20", "guild_id": G, "role_id": None},
        ),
        "audit_null_actor": (
            "GUILD_AUDIT_LOG_ENTRY_CREATE",
            _audit(11, "1", ("topic", "old", "new")),
        ),
    }[case_name]
    await _assert_effect(case, first, name, payload, expected)


async def test_ticket_callback_identity_and_abandonment(installation, monkeypatch):
    case = installation
    inbox = case.handle.inbox
    offer = inbox.offer
    delivered = []

    def mismatch(notice):
        if notice.kind == "published" and notice.payload.ticket is not None:
            delivered.append(notice.payload.ticket)
            payload = replace(notice.payload, ticket=replace(notice.payload.ticket))
            notice = replace(notice, payload=payload)
        return offer(notice)

    monkeypatch.setattr(inbox, "offer", mismatch)
    ticket = await case.take()
    before = len(case.sql)
    await case.publish(ticket)
    await case.applied()
    await case.several_passes()
    assert delivered == [ticket], "the parsed reservation was handed over by the ordinary publisher"
    assert not any("REPEATABLE READ" in statement for statement in case.sql[before:]), (
        "publication cannot borrow the exact take"
    )
    assert case.driver._projections == {}, "an unmatched ticket supplies no projection"


async def test_duplicate_parsed_notice_clears_the_entire_take(installation):
    case = installation
    ticket = await case.take()
    await _settled(case)
    for _ in range(2):
        case.handle._offer("parsed", fake.GUILD, TENANT, ticket)
    await _settled(case)
    guild = case.driver._guilds[TENANT]
    assert (guild.taken, guild.parsed) == (None, False)


@pytest.mark.parametrize(
    ("defect", "expected", "wait"),
    [
        ("off", ("ineligible", "spaces_not_on"), 5.0),
        ("shadow", ("ineligible", "spaces_not_on"), 5.0),
        ("unreadable", ("policy", "unreadable"), 5.0),
        ("checkout", ("database", "eligibility"), 1.0),
        ("engine_checkout", ("database", "eligibility"), 1.0),
        ("policy", ("database", "eligibility"), 1.0),
        ("feature", ("database", "eligibility"), 1.0),
        ("timeout", ("timeout", "eligibility"), 1.0),
    ],
)
async def test_failed_eligibility_refresh_withdraws_active_proof(
    installation, monkeypatch, defect, expected, wait
):
    case = installation
    first = await _fresh(case)
    guild = case.driver._guilds[TENANT]
    refusals = _record_refusals(monkeypatch)
    original_policy = proof.load_access_policy_and_revision
    original_feature = proof.spaces_on
    original_sessions = case.driver.sessions

    async def failing_policy(session, *, tenant_id):
        if defect == "unreadable":
            raise proof.AccessPolicyUnreadable(tenant_id=tenant_id)
        raise ConnectionError

    async def failing_feature(session, tenant_id):
        if defect == "timeout":
            raise TimeoutError
        raise ConnectionError

    def checkout_failure(*args, **kwargs):
        if case.driver._phase == "allocate":
            raise ConnectionError
        return original_sessions(*args, **kwargs)

    def fail_checkout(connection, record, proxy):
        if case.driver._phase == "allocate":
            raise ConnectionError

    if defect in ("off", "shadow"):
        await case.switch(defect)
    elif defect == "checkout":
        monkeypatch.setattr(case.driver, "sessions", checkout_failure)
    elif defect == "engine_checkout":
        event.listen(
            original_sessions.kw["bind"].sync_engine,
            "checkout",
            fail_checkout,
            once=True,
        )
    elif defect in ("policy", "unreadable"):
        monkeypatch.setattr(proof, "load_access_policy_and_revision", failing_policy)
    else:
        monkeypatch.setattr(proof, "spaces_on", failing_feature)

    case.handle.writers_changed(
        TENANT, replace(case.handle.writers[TENANT], raw_active=1, raw_version=1)
    )
    await case.step_to(5)

    async def failed():
        return any(item[:3] == ("allocate", *expected) for item in refusals)

    await case.wait_for(failed)
    assert (await case.withdrawn()).certification == first.certification
    await _settled(case)
    assert guild.proof is None
    assert guild.roles is None
    assert guild.offered is None and guild.refresh_due == proof._NEVER
    assert guild.allocate_due == 5.0 + wait
    assert not case.driver._projections

    monkeypatch.setattr(case.driver, "sessions", original_sessions)
    monkeypatch.setattr(proof, "load_access_policy_and_revision", original_policy)
    monkeypatch.setattr(proof, "spaces_on", original_feature)
    if defect in ("off", "shadow"):
        await case.switch("on")

    before_sql = len(case.sql)
    before_allocations = _allocation_count(case)
    deadline = guild.allocate_due
    for n in range(3):
        case.dispatch("MESSAGE_CREATE", _message(n, fake.CORE))
        case.handle._emit_report()
        await _settled(case)
        assert guild.allocate_due == deadline
        assert len(case.sql) == before_sql

    await case.step_to(deadline - 0.125)
    case.dispatch("MESSAGE_CREATE", _message(10, fake.CORE))
    await _settled(case)
    assert len(case.sql) == before_sql
    assert _allocation_count(case) == before_allocations
    await case.step_to(deadline)
    await _settled(case)
    assert _allocation_count(case) == before_allocations + 1
    assert guild.offered is not None
    assert guild.proof is None


async def test_frozen_clock_never_moves_during_commit_or_lock_wait(installation):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))

    async def waiting_for_row():
        return any("FOR UPDATE" in statement for statement in case.sql)

    async with case.sessions.begin() as holder:
        await holder.execute(
            text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id = :tenant FOR UPDATE"),
            {"tenant": TENANT},
        )
        await case.advance(3)
        await case.advance(2, settle=False)
        await case.wait_for(waiting_for_row)
        await case.primary.set(case.started + timedelta(seconds=8))

    async def read_advanced():
        row = await case.evidence()
        return row if row and row.confirmed_at and row.confirmed_at > first.confirmed_at else None

    after = await case.wait_for(read_advanced)
    assert after.confirmed_at == case.started + timedelta(seconds=5), (
        "a positive timestamp stays frozen while the proof row is locked"
    )
    assert (
        after.scan_started_at == first.scan_started_at
        and after.certification == first.certification
    )


async def test_unknown_positive_result_is_never_retried(installation, monkeypatch):
    case = installation
    exit_observations = []
    actual_exit = proof.SignedProof._exit

    async def commit_then_fail(stack, error):
        await actual_exit(stack, error)
        if case.driver._phase == "grant" and error is None:
            exit_observations.append(case.driver._guilds[TENANT].proof)
            raise ConnectionError

    monkeypatch.setattr(proof.SignedProof, "_exit", staticmethod(commit_then_fail))
    ticket = await case.take()
    await case.publish(ticket)
    tombstone = await case.withdrawn()
    assert exit_observations == [None], "an unacknowledged grant never becomes locally renewable"
    assert tombstone.certification == ticket.allocation.k
    await case.advance(3)
    await case.advance(2)
    await case.applied()
    assert len(exit_observations) == 1, "an uncertain grant is never submitted a second time"


@pytest.mark.parametrize("history", ["rejected", "maintenance", "gap"])
async def test_lost_worker_cannot_recover_from_healthy_reports(installation, monkeypatch, history):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    inbox = case.handle.inbox
    offer = inbox.offer
    issued = case.handle.issued
    rejected = []

    def reject_writer(notice):
        if notice.kind == "writers_changed":
            rejected.append(notice.n)
            return history == "gap"
        return offer(notice)

    async def inspect_loss():
        case.driver._observe_loss()
        guild = case.driver._guilds[TENANT]
        return case.driver._lost, guild.withdraw_through, guild.withdraw_due

    async def run_on_worker(operation):
        future = asyncio.run_coroutine_threadsafe(operation, case.steps.loop)
        return await asyncio.wait_for(asyncio.wrap_future(future), HANG_S)

    with monkeypatch.context() as patch:
        patch.setattr(inbox, "offer", reject_writer)
        patch.setattr(case.steps, "wake", lambda: None)
        case.handle.writers_changed(TENANT, replace(case.handle.writers[TENANT], raw_version=1))
        assert rejected == [issued + 1]
        assert case.handle.issued == issued + 1
        if history == "gap":
            assert case.handle.lost_through == 0 and not inbox.lost
            case.dispatch("MESSAGE_CREATE", _message(1, fake.CORE))
            await run_on_worker(case.driver._drain())
            assert case.driver._lost, "the later number exposes the silently omitted writer"
        else:
            assert case.handle.lost_through == issued + 1, (
                "the rejected writer records loss before any later notice"
            )
            if history == "maintenance":
                assert await run_on_worker(inspect_loss()) == (True, first.certification, 0.0)
                await run_on_worker(case.maintain_once(case.driver))
                row = await case.evidence()
                assert row is not None
                assert (row.certification, row.generation, row.confirmed_at) == (
                    first.certification,
                    None,
                    None,
                ), "one maintenance opportunity withdraws the retained certification"
                assert row.scan_started_at is None
    case.steps.wake()
    assert (await case.withdrawn()).certification == first.certification
    requests = inbox.requested_report
    after_loss = len(case.sql)
    case.handle._emit_report()
    await case.advance(3)
    await case.several_passes()
    assert inbox.lost and inbox.requested_report == requests, (
        "healthy service never resets observation loss"
    )
    assert not any("nextval" in statement for statement in case.sql[after_loss:]), (
        "a lost worker allocates nothing after healthy reports"
    )
    assert case.handle.take_ready_allocation(fake.GUILD, TENANT) is None


async def test_owner_replacement_cannot_renew_old_publication(installation):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    async with case.sessions.begin() as session:
        await session.execute(
            text("UPDATE discord_gateway_lease SET acquired_at=:acquisition WHERE id=1"),
            {"acquisition": case.started + timedelta(seconds=1)},
        )
    await case.advance(3)
    await case.advance(2)
    assert (await case.withdrawn()).certification == first.certification, (
        "a later acquisition under the same owner key cannot renew the old publication"
    )
    ticket = await case.take()
    assert first.scan_started_at < ticket.allocation.S, (
        "fresh sampling observes the later acquisition"
    )


async def test_owner_reacquisition_requires_a_new_scan(installation):
    case = installation
    handle = case.handle
    guild = case.driver._guilds[TENANT]
    first = await _fresh(case)
    old = await case.take()
    await _settled(case)
    old_epoch = guild.epoch
    old_socket = handle.socket_epoch
    owner = handle.owner_key

    handle.ownership_probe_failed()
    handle.ownership_discarding()
    await _settled(case)
    assert guild.proof is None
    assert guild.taken is None
    assert (await case.withdrawn()).certification == first.certification

    acquired = case.started + timedelta(seconds=1)
    async with case.sessions.begin() as session:
        await session.execute(
            text("""
                UPDATE discord_gateway_lease SET acquired_at=:acquired
                WHERE id=1 AND holder_owner_key=:owner
            """),
            {"acquired": acquired, "owner": owner},
        )

    await case.step_to(2)
    handle.verified_owner_key = owner
    handle._emit_report()
    await _settled(case)
    assert case.driver._owner_key is None
    assert handle.take_ready_allocation(fake.GUILD, TENANT) is None

    bot = handle.bot
    handle.gateway_changed(replace(handle.gateway_state, connected=False))
    socket = DiscordWebSocket(_SocketTransport(), loop=asyncio.get_running_loop())
    socket.shard_id = 0
    bot._connection._update_references(socket)
    bot.ws = socket
    socket.log_receive(json.dumps({"op": 0, "t": "RESUMED", "s": 2, "d": {}}))
    handle.gateway_changed(
        replace(
            handle.gateway_state,
            connected=True,
            leased=True,
            hook_current=True,
            socket_epoch=handle.socket_epoch,
        )
    )
    handle.ownership_restored()
    await _settled(case)
    assert handle.owner_key == owner
    assert handle.socket_epoch > old_socket
    assert guild.epoch > old_epoch
    assert guild.proof is None
    assert guild.taken is None
    assert not case.driver._projections

    before = len(case.sql)
    await case.publish(old)
    await _settled(case)
    assert (await case.evidence()).confirmed_at is None
    assert not any("REPEATABLE READ" in sql for sql in case.sql[before:])

    ticket = await case.take()
    assert ticket.allocation.owner_key == owner
    assert ticket.allocation.socket_epoch == handle.socket_epoch
    assert ticket.allocation.S > acquired  # noqa: SIM300 -- the allocation's S is the subject
    assert ticket.allocation.k > first.certification
    second = await _installed(case, await case.publish(ticket))
    assert second.certification == ticket.allocation.k
    assert second.generation > first.generation


@pytest.mark.parametrize("protected", ["DISCOVERABLE", "PREVIEW_ENABLED"])
async def test_preview_transitions_withdraw_and_recover(installation, monkeypatch, protected):
    case = installation
    fields = {"features": []}
    actual_payload = case.server.payload

    def payload(route, params):
        result = actual_payload(route, params)
        if route == "guild":
            result.update(fields)
        return result

    monkeypatch.setattr(case.server, "payload", payload)
    first = await case.confirm(await case.publish(await case.take()))
    for features in ([protected], []):
        fields["features"] = features
        case.dispatch("GUILD_UPDATE", case.server.payload("guild", {}))
        await case.applied()
        assert case.driver._projections == {}, (
            "both directions of a protected feature change pause qualification"
        )
        assert (await case.withdrawn()).certification == first.certification
        first = await case.confirm(await case.publish(await case.take()))


@pytest.mark.parametrize(
    "crossing",
    [
        "same_role",
        "same_member",
        "thread_inventory",
        "profile",
        "harmless",
        "unrelated",
    ],
)
async def test_replacement_scan_cannot_borrow_its_predecessors_no(
    installation, monkeypatch, crossing
):
    case = installation
    thread = _thread()
    case.server.threads.append(thread)

    first = await _fresh(case)
    await _settled(case)
    guild = case.driver._guilds[TENANT]
    predecessor = guild.proof
    projection = case.driver._projections[fake.GUILD]
    epoch = guild.epoch
    if crossing == "thread_inventory":
        case.server.threads.append(_thread("9"))

    ticket = await case.take()
    await _settled(case)
    unused = guild.offered
    assert unused is not None
    grants = []
    actual = proof.grant

    async def record(session, **kwargs):
        grants.append(kwargs["sample"].certification)
        return await actual(session, **kwargs)

    monkeypatch.setattr(proof, "grant", record)
    protected = crossing not in ("harmless", "unrelated")

    async def receive():
        if crossing == "same_role":
            name, payload = "GUILD_ROLE_UPDATE", _role_update(fake.VIEW_BIT | fake.READ_BIT)
        elif crossing == "same_member":
            name, payload = "MESSAGE_CREATE", _message(1, fake.CORE)
        elif crossing == "thread_inventory":
            name, payload = (
                "THREAD_LIST_SYNC",
                {
                    "guild_id": G,
                    "channel_ids": ["1"],
                    "threads": [deepcopy(thread)],
                    "members": [],
                },
            )
        elif crossing == "profile":
            name, payload = (
                "PRESENCE_UPDATE",
                {
                    "guild_id": G,
                    "user": {"id": "99", "bot": True},
                },
            )
        elif crossing == "unrelated":
            name, payload = "MESSAGE_CREATE", dict(_message(1, fake.FRIEND), guild_id="4999")
        else:
            name, payload = "TYPING_START", _typing()

        if crossing != "unrelated":
            _frame_effect(case, name, payload, "no")
        else:
            case.dispatch(name, payload)
        await _settled(case)
        assert guild.proof is predecessor
        assert case.driver._projections[fake.GUILD] is projection
        assert guild.epoch == epoch
        assert guild.offered is unused
        assert guild.withdraw_through is None
        assert (await case.evidence()).certification == first.certification
        if protected:
            assert guild.taken is None and not guild.parsed
            case.dispatch("TYPING_START", _typing())
            await _settled(case)
            assert guild.taken is None
        else:
            assert guild.taken is not None and guild.taken.ticket is ticket

    generation = await case.publish(ticket, before_commit=receive)
    await _settled(case)
    assert guild.publication.generation == generation
    if protected:
        assert grants == []
        assert guild.candidate is None
        assert not case.driver._projections
        assert (await case.withdrawn()).certification == first.certification
        assert TENANT not in case.handle.inbox._reservations
        fresh = await _fresh(case)
        assert fresh.generation == generation + 1
        assert grants == [fresh.certification]
    else:
        second = await _installed(case, generation)
        assert grants == [ticket.allocation.k]
        assert second.certification == ticket.allocation.k


def test_profile_ignored_by_predecessor_can_contradict_replacement():
    old = CertifiedProjection(
        "4000",
        "10",
        "40",
        {"4000": 0},
        {"10": (False, ()), "40": (True, ())},
        {},
        ScanFacts({}, ()),
    )
    new = replace(old, members={**old.members, "99": (False, ())})
    frame = json.dumps(
        {
            "op": 0,
            "s": 2,
            "t": "PRESENCE_UPDATE",
            "d": {"guild_id": G, "user": {"id": "99", "bot": True}},
        }
    )
    assert proof.classify_frame(frame, {fake.GUILD: old}) == (proof.EventEffect(fake.GUILD, "no"),)
    assert proof.classify_frame(frame, {fake.GUILD: new}) == (
        proof.EventEffect(fake.GUILD, "unknown"),
    )
    assert proof.classify_frame(frame, {}) == (proof.EventEffect(fake.GUILD, "unknown"),)


async def test_replacement_crossed_before_parse_cannot_be_restored(installation, monkeypatch):
    case = installation
    first = await _fresh(case)
    guild = case.driver._guilds[TENANT]
    ticket = await case.take()
    await _settled(case)
    assert guild.taken is not None and not guild.parsed
    grants = []
    actual = proof.grant

    async def record(session, **kwargs):
        grants.append(kwargs["sample"].certification)
        return await actual(session, **kwargs)

    monkeypatch.setattr(proof, "grant", record)
    for _ in range(2):
        case.dispatch("GUILD_ROLE_UPDATE", _role_update(fake.VIEW_BIT | fake.READ_BIT))
    await _settled(case)
    assert guild.taken is None and not guild.parsed
    assert guild.proof is not None

    await case.publish(ticket)
    await _settled(case)
    assert grants == []
    assert (await case.withdrawn()).certification == first.certification


@pytest.mark.parametrize("boundary", ["report", "statement", "acknowledgement"])
async def test_each_confirmation_boundary_rejects_crossing(installation, monkeypatch, boundary):
    case = installation
    gate = PhaseGate()
    grant_attempts = []
    actual_grant = proof.grant
    actual_exit = proof.SignedProof._exit
    original_report = case.handle._report
    seen_request = asyncio.Event()
    minimum = case.handle.inbox.requested_report + 1

    def stop_report(number):
        if boundary == "report" and case.driver._phase == "grant" and number >= minimum:
            seen_request.set()
            return
        original_report(number)

    async def pause_write(session, **kwargs):
        grant_attempts.append(kwargs["sample"].certification)
        if boundary == "report":
            loop.call_soon_threadsafe(decided.set)
        result = await actual_grant(session, **kwargs)
        if boundary == "statement":
            await gate.hold()
        return result

    async def pause_exit(stack, error):
        await actual_exit(stack, error)
        if boundary == "acknowledgement" and case.driver._phase == "grant" and error is None:
            await gate.hold()

    loop = asyncio.get_running_loop()
    decided = asyncio.Event()
    actual_sleep = proof.asyncio.sleep

    async def observe_wait(delay):
        driver = case.driver
        report = driver._report
        if (
            boundary == "report"
            and delay > 0
            and driver._phase == "grant"
            and report is not None
            and report.request < driver.inbox.requested_report
            and driver.processed == driver.inbox.head().issued
            and not grant_attempts
        ):
            loop.call_soon_threadsafe(decided.set)
            await gate.hold()
            return
        await actual_sleep(delay)

    monkeypatch.setattr(case.handle, "_report", stop_report)
    monkeypatch.setattr(proof, "grant", pause_write)
    monkeypatch.setattr(proof.SignedProof, "_exit", staticmethod(pause_exit))
    monkeypatch.setattr(proof.asyncio, "sleep", observe_wait)
    ticket = await case.take()
    await case.publish(ticket)
    if boundary == "report":
        try:
            async with asyncio.timeout(HANG_S):
                await decided.wait()
            assert grant_attempts == [], (
                "an empty FIFO cannot acknowledge the requested post-clock report"
            )
            async with asyncio.timeout(HANG_S):
                await seen_request.wait()
                await gate.wait()
            assert case.driver.processed == case.handle.issued
            case.handle.invalidate(TENANT, "raw_failed")
            monkeypatch.setattr(case.handle, "_report", original_report)
            case.handle._emit_report()
        finally:
            gate.release()
        await case.steps.idle()
        assert await case.evidence() is None, (
            "crossing before the fresh report prohibits submission"
        )
    else:
        try:
            await gate.wait()
            assert case.driver._projections == {}, "an unacknowledged write supplies no projection"
            case.handle.invalidate(TENANT, "raw_failed")
        finally:
            gate.release()
        assert (await case.withdrawn()).certification == ticket.allocation.k, (
            "crossing after submission requires a withdrawal through the exact attempt"
        )


async def test_phase_timeout_does_not_open_a_second_lane(installation, monkeypatch):
    case = installation
    loop = asyncio.get_running_loop()
    gate = PhaseGate()
    decided = asyncio.Event()
    closed = asyncio.Event()
    actual_snapshot = proof.read_only_snapshot
    sessions = case.driver.sessions
    actual_timeout = proof.asyncio.timeout
    phase = {}
    opened = []
    refusals = _record_refusals(monkeypatch)

    def controlled_timeout(delay):
        if case.driver._phase == "compare":
            limit = asyncio.timeout(None)
            phase["limit"] = limit
            return limit
        return actual_timeout(delay)

    @asynccontextmanager
    async def resistant_close(factory):
        try:
            async with actual_snapshot(factory) as session:
                yield session
                phase["close"] = asyncio.current_task()
                await gate.hold()
        finally:
            loop.call_soon_threadsafe(closed.set)

    def observe_shield(task):
        result = asyncio.shield(task)
        if task is phase.get("close") and phase["limit"].expired():
            loop.call_soon_threadsafe(decided.set)
        return result

    def observe_open(*args, **kwargs):
        close = phase.get("close")
        if close is not None and not close.done():
            opened.append(None)
            loop.call_soon_threadsafe(decided.set)
        return sessions(*args, **kwargs)

    monkeypatch.setattr(proof.asyncio, "timeout", controlled_timeout)
    monkeypatch.setattr(proof.asyncio, "shield", observe_shield)
    monkeypatch.setattr(proof, "read_only_snapshot", resistant_close)
    monkeypatch.setattr(case.driver, "sessions", observe_open)

    await case.publish(await case.take())
    try:
        await gate.wait()
        assert case.driver._failure_cause == "transaction_exit"
        case.handle.invalidate(TENANT, "raw_failed")
        case.steps.loop.call_soon_threadsafe(phase["limit"].reschedule, 0)
        async with asyncio.timeout(HANG_S):
            await decided.wait()
        assert opened == [], "the timed-out phase keeps the lane until its close finishes"
        assert not closed.is_set()
    finally:
        gate.release()
        if gate.future is not None:
            async with asyncio.timeout(HANG_S):
                await closed.wait()

    await case.steps.idle()
    assert ("compare", "timeout", "transaction_exit", "TimeoutError") in refusals
    assert await case.evidence() is None, "a timed-out comparison grants nothing"
    assert case.driver._guilds[TENANT].offered is not None, "the queued allocation runs after close"


@pytest.mark.parametrize(
    ("before", "after", "outcome"),
    [
        ((0, 0), (1, 1), "invalidate"),
        ((0, 0), (2, 0), "invalidate"),
        ((3, 2), (5, 0), "keep"),
        ((3, 2), (6, 1), "invalidate"),
        ((3, 2), (3, 2), "keep"),
        ((3, 1), (4, 1), "loss"),
        ((4, 0), (3, 0), "loss"),
        ((0, 0), (1, 0), "loss"),
    ],
)
async def test_mirror_transition_arithmetic_rejects_impossible_reports(before, after, outcome):
    handle = ActiveHandle(7, clock=Clock(), guilds=(fake.GUILD,))
    handle.writers[TENANT] = replace(
        handle.writers[TENANT], mirror_version=before[0], mirror_active=before[1]
    )
    handle.ownership_restored()
    inbox = handle.bind(asyncio.get_running_loop())
    driver = proof.SignedProof(worker.WorkerConfig("", (), True, 7), inbox, async_sessionmaker())
    driver._watchdog()
    assert driver._watchdog_handle is not None
    driver._watchdog_handle.cancel()
    try:
        await driver._drain()
        epoch = driver._guilds[TENANT].epoch
        handle.writers[TENANT] = replace(
            handle.writers[TENANT], mirror_version=after[0], mirror_active=after[1]
        )
        handle._emit_report()
        await driver._drain()
        assert inbox.lost is (outcome == "loss"), "an impossible report latches loss"
        assert (driver._guilds[TENANT].epoch > epoch) is (outcome != "keep"), (
            "a completed or current mirror entry ends the interval"
        )
    finally:
        handle.stop()


@pytest.mark.parametrize(
    "changes",
    [
        {"raw_due": True},
        {"raw_active": 1},
        {"retirement_due": True},
        {"retirement_active": 1},
        {"closure_due": True},
        {"closure_active": 1},
        {"raw_version": -1},
        {"ordinary_version": -1},
        {"raw_due": 1, "raw_version": 1},
        {"closure_due": 0, "ordinary_version": 1},
    ],
)
async def test_inconsistent_writer_report_latches_loss(installation, changes):
    case = installation
    first = await _fresh(case)
    case.handle.writers_changed(TENANT, replace(case.handle.writers[TENANT], **changes))
    assert (await case.withdrawn()).certification == first.certification
    assert case.handle.inbox.lost
    assert case.driver._lost
    assert not case.driver._projections


@pytest.mark.parametrize(
    "field",
    ["retirement_due", "retirement_active", "closure_due", "closure_active"],
)
async def test_writer_versions_cover_entry_exit_pop_and_uncertainty(installation, field):
    case = installation
    handle = case.handle
    guild = case.driver._guilds[TENANT]
    first = await _fresh(case)
    await _settled(case)
    before = _allocation_count(case)
    assert before == 2

    def writer(**changes):
        handle.writers_changed(TENANT, replace(handle.writers[TENANT], **changes))

    epoch = guild.epoch
    writer(raw_version=1, raw_due=True)
    await _settled(case)
    assert not guild.quiet
    assert guild.epoch == epoch
    writer(raw_version=2, raw_due=False)
    await _settled(case)
    assert guild.quiet and guild.epoch == epoch

    writer(raw_version=3, raw_due=True)
    writer(raw_version=4, raw_due=False, raw_active=1)
    await _settled(case)
    assert not guild.quiet and guild.epoch == epoch
    writer(raw_version=5, raw_active=0)
    await _settled(case)
    assert guild.quiet and guild.proof is not None
    assert _allocation_count(case) == before

    value = True if field.endswith("_due") else 1
    writer(ordinary_version=1, **{field: value})
    await _settled(case)
    assert not guild.quiet
    assert guild.epoch == epoch + 1
    assert guild.offered is None
    assert (await case.withdrawn()).certification == first.certification
    assert _allocation_count(case) == before

    for _ in range(3):
        handle._emit_report()
        await _settled(case)
        assert guild.epoch == epoch + 1
        assert _allocation_count(case) == before

    if field == "retirement_due":
        writer(ordinary_version=2, retirement_due=False, retirement_active=1)
        await _settled(case)
        writer(ordinary_version=3, retirement_due=True, retirement_active=0)
        await _settled(case)
        pending_epoch = guild.epoch
        for _ in range(3):
            handle._emit_report()
            await _settled(case)
        assert guild.epoch == pending_epoch
        assert _allocation_count(case) == before

    await case.step_to(6)
    await _settled(case)
    assert _allocation_count(case) == before

    writer(
        ordinary_version=handle.writers[TENANT].ordinary_version + 1,
        retirement_due=False,
        retirement_active=0,
        closure_due=False,
        closure_active=0,
    )
    await _settled(case)
    assert guild.quiet
    assert _allocation_count(case) == before + 1

    second = await _fresh(case)
    await _settled(case)
    assert second.certification > first.certification
    prior = _allocation_count(case)
    epoch = guild.epoch
    handle.writers[TENANT] = replace(
        handle.writers[TENANT],
        ordinary_version=handle.writers[TENANT].ordinary_version + 2,
    )
    handle._emit_report()
    await _settled(case)
    assert guild.epoch == epoch + 1
    assert (await case.withdrawn()).certification == second.certification
    assert _allocation_count(case) == prior + 1

    third = await _fresh(case)
    handle.invalidate(TENANT, "commit_uncertain")
    await _settled(case)
    assert guild.proof is None
    assert (await case.withdrawn()).certification == third.certification


@pytest.mark.parametrize("work", ["reload", "late_overlay", "skip", "cancel"])
async def test_any_mirror_entry_withdraws_until_fresh_qualification(installation, work):
    case = installation
    handle = case.handle
    guild = case.driver._guilds[TENANT]
    first = await _fresh(case)
    old = await case.take()
    await _settled(case)
    before = _allocation_count(case)
    epoch = guild.epoch

    handle.mirror_started(TENANT)
    await _settled(case)
    assert guild.epoch == epoch + 1
    assert guild.writers.mirror_active == 1
    assert guild.proof is None and guild.taken is None
    assert not case.driver._projections
    assert (await case.withdrawn()).certification == first.certification

    members = {
        member["user"]["id"]: MemberState(False, tuple(member["roles"]))
        for member in case.server.members
        if not member["user"]["bot"]
    }
    if work in ("reload", "late_overlay"):
        async with case.sessions.begin() as session:
            await replace_members(
                session,
                tenant_id=TENANT,
                members=members,
                workspace_name="example",
                now=case.started,
            )
    if work == "late_overlay":
        async with case.sessions.begin() as session:
            await apply_changes(
                session,
                tenant_id=TENANT,
                changes={"20": MemberState(False, (str(fake.CORE),))},
                now=case.started,
            )
        await _settled(case)
        assert guild.writers.mirror_active == 1

    await case.publish(old)
    await _settled(case)
    assert (await case.evidence()).confirmed_at is None
    assert _allocation_count(case) == before

    ok = work in ("reload", "late_overlay")
    handle.mirror_finished(TENANT, ok=ok, is_reload=True)
    await _settled(case)
    assert guild.writers.mirror_active == 0
    assert guild.writers.mirror_version == 2
    assert guild.proof is None
    assert _allocation_count(case) == before + 1
    if not ok:
        assert guild.epoch > epoch + 1

    if work == "late_overlay":
        await case.publish(await case.take())
        await _settled(case)
        assert (await case.evidence()).confirmed_at is None
        handle.mirror_started(TENANT)
        async with case.sessions.begin() as session:
            await apply_changes(
                session,
                tenant_id=TENANT,
                changes={"20": members["20"]},
                now=case.started,
            )
        handle.mirror_finished(TENANT, ok=True, is_reload=False)
        await _settled(case)
        assert guild.proof is None

    fresh = await _fresh(case)
    assert fresh.certification > first.certification
    assert fresh.generation > first.generation


async def test_primary_regression_ends_all_intervals(installation):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    await case.primary.set(case.started - timedelta(seconds=1))
    await case.take()
    assert (await case.withdrawn()).certification == first.certification, (
        "a backward primary clock ends the interval and withdraws its proof"
    )
    assert case.offers[-1].allocation.k == first.certification + 1, (
        "no allocation is offered until the primary clock passes its high-water mark"
    )
    await case.advance(1)
    recovered_at = case.started + timedelta(seconds=1)
    ticket = await case.take()
    assert recovered_at == ticket.allocation.S, "a later reading recovers allocation"


def test_cutoff_completion_preserves_a_higher_pending_number():
    guild = proof._Guild(fake.GUILD, TENANT, withdraw_through=5, withdraw_due=1.0)
    proof.SignedProof._clear_withdrawal(guild, 3)
    assert (guild.withdraw_through, guild.withdraw_due) == (5, 1.0), (
        "completing a lower cutoff keeps the higher pending withdrawal"
    )
    proof.SignedProof._clear_withdrawal(guild, 5)
    assert (guild.withdraw_through, guild.withdraw_due) == (None, proof._NEVER)


async def test_higher_submitted_loss_interrupts_only_the_lower_withdrawal_wait(installation):
    case = installation
    first = await _fresh(case)
    current = case.driver._guilds[TENANT]
    detached = proof._Guild(
        fake.GUILD,
        TENANT,
        submitted=first.certification + 1,
        withdraw_through=first.certification,
        withdraw_due=9.0,
        allocate_due=12.0,
    )
    driver = proof.SignedProof(case.driver.config, case.handle.inbox, case.driver.sessions)
    driver._retire(detached, "writer", "commit_uncertain")
    assert detached.withdraw_through == first.certification + 1
    assert detached.withdraw_due == 0.0
    assert detached.allocate_due == 12.0
    assert detached.submitted is None
    assert current.proof is not None


@pytest.mark.parametrize(
    ("defect", "refusal"),
    [
        (None, None),
        ("missing", ("ineligible", "tenant_missing")),
        ("platform", ("ineligible", "tenant_mismatch")),
        ("external", ("ineligible", "tenant_mismatch")),
        ("archived", ("ineligible", "archived")),
        ("off", ("ineligible", "spaces_not_on")),
        ("shadow", ("ineligible", "spaces_not_on")),
        ("roles", ("ineligible", "internal_roles_empty")),
        ("unreadable", ("policy", "unreadable")),
    ],
)
async def test_only_matching_active_on_tenant_qualifies(
    db_clean, db_committing_engine, monkeypatch, defect, refusal
):
    require_owned_sessionmaker(db_committing_engine)
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    if defect != "missing":
        async with sessions.begin() as session:
            await make_tenant(
                session,
                platform="slack" if defect == "platform" else "discord",
                workspace_id="4999" if defect == "external" else str(fake.GUILD),
                id=TENANT,
            )
            if defect != "platform":
                await set_access_policy(
                    session,
                    tenant_id=TENANT,
                    policy=TenantAccessPolicy(
                        internal_role_ids=() if defect == "roles" else ROLES[0],
                        team_role_ids=() if defect == "roles" else ROLES[1],
                        team_room_ids=ROLES[2],
                    ),
                )
            await set_feature_value(
                session,
                tenant_id=TENANT,
                target=FeatureTarget("workspace"),
                key="spaces",
                value={"off": "off", "shadow": "shadow"}.get(defect, "on"),
                set_by=None,
                surface="cli",
            )
        if defect == "archived":
            await set_provision_status(sessions, tenant_id=TENANT, archive=True)
    if defect == "unreadable":

        async def unreadable(session, *, tenant_id):
            raise proof.AccessPolicyUnreadable(tenant_id=tenant_id)

        monkeypatch.setattr(proof, "load_access_policy_and_revision", unreadable)
    handle = ActiveHandle(7, clock=Clock())
    driver = proof.SignedProof(
        worker.WorkerConfig("", (), True, 7), handle.bind(asyncio.get_running_loop()), sessions
    )
    try:
        async with sessions.begin() as session:
            if refusal is None:
                assert await driver._eligible(session, TENANT, fake.GUILD) == ROLES
            else:
                with pytest.raises(proof._Refused) as refused:
                    await driver._eligible(session, TENANT, fake.GUILD)
                assert (refused.value.reason, refused.value.cause) == refusal
    finally:
        handle.stop()


async def test_worker_clock_preserves_snapshot_first_statement_and_owner_time(
    db_clean, db_preflight, db_schema, db_committing_engine, db_nullpool_engine
):
    for engine in (db_committing_engine, db_nullpool_engine):
        require_owned_sessionmaker(engine)
    primary = PrimaryClock(db_schema, db_nullpool_engine)
    await primary.install()
    controlled = PrimaryClock.origin + timedelta(days=1)
    await primary.set(controlled)
    engine = primary.engine(worker.WorkerConfig(db_preflight.url, (), True, 1), 2.0)
    statements = []
    event.listen(
        engine.sync_engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *rest: statements.append(statement),
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ordinary = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    try:
        async with read_only_snapshot(sessions) as session:
            assert statements == ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"]
            tenants = await session.scalar(text("SELECT count(*) FROM tenants"))
            assert await database_clock(session) == controlled, "the worker reads the test clock"
            assert await session.scalar(text("SELECT pg_catalog.clock_timestamp()")) not in (
                controlled,
                controlled + timedelta(seconds=7),
            )
            first = await session.scalar(text("SELECT pg_backend_pid()"))
            async with ordinary.begin() as other:
                await make_tenant(other)
            await primary.set(controlled + timedelta(seconds=7))
            assert await database_clock(session) == controlled + timedelta(seconds=7), (
                "an open snapshot sees the moved clock"
            )
            assert await session.scalar(text("SELECT count(*) FROM tenants")) == tenants, (
                "the open snapshot keeps its rows"
            )
        async with sessions() as session:
            assert await session.scalar(text("SELECT pg_backend_pid()")) == first
            assert await database_clock(session) == controlled + timedelta(seconds=7), (
                "a reused worker connection keeps the test clock"
            )
        await engine.dispose()
        async with sessions() as session:
            assert await session.scalar(text("SELECT pg_backend_pid()")) != first
            assert await database_clock(session) == controlled + timedelta(seconds=7), (
                "a new worker connection uses the test clock"
            )
        for other_engine in (db_committing_engine, db_nullpool_engine):
            async with other_engine.connect() as conn:
                assert await conn.scalar(text("SELECT clock_timestamp()")) not in (
                    controlled,
                    controlled + timedelta(seconds=7),
                ), "ordinary and owner connections keep the real clock"
    finally:
        await engine.dispose()


async def test_refusal_causes_are_closed_and_actionable(installation, monkeypatch):
    case = installation
    records = []

    class Logger:
        def info(self, event, **fields):
            records.append((event, fields))

        warning = error = info

    monkeypatch.setattr(proof, "_log", Logger())
    first = await case.confirm(await case.publish(await case.take()))
    await case.switch("off")
    await case.advance(3)
    await case.advance(3)
    assert (await case.withdrawn()).certification == first.certification
    await case.applied()
    assert records[0] == ("discord.signed.granted", {"guild_id": "4000", "generation": 1})
    assert (
        "discord.signed.refused",
        {"guild_id": "4000", "phase": "renew", "reason": "ineligible", "cause": "spaces_not_on"},
    ) in records, "an actionable cause names the switch"
    assert (
        "discord.signed.withdrawn",
        {
            "guild_id": "4000",
            "reason": "ineligible",
            "cause": "spaces_not_on",
            "outcome": "written",
        },
    ) in records, "the withdrawal carries the reason that required it"
    allowed = {
        "discord.signed.granted": {"guild_id", "generation"},
        "discord.signed.refused": {"guild_id", "phase", "reason", "cause", "err_type"},
        "discord.signed.withdrawn": {"guild_id", "reason", "cause", "outcome"},
    }
    assert all(set(fields) <= allowed[name] for name, fields in records), (
        "no identity, number or digest reaches the logs"
    )


async def test_renew_only_acknowledged_grant_and_preserve_scan_start(installation):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    before = len(case.sql)
    await case.advance(3)
    await case.advance(2)

    async def renewed():
        row = await case.evidence()
        return row if row and row.confirmed_at and row.confirmed_at > first.confirmed_at else None

    after = await case.wait_for(renewed)
    assert (after.certification, after.generation, after.scan_started_at) == (
        first.certification,
        first.generation,
        first.scan_started_at,
    ), "renewal advances only the confirmation of the exact keyed proof"
    renewal = case.sql[before:]
    assert any("FROM tenants" in statement for statement in renewal), "renewal rereads eligibility"
    assert not any(
        "workspace_member" in statement or "REPEATABLE READ" in statement for statement in renewal
    ), "renewal reads no roster and opens no comparison"


@pytest.mark.parametrize("outcome", ["not_current", "exception"])
async def test_withdraw_not_current_is_terminal_but_exception_retries(
    installation, monkeypatch, outcome
):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    real_withdraw = proof.withdraw
    cutoffs = []

    async def first_attempt_fails(session, *, tenant_id, certification):
        cutoffs.append(certification)
        if len(cutoffs) == 1:
            if outcome == "exception":
                raise ConnectionError
            return EvidenceRefusal.NOT_CURRENT
        return await real_withdraw(session, tenant_id=tenant_id, certification=certification)

    monkeypatch.setattr(proof, "withdraw", first_attempt_fails)
    case.handle.invalidate(TENANT, "raw_failed")
    await case.steps.idle()
    await case.advance(proof.SIGNED_RETRY_S)
    await case.several_passes()
    if outcome == "exception":
        assert (await case.withdrawn()).certification == first.certification
        assert cutoffs == [first.certification, first.certification], (
            "a failed withdrawal is retried through the same cutoff"
        )
    else:
        assert cutoffs == [first.certification], "a withdrawal that is not current is terminal"
        assert case.driver._guilds[TENANT].withdraw_through is None


def _role_update(permissions):
    return {
        "guild_id": str(fake.GUILD),
        "role": {"id": str(fake.FRIEND), "permissions": str(permissions)},
    }


def _typing(guild=fake.GUILD):
    return {"guild_id": str(guild), "channel_id": "1", "user_id": "10", "timestamp": 1}


def _message(n, role):
    return {
        "guild_id": str(fake.GUILD),
        "channel_id": "1",
        "id": str(500 + n),
        "author": {"id": "10"},
        "member": {"roles": [str(role)]},
        "content": "hello",
    }


def _record_refusals(monkeypatch):
    refusals = []
    refuse = proof.SignedProof._refusal

    def record(driver, guild, phase, reason, cause=None, error=None):
        refusals.append((phase, reason, cause, type(error).__name__ if error else None))
        refuse(driver, guild, phase, reason, cause, error)

    monkeypatch.setattr(proof.SignedProof, "_refusal", record)
    return refusals


@pytest.mark.parametrize("outcome", ["replacement", "failure", "expiry"])
async def test_refresh_keeps_valid_offer_while_sampling_replacement(
    installation, monkeypatch, outcome
):
    case = installation
    old = case.offers[-1]
    actual_sample = proof.sample
    gate = PhaseGate()
    calls = []

    async def refresh(session, **kwargs):
        calls.append(case.clock.now)
        if len(calls) == 1:
            await gate.hold()
        elif outcome != "replacement":
            raise ConnectionError
        return await actual_sample(session, **kwargs)

    refusals = _record_refusals(monkeypatch)
    monkeypatch.setattr(proof, "sample", refresh)
    await case.advance(3)
    await case.advance(2, settle=False)
    try:
        await gate.wait()
        taken = await case.take()
    finally:
        gate.release()
    assert taken.allocation is old.allocation, "a take during sampling consumes the offer it saw"

    async def replaced():
        return len(case.offers) > 1 and case.driver._guilds[TENANT].taken is not None

    await case.wait_for(replaced)
    replacement = case.offers[-1]
    assert case.driver._guilds[TENANT].taken.sampled_at == 0.0, (
        "the consumed claim keeps its own sampling time"
    )
    assert (replacement.allocation.k, replacement.sampled_at) == (old.allocation.k + 1, 5.0), (
        "the successful replacement is offered with its own sampling time"
    )
    if outcome == "replacement":
        assert (await case.take()).allocation is replacement.allocation
        return
    await case.advance(4)
    await case.advance(1)

    async def refresh_failed():
        return ("allocate", "database", "sampling", "ConnectionError") in refusals

    await case.wait_for(refresh_failed)
    await case.several_passes()
    if outcome == "failure":
        taken = case.handle.take_ready_allocation(fake.GUILD, TENANT)
        assert taken is not None and taken.allocation is replacement.allocation, (
            "a failed refresh keeps the still-valid offer"
        )
        return
    # Longer steps, still below the service gap, keep the six simulated minutes short.
    monkeypatch.setattr(worker, "SIGNED_DB_STEP_S", 4.9)
    await case.step_to(5.0 + 360, 4.5)
    ready = case.handle.inbox._ready.get(TENANT)
    assert ready is not None and ready.offered is replacement, "only age retires the offer"
    assert case.handle.take_ready_allocation(fake.GUILD, TENANT) is None, (
        "the kept offer expires at its exact age limit"
    )


async def test_sample_failure_after_eligibility_preserves_valid_offer(installation, monkeypatch):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))

    async def replaced():
        return len(case.offers) > 1

    await case.wait_for(replaced)
    offer = case.offers[-1]
    projection = case.driver._projections[fake.GUILD]
    actual_eligible = proof.SignedProof._eligible
    eligible = []

    async def observe_eligibility(driver, *args):
        roles = await actual_eligible(driver, *args)
        eligible.append(driver._phase)
        return roles

    async def failing_sample(session, **kwargs):
        raise ConnectionError

    refusals = _record_refusals(monkeypatch)
    monkeypatch.setattr(proof.SignedProof, "_eligible", observe_eligibility)
    monkeypatch.setattr(proof, "sample", failing_sample)
    await case.advance(3)
    await case.advance(2)

    async def refresh_failed():
        return ("allocate", "database", "sampling", "ConnectionError") in refusals

    await case.wait_for(refresh_failed)
    await case.several_passes()
    assert "allocate" in eligible, "the refresh failed after eligibility succeeded"
    assert case.driver._projections.get(fake.GUILD) is projection, (
        "a replacement failure alone leaves the proof in place"
    )
    row = await case.evidence()
    assert row.certification == first.certification and row.confirmed_at is not None
    assert (await case.take()).allocation is offer.allocation, "the still-valid offer remains"


@pytest.mark.parametrize("order", ["take_then_fail", "fail_then_take"])
async def test_taken_offer_cannot_bypass_sampling_retry(installation, monkeypatch, order):
    case = installation
    guild = case.driver._guilds[TENANT]
    original = case.offers[-1]
    actual_sample = proof.sample
    calls = []
    gate = PhaseGate()
    refusals = _record_refusals(monkeypatch)

    async def fail_once(session, **kwargs):
        calls.append(case.clock.now)
        if len(calls) == 1:
            if order == "take_then_fail":
                await gate.hold()
            raise ConnectionError
        return await actual_sample(session, **kwargs)

    monkeypatch.setattr(proof, "sample", fail_once)
    await case.step_to(4)
    if order == "take_then_fail":
        ticket = await case.take()
        try:
            await gate.wait()
            await case.advance(1, settle=False)
        finally:
            gate.release()
    else:
        await case.step_to(5)

    async def failed():
        return ("allocate", "database", "sampling", "ConnectionError") in refusals

    await case.wait_for(failed)
    await _settled(case)
    if order == "fail_then_take":
        assert guild.offered is original
        ticket = await case.take()
        await _settled(case)
    assert ticket.allocation is original.allocation
    assert guild.offered is None
    assert guild.refresh_due == proof._NEVER
    assert guild.allocate_due == 6.0
    assert calls == ([4.0] if order == "take_then_fail" else [5.0])

    before = len(case.sql)
    case.dispatch("MESSAGE_CREATE", _message(1, fake.CORE))
    await _settled(case)
    await case.step_to(5.875)
    await _settled(case)
    assert len(calls) == 1
    assert len(case.sql) == before
    await case.step_to(6)
    await _settled(case)
    assert calls[-1] == 6.0 and len(calls) == 2
    assert guild.offered is not None
    assert guild.allocate_due == 0.0
    assert guild.refresh_due == 11.0


async def test_withdrawal_precedes_allocation_wait_and_keeps_its_own_retry(
    installation, monkeypatch
):
    case = installation
    first = await _fresh(case)
    guild = case.driver._guilds[TENANT]
    actual = proof.withdraw
    calls = []

    async def fail_once(session, *, tenant_id, certification):
        calls.append((case.clock.now, certification))
        if len(calls) == 1:
            raise ConnectionError
        return await actual(session, tenant_id=tenant_id, certification=certification)

    async def check_due_pass(at, expected):
        gate = PhaseGate()
        maintain = case.driver._maintain

        async def observe():
            due = guild.withdraw_through is not None and guild.withdraw_due <= case.clock.now
            delay = await maintain()
            if due:
                await gate.hold()
            return delay

        try:
            with monkeypatch.context() as patch:
                patch.setattr(case.driver, "_maintain", observe)
                await case.advance(at - case.clock.now, settle=False)
                await gate.wait_at(case, f"withdrawal decision at {at}")
                assert calls == expected, (
                    f"withdrawal at {at}, phase={case.driver._phase}, "
                    f"due={guild.withdraw_due}, allocate_due={guild.allocate_due}"
                )
        finally:
            gate.release()

    monkeypatch.setattr(proof, "withdraw", fail_once)
    await case.switch("off")
    await case.step_to(3.8)
    await check_due_pass(5.0, [(5.0, first.certification)])
    await _settled(case)
    assert len(calls) == 1, "no immediate retry after failure"
    assert guild.allocate_due == 10.0
    assert guild.withdraw_due == 6.0
    assert guild.withdraw_through == first.certification

    case.handle.ownership_probe_failed()
    case.handle.invalidate(TENANT, "commit_uncertain")
    case.dispatch("MESSAGE_CREATE", _message(1, fake.CORE))
    await case.step_to(5.875)
    await _settled(case)
    assert calls == [(5.0, first.certification)]
    assert guild.withdraw_due == 6.0
    assert guild.allocate_due == 10.0

    await check_due_pass(6.0, [(5.0, first.certification), (6.0, first.certification)])
    assert (await case.withdrawn()).certification == first.certification
    await _settled(case)
    assert len(calls) == 2, "no extra withdrawal after the retry"
    assert guild.withdraw_through is None
    assert guild.withdraw_due == proof._NEVER
    assert guild.allocate_due == 10.0


async def test_withdrawal_timeouts_share_turns_and_keep_intake_running(monkeypatch):
    clock = Clock()
    servers = (4000, 4001, 4002)
    handle = ActiveHandle(7, clock=clock, guilds=servers)
    handle.ownership_restored()
    inbox = handle.bind(asyncio.get_running_loop())
    driver = proof.SignedProof(worker.WorkerConfig("", (), True, 7), inbox, async_sessionmaker())
    await driver._drain()
    start = driver.processed
    for guild in driver._guilds.values():
        guild.submitted = guild.G
        driver._retire(guild, "writer", "raw_failed")

    frame = '{"op":11,"d":null}'.ljust(2048)
    calls = []
    intake = []
    maintain = driver._maintain
    turns = 0

    @asynccontextmanager
    async def session():
        yield None

    async def withdraw(session, *, tenant_id, certification):
        calls.append((clock.now, driver._guilds[tenant_id].G, certification))
        intake.append(driver.processed - start)
        if len(calls) <= 90:
            for _ in range(100):
                handle.frame(frame)
            clock.now += 2.0
            raise TimeoutError
        clock.now += 1.0

    async def step():
        nonlocal turns
        turns += 1
        inbox.worker_at = handle.gateway_at = clock.now
        await maintain()
        if turns == 93:
            inbox.stop()
        return 0.0

    monkeypatch.setattr(driver, "_session", session)
    monkeypatch.setattr(driver, "_watchdog", lambda: None)
    monkeypatch.setattr(driver, "_maintain", step)
    monkeypatch.setattr(proof, "withdraw", withdraw)
    try:
        await driver.run()
        failures = [(2.0 * i, g, g) for i, g in enumerate(servers * 30)]
        recovery = [(180.0 + i, g, g) for i, g in enumerate(servers)]
        assert calls == failures + recovery
        assert intake == [0, 0, 0, *range(300, 9001, 100), 9000, 9000]
        assert not inbox.lost and driver.processed == handle.issued
        for guild in driver._guilds.values():
            assert guild.withdraw_through is None and guild.withdraw_due == proof._NEVER
    finally:
        handle.stop()


async def test_overdue_retries_and_busy_servers_share_the_lane(monkeypatch):
    clock = Clock()
    clock.now = 1.0
    servers = range(4000, 4006)
    handle = ActiveHandle(7, clock=clock, guilds=servers)
    handle.ownership_restored()
    inbox = handle.bind(asyncio.get_running_loop())
    driver = proof.SignedProof(worker.WorkerConfig("", (), True, 7), inbox, async_sessionmaker())
    await driver._drain()
    driver._gateway = proof.GatewayState(frozenset(servers), True, "40", True, True, True, 0)
    a, b, renewing, empty, comparing, refreshing = driver._guilds.values()
    for guild in driver._guilds.values():
        guild.allocate_due = proof._NEVER
    for guild in (a, b):
        guild.withdraw_through = guild.G
        guild.withdraw_due = 1.0

    # Only the scheduler runs. Leave every positive duty runnable after its turn.
    renewing.proof = object()
    renewing.renew_due = empty.allocate_due = 1.0
    comparing.candidate = object()
    refreshing.offered = object()
    refreshing.allocate_due = refreshing.refresh_due = 1.0
    calls = []

    async def retry(t, cutoff):
        calls.append(("withdraw", cutoff))
        clock.now += 2.0
        driver._guilds[t].withdraw_due = clock.now + 1.0

    async def renew(server, tenant, current):
        calls.append(("renew", server))

    async def allocate(server, tenant):
        calls.append(("allocate", server))

    async def qualify(guild):
        calls.append(("qualify", guild.G))

    monkeypatch.setattr(driver, "_withdraw", retry)
    monkeypatch.setattr(driver, "_renew", renew)
    monkeypatch.setattr(driver, "_allocate", allocate)
    monkeypatch.setattr(driver, "_qualify", qualify)
    try:
        for _ in range(12):
            inbox.worker_at = handle.gateway_at = clock.now
            await driver._maintain()
        assert calls[2::3] == [
            ("renew", 4002),
            ("allocate", 4003),
            ("qualify", 4004),
            ("allocate", 4005),
        ]
        assert calls[0::3] == [("withdraw", 4000)] * 4
        assert calls[1::3] == [("withdraw", 4001)] * 4
    finally:
        handle.stop()


async def test_all_active_notice_kinds_have_defined_payloads(installation, monkeypatch):
    case = installation
    handle, inbox = case.handle, case.handle.inbox
    refusals = _record_refusals(monkeypatch)

    def guild():
        return case.driver._guilds[TENANT]

    async def applied():
        await case.applied()
        assert not inbox.lost, "a defined payload never latches loss"

    ticket = await case.take()
    await applied()
    assert guild().taken.ticket is ticket, "take installs the exact claim"
    generation = await case.publish(ticket)
    await applied()
    assert guild().publication.generation == generation, "parsed and published reach the guild"
    second = await case.take()
    handle.abandon(second)
    await applied()
    assert guild().taken is None, "abandon releases the claim"

    epoch = guild().epoch
    state = replace(handle.writers[TENANT], raw_version=1)
    handle.writers_changed(TENANT, state)
    await applied()
    assert guild().writers == state and guild().epoch == epoch
    handle.mirror_started(TENANT)
    await applied()
    assert guild().writers == handle.writers[TENANT] and guild().epoch == epoch + 1, (
        "mirror entry ends the interval"
    )
    handle.mirror_finished(TENANT, ok=True, is_reload=True)
    await applied()
    assert guild().writers == handle.writers[TENANT] and guild().epoch == epoch + 1
    handle.mirror_started(TENANT)
    handle.mirror_finished(TENANT, ok=False, is_reload=False)
    await applied()
    assert guild().epoch > epoch + 2 and ("writer", "mirror_failed") in [
        item[1:3] for item in refusals
    ], "a failed mirror invalidates the guild"
    epoch = guild().epoch
    handle.invalidate(TENANT, "retirement")
    await applied()
    assert guild().epoch == epoch + 1 and ("writer", "retirement") in [
        item[1:3] for item in refusals
    ], "an invalidation reaches the guild with its cause"
    handle.gateway_changed(handle.gateway_state)
    await applied()
    assert case.driver._gateway.allowed_available == handle.gateway_state.allowed_available
    handle.ownership_probe_failed()
    await applied()
    assert case.driver._owner_key is None
    handle.ownership_restored()
    await applied()
    assert case.driver._owner_key == handle.owner_key
    handle.ownership_discarding()
    await applied()
    assert case.driver._owner_key is None
    handle.ownership_restored()
    await applied()
    epoch = guild().epoch
    case.dispatch("TYPING_START", _typing())
    await applied()
    assert guild().epoch == epoch, "a harmless frame is classified and consumed"
    handle._emit_report()
    await applied()
    assert case.driver._report is not None and case.driver._report.request == inbox.requested_report
    handle.stop()

    async def stopped():
        return inbox.stopped

    await case.wait_for(stopped)
    assert not inbox.lost


async def test_projection_matches_classifier_and_fixed_encoder(installation):
    case = installation
    managing = fake.VIEW_BIT | fake.READ_BIT | 32
    case.server.roles[fake.FRIEND] = managing
    case.server.threads.append(
        {
            "id": "5",
            "type": 11,
            "name": "topic",
            "parent_id": "1",
            "thread_metadata": {"archived": False},
        }
    )
    row = await case.confirm(await case.publish(await case.take()))
    projection = case.driver._projections[fake.GUILD]
    rooms = ((0, "4000", 0, 1024), (0, "4101", 1024, 0), (0, "4102", 1024, 0))
    assert projection == CertifiedProjection(
        "4000",
        "10",
        "40",
        {"4000": 0, "4101": 66560, "4102": 66592, "4103": 8},
        {
            **{str(10 + n): (False, ("4101",)) for n in range(5)},
            "20": (False, ("4102",)),
            "30": (False, ()),
            "40": (True, ("4103",)),
        },
        {
            "1": (0, None, False, rooms),
            "2": (0, None, False, (*rooms, (1, "30", 1024, 0))),
            "3": (12, "1", False, ()),
            "5": (11, "1", False, ()),
            "8": (4, None, False, ()),
        },
        ScanFacts({"1": "8"}, ()),
    ), "the projection keeps full role bits and the classifier's channel slots"
    assert proof.classify_frame(
        json.dumps({"op": 0, "t": "GUILD_ROLE_UPDATE", "s": 2, "d": _role_update(managing)}),
        case.driver._projections,
    ) == (proof.EventEffect(fake.GUILD, "no"),), "the classifier reads the canonical roles"
    async with case.sessions() as session:
        digest = await session.scalar(
            text("SELECT contents_sha256 FROM discord_signed_evidence WHERE tenant_id=:tenant"),
            {"tenant": TENANT},
        )
    assert row.generation == 1
    assert digest.hex() == FIXED_CONTENTS_SHA256, (
        "the grant stores the fixed encoder's digest for this scan"
    )


FIXED_CONTENTS_SHA256 = "c9c5542547e80039bcb2292da2e54f8aa05a158901d6e37698e4697e1936d75c"


@pytest.mark.parametrize(
    ("event", "invalidates"),
    [
        ("envelope", False),
        ("unrelated_guild", False),
        ("embedded_membership", True),
        ("owner_change", True),
        ("global_unknown", True),
    ],
)
async def test_empty_projection_preserves_only_actual_no_results(installation, event, invalidates):
    case = installation
    offer = case.offers[-1]
    await case.applied()
    assert case.driver._projections == {}, "no proof is installed yet"
    epoch = case.driver._guilds[TENANT].epoch
    name, payload = {
        "envelope": ("TYPING_START", _typing()),
        "unrelated_guild": ("TYPING_START", _typing(4999)),
        "embedded_membership": ("MESSAGE_CREATE", _message(0, fake.CORE)),
        "owner_change": (
            "GUILD_UPDATE",
            {**case.server.payload("guild", {}), "owner_id": "11"},
        ),
        "global_unknown": ("NEW_EVENT_KIND", {"id": "1"}),
    }[event]
    case.dispatch(name, payload)
    await case.applied()
    assert (case.driver._guilds[TENANT].epoch > epoch) is invalidates, (
        "only an actual no result keeps the pending allocation"
    )
    if not invalidates:
        assert (await case.take()).allocation is offer.allocation


@pytest.mark.parametrize("change", ["category", "embedded_roles"])
async def test_changes_cannot_reverse_a_crossed_candidate(installation, monkeypatch, change):
    case = installation
    for category in ("9", "10"):
        case.server.channels.append(
            {
                "id": category,
                "name": f"item-{category}",
                "type": 4,
                "parent_id": None,
                "permission_overwrites": [],
            }
        )
    first = await case.confirm(await case.publish(await case.take()))
    projection = case.driver._projections[fake.GUILD]
    assert projection.scan_facts.categories == {"1": "8"}, "the room starts in category 8"
    assert {key for key, row in projection.channels.items() if row[0] == 4} == {"8", "9", "10"}, (
        "all three category targets are known"
    )
    refusals = _record_refusals(monkeypatch)
    actual_compare = proof.SignedProof._compare
    gate = PhaseGate()

    async def held(driver, *args):
        monkeypatch.setattr(proof.SignedProof, "_compare", actual_compare)
        await gate.hold()
        return await actual_compare(driver, *args)

    monkeypatch.setattr(proof.SignedProof, "_compare", held)
    ticket = await case.take()
    generation = await case.publish(ticket)
    try:
        await gate.wait()
        if change == "category":
            for parent in ("9", "10", "8"):
                case.dispatch(
                    "CHANNEL_UPDATE",
                    {**case.server.channels[0], "parent_id": parent, "guild_id": str(fake.GUILD)},
                )
        else:
            for n, role in enumerate((fake.FRIEND, fake.CORE)):
                case.dispatch("MESSAGE_CREATE", _message(n, role))
    finally:
        gate.release()

    async def crossed():
        return any(item[:2] == ("compare", "crossed") for item in refusals)

    await case.wait_for(crossed)
    await case.several_passes()
    row = await case.evidence()
    assert row.confirmed_at is None and row.generation is None, (
        "a reversing change cannot restore the crossed candidate"
    )
    assert row.certification >= first.certification
    fresh = await case.confirm(await case.publish(await case.take()))
    assert fresh.generation == generation + 1, "only a fresh publication qualifies again"


def _parser_validation_codes():
    """Every reason the REST validator can return, read from the parser's source.

    Follows module functions reachable from `validate_rest_payloads`, expands each
    helper's field name into its `*_missing` reason and fails on any reason it cannot
    read, so a new parser code cannot be left out of the safe causes unnoticed."""
    tree = ast.parse(inspect.getsource(audience_rest))
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    raised = set()
    returned = []
    seen = set()

    def values(node, env):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return {node.value}
        if isinstance(node, ast.IfExp):
            return values(node.body, env) | values(node.orelse, env)
        if isinstance(node, ast.Name) and env.get(node.id) is not None:
            return env[node.id]
        if isinstance(node, ast.JoinedStr):
            results = {""}
            for part in node.values:
                if isinstance(part, ast.FormattedValue) and part.format_spec is None:
                    options = values(part.value, env)
                else:
                    options = values(part, env)
                results = {left + right for left in results for right in options}
            return results
        raise AssertionError(f"unfamiliar reason expression: {ast.unparse(node)}")

    def visit(name, env):
        key = (name, tuple(sorted((k, tuple(sorted(v))) for k, v in env.items() if v)))
        if key in seen:
            return
        seen.add(key)
        function = functions[name]
        for node in ast.walk(function):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
                continue
            callee = node.func.id
            if callee == "ReadFailed":
                assert len(node.args) == 1 and not node.keywords, ast.unparse(node)
                raised.update(values(node.args[0], env))
            elif callee == "ValidationError":
                assert len(node.args) == 1 and not node.keywords, ast.unparse(node)
                returned.append(node.args[0])
            elif callee in functions:
                target = functions[callee].args
                params = [arg.arg for arg in (*target.posonlyargs, *target.args)]
                bound = {}
                for param, arg in zip(params, node.args, strict=False):
                    bound[param] = _literal_or_bound(arg, env)
                for keyword in node.keywords:
                    assert keyword.arg is not None, ast.unparse(node)
                    bound[keyword.arg] = _literal_or_bound(keyword.value, env)
                visit(callee, bound)

    def _literal_or_bound(node, env):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return frozenset({node.value})
        if isinstance(node, ast.Name):
            return env.get(node.id)
        return None

    visit("validate_rest_payloads", {})
    codes = set()
    for reason in returned:
        if ast.unparse(reason) == "error.reason":
            codes |= raised
        else:
            codes |= values(reason, {})
    return frozenset(codes)


def test_validation_causes_match_parser_inventory():
    assert proof._VALIDATION_CAUSES == _parser_validation_codes()  # noqa: SIM300 -- the worker's set is the subject


@pytest.mark.parametrize("case_name", ["inventory", "real_payload", "thread_type"])
async def test_validate_original_payloads_without_changing_ordinary_success(
    installation, monkeypatch, case_name
):
    case = installation
    refusals = _record_refusals(monkeypatch)
    actual_validate = proof.validate_rest_payloads
    seen = []

    if case_name == "real_payload":
        guild_payload = case.server.payload

        def without_features(route, params):
            body = guild_payload(route, params)
            if route == "guild":
                del body["features"]
            return body

        monkeypatch.setattr(case.server, "payload", without_features)

        def unchanged(guild_id, **payloads):
            before = deepcopy(payloads)
            result = actual_validate(guild_id, **payloads)
            seen.append(payloads == before)
            return result

        monkeypatch.setattr(proof, "validate_rest_payloads", unchanged)
        codes = [("guild_features_missing", "guild_features_missing")]
    else:
        code = iter(())

        def refuse(guild_id, **payloads):
            return proof.ValidationError(next(code))

        monkeypatch.setattr(proof, "validate_rest_payloads", refuse)
        names = (
            sorted(_parser_validation_codes() - {"thread_type"})
            if case_name == "inventory"
            else ("thread_type",)
        )
        codes = [(name, name) for name in names]
        if case_name == "inventory":
            codes.append(("free text from a payload", "invalid_payload"))
        code = iter([name for name, _ in codes])
    for n, (_, expected) in enumerate(codes):
        start = len(refusals)
        generation = await case.publish(await case.take())
        assert generation == n + 1, "the ordinary publication still succeeds"

        async def refused(start=start):
            causes = [
                item[2] for item in refusals[start:] if item[:2] == ("validate", "validation")
            ]
            return causes if causes and TENANT not in case.handle.inbox._reservations else None

        assert await case.wait_for(refused) == [expected], "the safe cause reaches the refusal"
    assert await case.evidence() is None, "a refused scan grants nothing"
    if case_name == "real_payload":
        assert seen == [True], "validation leaves the original payloads unchanged"


async def test_harmless_receipts_do_not_starve_confirmation(installation):
    case = installation

    def burst():
        for n in range(200):
            case.dispatch("TYPING_START", _typing())
            if n % 20 == 0:
                case.handle._emit_report()

    generation = await case.publish(await case.take())
    burst()
    first = await case.confirm(generation)
    projection = case.driver._projections[fake.GUILD]
    await case.advance(3)
    burst()
    await case.advance(2, settle=False)
    burst()
    await case.steps.idle()

    async def renewed():
        row = await case.evidence()
        return row if row.confirmed_at > first.confirmed_at else None

    await case.wait_for(renewed)
    assert case.driver._projections[fake.GUILD] is projection, (
        "harmless receipts leave the projection unchanged"
    )


@pytest.mark.parametrize("late", ["extra_member", "overwrite", "missing_room", "changed_flags"])
async def test_late_raw_insert_and_room_closure_refuse(installation, monkeypatch, late):
    case = installation
    refusals = _record_refusals(monkeypatch)
    actual_compare = proof.SignedProof._compare
    gate = PhaseGate()

    async def held(driver, *args):
        await gate.hold()
        return await actual_compare(driver, *args)

    monkeypatch.setattr(proof.SignedProof, "_compare", held)
    await case.publish(await case.take())
    try:
        await gate.wait_at(case, f"before comparison for {late}")
        statement = {
            "extra_member": """
                INSERT INTO discord_member_facts (tenant_id, user_id, role_ids, is_bot)
                VALUES (:tenant, '99', ARRAY['4101'], false)
            """,
            "overwrite": """
                INSERT INTO discord_overwrite_facts
                    (tenant_id, channel_id, target_type, target_id, allow, deny)
                VALUES (:tenant, '1', 1, '30', 1024, 0)
            """,
            "missing_room": """
                DELETE FROM discord_channel_audience WHERE tenant_id=:tenant AND channel_id='2'
            """,
            "changed_flags": """
                UPDATE discord_channel_audience SET narrow = NOT narrow
                WHERE tenant_id=:tenant AND channel_id='1'
            """,
        }[late]
        async with case.sessions.begin() as session:
            await session.execute(text(statement), {"tenant": TENANT})
    finally:
        gate.release()

    await case.steps.idle()
    assert ("compare", "contents", "digest_mismatch", None) in refusals, (
        f"{late} must fail stored contents comparison, got {refusals!r}"
    )
    assert await case.evidence() is None, "a late write after publication refuses the grant"


async def test_committed_mirror_change_inside_snapshot_crosses_comparison(
    installation, monkeypatch
):
    case = installation
    gate = PhaseGate()
    actual_rows = proof.list_channel_facts
    actual_matches = proof.mirror_matches
    actual_grant = proof.grant
    observations = []
    grants = []

    async def held(session, **kwargs):
        rows = await actual_rows(session, **kwargs)
        await gate.hold()
        observations.append(
            await session.scalar(
                text("""
                    SELECT role_ids FROM workspace_members
                    WHERE tenant_id=:tenant AND platform_user_id='20'
                """),
                {"tenant": TENANT},
            )
        )
        return rows

    async def matches(session, tenant, members):
        result = await actual_matches(session, tenant, members)
        observations.append(result)
        return result

    async def record(session, **kwargs):
        grants.append(kwargs["sample"].certification)
        return await actual_grant(session, **kwargs)

    monkeypatch.setattr(proof, "list_channel_facts", held)
    monkeypatch.setattr(proof, "mirror_matches", matches)
    monkeypatch.setattr(proof, "grant", record)
    await case.publish(await case.take())
    try:
        await gate.wait()
        case.handle.mirror_started(TENANT)
        async with case.sessions.begin() as session:
            await apply_changes(
                session,
                tenant_id=TENANT,
                changes={"20": MemberState(False, (str(fake.CORE),))},
                now=case.started,
            )
        case.handle.mirror_finished(TENANT, ok=True, is_reload=False)
        async with case.sessions() as session:
            changed = await session.scalar(
                text("""
                    SELECT role_ids FROM workspace_members
                    WHERE tenant_id=:tenant AND platform_user_id='20'
                """),
                {"tenant": TENANT},
            )
        assert tuple(changed) == (str(fake.CORE),)
    finally:
        gate.release()

    await _settled(case)
    assert tuple(observations[0]) == (str(fake.FRIEND),)
    assert len(observations) == 1
    assert grants == []
    assert await case.evidence() is None


async def test_ticketless_untracked_publication_does_not_expand_writer_scope(installation):
    case = installation
    first = await _fresh(case)
    other = 4999
    tenant = tenant_of(other)
    snapshot = audience_rest.GuildSnapshot(str(other), "2", {}, (), (), 0)
    issued = case.handle.issued
    case.handle.published(tenant, None, 1, False, ROLES, {}, snapshot)
    assert case.handle.issued == issued + 1
    assert case.handle.lost_through == 0
    case.handle._emit_report()
    await _settled(case)
    assert tenant not in case.driver._guilds
    assert not case.driver._lost
    assert (await case.evidence()).certification == first.certification


async def test_startup_mirror_overlap_misses_no_ordinary_work(installation):
    case = installation
    ticket = await case.take()
    case.handle.mirror_started(TENANT)
    generation = await case.publish(ticket)
    case.handle.mirror_finished(TENANT, ok=True, is_reload=True)
    await case.applied()
    await case.several_passes()
    assert await case.evidence() is None, "the overlapping startup scan is unusable"
    assert case.api.log == ["4000:guild", "4000:channels", "4000:threads", "4000:members"], (
        "signed code adds no follow-up read"
    )
    async with case.sessions() as session:
        stored = await session.scalar(
            text("SELECT generation FROM discord_audience_state WHERE tenant_id=:tenant"),
            {"tenant": TENANT},
        )
    assert stored == generation, "the ordinary publication is unaffected"
    fresh = await case.confirm(await case.publish(await case.take()))
    assert fresh.generation == generation + 1, "the next ordinary read qualifies"


async def test_real_reload_overlap_requires_a_later_ordinary_scan(production_evidence, monkeypatch):
    from daimon.adapters.discord import member_sync

    case, bot, guild, _, _, _, _, _, _ = production_evidence
    sync = bot._audience_sync
    entered, finish = asyncio.Event(), asyncio.Event()
    replace_list = member_sync.members_store.replace_members
    publications = []
    publish = case.handle.published

    async def hold(*args, **kwargs):
        entered.set()
        await finish.wait()
        return await replace_list(*args, **kwargs)

    def record(*args):
        publications.append((args[2], case.handle.writers[TENANT].mirror_active))
        return publish(*args)

    monkeypatch.setattr(member_sync.members_store, "replace_members", hold)
    monkeypatch.setattr(case.handle, "published", record)
    monkeypatch.setattr(type(guild), "chunked", property(lambda self: True))
    task = asyncio.create_task(bot._member_sync.reload(guild))
    try:
        await asyncio.wait_for(entered.wait(), HANG_S)
        await asyncio.wait_for(sync.settle(), HANG_S)
        assert publications == [(1, 1)], "the ordinary scan publishes during the real reload"
        await case.steps.idle()
        assert await case.evidence() is None
        assert len(case.api.log) == 4
    finally:
        finish.set()
        await asyncio.wait_for(task, HANG_S)
    await case.steps.idle()
    assert await case.evidence() is None, "completion cannot qualify the overlapping scan"
    assert len(case.api.log) == 4
    assert await sync.reconcile(guild)
    assert (await case.confirm(2)).generation == 2
    assert len(case.api.log) == 8


async def test_raw_disabled_publication_retires_the_real_projection(production_evidence):
    case, bot, guild, lease, readers, _, _, _, _ = production_evidence
    sync = bot._audience_sync
    assert await sync.reconcile(guild)
    first = await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    assert isinstance(await _confirm_production_proof(readers, fixed), ProofConfirmation)
    await case.switch("off")
    transfers = []
    publish = case.handle.published

    def record(t, ticket, generation, raw, roles, rooms, snapshot):
        transfers.append((t, generation, raw))
        return publish(t, ticket, generation, raw, roles, rooms, snapshot)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(case.handle, "published", record)
        assert await sync.reconcile(guild)
    assert transfers == [(TENANT, 2, False)], "the real disabled scan supersedes the old one"
    async with case.sessions() as session:
        state = (
            await session.execute(
                text("SELECT generation, complete FROM discord_audience_state WHERE tenant_id=:t"),
                {"t": TENANT},
            )
        ).one()
    assert tuple(state) == (2, True)
    await case.steps.idle()
    assert fake.GUILD not in case.driver._projections
    row = await case.evidence()
    assert row.certification == first.certification and row.confirmed_at is None
    assert lease.held
    assert await _confirm_production_proof(readers, fixed) is ProofReadRefusal.REPLACED


async def test_actual_raw_writer_blocks_worker_maintenance(production_evidence, monkeypatch):
    from daimon.adapters.discord import audience_sync

    from .test_audience_sync import _raw_member

    case, bot, guild, _, _, _, _, _, _ = production_evidence
    sync = bot._audience_sync
    assert await sync.reconcile(guild)
    first = await case.confirm(1)
    entered, finish = asyncio.Event(), asyncio.Event()
    put = audience_sync.raw_store.put_members

    async def hold(*args, **kwargs):
        entered.set()
        await finish.wait()
        return await put(*args, **kwargs)

    monkeypatch.setattr(audience_sync.raw_store, "put_members", hold)
    before = case.handle.writers[TENANT].raw_version
    sync._queue_raw(TENANT, "GUILD_MEMBER_UPDATE", _raw_member(fake.OUTSIDER))
    task = sync._raw_writers[TENANT]
    try:
        await asyncio.wait_for(entered.wait(), HANG_S)
        await case.steps.idle()
        state = case.driver._guilds[TENANT]
        assert state.writers.raw_active == 1 and not state.writers.raw_due
        assert state.writers.raw_version > before and not state.quiet
        await case.step_to(5)
        assert (await case.evidence()).confirmed_at == first.confirmed_at
    finally:
        finish.set()
        await asyncio.wait_for(task, HANG_S)
    await case.steps.idle()
    assert case.handle.writers[TENANT].raw_active == 0
    assert case.handle.writers[TENANT].raw_version >= before + 3


@pytest.mark.parametrize("allowed", [True, False])
async def test_socket_receipt_precedes_real_raw_and_member_work(
    production_evidence, monkeypatch, allowed
):
    case, bot, guild, _, _, _, role, tasks, _ = production_evidence
    sync = bot._audience_sync
    monkeypatch.setattr(bot, "_allows_guild", lambda guild_id: allowed)
    case.handle._emit_report()
    await case.steps.idle()
    order = []
    frame = case.handle.frame
    raw = sync.gateway_event
    member = bot._member_sync.admins_changed
    parser = bot.ws._discord_parsers["GUILD_ROLE_UPDATE"]
    before = len(tasks)

    def receipt(data):
        order.append("receipt")
        return frame(data)

    def parse(data):
        order.append("parser")
        return parser(data)

    def event(*args):
        order.append("raw")
        return raw(*args)

    async def admins(*args):
        order.append("member")
        return await member(*args)

    monkeypatch.setattr(case.handle, "frame", receipt)
    monkeypatch.setitem(bot.ws._discord_parsers, "GUILD_ROLE_UPDATE", parse)
    monkeypatch.setattr(sync, "gateway_event", event)
    monkeypatch.setattr(bot._member_sync, "admins_changed", admins)
    bits = fake.VIEW_BIT | fake.READ_BIT | 32
    message = {
        "op": 0,
        "t": "GUILD_ROLE_UPDATE",
        "s": 2,
        "d": {"guild_id": str(guild.id), "role": role(fake.CORE, bits)},
    }
    await bot.ws.received_message(json.dumps(message))
    await asyncio.wait_for(asyncio.gather(*tasks[before:]), HANG_S)
    await asyncio.wait_for(sync.settle(), HANG_S)
    assert order == (
        ["receipt", "parser", "raw", "member"] if allowed else ["receipt", "parser"]
    ), "one socket receipt precedes the admitted ordinary operations"
    if not allowed:
        assert guild.id not in case.handle.gateway_state.allowed_available
        assert case.handle.take_ready_allocation(guild.id, TENANT) is None
        assert not case.api.log


# Event, member writes, single raw changes, retirements, closures, replacement reads.
_EVENT_WRITERS = {
    "member_add": ("GUILD_MEMBER_ADD", 1, 1, 1, 0, 0),
    "member_update": ("GUILD_MEMBER_UPDATE", 1, 1, 1, 0, 0),
    "member_remove": ("GUILD_MEMBER_REMOVE", 1, 1, 1, 0, 0),
    "uncached_update": ("GUILD_MEMBER_UPDATE", 0, 1, 1, 0, 0),
    "uncached_remove": ("GUILD_MEMBER_REMOVE", 1, 1, 1, 0, 0),
    "same_member": ("GUILD_MEMBER_UPDATE", 0, 1, 0, 0, 0),
    "bot_add": ("GUILD_MEMBER_ADD", 0, 1, 1, 0, 0),
    "role_create": ("GUILD_ROLE_CREATE", 0, 1, 1, 0, 0),
    "role_update": ("GUILD_ROLE_UPDATE", 1, 1, 1, 0, 0),
    "role_delete": ("GUILD_ROLE_DELETE", 1, 1, 1, 0, 0),
    "same_role": ("GUILD_ROLE_UPDATE", 0, 1, 0, 0, 0),
    "owner": ("GUILD_UPDATE", 1, 0, 1, 0, 0),
    "same_owner": ("GUILD_UPDATE", 0, 0, 0, 0, 0),
    "channel_create": ("CHANNEL_CREATE", 0, 1, 1, 0, 0),
    "channel_update": ("CHANNEL_UPDATE", 0, 1, 1, 0, 0),
    "channel_delete": ("CHANNEL_DELETE", 0, 1, 1, 0, 0),
    "same_channel": ("CHANNEL_UPDATE", 0, 1, 0, 0, 0),
    "tracked_delete": ("CHANNEL_DELETE", 0, 1, 0, 1, 1),
    "thread_create": ("THREAD_CREATE", 0, 0, 0, 0, 1),
    "thread_update": ("THREAD_UPDATE", 0, 0, 0, 0, 1),
    "thread_delete": ("THREAD_DELETE", 0, 0, 0, 0, 0),
    "disallowed": ("GUILD_ROLE_UPDATE", 0, 0, 0, 0, 0),
}


@pytest.mark.parametrize("variant", list(_EVENT_WRITERS))
async def test_gateway_event_has_exact_writer_pairs(production_evidence, monkeypatch, variant):
    from unittest.mock import AsyncMock, MagicMock

    import discord
    from daimon.adapters.discord import bot as bot_module

    from .test_audience_sync import _raw_channel, _raw_guild, _raw_member, _raw_role

    case, bot, guild, _, _, _, role, tasks, _ = production_evidence
    sync = bot._audience_sync
    event_name, mirrors, changes, retirements, closures, reads = _EVENT_WRITERS[variant]
    async with asyncio.timeout(HANG_S):
        assert await sync.reconcile(guild)
        await case.confirm(1)
        if variant == "tracked_delete":
            await sync.tick([guild])
            await sync.settle()
            assert TENANT in sync._tracked
        else:
            assert TENANT not in sync._tracked
        await case.steps.idle()

    assert sync._raw[TENANT] == 1
    assert TENANT in sync._basis and TENANT in sync._stored
    channel = _raw_channel(case.server, 0)
    guild._add_channel(discord.TextChannel(state=bot._connection, guild=guild, data=channel))
    if variant in {"uncached_update", "uncached_remove"}:
        guild._members.pop(fake.OUTSIDER)
        assert guild.get_member(fake.OUTSIDER) is None

    bits = fake.VIEW_BIT | fake.READ_BIT
    member = _raw_member(fake.OUTSIDER, fake.FRIEND)
    added = _raw_member(50, fake.CORE)
    added_bot = _raw_member(51)
    added_bot["user"]["bot"] = True
    removed = {"guild_id": G, "user": _raw_member(fake.OUTSIDER)["user"]}
    owner = {
        **_raw_guild(20),
        "roles": [role(key, value) for key, value in case.server.roles.items()],
        "features": [],
        "emojis": [],
    }
    thread = {
        **_thread(),
        "guild_id": G,
        "owner_id": "11",
        "message_count": 0,
        "member_count": 1,
        "total_message_sent": 0,
        "flags": 0,
        "thread_metadata": {
            "archived": False,
            "locked": False,
            "auto_archive_duration": 60,
            "archive_timestamp": "2026-04-01T00:00:00+00:00",
        },
    }
    payloads = {
        "member_add": added,
        "member_update": member,
        "member_remove": removed,
        "uncached_update": member,
        "uncached_remove": removed,
        "same_member": {**_raw_member(fake.OUTSIDER), "nick": "updated"},
        "bot_add": added_bot,
        "role_create": _raw_role(60, 0),
        "role_update": _raw_role(fake.CORE, bits | 32),
        "role_delete": {"guild_id": G, "role_id": str(fake.FRIEND)},
        "same_role": _raw_role(fake.CORE, bits),
        "owner": owner,
        "same_owner": {**owner, "owner_id": str(fake.OWNER)},
        "channel_create": _raw_channel(case.server, 1, id="77", name="new"),
        "channel_update": {**channel, "permission_overwrites": []},
        "channel_delete": channel,
        "same_channel": {**channel, "topic": "updated"},
        "tracked_delete": channel,
        "thread_create": {**thread, "id": "77", "newly_created": True},
        "thread_update": thread,
        "thread_delete": {"guild_id": G, "parent_id": "1", "id": "5", "type": 11},
        "disallowed": _raw_role(fake.CORE, bits | 32),
    }
    if variant == "disallowed":
        monkeypatch.setattr(bot, "_allows_guild", lambda guild_id: False)

    monkeypatch.setattr(bot_module, "remember_guild_channels", MagicMock())
    errors = AsyncMock()
    monkeypatch.setattr(bot, "on_error", errors)
    refresh = MagicMock(wraps=sync.refresh)
    monkeypatch.setattr(sync, "refresh", refresh)
    inbox = case.handle._inbox
    offer = inbox.offer
    notices = []
    initial = case.handle.writers[TENANT]
    before_tasks = len(tasks)
    before_reads = case.server.reads["guild"]
    before_changes = sync._raw_count

    def observe(notice):
        accepted = offer(notice)
        if notice.kind in {"frame", "mirror_started", "mirror_finished", "writers_changed"}:
            notices.append((notice, accepted))
        return accepted

    monkeypatch.setattr(inbox, "offer", observe)
    message = json.dumps({"op": 0, "t": event_name, "s": 2, "d": payloads[variant]})
    async with asyncio.timeout(HANG_S):
        await bot.ws.received_message(message)
        await asyncio.gather(*tasks[before_tasks:])
        await sync.settle()
        await case.steps.idle()

    errors.assert_not_awaited()
    assert all(accepted for _, accepted in notices)
    assert case.handle.lost_through == 0
    assert [n.payload for n, _ in notices if n.kind == "frame"] == [message]
    assert notices[0][0].kind == "frame"
    events = [n for n, _ in notices if n.kind != "frame"]
    assert all(n.tenant_id == TENANT for n in events)
    mirror = [n for n in events if n.kind != "writers_changed"]
    assert [n.kind for n in mirror] == ["mirror_started", "mirror_finished"] * mirrors, (
        "each admitted member operation has exactly one entry and finish"
    )
    for notice in mirror:
        if notice.kind == "mirror_finished":
            assert notice.payload.ok and not notice.payload.is_reload

    families = ("mirror", "raw", "retirement", "closure")
    transitions = {family: [] for family in families}
    previous = initial
    for notice in events:
        state = notice.payload.state if notice.kind == "mirror_finished" else notice.payload
        for family in families:
            field = f"{family}_active"
            old, new = getattr(previous, field), getattr(state, field)
            if old != new:
                transitions[family].append((old, new))
        previous = state

    pair = [(0, 1), (1, 0)]
    assert transitions == {
        "mirror": pair * mirrors,
        "raw": pair * (changes + reads),
        "retirement": pair * retirements,
        "closure": pair * closures,
    }, "every writer family has exactly its own entry and finish pairs"
    assert previous == case.handle.writers[TENANT]
    assert previous.mirror_version - initial.mirror_version == 2 * mirrors
    assert previous.raw_version - initial.raw_version == 4 * changes + 3 * reads
    assert previous.ordinary_version - initial.ordinary_version == 3 * (retirements + closures)
    assert not any(getattr(previous, f"{family}_active") for family in families)
    assert not (previous.raw_due or previous.retirement_due or previous.closure_due)
    assert sync._raw_count - before_changes == changes
    assert case.server.reads["guild"] - before_reads == reads
    if variant in {"thread_create", "thread_update"}:
        refresh.assert_called_once_with(guild)
    else:
        refresh.assert_not_called()


async def test_dispatch_updates_service_before_ordinary_lifecycle_work(
    production_evidence, monkeypatch
):
    from unittest.mock import AsyncMock

    case, bot, guild, _, _, _, _, tasks, _ = production_evidence
    sync = bot._audience_sync
    seen = []

    async def disconnected(guilds):
        seen.append(("disconnect", case.handle.gateway_state.connected))

    async def resumed(guilds):
        state = case.handle.gateway_state
        seen.append(("resume", state.connected, state.hook_current, state.socket_epoch))

    async def unknown(actual):
        seen.append(("unavailable", actual.id in case.handle.gateway_state.allowed_available))

    async def reload(guilds):
        seen.append(("available", guild.id in case.handle.gateway_state.allowed_available))

    monkeypatch.setattr(sync, "disconnected", disconnected)
    monkeypatch.setattr(sync, "resumed", resumed)
    monkeypatch.setattr(sync, "mark_unknown", unknown)
    monkeypatch.setattr(bot._member_sync, "reload_all", reload)
    monkeypatch.setattr(bot, "_start_audience_renewal", lambda: None)
    monkeypatch.setattr(bot, "on_resumed", type(bot).on_resumed.__get__(bot))
    monkeypatch.setattr(bot, "is_ready", lambda: True)

    async def dispatch(name, *args):
        before = len(tasks)
        bot.dispatch(name, *args)
        await asyncio.wait_for(asyncio.gather(*tasks[before:]), HANG_S)

    await dispatch("disconnect")
    assert seen == [("disconnect", False)]
    old = case.handle.socket_epoch
    bot.ws = await DiscordWebSocket.from_client(bot, resume=True, session="example")
    before = len(tasks)
    await bot.ws.received_message('{"op":0,"t":"RESUMED","s":2,"d":{}}')
    await asyncio.wait_for(asyncio.gather(*tasks[before:]), HANG_S)
    assert seen[-1] == ("resume", True, True, old + 1)
    guild.unavailable = True
    await dispatch("guild_unavailable", guild)
    assert seen[-1] == ("unavailable", False)
    guild.unavailable = False
    await dispatch("guild_available", guild)
    await asyncio.wait_for(asyncio.gather(*tuple(bot._bg_tasks)), HANG_S)
    assert seen[-1] == ("available", True)
    previous = list(seen)
    monkeypatch.setattr(bot, "is_ready", lambda: False)
    await dispatch("guild_available", guild)
    monkeypatch.setattr(bot, "is_ready", lambda: True)
    bot._connection._intents.members = False
    await dispatch("guild_available", guild)
    assert seen == previous
    assert not case.handle.gateway_state.members_intent
    monkeypatch.setattr(bot, "on_resumed", AsyncMock())


async def test_member_chunk_receipt_stays_inside_the_reload(production_evidence, monkeypatch):
    case, bot, guild, _, _, _, _, _, _ = production_evidence
    entered, finish = asyncio.Event(), asyncio.Event()
    recorded = []
    frame = case.handle.frame

    async def chunk(actual, **kwargs):
        entered.set()
        await finish.wait()

    def receipt(data):
        if json.loads(data).get("t") == "GUILD_MEMBERS_CHUNK":
            recorded.append(case.handle.writers[TENANT].mirror_active)
        frame(data)

    monkeypatch.setattr(type(guild), "chunked", property(lambda self: False))
    monkeypatch.setattr(type(guild), "chunk", chunk)
    monkeypatch.setattr(case.handle, "frame", receipt)
    task = asyncio.create_task(bot._member_sync.reload(guild))
    try:
        await asyncio.wait_for(entered.wait(), HANG_S)
        data = {"guild_id": str(guild.id), "members": [], "chunk_index": 0, "chunk_count": 1}
        await bot.ws.received_message(
            json.dumps({"op": 0, "t": "GUILD_MEMBERS_CHUNK", "s": 2, "d": data})
        )
        assert recorded == [1], "the actual chunk receipt belongs to the active reload"
    finally:
        finish.set()
        await asyncio.wait_for(task, HANG_S)
        await asyncio.wait_for(bot._audience_sync.settle(), HANG_S)


@asynccontextmanager
async def _proof_reader(case, db_preflight):
    """The independent reader, on the controlled primary clock."""
    engine = case.primary.engine(worker.WorkerConfig(db_preflight.url, (), True, 1), 2.0)
    readers = async_sessionmaker(engine, expire_on_commit=False)

    async def read():
        async with read_only_snapshot(readers) as session:
            snapshot = await read_proof_in(session, tenant_id=TENANT)
        if snapshot.proof is None:
            return snapshot
        async with readers() as session:
            return await confirm_proof_in(session, proof=snapshot.proof)

    try:
        yield read
    finally:
        await engine.dispose()


@pytest.mark.parametrize(("start", "result"), [(300, 370), (360, 416)])
async def test_tick_drift_and_slow_scan_never_extend_evidence(
    installation, db_preflight, monkeypatch, start, result
):
    case = installation
    # Longer steps, still below the service gap, keep the six simulated minutes short.
    monkeypatch.setattr(worker, "SIGNED_DB_STEP_S", 4.9)
    step = 4.5

    def at(seconds):
        return case.started + timedelta(seconds=seconds)

    await case.step_to(start, step)
    ticket = await case.take()
    scan = (ticket.allocation.S - case.started).total_seconds()
    assert start - proof.SIGNED_REFRESH_S - step <= scan <= start, (
        "the late scan takes the offer refreshed on the drifting ticks"
    )
    await case.step_to(result, step)
    row = await case.confirm(await case.publish(ticket, now=at(result)))
    assert (row.scan_started_at, row.confirmed_at) == (at(scan), at(result)), (
        "the slow result keeps the time sampled before its scan"
    )
    async with _proof_reader(case, db_preflight) as read:
        await case.step_to(scan + 359.5, step)
        # The clock stands still, so a due renewal commits before the reader looks.
        await case.several_passes()
        before = await read()
        renewed = await case.evidence()
        await case.step_to(scan + 360, step)
        expired = await read()
    assert isinstance(before, ProofConfirmation), "renewal keeps the proof until its expiry"
    assert renewed.scan_started_at == at(scan) and renewed.confirmed_at >= at(scan + 340), (
        "renewal advances the confirmation but never the scan's start"
    )
    assert expired is ProofReadRefusal.EXPIRED, "the proof expires exactly at the scan's lifetime"
    assert case.api.log == ["4000:guild", "4000:channels", "4000:threads", "4000:members"], (
        "signed code requests no extra Discord read"
    )


async def test_reader_confirms_until_manage_server_withdrawal_commits(installation, db_preflight):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    async with _proof_reader(case, db_preflight) as read:
        assert isinstance(await read(), ProofConfirmation)
        async with case.sessions.begin() as barrier:
            await barrier.execute(
                text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"),
                {"tenant": TENANT},
            )
            start = len(case.sql)
            case.dispatch("GUILD_ROLE_UPDATE", _role_update(fake.VIEW_BIT | fake.READ_BIT | 32))

            async def withdrawal_waiting():
                return not case.driver._projections and any(
                    "generation = NULL, holder_owner_key = NULL" in statement
                    for statement in case.sql[start:]
                )

            await case.wait_for(withdrawal_waiting)
            during = await read()
        tombstone = await case.withdrawn()
        after = await read()
    assert isinstance(during, ProofConfirmation), (
        "after receipt and before the withdrawal commits, the reader still confirms the old proof"
    )
    assert tombstone.certification == first.certification
    assert isinstance(after, ProofSnapshot) and after.proof is None, (
        "once the withdrawal commits the reader sees no proof"
    )


@pytest.fixture
async def production_evidence(
    db_clean,
    db_preflight,
    db_schema,
    db_committing_engine,
    db_nullpool_engine,
    monkeypatch,
    request,
):
    options = (db_preflight, db_schema, db_committing_engine, db_nullpool_engine)
    async with _production_gateway(
        *options, monkeypatch, initial=getattr(request, "param", 0)
    ) as result:
        result[0].new_gateway = partial(_production_gateway, *options)
        yield result


@asynccontextmanager
async def _production_gateway(
    db_preflight,
    db_schema,
    db_committing_engine,
    db_nullpool_engine,
    monkeypatch,
    *,
    initial=0,
    base=None,
    server=None,
):
    from unittest.mock import AsyncMock

    import aiohttp
    import discord
    from daimon.adapters.discord import runtime as runtime_module
    from daimon.adapters.discord import signed_gateway
    from daimon.adapters.discord.__main__ import start_when_leased
    from daimon.adapters.discord.bot import DaimonBot
    from daimon.adapters.discord.member_sync import member_states
    from daimon.adapters.discord.runtime import hold_worker_owner
    from daimon.testing.discord_builders import discord_runtime
    from daimon.testing.settings_mock import mock_settings
    from discord.gateway import KeepAliveHandler

    gateway_key = await private_gateway_key(db_committing_engine, db_schema, monkeypatch)
    clock = Clock()
    primary = PrimaryClock(db_schema, db_nullpool_engine)
    config = worker.WorkerConfig(db_preflight.url, (), True, randbits(62))
    observer = signed_gateway.SignedGateway(config, clock=clock)
    lost, connected, finish = (asyncio.Event() for _ in range(3))
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    bootstrap = server is None
    if bootstrap:
        server = fake.RestServer()
        server.channels[0]["parent_id"] = "8"
        server.channels.append(
            {"id": "8", "name": "item-a", "type": 4, "parent_id": None, "permission_overwrites": []}
        )
        server.threads.append(_thread())
        server.roles[fake.CORE] |= initial
        base = await primary.install()
    assert server is not None and base is not None
    case = Installation(
        sessions, clock, primary, base + timedelta(seconds=1), observer, server, asyncio.Event()
    )
    case.steps = WorkerSteps(monkeypatch, observer, proof, case.signal, clock=clock)
    monkeypatch.setattr(evidence_reader, "_monotonic", clock)
    monkeypatch.setattr(evidence_store, "_monotonic", clock)
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()
    work = None

    def engine_for(actual, timeout_s):
        engine = primary.engine(actual, timeout_s)

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def observe(conn, cursor, statement, params, context, executemany):
            case.sql.append(statement)
            loop.call_soon_threadsafe(case.signal.set)

        @event.listens_for(engine.sync_engine, "checkin")
        def checkin(*_):
            loop.call_soon_threadsafe(case.signal.set)

        return engine

    def launch(actual, inbox, *, runner):
        nonlocal work
        assert actual is config and runner is proof.run_proof
        put_ready = inbox.put_ready

        def offered(guild, allocation):
            accepted = put_ready(guild, allocation)
            if accepted:
                case.offers.append(allocation)
                loop.call_soon_threadsafe(ready.set)
                loop.call_soon_threadsafe(case.signal.set)
            return accepted

        monkeypatch.setattr(inbox, "put_ready", offered)
        work = ObservedWorker(actual, inbox, runner=runner, engine_factory=engine_for)
        return work

    monkeypatch.setattr(signed_gateway, "SignedWorker", launch)
    original_call_later = loop.call_later

    def watchdog(delay, callback, *args, **kwargs):
        if callback == observer._tick:
            return asyncio.TimerHandle(loop.time() + delay, callback, args, loop)
        return original_call_later(delay, callback, *args, **kwargs)

    monkeypatch.setattr(loop, "call_later", watchdog)
    readers_engine = primary.engine(config, HANG_S)
    owner_engine = primary.engine(config, HANG_S)
    readers = async_sessionmaker(readers_engine, expire_on_commit=False)

    def role(role_id, bits):
        return {"id": str(role_id), "name": "example", "permissions": str(bits), "position": 1}

    async def open_socket(_url):
        class Transport(_SocketTransport):
            async def receive(self, *, timeout):
                return aiohttp.WSMessage(
                    aiohttp.WSMsgType.TEXT, '{"op":10,"d":{"heartbeat_interval":45000}}', ""
                )

            async def send_str(self, _data):
                pass

        return Transport()

    from .signed_support import controlled_waits

    case.owner_probe = controlled_waits(monkeypatch, runtime_module)
    async with AsyncExitStack() as engines, AsyncExitStack() as ownership:
        engines.push_async_callback(owner_engine.dispose)
        engines.push_async_callback(readers_engine.dispose)
        lease = await ownership.enter_async_context(
            hold_worker_owner(
                owner_engine,
                owner_key=config.owner_key,
                ownership_lost=lost,
                gateway_lock_key=gateway_key,
                signed_observer=observer,
            )
        )
        case.close_owner = ownership.aclose
        caller = None
        if bootstrap:
            async with sessions.begin() as session:
                await make_tenant(session, platform="discord", workspace_id=str(fake.GUILD))
            await case.switch("on")
            caller = await _install_reader(case)

        bot = DaimonBot(
            runtime=discord_runtime(
                settings=mock_settings(),
                anthropic=AsyncMock(),
                sessionmaker=sessions,
                gateway_lease=lease,
                ownership_lost=lost,
                owner_key=config.owner_key,
                signed_observer=observer,
            ),
            intents=discord.Intents(members=True),
        )
        await bot._async_setup_hook()
        state = bot._connection

        def sdk_user(user):
            return {**user, "username": "example", "discriminator": "0000", "avatar": None}

        state.user = discord.ClientUser(
            state=state, data=sdk_user({"id": str(fake.BOT), "bot": True})
        )
        guild = discord.Guild(
            data={
                "id": str(fake.GUILD),
                "owner_id": str(server.owner_id),
                "name": "example",
                "roles": [role(key, bits) for key, bits in server.roles.items()],
                "emojis": [],
                "features": [],
                "unavailable": False,
            },
            state=state,
        )
        state._add_guild(guild)
        for member in server.members:
            guild._add_member(
                discord.Member(
                    guild=guild,
                    state=state,
                    data={**member, "flags": 0, "user": sdk_user(member["user"])},
                )
            )
        if bootstrap:
            async with sessions.begin() as session:
                await replace_members(
                    session,
                    tenant_id=TENANT,
                    members=member_states(guild, guild.members),
                    workspace_name="example",
                    now=datetime.now(UTC),
                )

        sync = bot._audience_sync
        sync._reader = case.api.reader(retry_backoff_s=0, request_timeout_s=HANG_S)
        sync._debounce_s = 0
        sync._clock = lambda: case.started
        monkeypatch.setattr(KeepAliveHandler, "start", lambda self: None)
        monkeypatch.setattr(bot.http, "ws_connect", open_socket)
        # Resume is observed synchronously in dispatch. The ordinary work below
        # is controlled by the test's explicit reconcile and writer gates.
        monkeypatch.setattr(bot, "on_resumed", AsyncMock())
        issued_tasks = []
        schedule = bot._schedule_event

        def record_task(*args, **kwargs):
            task = schedule(*args, **kwargs)
            issued_tasks.append(task)
            return task

        monkeypatch.setattr(bot, "_schedule_event", record_task)

        async def open_gateway(_token):
            await primary.set(case.started)
            bot.ws = await DiscordWebSocket.from_client(bot, resume=True, session="example")
            await bot.ws.received_message('{"op":0,"t":"RESUMED","s":1,"d":{}}')
            connected.set()
            await finish.wait()

        monkeypatch.setattr(bot, "start", open_gateway)
        launch_task = asyncio.create_task(
            start_when_leased(bot, "example", stop=asyncio.Event(), started=asyncio.Event())
        )
        case.finish_gateway, case.launch_task = finish.set, launch_task
        try:
            async with asyncio.timeout(HANG_S):
                await connected.wait()
                await ready.wait()
            assert observer.gateway_state.connected and lease.held
            case.driver = case.steps.driver
            await case.steps.idle()
            yield case, bot, guild, lease, readers, caller, role, issued_tasks, initial
        finally:
            try:
                await asyncio.wait_for(bot.close(), HANG_S)
            finally:
                finish.set()
                async with asyncio.timeout(HANG_S):
                    await launch_task
                    await asyncio.gather(*issued_tasks)
                    await sync.settle()
                if work is not None:
                    assert observer.stopped and (not lease.held or lease._connection() is None), (
                        "shutdown followed acknowledged lease release or owner unlock"
                    )
                    case.steps.wake()
                    await wait_thread(work)


async def _saved_production_proof(readers):
    async with read_only_snapshot(readers) as session:
        snapshot = await read_proof_in(session, tenant_id=TENANT)
    assert isinstance(snapshot, ProofSnapshot) and snapshot.proof is not None, (
        "the independent snapshot contains the committed proof"
    )
    return snapshot.proof


async def _confirm_production_proof(readers, fixed):
    async with readers.begin() as session:
        return await confirm_proof_in(session, proof=fixed)


@pytest.fixture
async def reader_check(production_evidence, db_preflight):
    case, _, _, _, readers, caller, _, _, _ = production_evidence
    async with _room_reader(case, db_preflight) as (candidate, confirm):

        async def check(fixed, saved=None, refusal=None, *, elapsed=False, replaced=None):
            result = await _confirm_production_proof(readers, fixed)
            if refusal is None:
                assert isinstance(result, ProofConfirmation)
            else:
                assert result is refusal, "the fixed proof fails at the isolated store predicate"

            if saved is not None:
                assert saved.proof == fixed
                previous = await confirm(saved)
                if refusal is None and not elapsed:
                    assert isinstance(previous, SignedEvidence)
                else:
                    assert isinstance(previous, EvidenceRefused)

            if replaced is not None:
                assert replaced.proof != fixed
                assert isinstance(await confirm(replaced), EvidenceRefused)

            fresh = await candidate(caller)
            if refusal is None:
                assert isinstance(fresh, EvidenceCandidate)
                assert fresh.proof == fixed
                assert isinstance(await confirm(fresh), SignedEvidence)
                return fresh

            if isinstance(fresh, EvidenceCandidate):
                fresh = await confirm(fresh)
            assert isinstance(fresh, EvidenceRefused)
            return None

        yield check


async def test_committed_intent_fallback_invalidates_all_three_readers(
    production_evidence, reader_check, monkeypatch
):
    from unittest.mock import AsyncMock

    import discord
    from daimon.adapters.discord.__main__ import connect_gateway

    case, bot, guild, lease, readers, _, _, _, _ = production_evidence
    assert await bot._audience_sync.reconcile(guild)
    first = await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    assert fixed.generation == 1 and fixed.certification == first.certification
    saved = await reader_check(fixed)
    assert isinstance(saved, EvidenceCandidate)
    original_begin = bot.runtime.sessionmaker.begin
    checkpoints = []

    async def ordinary_state():
        async with readers.begin() as session:
            row = (
                await session.execute(
                    text("""
                        SELECT generation, complete, fresh_until,
                               (SELECT count(*) FROM workspace_members
                                WHERE tenant_id=:tenant) AS members,
                               (SELECT count(*) FROM workspace_member_syncs
                                WHERE tenant_id=:tenant) AS syncs
                        FROM discord_audience_state WHERE tenant_id=:tenant
                    """),
                    {"tenant": TENANT},
                )
            ).one()
        return row

    before = await ordinary_state()
    assert before.generation == 1 and before.complete and before.fresh_until is not None
    assert before.members == 7 and before.syncs == 1

    @asynccontextmanager
    async def checked_transaction():
        async with original_begin() as session:
            yield session
            assert case.handle._retired() and not case.handle.stopped and lease.held
            assert bot.intents.members and not bot._signed_state().members_intent
            assert await ordinary_state() == before
            await reader_check(fixed, saved)
            checkpoints.append("before_commit")

        assert case.handle._retired() and not case.handle.stopped and lease.held
        assert bot.intents.members and not bot._signed_state().members_intent
        after = await ordinary_state()
        assert (after.generation, after.complete, after.fresh_until) == (2, False, None), (
            "the committed fallback advances and clears the ordinary generation"
        )
        assert (after.members, after.syncs) == (0, 0)
        assert await _saved_production_proof(readers) == fixed
        await reader_check(fixed, saved, ProofReadRefusal.EXPIRED)
        checkpoints.append("after_commit")

    async def reconnect():
        assert checkpoints == ["before_commit", "after_commit"]
        assert not bot.intents.members and bot._signed_replacement_intents is None
        assert case.handle.stopped and lease.held
        assert await _saved_production_proof(readers) == fixed
        await reader_check(fixed, saved, ProofReadRefusal.EXPIRED)
        checkpoints.append("reconnect")

    async with asyncio.timeout(HANG_S), original_begin() as barrier:
        await barrier.execute(
            text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"),
            {"tenant": TENANT},
        )
        with monkeypatch.context() as patch:
            patch.setattr(bot.runtime.sessionmaker, "begin", checked_transaction)
            patch.setattr(
                bot, "start", AsyncMock(side_effect=discord.PrivilegedIntentsRequired(None))
            )
            patch.setattr(bot, "connect", reconnect)
            await connect_gateway(bot, "example")
        assert checkpoints == ["before_commit", "after_commit", "reconnect"]


@pytest.mark.parametrize("production_evidence", [0, 32], ids=["gain", "loss"], indirect=True)
async def test_production_reader_confirms_only_until_withdrawal_commits(
    production_evidence, db_preflight, monkeypatch
):
    from daimon.adapters.discord import member_sync

    case, bot, guild, lease, readers, caller, role, tasks, initial = production_evidence
    sync = bot._audience_sync
    assert await sync.reconcile(guild), "ordinary publication completes through the real producer"
    initial_row = await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    assert fixed.certification == initial_row.certification

    confirm_fixed = partial(_confirm_production_proof, readers, fixed)

    ordinary_release = asyncio.Event()
    member_entered, audience_entered = asyncio.Event(), asyncio.Event()
    step = sync._step
    write_members = member_sync.members_store.update_member_states

    @asynccontextmanager
    async def held_step(tenant):
        audience_entered.set()
        await ordinary_release.wait()
        async with step(tenant) as session:
            yield session

    async def held_members(*args, **kwargs):
        member_entered.set()
        await ordinary_release.wait()
        return await write_members(*args, **kwargs)

    monkeypatch.setattr(sync, "_step", held_step)
    monkeypatch.setattr(member_sync.members_store, "update_member_states", held_members)
    async with _room_reader(case, db_preflight) as (candidate, confirm):
        old = await candidate(caller)
        assert isinstance(old, EvidenceCandidate) and old.facts.asker_platform_admin is bool(
            initial
        )
        assert isinstance(await confirm(old), SignedEvidence)
        assert isinstance(await confirm_fixed(), ProofConfirmation)
        try:
            async with case.sessions.begin() as barrier:
                await barrier.execute(
                    text(
                        "SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"
                    ),
                    {"tenant": TENANT},
                )
                first = len(case.sql)
                bits = fake.VIEW_BIT | fake.READ_BIT | (32 ^ initial)
                case.server.roles[fake.CORE] = bits
                await bot.ws.received_message(
                    json.dumps(
                        {
                            "op": 0,
                            "t": "GUILD_ROLE_UPDATE",
                            "s": 2,
                            "d": {"guild_id": str(fake.GUILD), "role": role(fake.CORE, bits)},
                        }
                    )
                )
                await asyncio.wait_for(member_entered.wait(), HANG_S)
                await asyncio.wait_for(audience_entered.wait(), HANG_S)

                async def withdrawal_in_flight():
                    return not case.driver._projections and any(
                        "generation = NULL, holder_owner_key = NULL" in statement
                        for statement in case.sql[first:]
                    )

                await case.wait_for(withdrawal_in_flight)
                assert lease.held and case.clock.now == 0 and not ordinary_release.is_set()
                assert isinstance(await confirm_fixed(), ProofConfirmation)
                assert isinstance(await confirm(old), SignedEvidence)
                fresh = await candidate(caller)
                assert isinstance(fresh, EvidenceCandidate)
                assert isinstance(await confirm(fresh), SignedEvidence), (
                    "fresh transactions can still confirm during the blocked withdrawal"
                )
            tombstone = await case.withdrawn()
            assert tombstone.certification == fixed.certification
            assert await confirm_fixed() is ProofReadRefusal.REPLACED
            assert isinstance(await confirm(old), EvidenceRefused)
            assert isinstance(await candidate(caller), EvidenceRefused)
        finally:
            ordinary_release.set()
            async with asyncio.timeout(HANG_S):
                await asyncio.gather(*tasks)
                await sync.settle()
        await case.advance(1)
        assert await sync.reconcile(guild), "fresh ordinary publication supplies a new scan"
        await case.steps.idle()
        new = await candidate(caller)
        assert isinstance(new, EvidenceCandidate) and new.facts.asker_platform_admin is (
            not bool(initial)
        )
        assert isinstance(await confirm(new), SignedEvidence)
        assert isinstance(await confirm(old), EvidenceRefused)


async def test_production_reader_refuses_after_successor_loses_its_connection(
    production_evidence, db_preflight, db_nullpool_engine
):
    from daimon.adapters.discord.__main__ import _release_gateway
    from daimon.adapters.discord.runtime import hold_worker_owner

    case, bot, guild, old, readers, caller, _, _, _ = production_evidence
    assert await bot._audience_sync.reconcile(guild), "ordinary publication supplied the old proof"
    await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    old_connection = old._connection()
    assert old_connection is not None

    confirm_fixed = partial(_confirm_production_proof, readers, fixed)

    async with _room_reader(case, db_preflight) as (candidate, confirm):
        saved = await candidate(caller)
        assert isinstance(saved, EvidenceCandidate)
        assert isinstance(await confirm(saved), SignedEvidence)
        assert isinstance(await confirm_fixed(), ProofConfirmation)

        async def independently_refused():
            assert await confirm_fixed() is ProofReadRefusal.OWNER
            assert isinstance(await confirm(saved), EvidenceRefused)
            fresh = await candidate(caller)
            if isinstance(fresh, EvidenceCandidate):
                fresh = await confirm(fresh)
            assert isinstance(fresh, EvidenceRefused)

        async with case.sessions.begin() as barrier:
            await barrier.execute(
                text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"),
                {"tenant": TENANT},
            )
            await _release_gateway(bot, old)
            assert not old.held and case.handle.stopped
            await independently_refused()
            new_lost = asyncio.Event()
            async with hold_worker_owner(
                db_nullpool_engine,
                owner_key=randbits(62),
                ownership_lost=new_lost,
                gateway_lock_key=old._lock_key,
            ) as new:
                await asyncio.wait_for(new.acquire(new_lost), 5)
                new_connection = new._connection()
                assert new_connection is not None
                pid = await new_connection.scalar(text("SELECT pg_backend_pid()"))
                await new_connection.commit()
                async with db_nullpool_engine.connect() as control:
                    assert await control.scalar(
                        text("SELECT pg_terminate_backend(:pid, 2000)"), {"pid": pid}
                    ), "the successor's database connection has shut down"
                    assert not await control.scalar(
                        text("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid=:pid)"), {"pid": pid}
                    ), "the successor no longer owns either server lock"
                assert not old_connection.closed and old._connection() is old_connection
                await independently_refused()
                assert (await case.evidence()).certification == fixed.certification
                assert (await case.evidence()).confirmed_at == fixed.confirmed_at, (
                    "fresh refusal came from the owner check while the old row was held"
                )


async def test_worker_exit_does_not_imply_database_withdrawal(
    production_evidence, db_preflight, monkeypatch
):
    from .signed_support import ProbeDeath

    case, bot, guild, lease, readers, caller, _, _, _ = production_evidence
    assert await bot._audience_sync.reconcile(guild), "ordinary publication supplied the proof"
    await case.confirm(1)
    fixed = await _saved_production_proof(readers)

    confirm_fixed = partial(_confirm_production_proof, readers, fixed)

    def crash(*args, **kwargs):
        raise ProbeDeath

    async with _room_reader(case, db_preflight) as (candidate, confirm):
        saved = await candidate(caller)
        assert isinstance(saved, EvidenceCandidate)
        assert isinstance(await confirm(saved), SignedEvidence)
        assert isinstance(await confirm_fixed(), ProofConfirmation)
        monkeypatch.setattr(proof, "classify_frame", crash)
        await bot.ws.received_message('{"op":0,"t":"EXAMPLE_EVENT","s":2,"d":{}}')
        await wait_thread(case.handle._worker)
        assert case.handle._worker.failed and lease.held and not case.handle.stopped
        assert case.handle.take_ready_allocation(fake.GUILD, TENANT) is None
        assert isinstance(await confirm_fixed(), ProofConfirmation)
        assert isinstance(await confirm(saved), SignedEvidence)
        fresh = await candidate(caller)
        assert isinstance(fresh, EvidenceCandidate)
        assert isinstance(await confirm(fresh), SignedEvidence)
        deadline = fixed.confirmed_at + timedelta(seconds=evidence_store.SIGNED_PROOF_S)
        await case.primary.set(deadline - timedelta(microseconds=1))
        assert isinstance(await confirm_fixed(), ProofConfirmation)
        assert isinstance(await confirm(saved), SignedEvidence)
        fresh = await candidate(caller)
        assert isinstance(fresh, EvidenceCandidate) and fresh.proof == fixed
        assert isinstance(await confirm(fresh), SignedEvidence)
        await case.primary.set(deadline)
        assert await confirm_fixed() is ProofReadRefusal.EXPIRED
        assert isinstance(await confirm(saved), EvidenceRefused)
        fresh = await candidate(caller)
        if isinstance(fresh, EvidenceCandidate):
            fresh = await confirm(fresh)
        assert isinstance(fresh, EvidenceRefused)


@pytest.mark.parametrize("retained", [False, True], ids=["unlocked", "retained"])
async def test_production_reader_distinguishes_owner_unlock_from_local_disposal(
    production_evidence, db_preflight, monkeypatch, retained
):
    from sqlalchemy.ext.asyncio import AsyncConnection

    case, bot, guild, lease, readers, caller, _, _, _ = production_evidence
    assert await bot._audience_sync.reconcile(guild), "ordinary publication supplied the proof"
    await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    owner = lease._connection()
    assert owner is not None
    real_close, real_scalar = AsyncConnection.close, AsyncConnection.scalar
    disposed = []

    async def missing_ack(connection, statement, params=None, **kwargs):
        if connection is owner and "pg_advisory_unlock" in str(statement):
            return False
        return await real_scalar(connection, statement, params, **kwargs)

    async def local_close(connection):
        if connection is owner:
            disposed.append("closed")
        else:
            await real_close(connection)

    confirm_fixed = partial(_confirm_production_proof, readers, fixed)

    try:
        async with _room_reader(case, db_preflight) as (candidate, confirm):
            saved = await candidate(caller)
            assert isinstance(saved, EvidenceCandidate)
            assert isinstance(await confirm(saved), SignedEvidence)
            assert saved.proof == fixed
            assert isinstance(await confirm_fixed(), ProofConfirmation)
            async with case.sessions.begin() as barrier:
                await barrier.execute(
                    text(
                        "SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"
                    ),
                    {"tenant": TENANT},
                )
                if retained:
                    from unittest.mock import AsyncMock

                    with monkeypatch.context() as closing:
                        closing.setattr(bot, "is_closed", lambda: True)
                        closing.setattr(bot, "close", AsyncMock(side_effect=OSError("unconfirmed")))
                        case.finish_gateway()
                        await asyncio.wait_for(case.launch_task, HANG_S)
                    assert lease.held and not case.handle.stopped
                else:
                    bot._retire_signed()
                assert case.handle._retired() and not case.handle.stopped
                assert isinstance(await confirm_fixed(), ProofConfirmation)
                assert isinstance(await confirm(saved), SignedEvidence)
                fresh = await candidate(caller)
                assert isinstance(fresh, EvidenceCandidate) and fresh.proof == fixed
                assert isinstance(await confirm(fresh), SignedEvidence)
                with monkeypatch.context() as wrapper:
                    if retained:
                        wrapper.setattr(AsyncConnection, "scalar", missing_ack)
                        wrapper.setattr(AsyncConnection, "close", local_close)
                    await case.close_owner()
                assert lease.held and lease._connection() is None, (
                    "the owner context kept the lease unreleased"
                )
                assert case.handle.stopped is (not retained)
                if retained:
                    assert disposed == ["closed"] and not owner.closed
                    assert isinstance(await confirm_fixed(), ProofConfirmation)
                    assert isinstance(await confirm(saved), SignedEvidence)
                    fresh = await candidate(caller)
                    assert isinstance(fresh, EvidenceCandidate)
                    assert isinstance(await confirm(fresh), SignedEvidence)
                    await barrier.commit()
                    case.steps.wake()
                    withdrawn = await case.withdrawn()
                    assert withdrawn.certification == fixed.certification
                    assert not owner.closed and not case.handle.stopped
                    assert await confirm_fixed() is ProofReadRefusal.REPLACED
                    assert isinstance(await confirm(saved), EvidenceRefused)
                    assert isinstance(await candidate(caller), EvidenceRefused)
                    await owner.invalidate()
                    await real_close(owner)
                assert await confirm_fixed() is ProofReadRefusal.OWNER
                assert isinstance(await confirm(saved), EvidenceRefused)
                fresh = await candidate(caller)
                if isinstance(fresh, EvidenceCandidate):
                    fresh = await confirm(fresh)
                assert isinstance(fresh, EvidenceRefused)
    finally:
        if retained:
            if not owner.closed:
                await owner.invalidate()
                await real_close(owner)
            case.handle.stop()  # The test owns the daemon after the context exits without an acknowledgement.


async def test_actual_owner_reacquisition_rejects_the_older_scan(
    production_evidence, db_nullpool_engine, db_preflight
):
    from daimon.core.stores.worker_ownership import OWNER_PROBE_INTERVAL_S

    case, bot, guild, lease, readers, caller, _, _, _ = production_evidence
    sync = bot._audience_sync
    assert await sync.reconcile(guild)
    await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    owner = lease._connection()
    assert owner is not None
    pid = await owner.scalar(text("SELECT pg_backend_pid()"))
    await owner.commit()
    async with _room_reader(case, db_preflight) as (candidate, confirm):
        saved = await candidate(caller)
        assert isinstance(saved, EvidenceCandidate)
        assert isinstance(await confirm(saved), SignedEvidence)
        async with case.sessions.begin() as barrier:
            await barrier.execute(
                text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"),
                {"tenant": TENANT},
            )
            next_clock = case.started + timedelta(seconds=2)
            await case.primary.set(next_clock)
            async with db_nullpool_engine.connect() as control:
                assert await control.scalar(
                    text("SELECT pg_terminate_backend(:pid, 2000)"), {"pid": pid}
                )
            (await case.owner_probe(OWNER_PROBE_INTERVAL_S)).set()
            await case.owner_probe(OWNER_PROBE_INTERVAL_S)
            assert lease.held and lease._connection() is not owner
            async with readers.begin() as session:
                assert (
                    await session.scalar(
                        text("SELECT acquired_at FROM discord_gateway_lease WHERE id=1")
                    )
                    == next_clock
                )
                assert await confirm_proof_in(session, proof=fixed) is ProofReadRefusal.OWNER
            assert isinstance(await confirm(saved), EvidenceRefused)
            fresh = await candidate(caller)
            if isinstance(fresh, EvidenceCandidate):
                fresh = await confirm(fresh)
            assert isinstance(fresh, EvidenceRefused)
            assert (await case.evidence()).generation == fixed.generation, (
                "the ordinary generation stayed fixed"
            )
        await case.advance(3)
        assert await sync.reconcile(guild), "the recovered owner performs a fresh ordinary scan"
        new = await case.confirm(2)
        assert new.scan_started_at > next_clock and new.certification > fixed.certification
        fresh = await candidate(caller)
        assert isinstance(fresh, EvidenceCandidate) and isinstance(
            await confirm(fresh), SignedEvidence
        )
        assert isinstance(await confirm(saved), EvidenceRefused)


@pytest.mark.parametrize("release_first", [False, True], ids=["withdrawal_first", "release_first"])
async def test_live_drain_keeps_receipt_until_acknowledged_release(
    production_evidence, reader_check, monkeypatch, release_first
):
    from daimon.adapters.discord import bot as bot_module
    from daimon.adapters.discord import member_sync

    from .signed_support import controlled_waits

    case, bot, guild, lease, readers, _, role, tasks, _ = production_evidence
    sync = bot._audience_sync
    assert await sync.reconcile(guild), "an ordinary scan established the initial proof"
    await case.confirm(1)
    fixed = await _saved_production_proof(readers)

    saved = await reader_check(fixed)
    assert isinstance(saved, EvidenceCandidate)

    turn_started, finish_turn, finish_writers = (asyncio.Event() for _ in range(3))
    step, update_members = sync._step, member_sync.members_store.update_member_states
    member_started = asyncio.Event()
    waits = controlled_waits(monkeypatch, bot_module)
    receipts = []
    inbox = case.handle._inbox
    offer = inbox.offer

    def observe(notice):
        accepted = offer(notice)
        if notice.kind in {"frame", "mirror_started"}:
            receipts.append((notice.kind, accepted))
        return accepted

    @asynccontextmanager
    async def hold_step(tenant):
        await finish_writers.wait()
        async with step(tenant) as session:
            yield session

    async def hold_members(*args, **kwargs):
        member_started.set()
        await finish_writers.wait()
        return await update_members(*args, **kwargs)

    async def turn():
        with bot.runtime.turn_deps.running_turns.track():
            turn_started.set()
            await finish_turn.wait()

    monkeypatch.setattr(inbox, "offer", observe)
    monkeypatch.setattr(sync, "_step", hold_step)
    monkeypatch.setattr(member_sync.members_store, "update_member_states", hold_members)
    running = asyncio.create_task(turn())
    drain = None
    release_poll = None
    try:
        async with asyncio.timeout(HANG_S), case.sessions() as barrier:
            await barrier.begin()
            await barrier.execute(
                text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"),
                {"tenant": TENANT},
            )
            await turn_started.wait()
            first = len(case.sql)
            drain = asyncio.create_task(bot._drain_and_close())
            release_poll = await waits(0.5)
            assert case.handle._retired() and not case.handle.stopped and lease.held
            assert case.handle.take_ready_allocation(fake.GUILD, TENANT) is None
            await reader_check(fixed, saved)
            bits = fake.VIEW_BIT | fake.READ_BIT | 32
            await bot.ws.received_message(
                json.dumps(
                    {
                        "op": 0,
                        "t": "GUILD_ROLE_UPDATE",
                        "s": 2,
                        "d": {"guild_id": str(fake.GUILD), "role": role(fake.CORE, bits)},
                    }
                )
            )
            await member_started.wait()
            assert receipts == [("frame", True), ("mirror_started", True)], (
                "the live inbox receives the SDK frame and actual mirror writer during drain"
            )

            async def waiting():
                return not case.driver._projections and any(
                    "generation = NULL, holder_owner_key = NULL" in stmt
                    for stmt in case.sql[first:]
                )

            await case.wait_for(waiting)
            await reader_check(fixed, saved)
            if not release_first:
                await barrier.commit()
                await case.withdrawn()
                await reader_check(fixed, saved, ProofReadRefusal.REPLACED)
                assert lease.held and not bot.is_closed()
            finish_turn.set()
            await running
            release_poll.set()
            await drain
            case.finish_gateway()
            await case.launch_task
            assert not lease.held and case.handle.stopped, (
                "ordinary release acknowledged the final stop"
            )
            await reader_check(fixed, saved, ProofReadRefusal.OWNER)
            if release_first:
                assert (await case.evidence()).confirmed_at == fixed.confirmed_at, (
                    "release took effect while the old withdrawal was still blocked"
                )
    finally:
        finish_turn.set()
        finish_writers.set()
        if release_poll is not None:
            release_poll.set()
        async with asyncio.timeout(HANG_S):
            await asyncio.gather(running, return_exceptions=True)
            if drain is not None:
                await asyncio.gather(drain, return_exceptions=True)
            await asyncio.gather(*tasks)
            await sync.settle()


@pytest.mark.parametrize("operation", ["grant", "renew"])
async def test_production_retirement_keeps_the_time_of_an_already_submitted_write(
    production_evidence, reader_check, monkeypatch, operation
):
    case, bot, guild, lease, readers, _, _, _, _ = production_evidence
    sync = bot._audience_sync
    assert await sync.reconcile(guild), "a real ordinary scan supplied the first grant"
    initial = await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    original_candidate = await reader_check(fixed)
    assert isinstance(original_candidate, EvidenceCandidate)
    commit, withdrawal = PhaseGate(), PhaseGate()
    original_write = getattr(proof, operation)
    original_withdraw = proof.withdraw
    original_exit = proof.SignedProof._exit
    frozen = []

    async def record_write(session, **values):
        result = await original_write(session, **values)
        certification = (
            values["sample"].certification if operation == "grant" else values["certification"]
        )
        frozen.append((certification, values["generation"], values["confirmed_at"], result))
        return result

    async def hold_commit(stack, error):
        # The statement and every check passed; only the commit is still in flight.
        if error is None and frozen and case.driver._phase == operation and commit.future is None:
            await commit.hold()
        await original_exit(stack, error)

    async def hold_withdrawal(session, **values):
        # Hold only the withdrawal that follows the released commit, once.
        if commit.future is not None and withdrawal.future is None:
            await withdrawal.hold()
        return await original_withdraw(session, **values)

    released = []

    def release(gate):
        if gate.future is not None and gate not in released:
            released.append(gate)
            gate.release()

    monkeypatch.setattr(proof, operation, record_write)
    monkeypatch.setattr(proof.SignedProof, "_exit", staticmethod(hold_commit))
    monkeypatch.setattr(proof, "withdraw", hold_withdrawal)
    try:
        if operation == "grant":
            await case.advance(1)
            assert await sync.reconcile(guild), "the second ordinary scan committed independently"
            case.steps.wake()
        else:
            await case.advance(3)
            await case.advance(2, settle=False)
        await commit.wait_at(case, f"{operation} commit")
        ((certification, generation, timestamp, result),) = frozen
        assert result is None, "the submitted statement succeeded before retirement"
        assert timestamp == case.started + timedelta(seconds=1 if operation == "grant" else 5)
        bot._retire_signed()
        assert case.handle._retired() and lease.held and not case.handle.stopped
        await case.primary.set(timestamp + timedelta(seconds=2))
        release(commit)
        await withdrawal.wait_at(case, "withdrawal")
        stored = await case.evidence()
        assert (stored.certification, stored.generation, stored.confirmed_at) == (
            certification,
            generation,
            timestamp,
        ), "resolving the already submitted operation does not move its frozen sample"
        if operation == "renew":
            assert (stored.certification, stored.scan_started_at) == (
                initial.certification,
                initial.scan_started_at,
            ), "a renewal preserves proof identity and its pre-read time"
        else:
            assert stored.certification > initial.certification and stored.generation == 2
        current = await _saved_production_proof(readers)
        assert current.certification == certification
        assert current.generation == generation
        assert current.confirmed_at == timestamp
        assert current.scan_started_at == stored.scan_started_at
        assert current != fixed
        assert await _confirm_production_proof(readers, fixed) is ProofReadRefusal.REPLACED
        assert case.handle._retired() and not case.handle.stopped and lease.held

        # Advance only the independent readers' elapsed clock. The worker remains
        # inside the controlled withdrawal, with its service clock unchanged.
        elapsed = Clock()
        elapsed.now = (timestamp - case.started).total_seconds() + 2
        monkeypatch.setattr(evidence_reader, "_monotonic", elapsed)
        monkeypatch.setattr(evidence_store, "_monotonic", elapsed)
        saved = await reader_check(current, replaced=original_candidate)
        assert isinstance(saved, EvidenceCandidate)
        deadline = timestamp + timedelta(seconds=evidence_store.SIGNED_PROOF_S)
        assert saved.valid_until == deadline
        assert deadline < current.scan_started_at + timedelta(seconds=evidence_store.SIGNED_SCAN_S)

        near = deadline - timedelta(microseconds=1)
        await case.primary.set(near)
        elapsed.now = (near - case.started).total_seconds()
        await reader_check(current, saved)
        assert await _saved_production_proof(readers) == current
        await case.primary.set(deadline)
        await reader_check(current, saved, ProofReadRefusal.EXPIRED)
        assert lease.held and case.handle._retired() and not case.handle.stopped
    finally:
        release(commit)
        release(withdrawal)
    assert (await case.withdrawn()).certification == certification
    await reader_check(current, saved, ProofReadRefusal.REPLACED)


@pytest.mark.parametrize("boundary", ["freshness", "elapsed", "scan", "proof"])
async def test_production_reader_checks_each_earlier_deadline(
    production_evidence, reader_check, boundary
):
    case, bot, guild, lease, readers, _, _, _, _ = production_evidence
    sync = bot._audience_sync
    if boundary == "freshness":
        sync._fresh_for = timedelta(seconds=8)
    if boundary == "scan":
        entered, release = asyncio.Event(), asyncio.Event()

        async def hold_member_page(_request):
            entered.set()
            await release.wait()

        sync._clock = lambda: case.started + timedelta(seconds=case.clock.now)
        case.server.hooks["members"] = hold_member_page
        scanning = asyncio.create_task(sync.reconcile(guild))
        try:
            await asyncio.wait_for(entered.wait(), HANG_S)
            await case.step_to(evidence_store.SIGNED_SCAN_S - 1, step=4.5)
            release.set()
            assert await asyncio.wait_for(scanning, HANG_S), (
                "the long ordinary scan still committed"
            )
        finally:
            release.set()
            if not scanning.done():
                scanning.cancel()
                await asyncio.gather(scanning, return_exceptions=True)
    else:
        assert await sync.reconcile(guild), "ordinary publication supplied the proof"
    await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    saved = await reader_check(fixed)
    assert isinstance(saved, EvidenceCandidate)

    async with asyncio.timeout(HANG_S), case.sessions.begin() as barrier:
        await barrier.execute(
            text("SELECT 1 FROM discord_signed_evidence WHERE tenant_id=:tenant FOR UPDATE"),
            {"tenant": TENANT},
        )
        first = len(case.sql)
        bot._retire_signed()
        assert case.handle._retired() and not case.handle.stopped and lease.held
        await reader_check(fixed, saved)

        async def withdrawal_submitted():
            return not case.driver._projections and any(
                "generation = NULL, holder_owner_key = NULL" in statement
                for statement in case.sql[first:]
            )

        await case.wait_for(withdrawal_submitted)
        await reader_check(fixed, saved)
        if boundary == "elapsed":
            case.clock.now = saved.deadline - 0.125
            await reader_check(fixed, saved)
            case.clock.now = saved.deadline
            await reader_check(fixed, saved, elapsed=True)
            case.handle._emit_report()
            await case.steps.tick()
        else:
            proof_limit = fixed.confirmed_at + timedelta(seconds=evidence_store.SIGNED_PROOF_S)
            scan_limit = fixed.scan_started_at + timedelta(seconds=evidence_store.SIGNED_SCAN_S)
            if boundary == "freshness":
                cutoff = case.started + timedelta(seconds=8)
                assert cutoff < min(proof_limit, scan_limit)
            elif boundary == "scan":
                cutoff = scan_limit
                assert cutoff < proof_limit
            else:
                cutoff = proof_limit
                assert cutoff < scan_limit
            assert saved.valid_until == cutoff
            await case.primary.set(cutoff - timedelta(microseconds=1))
            await reader_check(fixed, saved)
            assert await _saved_production_proof(readers) == fixed
            await case.primary.set(cutoff)
            await reader_check(fixed, saved, ProofReadRefusal.EXPIRED)
            assert await _saved_production_proof(readers) == fixed
        assert lease.held and not case.handle.stopped

    tombstone = await case.withdrawn()
    assert tombstone.certification == fixed.certification
    await reader_check(fixed, saved, ProofReadRefusal.REPLACED)


@asynccontextmanager
async def _successor_during_release(production, monkeypatch):
    from daimon.adapters.discord.__main__ import _release_gateway

    case, bot, _, lease, _, _, _, _, _ = production
    release = lease.release
    released, acknowledged = asyncio.Event(), asyncio.Event()

    async def hold_acknowledgement():
        await release()
        released.set()
        await acknowledged.wait()

    with monkeypatch.context() as old_patch:
        old_patch.setattr(lease, "release", hold_acknowledgement)
        bot._retire_signed()
        handover = asyncio.create_task(_release_gateway(bot, lease))
        try:
            await asyncio.wait_for(released.wait(), HANG_S)
            assert not lease.held and not case.handle.stopped, (
                "the release committed before its acknowledgement"
            )
            successor_time = case.started + timedelta(seconds=2)
            await case.primary.set(successor_time)
            with monkeypatch.context() as new_patch:
                async with case.new_gateway(
                    new_patch, base=successor_time, server=case.server
                ) as successor:
                    yield successor
        finally:
            acknowledged.set()
            await asyncio.wait_for(handover, HANG_S)
    assert case.handle.stopped, "the old gateway stops after the actual acknowledgement"


@pytest.mark.parametrize("old_has_lock", [True, False], ids=["old_first", "new_first"])
async def test_production_handover_keeps_the_higher_proof_in_both_lock_orders(
    production_evidence, monkeypatch, old_has_lock
):
    case, bot, guild, _, readers, _, _, _, _ = production_evidence
    assert await bot._audience_sync.reconcile(guild)
    older = await case.confirm(1)
    fixed = await _saved_production_proof(readers)
    async with readers.begin() as session:
        assert isinstance(await confirm_proof_in(session, proof=fixed), ProofConfirmation)
    loop = asyncio.get_running_loop()
    selected, returned = asyncio.Event(), asyncio.Event()
    resolve = threading.Event()
    withdraw = proof.withdraw
    outcomes = []

    async def hold_old(session, **values):
        if values["certification"] != older.certification:
            return await withdraw(session, **values)
        if old_has_lock:
            result = await withdraw(session, **values)
        loop.call_soon_threadsafe(selected.set)
        resolve.wait()
        if not old_has_lock:
            result = await withdraw(session, **values)
        outcomes.append(result)
        loop.call_soon_threadsafe(returned.set)
        return result

    monkeypatch.setattr(proof, "withdraw", hold_old)
    bot._retire_signed()
    try:
        await asyncio.wait_for(selected.wait(), HANG_S)
        async with _successor_during_release(production_evidence, monkeypatch) as successor:
            new, new_bot, new_guild, new_lease, new_readers, _, _, _, _ = successor
            assert new_lease.held and await new_bot._audience_sync.reconcile(new_guild)
            try:
                if old_has_lock:

                    async def successor_submitted():
                        return any(
                            "WHERE proof.certification < excluded.certification" in statement
                            for statement in new.sql
                        )

                    await new.wait_for(successor_submitted)
                    assert (await new.evidence()).certification == older.certification, (
                        "the successor's actual statement cannot commit through the old row lock"
                    )
                    resolve.set()
                    await asyncio.wait_for(returned.wait(), HANG_S)
                    higher = await new.confirm(2)
                else:
                    higher = await new.confirm(2)
                    assert not returned.is_set(), "the old withdrawal has not reached its row lock"
                    resolve.set()
                    await asyncio.wait_for(returned.wait(), HANG_S)
                    await case.steps.idle()
                assert higher.certification > older.certification
                assert outcomes == [None if old_has_lock else EvidenceRefusal.NOT_CURRENT]
                latest = await new.evidence()
                assert (latest.certification, latest.generation, latest.confirmed_at) == (
                    higher.certification,
                    higher.generation,
                    higher.confirmed_at,
                ), "the old withdrawal cannot replace the successor's exact proof"
                async with read_only_snapshot(new_readers) as session:
                    new_snapshot = await read_proof_in(session, tenant_id=TENANT)
                async with new_readers.begin() as session:
                    assert isinstance(
                        await confirm_proof_in(session, proof=new_snapshot.proof), ProofConfirmation
                    )
                    assert await confirm_proof_in(session, proof=fixed) is ProofReadRefusal.OWNER
            finally:
                resolve.set()
    finally:
        resolve.set()


async def test_fresh_comparison_refuses_a_successor_candidate_after_a_delayed_ordinary_write(
    production_evidence, db_preflight, monkeypatch
):
    from daimon.adapters.discord import audience_raw, audience_sync, member_sync
    from daimon.core.stores.discord_raw_facts import raw_facts_in

    case, bot, guild, _, old_readers, caller, role, tasks, _ = production_evidence
    old_sync = bot._audience_sync
    assert await old_sync.reconcile(guild)
    older = await case.confirm(1)
    async with read_only_snapshot(old_readers) as session:
        old_snapshot = await read_proof_in(session, tenant_id=TENANT)
    assert old_snapshot.proof is not None
    async with old_readers.begin() as session:
        assert isinstance(
            await confirm_proof_in(session, proof=old_snapshot.proof), ProofConfirmation
        )
    writer_entered, release_writer, release_related = (asyncio.Event() for _ in range(3))
    put_roles = audience_raw.raw_store.put_roles
    retire = audience_sync.facts_store.retire_facts
    update_members = member_sync.members_store.update_member_states

    async def hold_old_role(session, **values):
        assert asyncio.current_task() is old_sync._raw_writers[TENANT]
        writer_entered.set()
        await release_writer.wait()
        await put_roles(session, **values)

    async def hold_related_retirement(*args, **kwargs):
        if asyncio.current_task() is old_sync._writers.get(TENANT):
            await release_related.wait()
        return await retire(*args, **kwargs)

    async def hold_related_mirror(*args, **kwargs):
        if asyncio.current_task() in tasks:
            await release_related.wait()
        return await update_members(*args, **kwargs)

    monkeypatch.setattr(audience_raw.raw_store, "put_roles", hold_old_role)
    monkeypatch.setattr(audience_sync.facts_store, "retire_facts", hold_related_retirement)
    monkeypatch.setattr(member_sync.members_store, "update_member_states", hold_related_mirror)
    changed_bits = fake.VIEW_BIT | fake.READ_BIT | 32
    try:
        await bot.ws.received_message(
            json.dumps(
                {
                    "op": 0,
                    "t": "GUILD_ROLE_UPDATE",
                    "s": 2,
                    "d": {"guild_id": str(fake.GUILD), "role": role(fake.CORE, changed_bits)},
                }
            )
        )
        await asyncio.wait_for(writer_entered.wait(), HANG_S)
        writer = old_sync._raw_writers[TENANT]
        async with _successor_during_release(production_evidence, monkeypatch) as successor:
            new, new_bot, new_guild, _, readers, _, _, _, _ = successor
            assert await new_bot._audience_sync.reconcile(new_guild)
            higher = await new.confirm(2)
            assert higher.certification > older.certification
            async with _room_reader(new, db_preflight) as (candidate, confirm):
                saved = await candidate(caller)
                assert isinstance(saved, EvidenceCandidate) and isinstance(
                    await confirm(saved), SignedEvidence
                )
                assert not saved.facts.asker_platform_admin
                release_writer.set()
                await asyncio.wait_for(writer, HANG_S)
                async with read_only_snapshot(readers) as session:
                    raw = await raw_facts_in(session, TENANT)
                    assert raw is not None and raw.complete and raw.generation == higher.generation
                    assert raw.facts.roles[str(fake.CORE)] == changed_bits, (
                        "the old in-place writer affected the successor's raw generation"
                    )
                async with readers.begin() as session:
                    assert await session.scalar(text("SHOW transaction_isolation")) == (
                        "read committed"
                    )
                    assert isinstance(
                        await confirm_proof_in(session, proof=saved.proof), ProofConfirmation
                    ), "the successor's exact proof still confirms on the same connection"
                    assert (
                        await confirm_proof_in(session, proof=old_snapshot.proof)
                        is ProofReadRefusal.OWNER
                    ), "the predecessor fails the live owner check"
                fresh = await candidate(caller)
                assert isinstance(fresh, EvidenceRefused) and fresh.reason == "invalid", (
                    "fresh comparison rejects the changed contents"
                )
                confirmed = await confirm(saved)
                assert isinstance(confirmed, SignedEvidence), (
                    "confirmation of an already prepared candidate can still use the stored proof"
                )
                assert confirmed.generation == higher.generation
                assert confirmed.certification == higher.certification
                assert confirmed.asker_platform_admin == saved.facts.asker_platform_admin
    finally:
        release_writer.set()
        release_related.set()
        async with asyncio.timeout(HANG_S):
            await asyncio.gather(*tasks)
            await old_sync.settle()
