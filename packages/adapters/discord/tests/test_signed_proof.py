"""Committing qualification tests with an independent database reader."""

from __future__ import annotations

import ast
import asyncio
import inspect
import json
import threading
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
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
from daimon.core._models import Space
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
from daimon.core.stores.spaces import put_named_spaces, workspace_space_id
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
                    assert not self.handle.inbox.failed, (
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
            "nsfw": False,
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
        session.add(
            Space(
                id=workspace_space_id(TENANT),
                tenant_id=TENANT,
                kind="workspace",
                label="workspace",
            )
        )
        await session.flush()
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


async def test_lost_worker_cannot_recover_from_healthy_reports(installation, monkeypatch):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    inbox = case.handle.inbox
    offer = inbox.offer

    def reject_writer(notice):
        return False if notice.kind == "writers_changed" else offer(notice)

    monkeypatch.setattr(inbox, "offer", reject_writer)
    case.handle.writers_changed(TENANT, replace(case.handle.writers[TENANT], raw_version=1))
    # A later notice exposes the missing number even if the worker ignores lost_through.
    case.dispatch("MESSAGE_CREATE", _message(1, fake.CORE))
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
async def test_restriction_transitions_withdraw_and_recover(installation, monkeypatch, protected):
    case = installation
    fields = {"features": [], "nsfw_level": 0}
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
    for nsfw in (True, None):
        case.server.channels[0]["nsfw"] = nsfw
        case.dispatch("CHANNEL_UPDATE", {**case.server.channels[0], "guild_id": str(fake.GUILD)})
        await case.applied()
        assert case.driver._projections == {}, (
            "changed or unknown room restriction withdraws the affected evidence"
        )
        assert (await case.withdrawn()).certification == first.certification
        first = await case.confirm(await case.publish(await case.take()))
    case.server.channels[0]["nsfw"] = False
    case.dispatch("CHANNEL_UPDATE", {**case.server.channels[0], "guild_id": str(fake.GUILD)})
    await case.applied()
    assert (await case.evidence()).confirmed_at == first.confirmed_at, (
        "a room certified as unknown stays excluded, so a later known value needs no withdrawal"
    )


@pytest.mark.parametrize(
    "crossing",
    [
        "unknown_room",
        "unknown_category",
        "excluded_parent",
        "excluded_category",
        "unknown_thread",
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
    room = case.server.channels[0]
    category = case.server.channels[-1]
    thread = _thread()
    case.server.threads.append(thread)
    if crossing == "unknown_room":
        room["nsfw"] = None
    elif crossing == "unknown_category":
        category["nsfw"] = None
    elif crossing == "excluded_parent":
        room["nsfw"] = True
    elif crossing == "excluded_category":
        category["nsfw"] = True
    elif crossing == "unknown_thread":
        thread["nsfw"] = True

    first = await _fresh(case)
    await _settled(case)
    guild = case.driver._guilds[TENANT]
    predecessor = guild.proof
    projection = case.driver._projections[fake.GUILD]
    epoch = guild.epoch
    room["nsfw"] = False
    category["nsfw"] = False
    thread["nsfw"] = False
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
        if crossing == "unknown_room":
            name, payload = "CHANNEL_UPDATE", dict(room, guild_id=G, nsfw=True)
        elif crossing == "unknown_category":
            name, payload = "CHANNEL_UPDATE", dict(category, guild_id=G, nsfw=True)
        elif crossing in ("excluded_parent", "excluded_category", "unknown_thread"):
            name, payload = "THREAD_UPDATE", dict(thread, guild_id=G, nsfw=True)
        elif crossing == "same_role":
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
        ScanFacts({}, {}, {}, frozenset(), 0, ()),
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
    case.server.channels[0]["nsfw"] = None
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
    for value in (True, False):
        case.dispatch(
            "CHANNEL_UPDATE",
            {**case.server.channels[0], "guild_id": G, "nsfw": value},
        )
    await _settled(case)
    assert guild.taken is None and not guild.parsed
    assert guild.proof is not None

    case.server.channels[0]["nsfw"] = False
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
        ScanFacts({"1": "8"}, {"8": False}, {"1": False, "2": False}, frozenset(), 0, ()),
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


FIXED_CONTENTS_SHA256 = "031064edf4c50bcf5bf16d2df87320bd1270fdaa62ec2c99f3128c8a7cc65800"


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
                "nsfw": False,
                "permission_overwrites": [],
            }
        )
    first = await case.confirm(await case.publish(await case.take()))
    assert case.driver._projections[fake.GUILD].scan_facts.category_nsfw == {
        "8": False,
        "9": False,
        "10": False,
    }, "three actual categories carry restriction entries"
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
    case.handle._offer(
        "published",
        other,
        tenant,
        worker.Publication(1, False, ROLES, None, None, None),
    )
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
