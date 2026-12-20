"""Committing qualification tests with an independent database reader."""

from __future__ import annotations

import ast
import asyncio
import inspect
import json
import threading
from contextlib import asynccontextmanager, suppress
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
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.db import read_only_snapshot
from daimon.core.member_reloads import MemberState
from daimon.core.signed_contents import ScanFacts
from daimon.core.stores.access_policy import load_access_policy_and_revision, set_access_policy
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.discord_gateway_lease import DISCORD_GATEWAY_LOCK_KEY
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
from daimon.core.stores.tenants import set_provision_status
from daimon.core.stores.workspace_members import replace_members
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import require_owned_sessionmaker
from daimon.testing.factories import make_tenant
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from . import audience_fakes as fake
from .signed_support import (
    ActiveHandle,
    Clock,
    ObservedWorker,
    PrimaryClock,
    connect,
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
        self.passes = 0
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
            async with asyncio.timeout(3):
                while not (value := await condition()):
                    await self.signal.wait()
                    self.signal.clear()
                return value
        except TimeoutError:
            pytest.fail(f"the worker never reached {condition.__name__}")

    async def take(self):
        async def take_ready():
            return self.handle.take_ready_allocation(fake.GUILD, TENANT)

        return await self.wait_for(take_ready)

    async def publish(self, ticket, *, raw=True, before_commit=None, now=None):
        now = self.started if now is None else now
        reader = self.api.reader()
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
        async def confirmation_committed():
            row = await self.evidence()
            return row if row and row.generation == generation and row.confirmed_at else None

        return await self.wait_for(confirmation_committed)

    async def withdrawn(self):
        async def withdrawal_committed():
            row = await self.evidence()
            return row if row and row.confirmed_at is None else None

        return await self.wait_for(withdrawal_committed)

    async def several_passes(self):
        passes = self.passes

        async def worker_passes():
            return self.passes >= passes + 5

        await self.wait_for(worker_passes)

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

    async def advance(self, seconds):
        elapsed = self.clock.now + seconds
        await self.primary.set(self.started + timedelta(seconds=elapsed))
        self.clock.now = elapsed
        self.handle._emit_report()

    async def step_to(self, seconds, step=1.9):
        # Each step stays below the database step limit, so no phase times out.
        while self.clock.now < seconds:
            await self.advance(min(step, seconds - self.clock.now))
            await self.applied()

            async def worker_observed():
                return self.handle.inbox.worker_at == self.clock.now

            await self.wait_for(worker_observed)

    async def applied(self):
        through = self.handle.issued

        async def processed():
            return self.driver.processed >= through

        await self.wait_for(processed)

    def dispatch(self, name, payload):
        self.handle.frame(json.dumps({"op": 0, "t": name, "s": 2, "d": payload}))


@pytest.fixture
async def installation(
    db_clean, db_preflight, db_schema, db_committing_engine, db_nullpool_engine, monkeypatch
):
    for engine in (db_committing_engine, db_nullpool_engine):
        require_owned_sessionmaker(engine)
    owner_key = randbits(62)
    primary = PrimaryClock(db_schema, db_nullpool_engine)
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
            {"gateway": DISCORD_GATEWAY_LOCK_KEY, "owner": owner_key},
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
        monkeypatch.setattr(worker, "SIGNED_IDLE_S", 0.001)
        monkeypatch.setattr(worker, "SIGNED_WATCHDOG_S", 0.003)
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

        original_init = proof.SignedProof.__init__
        original_maintain = proof.SignedProof._maintain

        def observe_driver(driver, *args):
            original_init(driver, *args)
            case.driver = driver

        async def observe_maintenance(driver):
            case.passes += 1
            loop.call_soon_threadsafe(signal.set)
            return await original_maintain(driver)

        monkeypatch.setattr(proof.SignedProof, "__init__", observe_driver)
        monkeypatch.setattr(proof.SignedProof, "_maintain", observe_maintenance)

        daemon = ObservedWorker(
            worker.WorkerConfig(db_preflight.url, (), True, owner_key),
            inbox,
            runner=proof.run_proof,
            engine_factory=engine_for,
        )
        daemon.start()
        try:
            async with asyncio.timeout(3):
                await ready.wait()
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


async def test_renew_rereads_eligibility_after_its_frozen_clock(installation):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    await case.switch("off")
    await case.advance(3)
    await case.advance(3)
    assert (await case.withdrawn()).certification == first.certification, (
        "renewal withdraws the proof after Spaces switches off"
    )
    assert not any("SET confirmed_at" in statement for statement in case.sql), (
        "renewal rereads eligibility instead of reusing the earlier pass"
    )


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
        async with asyncio.timeout(3):
            await self.entered.wait()

    def release(self):
        if self.future is not None:
            future = self.future
            future.get_loop().call_soon_threadsafe(future.set_result, None)


@pytest.mark.parametrize("failure", [False, True])
async def test_processed_advances_only_after_classification(monkeypatch, failure):
    clock = Clock()
    handle = ActiveHandle(7, clock=clock, guilds=(fake.GUILD,))
    handle.ownership_restored()
    inbox = handle.bind(asyncio.get_running_loop())
    driver = proof.SignedProof(worker.WorkerConfig("", (), True, 7), inbox, async_sessionmaker())
    driver._watchdog()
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
        driver._watchdog_handle.cancel()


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


async def test_popped_raw_batch_blocks_comparison_and_renewal(installation):
    case = installation
    ticket = await case.take()
    case.handle.writers_changed(
        TENANT, replace(case.handle.writers[TENANT], raw_active=1, raw_version=1)
    )
    generation = await case.publish(ticket)
    await case.applied()
    assert not any("REPEATABLE READ" in statement for statement in case.sql), (
        "a popped batch prevents comparison before any snapshot begins"
    )
    case.handle.writers_changed(
        TENANT, replace(case.handle.writers[TENANT], raw_active=0, raw_version=2)
    )
    first = await case.confirm(generation)
    case.handle.writers_changed(
        TENANT, replace(case.handle.writers[TENANT], raw_active=1, raw_version=3)
    )
    await case.advance(3)
    await case.advance(2)
    await case.applied()
    assert not any("FOR UPDATE" in statement for statement in case.sql), (
        "a popped batch prevents renewal before the proof-row lock"
    )
    case.handle.writers_changed(
        TENANT, replace(case.handle.writers[TENANT], raw_active=0, raw_version=4)
    )

    async def renewed():
        row = await case.evidence()
        return row if row and row.confirmed_at > first.confirmed_at else None

    assert (await case.wait_for(renewed)).certification == first.certification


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
        # The worker loop stops inside its watchdog while the gateway keeps reporting.
        watchdog = proof.SignedProof._watchdog
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()

        def stall(driver):
            if not release.is_set():
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(3), "the test releases the stalled worker"
            watchdog(driver)

        monkeypatch.setattr(proof.SignedProof, "_watchdog", stall)
        async with asyncio.timeout(3):
            await entered.wait()
        for _ in range(5):
            await case.advance(1)
        await case.advance(0.1)
        release.set()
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


@pytest.mark.parametrize("initial", [0, 32], ids=["gain", "loss"])
async def test_manage_server_change_withdraws_authorizing_publication(installation, initial):
    case = installation
    case.server.roles[fake.FRIEND] = fake.VIEW_BIT | fake.READ_BIT | initial
    first = await case.confirm(await case.publish(await case.take()))
    case.dispatch(
        "GUILD_ROLE_UPDATE",
        {
            "guild_id": str(fake.GUILD),
            "role": {
                "id": str(fake.FRIEND),
                "permissions": str(fake.VIEW_BIT | fake.READ_BIT | initial | 1),
            },
        },
    )
    await case.applied()
    assert (await case.evidence()).certification == first.certification
    changed = fake.VIEW_BIT | fake.READ_BIT | (32 ^ initial)
    case.dispatch(
        "GUILD_ROLE_UPDATE",
        {
            "guild_id": str(fake.GUILD),
            "role": {"id": str(fake.FRIEND), "permissions": str(changed)},
        },
    )

    async def withdrawn_or_applied():
        return case.driver.processed >= case.handle.issued - 1 and not case.driver._projections

    await case.wait_for(withdrawn_or_applied)
    assert (await case.withdrawn()).certification == first.certification, (
        "changing Manage Server withdraws the existing proof"
    )
    case.server.roles[fake.FRIEND] = changed
    second = await case.confirm(await case.publish(await case.take()))
    assert second.certification > first.certification


@pytest.mark.parametrize("archived", [True, False], ids=["archived", "active"])
async def test_unprojected_archived_thread_pauses_until_fresh_publication(installation, archived):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    case.dispatch(
        "THREAD_UPDATE",
        {
            "guild_id": str(fake.GUILD),
            "id": "9",
            "parent_id": "1",
            "type": 11,
            "thread_metadata": {"archived": archived},
        },
    )
    await case.applied()
    if archived:
        assert case.driver._projections == {}, (
            "an unprojected archived public thread pauses signed evidence"
        )
        assert (await case.withdrawn()).certification == first.certification
        assert (
            await case.confirm(await case.publish(await case.take()))
        ).certification > first.certification
    else:
        assert (await case.evidence()).confirmed_at == first.confirmed_at, (
            "an otherwise compatible active thread is harmless"
        )


@pytest.mark.parametrize("parents", [["99"], ["1", "99"], ["8"], ["3"], []])
async def test_thread_list_unknown_parent_withdraws_even_with_known_threads(installation, parents):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    case.dispatch(
        "THREAD_LIST_SYNC",
        {
            "guild_id": str(fake.GUILD),
            "channel_ids": parents,
            "threads": [],
            "members": [],
        },
    )
    await case.applied()
    if parents:
        assert case.driver._projections == {}, (
            "every unknown or invalid parent withdraws the scoped proof"
        )
        assert (await case.withdrawn()).certification == first.certification
    else:
        assert (await case.evidence()).confirmed_at == first.confirmed_at, (
            "empty explicit coverage changes nothing"
        )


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


async def test_failed_eligibility_refresh_withdraws_active_proof(installation, monkeypatch):
    case = installation
    first = await case.confirm(await case.publish(await case.take()))
    actual = proof.SignedProof._eligible

    async def timeout_on_allocation(driver, *args):
        if driver._phase == "allocate":
            raise TimeoutError
        return await actual(driver, *args)

    monkeypatch.setattr(proof.SignedProof, "_eligible", timeout_on_allocation)
    case.handle.writers_changed(
        TENANT, replace(case.handle.writers[TENANT], raw_active=1, raw_version=1)
    )
    await case.advance(3)
    await case.advance(2)

    async def refresh_finished():
        return case.driver._guilds[TENANT].last_refusal == ("timeout", "eligibility", None)

    await case.wait_for(refresh_finished)
    assert case.driver._projections == {}, (
        "an eligibility timeout withdraws the acknowledged projection"
    )
    assert (await case.withdrawn()).certification == first.certification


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
        await case.advance(2)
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
        result = await actual_grant(session, **kwargs)
        if boundary == "statement":
            await gate.hold()
        return result

    async def pause_exit(stack, error):
        await actual_exit(stack, error)
        if boundary == "acknowledgement" and case.driver._phase == "grant" and error is None:
            await gate.hold()

    loop = asyncio.get_running_loop()
    polled = asyncio.Event()
    drains = []
    actual_drain = proof.SignedProof._drain

    async def count_drains(driver):
        if seen_request.is_set():
            drains.append(None)
            if len(drains) == 10:
                loop.call_soon_threadsafe(polled.set)
        await actual_drain(driver)

    monkeypatch.setattr(case.handle, "_report", stop_report)
    monkeypatch.setattr(proof, "grant", pause_write)
    monkeypatch.setattr(proof.SignedProof, "_exit", staticmethod(pause_exit))
    monkeypatch.setattr(proof.SignedProof, "_drain", count_drains)
    ticket = await case.take()
    await case.publish(ticket)
    if boundary == "report":
        async with asyncio.timeout(3):
            await seen_request.wait()
            # The worker keeps polling with an empty queue while the report is withheld.
            await polled.wait()
        assert grant_attempts == [], (
            "an empty FIFO cannot acknowledge the requested post-clock report"
        )
        case.handle.invalidate(TENANT, "raw_failed")
        monkeypatch.setattr(case.handle, "_report", original_report)
        await case.applied()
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
    actual_snapshot = proof.read_only_snapshot
    actual_compare = proof.SignedProof._compare
    loop = asyncio.get_running_loop()
    held, window = asyncio.Event(), asyncio.Event()
    release = threading.Event()
    phase = {}
    opened = []

    async def short_comparison(driver, *args):
        monkeypatch.setattr(worker, "SIGNED_DB_STEP_S", 0.05)
        return await actual_compare(driver, *args)

    @asynccontextmanager
    async def resistant_close(sessions):
        monkeypatch.setattr(worker, "SIGNED_DB_STEP_S", 2.0)
        phase["task"] = asyncio.current_task()
        async with actual_snapshot(sessions) as session:
            yield session
            loop.call_soon_threadsafe(held.set)
            # A close that ignores cancellation keeps its connection until it finishes.
            while not release.is_set():
                with suppress(asyncio.CancelledError):
                    await asyncio.sleep(worker.SIGNED_IDLE_S)

    watchdog = proof.SignedProof._watchdog
    ticks = []

    def count_ticks(driver):
        task = phase.get("task")
        if task is not None and task.cancelling():
            ticks.append(None)
            if len(ticks) == 3:
                loop.call_soon_threadsafe(window.set)
        watchdog(driver)

    monkeypatch.setattr(proof.SignedProof, "_compare", short_comparison)
    monkeypatch.setattr(proof, "read_only_snapshot", resistant_close)
    monkeypatch.setattr(proof.SignedProof, "_watchdog", count_ticks)
    await case.publish(await case.take())
    sessions = case.driver.sessions

    def observe_open(*args, **kwargs):
        if held.is_set() and not release.is_set():
            opened.append(None)
            loop.call_soon_threadsafe(window.set)
        return sessions(*args, **kwargs)

    refusals = []
    refuse = proof.SignedProof._refusal

    def record_refusal(driver, guild, phase, reason, cause=None, error=None):
        refusals.append((phase, reason, cause, type(error).__name__ if error else None))
        refuse(driver, guild, phase, reason, cause, error)

    monkeypatch.setattr(proof.SignedProof, "_refusal", record_refusal)
    monkeypatch.setattr(case.driver, "sessions", observe_open)
    try:
        async with asyncio.timeout(3):
            await held.wait()
        # Work that needs the database is waiting while the close still runs.
        case.handle.invalidate(TENANT, "raw_failed")
        async with asyncio.timeout(3):
            await window.wait()
        assert opened == [], "the timed-out phase keeps the lane until its close finishes"
    finally:
        release.set()

    async def refused():
        return ("compare", "timeout", "transaction_exit", "TimeoutError") in refusals

    await case.wait_for(refused)
    assert await case.evidence() is None, "a timed-out comparison grants nothing"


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
        driver._watchdog_handle.cancel()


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
    ],
)
async def test_only_matching_active_on_tenant_qualifies(
    db_clean, db_committing_engine, defect, refusal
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
    handle = ActiveHandle(7)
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
    real_floor = datetime(2026, 1, 1, tzinfo=UTC)
    try:
        async with read_only_snapshot(sessions) as session:
            assert statements == ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"]
            tenants = await session.scalar(text("SELECT count(*) FROM tenants"))
            assert await database_clock(session) == controlled, "the worker reads the test clock"
            assert await session.scalar(text("SELECT pg_catalog.clock_timestamp()")) > real_floor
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
                assert await conn.scalar(text("SELECT clock_timestamp()")) > real_floor, (
                    "ordinary and owner connections keep the real clock"
                )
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
    await case.applied()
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
    await case.advance(2)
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
    await case.advance(2)
    burst()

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
        await gate.wait()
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

    async def refused():
        return ("compare", "contents", "digest_mismatch", None) in refusals

    await case.wait_for(refused)
    assert await case.evidence() is None, "a late write after publication refuses the grant"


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
