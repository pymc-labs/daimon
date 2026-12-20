"""Committing qualification tests with an independent database reader."""

from __future__ import annotations

import asyncio
import json
import threading
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from secrets import randbits

import pytest
from daimon.adapters.discord import signed_proof as proof
from daimon.adapters.discord import signed_worker as worker
from daimon.adapters.discord.audience_raw import raw_facts_of
from daimon.adapters.discord.audience_rest import rooms_from_snapshot
from daimon.adapters.discord.member_sync import tenant_of
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.db import read_only_snapshot
from daimon.core.member_reloads import MemberState
from daimon.core.stores.access_policy import load_access_policy_and_revision, set_access_policy
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.discord_gateway_lease import DISCORD_GATEWAY_LOCK_KEY
from daimon.core.stores.discord_raw_facts import replace_raw_facts
from daimon.core.stores.discord_signed_evidence import EvidenceRefusal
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

    async def publish(self, ticket, *, raw=True, before_commit=None):
        reader = self.api.reader()
        if ticket is None:
            snapshot = await reader.read(fake.GUILD, now=self.started)
        else:
            snapshot = await reader.read(
                fake.GUILD, now=self.started, on_parsed=self.handle.on_parsed(ticket)
            )
        rooms = rooms_from_snapshot(snapshot, internal_role_ids=ROLES[0], team_role_ids=ROLES[1])
        async with self.sessions.begin() as session:
            generation = await publish_facts(
                session,
                tenant_id=TENANT,
                rooms=rooms,
                now=self.started,
                fresh_until=self.started + timedelta(seconds=400),
            )
            if raw:
                await replace_raw_facts(
                    session,
                    tenant_id=TENANT,
                    generation=generation,
                    facts=raw_facts_of(snapshot),
                    now=self.started,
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
