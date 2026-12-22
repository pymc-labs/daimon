"""Execution identity and its transaction boundary on committing PostgreSQL sessions."""

from __future__ import annotations

import ast
import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from daimon.core import session_fence_retry
from daimon.core._models import (
    ErasedPrincipal,
    MuxOperation,
    PlatformPrincipal,
    Tenant,
    ThreadLease,
    ThreadSession,
    TurnOrigin,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.call_place import CallPlace
from daimon.core.config import Settings
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_release import DoorRelease, ReleasedReceiver
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import DoorAuthority, DoorTokenFacts, mint_door_mcp_token
from daimon.core.mcp_identity import RelayBinding
from daimon.core.mux_backend import resource_scope
from daimon.core.session_preparation_gate import pool_headroom
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores import (
    UnflushedReadState,
    access_policy,
    mux_erasure,
    mux_state,
    turn_origins,
)
from daimon.core.stores.domain import ReadStamp, Role
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import new_thread_session
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ScopeViolation
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease, Slot
from pydantic import ValidationError
from sqlalchemy import Connection, event, exc, func, insert, select, text, update
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from sqlalchemy.pool import StaticPool
from sqlalchemy.util import await_only
from structlog.testing import capture_logs

from .conftest import OriginClock, wait_for_origin_lock

INSTANT = datetime(2026, 12, 1, tzinfo=UTC)
TTL = timedelta(seconds=90)


@pytest.fixture
def execution_api():
    # Keep the cases collectable when the execution module has yet to be added.
    from daimon.core import door_execution

    return door_execution


@dataclass(frozen=True)
class RunningExecution:
    clock: OriginClock
    credential: DoorTokenFacts
    principal_id: UUID
    origin_id: UUID
    binding: ProviderBinding
    lease: Lease
    snapshot: SessionSnapshot

    @property
    def sessions(self):
        return self.clock.sessions

    @property
    def authority(self):
        return self.credential.authority

    @property
    def mapping_id(self):
        return self.authority.relay.session_key

    async def cancel(self, *, status="pending", attempt=0, kind="cancel", **corruption):
        key = f"turn-1:{kind}:{attempt}"
        scope = resource_scope(
            tenant_id=str(self.authority.tenant_id),
            account_id=str(self.authority.account_id),
            authorization_id="admitted-turn",
        )
        async with self.sessions.begin() as writer:
            row = (
                await mux_state.begin_operation(
                    writer,
                    scope,
                    key=key,
                    request_digest="item-a",
                    operation_id="item-b",
                    now=self.clock.now(),
                    slot=self.lease.slot,
                )
            ).record.model_dump(mode="json")
            row["operation"]["status"] = status
            if corruption.get("wrong_key"):
                row["operation"]["key"] = "turn-2:cancel:0"
            if corruption.get("absent_slot"):
                row["slot"] = None
            if corruption.get("wrong_slot"):
                row["slot"]["account_id"] = "user-2"
            if corruption.get("wrong_owner"):
                row["principal_id"] = "user-2"
            columns = {"record": None if corruption.get("null_body") else row, "status": status}
            if corruption.get("wrong_row_owner"):
                columns["principal_id"] = "user-2"
            await writer.execute(
                update(MuxOperation).where(MuxOperation.key == key).values(**columns)
            )

    async def set_origin(self, **columns):
        async with self.sessions.begin() as db:
            await db.execute(
                update(TurnOrigin).where(TurnOrigin.id == self.origin_id).values(**columns)
            )

    async def identify(self, api, *, credential=None):
        async with self.sessions() as db:
            return await api.identify_execution(db, facts=credential or self.credential)

    def lock(self, api, pin, *, phase="dispatch", sessions=None, deadline=None, principal_id=None):
        return api.locked_execution(
            sessions or self.sessions,
            pin=pin,
            principal_id=principal_id or self.principal_id,
            phase=phase,
            deadline=deadline if deadline is not None else asyncio.get_running_loop().time() + 3,
        )


@pytest.fixture
def running_execution(origin_clock):
    @asynccontextmanager
    async def seed(channel="11", *, initial=INSTANT) -> AsyncIterator[RunningExecution]:
        async with origin_clock(initial) as clock:
            grant = str(uuid4())
            snapshot = SessionSnapshot(
                ma_agent_id="agent-1",
                model_id="model-1",
                system_sha256=None,
                skills_sha256="skills",
                environment_id="env-1",
                repo_url=None,
                repo_branch=None,
                memory_store_id=None,
                vault_id=None,
                chat_session_id=grant,
                tools_sha256="tools",
                mcp_servers_sha256="servers",
                env_sha256=None,
                agent_version=1,
                agent_name="agent-a",
            )
            settings = Settings.model_validate(
                {
                    "database": {"url": "postgresql+asyncpg://example.invalid/example"},
                    "mcp": {"public_url": "https://app.example/mcp"},
                    "mcp_identity": {
                        "servers": [
                            {
                                "name": "receiver-a",
                                "audience": "receiver-a",
                                "issuer": "example",
                                "url": "https://receiver.example/mcp",
                                "agents": ["agent-a"],
                                "workspaces": ["discord:1"],
                                "door": {"tools": [["summary", "read"]]},
                            }
                        ]
                    },
                }
            )
            (registration,) = eligible_door_registrations(settings)
            async with clock.sessions.begin() as db:
                tenant = await make_tenant(db, platform="discord", workspace_id="1")
                account = await make_account(db, tenant=tenant)
                principal = await make_platform_principal(
                    db,
                    platform="discord",
                    external_id="7",
                    tenant=tenant,
                    account=account,
                )
                mapping = await new_thread_session(
                    db,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    thread_id="12",
                    ma_session_id="session-1",
                    ma_agent_id="agent-1",
                    channel_id=channel,
                    budget_channel_id=channel,
                    effective_config=snapshot,
                    created_at=INSTANT,
                )
                origin = await turn_origins.create_origin(
                    db,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    platform="discord",
                    parent_channel_id="11",
                    thread_id="12",
                    responder_ma_agent_id="agent-1",
                    responder_name="agent-a",
                    configuration_target_ma_agent_id=None,
                    configuration_target_name=None,
                    role=Role.USER,
                    now=clock.now(),
                    expires_at=clock.now() + timedelta(minutes=3),
                    sender_foreign=False,
                    shared_channel=False,
                    public_thread=True,
                    platform_message_id="13",
                    direct_mention_message_id="13",
                    direct_mention_user_id="7",
                    mention_check=lambda: True,
                )
                slot = Slot(
                    thread=ThreadRef(
                        channel=ChannelRef(
                            tenant_id=str(tenant.id),
                            platform="discord",
                            channel_id=channel or "",
                        ),
                        thread_id="12",
                    ),
                    account_id=str(account.id),
                )
                binding = ProviderBinding(
                    id="item-a",
                    thread=slot.thread,
                    provider=MANAGED_AGENTS.provider,
                    profile=MANAGED_AGENTS.profile_id,
                    native_refs={"session": "session-1", "agent": "agent-0"},
                    generation=1,
                    config_revision=1,
                    legacy_account_id=slot.account_id,
                )
                await mux_state.put_binding(db, binding, expected_generation=0)
                lease = await mux_state.acquire_lease(
                    db,
                    slot,
                    holder="worker-1",
                    turn_id="turn-1",
                    clock=clock.read,
                    ttl=TTL,
                )
                stamp = await turn_origins.bind_origin_session(
                    db,
                    origin_id=origin.id,
                    chat_session_id=grant,
                    human_invocation=True,
                    memory_read_only=True,
                    attended=True,
                    lease=lease,
                    direct_mention_message_id="13",
                    direct_mention_user_id="7",
                    mention_check=lambda: True,
                )
                assert stamp == (grant, "worker-1", 1)
                issued = await mint_door_mcp_token(
                    db,
                    settings=settings,
                    authority=DoorAuthority(
                        registration,
                        tenant.id,
                        account.id,
                        derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1"),
                        RelayBinding("agent-a", session_key=mapping.id, grant=grant),
                        None,
                        frozenset(),
                    ),
                    jti=uuid4(),
                    secret=b"synthetic receiver fixture secret",
                    now=clock.now(),
                )
            yield RunningExecution(
                clock, issued.facts, principal.id, origin.id, binding, lease, snapshot
            )

    return seed


async def _snapshot(locked):
    async with locked.snapshot() as db:
        assert await db.scalar(text("SELECT 42")) == 42


async def _decision(run, api, pin, **options):
    async with run.lock(api, pin, **options) as locked:
        await _snapshot(locked)


async def _identify_read(run, api):
    async with run.sessions() as db:
        return await api.identify_read(db, facts=run.credential)


async def _read_number(db, _facts, _caller):
    return await db.scalar(text("SELECT 42"))


def _lock_read(run, api, pin, *, phase, read_snapshot=_read_number, credential=None):
    return api.locked_read(
        run.sessions,
        pin=pin,
        phase=phase,
        deadline=asyncio.get_running_loop().time() + 3,
        verified_hold=(credential or run.credential).authority.hold,
        read_snapshot=read_snapshot,
    )


async def _add_second_principal(run):
    async with run.sessions.begin() as writer:
        return await make_platform_principal(
            writer,
            platform="discord",
            external_id="8",
            tenant=SimpleNamespace(id=run.authority.tenant_id),
            account=SimpleNamespace(id=run.authority.account_id),
        )


def _stamp_binding(pin):
    return (pin.stamp.grant, pin.stamp.holder, pin.stamp.fence)


async def _withdraw_stamp(db, pin):
    await turn_origins.revoke_origin_read_stamp(
        db, origin_id=pin.execution.origin_id, expected_binding=_stamp_binding(pin)
    )


async def _ordinary_origin(db, run):
    return await turn_origins.get_session_origin(
        db,
        tenant_id=run.authority.tenant_id,
        account_id=run.authority.account_id,
        platform="discord",
        chat_session_id=run.authority.relay.grant,
        now=run.clock.now(),
    )


async def test_identify_read_pins_the_original_author_and_principal(
    execution_api, running_execution, inspect_pool
) -> None:
    api = execution_api
    async with running_execution() as run:
        await _add_second_principal(run)
        active, sql = inspect_pool(run.sessions.kw["bind"])
        pin, facts = await _identify_read(run, api)

        assert pin.execution.acquired_at == run.lease.acquired_at
        assert pin.execution != replace(
            pin.execution, acquired_at=pin.execution.acquired_at + timedelta(microseconds=1)
        )
        assert pin.execution == api.ExecutionPin(
            tenant_id=run.authority.tenant_id,
            account_id=run.authority.account_id,
            agent_id=run.authority.agent_id,
            agent_name="agent-a",
            mapping_id=run.mapping_id,
            ma_session_id="session-1",
            ma_agent_id="agent-1",
            grant=run.authority.relay.grant,
            origin_id=run.origin_id,
            message_id="13",
            parent_id="11",
            thread_id="12",
            slot=run.lease.slot,
            binding_id="item-a",
            generation=1,
            holder="worker-1",
            fence=1,
            turn_id="turn-1",
            acquired_at=run.lease.acquired_at,
        )
        assert pin.stamp == ReadStamp(
            run.origin_id, "13", "7", run.principal_id, run.authority.relay.grant, "worker-1", 1
        )
        assert facts.pin == pin.execution
        assert facts.mapping.id == run.mapping_id
        assert facts.mapping.effective_config == run.snapshot
        assert sql and all(len(checked_out) == 1 for _, _, checked_out in sql)
        assert not any(
            "advisory" in query.lower() or " FOR SHARE" in query or " FOR UPDATE" in query
            for _, query, _ in sql
        )
        assert not active


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("legacy-author", "changed"),
        ("absent-principal", "changed"),
        ("wrong-account", "changed"),
        ("wrong-platform", "changed"),
        ("changed-external-id", "changed"),
        ("foreign-home", "changed"),
        ("unattended", "changed"),
        ("nonhuman", "changed"),
        ("nonpublic", "changed"),
        ("absent-mention", "invocation"),
        ("partial-acquisition", "invalid"),
    ],
)
async def test_identify_read_requires_committed_authority(
    execution_api, running_execution, case, reason
) -> None:
    api = execution_api
    async with running_execution() as run:
        origin_changes = {
            "legacy-author": {"direct_mention_user_id": None},
            "unattended": {"attended": False},
            "nonhuman": {"human_invocation": False},
            "nonpublic": {"public_thread": False},
            "absent-mention": {"direct_mention_message_id": None},
            "partial-acquisition": {"lease_fence": None},
        }
        if case in origin_changes:
            await run.set_origin(**origin_changes[case])
        else:
            async with run.sessions.begin() as writer:
                principal = PlatformPrincipal.id == run.principal_id
                if case == "absent-principal":
                    await writer.execute(PlatformPrincipal.__table__.delete().where(principal))
                else:
                    changes = {
                        "wrong-platform": {"platform": "web"},
                        "changed-external-id": {"external_id": "8"},
                        "foreign-home": {"foreign_home_id": "example"},
                    }
                    if case == "wrong-account":
                        other = await make_account(
                            writer, tenant=SimpleNamespace(id=run.authority.tenant_id)
                        )
                        changes[case] = {"account_id": other.id}
                    await writer.execute(
                        update(PlatformPrincipal).where(principal).values(**changes[case])
                    )

        if reason == "changed":
            assert (await run.identify(api)).pin.origin_id == run.origin_id
        with pytest.raises(api.ExecutionRefused) as refused:
            await _identify_read(run, api)
        assert refused.value.reason == reason
        async with run.sessions() as reader:
            origin = await _ordinary_origin(reader, run)
            assert origin is not None and origin.id == run.origin_id


async def test_identify_read_rejects_split_observations(
    execution_api, running_execution, monkeypatch
) -> None:
    api = execution_api
    async with running_execution() as run:
        identify = api.identify_execution

        async def change_message(db, *, facts):
            execution = await identify(db, facts=facts)
            assert execution.pin.message_id == "13"
            await run.set_origin(platform_message_id="14", direct_mention_message_id="14")
            return execution

        with monkeypatch.context() as patch:
            patch.setattr(api, "identify_execution", change_message)
            with pytest.raises(api.ExecutionRefused) as refused:
                await _identify_read(run, api)
            assert refused.value.reason == "changed"

        pin, _ = await _identify_read(run, api)
        assert pin.execution.message_id == pin.stamp.message_id == "14"


@pytest.mark.parametrize("phase", ["dispatch", "release"])
async def test_locked_read_confirms_before_snapshot(
    execution_api, running_execution, inspect_pool, subtests, phase
) -> None:
    api = execution_api
    async with running_execution() as run:
        other = await _add_second_principal(run)
        pin, _ = await _identify_read(run, api)
        async with _lock_read(run, api, pin, phase=phase) as (_, answer):
            assert answer == 42

        active, sql = inspect_pool(run.sessions.kw["bind"])
        calls = []

        async def calculate(db, facts, caller):
            calls.append(caller)
            return await _read_number(db, facts, caller)

        await run.set_origin(direct_mention_user_id="8")
        replacement, _ = await _identify_read(run, api)
        assert replacement.stamp.principal_id == other.id
        with subtests.test("another eligible author"):
            assert (await run.identify(api)).pin == pin.execution
            with pytest.raises(api.ExecutionRefused) as refused:
                async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate):
                    pytest.fail("A changed stamp reached the protected body")
            assert refused.value.reason == "changed"
            assert not calls
            assert not any("REPEATABLE READ" in statement for _, statement, _ in sql)
            assert not active

        calls.clear()
        sql.clear()
        await run.set_origin(public_thread=False)
        with subtests.test("lost eligibility"):
            assert (await run.identify(api)).pin == pin.execution
            with pytest.raises(api.ExecutionRefused) as refused:
                async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate):
                    pytest.fail("A missing stamp reached the protected body")
            assert refused.value.reason == "changed"
            assert not calls
            assert not any("REPEATABLE READ" in statement for _, statement, _ in sql)
            assert not active

        calls.clear()
        async with run.sessions.begin() as writer:
            await _withdraw_stamp(writer, pin)
        with pytest.raises(api.ExecutionRefused) as refused:
            async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate):
                pytest.fail("A withdrawn mention reached the protected body")
        assert refused.value.reason == "invocation"
        assert not calls


@pytest.mark.parametrize("phase", ["dispatch", "release"])
async def test_locked_read_confirms_after_snapshot(
    execution_api, running_execution, monkeypatch, subtests, phase
) -> None:
    api = execution_api
    async with running_execution() as run:
        other = await _add_second_principal(run)
        pin, _ = await _identify_read(run, api)
        async with _lock_read(run, api, pin, phase=phase) as (_, answer):
            assert answer == 42

        substitutions = {
            "origin_id": uuid4(),
            "message_id": "14",
            "author_id": "8",
            "principal_id": other.id,
            "grant": str(uuid4()),
            "holder": "worker-2",
            "fence": 2,
        }

        async def check_change(change):
            observations = []
            snapshots = []
            read = turn_origins.read_stamp_in

            async def calculate(db, facts, caller):
                snapshots.append(await db.connection())
                return await _read_number(db, facts, caller)

            async def change_second(db, **kwargs):
                if not observations:
                    stamp = await read(db, **kwargs)
                    observations.append(stamp)
                    return stamp
                assert len(snapshots) == 1 and not snapshots[0].in_transaction()
                if change == "sql":
                    observations.append(None)
                    raise OperationalError("read stamp", {}, RuntimeError("fixture"))
                if change in {"author", "eligibility"}:
                    columns = (
                        {"direct_mention_user_id": "8"}
                        if change == "author"
                        else {"public_thread": False}
                    )
                    await db.execute(
                        update(TurnOrigin).where(TurnOrigin.id == run.origin_id).values(**columns)
                    )
                stamp = await read(db, **kwargs)
                if change == "author":
                    assert stamp == ReadStamp(
                        run.origin_id, "13", "8", other.id, pin.execution.grant, "worker-1", 1
                    )
                elif change == "eligibility":
                    assert stamp is None
                else:
                    assert stamp == pin.stamp
                    stamp = replace(stamp, **{change: substitutions[change]})
                observations.append(stamp)
                return stamp

            with monkeypatch.context() as patch:
                patch.setattr(api, "read_stamp_in", change_second, raising=False)
                with pytest.raises(api.ExecutionRefused) as refused:
                    async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate):
                        pytest.fail("The second stamp check let the protected body run")
                assert refused.value.reason == ("unavailable" if change == "sql" else "changed")
            assert len(observations) == 2 and observations[0] == pin.stamp
            assert len(snapshots) == 1
            assert (await _identify_read(run, api))[0] == pin

        for change in ("author", "eligibility", *substitutions, "sql"):
            with subtests.test(change=change):
                await check_change(change)

        async with run.sessions.begin() as writer:
            await _withdraw_stamp(writer, pin)
        with pytest.raises(api.ExecutionRefused) as refused:
            async with _lock_read(run, api, pin, phase=phase):
                pytest.fail("A withdrawn mention reached the protected body")
        assert refused.value.reason == "invocation"


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize("channel", [None, "11", "14"])
@pytest.mark.parametrize("held", [False, True])
async def test_locked_read_constructs_the_original_call_place(
    execution_api, running_execution, phase, channel, held
) -> None:
    api = execution_api
    async with running_execution(channel=channel) as run:
        await _add_second_principal(run)
        hold = TurnHold(platform="discord", channel_id="11", client=False) if held else None
        credential = replace(run.credential, authority=replace(run.authority, hold=hold))
        pin, _ = await _identify_read(run, api)

        async def calculate(db, facts, caller):
            assert facts.mapping.channel_id == channel
            assert facts.pin.slot.thread.channel.channel_id == (channel or "")
            assert caller == CallPlace(
                tenant_id=run.authority.tenant_id,
                entry="turn",
                platform="discord",
                kind="channel",
                person=run.authority.account_id,
                asker_user_id="7",
                room_id="11",
                thread_id="12",
                public_thread=True,
                held="11" if held else None,
                reach=False,
                attended=True,
            )
            return await _read_number(db, facts, caller)

        async with _lock_read(
            run, api, pin, phase=phase, read_snapshot=calculate, credential=credential
        ) as (_, answer):
            assert answer == 42


@pytest.mark.parametrize("phase", ["dispatch", "release"])
async def test_locked_read_uses_one_snapshot_and_the_original_outer_transaction(
    execution_api, running_execution, inspect_pool, monkeypatch, phase
) -> None:
    api = execution_api
    async with running_execution() as run:
        checkouts = []
        active, sql = inspect_pool(run.sessions.kw["bind"], checkout_order=checkouts)
        observations = []
        snapshot_connections = []

        async def record(db, **kwargs):
            connection = await db.connection()
            observations.append((db, db.get_transaction(), frozenset(active.values())))
            if len(observations) == 3:
                assert len(snapshot_connections) == 1
                assert not snapshot_connections[0].in_transaction()
                assert connection.in_transaction()
            return await turn_origins.read_stamp_in(db, **kwargs)

        async def calculate(db, facts, caller):
            assert len(observations) == 2
            assert await db.scalar(text("SHOW transaction_isolation")) == "repeatable read"
            assert await db.scalar(text("SHOW transaction_read_only")) == "on"
            snapshot_connections.append(await db.connection())
            return await _read_number(db, facts, caller)

        monkeypatch.setattr(api, "read_stamp_in", record, raising=False)
        pin, _ = await _identify_read(run, api)
        assert not active
        assert len(checkouts) == 1
        begin = len(sql)
        async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate) as (
            locked,
            answer,
        ):
            assert answer == 42
            preliminary, first, second = observations
            assert preliminary[0] is not locked.outer and len(preliminary[2]) == 1
            assert (
                first
                == second
                == (locked.outer, locked.outer.get_transaction(), frozenset(active.values()))
            )
            assert first[1] is not None and len(first[2]) == 2
            assert await locked.outer.scalar(text("SHOW transaction_isolation")) == "read committed"
            assert await locked.outer.scalar(text("SHOW transaction_read_only")) == "off"
            assert snapshot_connections[0] is not await locked.outer.connection()
        assert not active
        assert len(checkouts) == 3 and set(checkouts[1:]) == first[2]
        starts = [
            (pid, reserved) for pid, query, reserved in sql[begin:] if "REPEATABLE READ" in query
        ]
        assert len(starts) == 1 and starts[0][1] == first[2]
        assert {pid for pid, _, _ in sql[begin:]} == first[2]


async def _replace_acquisition(run, pin):
    async with run.sessions.begin() as writer:
        await mux_state.release_lease(writer, run.lease)
        lease = await mux_state.acquire_lease(
            writer,
            pin.execution.slot,
            holder="worker-1",
            turn_id="turn-1",
            clock=run.clock.read,
            ttl=TTL,
        )
        assert (
            await turn_origins.bind_origin_session(
                writer,
                origin_id=run.origin_id,
                chat_session_id=pin.execution.grant,
                attended=True,
                human_invocation=True,
                memory_read_only=True,
                lease=lease,
                direct_mention_message_id="13",
                direct_mention_user_id="7",
                mention_check=lambda: True,
            )
        ) == (pin.execution.grant, "worker-1", 2)


@pytest.mark.parametrize("boundary", ["acquisition-retry", "release"])
async def test_locked_read_keeps_the_pin_across_attempts_and_release(
    execution_api, running_execution, monkeypatch, inspect_pool, boundary
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        if boundary == "release":
            async with _lock_read(run, api, pin, phase="dispatch") as (_, answer):
                assert answer == 42
            await _replace_acquisition(run, pin)
            phase = "release"
        else:
            engine = run.sessions.kw["bind"]
            active, _ = inspect_pool(engine)
            writer = run.sessions()
            try:
                await access_policy.lock_policy_writes_exclusive(
                    writer, tenant_id=pin.execution.tenant_id
                )
                retries = []

                async def after_miss(_delay):
                    retries.append(None)
                    assert len(retries) == 1
                    assert len(active) == engine.pool.checkedout() == 1
                    await writer.rollback()
                    await _replace_acquisition(run, pin)

                monkeypatch.setattr(
                    session_fence_retry,
                    "asyncio",
                    SimpleNamespace(
                        timeout_at=asyncio.timeout_at,
                        get_running_loop=asyncio.get_running_loop,
                        sleep=after_miss,
                    ),
                )
                with pytest.raises(api.ExecutionRefused) as refused:
                    async with _lock_read(run, api, pin, phase="dispatch"):
                        pytest.fail("A retry used the successor acquisition")
                assert refused.value.reason == "changed" and len(retries) == 1
            finally:
                await writer.close()
            phase = "dispatch"

        if boundary == "release":
            with pytest.raises(api.ExecutionRefused) as refused:
                async with _lock_read(run, api, pin, phase=phase):
                    pytest.fail("Release used the successor acquisition")
            assert refused.value.reason == "changed"
        successor, _ = await _identify_read(run, api)
        assert successor.execution.fence == successor.stamp.fence == 2
        async with _lock_read(run, api, successor, phase=phase) as (_, answer):
            assert answer == 42


def _execution_lease_row(run):
    return (
        ThreadLease.tenant_id == run.authority.tenant_id,
        ThreadLease.platform == "discord",
        ThreadLease.channel_id == "11",
        ThreadLease.thread_id == "12",
        ThreadLease.account_id == str(run.authority.account_id),
    )


async def _write_execution_acquisition(writer, run, body, **columns):
    changed_id = (
        await writer.execute(
            update(ThreadLease)
            .where(*_execution_lease_row(run))
            .values(active=body, **columns)
            .returning(ThreadLease.id)
        )
    ).scalar_one()
    assert changed_id is not None


async def _stored_execution_acquisition(run):
    async with run.sessions() as reader:
        body = (
            await reader.execute(select(ThreadLease.active).where(*_execution_lease_row(run)))
        ).scalar_one()
    return Lease.model_validate(body).acquired_at


@pytest.mark.parametrize(
    ("phase", "finish"),
    [
        ("dispatch", "commit"),
        ("dispatch", "rollback"),
        ("release", "commit"),
        ("release", "rollback"),
    ],
    ids=["dispatch-commit", "dispatch-rollback", "release-commit", "release-rollback"],
)
async def test_locked_read_distinguishes_acquisition_time(
    execution_api, running_execution, monkeypatch, record_property, phase, finish
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, original = await _identify_read(run, api)
        await run.clock.set(INSTANT + timedelta(seconds=1))
        changed_at = INSTANT + timedelta(microseconds=1)
        original_current_lease = mux_state.current_lease
        waiter_pid = asyncio.get_running_loop().create_future()
        calls = 0

        async def observe_current_lease(session, slot, *, lock, **kwargs):
            if lock and not waiter_pid.done():
                pid = await session.scalar(text("SELECT pg_backend_pid()"))
                assert pid is not None
                waiter_pid.set_result(pid)
            return await original_current_lease(session, slot, lock=lock, **kwargs)

        async def calculate(db, facts, caller):
            nonlocal calls
            calls += 1
            return await _read_number(db, facts, caller)

        async def contend():
            try:
                async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate) as (
                    locked,
                    answer,
                ):
                    returned_pin = locked.facts.pin
                return answer, returned_pin
            except api.ExecutionRefused as refused:
                assert refused.args == (refused.reason,) and str(refused) == refused.reason
                return refused.reason, None

        monkeypatch.setattr(mux_state, "current_lease", observe_current_lease)
        async with run.sessions() as writer:
            transaction = await writer.begin()
            contender = None
            try:
                writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                assert writer_pid is not None
                await _write_execution_acquisition(
                    writer,
                    run,
                    original.lease.model_dump(mode="json")
                    | {"acquired_at": changed_at.isoformat()},
                )
                contender = asyncio.create_task(contend())
                async with asyncio.timeout(2):
                    waiter = await waiter_pid
                    assert writer_pid != waiter
                    await wait_for_origin_lock(run.sessions, blocker=writer_pid, waiter=waiter)
                record_property("lease_wait", "pg_blocking_pids confirmed the separate writer")
                if finish == "commit":
                    await transaction.commit()
                else:
                    await transaction.rollback()
                async with asyncio.timeout(2):
                    answer, returned_pin = await contender
            finally:
                if transaction.is_active:
                    await transaction.rollback()
                if contender is not None and not contender.done():
                    contender.cancel()
                    await asyncio.gather(contender, return_exceptions=True)

        stored = await _stored_execution_acquisition(run)
        if finish == "commit":
            assert (answer, calls) == ("changed", 0)
            assert stored == changed_at
        else:
            assert (answer, calls) == (42, 1)
            assert stored == INSTANT and returned_pin == pin.execution
            assert returned_pin.acquired_at == INSTANT


async def test_execution_pin_preserves_database_precision(execution_api, running_execution) -> None:
    api = execution_api
    instant = INSTANT.replace(microsecond=123456)
    async with running_execution(initial=instant) as run:
        assert run.lease.acquired_at == instant
        found = await run.identify(api)
        assert found.pin.acquired_at == instant
        async with run.lock(api, found.pin) as locked:
            await _snapshot(locked)
            assert locked.facts.pin.acquired_at == instant


async def test_execution_pin_normalizes_acquisition_instant(
    execution_api, running_execution
) -> None:
    api = execution_api
    async with running_execution() as run:
        original = (await run.identify(api)).pin
        offset = INSTANT.astimezone(timezone(timedelta(hours=5, minutes=30)))
        async with run.sessions.begin() as writer:
            await _write_execution_acquisition(
                writer, run, run.lease.model_dump(mode="json") | {"acquired_at": offset.isoformat()}
            )
        found = await run.identify(api)
        assert found.lease.acquired_at.utcoffset() == timedelta(hours=5, minutes=30)
        assert found.pin.acquired_at == INSTANT
        assert found.pin.acquired_at.tzinfo is UTC and found.pin == original
        async with run.lock(api, original) as locked:
            await _snapshot(locked)
            assert locked.facts.pin.acquired_at.tzinfo is UTC
            assert locked.facts.pin == original


@pytest.mark.parametrize(
    ("case", "value"),
    [
        ("underflow", "0001-01-01T00:00:00+02:00"),
        ("overflow", "9999-12-31T23:59:59-02:00"),
        ("missing", None),
        ("null", None),
        ("malformed", "bad"),
        ("naive", "2026-12-01T00:00:00"),
    ],
    ids=["underflow", "overflow", "missing", "null", "malformed", "naive"],
)
@pytest.mark.parametrize("pinned", [False, True], ids=["discovery", "protected"])
async def test_execution_pin_rejects_unrepresentable_acquisition(
    execution_api, running_execution, monkeypatch, case, value, pinned
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        body = run.lease.model_dump(mode="json")
        if case == "missing":
            del body["acquired_at"]
        else:
            body["acquired_at"] = value
        async with run.sessions.begin() as writer:
            await _write_execution_acquisition(writer, run, body)

        grants = []
        lock_grant = api.lock_origin_grant

        async def observe_grant(*args, **kwargs):
            grants.append("grant")
            return await lock_grant(*args, **kwargs)

        monkeypatch.setattr(api, "lock_origin_grant", observe_grant)
        result = "accepted"
        try:
            if pinned:
                await _decision(run, api, pin)
            else:
                await run.identify(api)
        except api.ExecutionRefused as refused:
            assert refused.args == (refused.reason,) and str(refused) == refused.reason
            result = refused.reason
        assert (result, grants) == ("invalid", [])


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize(
    "case",
    [
        "live",
        "expired",
        "margin",
        "expired-origin",
        "invalid-origin",
        "invalid-mapping",
        "cancelled",
        "holder",
        "fence",
        "turn",
        "slot",
        "binding",
        "responder-name",
        "responder-agent",
        "blank-responder",
        "naive-pin",
        "overflowing-pin",
        "malformed-key",
    ],
)
async def test_execution_refuses_before_unneeded_locks(
    execution_api, running_execution, monkeypatch, phase, case
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        bad_pin = {
            "naive-pin": {"acquired_at": INSTANT.replace(tzinfo=None)},
            "overflowing-pin": {
                "acquired_at": datetime(9999, 12, 31, 23, 59, tzinfo=timezone(-timedelta(hours=2))),
            },
            "malformed-key": {"fence": True},
        }.get(case)
        if bad_pin is not None:
            reserved = []
            protected = api._protected_transaction

            def observe_reservation(*args, **kwargs):
                reserved.append("reserved")
                return protected(*args, **kwargs)

            monkeypatch.setattr(api, "_protected_transaction", observe_reservation)
            with pytest.raises(api.ExecutionRefused) as refused:
                await _decision(run, api, replace(pin.execution, **bad_pin), phase=phase)
            assert refused.value.reason == "invalid" and refused.value.args == ("invalid",)
            assert str(refused.value) == "invalid" and reserved == []
            return
        origin_cases = ("responder-name", "responder-agent", "blank-responder")
        if case == "expired-origin":
            await run.set_origin(expires_at=INSTANT)
        elif case in ("invalid-origin", "blank-responder"):
            await run.set_origin(responder_name=" ")
        elif case == "responder-name":
            await run.set_origin(responder_name="agent-b")
        elif case == "responder-agent":
            await run.set_origin(responder_ma_agent_id="agent-2")
        elif case == "invalid-mapping":
            async with run.sessions.begin() as writer:
                await writer.execute(
                    update(ThreadSession)
                    .where(ThreadSession.id == run.mapping_id)
                    .values(effective_config=None)
                )
        elif case == "cancelled":
            await run.cancel()

        if case == "slot":
            slot = pin.execution.slot
            channel = slot.thread.channel.model_copy(update={"channel_id": "14"})
            other_slot = slot.model_copy(
                update={"thread": slot.thread.model_copy(update={"channel": channel})}
            )
            pin = replace(pin, execution=replace(pin.execution, slot=other_slot))
        elif case == "binding":
            pin = replace(pin, execution=replace(pin.execution, binding_id="item-b"))
        elif case not in origin_cases:
            body = run.lease.model_dump(mode="json")
            columns = {}
            if case == "holder":
                body["holder"] = "worker-2"
            elif case == "fence":
                body["fence"] = 2
                columns["last_fence"] = 2
            elif case == "turn":
                body["turn_id"] = "turn-2"
            else:
                body["acquired_at"] = (INSTANT + timedelta(microseconds=1)).isoformat()
            if case == "expired":
                await run.clock.set(run.lease.expires_at)
            elif case == "margin":
                await run.clock.set(run.lease.expires_at - timedelta(seconds=30))
            async with run.sessions.begin() as writer:
                await _write_execution_acquisition(writer, run, body, **columns)

        calls = []

        def watch(name, function):
            async def observe(*args, **kwargs):
                calls.append(name)
                return await function(*args, **kwargs)

            return observe

        for owner, name in (
            (mux_state, "current_lease"),
            (api, "lock_origin_grant"),
            (api, "read_execution_origin"),
            (api, "read_execution_mapping"),
            (api, "_require_not_cancelled"),
        ):
            monkeypatch.setattr(owner, name, watch(name, getattr(owner, name)))
        result = "accepted"
        try:
            async with _lock_read(
                run, api, pin, phase=phase, read_snapshot=watch("callback", _read_number)
            ):
                pass
        except api.ExecutionRefused as refused:
            assert refused.args == (refused.reason,) and str(refused) == refused.reason
            result = refused.reason
        if case in origin_cases:
            assert (result, calls) == (
                "invalid" if case == "blank-responder" else "changed",
                ["current_lease", "lock_origin_grant", "read_execution_origin"],
            )
        else:
            assert (result, calls) == (
                "changed",
                [] if case in ("slot", "binding") else ["current_lease"],
            )


@pytest.mark.parametrize("change", ["acquisition", "renewal"])
async def test_identify_read_rejects_split_acquisition(
    execution_api, running_execution, monkeypatch, change
) -> None:
    api = execution_api
    async with running_execution() as run:
        original, _ = await _identify_read(run, api)
        real_read_stamp = api.read_stamp_in
        read_columns = turn_origins.read_persisted_columns
        evidence_reads = []

        async def observe_evidence(*args, **kwargs):
            evidence_reads.append("evidence")
            return await read_columns(*args, **kwargs)

        async def commit_before_read(db, *, origin_id, grant, lease):
            async with run.sessions.begin() as writer:
                if change == "acquisition":
                    await _write_execution_acquisition(
                        writer,
                        run,
                        run.lease.model_dump(mode="json")
                        | {
                            "acquired_at": (INSTANT + timedelta(microseconds=1)).isoformat(),
                        },
                    )
                else:
                    await mux_state.renew_lease(writer, lease, clock=run.clock.read, ttl=TTL * 2)
            with monkeypatch.context() as patch:
                patch.setattr(turn_origins, "read_persisted_columns", observe_evidence)
                return await real_read_stamp(db, origin_id=origin_id, grant=grant, lease=lease)

        monkeypatch.setattr(api, "read_stamp_in", commit_before_read)
        try:
            observed, _ = await _identify_read(run, api)
        except api.ExecutionRefused as refused:
            assert refused.args == (refused.reason,) and str(refused) == refused.reason
            observed = refused.reason
        if change == "acquisition":
            assert (observed, evidence_reads) == ("changed", [])
        else:
            assert observed == original and evidence_reads == ["evidence"]


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize("recheck", ["explicit", "final"])
async def test_execution_rechecks_acquisition_before_commit(
    execution_api, running_execution, phase, recheck
) -> None:
    api = execution_api
    async with running_execution() as run:
        original = (await run.identify(api)).pin
        result = "accepted"
        expected_boundary = "explicit recheck" if recheck == "explicit" else "context exit"
        boundary = "entry"
        try:
            async with run.lock(api, original, phase=phase) as locked:
                await _snapshot(locked)
                await _write_execution_acquisition(
                    locked.outer,
                    run,
                    run.lease.model_dump(mode="json")
                    | {
                        "acquired_at": (INSTANT + timedelta(microseconds=1)).isoformat(),
                    },
                )
                if recheck == "explicit":
                    boundary = "explicit recheck"
                    await locked.recheck()
                boundary = "context exit"
        except api.ExecutionRefused as refused:
            assert refused.args == (refused.reason,) and str(refused) == refused.reason
            result = refused.reason
        assert (result, boundary) == ("changed", expected_boundary)
        assert await _stored_execution_acquisition(run) == INSTANT


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize("change", ["fence", "turn"])
async def test_locked_read_accepts_renewal_but_never_a_new_acquisition(
    execution_api, running_execution, monkeypatch, phase, change
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, original = await _identify_read(run, api)
        assert original.lease.expires_at == INSTANT + timedelta(seconds=90)
        await run.clock.set(INSTANT + timedelta(seconds=45))
        async with run.sessions.begin() as writer:
            await mux_state.renew_lease(writer, run.lease, clock=run.clock.read, ttl=TTL)
        await run.clock.set(INSTANT + timedelta(seconds=91))
        observed_expiries = []

        async def record(db, *, origin_id, grant, lease):
            observed_expiries.append(lease.expires_at)
            return await turn_origins.read_stamp_in(
                db, origin_id=origin_id, grant=grant, lease=lease
            )

        monkeypatch.setattr(api, "read_stamp_in", record, raising=False)
        async with _lock_read(run, api, pin, phase=phase) as (locked, answer):
            assert answer == 42
            assert locked.facts.lease.expires_at == INSTANT + timedelta(seconds=135)
            assert locked.facts.pin.acquired_at == original.lease.acquired_at
            assert locked.facts.pin == pin.execution
        assert observed_expiries == [INSTANT + timedelta(seconds=135)] * 2
        await run.clock.set(INSTANT + timedelta(seconds=105))
        with pytest.raises(api.ExecutionRefused) as refused:
            async with _lock_read(run, api, pin, phase=phase):
                pytest.fail("A lease at the margin reached the protected body")
        assert refused.value.reason == "expired"

        if change == "fence":
            await _replace_acquisition(run, pin)
        else:
            async with run.sessions.begin() as writer:
                await writer.execute(
                    update(ThreadLease).values(
                        active=run.lease.model_dump(mode="json")
                        | {
                            "turn_id": "turn-2",
                            "expires_at": (INSTANT + timedelta(seconds=135)).isoformat(),
                        },
                    )
                )
        with pytest.raises(api.ExecutionRefused) as refused:
            async with _lock_read(run, api, pin, phase=phase):
                pytest.fail("A changed acquisition reached the protected body")
        assert refused.value.reason == "changed"


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize(
    ("change", "reason"),
    [("cancel", "cancelled"), ("origin-expiry", "expired"), ("margin", "expired")],
)
async def test_locked_read_rechecks_cancellation_and_time_after_snapshot(
    execution_api, running_execution, phase, change, reason
) -> None:
    api = execution_api
    async with running_execution() as run:
        if change == "origin-expiry":
            await run.set_origin(expires_at=INSTANT + timedelta(seconds=40))
        pin, _ = await _identify_read(run, api)
        snapshots = []

        async def calculate(db, facts, caller):
            snapshots.append(await _read_number(db, facts, caller))
            if change == "cancel":
                await run.cancel()
            else:
                seconds = 40 if change == "origin-expiry" else 60
                await run.clock.set(INSTANT + timedelta(seconds=seconds))
            return 42

        with pytest.raises(api.ExecutionRefused) as refused:
            async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate):
                pytest.fail("Execution lost authority during the snapshot")
        assert refused.value.reason == reason
        assert snapshots == [42]


@pytest.mark.parametrize(
    ("stage", "phase"),
    [
        ("identify", None),
        ("before", "dispatch"),
        ("after", "dispatch"),
        ("before", "release"),
        ("after", "release"),
    ],
)
@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (UnflushedReadState("pending change"), "invalid"),
        (ValidationError.from_exception_data("Read stamp", []), "invalid"),
        (OperationalError("read stamp", {}, RuntimeError("fixture")), "unavailable"),
        (TimeoutError("fixture"), "unavailable"),
    ],
    ids=["guard", "validation", "sql", "timeout"],
)
async def test_locked_read_refuses_stamp_store_failures(
    execution_api, running_execution, inspect_pool, monkeypatch, stage, phase, error, reason
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        active, _ = inspect_pool(run.sessions.kw["bind"])
        calls = 0
        snapshots = []

        async def fail_at_boundary(db, **kwargs):
            nonlocal calls
            calls += 1
            if calls == (2 if stage == "after" else 1):
                raise error
            return await turn_origins.read_stamp_in(db, **kwargs)

        async def calculate(db, facts, caller):
            snapshots.append(await _read_number(db, facts, caller))
            return 42

        with monkeypatch.context() as patch:
            patch.setattr(api, "read_stamp_in", fail_at_boundary, raising=False)
            with pytest.raises(api.ExecutionRefused) as refused:
                if phase is None:
                    await _identify_read(run, api)
                else:
                    async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate):
                        pytest.fail("A failed stamp read reached the protected body")
            assert refused.value.reason == reason
        assert snapshots == ([42] if stage == "after" else [])
        assert not active
        async with _lock_read(run, api, pin, phase=phase or "dispatch") as (_, answer):
            assert answer == 42


@pytest.mark.parametrize(
    "error",
    [
        exc.MissingGreenlet("private"),
        exc.ArgumentError("private"),
        exc.CompileError("private"),
        exc.InvalidRequestError("private"),
        RuntimeError("private"),
    ],
)
@pytest.mark.parametrize("stage", ["checkout", "stamp", "commit"])
async def test_execution_preserves_programming_failure(
    execution_api, running_execution, inspect_pool, monkeypatch, error, stage
):
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        active, _ = inspect_pool(run.sessions.kw["bind"])
        calls = 0

        async def fail(*args, **kwargs):
            nonlocal calls
            calls += 1
            raise error

        with monkeypatch.context() as patch:
            if stage == "checkout":
                patch.setattr(api._Attempt, "checkout", fail)
            elif stage == "stamp":
                patch.setattr(api, "read_stamp_in", fail)
            else:
                patch.setattr(AsyncSession, "commit", fail)

            with capture_logs() as logs, pytest.raises(BaseException) as caught:
                if stage == "stamp":
                    await _identify_read(run, api)
                else:
                    await _decision(run, api, pin.execution)

        assert caught.value is error
        assert calls == 1
        assert not active
        assert not any(entry["event"] == "door_execution.database_unavailable" for entry in logs)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            TimeoutError("private"),
            {"error_type": "TimeoutError"},
        ),
        (
            OperationalError("SELECT private", {}, PermissionError(13, "private")),
            {"error_type": "OperationalError", "errno": 13},
        ),
    ],
)
def test_execution_database_diagnostic(execution_api, error, expected):
    api = execution_api
    with (
        capture_logs() as logs,
        pytest.raises(api.ExecutionRefused) as refused,
        api._execution_errors(),
    ):
        raise error

    assert refused.value.reason == "unavailable"
    assert refused.value.__cause__ is None
    assert refused.value.__suppress_context__
    assert logs == [
        {
            "event": "door_execution.database_unavailable",
            "log_level": "warning",
            **expected,
        }
    ]


@pytest.mark.parametrize(
    ("stage", "phase"),
    [
        ("identify", None),
        *[
            (stage, phase)
            for phase in ("dispatch", "release")
            for stage in ("before", "after", "cancel-snapshot", "snapshot", "body")
        ],
    ],
)
async def test_locked_read_preserves_caller_failure_and_cancellation(
    execution_api, running_execution, inspect_pool, monkeypatch, stage, phase
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        active, _ = inspect_pool(run.sessions.kw["bind"])
        error = OperationalError("caller calculation", {}, RuntimeError("fixture"))
        reached = asyncio.Event()
        pending = asyncio.Event()
        calls = 0

        async def wait_for_cancellation():
            reached.set()
            await pending.wait()

        async def record(db, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                await _write_marker(run, db, "uncommitted")
            if (calls == 1 and stage in {"identify", "before"}) or (
                calls == 2 and stage == "after"
            ):
                await wait_for_cancellation()
            return await turn_origins.read_stamp_in(db, **kwargs)

        async def calculate(db, facts, caller):
            assert await _read_number(db, facts, caller) == 42
            if stage == "snapshot":
                raise error
            if stage == "cancel-snapshot":
                await wait_for_cancellation()
            return 42

        async def caller():
            if phase is None:
                await _identify_read(run, api)
                return
            async with _lock_read(run, api, pin, phase=phase, read_snapshot=calculate):
                if stage == "body":
                    raise error
                pytest.fail("An interrupted read reached the protected body")

        with monkeypatch.context() as patch:
            patch.setattr(api, "read_stamp_in", record, raising=False)
            if stage in {"snapshot", "body"}:
                with pytest.raises(OperationalError) as failed:
                    await caller()
                assert failed.value is error
            else:
                task = asyncio.create_task(caller())
                try:
                    async with asyncio.timeout(2):
                        await reached.wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                finally:
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        assert not active
        assert await _read_marker(run) is None
        async with _lock_read(run, api, pin, phase=phase or "dispatch") as (_, answer):
            assert answer == 42


@pytest.mark.parametrize("phase", ["dispatch", "release"])
async def test_locked_read_does_not_replace_final_execution_checks(
    execution_api, running_execution, phase
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        with pytest.raises(api.ExecutionRefused) as refused:
            async with _lock_read(run, api, pin, phase=phase) as (locked, answer):
                assert answer == 42
                await _write_marker(run, locked.outer, "uncommitted")
                await run.cancel()
        assert refused.value.reason == "cancelled"
        assert await _read_marker(run) is None


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("valid", None),
        ("grant", "invalid"),
        ("extra", "invalid"),
        ("session", "invalid"),
        ("name-blank", "invalid"),
        ("missing-snapshot", "invalid"),
        ("null-responder", "invalid"),
        ("different-agents", "invalid"),
        ("name", "changed"),
        ("agent-uuid", "changed"),
        ("missing-origin", "invocation"),
        ("absent-stamp", "invocation"),
        ("partial-stamp", "invalid"),
        ("blank-holder", "invalid"),
        ("wrong-mention", "invalid"),
        ("empty-message", "invocation"),
        ("missing-parent", "invalid"),
        ("same-parent", "invalid"),
        ("blank-message", "invalid"),
        ("blank-parent", "invalid"),
        ("blank-thread", "invalid"),
        ("blank-mapped-session", "invalid"),
    ],
)
async def test_identification_pins_only_the_current_personal_execution(
    execution_api,
    running_execution,
    case,
    reason,
) -> None:
    api = execution_api
    async with running_execution() as run:
        relay = run.authority.relay
        if reason is None:
            found = await run.identify(api)
            assert found.pin.acquired_at == run.lease.acquired_at
            assert found.pin == api.ExecutionPin(
                tenant_id=run.authority.tenant_id,
                account_id=run.authority.account_id,
                agent_id=run.authority.agent_id,
                agent_name="agent-a",
                mapping_id=run.mapping_id,
                ma_session_id="session-1",
                ma_agent_id="agent-1",
                grant=relay.grant,
                origin_id=run.origin_id,
                message_id="13",
                parent_id="11",
                thread_id="12",
                slot=run.lease.slot,
                binding_id="item-a",
                generation=1,
                holder="worker-1",
                fence=1,
                turn_id="turn-1",
                acquired_at=run.lease.acquired_at,
            )
            assert found.lease == run.lease and found.checked_at == INSTANT
            return
        relay = replace(
            relay,
            **{
                "grant": {"grant": "not-a-grant"},
                "extra": {"watch_id": uuid4()},
                "session": {"session_key": None},
                "name-blank": {"agent_name": " "},
                "name": {"agent_name": "agent-b"},
            }.get(case, {}),
        )
        authority = replace(
            run.authority,
            relay=relay,
            agent_id=uuid4() if case == "agent-uuid" else run.authority.agent_id,
        )
        mapping_columns = {
            "missing-snapshot": {"effective_config": None},
            "null-responder": {"ma_agent_id": None},
            "different-agents": {"ma_agent_id": "agent-2"},
            "blank-mapped-session": {"ma_session_id": " "},
        }.get(case)
        if mapping_columns:
            async with run.sessions.begin() as db:
                await db.execute(
                    update(ThreadSession)
                    .where(ThreadSession.id == run.mapping_id)
                    .values(**mapping_columns)
                )
        origin_columns = {
            "missing-origin": {"chat_session_id": None},
            "absent-stamp": {"lease_holder": None, "lease_fence": None},
            "partial-stamp": {"lease_holder": None},
            "blank-holder": {"lease_holder": " "},
            "wrong-mention": {"direct_mention_message_id": "14"},
            "empty-message": {"platform_message_id": ""},
            "missing-parent": {"parent_channel_id": ""},
            "same-parent": {"parent_channel_id": "12"},
            "blank-message": {"platform_message_id": " ", "direct_mention_message_id": " "},
            "blank-parent": {"parent_channel_id": " "},
            "blank-thread": {"thread_id": " "},
        }.get(case)
        if origin_columns:
            await run.set_origin(**origin_columns)
        with pytest.raises(api.ExecutionRefused, match=f"^{reason}$"):
            await run.identify(api, credential=replace(run.credential, authority=authority))


@pytest.mark.parametrize("channel", [None, "11", "14"])
async def test_channel_created_session_keeps_its_physical_slot_and_actual_thread(
    execution_api,
    running_execution,
    channel,
) -> None:
    api = execution_api
    async with running_execution(channel) as run:
        pin = (await run.identify(api)).pin
        assert pin.slot.thread.channel.channel_id == (channel or "")
        assert (pin.parent_id, pin.thread_id) == ("11", "12")
        await _decision(run, api, pin)
        async with run.sessions.begin() as db:
            await db.execute(
                update(ThreadSession)
                .where(ThreadSession.id == run.mapping_id)
                .values(channel_id="15")
            )
        with pytest.raises(api.ExecutionRefused, match="^changed$"):
            await _decision(run, api, pin)
        with pytest.raises(api.ExecutionRefused, match="^changed$"):
            await run.identify(api)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("mapping", "changed"),
        ("released", "changed"),
        ("generation", "changed"),
        ("reacquired", "changed"),
        ("turn", "changed"),
        ("displaced", "changed"),
        ("adopted", "changed"),
        ("resent", "changed"),
    ],
)
async def test_successor_cannot_spend_a_pinned_execution(
    execution_api,
    running_execution,
    change,
    reason,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        replacement = None
        new_grant = str(uuid4()) if change in {"adopted", "resent"} else pin.grant
        async with run.sessions.begin() as db:
            if change in {"mapping", "adopted", "resent"}:
                replacement = await new_thread_session(
                    db,
                    tenant_id=pin.tenant_id,
                    account_id=pin.account_id,
                    thread_id="12",
                    ma_session_id="session-2",
                    ma_agent_id="agent-1",
                    channel_id="11",
                    effective_config=run.snapshot.model_copy(update={"chat_session_id": new_grant}),
                    created_at=INSTANT + timedelta(seconds=1),
                )
            if change in {"released", "generation", "adopted", "resent"}:
                refs = {
                    "released": {"released": "1"},
                    "generation": {"session": "session-1"},
                    "adopted": {"session": "session-2", "agent": "agent-0"},
                    "resent": {"session": "session-2", "agent": "agent-0"},
                }[change]
                await mux_state.put_binding(
                    db,
                    run.binding.model_copy(update={"generation": 2, "native_refs": refs}),
                    expected_generation=1,
                )
            if change == "reacquired":
                await mux_state.release_lease(db, run.lease)
                successor = await mux_state.acquire_lease(
                    db,
                    pin.slot,
                    holder="worker-1",
                    turn_id="turn-1",
                    clock=run.clock.read,
                    ttl=TTL,
                )
                assert successor.fence == 2
            if change == "turn":
                await db.execute(
                    update(ThreadLease).values(
                        active=run.lease.model_dump(mode="json") | {"turn_id": "turn-2"}
                    )
                )
            if change == "displaced":
                newer = await turn_origins.create_origin(
                    db,
                    tenant_id=pin.tenant_id,
                    account_id=pin.account_id,
                    platform="discord",
                    parent_channel_id="11",
                    thread_id="12",
                    responder_ma_agent_id="agent-1",
                    responder_name="agent-a",
                    configuration_target_ma_agent_id=None,
                    configuration_target_name=None,
                    role=Role.USER,
                    now=run.clock.now(),
                    expires_at=run.clock.now() + timedelta(minutes=3),
                    sender_foreign=False,
                    shared_channel=False,
                    public_thread=True,
                    platform_message_id="14",
                    direct_mention_message_id="14",
                    direct_mention_user_id="7",
                    mention_check=lambda: True,
                )
                assert await turn_origins.bind_origin_session(
                    db,
                    origin_id=newer.id,
                    chat_session_id=pin.grant,
                    attended=True,
                    human_invocation=True,
                    lease=run.lease,
                    direct_mention_message_id="14",
                    direct_mention_user_id="7",
                    mention_check=lambda: True,
                ) == (pin.grant, "worker-1", 1)
            if change in {"adopted", "resent"}:
                await turn_origins.bind_origin_session(
                    db,
                    origin_id=pin.origin_id,
                    chat_session_id=new_grant,
                    attended=True,
                    human_invocation=True,
                    lease=run.lease,
                    direct_mention_message_id="13" if change == "adopted" else None,
                    direct_mention_user_id="7" if change == "adopted" else None,
                    mention_check=lambda: True,
                )
        with pytest.raises(api.ExecutionRefused, match=f"^{reason}$"):
            await _decision(run, api, pin)
        if change in {"adopted", "resent"}:
            assert replacement is not None
            relay = replace(run.authority.relay, session_key=replacement.id, grant=new_grant)
            credential = replace(run.credential, authority=replace(run.authority, relay=relay))
            if change == "resent":
                with pytest.raises(api.ExecutionRefused, match="^invocation$"):
                    await run.identify(api, credential=credential)
            else:
                fresh = await run.identify(api, credential=credential)
                assert fresh.pin.ma_session_id == "session-2" and fresh.pin.generation == 2
                await _decision(run, api, fresh.pin)
                await run.set_origin(responder_ma_agent_id="agent-0")
                with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                    await run.identify(api, credential=credential)


@pytest.mark.parametrize("lifetime", ["renewal", "origin-expiry"])
async def test_renewal_changes_expiry_without_changing_execution(
    execution_api, running_execution, lifetime
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        if lifetime == "origin-expiry":
            before_margin = run.lease.expires_at - timedelta(seconds=30, microseconds=1)
            await run.clock.set(before_margin)
            assert (await run.identify(api)).pin == pin
            await run.set_origin(expires_at=before_margin)
            with pytest.raises(api.ExecutionRefused, match="^expired$"):
                await run.identify(api)
            return
        await run.clock.set(INSTANT + timedelta(seconds=5))
        async with run.sessions.begin() as db:
            renewed = await mux_state.renew_lease(db, run.lease, clock=run.clock.read, ttl=TTL)
        async with run.lock(api, pin) as locked:
            assert locked.facts.lease.expires_at == INSTANT + timedelta(seconds=95)
            assert locked.facts.pin == pin
            await _snapshot(locked)
        boundary = renewed.expires_at - timedelta(seconds=30)
        await run.clock.set(boundary - timedelta(microseconds=1))
        assert (await run.identify(api)).pin == pin
        await run.clock.set(boundary)
        with pytest.raises(api.ExecutionRefused, match="^expired$"):
            await run.identify(api)
        with pytest.raises(api.ExecutionRefused, match="^expired$"):
            await _decision(run, api, pin)


@pytest.mark.parametrize(
    ("kind", "status", "corruption", "reason"),
    [
        *[
            ("cancel", status, {}, "cancelled")
            for status in ("pending", "sent", "accepted", "processed", "outcome_unknown", "failed")
        ],
        ("retry", "failed", {}, "cancelled"),
        ("cancel", "pending", {"null_body": True}, "invalid"),
        ("cancel", "pending", {"wrong_key": True}, "invalid"),
        ("cancel", "pending", {"absent_slot": True}, "invalid"),
        ("cancel", "pending", {"wrong_slot": True}, "invalid"),
        ("cancel", "pending", {"wrong_owner": True}, "invalid"),
        ("cancel", "pending", {"wrong_row_owner": True}, "invalid"),
        ("recovery-interrupt", "processed", {}, None),
    ],
)
async def test_cancel_zero_refuses_every_status_and_retry(
    execution_api,
    running_execution,
    kind,
    status,
    corruption,
    reason,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        if kind == "retry":
            await run.cancel(status="failed")
            await run.cancel(status="accepted", attempt=1)
        else:
            await run.cancel(kind=kind, status=status, **corruption)
        if reason is None:
            await _decision(run, api, pin)
        else:
            with pytest.raises(api.ExecutionRefused, match=f"^{reason}$"):
                await run.identify(api)
            with pytest.raises(api.ExecutionRefused, match=f"^{reason}$"):
                await _decision(run, api, pin)


@pytest.fixture
def inspect_pool(request):
    def instrument(engine, *, checkout_order=None):
        checkouts = {}
        observations = []

        def checkout(dbapi, record, proxy):
            checkouts[record] = dbapi.driver_connection.get_server_pid()
            if checkout_order is not None:
                checkout_order.append(checkouts[record])

        def checkin(dbapi, record):
            checkouts.pop(record, None)

        def observe(conn, cursor, statement, params, context, many):
            observations.append(
                (
                    conn.connection.driver_connection.get_server_pid(),
                    statement,
                    frozenset(checkouts.values()),
                )
            )

        for name, listener in (
            ("checkout", checkout),
            ("checkin", checkin),
            ("before_cursor_execute", observe),
        ):
            event.listen(engine.sync_engine, name, listener)
            request.addfinalizer(
                lambda name=name, listener=listener: event.remove(
                    engine.sync_engine, name, listener
                )
            )
        return checkouts, observations

    return instrument


async def _change_principal(db, run, *, erase):
    if erase:
        from daimon.core.stores.identity import lock_platform_principal

        await lock_platform_principal(db, principal_id=run.principal_id, deleting=True)
        await db.execute(
            insert(ErasedPrincipal).values(
                principal_id=run.principal_id, account_id=run.authority.account_id
            )
        )
        await db.execute(
            PlatformPrincipal.__table__.delete().where(PlatformPrincipal.id == run.principal_id)
        )
    else:
        other = await make_account(db, tenant=SimpleNamespace(id=run.authority.tenant_id))
        await db.execute(
            update(PlatformPrincipal)
            .where(PlatformPrincipal.id == run.principal_id)
            .values(account_id=other.id)
        )


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize("erase", [False, True], ids=["reassign", "erase"])
async def test_locked_read_uses_the_pinned_principal(
    execution_api, running_execution, monkeypatch, phase, erase
) -> None:
    api = execution_api
    async with running_execution() as run:
        await _add_second_principal(run)
        pin, _ = await _identify_read(run, api)
        observations = []
        fence = api.fence_writers
        lock = api.lock_platform_principal

        async def record_fence(db, account_id, *, principal_ids):
            observations.append(("erasure", account_id, principal_ids))
            return await fence(db, account_id, principal_ids=principal_ids)

        async def record_lock(db, *, principal_id):
            observations.append(("principal", principal_id))
            return await lock(db, principal_id=principal_id)

        monkeypatch.setattr(api, "fence_writers", record_fence)
        monkeypatch.setattr(api, "lock_platform_principal", record_lock)
        async with run.sessions.begin() as writer, asyncio.TaskGroup() as group:
            waiter = await writer.scalar(select(func.pg_backend_pid()))
            async with _lock_read(run, api, pin, phase=phase) as (locked, answer):
                assert answer == 42
                assert observations == [
                    ("erasure", str(run.authority.account_id), (str(run.principal_id),)),
                    ("principal", run.principal_id),
                ]
                blocker = await locked.outer.scalar(select(func.pg_backend_pid()))
                task = group.create_task(_change_principal(writer, run, erase=erase))
                await wait_for_origin_lock(run.sessions, blocker=blocker, waiter=waiter)
                assert not task.done()

        with pytest.raises(api.ExecutionRefused) as refused:
            async with _lock_read(run, api, pin, phase=phase):
                pytest.fail("A changed principal reached the protected body")
        assert refused.value.reason == "changed"


@pytest.mark.parametrize("writer", ["account", "principal", "reassign", "policy", "mapping"])
@pytest.mark.parametrize("writer_first", [False, True])
async def test_erasure_and_policy_changes_serialize_with_the_decision(
    execution_api,
    running_execution,
    monkeypatch,
    writer,
    writer_first,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin

        async def change(db):
            if writer == "account":
                await mux_erasure.lock_for_erasure(
                    db, account_id=pin.account_id, principal_ids=[run.principal_id]
                )
                await mux_erasure.mark_erased(
                    db, account_id=pin.account_id, principal_ids=[run.principal_id]
                )
            elif writer in {"principal", "reassign"}:
                await _change_principal(db, run, erase=writer == "principal")
            elif writer == "policy":
                assert (
                    await access_policy.set_access_policy(
                        db, tenant_id=pin.tenant_id, policy=TenantAccessPolicy()
                    )
                    == 1
                )
            else:
                await new_thread_session(
                    db,
                    tenant_id=pin.tenant_id,
                    account_id=pin.account_id,
                    thread_id="12",
                    ma_session_id="session-2",
                    effective_config=run.snapshot,
                    created_at=INSTANT + timedelta(seconds=1),
                )

        if not writer_first:
            async with run.sessions.begin() as competing, asyncio.TaskGroup() as group:
                waiter = await competing.scalar(select(func.pg_backend_pid()))
                async with run.lock(api, pin) as locked:
                    blocker = await locked.outer.scalar(select(func.pg_backend_pid()))
                    if writer == "policy":
                        with pytest.raises(access_policy.PolicyBusyError):
                            await change(competing)
                    else:
                        task = group.create_task(change(competing))
                        await wait_for_origin_lock(run.sessions, blocker=blocker, waiter=waiter)
                        assert not task.done()
                    await _snapshot(locked)
                if writer == "policy":
                    await change(competing)
            return

        checked_out = asyncio.Event()
        waiter = None

        # Capture A's backend after its first statement and before its first lock.
        execute = AsyncSession.execute

        async def capture(db, statement, *args, **kwargs):
            nonlocal waiter
            result = await execute(db, statement, *args, **kwargs)
            if str(statement).startswith("/* READ COMMITTED */") and waiter is None:
                waiter = await db.scalar(select(func.pg_backend_pid()))
                checked_out.set()
            return result

        retrying, committed = asyncio.Event(), asyncio.Event()

        async def wait_for_commit(_delay):
            retrying.set()
            await committed.wait()

        monkeypatch.setattr(AsyncSession, "execute", capture)
        monkeypatch.setattr(
            session_fence_retry,
            "asyncio",
            SimpleNamespace(
                timeout_at=asyncio.timeout_at,
                get_running_loop=asyncio.get_running_loop,
                sleep=wait_for_commit,
            ),
        )

        async def decide():
            if writer == "policy":
                await _decision(run, api, pin)
            else:
                with pytest.raises(api.ExecutionRefused, match="^changed$"):
                    await _decision(run, api, pin)

        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            async with run.sessions.begin() as competing:
                blocker = await competing.scalar(select(func.pg_backend_pid()))
                await change(competing)
                group.create_task(decide())
                if writer == "policy":
                    await retrying.wait()
                else:
                    await checked_out.wait()
                    await wait_for_origin_lock(run.sessions, blocker=blocker, waiter=waiter)
            committed.set()


async def test_two_real_checkouts_precede_every_execution_lock(
    execution_api,
    running_execution,
    db_preflight,
    db_schema,
    inspect_pool,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = build_test_engine(db_preflight.url, db_schema, pool_size=2, max_overflow=0)
        active, sql = inspect_pool(engine)
        sessions = async_sessionmaker(engine)
        second_started = asyncio.Event()
        backend_ids = set()

        async def second():
            second_started.set()
            await _decision(run, api, pin, sessions=sessions)

        try:
            async with (
                asyncio.timeout(3),
                asyncio.TaskGroup() as group,
                run.lock(api, pin, sessions=sessions) as locked,
            ):
                assert len(active) == 2
                count = len(sql)
                task = group.create_task(second())
                await second_started.wait()
                assert not task.done() and len(sql) == count
                backend_ids.add(await locked.outer.scalar(select(func.pg_backend_pid())))
                async with locked.snapshot() as db:
                    backend_ids.add(await db.scalar(select(func.pg_backend_pid())))
                assert backend_ids == set(active.values())
                async with run.sessions() as observer:
                    pids = await observer.scalars(
                        text("SELECT pid FROM pg_stat_activity WHERE pid = ANY(:pids)"),
                        {"pids": list(backend_ids)},
                    )
                    assert set(pids) == backend_ids
                locks = [
                    (pid, checked_out)
                    for pid, statement, checked_out in sql
                    if "advisory" in statement.lower() or " FOR SHARE" in statement
                ]
                assert locks and all(len(checked_out) == 2 for _, checked_out in locks)
                assert {pid for pid, _ in locks} == {next(iter(sql))[0]}
            assert not active and engine.pool.checkedout() == 0
            assert {pid for pid, _, _ in sql} == backend_ids
        finally:
            await engine.dispose()


async def test_reserved_snapshot_begins_after_external_commit(
    execution_api,
    running_execution,
    monkeypatch,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        reader_at_lock = asyncio.Event()
        execute = AsyncSession.execute
        waiter = None

        async def observe(db, statement, *args, **kwargs):
            nonlocal waiter
            sql = str(statement.compile(dialect=db.get_bind().dialect))
            if "FROM turn_origins" in sql and "FOR SHARE" in sql:
                waiter = await db.scalar(select(func.pg_backend_pid()))
                reader_at_lock.set()
            return await execute(db, statement, *args, **kwargs)

        monkeypatch.setattr(AsyncSession, "execute", observe)

        async def decide():
            async with run.lock(api, pin) as locked, locked.snapshot() as db:
                assert await run.clock.read(db) == INSTANT + timedelta(seconds=1)
                await run.clock.set(INSTANT + timedelta(seconds=2))
                assert await run.clock.read(db) == INSTANT + timedelta(seconds=1)

        async with (
            asyncio.timeout(3),
            asyncio.TaskGroup() as group,
            run.sessions.begin() as writer,
        ):
            blocker = await writer.scalar(select(func.pg_backend_pid()))
            await writer.scalar(select(TurnOrigin.id).with_for_update())
            group.create_task(decide())
            await reader_at_lock.wait()
            await wait_for_origin_lock(run.sessions, blocker=blocker, waiter=waiter)
            await run.clock.set(INSTANT + timedelta(seconds=1))


async def test_outer_and_inner_transactions_have_the_required_isolation(
    execution_api,
    running_execution,
    inspect_pool,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        active, sql = inspect_pool(run.sessions.kw["bind"])
        async with run.lock(api, pin) as locked:
            assert await locked.outer.scalar(text("SHOW transaction_isolation")) == "read committed"
            assert await locked.outer.scalar(text("SHOW transaction_read_only")) == "off"
            async with locked.snapshot() as db:
                conn = await db.connection()
                assert await db.scalar(text("SHOW transaction_isolation")) == "repeatable read"
                assert await db.scalar(text("SHOW transaction_read_only")) == "on"
            assert not conn.in_transaction()
            after_snapshot = len(sql)
        assert any("FROM operation" in query for _, query, _ in sql[after_snapshot:])
        assert not active


@pytest.mark.parametrize(
    "race", ["concurrent-dispatch", "dispatch-release", "release-release", "binding-replacement"]
)
async def test_dispatch_shares_origin_release_excludes_other_releases(
    execution_api,
    running_execution,
    monkeypatch,
    race,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        reached_origin = asyncio.Event()
        other_pid = None
        first_task = asyncio.current_task()
        first_phase = "release" if race == "release-release" else "dispatch"
        next_phase = "dispatch" if race == "concurrent-dispatch" else "release"
        execute = AsyncSession.execute

        async def observe(db, statement, *args, **kwargs):
            nonlocal other_pid
            sql = str(statement.compile(dialect=db.get_bind().dialect))
            if asyncio.current_task() is not first_task and (
                ("FROM turn_origins" in sql and "FOR " in sql)
                or ("FROM provider_binding_slot" in sql and "FOR UPDATE" in sql)
            ):
                other_pid = await db.scalar(select(func.pg_backend_pid()))
                reached_origin.set()
            return await execute(db, statement, *args, **kwargs)

        async def replace_binding():
            async with run.sessions.begin() as writer:
                await mux_state.put_binding(
                    writer, run.binding.model_copy(update={"generation": 2}), expected_generation=1
                )

        monkeypatch.setattr(AsyncSession, "execute", observe)
        async with (
            asyncio.timeout(3),
            asyncio.TaskGroup() as group,
            run.lock(api, pin, phase=first_phase) as first,
        ):
            blocker = await first.outer.scalar(select(func.pg_backend_pid()))
            other = group.create_task(
                replace_binding()
                if race == "binding-replacement"
                else _decision(run, api, pin, phase=next_phase)
            )
            if race == "concurrent-dispatch":
                await other
            else:
                await reached_origin.wait()
                await wait_for_origin_lock(run.sessions, blocker=blocker, waiter=other_pid)
                assert not other.done()
            await _snapshot(first)


@pytest.mark.parametrize(
    "failure", ["policy", "grant", "checkout", "deadline", "busy", "policy-rollback"]
)
async def test_failed_acquisition_releases_every_resource_before_retry(
    execution_api,
    running_execution,
    monkeypatch,
    inspect_pool,
    db_nullpool_engine,
    db_preflight,
    db_schema,
    failure,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        if failure == "policy-rollback":
            await _stalled_disposal(
                run, api, pin, monkeypatch, inspect_pool, db_preflight, db_schema, failure
            )
            return
        engine = run.sessions.kw["bind"]
        active, sql = inspect_pool(engine)
        observer = async_sessionmaker(db_nullpool_engine)
        if failure == "deadline":
            with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                await _decision(run, api, pin, deadline=asyncio.get_running_loop().time() - 0.001)
            assert not sql and not active
        elif failure == "checkout":

            def fail_second(dbapi, record, proxy):
                if len(active) == 2:
                    raise OperationalError("checkout", {}, RuntimeError("fixture"))

            event.listen(engine.sync_engine, "checkout", fail_second)
            try:
                with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                    await _decision(run, api, pin)
            finally:
                event.remove(engine.sync_engine, "checkout", fail_second)
            assert not active and engine.pool.checkedout() == 0
            await _decision(run, api, pin)
        else:
            async with observer() as writer:
                if failure == "policy":
                    await access_policy.lock_policy_writes_exclusive(
                        writer, tenant_id=pin.tenant_id
                    )
                else:
                    await writer.execute(
                        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                        {"key": f"turn-origin-session:{pin.grant}"},
                    )
                retries = 0

                async def after_miss(_delay):
                    nonlocal retries
                    retries += 1
                    assert not active and engine.pool.checkedout() == 0
                    await writer.rollback()

                monkeypatch.setattr(
                    session_fence_retry,
                    "asyncio",
                    SimpleNamespace(
                        timeout_at=asyncio.timeout_at,
                        get_running_loop=asyncio.get_running_loop,
                        sleep=after_miss,
                    ),
                )
                if failure == "busy":
                    execute = AsyncSession.execute

                    async def exhaust(db, statement, *args, **kwargs):
                        result = await execute(db, statement, *args, **kwargs)
                        if "pg_try_advisory_xact_lock_shared" in str(
                            statement
                        ) and "current_schema" not in str(statement):
                            raise session_fence_retry.FenceUnavailable(
                                asyncio.get_running_loop().time()
                            )
                        return result

                    monkeypatch.setattr(AsyncSession, "execute", exhaust)
                    with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                        await _decision(run, api, pin)
                    assert retries == 0
                else:
                    await _decision(run, api, pin)
                    assert retries == 1
            assert not active and engine.pool.checkedout() == 0


@pytest.mark.parametrize("lock", ["policy", "origin"])
async def test_execution_lock_query_timeout_is_terminal(
    execution_api, running_execution, inspect_pool, monkeypatch, lock
):
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = run.sessions.kw["bind"]
        active, _ = inspect_pool(engine)
        execute = AsyncSession.execute
        attempts = []
        failure = TimeoutError("private driver timeout")

        async def fail_query(db, statement, params=None, *args, **kwargs):
            key = params.get("key") if isinstance(params, dict) else None
            if "pg_try_advisory_xact_lock_shared" in str(statement) and isinstance(key, str):
                if key == f"policy_writes:{pin.tenant_id}":
                    actual = "policy"
                elif key == f"turn-origin-session:{pin.grant}":
                    actual = "origin"
                else:
                    actual = None

                if actual is not None:
                    attempts.append(actual)
                    if actual == lock:
                        assert attempts.count(lock) == 1
                        raise failure

            return await execute(db, statement, params, *args, **kwargs)

        async def no_wait(delay):
            pytest.fail(f"unexpected acquisition retry: {delay}")

        with monkeypatch.context() as patch:
            patch.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
            patch.setattr(AsyncSession, "execute", fail_query)
            patch.setattr(
                session_fence_retry,
                "asyncio",
                SimpleNamespace(
                    get_running_loop=asyncio.get_running_loop,
                    timeout_at=asyncio.timeout_at,
                    sleep=no_wait,
                ),
            )
            with (
                capture_logs() as logs,
                pytest.raises(api.ExecutionRefused, match="^unavailable$") as refused,
            ):
                await _decision(run, api, pin, deadline=103.0)

            assert [
                entry for entry in logs if entry["event"] == "door_execution.database_unavailable"
            ] == [
                {
                    "event": "door_execution.database_unavailable",
                    "log_level": "warning",
                    "error_type": "TimeoutError",
                }
            ]
            assert "private driver timeout" not in repr(logs)

        assert refused.value.reason == "unavailable"
        assert attempts == (["policy"] if lock == "policy" else ["policy", "origin"])
        assert not active and engine.pool.checkedout() == 0
        await _decision(run, api, pin)


async def _write_marker(run, db, value):
    await db.execute(
        update(Tenant)
        .where(Tenant.id == run.authority.tenant_id)
        .values(last_reconcile_error=value)
    )


async def _read_marker(run):
    async with run.sessions() as db:
        return await db.scalar(
            select(Tenant.last_reconcile_error).where(Tenant.id == run.authority.tenant_id)
        )


async def test_uncertain_commit_never_returns_a_decision_or_retries(
    execution_api,
    running_execution,
    monkeypatch,
    inspect_pool,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        active, _ = inspect_pool(run.sessions.kw["bind"])
        outer = None
        attempts = 0
        commit = AsyncSession.commit

        async def lose_acknowledgement(db):
            nonlocal attempts
            await commit(db)
            if db is outer:
                attempts += 1
                raise OperationalError("commit", {}, RuntimeError("fixture"))

        monkeypatch.setattr(AsyncSession, "commit", lose_acknowledgement)
        with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
            async with run.lock(api, pin, phase="release") as locked:
                outer = locked.outer
                await _snapshot(locked)
                await _write_marker(run, outer, "written")
        assert attempts == 1 and not active
        assert await _read_marker(run) == "written"


async def _cancel_at_release(run, api, monkeypatch, after_final_read):
    pin = (await run.identify(api)).pin
    reached, inserted = asyncio.Event(), asyncio.Event()
    outer = None
    committed = False
    read_cancel = mux_state.read_execution_cancel
    commit = AsyncSession.commit

    async def observe_commit(db):
        nonlocal committed
        await commit(db)
        if db is outer:
            committed = True
            if not after_final_read:
                reached.set()
                await inserted.wait()

    async def observe_read(db, scope, key):
        found = await read_cancel(db, scope, key)
        if db is outer and committed and after_final_read:
            assert found == "missing"
            reached.set()
            await inserted.wait()
        return found

    async def cancel():
        await reached.wait()
        await run.cancel(status="failed")
        inserted.set()

    async def decide():
        nonlocal outer
        async with run.lock(api, pin, phase="release") as locked:
            outer = locked.outer
            await _snapshot(locked)
            await _write_marker(run, outer, "written")

    monkeypatch.setattr(AsyncSession, "commit", observe_commit)
    monkeypatch.setattr(mux_state, "read_execution_cancel", observe_read)
    async with asyncio.timeout(3), asyncio.TaskGroup() as group:
        group.create_task(cancel())
        if after_final_read:
            await decide()
        else:
            with pytest.raises(api.ExecutionRefused, match="^cancelled$"):
                await decide()
    assert await _read_marker(run) == "written"


async def test_cancel_between_release_commit_and_final_read_discards_result(
    execution_api,
    running_execution,
    monkeypatch,
) -> None:
    async with running_execution() as run:
        await _cancel_at_release(run, execution_api, monkeypatch, False)


async def test_cancel_after_final_read_is_outside_the_guarantee(
    execution_api,
    running_execution,
    monkeypatch,
) -> None:
    async with running_execution() as run:
        await _cancel_at_release(run, execution_api, monkeypatch, True)


def test_execution_pin_owns_only_execution_checks(execution_api) -> None:
    root = Path(__file__).resolve().parents[3]
    names = {
        "identify_execution",
        "locked_execution",
        "require_not_cancelled",
        "recheck_execution",
        "ReadPin",
        "identify_read",
        "locked_read",
    }
    source = Path(execution_api.__file__)
    decision = root / "packages/core/daimon/core/door_decision.py"
    read_names = {"ReadPin", "identify_read", "locked_read"}

    for package in (root / "packages").glob("**/daimon"):
        for path in package.rglob("*.py"):
            if path == source:
                continue
            forbidden_names = names - read_names if path == decision else names
            body = path.read_text()
            if "door_execution" not in body and not any(name in body for name in forbidden_names):
                continue
            for node in ast.walk(ast.parse(body)):
                match node:
                    case ast.ImportFrom(module=str() as module, names=aliases):
                        if module.rsplit(".", 1)[-1] == "door_execution":
                            assert all(alias.name != "*" for alias in aliases), (
                                path.relative_to(root),
                                node.lineno,
                            )
                        continue
                    case ast.alias(name=name):
                        reference = name.rsplit(".", 1)[-1]
                    case ast.Name(id=reference) | ast.Attribute(attr=reference):
                        pass
                    case _:
                        continue
                assert reference not in forbidden_names, (
                    path.relative_to(root),
                    node.lineno,
                    reference,
                )
    tree = ast.parse(source.read_text())
    forbidden = {
        "verify_door_mcp_token",
        "signed_evidence_in",
        "confirm_signed_evidence",
        "httpx",
        "requests",
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            assert node.id not in forbidden
        if isinstance(node, ast.Import | ast.ImportFrom):
            assert not forbidden.intersection(alias.name for alias in node.names)


@pytest.mark.parametrize("populated", [False, True], ids=["null", "released"])
async def test_stop_revocation_refuses_with_live_execution(
    execution_api, running_execution, populated
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        revision, evidence, withheld = None, None, None
        if populated:
            revision, withheld = 7, True
            evidence = DoorRelease(
                v=1,
                thread_type=11,
                category_id="10",
                viewer_ids=("7",),
                policy_digest="0123456789abcdef" * 4,
                receivers=(
                    ReleasedReceiver(
                        name="receiver-a",
                        registration_digest=run.authority.registration.digest,
                        space_name="example",
                        operation_agent="agent-a",
                        tool_key="receiver-a/summary",
                        rooms=("discord:1:11",),
                        open_threads=("discord:1:12",),
                    ),
                ),
            ).model_dump(mode="json")
            await run.set_origin(
                door_release_revision=revision,
                door_release_evidence=evidence,
                private_answer_withheld=withheld,
            )
        async with run.sessions() as reader:
            cached = await reader.get(TurnOrigin, run.origin_id)
            assert cached.direct_mention_message_id == "13"
            async with run.sessions.begin() as writer:
                await _withdraw_stamp(writer, pin)
            for identify in (api.identify_execution, api.identify_read):
                with pytest.raises(api.ExecutionRefused) as refused:
                    await identify(reader, facts=run.credential)
                assert refused.value.reason == "invocation"
            persisted = (
                await reader.execute(
                    select(
                        TurnOrigin.direct_mention_message_id,
                        TurnOrigin.platform_message_id,
                        TurnOrigin.direct_mention_user_id,
                        TurnOrigin.chat_session_id,
                        TurnOrigin.lease_holder,
                        TurnOrigin.lease_fence,
                        TurnOrigin.memory_read_only,
                        TurnOrigin.human_invocation,
                        TurnOrigin.attended,
                        TurnOrigin.door_release_revision,
                        TurnOrigin.door_release_evidence,
                        TurnOrigin.private_answer_withheld,
                        TurnOrigin.door_release_evidence.is_(None),
                    ).where(TurnOrigin.id == run.origin_id)
                )
            ).one()
            assert persisted == (
                None,
                "13",
                "7",
                pin.execution.grant,
                "worker-1",
                1,
                True,
                True,
                True,
                revision,
                evidence,
                withheld,
                not populated,
            )
            assert await reader.scalar(select(MuxOperation.key)) is None
            origin = await _ordinary_origin(reader, run)
            assert origin is not None and origin.id == run.origin_id
            assert origin.memory_read_only is True
        for phase in ("dispatch", "release"):
            with pytest.raises(api.ExecutionRefused) as refused:
                await _decision(run, api, pin.execution, phase=phase)
            assert refused.value.reason == "invocation"
            with pytest.raises(api.ExecutionRefused) as refused:
                async with _lock_read(run, api, pin, phase=phase):
                    pytest.fail("A withdrawn mention reached the protected body")
            assert refused.value.reason == "invocation"


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize("order", ["reader-first", "writer-first", "rollback", "clear-first"])
async def test_stop_races_both_origin_lock_modes(
    execution_api,
    running_execution,
    monkeypatch,
    phase,
    order,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        reached = asyncio.Event()
        waiter = None
        execute = AsyncSession.execute

        async def observe(db, statement, *args, **kwargs):
            nonlocal waiter
            sql = str(statement)
            if "FROM turn_origins" in sql and ("FOR SHARE" in sql or "FOR UPDATE" in sql):
                waiter = await db.scalar(select(func.pg_backend_pid()))
                reached.set()
            return await execute(db, statement, *args, **kwargs)

        async def withdraw(db):
            if order == "clear-first":
                await turn_origins.bind_origin_session(
                    db,
                    origin_id=run.origin_id,
                    chat_session_id=None,
                    expected_binding=_stamp_binding(pin),
                )
            else:
                await _withdraw_stamp(db, pin)

        async def decide():
            if order == "rollback":
                async with _lock_read(run, api, pin, phase=phase) as (_, answer):
                    assert answer == 42
            else:
                reason = "changed" if order == "clear-first" else "invocation"
                with pytest.raises(api.ExecutionRefused) as refused:
                    async with _lock_read(run, api, pin, phase=phase):
                        pytest.fail("The original pin survived a committed withdrawal or clear")
                assert refused.value.reason == reason

        monkeypatch.setattr(AsyncSession, "execute", observe)
        if order == "reader-first":
            async with run.sessions.begin() as writer, asyncio.TaskGroup() as group:
                writer_pid = await writer.scalar(select(func.pg_backend_pid()))
                async with _lock_read(run, api, pin, phase=phase) as (_, answer):
                    assert answer == 42
                    task = group.create_task(withdraw(writer))
                    await wait_for_origin_lock(run.sessions, blocker=waiter, waiter=writer_pid)
                    assert not task.done()
            await decide()
        else:
            async with (
                asyncio.timeout(3),
                asyncio.TaskGroup() as group,
                run.sessions.begin() as writer,
            ):
                blocker = await writer.scalar(select(func.pg_backend_pid()))
                await withdraw(writer)
                group.create_task(decide())
                await reached.wait()
                await wait_for_origin_lock(run.sessions, blocker=blocker, waiter=waiter)
                if order == "rollback":
                    await writer.rollback()

        async with run.sessions() as reader:
            origin = await _ordinary_origin(reader, run)
            if order == "clear-first":
                assert origin is None
            else:
                assert origin is not None and origin.id == run.origin_id
                assert origin.direct_mention_message_id == ("13" if order == "rollback" else None)


class CallerError(Exception):
    pass


@pytest.mark.parametrize(
    "use",
    [
        "zero",
        "two",
        "nested",
        "simultaneous",
        "leaked",
        "failed",
        "late",
        "early-exception",
        "rollback",
        "autobegin",
        "replacement",
        "connection-replacement",
        "commit",
        "aborted",
    ],
)
async def test_snapshot_requires_one_completed_entry(
    execution_api,
    running_execution,
    inspect_pool,
    use,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        active, sql = inspect_pool(run.sessions.kw["bind"])
        if use == "early-exception":
            error = CallerError("caller")
            with pytest.raises(CallerError) as raised:
                async with run.lock(api, pin):
                    raise error
            assert raised.value is error
        elif use in {"zero", "failed", "leaked"}:
            leaked = None
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                async with run.lock(api, pin) as locked:
                    if use == "failed":
                        with pytest.raises(CallerError):
                            async with locked.snapshot():
                                raise CallerError
                    if use == "leaked":
                        leaked = locked.snapshot()
                        snapshot = await leaked.__aenter__()
                        assert await snapshot.scalar(text("SELECT 42")) == 42
            assert not active
            if leaked is not None:
                before_exit = len(sql)
                await leaked.__aexit__(None, None, None)
                assert len(sql) == before_exit, "retired snapshots must not issue SQL"
        elif use in {
            "rollback",
            "autobegin",
            "replacement",
            "connection-replacement",
            "commit",
            "aborted",
        }:
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                async with run.lock(api, pin) as locked:
                    with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                        async with locked.snapshot() as db:
                            assert await db.scalar(text("SELECT 42")) == 42
                            if use == "aborted":
                                with pytest.raises(DBAPIError):
                                    await db.execute(text("SELECT 1/0"))
                            elif use == "commit":
                                await db.commit()
                            elif use == "connection-replacement":
                                conn = await db.connection()
                                await conn.rollback()
                                await conn.begin()
                                assert await conn.scalar(text("SELECT 42")) == 42
                            else:
                                await db.rollback()
                                if use == "replacement":
                                    await db.begin()
                                if use != "rollback":
                                    assert await db.scalar(text("SELECT 42")) == 42
        elif use == "late":
            async with run.lock(api, pin) as locked:
                await _snapshot(locked)
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                await _snapshot(locked)
        else:
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                async with run.lock(api, pin) as locked:

                    async def second():
                        with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                            async with locked.snapshot():
                                pytest.fail("A second snapshot was admitted")

                    if use == "two":
                        await _snapshot(locked)
                        await second()
                    else:
                        starts = []
                        refusals = []
                        end = api._Side.end

                        def record_end(side):
                            if side.ending is None:
                                starts.append(side.db)
                            return end(side)

                        with pytest.MonkeyPatch.context() as patch:
                            patch.setattr(api._Side, "end", record_end)
                            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                                async with locked.snapshot() as db:
                                    assert await db.scalar(text("SELECT 42")) == 42
                                    if use == "simultaneous":
                                        await asyncio.create_task(second())
                                    else:
                                        await second()
                                    assert len(starts) == 0
                                    for session in (db, locked.outer):
                                        with pytest.raises(api.ExecutionRefused) as caught:
                                            await session.scalar(text("SELECT 42"))
                                        refusals.append(caught.value.reason)
                            assert refusals == ["invalid", "invalid"]
                            assert starts == [db]
        assert not active


_OUTERS = ("transaction", "execution", "read", "personal")
_INNERS = ("snapshot", "view")


def _manager_cases():
    for target in _OUTERS + _INNERS:
        for actor in ("owner", "nested", "child"):
            for stage in ("fresh", "broken", "closed", "thrown", "open"):
                for op in ("enter", "check", "normal", "throw"):
                    if (
                        stage == "fresh"
                        and op == "enter"
                        and (target not in _INNERS or actor != "child")
                    ):
                        continue
                    if stage == "open" and op != "enter" and (actor != "child" or op != "check"):
                        continue
                    yield target, f"{stage}-{actor}-{op}"
            if actor != "owner":
                for stage in ("starting", "closing"):
                    for op in ("enter", "check", "normal", "throw"):
                        yield target, f"{stage}-{actor}-{op}"
                        if target == "read" and stage == "starting":
                            yield target, f"reading-{actor}-{op}"
                            yield target, f"confirming-{actor}-{op}"
            if target in _INNERS:
                yield target, f"late-{actor}-enter"
        yield target, "publishing-child-enter"
        yield target, "drop"
    yield "read", "confirming-nested-root"
    yield "read", "confirming-nested-retire"
    yield "execution", "release-child-enter"
    yield "read", "release-child-enter"
    yield "execution", "compare-child-check"


async def _drop_manager(api, make, inner, seen, active, patch):
    import weakref

    disposed = []
    dispose = api._Attempt.dispose

    async def record(attempt):
        disposed.append(attempt)
        return await dispose(attempt)

    patch.setattr(api._Attempt, "dispose", record)

    async def owner():
        parent = make()
        value = await parent.__aenter__()
        (tx,) = seen
        if inner:
            manager = value.snapshot()
            await manager.__aenter__()
            assert await tx.inner.scalar(text("SELECT 42")) == 42
        else:
            manager = parent
            del parent
            if tx.state == "unused":
                await _snapshot(tx)

        held = dict(active)
        assert len(held) == 2
        ends = [side.ending for side in tx.attempt.sides]

        # Retain the private body solely to rescue the unchanged product
        # without allowing an uncontrolled finalizer to affect another test.
        body = manager._body
        reference = weakref.ref(manager)
        del manager
        pinned = reference() is not None
        if not pinned:
            error = CallerError("rescue")
            await body.__aexit__(CallerError, error, None)
            if inner:
                with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                    await parent.__aexit__(None, None, None)
        assert pinned
        assert active == held
        assert not tx.attempt.released
        assert [side.ending for side in tx.attempt.sides] == ends
        assert disposed == []

        if inner:
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                await parent.__aexit__(None, None, None)
            assert reference() is None
            before = len(disposed)
            await body.__aexit__(GeneratorExit, GeneratorExit(), None)
            assert len(disposed) == before
            return None
        return body

    task = asyncio.create_task(owner())
    body = await task
    (tx,) = seen
    if not inner:
        barrier = asyncio.Event()
        asyncio.get_running_loop().call_soon(barrier.set)
        await barrier.wait()
        pending = [job for job, attempt in api._disposals.items() if attempt is tx.attempt]
        try:
            assert tx.state == "retired"
        except AssertionError:
            # Rescue only after observing failed retirement.
            if pending:
                await asyncio.gather(*pending)
            elif not tx.attempt.released:
                await dispose(tx.attempt)
            await body.__aexit__(GeneratorExit, GeneratorExit(), None)
            raise
        if pending:
            await asyncio.gather(*pending)
        assert disposed == [tx.attempt]
        await body.__aexit__(GeneratorExit, GeneratorExit(), None)
    assert disposed == [tx.attempt]
    assert tx.attempt.released
    assert not active


async def _exercise_manager(api, run, pin, active, sql, patch, seen, target, mode):
    inner = target in _INNERS
    stage, actor, op = mode.split("-") if mode != "drop" else ("drop", "", "")
    hits = []
    error = CallerError("owner")

    async def acquire(_db, _principal):
        return None

    async def read(db, facts, caller):
        result = await _read_number(db, facts, caller)
        if stage == "reading":
            await probe()
        return result

    def make():
        common = dict(
            tenant_id=pin.execution.tenant_id,
            account_id=pin.execution.account_id,
            principal_id=run.principal_id,
            deadline=asyncio.get_running_loop().time() + 3,
        )
        if target == "transaction":
            return api._protected_transaction(run.sessions, acquire_context=acquire, **common)
        if target in {"personal", "view"}:
            return api.locked_personal_read(run.sessions, platform_user_id="7", **common)
        if target == "read":
            return _lock_read(run, api, pin, phase="release", read_snapshot=read)
        return run.lock(api, pin.execution, phase="release")

    if stage == "drop":
        await _drop_manager(api, make, inner, seen, active, patch)
        return

    async def invoke():
        try:
            if stage == "publishing":
                await seen[0].snapshot().__aenter__()
            elif op == "enter":
                await manager.__aenter__()
            elif op == "check":
                manager.require_owner()
            elif op == "throw":
                await manager.__aexit__(CallerError, CallerError("other"), None)
            else:
                await manager.__aexit__(None, None, None)
        except Exception as exc:
            return exc
        return None

    async def nested():
        return await invoke()

    async def probe():
        assert not hits
        hits.append(stage)
        tx = seen[0] if seen else None
        held, before = dict(active), len(sql)
        if tx:
            root = tx.active_snapshot
            ends = [side.ending for side in tx.attempt.sides]
            retired = tx.state == "retired"
            released = tx.attempt.released
        if actor == "child":
            caught = await asyncio.create_task(invoke())
        elif actor == "nested":
            caught = await nested()
        else:
            caught = await invoke()
        assert isinstance(caught, api.ExecutionRefused)
        assert caught.reason == "invalid"
        if tx:
            assert tx.state == ("retired" if retired else "failed")
            assert tx.attempt.released == released
            assert tx.active_snapshot is root
            assert [side.ending for side in tx.attempt.sides] == ends
            if not retired:
                assert len(held) == 2 and not released
                if stage != "release":
                    tx.original.check()
                if root is not None and tx.snapshot_side.ending is None:
                    root.check()
        assert active == held and len(sql) == before

    begin = api._begin

    async def started(db, conn, statement):
        result = await begin(db, conn, statement)
        if ("READ ONLY" in statement) == inner:
            if stage == "broken":
                raise error
            await probe()
        return result

    if stage in {"starting", "broken"}:
        patch.setattr(api, "_begin", started)

    if target == "read" and stage in {"starting", "confirming"}:
        required = api._required_stamp
        stamps = []

        async def stamped(db, *, facts):
            if stage == "starting":
                pytest.fail("Invalidated acquisition reached the first stamp")
            stamp = await required(db, facts=facts)
            (tx,) = seen
            assert db is tx.original.db and stamp == pin.stamp
            stamps.append(tx.state)
            if len(stamps) == 2:
                assert stamps == ["unused", "closed"]
                assert tx.active_snapshot is None
                if op == "root":
                    await db.rollback()
                    replacement = await db.begin()
                    assert replacement is not tx.original.session_tx
                    hits.append(stage)
                elif op == "retire":
                    tx.state = "retired"
                    hits.append(stage)
                else:
                    await probe()
            return stamp

        patch.setattr(api, "_required_stamp", stamped)

    if stage == "closing":
        if inner:
            obj, name = api._Attempt, "wait_for_end"
        elif target == "transaction":
            obj, name = api, "_finish"
        else:
            obj, name = api._ProtectedTransaction, "commit"
        original = getattr(obj, name)

        async def closing(*args, **kwargs):
            if target == "transaction":
                try:
                    await probe()
                finally:
                    await original(*args, **kwargs)
                return None
            await probe()
            return await original(*args, **kwargs)

        patch.setattr(obj, name, closing)

    if stage == "release":
        require = api._require_not_cancelled

        async def after_commit(db, *, pin):
            await require(db, pin=pin)
            if seen and db.get_transaction() is not seen[0].original.session_tx:
                await probe()

        patch.setattr(api, "_require_not_cancelled", after_commit)

    async def exercise():
        if stage == "fresh":
            await probe()
            if inner:
                return
        if stage == "broken":
            with pytest.raises(CallerError) as raised:
                await manager.__aenter__()
            assert raised.value is error
            await probe()
            return
        unwound = []
        if stage == "publishing":
            body = manager._body

            @asynccontextmanager
            async def observed():
                async with body as value:
                    await probe()
                    try:
                        yield value
                    except BaseException as exc:
                        unwound.append((asyncio.current_task(), exc))
                        raise

            patch.setattr(manager, "_body", observed())

        if stage in {"starting", "reading", "confirming", "publishing"}:
            with pytest.raises(api.ExecutionRefused, match="^invalid$") as caught:
                async with manager:
                    pytest.fail("Interrupted entry yielded")
            if stage == "publishing":
                assert unwound == [(asyncio.current_task(), caught.value)]
            if stage in {"confirming", "publishing"}:
                (tx,) = seen
                assert manager._use.phase == "spent"
                if inner:
                    assert tx.state == "failed"
                    assert tx.snapshot_side.ending is not None
                    assert len(active) == 2 and not tx.attempt.released
                else:
                    assert tx.state == "retired" and tx.attempt.released
                    assert not active
            return

        body_completed = False
        try:
            async with manager as value:
                try:
                    manager.require_owner()
                except api.ExecutionRefused:
                    pytest.fail("The admitted owner lost its continuation")
                if inner:
                    assert await seen[0].inner.scalar(text("SELECT 42")) == 42
                elif target == "read":
                    assert value[1] == 42
                else:
                    await _snapshot(seen[0])
                if stage == "open":
                    await probe()
                elif stage == "compare":
                    compare = api._compare_execution

                    async def interrupted(*args, **kwargs):
                        result = await compare(*args, **kwargs)
                        await probe()
                        return result

                    patch.setattr(api, "_compare_execution", interrupted)
                    with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                        await value.recheck()
                body_completed = True
                if stage == "thrown":
                    raise error
        except CallerError as raised:
            assert stage == "thrown" and raised is error
        except api.ExecutionRefused as refused:
            assert body_completed
            assert stage in {"open", "closing", "release", "compare"}
            assert refused.reason == "invalid"
            assert target != "transaction" or stage == "open"
        else:
            assert stage in {"fresh", "closed"} or (target == "transaction" and stage == "closing")
        assert body_completed
        if stage in {"closed", "thrown"}:
            await probe()

    parent = make()
    if inner:
        completed = False
        with pytest.raises(api.ExecutionRefused, match="^invalid$"):
            async with parent as locked:
                manager = locked.snapshot()
                if stage == "late":
                    await manager.__aenter__()
                else:
                    await exercise()
                completed = True
        assert completed
        if stage == "late":
            before = len(sql)
            try:
                await probe()
            finally:
                await manager.__aexit__(None, None, None)
            assert len(sql) == before
    else:
        manager = parent
        await exercise()

    assert hits == [stage]


@pytest.mark.parametrize(
    ("target", "mode"),
    [
        (target, mode)
        for target in ("transaction", "execution", "read", "snapshot", "retired")
        for mode in ("normal", "throw")
    ]
    + [("recheck", "call")]
    + list(_manager_cases()),
)
async def test_foreign_use_preserves_owner_exit(
    execution_api, running_execution, inspect_pool, monkeypatch, target, mode
):
    api = execution_api
    seen = []
    guard = api._ProtectedTransaction.guard_connections

    def capture(tx):
        guard(tx)
        seen.append(tx)

    async def acquire(_db, _principal):
        return None

    async def child(context):
        try:
            if mode == "call":
                await context.recheck()
            elif mode == "throw":
                await context.__aexit__(CallerError, CallerError("child"), None)
            else:
                await context.__aexit__(None, None, None)
        except api.ExecutionRefused as error:
            return error.reason
        return None

    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        active, sql = inspect_pool(run.sessions.kw["bind"])
        if mode == "drop" or "-" in mode:
            with monkeypatch.context() as patch:
                patch.setattr(api._ProtectedTransaction, "guard_connections", capture)
                await _exercise_manager(api, run, pin, active, sql, patch, seen, target, mode)
            assert not active
            for tx in seen:
                assert tx.state == "retired"
                assert tx.attempt.released
                assert len(tx.attempt.sides) == 2
                assert all(side.returned() for side in tx.attempt.sides)
            await _decision(run, api, pin.execution)
            assert not active
            return
        if target == "transaction":
            outer = api._protected_transaction(
                run.sessions,
                tenant_id=pin.execution.tenant_id,
                account_id=pin.execution.account_id,
                principal_id=run.principal_id,
                deadline=asyncio.get_running_loop().time() + 3,
                acquire_context=acquire,
            )
        elif target == "read":
            outer = _lock_read(run, api, pin, phase="release")
        else:
            outer = run.lock(api, pin.execution)

        completed = []
        snapshot = None
        with monkeypatch.context() as patch:
            patch.setattr(api._ProtectedTransaction, "guard_connections", capture)
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                async with outer as value:
                    (tx,) = seen
                    if target == "transaction":
                        assert value == (tx, None)
                        await _snapshot(tx)
                    elif target == "read":
                        assert value[1] == 42
                    elif target == "recheck":
                        await _snapshot(value)
                    else:
                        snapshot = value.snapshot()
                        db = await snapshot.__aenter__()
                        assert await db.scalar(text("SELECT 42")) == 42

                    if target != "retired":
                        context = outer
                        if target == "snapshot":
                            context = snapshot
                        elif target == "recheck":
                            context = value
                        held = dict(active)
                        assert len(held) == 2
                        endings = [side.ending for side in tx.attempt.sides]
                        root = tx.active_snapshot
                        before = len(sql)
                        reason = await asyncio.create_task(child(context))
                        assert tx.state == "failed"
                        assert reason == "invalid"
                        assert len(sql) == before
                        assert active == held
                        assert not tx.attempt.released
                        assert [side.ending for side in tx.attempt.sides] == endings
                        assert tx.active_snapshot is root
                        tx.original.check()
                        if root is not None:
                            assert snapshot is not None
                            root.check()
                            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                                await snapshot.__aexit__(None, None, None)
                            assert tx.snapshot_side.ending is not None
                    completed.append("body")
            assert completed == ["body"]
            (tx,) = seen
            assert tx.state == "retired"
            assert tx.attempt.released
            assert all(side.returned() for side in tx.attempt.sides)
            assert not active
            if target == "retired":
                assert snapshot is not None
                before = len(sql)
                assert await asyncio.create_task(child(snapshot)) == "invalid"
                await snapshot.__aexit__(None, None, None)
                assert tx.state == "retired"
                assert len(sql) == before
        await _decision(run, api, pin.execution)
        assert not active


@pytest.mark.parametrize(
    "factory_case",
    [
        "valid",
        "bound",
        "binds",
        "autobegin",
        "join",
        "subclass",
        "same-checkout",
        "autocommit",
        "option-autocommit",
    ],
)
async def test_factory_routing_and_crypto_information(
    execution_api,
    running_execution,
    db_preflight,
    db_schema,
    inspect_pool,
    factory_case,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = run.sessions.kw["bind"]
        info = {"crypto_keys": ("fixture-key",), "crypto_allow_plaintext": True}
        if factory_case == "valid":
            async with (
                run.lock(api, pin, sessions=async_sessionmaker(engine, info=info)) as locked,
                locked.snapshot() as db,
            ):
                assert locked.outer.info == db.info == info
                assert locked.outer.info is not db.info and db.info is not info
                locked.outer.info["private"] = "value"
                assert db.info == info
            return
        if factory_case in {"autocommit", "option-autocommit"}:
            if factory_case == "autocommit":
                engine = build_test_engine(
                    db_preflight.url, db_schema, isolation_level="AUTOCOMMIT"
                )
            else:
                engine = engine.execution_options(isolation_level="AUTOCOMMIT")
            active, sql = inspect_pool(engine)
            try:
                with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                    await _decision(run, api, pin, sessions=async_sessionmaker(engine))
                assert not sql, "autocommit must be refused before execution SQL"
                assert not active
            finally:
                if factory_case == "autocommit":
                    await engine.dispose()
            return
        if factory_case == "same-checkout":
            same = build_test_engine(db_preflight.url, db_schema, poolclass=StaticPool)
            try:
                with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                    await _decision(run, api, pin, sessions=async_sessionmaker(same))
            finally:
                await same.dispose()
            return

        class DerivedSession(AsyncSession):
            pass

        async with engine.connect() as conn:
            factory = {
                "bound": async_sessionmaker(conn),
                "binds": async_sessionmaker(engine, binds={Tenant: engine}),
                "autobegin": async_sessionmaker(engine, autobegin=False),
                "join": async_sessionmaker(engine, join_transaction_mode="create_savepoint"),
                "subclass": async_sessionmaker(engine, class_=DerivedSession),
            }[factory_case]
            with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                await _decision(run, api, pin, sessions=factory)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("tenant", "changed"),
        ("principal", "changed"),
        ("foreign", "changed"),
        ("unflushed", "invalid"),
        ("erasure-scope", "changed"),
        ("operation-scope", "invalid"),
        ("timeout", "unavailable"),
        ("sql", "unavailable"),
        ("phase", "invalid"),
        ("deadline", "invalid"),
        ("retired", "invalid"),
        ("restarted-session", "invalid"),
        ("restarted-connection", "invalid"),
        ("unrelated", "invalid"),
        ("snapshot", "invalid"),
    ],
)
async def test_refusal_translation_is_closed(
    execution_api,
    running_execution,
    monkeypatch,
    case,
    reason,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        if case in {"unrelated", "snapshot"}:
            assert not hasattr(api, "recheck_execution"), "recheck must be bound to the lock handle"
            async with run.lock(api, pin) as locked, locked.snapshot() as inner:
                if case == "snapshot":
                    assert await inner.scalar(text("SELECT 42")) == 42
                    with pytest.raises(TypeError):
                        await locked.recheck(inner)
                else:
                    async with run.sessions.kw["bind"].connect() as conn, AsyncSession(conn) as db:
                        assert await db.scalar(text("SELECT 42")) == 42
                        with pytest.raises(TypeError):
                            await locked.recheck(db, pin=pin, phase="dispatch")
            return

        async def unexpected_reread(*args, **kwargs):
            pytest.fail("the handle reread execution on an unowned transaction")

        with pytest.raises(api.ExecutionRefused, match=f"^{reason}$") as error:
            if case == "unflushed":
                async with run.sessions() as db:
                    row = await db.get(TurnOrigin, run.origin_id)
                    row.direct_mention_message_id = None
                    await api.identify_execution(db, facts=run.credential)
            elif case == "retired":
                async with run.lock(api, pin) as locked:
                    await _snapshot(locked)
                monkeypatch.setattr(mux_state, "read_execution_binding", unexpected_reread)
                await locked.recheck()
            elif case in {"restarted-session", "restarted-connection"}:
                async with run.lock(api, pin) as locked:
                    if case == "restarted-session":
                        await locked.outer.rollback()
                        await locked.outer.begin()
                    else:
                        conn = await locked.outer.connection()
                        await conn.rollback()
                        await conn.begin()
                    monkeypatch.setattr(mux_state, "read_execution_binding", unexpected_reread)
                    await locked.recheck()
                    pytest.fail("the replacement transaction was allowed to recheck")
            elif case == "timeout":
                loop = asyncio.get_running_loop()
                time = loop.time
                deadline = time() + 30
                with monkeypatch.context() as patch:

                    async def expire(*args, **kwargs):
                        patch.setattr(loop, "time", lambda: time() + 31)
                        await asyncio.Event().wait()

                    patch.setattr(api, "fence_writers", expire)
                    await _decision(run, api, pin, deadline=deadline)
            else:
                if case == "tenant":
                    pin = replace(pin, tenant_id=uuid4())
                if case == "foreign":
                    async with run.sessions.begin() as db:
                        await db.execute(update(PlatformPrincipal).values(foreign_home_id="2"))
                if case in {"erasure-scope", "operation-scope", "sql"}:

                    async def fail(*args, **kwargs):
                        if case.endswith("scope"):
                            raise ScopeViolation("fixture", "fixture")
                        raise OperationalError("fixture", {}, RuntimeError("fixture"))

                    module, attr = (
                        (mux_state, "read_execution_cancel")
                        if case == "operation-scope"
                        else (api, "fence_writers")
                    )
                    monkeypatch.setattr(module, attr, fail)
                await _decision(
                    run,
                    api,
                    pin,
                    phase="unknown" if case == "phase" else "dispatch",
                    principal_id=uuid4() if case == "principal" else None,
                    deadline=float("inf") if case == "deadline" else None,
                )
        assert error.value.reason == reason and error.value.args == (reason,)


@pytest.mark.parametrize(
    ("family", "value", "pinned", "reason"),
    [
        ("binding", "missing", False, "changed"),
        ("binding", "invalid", False, "invalid"),
        ("lease", "missing", False, "changed"),
        ("lease", "expired", False, "expired"),
        ("lease", "invalid", False, "invalid"),
        ("origin", "missing", False, "invocation"),
        ("origin", "missing", True, "changed"),
        ("origin", "expired", False, "expired"),
        ("origin", "invalid", False, "invalid"),
        ("mapping", "missing", False, "changed"),
        ("mapping", "changed", False, "changed"),
        ("mapping", "invalid", False, "invalid"),
        ("cancel", "missing", False, None),
        ("cancel", "invalid", False, "invalid"),
    ],
)
async def test_refusal_translation_is_closed_for_store_results(
    execution_api, running_execution, monkeypatch, family, value, pinned, reason
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin

        async def store_result(*args, **kwargs):
            return value

        module, name = {
            "binding": (mux_state, "read_execution_binding"),
            "lease": (mux_state, "current_lease"),
            "origin": (api, "read_execution_origin"),
            "mapping": (api, "read_execution_mapping"),
            "cancel": (mux_state, "read_execution_cancel"),
        }[family]
        monkeypatch.setattr(module, name, store_result)
        if reason is None:
            assert (await run.identify(api)).pin == pin
        else:
            with pytest.raises(api.ExecutionRefused) as refused:
                if pinned:
                    await _decision(run, api, pin)
                else:
                    await run.identify(api)
            assert refused.value.reason == reason and refused.value.args == (reason,)


@pytest.mark.parametrize("change", ["cancelled", "expired", "invalid", "explicit"])
async def test_context_rechecks_execution_without_caller_help(
    execution_api,
    running_execution,
    monkeypatch,
    change,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        if change == "explicit":
            read_cancel = mux_state.read_execution_cancel
            observed = []

            async def observe_cancel(db, scope, key):
                record = await read_cancel(db, scope, key)
                observed.append((db, record))
                return record

            monkeypatch.setattr(mux_state, "read_execution_cancel", observe_cancel)
            with pytest.raises(api.ExecutionRefused, match="^cancelled$"):
                async with run.lock(api, pin) as locked, locked.snapshot() as db:
                    assert await db.scalar(text("SELECT 42")) == 42
                    await run.cancel(status="failed")
                    result = await read_cancel(
                        db,
                        resource_scope(
                            tenant_id=str(pin.tenant_id),
                            account_id=str(pin.account_id),
                            authorization_id="admitted-turn",
                        ),
                        "turn-1:cancel:0",
                    )
                    assert result == "missing"
                    try:
                        await locked.recheck()
                    finally:
                        assert observed[-1][0] is locked.outer, (
                            "recheck must read on the lock owner"
                        )
            return
        with pytest.raises(api.ExecutionRefused, match=f"^{change}$"):
            async with run.lock(api, pin) as locked:
                await _snapshot(locked)
                if change == "cancelled":
                    await run.cancel(status="failed")
                elif change == "expired":
                    await run.clock.set(run.lease.expires_at - timedelta(seconds=30))
                else:
                    await locked.outer.rollback()
                    await locked.outer.begin()


@pytest.mark.parametrize(
    "where",
    [
        "commit",
        "final-read",
        "cleanup",
        "b-rollback",
        "a-rollback",
        "both-rollback",
        "final-rollback",
        "close",
        "invalidation",
        "unrecovered",
    ],
)
async def test_execution_deadline_includes_commit_and_cleanup(
    execution_api,
    running_execution,
    monkeypatch,
    inspect_pool,
    db_preflight,
    db_schema,
    where,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        if where not in {"commit", "final-read", "cleanup"}:
            await _stalled_disposal(
                run, api, pin, monkeypatch, inspect_pool, db_preflight, db_schema, where
            )
            return
        outer = None
        offset = 0.0
        loop = asyncio.get_running_loop()
        time = loop.time
        commit = AsyncSession.commit
        close = AsyncConnection.close
        read = mux_state.read_execution_cancel
        committed = False

        async def commit_and_advance(db):
            nonlocal offset, committed
            await commit(db)
            if db is outer:
                committed = True
                if where == "commit":
                    offset = 0.5

        async def read_then_advance(db, scope, key):
            nonlocal offset
            result = await read(db, scope, key)
            if db is outer and committed and where == "final-read":
                offset = 0.5
            return result

        async def close_and_advance(conn):
            nonlocal offset
            await close(conn)
            if committed and where == "cleanup":
                offset = 0.5

        with monkeypatch.context() as patch:
            patch.setattr(loop, "time", lambda: time() + offset)
            patch.setattr(AsyncSession, "commit", commit_and_advance)
            patch.setattr(AsyncConnection, "close", close_and_advance)
            patch.setattr(mux_state, "read_execution_cancel", read_then_advance)
            with pytest.raises(api.ExecutionRefused, match="^expired$"):
                async with run.lock(api, pin, phase="release") as locked:
                    outer = locked.outer
                    await _snapshot(locked)
                    await run.clock.set(run.lease.expires_at - timedelta(seconds=30.25))
            assert committed


@pytest.mark.parametrize(
    "where",
    [
        "checkout",
        "lock",
        "snapshot",
        "snapshot-set",
        "commit",
        "final-read",
        "cancel-b-rollback",
        "cancel-a-rollback",
        "cancel-final-rollback",
        "cancel-close",
    ],
)
async def test_cancelled_caller_never_becomes_a_business_refusal(
    execution_api,
    running_execution,
    monkeypatch,
    inspect_pool,
    db_preflight,
    db_schema,
    where,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        if where.startswith("cancel-"):
            await _stalled_disposal(
                run, api, pin, monkeypatch, inspect_pool, db_preflight, db_schema, where
            )
            return
        active, _ = inspect_pool(run.sessions.kw["bind"])
        reached = asyncio.Event()
        waiter = None
        outer = None
        committed = False
        entering = None
        snapshot_closes = []
        close = AsyncSession.close
        start = api._Attempt.checkout
        commit = AsyncSession.commit
        read = mux_state.read_execution_cancel
        execute = AsyncSession.execute

        async def hang():
            reached.set()
            await asyncio.Event().wait()

        async def start_then_wait(conn, *args, **kwargs):
            if where == "checkout" and active:
                await hang()
            return await start(conn, *args, **kwargs)

        async def commit_then_wait(db):
            nonlocal committed
            if db is outer and where == "commit":
                await hang()
            await commit(db)
            if db is outer:
                committed = True

        async def read_then_wait(db, scope, key):
            if db is outer and committed and where == "final-read":
                await hang()
            return await read(db, scope, key)

        async def close_and_record(db):
            await close(db)
            if db is entering:
                snapshot_closes.append(db)

        async def observe_wait(db, statement, *args, **kwargs):
            nonlocal waiter, entering
            if where == "snapshot-set" and "REPEATABLE READ" in str(statement):
                entering = db
                result = await execute(db, statement, *args, **kwargs)
                await hang()
                return result
            if where == "lock" and "pg_advisory_xact_lock_shared" in str(statement):
                waiter = await db.scalar(select(func.pg_backend_pid()))
                reached.set()
            return await execute(db, statement, *args, **kwargs)

        async def decide():
            nonlocal outer
            async with run.lock(api, pin, phase="release") as locked:
                outer = locked.outer
                async with locked.snapshot() as db:
                    if where == "snapshot":
                        await hang()
                    assert await db.scalar(text("SELECT 42")) == 42

        async with run.sessions() as blocker:
            blocker_pid = None
            if where == "lock":
                blocker_pid = await blocker.scalar(select(func.pg_backend_pid()))
                await mux_erasure.lock_for_erasure(
                    blocker, account_id=pin.account_id, principal_ids=[run.principal_id]
                )
            initial_count = 1 if where == "lock" else 0
            with monkeypatch.context() as patch:
                patch.setattr(AsyncSession, "close", close_and_record)
                patch.setattr(api._Attempt, "checkout", start_then_wait)
                patch.setattr(AsyncSession, "commit", commit_then_wait)
                patch.setattr(AsyncSession, "execute", observe_wait)
                patch.setattr(mux_state, "read_execution_cancel", read_then_wait)
                task = asyncio.create_task(decide())
                try:
                    async with asyncio.timeout(2):
                        await reached.wait()
                        if where == "lock":
                            await wait_for_origin_lock(
                                run.sessions, blocker=blocker_pid, waiter=waiter
                            )
                finally:
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            assert len(active) == initial_count
            if where == "snapshot-set":
                assert entering is not None and snapshot_closes == [entering]
        assert not active
        await _decision(run, api, pin)


@dataclass
class _DisposalBarrier:
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    completed: asyncio.Event = field(default_factory=asyncio.Event)

    async def hold(self):
        self.entered.set()
        await self.release.wait()
        self.completed.set()


async def _stalled_disposal(
    run, api, pin, monkeypatch, inspect_pool, db_preflight, db_schema, where
):
    engine = build_test_engine(db_preflight.url, db_schema, pool_size=2, max_overflow=0)
    active, _ = inspect_pool(engine)
    sessions = async_sessionmaker(engine)
    connections = {}
    backends = {}
    rollbacks = {"a": _DisposalBarrier(), "b": _DisposalBarrier()}
    closing, invalidating = _DisposalBarrier(), _DisposalBarrier()
    body_ready, finish_body = asyncio.Event(), asyncio.Event()
    writer_ready, gate_waiting, gate_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()
    a_checked_in = asyncio.Event()
    caller_error = CallerError("caller")
    close, invalidate = AsyncConnection.close, AsyncConnection.invalidate
    close_session = AsyncSession.close
    finished_sessions = set()
    read_cancel = mux_state.read_execution_cancel
    loop = asyncio.get_running_loop()
    time = loop.time
    offset = 0.0
    deadline = time() + 30
    cancel = where.startswith("cancel-")
    where = where.removeprefix("cancel-")
    phase = "release" if where == "final-rollback" else "dispatch"
    rounds = {
        "a-rollback": ("a",),
        "b-rollback": ("b",),
        "both-rollback": ("a", "b"),
        "final-rollback": ("a",),
        "invalidation": ("b",),
        "policy-rollback": ("a",),
    }.get(where, ())
    invalidations = []
    closes = []
    completed_invalidations = []
    completed_closes = []
    retries = []
    unrecovered = where == "unrecovered"
    armed = True
    outer = None
    waiter_pid = None
    registry = api._disposals
    previous = set(registry)

    def block_rollback(conn):
        for side in rounds:
            if side in connections and conn is connections[side].sync_connection and armed:
                await_only(rollbacks[side].hold())

    def checked_in(dbapi, record):
        if "a" in backends and backends["a"] not in active.values():
            a_checked_in.set()

    async def start_then_capture(attempt, bind):
        side = await start(attempt, bind)
        if where == "policy-rollback" and bind is engine and not connections:
            connections["a"] = side.conn
        return side

    async def close_and_record(db):
        await close_session(db)
        finished_sessions.add(db.bind)

    async def close_connection(conn):
        if conn is connections.get("b"):
            closes.append(conn)
            if where == "close" and armed:
                await closing.hold()
            if unrecovered and armed:
                raise OperationalError("close", {}, RuntimeError("fixture"))
        await close(conn)
        if conn is connections.get("b"):
            completed_closes.append(conn)

    async def invalidate_connection(conn, *args, **kwargs):
        if conn is connections.get("b"):
            invalidations.append(conn)
            assert not conn.closed, "a returned checkout must never be invalidated"
            if where == "invalidation" and armed:
                assert conn in finished_sessions and not closes
                await invalidating.hold()
            if unrecovered and armed:
                raise OperationalError("invalidate", {}, RuntimeError("fixture"))
        await invalidate(conn, *args, **kwargs)
        if conn is connections.get("b"):
            completed_invalidations.append(conn)

    async def final_comparison(db, scope, key):
        if db is outer and where == "a-rollback":
            # A server-side statement error would release A's locks before rollback.
            raise OperationalError("read execution cancellation", {}, RuntimeError("fixture"))
        return await read_cancel(db, scope, key)

    async def retry(_delay):
        retries.append(_delay)
        pytest.fail("retry reached before stalled disposal returned the permit")

    async def decide():
        nonlocal outer
        async with run.lock(api, pin, sessions=sessions, phase=phase, deadline=deadline) as locked:
            outer = locked.outer
            connections["a"] = await outer.connection()
            backends["a"] = await outer.scalar(select(func.pg_backend_pid()))
            async with locked.snapshot() as inner:
                connections["b"] = await inner.connection()
                backends["b"] = await inner.scalar(select(func.pg_backend_pid()))
                assert backends["a"] != backends["b"]
                body_ready.set()
                await finish_body.wait()
                if where == "both-rollback":
                    raise caller_error

    async def write_origin():
        nonlocal waiter_pid
        async with run.sessions.begin() as writer:
            waiter_pid = await writer.scalar(select(func.pg_backend_pid()))
            writer_ready.set()
            await writer.execute(
                update(TurnOrigin)
                .where(TurnOrigin.id == run.origin_id)
                .values(door_release_revision=8)
            )

    async def writer_waits_for_a(observer: AsyncSession) -> bool:
        return bool(
            await observer.scalar(
                text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))"),
                {"blocker": backends["a"], "waiter": waiter_pid},
            )
        )

    async def take_permit():
        gate_waiting.set()
        async with pool_headroom(sessions):
            gate_entered.set()

    async def wait(task):
        done, _ = await asyncio.wait({task}, timeout=1)
        assert task in done, "disposal held the caller or a healthy checkout past its bound"
        return await task

    start = api._Attempt.checkout
    event.listen(engine.sync_engine, "rollback", block_rollback)
    event.listen(engine.sync_engine, "checkin", checked_in)
    try:
        with monkeypatch.context() as patch, capture_logs() as logs:
            patch.setattr(loop, "time", lambda: time() + offset)
            patch.setattr(api._Attempt, "checkout", start_then_capture)
            patch.setattr(AsyncSession, "close", close_and_record)
            patch.setattr(AsyncConnection, "close", close_connection)
            patch.setattr(AsyncConnection, "invalidate", invalidate_connection)
            patch.setattr(mux_state, "read_execution_cancel", final_comparison)
            patch.setattr(
                session_fence_retry,
                "asyncio",
                SimpleNamespace(
                    timeout_at=asyncio.timeout_at,
                    get_running_loop=asyncio.get_running_loop,
                    sleep=retry,
                ),
            )
            async with run.sessions() as policy_writer:
                if where == "policy-rollback":
                    await access_policy.lock_policy_writes_exclusive(
                        policy_writer, tenant_id=pin.tenant_id
                    )
                caller = asyncio.create_task(decide())
                writer = None
                capacity = None
                try:
                    async with asyncio.timeout(2):
                        if where != "policy-rollback":
                            await body_ready.wait()
                            writer = asyncio.create_task(write_origin())
                            await writer_ready.wait()
                            async with run.sessions() as observer:
                                while not await writer_waits_for_a(observer):
                                    pass
                            finish_body.set()
                        if where == "close":
                            await closing.entered.wait()
                        if where != "invalidation":
                            for side in rounds:
                                await rollbacks[side].entered.wait()
                        else:
                            await rollbacks["b"].entered.wait()
                        if where == "final-rollback":
                            await wait(writer)
                    if cancel:
                        for _ in range(2):
                            caller.cancel()
                            delivered = asyncio.Event()
                            loop.call_soon(delivered.set)
                            await delivered.wait()
                            assert not caller.done(), (
                                "the caller must wait within its remaining budget"
                            )
                    if not unrecovered:
                        offset = 31.0
                    if unrecovered:
                        with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                            await wait(caller)
                        assert logs == [
                            {
                                "event": "door_execution.cleanup_failed",
                                "released": False,
                                "failures": [
                                    {"error_type": "OperationalError"},
                                    {"error_type": "OperationalError"},
                                ],
                                "log_level": "error",
                            }
                        ]
                        assert "fixture" not in repr(logs)
                    elif cancel:
                        with pytest.raises(asyncio.CancelledError):
                            await wait(caller)
                    elif where == "both-rollback":
                        with pytest.raises(CallerError) as raised:
                            await wait(caller)
                        assert raised.value is caller_error
                    else:
                        with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                            await wait(caller)

                    capacity = asyncio.create_task(take_permit())
                    await gate_waiting.wait()
                    assert not gate_entered.is_set(), (
                        "the outstanding checkout must retain capacity"
                    )
                    assert active and not retries
                    if where in {"a-rollback", "both-rollback"}:
                        async with run.sessions() as observer:
                            writer_blocked = await writer_waits_for_a(observer)
                        assert not writer.done(), "A still holds its own transaction's lock"
                        assert writer_blocked, "PostgreSQL still reports A as the writer's blocker"
                        rollbacks["a"].release.set()
                    if writer is not None:
                        await wait(writer)
                    if where in {"b-rollback", "invalidation", "both-rollback"}:
                        async with asyncio.timeout(1):
                            await a_checked_in.wait()
                        assert set(active.values()) == {backends["b"]}, (
                            "A must return independently of B"
                        )
                        assert not rollbacks["b"].completed.is_set()
                    if where == "invalidation":
                        rollbacks["b"].release.set()
                        async with asyncio.timeout(1):
                            await invalidating.entered.wait()
                        assert not gate_entered.is_set() and not closes
                    if unrecovered:
                        assert len(invalidations) == 1 and len(closes) == 1
                finally:
                    armed = False
                    finish_body.set()
                    for barrier in (*rollbacks.values(), closing, invalidating):
                        barrier.release.set()
                    if where == "policy-rollback":
                        await policy_writer.rollback()
                    await asyncio.gather(caller, return_exceptions=True)
                    for pending in set(registry) - previous:
                        await asyncio.wait({pending}, timeout=1)
                        if pending.done() and pending in registry:
                            attempt = registry[pending]
                            await attempt.dispose()
                            if attempt.released:
                                registry.pop(pending)
                    if unrecovered and "b" in connections and not connections["b"].closed:
                        await close(connections["b"])
                    if writer is not None:
                        await asyncio.gather(writer, return_exceptions=True)
                    if capacity is not None:
                        try:
                            await wait(capacity)
                        finally:
                            if not capacity.done():
                                capacity.cancel()
                                await asyncio.gather(capacity, return_exceptions=True)
            assert not active and engine.pool.checkedout() == 0
            assert not (set(registry) - previous)
            assert gate_entered.is_set()
            if where == "close":
                assert closing.completed.is_set() and not invalidations and len(closes) == 1
                assert completed_closes == [connections["b"]]
            if where == "invalidation":
                assert invalidating.completed.is_set() and len(closes) == 1
                assert completed_invalidations == completed_closes == [connections["b"]]
            if not unrecovered:
                database_logs = [
                    entry
                    for entry in logs
                    if entry["event"] == "door_execution.database_unavailable"
                ]
                cleanup_logs = [
                    entry for entry in logs if entry["event"] == "door_execution.cleanup_failed"
                ]
                assert len(logs) == len(database_logs) + len(cleanup_logs)
                if where == "a-rollback":
                    assert database_logs == [
                        {
                            "event": "door_execution.database_unavailable",
                            "error_type": "OperationalError",
                            "log_level": "warning",
                        }
                    ]
                else:
                    assert database_logs == []
                if cleanup_logs:
                    assert cleanup_logs == [
                        {
                            "event": "door_execution.cleanup_failed",
                            "released": True,
                            "log_level": "error",
                        }
                    ]
                assert "fixture" not in repr(logs)
        await _decision(run, api, pin, sessions=sessions)
    finally:
        event.remove(engine.sync_engine, "rollback", block_rollback)
        event.remove(engine.sync_engine, "checkin", checked_in)
        await engine.dispose()


_WITHHELD_RELEASE_EVIDENCE = {
    "v": 1,
    "thread_type": 11,
    "category_id": "11",
    "viewer_ids": ["7"],
    "policy_digest": "example",
    "receivers": [],
}


async def _prepare_withheld_release(run: RunningExecution, api):
    pin = (await run.identify(api)).pin
    async with run.sessions() as db:
        stamp = await turn_origins.read_stamp_in(
            db, origin_id=pin.origin_id, grant=pin.grant, lease=run.lease
        )
        assert stamp is not None, "release starts with the original checked stamp"
    await run.set_origin(door_release_revision=7, door_release_evidence=_WITHHELD_RELEASE_EVIDENCE)
    return pin, stamp


async def _mark_withheld_in_release(locked, pin, original_stamp) -> None:
    async with locked.snapshot() as snapshot:
        current = await turn_origins.read_stamp_in(
            snapshot, origin_id=pin.origin_id, grant=pin.grant, lease=locked.facts.lease
        )
    assert current is not None and current == original_stamp, "the release must recheck the stamp"
    assert (
        await turn_origins.mark_private_answer_withheld(
            locked.outer,
            tenant_id=pin.tenant_id,
            account_id=pin.account_id,
            parent_channel_id=pin.parent_id,
            thread_id=pin.thread_id,
            stamp=current,
            release_revision=7,
            release_evidence=_WITHHELD_RELEASE_EVIDENCE,
        )
        is True
    )


async def _persisted_withheld_mark(run: RunningExecution) -> bool | None:
    async with run.sessions() as db:
        return (
            await db.execute(
                select(TurnOrigin.private_answer_withheld).where(TurnOrigin.id == run.origin_id)
            )
        ).scalar_one()


@pytest.mark.parametrize("channel", [None, "11", "14"])
async def test_withheld_mark_uses_the_locked_execution(execution_api, running_execution, channel):
    api = execution_api
    async with running_execution(channel) as run:
        pin, stamp = await _prepare_withheld_release(run, api)
        assert (pin.parent_id, pin.thread_id) == ("11", "12")
        async with run.lock(api, pin, phase="release") as locked:
            await _mark_withheld_in_release(locked, pin, stamp)
        assert await _persisted_withheld_mark(run) is True


async def test_cancel_before_optional_commit_rolls_back_the_mark(execution_api, running_execution):
    api = execution_api
    async with running_execution() as run:
        pin, stamp = await _prepare_withheld_release(run, api)
        with pytest.raises(api.ExecutionRefused, match="^cancelled$"):
            async with run.lock(api, pin, phase="release") as locked:
                await _mark_withheld_in_release(locked, pin, stamp)
                await run.cancel()
        assert await _persisted_withheld_mark(run) is None


async def test_withheld_mark_cannot_follow_a_successor(execution_api, running_execution):
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _prepare_withheld_release(run, api)
        async with run.sessions.begin() as db:
            await mux_state.release_lease(db, run.lease)
            successor = await mux_state.acquire_lease(
                db,
                pin.slot,
                holder="worker-1",
                turn_id="turn-1",
                clock=run.clock.read,
                ttl=TTL,
            )
            assert successor.fence == 2, "the same slot now has a different acquisition"
        with pytest.raises(api.ExecutionRefused, match="^changed$"):
            async with run.lock(api, pin, phase="release"):
                pytest.fail("the old pin entered the release transaction")
        assert await _persisted_withheld_mark(run) is None


@pytest.mark.parametrize("stage", ["snapshot", "body", "release"])
async def test_shared_refused_root_commit(
    execution_api, running_execution, inspect_pool, monkeypatch, stage
):
    api = execution_api
    async with running_execution() as run:
        pin, _ = await _identify_read(run, api)
        active, _ = inspect_pool(run.sessions.kw["bind"])
        read_cancel = mux_state.read_execution_cancel
        victims = []
        outer = original = None

        async def misuse(db):
            conn = await db.connection()
            victims.append((await conn.get_raw_connection()).driver_connection)
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                await asyncio.create_task(conn.commit())

        async def calculate(db, facts, caller):
            if stage == "snapshot":
                await misuse(db)
            return 42

        async def final_read(db, scope, key):
            result = await read_cancel(db, scope, key)
            if db is outer and db.sync_session.get_transaction() is not original:
                await misuse(db)
            return result

        with pytest.raises(api.ExecutionRefused, match="^invalid$"):
            if stage == "release":
                async with run.lock(api, pin.execution, phase="release") as locked:
                    await _snapshot(locked)
                    outer = locked.outer
                    original = outer.sync_session.get_transaction()
                    monkeypatch.setattr(mux_state, "read_execution_cancel", final_read)
            else:
                async with _lock_read(run, api, pin, phase="dispatch", read_snapshot=calculate) as (
                    locked,
                    _,
                ):
                    assert stage == "body"
                    await misuse(locked.outer)
        assert len(victims) == 1 and victims[0].is_closed()
        assert not active
        await _decision(run, api, pin.execution)


def _restart_driver(connection: Connection, assigned: bool = True) -> None:
    """Replace PostgreSQL's transaction without replacing SQLAlchemy's root."""
    root = connection.get_transaction()
    assert root is not None and root.is_active
    adapter = connection.connection

    def scalar(statement: str) -> object:
        cursor = adapter.cursor()
        try:
            cursor.execute(statement)
            row = cursor.fetchone()
            assert row is not None
            return row[0]
        finally:
            cursor.close()

    before = scalar("SELECT pg_catalog.pg_current_xact_id()::text")
    assert isinstance(before, str)
    adapter.rollback()
    if assigned:
        after = scalar("SELECT pg_catalog.pg_current_xact_id()::text")
        assert isinstance(after, str) and after != before
    else:
        assert scalar("SELECT pg_catalog.pg_current_xact_id_if_assigned()::text") is None
    assert connection.connection is adapter
    assert connection.get_transaction() is root and root.is_active


async def _restart_session(db: AsyncSession, *, assigned: bool = True) -> None:
    connection = await db.connection()
    session_tx = db.get_transaction()
    connection_tx = connection.get_transaction()
    assert session_tx is not None and connection_tx is not None
    await connection.run_sync(_restart_driver, assigned)
    assert db.get_transaction() is session_tx and session_tx.is_active
    assert connection.get_transaction() is connection_tx and connection_tx.is_active


@pytest.mark.parametrize("side", ["outer", "snapshot"])
async def test_restart_during_setup(execution_api, running_execution, inspect_pool, side):
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = run.sessions.kw["bind"]
        checkouts = []
        active, _ = inspect_pool(engine, checkout_order=checkouts)
        interrupted = []
        continued = []

        def interrupt(connection, cursor, statement, params, context, many):
            pid = connection.connection.driver_connection.get_server_pid()
            if interrupted:
                if "pg_current_xact_id" not in statement:
                    continued.append(statement)
                return
            if len(checkouts) != 2 or pid != checkouts[side == "snapshot"]:
                return
            _restart_driver(connection)
            interrupted.append(pid)

        event.listen(engine.sync_engine, "after_cursor_execute", interrupt)
        try:
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                async with run.lock(api, pin) as locked:
                    if side == "outer":
                        pytest.fail("A replacement acquired the execution locks")
                    async with locked.snapshot():
                        pytest.fail("A replacement snapshot reached the caller")
        finally:
            event.remove(engine.sync_engine, "after_cursor_execute", interrupt)

        assert len(checkouts) == 2
        assert interrupted == [checkouts[side == "snapshot"]]
        assert not continued
        assert not active
        await _decision(run, api, pin)
        assert not active


async def test_chat_recheck_probe_failure(
    execution_api, running_execution, inspect_pool, monkeypatch
):
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = run.sessions.kw["bind"]
        active, _ = inspect_pool(engine)
        failures = []
        commits = []

        def committed(connection):
            commits.append(connection)

        event.listen(engine.sync_engine, "commit", committed)
        try:
            with pytest.raises(api.ExecutionRefused, match="^unavailable$"):
                async with run.lock(api, pin) as locked:
                    await _snapshot(locked)
                    await _write_marker(run, locked.outer, "must roll back")
                    connection = await locked.outer.connection()
                    raw = (await connection.get_raw_connection()).driver_connection
                    fetchval = type(raw).fetchval

                    async def disconnect(driver, query, *args, **kwargs):
                        if driver is raw:
                            failures.append(query)
                            raise OSError("private transport failure")
                        return await fetchval(driver, query, *args, **kwargs)

                    with monkeypatch.context() as patch:
                        patch.setattr(type(raw), "fetchval", disconnect)
                        await locked.recheck()
                        pytest.fail("A failed ownership probe returned execution facts")
        finally:
            event.remove(engine.sync_engine, "commit", committed)

        assert failures == ["SELECT pg_catalog.pg_current_xact_id_if_assigned()::text"]
        assert not commits and not active
        assert await _read_marker(run) is None
        await _decision(run, api, pin)
        assert not active


async def test_top_level_id_survives_raw_savepoint_rollback(running_execution):
    async with running_execution() as run:
        async with run.sessions.begin() as db:
            xid = await db.scalar(text("SELECT pg_catalog.pg_current_xact_id()::text"))
            assert isinstance(xid, str)
            connection = await db.connection()
            raw = (await connection.get_raw_connection()).driver_connection
            await raw.execute("SAVEPOINT example_marker")
            await _write_marker(run, db, "discarded")
            await raw.execute("ROLLBACK TO SAVEPOINT example_marker")
            current = await raw.fetchval("SELECT pg_catalog.pg_current_xact_id_if_assigned()::text")
            assert current == xid
            await raw.execute("RELEASE SAVEPOINT example_marker")
        assert await _read_marker(run) is None


@pytest.mark.parametrize(
    "stage",
    [
        "entry",
        "outer-sql",
        "outer-session",
        "outer-connection",
        "outer-autobegin",
        "outer-session-commit",
        "outer-connection-commit",
        "outer-during",
        "snapshot-sql",
        "snapshot-exit",
        "snapshot-null",
        "recheck",
        "comparison",
    ],
)
async def test_chat_driver_restart(execution_api, running_execution, inspect_pool, stage):
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = run.sessions.kw["bind"]
        active, sql = inspect_pool(engine)
        restarted = []

        def interrupt(connection, cursor, statement, params, context, many):
            if statement == f"SELECT {run.clock.clock_sql}" and not restarted:
                _restart_driver(connection)
                restarted.append(True)

        with pytest.raises(api.ExecutionRefused, match="^invalid$"):
            async with run.lock(api, pin) as locked:
                if stage == "entry":
                    await _restart_session(locked.outer)
                    before = len(sql)
                    try:
                        async with locked.snapshot():
                            pytest.fail("A replacement lock owner admitted B")
                    finally:
                        assert not any("REPEATABLE READ" in query for _, query, _ in sql[before:])
                elif stage in {
                    "outer-sql",
                    "outer-session",
                    "outer-connection",
                    "outer-autobegin",
                    "outer-session-commit",
                    "outer-connection-commit",
                }:
                    target = locked.outer
                    if stage == "outer-sql":
                        await _restart_session(target)
                    elif stage in {"outer-connection", "outer-connection-commit"}:
                        target = await locked.outer.connection()
                        await target.rollback()
                        await target.begin()
                    else:
                        await target.rollback()
                        if stage != "outer-autobegin":
                            await target.begin()

                    executed = []

                    def observe(connection, cursor, statement, params, context, many):
                        if statement == "SELECT 811":
                            executed.append(statement)

                    event.listen(engine.sync_engine, "after_cursor_execute", observe)
                    try:
                        if stage.endswith("-commit"):
                            await target.commit()
                            pytest.fail("A replacement lock owner committed")
                        await target.scalar(text("SELECT 811"))
                        pytest.fail("A replacement lock owner executed caller SQL")
                    finally:
                        event.remove(engine.sync_engine, "after_cursor_execute", observe)
                        assert not executed
                else:
                    async with locked.snapshot() as snapshot:
                        if stage == "outer-during":
                            await _restart_session(locked.outer)
                            await snapshot.scalar(text("SELECT 812"))
                            pytest.fail("B continued after A lost its locks")
                        elif stage == "snapshot-sql":
                            await _restart_session(snapshot)
                            await snapshot.scalar(text("SELECT 813"))
                            pytest.fail("A replacement snapshot executed caller SQL")
                        elif stage in ("snapshot-exit", "snapshot-null"):
                            await _restart_session(snapshot, assigned=stage == "snapshot-exit")
                        else:
                            assert await snapshot.scalar(text("SELECT 42")) == 42
                    if stage in ("snapshot-exit", "snapshot-null"):
                        pytest.fail("The replacement snapshot completed")
                    if stage == "recheck":
                        await _restart_session(locked.outer)
                        before = len(sql)
                        try:
                            await locked.recheck()
                            pytest.fail("A replacement owner returned execution facts")
                        finally:
                            assert not any(
                                "FROM provider_binding_slot" in query
                                for _, query, _ in sql[before:]
                            )
                    if stage == "comparison":
                        event.listen(engine.sync_engine, "after_cursor_execute", interrupt)
                        try:
                            await locked.recheck()
                            pytest.fail("The comparison returned after losing its transaction")
                        finally:
                            event.remove(engine.sync_engine, "after_cursor_execute", interrupt)
        if stage == "comparison":
            assert restarted == [True]
        assert not active
        await _decision(run, api, pin)
        assert not active


async def test_driver_restart_during_acquisition(execution_api, running_execution, inspect_pool):
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = run.sessions.kw["bind"]
        active, sql = inspect_pool(engine)
        interrupted = []

        def restart(connection, cursor, statement, params, context, many):
            if (
                "pg_try_advisory_xact_lock_shared" in statement
                and "current_schema" in statement
                and not interrupted
            ):
                _restart_driver(connection)
                interrupted.append(len(sql))

        event.listen(engine.sync_engine, "after_cursor_execute", restart)
        try:
            with pytest.raises(api.ExecutionRefused, match="^invalid$"):
                async with run.lock(api, pin):
                    pytest.fail("A replacement acquisition reached the caller")
        finally:
            event.remove(engine.sync_engine, "after_cursor_execute", restart)
        (boundary,) = interrupted
        assert not any("FROM tenants" in query for _, query, _ in sql[boundary:])
        assert not active
        await _decision(run, api, pin)


@pytest.mark.parametrize(
    ("fault", "reason"),
    [("clock", "expired"), ("disconnect", "unavailable"), ("restart", "invalid")],
)
async def test_final_xid_probe(
    execution_api, running_execution, inspect_pool, monkeypatch, fault, reason
):
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        engine = run.sessions.kw["bind"]
        active, _ = inspect_pool(engine)
        loop = asyncio.get_running_loop()
        time = loop.time
        offset = 0.0
        fired = []
        commits = []
        outer = None

        def interrupt(connection, cursor, statement, params, context, many):
            nonlocal offset
            if (
                connection is outer
                and statement == "SELECT pg_catalog.pg_current_xact_id_if_assigned()::text"
                and not fired
            ):
                fired.append(fault)
                if fault == "clock":
                    offset = 120.0
                elif fault == "disconnect":
                    raise OSError("private transport failure")
                else:
                    _restart_driver(connection)

        def committed(connection):
            if connection is outer:
                commits.append(True)

        event.listen(engine.sync_engine, "after_cursor_execute", interrupt)
        event.listen(engine.sync_engine, "commit", committed)
        try:
            with monkeypatch.context() as patch:
                patch.setattr(loop, "time", lambda: time() + offset)
                with pytest.raises(api.ExecutionRefused, match=f"^{reason}$"):
                    async with run.lock(api, pin, deadline=time() + 300) as locked:
                        await _snapshot(locked)
                        await _write_marker(run, locked.outer, "must roll back")
                        outer = (await locked.outer.connection()).sync_connection
        finally:
            event.remove(engine.sync_engine, "commit", committed)
            event.remove(engine.sync_engine, "after_cursor_execute", interrupt)

        assert fired == [fault]
        assert not commits and not active
        assert await _read_marker(run) is None
        await _decision(run, api, pin)


async def test_chat_transaction_ids(execution_api, running_execution, inspect_pool):
    api = execution_api
    xid = text("SELECT pg_catalog.pg_current_xact_id_if_assigned()::text")
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        active, _ = inspect_pool(run.sessions.kw["bind"])
        async with run.lock(api, pin, phase="release") as locked:
            outer = await locked.outer.scalar(xid)
            assert isinstance(outer, str)
            async with locked.snapshot() as snapshot:
                inner = await snapshot.scalar(xid)
                assert isinstance(inner, str) and inner != outer
                assert await snapshot.scalar(text("SELECT 42")) == 42
                assert await snapshot.scalar(xid) == inner
            assert (await locked.recheck()).pin == pin
            assert await locked.outer.scalar(xid) == outer
            await _write_marker(run, locked.outer, "ordinary execution")
        assert not active
        assert await _read_marker(run) == "ordinary execution"
