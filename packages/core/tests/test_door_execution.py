"""Execution identity and its transaction boundary on committing PostgreSQL sessions."""

from __future__ import annotations

import ast
import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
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
from daimon.core.config import Settings
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import DoorAuthority, DoorTokenFacts, mint_door_mcp_token
from daimon.core.mcp_identity import RelayBinding
from daimon.core.mux_backend import resource_scope
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores import access_policy, mux_erasure, mux_state, turn_origins
from daimon.core.stores.domain import Role
from daimon.testing.builders import new_thread_session
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ScopeViolation
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease, Slot
from sqlalchemy import event, func, insert, select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from sqlalchemy.pool import StaticPool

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
    async def seed(channel="11") -> AsyncIterator[RunningExecution]:
        async with origin_clock(INSTANT) as clock:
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


async def test_renewal_changes_expiry_without_changing_execution(
    execution_api, running_execution
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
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
        await run.set_origin(expires_at=boundary)
        with pytest.raises(api.ExecutionRefused, match="^expired$"):
            await run.identify(api)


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
    def instrument(engine):
        checkouts = {}
        observations = []

        def checkout(dbapi, record, proxy):
            checkouts[record] = dbapi.driver_connection.get_server_pid()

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
            elif writer == "principal":
                from daimon.core.stores.identity import lock_platform_principal

                await lock_platform_principal(db, principal_id=run.principal_id, deleting=True)
                await db.execute(
                    insert(ErasedPrincipal).values(
                        principal_id=run.principal_id, account_id=pin.account_id
                    )
                )
                await db.execute(
                    PlatformPrincipal.__table__.delete().where(
                        PlatformPrincipal.id == run.principal_id
                    )
                )
            elif writer == "reassign":
                account = await make_account(db, tenant=SimpleNamespace(id=pin.tenant_id))
                await db.execute(
                    update(PlatformPrincipal)
                    .where(PlatformPrincipal.id == run.principal_id)
                    .values(account_id=account.id)
                )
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

        # Capture A's actual backend, after SET TRANSACTION and before its first lock.
        execute = AsyncSession.execute

        async def capture(db, statement, *args, **kwargs):
            nonlocal waiter
            result = await execute(db, statement, *args, **kwargs)
            if (
                str(statement).startswith("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                and waiter is None
            ):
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


@pytest.mark.parametrize("failure", ["policy", "grant", "checkout", "deadline", "busy"])
async def test_failed_acquisition_releases_every_resource_before_retry(
    execution_api,
    running_execution,
    monkeypatch,
    inspect_pool,
    db_nullpool_engine,
    failure,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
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


def test_no_provider_or_public_sender_is_installed(execution_api) -> None:
    root = Path(__file__).resolve().parents[3]
    names = {"identify_execution", "locked_execution", "require_not_cancelled", "recheck_execution"}
    source = Path(execution_api.__file__)
    for package in (root / "packages").glob("**/daimon"):
        for path in package.rglob("*.py"):
            if path == source:
                continue
            assert not any(name in path.read_text() for name in names), path.relative_to(root)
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


async def test_stop_revocation_refuses_with_live_execution(
    execution_api, running_execution
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        await run.set_origin(door_release_revision=7)
        async with run.sessions() as reader:
            cached = await reader.get(TurnOrigin, run.origin_id)
            before = (
                cached.chat_session_id,
                cached.lease_holder,
                cached.lease_fence,
                cached.memory_read_only,
                cached.platform_message_id,
                cached.door_release_revision,
            )
            assert before[-1] == 7
            await run.set_origin(direct_mention_message_id=None)
            with pytest.raises(api.ExecutionRefused, match="^invocation$"):
                await api.identify_execution(reader, facts=run.credential)
            await reader.refresh(cached)
            assert cached.direct_mention_message_id is None
            assert (
                cached.chat_session_id,
                cached.lease_holder,
                cached.lease_fence,
                cached.memory_read_only,
                cached.platform_message_id,
                cached.door_release_revision,
            ) == before
            assert await reader.scalar(select(MuxOperation.key)) is None
        for phase in ("dispatch", "release"):
            with pytest.raises(api.ExecutionRefused, match="^invocation$"):
                await _decision(run, api, pin, phase=phase)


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
        pin = (await run.identify(api)).pin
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
            columns = (
                {"chat_session_id": None, "lease_holder": None, "lease_fence": None}
                if order == "clear-first"
                else {"direct_mention_message_id": None}
            )
            await db.execute(
                update(TurnOrigin).where(TurnOrigin.id == run.origin_id).values(**columns)
            )

        async def decide():
            if order == "rollback":
                await _decision(run, api, pin, phase=phase)
            else:
                reason = "changed" if order == "clear-first" else "invocation"
                with pytest.raises(api.ExecutionRefused, match=f"^{reason}$"):
                    await _decision(run, api, pin, phase=phase)

        monkeypatch.setattr(AsyncSession, "execute", observe)
        if order == "reader-first":
            async with run.sessions.begin() as writer, asyncio.TaskGroup() as group:
                writer_pid = await writer.scalar(select(func.pg_backend_pid()))
                async with run.lock(api, pin, phase=phase) as locked:
                    task = group.create_task(withdraw(writer))
                    await wait_for_origin_lock(run.sessions, blocker=waiter, waiter=writer_pid)
                    assert not task.done()
                    await _snapshot(locked)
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


class CallerError(Exception):
    pass


@pytest.mark.parametrize(
    "use", ["zero", "two", "nested", "simultaneous", "leaked", "failed", "late", "early-exception"]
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
        active, _ = inspect_pool(run.sessions.kw["bind"])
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
                await leaked.__aexit__(None, None, None)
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
                            await _snapshot(locked)

                    if use == "two":
                        await _snapshot(locked)
                        await second()
                    else:
                        async with locked.snapshot() as db:
                            if use == "simultaneous":
                                await asyncio.create_task(second())
                            else:
                                await second()
                            assert await db.scalar(text("SELECT 42")) == 42
        assert not active


@pytest.mark.parametrize(
    "factory_case", ["valid", "bound", "binds", "autobegin", "join", "subclass", "same-checkout"]
)
async def test_factory_routing_and_crypto_information(
    execution_api,
    running_execution,
    db_preflight,
    db_schema,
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
        ("no-transaction", "invalid"),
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
        with pytest.raises(api.ExecutionRefused, match=f"^{reason}$") as error:
            if case == "unflushed":
                async with run.sessions() as db:
                    row = await db.get(TurnOrigin, run.origin_id)
                    row.direct_mention_message_id = None
                    await api.identify_execution(db, facts=run.credential)
            elif case == "no-transaction":
                async with run.sessions() as db:
                    await api.recheck_execution(db, pin=pin, phase="dispatch")
            else:
                if case == "tenant":
                    pin = replace(pin, tenant_id=uuid4())
                if case == "foreign":
                    async with run.sessions.begin() as db:
                        await db.execute(update(PlatformPrincipal).values(foreign_home_id="2"))
                if case in {"erasure-scope", "operation-scope", "timeout", "sql"}:

                    async def fail(*args, **kwargs):
                        if case.endswith("scope"):
                            raise ScopeViolation("fixture", "fixture")
                        if case == "timeout":
                            await asyncio.Event().wait()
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
                    deadline=(
                        float("inf")
                        if case == "deadline"
                        else asyncio.get_running_loop().time() + 0.05
                        if case == "timeout"
                        else None
                    ),
                )
        assert error.value.reason == reason and error.value.args == (reason,)


@pytest.mark.parametrize("change", ["cancelled", "expired", "invalid"])
async def test_context_rechecks_execution_without_caller_help(
    execution_api,
    running_execution,
    change,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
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


@pytest.mark.parametrize("where", ["commit", "final-read", "cleanup"])
async def test_execution_deadline_includes_commit_and_cleanup(
    execution_api,
    running_execution,
    monkeypatch,
    where,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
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


@pytest.mark.parametrize("where", ["checkout", "lock", "snapshot", "commit", "final-read"])
async def test_cancelled_caller_never_becomes_a_business_refusal(
    execution_api,
    running_execution,
    monkeypatch,
    inspect_pool,
    where,
) -> None:
    api = execution_api
    async with running_execution() as run:
        pin = (await run.identify(api)).pin
        active, _ = inspect_pool(run.sessions.kw["bind"])
        reached = asyncio.Event()
        waiter = None
        outer = None
        committed = False
        start = AsyncConnection.start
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

        async def observe_wait(db, statement, *args, **kwargs):
            nonlocal waiter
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
                patch.setattr(AsyncConnection, "start", start_then_wait)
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
        assert not active
        await _decision(run, api, pin)
