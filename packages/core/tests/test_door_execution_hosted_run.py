"""A hosted owner's DM fire retains its lease and live credential at the door."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast
from uuid import uuid4

import pytest
from daimon.core import door_execution
from daimon.core.authz import Surface
from daimon.core.door_private_execution import HOSTED_PRIVATE_EXECUTION, PreparedPrivateExecution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import NO_CONFIRMATION_LABEL, SessionCredential, mint_agent_mcp_token
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import mux_state, turn_origins
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.turn.admission import Admission
from daimon.core.turn.run import hosted_dm_fire_stamp
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.contracts.config import ConfigRevision, ResolvedBackend
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.state.lease import Lease, Slot
from sqlalchemy.ext.asyncio import AsyncSession

from .conftest import OriginClock, OriginClockFactory
from .turn.test_run_prepared_turn import (
    _admission,  # pyright: ignore[reportPrivateUsage]
    with_invocation,
)
from .turn.test_template_dm_claims import settings

NOW = datetime(2026, 12, 29, tzinfo=UTC)
TTL = timedelta(seconds=90)
type FireRows = tuple[OriginClock, SessionCredential, TurnOriginRow, ProviderBinding, Lease]
type FireFixture = Callable[[], AbstractAsyncContextManager[FireRows]]


def _admitted_fire(credential: SessionCredential, origin: TurnOriginRow) -> Admission:
    thread = origin.thread_id
    agent = ma_agent(id=origin.responder_ma_agent_id, tenant_id=credential.tenant_id)
    admission = with_invocation(
        _admission(account_id=credential.account_id, agent=agent, env=ma_environment()),
        credential.tenant_id,
        human=False,
        external_user_id="7",
        channel_id=thread,
        thread_id=thread,
    )
    assert admission.grant is not None
    return replace(
        admission,
        grant=replace(
            admission.grant,
            surface=Surface.DM,
            is_dm=True,
            public_thread=False,
            act_for_creator=True,
        ),
        config=admission.config.model_copy(update={"responder_ma_agent_id": agent.id}),
        origin_channel_id=thread,
        origin_thread_id=thread,
        private_dm_id=thread,
        dm_routine_relay=DmRoutineRelay(uuid4(), "7", uuid4(), NOW.isoformat(), "123"),
        backend_revision=ConfigRevision.create(
            ChannelRef(tenant_id=str(credential.tenant_id), platform="discord", channel_id=thread),
            1,
            ResolvedBackend(
                backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash"
            ),
        ),
        backend_revision_origin="agent",
    )


def _may_stamp(admission: Admission, lease: Lease, *, on: bool) -> bool:
    return hosted_dm_fire_stamp(
        admission,
        prepared_admission=admission,
        prepared_session_id="session-1",
        session_id="session-1",
        mapping_id=None,
        unattended=True,
        platform="discord",
        thread_id=lease.slot.thread.thread_id,
        external_user_id="7",
        lease=lease,
        cancelled=False,
        settings=settings(on),
    )


@pytest.fixture
def hosted_fire(origin_clock: OriginClockFactory) -> FireFixture:
    @asynccontextmanager
    async def seed() -> AsyncIterator[FireRows]:
        async with origin_clock(NOW) as clock:
            async with clock.sessions.begin() as db:
                tenant = await make_tenant(db, platform="discord", workspace_id="1")
                account = await make_account(db, tenant=tenant)
                await make_platform_principal(
                    db, tenant=tenant, account=account, platform="discord", external_id="7"
                )
                thread = f"dm:{uuid4()}"
                slot = Slot(
                    thread=ThreadRef(
                        channel=ChannelRef(
                            tenant_id=str(tenant.id), platform="discord", channel_id="dm-channel"
                        ),
                        thread_id=thread,
                    ),
                    account_id=str(account.id),
                )
                binding = ProviderBinding(
                    id=str(uuid4()),
                    thread=slot.thread,
                    provider="gemini",
                    profile="gemini.inline_reuse",
                    native_refs={"session": "native-session"},
                    generation=1,
                    config_revision=1,
                    legacy_account_id=slot.account_id,
                )
                await mux_state.put_binding(db, binding, expected_generation=0)
                lease = await mux_state.acquire_lease(
                    db, slot, holder="worker-1", turn_id="turn-1", clock=clock.read, ttl=TTL
                )
                origin = await turn_origins.create_origin(
                    db,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    platform="discord",
                    parent_channel_id=thread,
                    thread_id=thread,
                    responder_ma_agent_id="agent-1",
                    responder_name="agent-a",
                    configuration_target_ma_agent_id=None,
                    configuration_target_name=None,
                    role=Role.USER,
                    now=clock.now(),
                    expires_at=clock.now() + timedelta(minutes=3),
                    sender_foreign=False,
                    shared_channel=False,
                    attended=False,
                    own_dm_reach=True,
                )
                grant = str(origin.id)
                agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-1")
                jti = uuid4()
                credential = SessionCredential(
                    tenant.id,
                    account.id,
                    agent_id,
                    grant,
                    None,
                    jti,
                    clock.now() + timedelta(seconds=432),
                    "7",
                    session_kind="private",
                    routine_execution=(uuid4(), uuid4()),
                    provider="gemini",
                )
                admission = _admitted_fire(credential, origin)
                assert _may_stamp(admission, lease, on=True)
                assert await turn_origins.bind_origin_session(
                    db,
                    origin_id=origin.id,
                    chat_session_id=grant,
                    attended=False,
                    human_invocation=False,
                    lease=lease,
                    private_owner_id="7" if _may_stamp(admission, lease, on=True) else None,
                ) == (grant, lease.holder, lease.fence)
                await mint_agent_mcp_token(
                    db,
                    account_id=account.id,
                    tenant_id=tenant.id,
                    agent_id=agent_id,
                    label=NO_CONFIRMATION_LABEL,
                    secret=b"offline test signing secret long enough",
                    now=clock.now(),
                    ttl_days=0.005,  # pyright: ignore[reportArgumentType]  # 432-second turn token
                    chat_execution=True,
                    surface="provider_turn",
                    jti=jti,
                    template_turn=True,
                )
            yield clock, credential, origin, binding, lease

    return seed


async def test_identify_hosted_run_requires_a_stamped_origin(db_session: AsyncSession) -> None:
    credential = SessionCredential(
        uuid4(),
        uuid4(),
        uuid4(),
        str(uuid4()),
        None,
        uuid4(),
        NOW,
        "7",
        session_kind="private",
        provider="gemini",
    )
    with pytest.raises(door_execution.ExecutionRefused, match="changed"):
        await door_execution.identify_hosted_run(db_session, credential=credential)


async def test_off_writes_no_stamp(hosted_fire: FireFixture) -> None:
    async with hosted_fire() as (clock, credential, origin, _binding, lease):
        admission = _admitted_fire(credential, origin)
        assert _may_stamp(admission, lease, on=True)
        assert not _may_stamp(admission, lease, on=False)
        async with clock.sessions.begin() as db:
            unstamped = await turn_origins.create_origin(
                db,
                tenant_id=credential.tenant_id,
                account_id=credential.account_id,
                platform="discord",
                parent_channel_id=origin.thread_id,
                thread_id=origin.thread_id,
                responder_ma_agent_id=origin.responder_ma_agent_id,
                responder_name=origin.responder_name,
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                now=clock.now(),
                expires_at=clock.now() + TTL,
                sender_foreign=False,
                shared_channel=False,
                attended=False,
                own_dm_reach=True,
            )
            await turn_origins.bind_origin_session(
                db,
                origin_id=unstamped.id,
                chat_session_id=None,
                attended=False,
                human_invocation=False,
            )
            row = await turn_origins.get_active_origin(
                db,
                origin_id=unstamped.id,
                tenant_id=credential.tenant_id,
                account_id=credential.account_id,
                platform="discord",
                now=clock.now(),
            )
            assert row is not None
            assert (row.chat_session_id, row.lease_holder, row.lease_fence) == (
                None,
                None,
                None,
            )


@pytest.mark.parametrize("kind", ["watch", "timer", "person", "room"])
async def test_no_stamp_for_a_watch_a_timer_a_person_or_a_room_routine(
    hosted_fire: FireFixture, kind: str
) -> None:
    async with hosted_fire() as (_clock, credential, origin, _binding, lease):
        admission = _admitted_fire(credential, origin)
        assert admission.grant is not None
        if kind in ("watch", "timer"):
            admission = replace(admission, dm_routine_relay=None)
        elif kind == "person":
            admission = replace(
                admission,
                grant=replace(admission.grant, human_invocation=True, act_for_creator=False),
            )
        else:
            admission = replace(
                admission,
                grant=replace(admission.grant, surface=Surface.CHANNEL, is_dm=False),
            )
        assert not _may_stamp(admission, lease, on=True)


async def test_on_stamps_the_owners_dm_fire_under_its_lease(hosted_fire: FireFixture) -> None:
    async with (
        hosted_fire() as (clock, credential, origin, _binding, lease),
        clock.sessions.begin() as db,
    ):
        pin = await door_execution.identify_hosted_run(db, credential=credential)
        assert pin.origin.id == origin.id
        assert pin.lease == lease
        before = asyncio.get_running_loop().time()
        deadline, locked_lease = await door_execution.lock_hosted_run(
            db, credential=credential, pin=pin
        )
        after = asyncio.get_running_loop().time()
        assert before + 60 <= deadline <= after + 60
        assert locked_lease == lease


@pytest.mark.parametrize("difference", ["grant", "agent", "provider"])
async def test_lock_hosted_run_rechecks_the_pinned_credential(
    hosted_fire: FireFixture, difference: str
) -> None:
    async with hosted_fire() as (clock, credential, _origin, _binding, _lease):
        async with clock.sessions.begin() as db:
            pin = await door_execution.identify_hosted_run(db, credential=credential)
        changed = replace(
            credential,
            **{
                "grant": str(uuid4()) if difference == "grant" else credential.grant,
                "agent_id": uuid4() if difference == "agent" else credential.agent_id,
                "provider": "anthropic" if difference == "provider" else credential.provider,
            },
        )
        async with clock.sessions.begin() as db:
            with pytest.raises(door_execution.ExecutionRefused, match="changed"):
                await door_execution.lock_hosted_run(db, credential=changed, pin=pin)


async def test_a_persons_hosted_stamp_is_unchanged(hosted_fire: FireFixture) -> None:
    async with hosted_fire() as (clock, credential, origin, _binding, _lease):
        admission = _admitted_fire(credential, origin)
        assert admission.grant is not None
        person = replace(
            admission,
            grant=replace(admission.grant, human_invocation=True, act_for_creator=False),
        )
        assert not _may_stamp(person, _lease, on=True)
        async with clock.sessions.begin() as db:
            slot = Slot(
                thread=ThreadRef(
                    channel=ChannelRef(
                        tenant_id=str(credential.tenant_id),
                        platform="discord",
                        channel_id="person-channel",
                    ),
                    thread_id=origin.thread_id,
                ),
                account_id=str(credential.account_id),
            )
            lease = await mux_state.acquire_lease(
                db, slot, holder="person-worker", turn_id="person-turn", clock=clock.read, ttl=TTL
            )
            person_origin = await turn_origins.create_origin(
                db,
                tenant_id=credential.tenant_id,
                account_id=credential.account_id,
                platform="discord",
                parent_channel_id=origin.thread_id,
                thread_id=origin.thread_id,
                responder_ma_agent_id=origin.responder_ma_agent_id,
                responder_name=origin.responder_name,
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                now=clock.now(),
                expires_at=clock.now() + TTL,
                sender_foreign=False,
                shared_channel=False,
                attended=True,
                own_dm_reach=True,
                platform_message_id="person-message",
                platform_channel_id=origin.thread_id,
            )
            grant = str(person_origin.id)
            expected = person_origin.model_copy(
                update={
                    "chat_session_id": grant,
                    "lease_holder": lease.holder,
                    "lease_fence": lease.fence,
                    "human_invocation": True,
                }
            )
            assert await turn_origins.bind_origin_session(
                db,
                origin_id=person_origin.id,
                chat_session_id=grant,
                attended=True,
                human_invocation=True,
                lease=lease,
                private_user_id="7",
            ) == (grant, lease.holder, lease.fence)
            row = await turn_origins.get_active_origin(
                db,
                origin_id=person_origin.id,
                tenant_id=credential.tenant_id,
                account_id=credential.account_id,
                platform="discord",
                now=clock.now(),
            )
            assert row is not None
            assert row == expected


@pytest.mark.parametrize("change", ["takeover", "generation", "cancel", "revoke", "stop"])
async def test_refused_after_a_takeover_a_new_generation_a_cancel_a_revoked_token_or_stop(
    hosted_fire: FireFixture, change: str
) -> None:
    async with hosted_fire() as (clock, credential, origin, binding, lease):
        async with clock.sessions.begin() as db:
            pin = await door_execution.identify_hosted_run(db, credential=credential)
        async with clock.sessions.begin() as db:
            if change == "takeover":
                await mux_state.release_lease(db, lease)
                await mux_state.acquire_lease(
                    db, lease.slot, holder="worker-2", turn_id="turn-2", clock=clock.read, ttl=TTL
                )
            elif change == "generation":
                await mux_state.put_binding(
                    db,
                    ProviderBinding(
                        id=binding.id,
                        thread=binding.thread,
                        provider=binding.provider,
                        profile=binding.profile,
                        native_refs=binding.native_refs,
                        generation=2,
                        config_revision=2,
                        legacy_account_id=binding.legacy_account_id,
                    ),
                    expected_generation=1,
                )
            elif change == "cancel":
                await mux_state.begin_operation(
                    db,
                    resource_scope(
                        tenant_id=str(credential.tenant_id),
                        account_id=str(credential.account_id),
                        authorization_id="admitted-turn",
                    ),
                    key="turn-1:cancel:0",
                    request_digest="cancel",
                    operation_id="stop",
                    now=clock.now(),
                    slot=lease.slot,
                )
            elif change == "revoke":
                await revoke_mcp_token(db, jti=credential.jti, now=clock.now())
            else:
                await turn_origins.revoke_origin_read_stamp(
                    db,
                    origin_id=origin.id,
                    expected_binding=(credential.grant, lease.holder, lease.fence),
                    hosted=True,
                )
        async with clock.sessions.begin() as db:
            with pytest.raises(door_execution.ExecutionRefused):
                await door_execution.lock_hosted_run(db, credential=credential, pin=pin)


async def test_stop_committed_between_scope_and_hosted_stamp_is_seen(
    hosted_fire: FireFixture,
) -> None:
    async with hosted_fire() as (clock, credential, origin, _binding, lease):  # noqa: SIM117
        async with clock.sessions.begin() as first:
            pin = await door_execution.identify_hosted_run(first, credential=credential)
            await door_execution.lock_hosted_run(first, credential=credential, pin=pin)
            async with clock.sessions.begin() as stopping:
                await turn_origins.revoke_origin_read_stamp(
                    stopping,
                    origin_id=origin.id,
                    expected_binding=(credential.grant, lease.holder, lease.fence),
                    hosted=True,
                )
            execution = cast(
                PreparedPrivateExecution, SimpleNamespace(pin=pin, credential=credential)
            )
            with pytest.raises(door_execution.ExecutionRefused):
                await HOSTED_PRIVATE_EXECUTION.stamp(first, execution=execution, locked_lease=lease)


async def test_hosted_lock_returns_a_lease_renewed_after_identification(
    hosted_fire: FireFixture,
) -> None:
    async with hosted_fire() as (clock, credential, origin, _binding, original):
        async with clock.sessions.begin() as db:
            pin = await door_execution.identify_hosted_run(db, credential=credential)
        await clock.set(NOW + timedelta(seconds=80))
        async with clock.sessions.begin() as db:
            renewed = await mux_state.renew_lease(db, original, clock=clock.read, ttl=TTL)
        assert renewed.expires_at > original.expires_at
        assert original.expires_at - door_execution.LEASE_MARGIN < clock.now()
        assert renewed.expires_at - door_execution.LEASE_MARGIN > clock.now()
        execution = cast(
            PreparedPrivateExecution,
            SimpleNamespace(pin=pin, credential=credential, deadline=None),
        )
        async with clock.sessions.begin() as db:
            locked = await HOSTED_PRIVATE_EXECUTION.lock(db, execution=execution)
            assert locked == renewed
            stamped = await HOSTED_PRIVATE_EXECUTION.stamp(
                db, execution=execution, locked_lease=locked
            )
            assert stamped.id == origin.id
            assert (stamped.lease_holder, stamped.lease_fence) == (
                renewed.holder,
                renewed.fence,
            )
