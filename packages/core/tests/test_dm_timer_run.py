"""`run_dm_timer`: a due DM timer runs as a fresh private turn of its owner, or is refused."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.core import direct_messages
from daimon.core.authz import AgentRef, Place, Surface, build_subject
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT, MA_METADATA_KEY_TENANT
from daimon.core.direct_messages import (
    DirectMessageAccessRevoked,
    owner_dm_turn,
    run_dm_routine,
    run_dm_timer,
    run_dm_watch,
)
from daimon.core.scope import ResolvedConfig
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import ContinuationReason, TenantRow
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.turn.admission import Admission, AdmissionGrant, DmSource
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.prepare import PreparedTurn, bind_recorder
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import deps_for, read_running_origin
from daimon.testing.turn_router import build_turn_router
from mux.profiles.gemini import INLINE_REUSE_ID
from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

OWNER = "555"


async def seed(factory, *, reason: ContinuationReason = "timer", dm: bool = True):
    async with factory.begin() as session:
        tenant = await make_tenant(session, workspace_id="700000202")
        account = await make_account(session, tenant=tenant)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=dm)
    request = ContinuationRequest(
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="dm",
        thread_id=f"dm:{uuid.uuid4()}",
        requester_account_id=account.id,
        requester_external_user_id=OWNER,
        target_ma_agent_id="ag_target",
        target_name="target-agent",
        requested_work="drink water",
        reason=reason,
        idempotency_key=uuid.uuid4(),
    )
    await enqueue_wake(factory, request, available_at=datetime.now(UTC) - timedelta(seconds=1))
    async with factory() as session:
        row = await get_continuation(session, idempotency_key=request.idempotency_key)
    assert row is not None
    return tenant, account, row


def admission_for(tenant: TenantRow, account_id: uuid.UUID, agent_id: str) -> Admission:
    return Admission(
        account_id=account_id,
        agent=ma_agent(id=agent_id, name="target-agent", tenant_id=tenant.id),
        environment=ma_environment(id="env_1", name="default", tenant_id=tenant.id),
        config=ResolvedConfig(agent_name="target-agent", environment_name="default"),
        grant=AdmissionGrant(
            tenant_id=tenant.id,
            subject=build_subject(is_admin=False, platform_user_id=OWNER, verified_membership=True),
            surface=Surface.DM,
            turn_place=Place(),
            agent=AgentRef.of("target-agent"),
            run_place=Place(),
            channel_id="dm",
            thread_id="dm",
            is_dm=True,
            cold_dm=True,
        ),
    )


def patch_world(monkeypatch, admission: Admission):
    admit = AsyncMock(return_value=admission)
    bind = AsyncMock(return_value=SimpleNamespace(admission=admission, backend=None))
    turn = SimpleNamespace(content=[])
    run = AsyncMock(return_value=SimpleNamespace(text="done", session_id="sesn_dm", state=turn))
    monkeypatch.setattr(direct_messages, "admit", admit)
    monkeypatch.setattr(direct_messages, "bind_session", bind)
    monkeypatch.setattr(direct_messages, "_run_admitted_dm_turn", run)
    return admit, bind, run


async def test_a_timer_runs_in_a_fresh_private_scope_with_its_prompt(
    db_session_factory: async_sessionmaker, monkeypatch
):
    tenant, account, row = await seed(db_session_factory)
    admit, _bind, run = patch_world(monkeypatch, admission_for(tenant, account.id, "ag_target"))

    reply = await run_dm_timer(deps_for(None, db_session_factory), row, prompt="seed text")

    assert (reply.text, reply.session_id, reply.producing_agent_id) == (
        "done",
        "sesn_dm",
        "ag_target",
    )
    assert reply.state is run.return_value.state, "its tool calls, for what it reported"
    scope = admit.await_args.kwargs["channel_id"]
    assert scope.startswith("dm:") and scope != row.thread_id, "a new scope, no history"
    assert admit.await_args.kwargs["dm_agent_name"] == "target-agent"
    kwargs = run.await_args.kwargs
    assert kwargs["prompt"] == "seed text" and kwargs["watch_row"] is None


@pytest.mark.parametrize("profile", [INLINE_REUSE_ID, SELFHOSTED_LOOP.profile_id])
async def test_a_dm_timer_runs_on_another_provider_as_its_owners_private_turn(
    db_session_factory: async_sessionmaker, monkeypatch, profile: str
):
    """A timer of a Gemini or self-hosted agent takes the DM routine's provider path."""
    tenant, account, row = await seed(db_session_factory)
    revision = SimpleNamespace(profile=profile, backend=profile.split(".")[0])
    admission = replace(
        admission_for(tenant, account.id, "ag_target"),
        backend_revision=revision,  # pyright: ignore[reportArgumentType]
        backend_revision_origin="agent",
    )
    _admit, bind, run = patch_world(monkeypatch, admission)
    bind.return_value = SimpleNamespace(admission=admission, backend=object())
    run.return_value = SimpleNamespace(text="done", session_id="sesn_dm", outputs=None, state=None)

    reply = await run_dm_timer(deps_for(None, db_session_factory), row, prompt="seed text")

    assert reply.text == "done" and not reply.on_managed_agents, reply
    assert bind.await_args.args[1].routine_sandbox_tools is False, "no built-ins without opt-in"


async def test_a_timer_whose_agent_changed_does_not_run(
    db_session_factory: async_sessionmaker, monkeypatch
):
    tenant, account, row = await seed(db_session_factory)
    _admit, _bind, run = patch_world(monkeypatch, admission_for(tenant, account.id, "ag_other"))

    with pytest.raises(DirectMessageAccessRevoked, match="agent changed") as caught:
        await run_dm_timer(deps_for(None, db_session_factory), row, prompt="seed text")

    assert caught.value.reason == "invoker_not_allowed"
    run.assert_not_awaited()


async def test_a_timer_refuses_a_row_that_is_not_a_timer(
    db_session_factory: async_sessionmaker, monkeypatch
):
    tenant, account, row = await seed(db_session_factory, reason="watch_report")
    admit, _bind, _run = patch_world(monkeypatch, admission_for(tenant, account.id, "ag_target"))

    with pytest.raises(DirectMessageAccessRevoked, match="Not a timer"):
        await run_dm_timer(deps_for(None, db_session_factory), row, prompt="x")

    admit.assert_not_awaited()


async def test_a_timer_does_not_run_when_dms_are_off(
    db_session_factory: async_sessionmaker, monkeypatch
):
    tenant, account, row = await seed(db_session_factory, dm=False)
    admit, _bind, _run = patch_world(monkeypatch, admission_for(tenant, account.id, "ag_target"))

    with pytest.raises(DirectMessageAccessRevoked) as caught:
        await run_dm_timer(deps_for(None, db_session_factory), row, prompt="x")

    assert caught.value.reason == "dm_disabled"
    admit.assert_not_awaited()


async def test_a_timer_waits_while_its_owner_has_a_dm_turn_running(
    db_session_factory: async_sessionmaker, monkeypatch
):
    tenant, account, row = await seed(db_session_factory)
    patch_world(monkeypatch, admission_for(tenant, account.id, "ag_target"))
    deps = deps_for(None, db_session_factory)

    async with owner_dm_turn(deps, platform="discord", owner=OWNER, wait=True):
        with pytest.raises(SessionBusyError):
            await run_dm_timer(deps, row, prompt="x")


@pytest.mark.parametrize(
    ("entry", "expected_origin", "answer", "expected_text"),
    [
        ("routine", (True, None, None, None), "", ""),
        (
            "routine",
            (True, None, None, None),
            "[report](/workspace/outputs/report.txt)",
            "[report](/workspace/outputs/report.txt)",
        ),
        ("watch", (False, None, None, None), "", "The reply finished without text."),
    ],
)
async def test_only_the_owner_dm_routine_fire_is_given_own_dm_reach(
    db_session_factory: async_sessionmaker,
    monkeypatch,
    entry: str,
    expected_origin,
    answer,
    expected_text,
):
    """Watches and timers share the routine's DM path but never reach a limited room, and
    only a routine's run may end with no text (its outbox then posts nothing)."""
    tenant, account, row = await seed(
        db_session_factory, reason="watch_report" if entry == "watch" else "timer"
    )
    admission = admission_for(tenant, account.id, "ag_target")
    make_origin = direct_messages._run_admitted_dm_turn
    patch_world(monkeypatch, admission)
    monkeypatch.setattr(direct_messages, "_run_admitted_dm_turn", make_origin)
    monkeypatch.setattr(
        direct_messages,
        "bind_session",
        AsyncMock(
            return_value=SimpleNamespace(admission=admission, backend=None, ma_session_id="sesn")
        ),
    )
    observed = []

    async def finish(*_args, **_kwargs):
        row = await read_running_origin(db_session_factory, tenant.id, "discord")
        async with db_session_factory() as evidence_db:
            assert (
                await evidence_db.scalar(
                    text(
                        "SELECT direct_mention_user_id IS NULL AND door_release_evidence IS NULL "
                        "FROM turn_origins WHERE id = :id"
                    ),
                    {"id": row.id},
                )
                is True
            )
        observed.append(
            (
                row.own_dm_reach,
                row.direct_mention_message_id,
                row.lease_holder,
                row.door_release_revision,
            )
        )
        return RunOutcome(
            state=TurnState(
                termination=TerminationReason.COMPLETED,
                content=[TextBlock(kind="text", text=answer)] if answer else [],
            ),
            ma_session_id="sesn",
            mapping_id=None,
            recovered=False,
        )

    monkeypatch.setattr(direct_messages, "run_prepared_turn", finish)
    monkeypatch.setattr(
        "daimon.core.stores.watches.record_delivery_session", AsyncMock(return_value=True)
    )
    deps = deps_for(None, db_session_factory)
    source = DmSource(channel_id="4241", thread_id="4242")

    if entry == "routine":
        reply = await run_dm_routine(
            deps,
            tenant_id=tenant.id,
            owner_user_id=OWNER,
            agent_name="target-agent",
            prompt="p",
            source=None,
            budget_channel_id=None,
            requester_org=RequesterOrg.HOST,
        )
    else:
        reply = await run_dm_watch(
            deps, row, owner_user_id=OWNER, prompt="p", source=source, budget_channel_id="4241"
        )

    assert observed == [expected_origin], "watch and timer origins cannot borrow routine reach"
    assert reply.text == expected_text, "the owner routine gives the outbox its original answer"


async def test_a_dm_timer_has_no_read_evidence_during_provider_execution(
    db_committing_engine, db_clean, monkeypatch
):
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, account, row = await seed(sessions)
    admission = admission_for(tenant, account.id, "ag_target")
    router = build_turn_router(
        str(tenant.id), session_id="sesn", agent_text="", usage_event_id=None
    )
    router.add_session(
        ma_session(
            id="sesn",
            agent=admission.agent,
            metadata={
                MA_METADATA_KEY_TENANT: str(tenant.id),
                MA_METADATA_KEY_ACCOUNT: str(account.id),
            },
        )
    )
    observed = []

    async def provider(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/events"):
            origin = await read_running_origin(sessions, tenant.id, "discord")
            async with sessions() as evidence_db:
                assert (
                    await evidence_db.scalar(
                        text(
                            "SELECT direct_mention_user_id IS NULL AND door_release_evidence IS NULL "
                            "FROM turn_origins WHERE id = :id"
                        ),
                        {"id": origin.id},
                    )
                    is True
                )
            observed.append(
                (
                    origin.own_dm_reach,
                    origin.direct_mention_message_id,
                    origin.lease_holder,
                    origin.lease_fence,
                    origin.door_release_revision,
                )
            )
        return router.dispatch(request)

    async with build_fake_anthropic(provider) as client:
        deps = deps_for(client, sessions)
        prepared = PreparedTurn(
            admission=admission,
            ma_session_id="sesn",
            mapping_id=None,
            watermark=None,
            reused=False,
            session_account_id=account.id,
            _record=bind_recorder(
                deps,
                tenant_id=tenant.id,
                external_user_id=OWNER,
                ma_session_id="sesn",
                model_id=admission.agent.model.id,
            ),
        )
        monkeypatch.setattr(direct_messages, "admit", AsyncMock(return_value=admission))
        monkeypatch.setattr(direct_messages, "bind_session", AsyncMock(return_value=prepared))
        reply = await run_dm_timer(deps, row, prompt="p")

    assert observed == [(False, None, None, None, None)], "a timer runs without read evidence"
    assert reply.text == "The reply finished without text."


@pytest.mark.parametrize("signs", [True, False])
async def test_a_dm_watch_report_opens_its_owners_dm_before_its_turn_only_when_a_server_signs(
    db_session_factory: async_sessionmaker, monkeypatch, signs: bool
):
    """With an opener (a server signs DM watch reports), the owner's DM is opened after
    admission and bound into the turn, with no routine; without one, nothing is opened."""
    tenant, account, row = await seed(db_session_factory, reason="watch_report")
    admission = admission_for(tenant, account.id, "ag_target")
    patch_world(monkeypatch, admission)

    async def reauthorize(_deps: object, admitted: Admission) -> Admission:
        return admitted

    monkeypatch.setattr(direct_messages, "reauthorize", reauthorize)
    bind = AsyncMock(
        return_value=SimpleNamespace(admission=admission, backend=None, ma_session_id="sesn")
    )
    monkeypatch.setattr(direct_messages, "bind_session", bind)
    monkeypatch.setattr(
        direct_messages, "_run_unattended_turn", AsyncMock(return_value=SimpleNamespace(text="x"))
    )
    monkeypatch.setattr(
        "daimon.core.stores.watches.record_delivery_session", AsyncMock(return_value=True)
    )
    opener = AsyncMock(return_value="555")
    await run_dm_watch(
        deps_for(None, db_session_factory), row, owner_user_id=OWNER, prompt="p", source=None,
        budget_channel_id=None, open_dm=opener if signs else None,
    )  # fmt: skip
    assert bind.await_args is not None
    bound: Admission = bind.await_args.args[1]
    relay = bound.dm_routine_relay
    if signs:
        opener.assert_awaited_once()
        assert relay is not None and (relay.channel, relay.routine_id) == ("555", None)
        binding = relay.binding("Agent", session_key=uuid.uuid4(), grant="g")
        assert (binding.dm_channel, binding.routine_id, binding.execution) == ("555", None, None)
    else:
        assert relay is None


@pytest.mark.parametrize(
    ("profile", "backend", "runs"),
    [("selfhosted.loop", "selfhosted", True), (INLINE_REUSE_ID, "gemini", False)],
)
async def test_a_dm_watch_report_runs_on_a_self_hosted_harness_not_on_gemini(
    db_session_factory: async_sessionmaker, monkeypatch, profile: str, backend: str, runs: bool
):
    """A self-hosted report takes the read-only turn its host gates (`run_prepared_turn`);
    an OpenAI or Gemini one is refused."""
    tenant, account, row = await seed(db_session_factory, reason="watch_report")
    admission = replace(
        admission_for(tenant, account.id, "ag_target"),
        backend_revision=SimpleNamespace(profile=profile, backend=backend),  # pyright: ignore[reportArgumentType]
        backend_revision_origin="agent",
    )
    patch_world(monkeypatch, admission)
    bound = SimpleNamespace(admission=admission, backend=object(), ma_session_id="sesn")
    monkeypatch.setattr(direct_messages, "bind_session", AsyncMock(return_value=bound))
    unattended = AsyncMock(return_value=SimpleNamespace(text="report"))
    monkeypatch.setattr(direct_messages, "_run_unattended_turn", unattended)
    monkeypatch.setattr(
        "daimon.core.stores.watches.record_delivery_session", AsyncMock(return_value=True)
    )
    report = run_dm_watch(
        deps_for(None, db_session_factory), row, owner_user_id=OWNER, prompt="p", source=None,
        budget_channel_id=None,
    )  # fmt: skip
    if runs:
        assert (await report).text == "report"
        assert unattended.await_args.kwargs["watch_row"] is row
    else:
        with pytest.raises(DirectMessageAccessRevoked):
            await report
        unattended.assert_not_awaited()
