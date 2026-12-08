"""The turn through its ports: admission and the turn runner take each fake the
test hands them, and nothing is patched.

The admission and turn tests run on the test database with an HTTP fake for the
provider calls the turn still makes itself (agent and environment retrieval,
event history), as `test_chokepoint.py` does.
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from daimon.core.scope import ResolvedConfig
from daimon.core.spend_gate import AFTER_QUEUE_CHECKS, SpendRequest
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.turn_outcomes import list_for_tenant
from daimon.core.turn import ports, sdk_ports
from daimon.core.turn.admission import Admission, admit, require_current_spend
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.slots import holding, wait_for_slot
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_queue import TurnQueue
from daimon.testing.factories import make_ledger_entry, make_tenant, make_tenant_config
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn.fakes import (
    FakeConfigResolution,
    FakeSpendGate,
    PortFakes,
    deps_with_ports,
)
from daimon.testing.turn.sdk_fakes import FakeAgentResolution, FakeModelCall, FakeSessionCreation
from daimon.testing.turn_fakes import RecordingLifecycle, deps_for, run_prepared
from daimon.testing.turn_router import build_turn_router
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_NOW = datetime(2026, 12, 5, tzinfo=UTC)
_AGENT_ID = "ag_port"
_ENV_ID = "env_port"
_SESSION_ID = "sess_port"
_ANSWER = "The model-call fake's answer."


def _port_names() -> set[str]:
    """The `TurnDeps` fields whose type is one of the turn's port Protocols."""
    protocols = {
        name
        for module in (ports, sdk_ports)
        for name in module.__all__
        if isinstance(getattr(module, name), type)  # the classes they export are the ports
    }
    return {f.name for f in dataclasses.fields(TurnDeps) if f.type in protocols}


def test_every_port_is_always_on_the_bundle() -> None:
    names = _port_names()
    assert names == {f.name for f in dataclasses.fields(PortFakes)}, (
        "`PortFakes` must offer a fake for every port on `TurnDeps`, and nothing else"
    )
    deps = deps_for()  # a bundle built without naming any port
    assert all(getattr(deps, name) is not None for name in sorted(names))


async def test_the_spend_gate_port_on_turn_deps_is_what_the_turn_asks() -> None:
    gate = FakeSpendGate(block="balance_depleted")
    deps = dataclasses.replace(deps_for(), spend_gate=gate)
    with pytest.raises(AdmissionDenied) as denied:
        await require_current_spend(
            deps,
            tenant_id=uuid.uuid4(),
            platform="discord",
            external_user_id="user-1",
            budget_channel_id="channel-1",
            agent_id="agent-1",
            now=_NOW,
        )
    assert denied.value.reason == "balance_depleted"
    assert [_request_channel(call.kwargs["request"]) for call in gate.calls] == ["channel-1"]


async def test_admission_through_the_ports_runs_the_agent_and_environment_the_fakes_name(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # No config row and no list route: only the two fakes can name this agent.
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    config = FakeConfigResolution(ResolvedConfig(agent_name="planner", environment_name="sandbox"))
    resolution = _named_agent()
    router = MARouter()
    router.add_agent(ma_agent(id=_AGENT_ID, name="planner", tenant_id=tenant.id))
    router.add_environment(ma_environment(id=_ENV_ID, name="sandbox", tenant_id=tenant.id))
    deps = deps_with_ports(
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        fakes=PortFakes(config_resolution=config, agent_resolution=resolution),
    )

    admission = await _admit(deps, tenant)

    assert (admission.agent.id, admission.environment.id) == (_AGENT_ID, _ENV_ID)
    assert [call.kwargs["daimon_tag"] for call in resolution.agent_calls] == ["planner"]
    assert [call.kwargs["daimon_tag"] for call in resolution.environment_calls] == ["sandbox"]
    assert len(config.calls) == 1, "admission reads the config once, through its port"
    assert admission.started_by == "person", "a person's message starts the turn"
    fired = await _admit(deps, tenant, attended=False)
    assert fired.started_by == "routine", "a routine's run is no person's"


async def test_admission_is_refused_when_the_spend_gate_port_says_the_balance_is_spent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # The workspace has credit, so only the port can refuse the turn.
    tenant = await _workspace(db_session)
    gate = FakeSpendGate(block="balance_depleted")
    creation = FakeSessionCreation(ma_session(id=_SESSION_ID))
    model = FakeModelCall(_answered())
    router = build_turn_router(str(tenant.id), agent_id=_AGENT_ID, env_id=_ENV_ID)
    deps = deps_with_ports(
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        fakes=PortFakes(
            spend_gate=gate,
            agent_resolution=_named_agent(),
            session_creation=creation,
            model_call=model,
        ),
    )

    with pytest.raises(AdmissionDenied) as denied:
        await _take_turn(deps, tenant)

    assert denied.value.reason == "balance_depleted"
    assert len(gate.calls) == 1
    assert creation.calls == [], "a refused turn creates no session"
    assert model.calls == [], "a refused turn never reaches the model"


async def test_a_queued_turn_rechecks_spend_through_the_port(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # Admission passes; the recheck it leaves for the queued turn refuses it.
    tenant = await _workspace(db_session)
    gate = FakeSpendGate(block_in_new_session="balance_depleted")
    router = build_turn_router(str(tenant.id), agent_id=_AGENT_ID, env_id=_ENV_ID)
    deps = deps_with_ports(
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        fakes=PortFakes(spend_gate=gate, agent_resolution=_named_agent()),
    )
    queue = TurnQueue(
        platform="discord", global_cap=1, max_queued_per_tenant=5, max_queued=5, max_wait_s=60
    )
    running, queued = queue.admit(tenant.id, cap=10), queue.admit(tenant.id, cap=10)
    assert running is not None and queued is not None and queued.state == "queued"

    with holding(queued):
        await _admit(deps, tenant)
        assert gate.calls_in_new_session == [], "admission only registers the recheck"
        running.release()
        slot = await wait_for_slot(
            asyncio.Event(), sessionmaker=db_session_factory, tenant_id=tenant.id
        )

    assert slot == "balance_depleted", "the queued turn is refused by the port's recheck"
    assert len(gate.calls) == 1, "admission's own check asked the port's first method"
    assert [call.kwargs["checks"] for call in gate.calls_in_new_session] == [AFTER_QUEUE_CHECKS]
    assert gate.calls_in_new_session[0].args == (db_session_factory,)


async def test_a_turn_through_the_ports_posts_the_model_s_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _workspace(db_session)
    agent = ma_agent(id=_AGENT_ID, name="daimon", tenant_id=tenant.id)
    streams: list[str] = []
    router = build_turn_router(
        str(tenant.id), agent_id=_AGENT_ID, env_id=_ENV_ID, stream_hits=streams
    )
    creation = FakeSessionCreation(ma_session(id=_SESSION_ID, agent=agent, environment_id=_ENV_ID))
    deps = deps_with_ports(
        build_fake_anthropic(router.dispatch),
        db_session_factory,
        fakes=PortFakes(
            agent_resolution=_named_agent(),
            session_creation=creation,
            model_call=FakeModelCall(_answered()),
        ),
    )
    lifecycle = RecordingLifecycle()

    outcome = await _take_turn(deps, tenant, lifecycle=lifecycle)

    assert [_text(state) for state in lifecycle.terminal_success] == [_ANSWER]
    assert outcome.ma_session_id == _SESSION_ID, "the turn runs on the session the fake created"
    assert len(creation.calls) == 1
    assert streams == [], "the answer came from the model-call port, not the provider's stream"
    await drain_outcomes()
    async with db_session_factory() as session:
        rows = await list_for_tenant(session, tenant.id)
    assert [(row.session_id, row.agent_id, row.reason) for row in rows] == [
        (_SESSION_ID, _AGENT_ID, TerminationReason.COMPLETED)
    ]


def _named_agent() -> FakeAgentResolution:
    """Agent and environment resolution that names the ids the HTTP fake retrieves."""
    return FakeAgentResolution(agent_id=_AGENT_ID, environment_id=_ENV_ID)


async def _workspace(session: AsyncSession) -> TenantRow:
    """A workspace with an agent and an environment configured, and credit."""
    tenant = await make_tenant(session)
    await make_tenant_config(
        session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
    await session.commit()
    return tenant


async def _admit(deps: TurnDeps, tenant: TenantRow, *, attended: bool | None = None) -> Admission:
    """A person's chat message; `attended=False`: the same place admitted for a routine."""
    return await admit(
        deps,
        origin="chat" if attended is not False else "routine",
        attended=attended,
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform="discord",
        external_user_id="user-1",
        channel_id="chan-1",
        now=_NOW,
    )


async def _take_turn(
    deps: TurnDeps, tenant: TenantRow, *, lifecycle: RecordingLifecycle | None = None
) -> RunOutcome:
    """Admit, bind a session and run the turn, as a chat platform does."""
    admission = await _admit(deps, tenant)
    prepared = await bind_session(
        deps,
        admission,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="user-1",
        thread_id="thread-1",
        session_account_id=admission.account_id,
        reuse_existing=True,
    )
    return await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-1",
        lifecycle=lifecycle if lifecycle is not None else RecordingLifecycle(),
    )


def _answered() -> TurnState:
    return TurnState(
        content=[TextBlock(kind="text", text=_ANSWER)], termination=TerminationReason.COMPLETED
    )


def _text(state: TurnState) -> str:
    return "".join(block.text for block in state.content if isinstance(block, TextBlock))


def _request_channel(request: object) -> str | None:
    assert isinstance(request, SpendRequest)
    return request.channel_id
