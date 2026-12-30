"""Copies and subagents Claude runs inside a session are billed like the session itself.

The recorded fan-out: a lead with six model calls handed work to two child threads with
three each. The session's own event list has only the lead's six.
"""

from __future__ import annotations

import copy
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import anthropic
import pytest
from anthropic.types.beta.sessions import BetaManagedAgentsSpanModelRequestEndEvent
from daimon.core._models import SessionSettleState, TenantLedger, UsageEvent
from daimon.core.defaults.metadata import MA_METADATA_KEY_BILLING_EXEMPT, MA_METADATA_KEY_TENANT
from daimon.core.pricing import AGENT_WEB_SEARCH_USD, MODEL_PRICING, cost_of
from daimon.core.stores import session_settle_state
from daimon.core.tenant_balance import debit_amount
from daimon.core.turn.outcomes import (
    SideCost,
    TurnObservation,
    current_outcome,
    note_threads,
)
from daimon.core.turn.posture import UsageRecorder
from daimon.core.turn.prepare import bind_recorder
from daimon.core.usage_sweep import (
    note_child_costs,
    settle_backlog,
    settle_session,
    settle_stamped_session,
    sweep_headless_usage,
)
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import make_tenant
from daimon.testing.turn_fakes import LEG_SCOPE
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .child_thread_support import (
    CHILD_MODEL,
    FANOUT,
    FIRST,
    LEAD_MODEL,
    SECOND,
    FanoutMA,
    coordinator_session,
    model_calls,
    recorded,
    session_events,
    web_search,
)

MARKUP = Decimal("1.1")

MIDWAY = datetime(2026, 10, 31, 12, 34, 12, tzinfo=UTC)
"""Three of the children's six calls were made before this."""

type Sessionmaker = async_sessionmaker[AsyncSession]


def _recorder(sessionmaker: Sessionmaker, tenant_id: uuid.UUID, ma: FanoutMA) -> UsageRecorder:
    return bind_recorder(
        plain_turn_deps(ma.client, sessionmaker, markup=MARKUP),
        tenant_id=tenant_id,
        external_user_id="user-1",
        ma_session_id=FANOUT,
        model_id=LEAD_MODEL,
        channel_id="chan-1",
    )


def _debits(events: list[dict[str, Any]], model: str, markup: Decimal) -> dict[str, Decimal]:
    calls = [BetaManagedAgentsSpanModelRequestEndEvent.model_validate(e) for e in events]
    return {
        f"turn:{FANOUT}:{call.id}": -debit_amount(
            cost_of(call.model_usage, MODEL_PRICING[model]), markup=markup
        )
        for call in calls
    }


def _expected(ma: FanoutMA) -> dict[str, Decimal]:
    lead = _debits(model_calls(recorded("fanout")), LEAD_MODEL, MARKUP)
    for thread_id in (FIRST, SECOND):
        lead |= _debits(model_calls(ma.state.thread_events[thread_id]), CHILD_MODEL, MARKUP)
    return lead


async def _ledger(sessionmaker: Sessionmaker) -> dict[str, Decimal]:
    async with sessionmaker() as s:
        rows = (await s.execute(select(TenantLedger))).scalars()
        return {str(r.idempotency_key): r.delta_usd for r in rows}


async def test_a_fan_out_is_billed_once_at_each_threads_model(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    """The turn's own settle, the same again, then the sweep's of the stamped session."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    session = coordinator_session(metadata={MA_METADATA_KEY_TENANT: str(tenant.id)})
    ma = FanoutMA(session)
    record = _recorder(db_session_factory, tenant.id, ma)

    first = await settle_session(
        ma.client, db_session_factory, FANOUT, record=record, child_threads=True
    )

    assert await _ledger(db_session_factory) == _expected(ma), "each call at its thread's model"
    assert (first.debited, first.complete) == (12, True), "six by the lead, three by each child"
    async with db_session_factory() as s:
        usage = list((await s.execute(select(UsageEvent))).scalars())
    assert sorted(u.model for u in usage) == [CHILD_MODEL] * 6 + [LEAD_MODEL] * 6, (
        "usage rows name the model that ran"
    )
    assert {u.tenant_id for u in usage} == {tenant.id}, "all of it on the session's workspace"

    ma.requests.clear()
    again = await settle_session(
        ma.client, db_session_factory, FANOUT, record=record, child_threads=True
    )
    swept = await settle_stamped_session(ma.client, db_session_factory, session, markup=MARKUP)

    assert swept is not None and (again.debited, swept.debited) == (0, 0), "nothing twice"
    assert ma.thread_requests() == [("GET", ""), ("GET", "")], (
        "a billed child that did nothing since is not read again, nor archived"
    )


async def test_the_sweep_alone_bills_the_children_from_the_sessions_roster(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    session = coordinator_session(metadata={MA_METADATA_KEY_TENANT: str(tenant.id)})
    ma = FanoutMA(session)

    await settle_stamped_session(ma.client, db_session_factory, session, markup=MARKUP)

    assert await _ledger(db_session_factory) == _expected(ma), "lead and children are billed"


async def test_a_childs_web_search_is_billed_and_a_failed_one_is_not(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    ma = FanoutMA()
    ma.state.thread_events[FIRST] += web_search("evt_found") + web_search("evt_lost", failed=True)
    record = _recorder(db_session_factory, tenant.id, ma)

    await settle_session(ma.client, db_session_factory, FANOUT, record=record, child_threads=True)

    searched = {f"turn:{FANOUT}:evt_found": -AGENT_WEB_SEARCH_USD * MARKUP}
    assert await _ledger(db_session_factory) == _expected(ma) | searched


async def test_a_session_without_child_threads_makes_no_thread_call(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    session = coordinator_session(metadata={MA_METADATA_KEY_TENANT: str(tenant.id)})
    plain = session.model_copy(
        update={"agent": session.agent.model_copy(update={"multiagent": None})}
    )
    ma = FanoutMA(plain)

    await settle_session(
        ma.client, db_session_factory, FANOUT, record=_recorder(db_session_factory, tenant.id, ma)
    )
    await settle_stamped_session(ma.client, db_session_factory, plain, markup=MARKUP)

    assert ma.thread_requests() == [], "no roster and no thread event: no thread is asked for"


async def test_a_settle_that_failed_or_met_a_running_child_is_finished_by_the_next(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    ma = FanoutMA()
    record = _recorder(db_session_factory, tenant.id, ma)
    whole = _expected(ma)
    # SECOND (listed first, the longest unused) still runs: its last call is not made yet.
    events = ma.state.thread_events[SECOND]
    ma.state.thread_events[SECOND] = events[:-4]
    ma.thread(SECOND)["status"] = "running"
    ma.fail = lambda path: FIRST in path

    with pytest.raises(anthropic.APIStatusError):
        await settle_session(
            ma.client, db_session_factory, FANOUT, record=record, child_threads=True
        )
    assert len(await _ledger(db_session_factory)) == 8, "the lead's six and two of SECOND's"

    ma.fail = lambda path: False
    running = await settle_session(
        ma.client, db_session_factory, FANOUT, record=record, child_threads=True
    )
    assert (running.debited, running.complete) == (3, False), "FIRST's; SECOND may spend more"

    ma.state.thread_events[SECOND] = events
    ma.thread(SECOND)["status"] = "idle"
    last = await settle_session(
        ma.client, db_session_factory, FANOUT, record=record, child_threads=True
    )
    assert (last.debited, last.complete) == (1, True), "only the call made since"
    assert await _ledger(db_session_factory) == whole, "every call once, none lost"


async def test_what_ran_before_child_threads_were_billed_is_not_charged(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    tenant = await make_tenant(db_session)
    db_session.add(
        SessionSettleState(
            managed_session_id=session_settle_state.CHILD_THREADS_CUTOFF_ID,
            covered_through=MIDWAY,
        )
    )
    await db_session.commit()
    ma = FanoutMA()

    await settle_session(
        ma.client,
        db_session_factory,
        FANOUT,
        record=_recorder(db_session_factory, tenant.id, ma),
        child_threads=True,
    )

    lead = _debits(model_calls(recorded("fanout")), LEAD_MODEL, MARKUP)
    children = set(await _ledger(db_session_factory)) - set(lead)
    assert len(children) == 3, "each child's calls after the cutoff, none before it"


async def test_the_operators_backlog_settle_bills_the_children_up_to_its_cutoff(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    tenant = await make_tenant(db_session)
    db_session.add(
        SessionSettleState(
            managed_session_id=session_settle_state.BACKLOG_CUTOFF_ID, covered_through=MIDWAY
        )
    )
    await db_session.commit()
    session = coordinator_session(metadata={MA_METADATA_KEY_TENANT: str(tenant.id)})
    ma = FanoutMA(session)

    receipt = await settle_backlog(
        ma.client,
        db_session_factory,
        internal=frozenset({tenant.id}),
        markup=MARKUP,
        session_ids=[FANOUT],
        apply=True,
    )

    ledger = await _ledger(db_session_factory)
    lead = _debits(model_calls(recorded("fanout")), LEAD_MODEL, MARKUP)
    earlier = {
        f"turn:{FANOUT}:{e['id']}"
        for thread_id in (FIRST, SECOND)
        for e in model_calls(ma.state.thread_events[thread_id])
        if datetime.fromisoformat(e["processed_at"]) < MIDWAY
    }
    assert ledger.keys() - lead.keys() == earlier and len(earlier) == 3
    assert [t.debited_usd for t in receipt.tenants] == [-sum(ledger.values())], "all on the receipt"

    await settle_stamped_session(ma.client, db_session_factory, session, markup=MARKUP)

    assert await _ledger(db_session_factory) == _expected(ma), "later calls are ordinary billing"


@pytest.mark.parametrize("exempt", [False, True], ids=["billed", "exempt"])
async def test_room_is_kept_by_archiving_the_longest_unused_children(
    exempt: bool, db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    """25 child threads is the provider's limit, idle ones included."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    metadata = {MA_METADATA_KEY_TENANT: str(tenant.id)}
    if exempt:
        metadata[MA_METADATA_KEY_BILLING_EXEMPT] = "mcp-internal-caller"
    session = coordinator_session(metadata=metadata)
    ma = FanoutMA(session)
    lead, child, _ = ma.state.threads[FANOUT]
    used = datetime(2026, 10, 31, 13, tzinfo=UTC)
    children: list[dict[str, Any]] = []
    for n in range(18):
        at = (used + timedelta(minutes=n)).isoformat()
        children.append({**copy.deepcopy(child), "id": f"sthr_{n}", "updated_at": at})
        ma.state.thread_events[f"sthr_{n}"] = [
            {**e, "id": f"{e['id']}_{n}"} for e in ma.state.thread_events[FIRST]
        ]
    # The second longest unused waits for an answer, which counts as idle for the provider.
    ma.state.thread_events["sthr_1"] = [
        *ma.state.thread_events["sthr_1"][:-2],
        {
            "id": "evt_waits",
            "type": "session.thread_status_idle",
            "agent_name": child["agent"]["name"],
            "session_thread_id": "sthr_1",
            "processed_at": used.isoformat(),
            "stop_reason": {"type": "requires_action", "event_ids": ["evt_ask"]},
        },
    ]
    ma.state.threads[FANOUT] = [lead, *children]

    await settle_stamped_session(ma.client, db_session_factory, session, markup=MARKUP)

    archived = [t["id"] for t in ma.state.threads[FANOUT] if t["archived_at"] is not None]
    assert archived == ["sthr_0", "sthr_2"], "down to 15, never one that waits for an answer"
    billed = len(await _ledger(db_session_factory))
    assert billed == (0 if exempt else 6 + 18 * 3), "archived ones were billed first"


async def test_an_archived_sessions_settle_needs_no_room(
    db_session: AsyncSession, db_session_factory: Sessionmaker
) -> None:
    """An archived session is read-only, so the provider refuses to archive its threads."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    session = coordinator_session(metadata={MA_METADATA_KEY_TENANT: str(tenant.id)})
    ma = FanoutMA(session)
    lead, child, _ = ma.state.threads[FANOUT]
    ma.state.threads[FANOUT] = [
        lead,
        *({**copy.deepcopy(child), "id": f"sthr_{n}"} for n in range(18)),
    ]
    for n in range(18):
        ma.state.thread_events[f"sthr_{n}"] = [
            {**e, "id": f"{e['id']}_{n}"} for e in ma.state.thread_events[FIRST]
        ]
    await ma.client.beta.sessions.archive(FANOUT)
    turn = next(e["id"] for e in ma.state.events[FANOUT] if e["type"] == "user.message")
    async with db_session_factory() as s, s.begin():
        await session_settle_state.request_unfinished_settle(
            s, managed_session_id=FANOUT, turn_event_id=turn
        )

    await sweep_headless_usage(ma.client, db_session_factory, markup=MARKUP)

    assert len(await _ledger(db_session_factory)) == 6 + 18 * 3
    async with db_session_factory() as s:
        assert await session_settle_state.list_settle_requests(s, limit=5) == [], "settled for good"


async def test_the_turn_knows_what_its_children_cost_at_list_price(
    db_session_factory: Sessionmaker,
) -> None:
    ma = FanoutMA()
    observation = TurnObservation(db_session_factory, uuid.uuid4(), "discord")
    token = current_outcome.set(observation)
    try:
        note_threads(session_events(recorded("fanout")))
    finally:
        current_outcome.reset(token)
    # An earlier turn's call by the same child is not this turn's cost.
    earlier = {**model_calls(ma.state.thread_events[FIRST])[0], "id": "evt_earlier"}
    earlier["processed_at"] = "2026-10-31T12:00:00Z"
    ma.state.thread_events[FIRST].insert(0, earlier)
    ma.state.thread_events[FIRST] += web_search("evt_found")

    await note_child_costs(ma.client, FANOUT, observation, scope=LEG_SCOPE, budget_s=0)
    assert observation.side_costs == {FIRST: SideCost(None), SECOND: SideCost(None)}, (
        "a read that is too slow leaves the cost unknown"
    )

    ma.fail = lambda path: SECOND in path
    await note_child_costs(ma.client, FANOUT, observation, scope=LEG_SCOPE)

    calls = [e for e in model_calls(ma.state.thread_events[FIRST]) if e["id"] != "evt_earlier"]
    cost = AGENT_WEB_SEARCH_USD - sum(_debits(calls, CHILD_MODEL, Decimal(1)).values())
    ids = [*(e["id"] for e in calls), "evt_found"]
    refs = tuple({"session_id": FANOUT, "event_id": event_id} for event_id in ids)
    assert observation.side_costs == {FIRST: SideCost(cost, refs), SECOND: SideCost(None)}, (
        "one thread's failed read hides only its own cost"
    )

    ma.fail = lambda path: False
    ma.state.thread_events[SECOND] = ma.state.thread_events[SECOND][:-4]
    await note_child_costs(ma.client, FANOUT, observation, scope=LEG_SCOPE)
    assert observation.side_costs[SECOND] == SideCost(None), "one that still runs may spend more"
