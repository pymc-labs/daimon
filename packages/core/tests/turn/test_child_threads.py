"""Copies and subagents Claude runs inside the session, through the real driver.

The recorded turns (`fixtures/ma_subagents`) run on the shared Managed Agents stand-in.
"""

from __future__ import annotations

import asyncio
import copy
import uuid
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pytest
from daimon.core._models import UsageEvent
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt, asked_by_line
from daimon.core.defaults.metadata import MA_METADATA_KEY_TENANT
from daimon.core.stores.session_settle_state import list_settle_requests
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import interactive_decider
from daimon.core.turn.outcomes import (
    SideCost,
    TurnObservation,
    current_outcome,
    note_threads,
)
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.status_lines import format_helper_lines, turn_helpers
from daimon.core.turn.termination import TerminationReason
from daimon.core.usage_sweep import sweep_headless_usage
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import RecordingLifecycle, run_prepared, run_turn_on_leg
from mux.testing.drivers.anthropic.ma import sse_response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..child_thread_support import (
    CHILD_MODEL,
    FANOUT,
    FIRST,
    LEAD_MODEL,
    SECOND,
    FanoutMA,
    coordinator_session,
    recorded,
    session_events,
)
from .test_run_prepared_turn import _admission, _prepared_turn

CHILD = "subagents-spike-helper"
LEAD = "subagents-spike-lead"
STOPPED = ("sthr_017g2KfAxQtSCNGSDagBx4gy", "sthr_01T9pEM5jhdoegEktSpsxKiW")


@pytest.fixture
def observation() -> Iterator[TurnObservation]:
    """A turn's observation, as the adapters open one around `run_prepared_turn`."""
    observed = TurnObservation(async_sessionmaker(), uuid.uuid4(), "discord")
    token = current_outcome.set(observed)
    yield observed
    current_outcome.reset(token)


def _lines(observation: TurnObservation) -> dict[str, tuple[str, str]]:
    assert all(line.title is None for line in observation.workers.values()), (
        "a message's text never goes on a card"
    )
    return {tid: (line.name, line.status) for tid, line in observation.workers.items()}


def _at(events: list[dict[str, Any]], kind: str, thread_id: str) -> int:
    return next(
        i
        for i, e in enumerate(events)
        if e["type"] == kind and e.get("session_thread_id") == thread_id
    )


async def test_a_fan_out_ends_with_its_last_child_and_shows_lines_and_cost(
    observation: TurnObservation,
) -> None:
    """The lead goes idle early, while both children still work."""
    ma = FanoutMA()
    ma.state.stream_scripts[FANOUT] = [sse_response(recorded("fanout"))]
    costs: list[dict[str, SideCost]] = []

    class Costs(RecordingLifecycle):
        async def on_render(self, state: TurnState) -> None:
            await super().on_render(state)
            costs.append(dict(observation.side_costs))

    lifecycle = Costs()
    final = await run_turn_on_leg(anthropic=ma.client, session_id=FANOUT, lifecycle=lifecycle)

    texts = [b.text for b in final.content if isinstance(b, TextBlock)]
    assert texts[-1].startswith("Both helpers finished"), "the lead's last answer is the reply"
    assert _lines(observation) == {FIRST: (CHILD, "done"), SECOND: (CHILD, "done")}, (
        "one line per child, under its agent's name"
    )
    shown = costs[-1]
    assert set(shown) == {FIRST, SECOND}, "each child's cost is there"
    assert all(cost.usd is not None and len(cost.refs) == 3 for cost in shown.values()), (
        "the last render has what each child's three calls cost"
    )


@pytest.mark.parametrize("cut", [12, 18, 30, 36])
def test_live_replayed_and_overlapping_events_leave_the_same_lines(
    cut: int, observation: TurnObservation
) -> None:
    events = session_events(recorded("fanout"))
    note_threads(events[:cut])
    note_threads(events[: cut + 2])  # a reconnect's replay: what was seen, and a little more
    note_threads(events[cut:])  # the stream opened after it, which overlaps

    assert _lines(observation) == {FIRST: (CHILD, "done"), SECOND: (CHILD, "done")}, (
        "the same events leave the same lines, however they arrived"
    )


@pytest.mark.parametrize("through", ["listed", "acknowledged"])
def test_an_interrupted_fan_out_shows_its_children_stopped(
    through: str, observation: TurnObservation
) -> None:
    events = recorded("interrupt")
    if through == "acknowledged":
        # The driver stops reading once it sends the interrupt, and learns it took effect.
        events = events[: _at(events, "session.thread_status_idle", STOPPED[0])]
        note_threads(session_events(events))
        assert {s for _, s in _lines(observation).values()} == {"running"}, "both still work"
        note_threads((), stopped=True)
    else:
        note_threads(session_events(events))

    assert _lines(observation) == dict.fromkeys(STOPPED, (CHILD, "stopped")), (
        "cut short, not done: neither sent its report"
    )


def test_a_copy_an_error_and_a_later_turn(observation: TurnObservation) -> None:
    """Synthetic changes to the recorded turn: FIRST runs the lead's own agent, SECOND ends
    with an error."""
    events = copy.deepcopy(recorded("fanout"))
    for event in events:
        if event.get("session_thread_id") == FIRST and "agent_name" in event:
            event["agent_name"] = LEAD
        if event.get("to_session_thread_id") == FIRST:
            event["to_agent_name"] = LEAD
    end = events[_at(events, "session.thread_status_idle", SECOND)]
    end["stop_reason"] = {"type": "retries_exhausted"}
    note_threads(session_events(events))
    assert _lines(observation) == {FIRST: ("Copy", "done"), SECOND: (CHILD, "failed")}, (
        "the session's own agent is a Copy; an error is a failure"
    )

    # The next turn, a day later, gives FIRST more work and leaves SECOND alone.
    later = TurnObservation(async_sessionmaker(), uuid.uuid4(), "discord")
    current_outcome.set(later)
    more = [
        {**e, "processed_at": e["processed_at"].replace("2026-10-31", "2026-11-01")}
        for e in events
        if e["type"] in ("agent.thread_message_sent", "session.thread_status_running")
        and SECOND not in (e.get("to_session_thread_id"), e.get("session_thread_id"))
    ]
    note_threads(session_events(more))
    assert _lines(later) == {FIRST: ("Copy", "running")}, "only the child that works again"


@pytest.mark.parametrize(("finished", "second"), [(False, "failed"), (True, "done")])
def test_work_left_by_a_terminated_child_or_session_is_shown_failed(
    finished: bool, second: str, observation: TurnObservation
) -> None:
    """The recorded turn up to where SECOND goes idle. Then SECOND, and after it the session,
    is terminated: both events are synthetic, of documented types."""
    events = recorded("fanout")
    idle = _at(events, "session.thread_status_idle", SECOND)
    gone = {key: value for key, value in events[idle].items() if key != "stop_reason"}
    gone |= {"id": "sevt_gone", "type": "session.thread_status_terminated"}
    note_threads(session_events([*events[: idle + finished], gone]))
    assert _lines(observation) == {FIRST: (CHILD, "running"), SECOND: (CHILD, second)}

    over = {"id": "sevt_over", "type": "session.status_terminated"}
    note_threads(session_events([{**over, "processed_at": gone["processed_at"]}]))
    assert _lines(observation) == {FIRST: (CHILD, "failed"), SECOND: (CHILD, second)}


@pytest.mark.parametrize("allow", [True, False], ids=["approve", "deny"])
async def test_an_answer_reaches_the_child_that_asked(
    allow: bool, observation: TurnObservation
) -> None:
    """A child's ask is on the session's own stream (documented); the answer is routed by its
    `tool_use_id` alone. The events of the ask are synthetic."""
    ma = FanoutMA()
    events = recorded("fanout")
    pause_at = _at(events, "session.thread_status_idle", FIRST)
    when = events[pause_at]["processed_at"]
    ask = {
        "id": "sevt_ask",
        "type": "agent.mcp_tool_use",
        "name": "create_issue",
        "mcp_server_name": "linear",
        "input": {"title": "Bug"},
        "processed_at": when,
        "evaluated_permission": "ask",
        "session_thread_id": FIRST,
    }
    stop = {"type": "requires_action", "event_ids": ["sevt_ask"]}
    waits = {**events[pause_at], "id": "sevt_waits", "stop_reason": stop}
    paused = {
        "id": "sevt_paused",
        "type": "session.status_idle",
        "processed_at": when,
        "stop_reason": stop,
    }
    ma.state.events[FANOUT] = [*events[:pause_at], ask, waits, paused]
    ma.thread(FIRST)["status"] = "idle"
    ma.state.stream_scripts[FANOUT] = [
        sse_response([*events[:pause_at], ask, waits, paused, *events[pause_at:]])
    ]
    asked: list[ToolCall] = []
    while_waiting: list[dict[str, tuple[str, str]]] = []

    async def decide(call: ToolCall) -> ToolConfirmationResult:
        asked.append(call)
        while_waiting.append(_lines(observation))
        return ToolConfirmationResult(allow=allow, deny_message=None if allow else "Not now.")

    final = await run_turn_on_leg(
        anthropic=ma.client,
        session_id=FANOUT,
        tool_confirmation=PolicyApproval(decide=decide),
    )

    assert final.error is None, "the turn goes on after the answer"
    assert [call.tool_name for call in asked] == ["create_issue"], "the child's call is asked once"
    assert while_waiting[0][FIRST] == (CHILD, "running"), "waiting for an answer is not done"
    received = [
        (e["tool_use_id"], e["result"], e["deny_message"])
        for e in ma.state.thread_events[FIRST]
        if e["type"] == "user.tool_confirmation"
    ]
    assert received == [("sevt_ask", "allow", None) if allow else ("sevt_ask", "deny", "Not now.")]
    assert not any(e["type"] == "user.tool_confirmation" for e in ma.state.thread_events[SECOND]), (
        "the other child gets no answer"
    )


async def test_an_approval_card_names_the_copy_that_asked(observation: TurnObservation) -> None:
    """Both children run the lead's own agent here, so the card numbers their lines. Each asks
    for a write, and then the lead does; the events of the asks are synthetic."""
    events = [
        {**event, "agent_name": LEAD} if "agent_name" in event else event
        for event in recorded("fanout")
        if event["type"] != "agent.thread_message_sent"
    ]
    start = _at(events, "session.thread_status_idle", FIRST)
    when = events[start]["processed_at"]
    asks = [
        {
            "id": f"sevt_{who}",
            "type": "agent.mcp_tool_use",
            "name": "create_issue",
            "mcp_server_name": "linear",
            "input": {"title": who},
            "processed_at": when,
            "evaluated_permission": "ask",
            "session_thread_id": thread_id,
        }
        for who, thread_id in (("first", FIRST), ("second", SECOND), ("lead", None))
    ]
    paused = {
        "id": "sevt_paused",
        "type": "session.status_idle",
        "processed_at": when,
        "stop_reason": {"type": "requires_action", "event_ids": [ask["id"] for ask in asks]},
    }
    ma = FanoutMA()
    ma.state.events[FANOUT] = [*events[:start], *asks, paused]
    ma.state.stream_scripts[FANOUT] = [
        sse_response([*events[:start], *asks, paused, *events[start:]])
    ]
    asked: list[str | None] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(asked_by_line(prompt.asked_by))
        return "approved"

    await run_turn_on_leg(
        anthropic=ma.client,
        session_id=FANOUT,
        tool_confirmation=PolicyApproval(
            decide=interactive_decider(
                ToolSafetyPolicy(enabled=True), requester_platform_user_id="U1", confirm=confirm
            )
        ),
    )

    assert format_helper_lines(turn_helpers())[1].endswith("Copy 2")
    assert asked == ["Asked by a helper, Copy 1", "Asked by a helper, Copy 2", None], (
        "each copy as its own line says, the lead not at all"
    )


@pytest.mark.parametrize("while_reconnecting", [False, True], ids=["live", "reconnecting"])
async def test_stop_ends_the_children_too(
    while_reconnecting: bool, observation: TurnObservation
) -> None:
    ma = FanoutMA(coordinator_session(status="running"))
    events = recorded("fanout")
    working = events[: _at(events, "session.thread_status_running", SECOND) + 1]
    ma.state.events[FANOUT] = list(working)
    for thread_id in (FIRST, SECOND):
        ma.thread(thread_id)["status"] = "running"
    # The stream closes there; after the interrupt the session goes idle.
    ma.state.stream_scripts[FANOUT] = [sse_response(working), sse_response([events[-1]])]
    cancel = asyncio.Event()

    class Stop(RecordingLifecycle):
        async def on_sse_event(self, event: Any) -> None:
            await super().on_sse_event(event)
            if not while_reconnecting and event.id == working[-1]["id"]:
                cancel.set()

        async def on_reconnect(self, reason: Any) -> None:
            await super().on_reconnect(reason)
            cancel.set()

    final = await run_turn_on_leg(
        anthropic=ma.client, session_id=FANOUT, lifecycle=Stop(), cancel=cancel
    )

    assert final.termination == TerminationReason.INTERRUPTED, "a person's Stop, taken"
    sent = [e for _, batch in ma.state.sent_batches for e in batch if e["type"] == "user.interrupt"]
    assert [e["session_thread_id"] for e in sent] == [None], "one, for the whole session"
    assert {ma.thread(t)["status"] for t in (FIRST, SECOND)} == {"idle"}, "both children ended"
    assert _lines(observation) == dict.fromkeys((FIRST, SECOND), (CHILD, "stopped")), (
        "the card says so"
    )


async def test_a_turn_whose_settle_failed_leaves_its_children_to_the_sweep(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The session may have no next turn to settle it."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-1",
        ma_session_id=FANOUT,
    )
    await db_session.commit()
    ma = FanoutMA(coordinator_session(metadata={MA_METADATA_KEY_TENANT: str(tenant.id)}))
    ma.state.stream_scripts[FANOUT] = [sse_response(recorded("fanout"))]
    ma.fail = lambda path: path.endswith("/threads")
    deps = plain_turn_deps(ma.client, db_session_factory)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id, model=LEAD_MODEL),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id=FANOUT,
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-1")

    assert outcome.state.error is None, "a failed settle never fails the turn"
    models = select(UsageEvent.model)
    async with db_session_factory() as s:
        assert sorted((await s.execute(models)).scalars()) == [LEAD_MODEL] * 6, (
            "the stream billed the lead; the threads could not be read"
        )
        assert await list_settle_requests(s, limit=5) == [FANOUT], "so the sweep is asked"

    ma.fail = lambda path: False
    debited = await sweep_headless_usage(ma.client, db_session_factory, markup=Decimal(1))

    assert debited == 6, "the children's calls, and the lead's not again"
    async with db_session_factory() as s:
        assert sorted((await s.execute(models)).scalars()) == [CHILD_MODEL] * 6 + [LEAD_MODEL] * 6
        assert await list_settle_requests(s, limit=5) == [], "and the request is done"
