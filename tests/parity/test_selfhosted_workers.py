"""Executable record of a self-hosted agent's workers, the copies of itself its reply runs.

The rule that an agent runs copies is the one OpenAI and Gemini agents share
(`is_self_roster`); a self-hosted harness runs them as workers of the reply,
`MAX_RUNNING` at once. A worker's requests bill to the reply, its approvals
show on the reply's card, and its calls are proved from the reply's record.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.mcp.middleware.harness_call import HarnessCall, harness_call
from daimon.adapters.mcp.tools import _conversation_calls
from daimon.core.helpers import asks_copies, copies_as_workers, runs_workers
from daimon.core.stores import mux_state
from daimon.core.turn.admission import Admission
from daimon.core.turn.hosted_codec import SELFHOSTED
from daimon.core.turn.selfhosted_state import call_key, decision_event
from mux.contracts.actions import UserToolConfirmation
from mux.contracts.events import Event, NativeProvenance
from mux.contracts.ids import ResourceRef
from mux.contracts.usage import UsageObservation
from mux.drivers.selfhosted import wire
from mux.drivers.selfhosted.normalize import normalize
from mux.drivers.selfhosted.usage import SelfHostedUsage

SESSION = ResourceRef(
    id="sh-session", kind="session", provider="selfhosted", tenant_id="t", account_scope_id="t"
)


@pytest.mark.parametrize(
    ("profile", "helpers", "workers"),
    [
        ("anthropic.managed_agents", False, False),
        ("openai.persistent_workspace", True, False),
        ("gemini.inline_reuse", True, False),
        ("selfhosted.loop", False, True),
    ],
)
def test_a_self_roster_runs_as_helpers_or_workers_by_provider(
    profile: str, helpers: bool, workers: bool
) -> None:
    def admission(roster: object) -> Admission:
        agent = SimpleNamespace(id="lead", multiagent=roster)
        revision = SimpleNamespace(profile=profile)
        return cast(Admission, SimpleNamespace(backend_revision=revision, agent=agent))

    copies = admission(SimpleNamespace(agents=[{"type": "self"}]))
    assert (asks_copies(copies), copies_as_workers(copies)) == (helpers, workers)
    assert not copies_as_workers(admission(None)), "off unless the agent's settings say so"


@pytest.mark.parametrize(
    ("grant", "runs"),
    [
        (SimpleNamespace(human_invocation=True, asked_by=None), True),
        (SimpleNamespace(human_invocation=False, asked_by=None), False),
        (SimpleNamespace(human_invocation=True, asked_by="lead"), False),
        (None, False),
    ],
    ids=["a-persons-reply", "a-wake", "a-helpers-turn", "no-grant"],
)
def test_workers_run_only_where_helpers_would_serve(grant: object, runs: bool) -> None:
    """Copies serve only a reply a person asked for: no routine, watch or helper's turn."""
    agent = SimpleNamespace(id="lead", multiagent=SimpleNamespace(agents=[{"type": "self"}]))
    revision = SimpleNamespace(profile="selfhosted.loop")
    admitted = SimpleNamespace(backend_revision=revision, agent=agent, grant=grant, request=None)
    assert runs_workers(cast(Admission, admitted)) is runs


async def test_a_workers_requests_count_with_the_replys_own() -> None:
    def request(index: int, thread_id: str | None) -> UsageObservation:
        return UsageObservation.model_validate(
            {
                "id": f"selfhosted:request:{index}",
                "revision": 1,
                "session": SESSION,
                "turn_id": "turn",
                "thread_id": thread_id,
                "model": {"provider": "selfhosted", "id": "m"},
                "grain": "model_request",
                "basis": "increment",
                "input_tokens": 1,
                "output_tokens": 1,
                "completeness": "measured",
                "observed_at": datetime.now(UTC),
            }
        )

    values = (request(1, None), request(2, "w1"))
    events = SimpleNamespace(replay=AsyncMock(), observations=lambda _session: values)
    usage = SelfHostedUsage(cast(Any, events))
    assert await usage.reconcile_turn(cast(Any, None), SESSION, "turn") == values


def _use(call_id: str, thread_id: str | None) -> Event:
    return Event(
        id="use-" + (thread_id or "main"),
        session_id=SESSION.id,
        thread_id=thread_id,
        sequence=0,
        type="agent.tool_use",
        observed_at=datetime.now(UTC),
        authority="record",
        payload={
            "call_id": call_id,
            "tool_name": f"{_conversation_calls.DAIMON_SERVER_NAME}/compute_launch_session",
            "input": {"template": "mmm"},
            "executor": "mcp",
        },
        native=NativeProvenance(provider="selfhosted", api_revision="harness"),
    )


async def _record(
    monkeypatch: pytest.MonkeyPatch, journal: list[Event], key: str
) -> list[tuple[str, bool]]:
    """The calls on record for a request that names the harness call ``key``."""
    binding = SimpleNamespace(
        provider="selfhosted",
        native_refs={"session": SESSION.id, "agent": "agent"},
        thread=SimpleNamespace(channel=None),
        config_revision=1,
    )
    monkeypatch.setattr(mux_state, "config_agent_id", AsyncMock(return_value=None))
    monkeypatch.setattr(mux_state, "running_turn_start", AsyncMock(return_value=-1))

    async def read_events(db: object, session_id: str, *, after: int = -1) -> list[Event]:
        return [e.model_copy(update={"sequence": i}) for i, e in enumerate(journal) if i > after]

    monkeypatch.setattr(mux_state, "get_binding", AsyncMock(return_value=binding))
    monkeypatch.setattr(mux_state, "read_events", read_events)

    @asynccontextmanager
    async def db():
        yield None

    auth: Any = SimpleNamespace(
        tenant_id="t", account_id="a", slack_turn_context_id=None, anthropic_disabled=True
    )
    origin: Any = SimpleNamespace(
        platform="discord",
        parent_channel_id="c",
        session_thread_id="th",
        responder_ma_agent_id="agent",
    )
    runtime: Any = SimpleNamespace(session_factory=db)
    token = harness_call.set(HarnessCall(key, "compute_launch_session", {"template": "mmm"}))
    try:
        record = await _conversation_calls.journal_calls(runtime, auth, origin)
    finally:
        harness_call.reset(token)
    assert record is not None
    return [(c.id, c.approved) for c in record.calls]


def _approval(call_id: str, thread_id: str | None) -> Event:
    allow = UserToolConfirmation(action_id="act-w", decision="allow")
    return decision_event(SESSION, call_id, allow, cursor=None, on_card=True, thread_id=thread_id)


async def test_a_workers_call_is_proved_by_the_replys_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The worker's approval proves its own call, never the reply's call of the same id."""
    journal = [_use("call-1", None), _use("call-1", "w1"), _approval("call-1", "w1")]
    assert await _record(monkeypatch, journal, "call-1") == [("call-1", False)]
    assert await _record(monkeypatch, journal, "w1/call-1") == [("w1/call-1", True)]


async def test_a_replys_call_never_shares_a_name_with_a_workers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reply's call `w1/call-1` and worker w1's `call-1` get two keys, cards and records."""

    def wire_use(call_id: str, thread_id: str | None) -> Event:
        data = {"call_id": call_id, "name": "write", "input": {}, "executor": "agent"}
        value = wire.Event.model_validate(
            {"seq": 1, "session_id": SESSION.id, "turn_id": "t", "at": "2026-10-20T00:00:00Z"}
            | {"type": "tool_use", "data": data, "thread_id": thread_id}
        )
        return normalize(value, SESSION)

    main, worker = wire_use("w1/call-1", None), wire_use("call-1", "w1")
    ids = [(e.payload["call_id"], e.thread_id) for e in (main, worker)]
    keys = [call_key(call_id, thread_id) for call_id, thread_id in ids]
    assert keys == ["w1%2Fcall-1", "w1/call-1"]
    assert len({SELFHOSTED.tool_display_id(key) for key in keys}) == 2
    journal = [_use(*ids[0]), _use(*ids[1]), _approval(*ids[1])]
    assert await _record(monkeypatch, journal, keys[0]) == [(keys[0], False)]
    assert await _record(monkeypatch, journal, keys[1]) == [(keys[1], True)]
