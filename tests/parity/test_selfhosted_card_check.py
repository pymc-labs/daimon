"""Executable record of the card check on a self-hosted conversation.

Every Daimon tool that runs only after a person's Approve asks `session_card_gap`.
For a self-hosted harness's call it reads Daimon's journal (`journal_calls`): the call
the request names (`harness_call`) must be that tool's call, still running, with the
same arguments, that a person approved on Daimon's card. An allow the host gave alone,
anything a harness sends, or another call's approval is none.
"""

from __future__ import annotations

import ast
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.mcp.middleware.harness_call import HarnessCall, harness_call
from daimon.adapters.mcp.tools import _conversation_calls, _session_gate
from daimon.core.anthropic_guard import without_anthropic
from daimon.core.stores import mux_state
from daimon.core.turn.selfhosted_state import decision_event
from mux.contracts.actions import UserToolConfirmation
from mux.contracts.events import Event, NativeProvenance
from mux.contracts.ids import ResourceRef

TOOLS = Path(_session_gate.__file__).parent

#: Every module that asks `session_card_gap`, and the checks it makes.
CALLERS: dict[str, tuple[dict[str, Any], ...]] = {
    "_card.py": ({"tool_name": "change_setting"}, {"tool_name": "set_thread_model"}),
    "_channel_policy.py": ({"tool_name": "publish_report"},),
    "_outbound.py": ({"tool_name": "approve_reach"},),
    "artifacts.py": ({"tool_name": "artifact_publish"},),
    "agents.py": (
        {
            "tool_name": "request_agent_backend_switch",
            "require_public_context": True,
            "gated": False,
        },
    ),
    "compute.py": ({"tool_name": "compute_launch_session"},),
    "lead_intake.py": ({"tool_name": "lead_intake_resolve"},),
    "long_jobs.py": ({"tool_name": "start_long_job"},),
    "graph.py": ({"tool_name": "microsoft_send"},),
    "own_tidy.py": ({"tool_name": "delete_post"},),
    "provider_config.py": ({"tool_name": "request_provider_allowlist"},),
    "skill_uploads.py": ({"tool_name": "add_skill"},),
    "watches.py": ({"tool_name": "create_watch"},),
}
CHECKS = [(module, check) for module, checks in CALLERS.items() for check in checks]
SESSION = ResourceRef(
    id="sh-session", kind="session", provider="selfhosted", tenant_id="t", account_scope_id="t"
)


def _asks_the_gate(path: Path) -> bool:
    return any(
        isinstance(node, ast.Call)
        and getattr(node.func, "attr", getattr(node.func, "id", None)) == "session_card_gap"
        for node in ast.walk(ast.parse(path.read_text()))
    )


def test_every_caller_of_the_card_check_is_recorded() -> None:
    callers = {path.name for path in TOOLS.rglob("*.py") if _asks_the_gate(path)}
    assert callers == set(CALLERS)


def _use(
    tool: str,
    call_id: str = "call-1",
    *,
    arguments: dict[str, Any] | None = None,
    worker: str | None = None,
) -> Event:
    return Event(
        id=f"use-{worker}-{call_id}",
        session_id=SESSION.id,
        thread_id=worker,
        sequence=0,
        type="agent.tool_use",
        observed_at=datetime.now(UTC),
        authority="record",
        payload={
            "call_id": call_id,
            "tool_name": f"{_conversation_calls.DAIMON_SERVER_NAME}/{tool}",
            "input": arguments or {},
            "executor": "mcp",
            "permission": "ask",
        },
        native=NativeProvenance(provider="selfhosted", api_revision="daimon-harness/0"),
    )


def _answer(*, on_card: bool, call_id: str = "call-1", decision: str = "allow") -> Event:
    answer = UserToolConfirmation.model_validate({"action_id": "act", "decision": decision})
    return decision_event(SESSION, call_id, answer, cursor=None, on_card=on_card)


def _result(call_id: str = "call-1") -> Event:
    return _use("x", call_id).model_copy(
        update={"type": "agent.tool_result", "payload": {"call_id": call_id, "content": []}}
    )


async def _gap(
    monkeypatch: pytest.MonkeyPatch,
    journal: list[Event],
    *,
    agent: str = "agent",
    bound: bool = True,
    session: str = SESSION.id,
    thread: str = "th",
    call: str | None = "call-1",
    arguments: dict[str, Any] | None = None,
    **check: Any,
) -> str | None:
    """The gap for a self-hosted reply whose conversation's journal is ``journal``, for a
    request naming the harness call ``call`` (None: none) with ``arguments``."""
    # A channel-pinned conversation: its harness record's agent is the one answering.
    binding = SimpleNamespace(
        provider="selfhosted",
        native_refs={"session": session, "agent": agent},
        thread=SimpleNamespace(channel=None),
        config_revision=1,
    )
    monkeypatch.setattr(mux_state, "config_agent_id", AsyncMock(return_value=None))
    monkeypatch.setattr(mux_state, "running_turn_start", AsyncMock(return_value=-1))
    journals = {SESSION.id: journal}

    async def read_events(db: object, session_id: str, *, after: int = -1) -> list[Event]:
        events = journals.get(session_id, [])
        return [e.model_copy(update={"sequence": i}) for i, e in enumerate(events) if i > after]

    refuse = AsyncMock(side_effect=AssertionError("asked Managed Agents"))
    monkeypatch.setattr(
        mux_state, "get_binding", AsyncMock(return_value=binding if bound else None)
    )
    monkeypatch.setattr(mux_state, "read_events", read_events)
    monkeypatch.setattr(_session_gate, "retrieve_session", refuse)
    monkeypatch.setattr(_session_gate, "get_live_thread_session", refuse)
    for skip in ("watch_card_skipped", "compute_card_skipped"):
        monkeypatch.setattr(_session_gate, skip, AsyncMock(return_value=False))

    @asynccontextmanager
    async def db():
        yield None

    auth: Any = SimpleNamespace(
        tenant_id="t",
        account_id="a",
        chat_session_id="chat",
        confirmed_call_id=None,
        slack_turn_context_id=None,
        anthropic_disabled=True,
    )
    origin: Any = SimpleNamespace(
        attended=True,
        chat_session_id="chat",
        platform="discord",
        parent_channel_id="c",
        thread_id=thread,
        session_thread_id=thread,
        responder_ma_agent_id="agent",
    )
    runtime: Any = SimpleNamespace(session_factory=db, client=None, settings=None)
    requested = None if call is None else HarnessCall(call, check["tool_name"], arguments or {})
    token = harness_call.set(requested)
    try:
        with without_anthropic():
            return await _session_gate.session_card_gap(runtime, auth, origin, **check)
    finally:
        harness_call.reset(token)


@pytest.mark.parametrize(("module", "check"), CHECKS)
async def test_a_person_approval_passes_and_nothing_else_does(
    monkeypatch: pytest.MonkeyPatch, module: str, check: dict[str, Any]
) -> None:
    tool = check["tool_name"]
    approved = await _gap(monkeypatch, [_use(tool), _answer(on_card=True)], **check)
    host_alone = await _gap(monkeypatch, [_use(tool), _answer(on_card=False)], **check)
    unpaused = await _gap(monkeypatch, [_use(tool)], **check)
    assert approved is None
    if check.get("gated", True):
        assert host_alone == unpaused == "session_not_gated"
    else:
        # Deliberate: a check that asks nobody reads only the conversation's place
        # and agent, as on Managed Agents.
        assert host_alone is unpaused is None
        assert await _gap(monkeypatch, [], thread="D123", **check) == "source_context_unavailable"


@pytest.mark.parametrize(
    "journal",
    [
        pytest.param([_use("delete_post"), _answer(on_card=True), _result()], id="finished"),
        pytest.param(
            [_use("delete_post"), _answer(on_card=True), _result(), _use("delete_post")],
            id="reused-id",
        ),
        pytest.param([_use("delete_post"), _answer(on_card=True, decision="deny")], id="denied"),
        pytest.param([_use("delete_post", "call-2"), _answer(on_card=True)], id="other-call"),
        pytest.param([_use("approve_reach"), _answer(on_card=True)], id="other-tool"),
        pytest.param(
            [
                _use("delete_post"),
                # The harness's own events never read as the host's record.
                _answer(on_card=True).model_copy(update={"native": _use("x").native}),
            ],
            id="harness-sent",
        ),
    ],
)
async def test_an_approval_proves_only_its_own_running_call(
    monkeypatch: pytest.MonkeyPatch, journal: list[Event]
) -> None:
    assert await _gap(monkeypatch, journal, tool_name="delete_post") == "session_not_gated"


async def test_another_conversation_or_agent_proves_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    approved = [_use("delete_post"), _answer(on_card=True)]
    assert (
        await _gap(monkeypatch, approved, agent="someone-else", tool_name="delete_post")
        == "other_agents_session"
    )
    assert (
        await _gap(monkeypatch, approved, session="other-session", tool_name="delete_post")
        == "session_not_gated"
    )
    # Not a self-hosted conversation: its journal is never read, nor Anthropic asked.
    assert await _gap(monkeypatch, approved, bound=False, tool_name="delete_post") == (
        "no_live_session"
    )


async def test_an_approval_belongs_to_its_one_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """Approved and running, a call lends its approval to no other: another call of the
    tool, one through `call_tool`, a worker's, other arguments or a request naming none."""
    one, other = {"post_id": "1"}, {"post_id": "2"}
    approved = [_use("delete_post", arguments=one), _answer(on_card=True)]
    proxy = _use("call_tool", "call-2", arguments={"name": "delete_post", "arguments": one})
    cases = [
        ([], {}),
        ([], {"arguments": other}),
        ([], {"call": None}),
        ([_use("delete_post", "call-2", arguments=other)], {"call": "call-2", "arguments": other}),
        ([proxy], {"call": "call-2"}),
        ([_use("delete_post", arguments=one, worker="w1")], {"call": "w1/call-1"}),
    ]
    gaps = [
        await _gap(
            monkeypatch, [*approved, *more], tool_name="delete_post", **{"arguments": one} | given
        )
        for more, given in cases
    ]
    assert gaps == [None] + ["session_not_gated"] * (len(cases) - 1)
