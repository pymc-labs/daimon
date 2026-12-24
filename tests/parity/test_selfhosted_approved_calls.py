"""Executable record of how a Daimon tool proves the call a person approved.

Every tool reads the conversation's record through one port
(`get_conversation_calls`): a Managed Agents session's events, or Daimon's own
journal for a self-hosted agent, so a self-hosted launch never asks Anthropic.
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
from daimon.adapters.mcp.tools import _conversation_calls
from daimon.core.anthropic_guard import without_anthropic
from daimon.core.stores import mux_state
from daimon.core.turn.selfhosted_state import decision_event
from mux.contracts.actions import UserToolConfirmation
from mux.contracts.events import Event, NativeProvenance
from mux.contracts.ids import ResourceRef

TOOLS = Path(_conversation_calls.__file__).parent
#: Tools that still replay a Managed Agents session themselves, and why.
PENDING: dict[str, str] = {}


def _replays(path: Path) -> bool:
    return any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "replay"
        and isinstance(node.func.value, ast.Call)
        and isinstance(node.func.value.func, ast.Name)
        and node.func.value.func.id == "turn_io"
        for node in ast.walk(ast.parse(path.read_text()))
    )


def test_every_approved_call_is_proved_through_the_port() -> None:
    replaying = {path.name for path in TOOLS.glob("*.py") if _replays(path)}
    assert replaying == {"_conversation_calls.py", *PENDING}


async def test_a_selfhosted_conversation_is_read_from_the_journal_without_anthropic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = ResourceRef(
        id="sh-session", kind="session", provider="selfhosted", tenant_id="t", account_scope_id="t"
    )
    use = Event(
        id="use",
        session_id=session.id,
        sequence=0,
        type="agent.tool_use",
        observed_at=datetime.now(UTC),
        authority="record",
        payload={
            "call_id": "call-1",
            "tool_name": f"{_conversation_calls.DAIMON_SERVER_NAME}/compute_launch_session",
            "input": {"template": "mmm"},
            "executor": "mcp",
        },
        native=NativeProvenance(provider="selfhosted", api_revision="harness"),
    )
    allow = UserToolConfirmation(action_id="act-1", decision="allow")
    journal = [use, decision_event(session, "call-1", allow, cursor=None, on_card=True)]
    binding = SimpleNamespace(
        provider="selfhosted",
        native_refs={
            "session": session.id,
            "agent": "agent",
            "agent_revision": "4",
            "environment": "env",
            "model": "model-x",
        },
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
        tenant_id="t",
        account_id="a",
        slack_turn_context_id=None,
        seal_ids=frozenset(),
        anthropic_disabled=True,
    )
    origin: Any = SimpleNamespace(
        platform="discord",
        parent_channel_id="c",
        thread_id="th",
        session_thread_id="th",
        responder_ma_agent_id="agent",
    )
    runtime: Any = SimpleNamespace(session_factory=db, client=None)
    token = harness_call.set(HarnessCall("call-1", "compute_launch_session", {"template": "mmm"}))
    try:
        with without_anthropic():
            record = await _conversation_calls.get_conversation_calls(runtime, auth, origin)
    finally:
        harness_call.reset(token)
    assert [(c.id, c.tool, c.approved) for c in record.calls] == [
        ("call-1", "compute_launch_session", True)
    ]
    # Deliberate: the harness runs an unpaused call before Daimon journals it, so a
    # background command is keyed on the harness call it names (`compute._approved`).
    assert record.late_auto_calls and record.call_key == "call-1"
    # A long job runs on the agent version, environment and model its approval was given on.
    assert (record.agent_version, record.environment_id, record.model) == (4, "env", "model-x")
