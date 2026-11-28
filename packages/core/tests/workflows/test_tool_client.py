"""What a person reads when an Action's tool call fails, and when it counts as sent."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast, get_args

import pytest
from daimon.core.mcp_tool_call import CallFailure, McpCallError
from daimon.core.workflows import tool_client
from daimon.core.workflows.action_step import ToolFailed
from daimon.core.workflows.tool_client import McpToolClient, failure_text

URL = "https://mcp.example.com/mcp"
KINDS = (*get_args(CallFailure), "unavailable")
ROOT = Path(__file__).resolve().parents[4]
#: Each sentence of the sign-in hint that says what works, and the test that backs it.
SIGN_IN_CLAIMS = {
    "An agent step can use the sign-in of the person the workflow runs as.": (
        "packages/adapters/scheduler/tests/test_workflow_agent_lanes.py",
        "test_a_steps_session_signs_in_as_the_person_the_run_runs_as",
    ),
}


def _client(
    monkeypatch: pytest.MonkeyPatch,
    *,
    token: str | None = "t",
    stored: bool = False,
    enter: McpCallError | float | None = None,
    call: McpCallError | float | None = None,
    seen: list[str | None] | None = None,
) -> McpToolClient:
    """A client whose server fails at `initialize` (`enter`) or at `tools/call` (`call`); a
    number is seconds the server takes to answer there."""
    agent = SimpleNamespace(
        mcp_servers=[SimpleNamespace(name="notion", url=URL)],
        tools=[
            SimpleNamespace(
                type="mcp_toolset", mcp_server_name="notion", configs=[], default_config=None
            )
        ],
    )

    async def _agent(self: McpToolClient, work: object) -> tuple[str, Any]:
        return "agent", agent

    async def _token(self: McpToolClient, work: object, agent_id: str, url: str) -> str | None:
        return token

    async def _stored(self: McpToolClient, work: object, agent_id: str, url: str) -> bool:
        return stored

    async def step(outcome: McpCallError | float | None) -> None:
        if isinstance(outcome, McpCallError):
            raise outcome
        if outcome is not None:
            await asyncio.sleep(outcome)

    async def call_tool(name: str, args: object) -> str:
        await step(call)
        return "ok"

    @asynccontextmanager
    async def session(url: str, token: str | None, **_: object) -> AsyncIterator[SimpleNamespace]:
        if seen is not None:
            seen.append(token)
        await step(enter)
        yield SimpleNamespace(call_tool=call_tool)

    monkeypatch.setattr(McpToolClient, "_agent", _agent)
    monkeypatch.setattr(McpToolClient, "_token", _token)
    monkeypatch.setattr(McpToolClient, "_stored", _stored)
    monkeypatch.setattr(tool_client, "mcp_tool_session", session)
    return McpToolClient(cast(Any, None), cast(Any, None), cast(Any, None), cast(Any, None))


async def _failure(client: McpToolClient, timeout_s: float | None = None) -> ToolFailed:
    with pytest.raises(ToolFailed) as caught:
        await client.call(cast(Any, None), URL, "notion-get-self", {}, timeout_s=timeout_s)
    return caught.value


@pytest.mark.parametrize("kind", KINDS)
def test_every_failure_kind_says_what_happened_and_what_to_do(kind: str) -> None:
    text, step = failure_text(kind, "notion")
    assert "notion" in text.lower() and "_" not in text and f"({kind})" not in text, text
    assert "Try again" not in text, "the next step is kept apart, for where the call never went out"
    assert step.endswith("."), f"a step to take: {step!r}"


def test_the_sign_in_claims_name_real_tests() -> None:
    text, _ = failure_text("refused", "notion", no_sign_in=True)
    for claim, (path, name) in SIGN_IN_CLAIMS.items():
        assert claim in text, f"the hint no longer says {claim!r}"
        assert f"def {name}(" in (ROOT / path).read_text(), f"{path}::{name} backs {claim!r}"


@pytest.mark.parametrize("status", [401, 403])
async def test_a_sign_in_refusal_at_initialize_names_the_missing_sign_in(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """A server signed in per person answers 401 before any call; nothing went out."""
    client = _client(monkeypatch, token=None, enter=McpCallError("refused", status=status))
    err = await _failure(client)
    assert (err.sent, err.transient) == (False, False)
    assert "no sign-in of its own for notion" in str(err), str(err)
    assert "Ask an admin to connect notion" in err.step, err.step


@pytest.mark.parametrize(
    ("token", "stored", "enter", "hint", "transient"),
    [
        (None, False, McpCallError("refused", status=503), False, True),
        (None, False, McpCallError("refused", status=429), False, True),
        (None, False, McpCallError("refused", status=404), False, False),
        (None, False, McpCallError("refused"), False, False),
        (None, True, McpCallError("refused", status=401), False, False),
        ("t", False, McpCallError("refused", status=401), False, False),
        (None, False, McpCallError("refused", status=401), True, False),
    ],
)
async def test_the_sign_in_hint_shows_only_when_a_sign_in_was_refused_and_none_is_kept(
    monkeypatch: pytest.MonkeyPatch,
    token: str | None,
    stored: bool,
    enter: McpCallError,
    hint: bool,
    transient: bool,
) -> None:
    """An outage is retried and never blamed on a missing sign-in; a stored credential that
    could not be read (no keys) is not "no sign-in" either."""
    err = await _failure(_client(monkeypatch, token=token, stored=stored, enter=enter))
    assert ("no sign-in" in str(err), err.transient, err.sent) == (hint, transient, False), str(err)


@pytest.mark.parametrize(
    ("enter", "call", "sent", "transient"),
    [
        (McpCallError("refused", status=401), None, False, False),
        (McpCallError("timeout"), None, False, True),
        (None, McpCallError("refused", status=502), True, True),
        (None, McpCallError("transport"), True, True),
        (None, McpCallError("tool_error"), True, False),
        (30, None, False, True),
        (None, 30, True, True),
    ],
)
async def test_a_failure_is_sent_only_once_the_call_went_out(
    monkeypatch: pytest.MonkeyPatch,
    enter: McpCallError | float | None,
    call: McpCallError | float | None,
    sent: bool,
    transient: bool,
) -> None:
    """Running out of time counts as sent only if `tools/call` had started."""
    client = _client(monkeypatch, enter=enter, call=call)
    err = await _failure(client, timeout_s=0.05)
    assert (err.sent, err.transient) == (sent, transient), str(err)
    assert "Try again" not in str(err), "the step is kept apart"


async def test_a_call_signs_in_with_the_agents_own_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An Action is signed in as the agent, not as a person."""
    seen: list[str | None] = []
    client = _client(monkeypatch, token="agent-token", seen=seen)
    result = await client.call(cast(Any, None), URL, "notion-get-self", {})
    assert (result, seen) == ("ok", ["agent-token"]), seen
