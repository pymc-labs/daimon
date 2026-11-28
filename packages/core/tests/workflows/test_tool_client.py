"""What a person reads when an Action's tool call fails, and when it counts as sent."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, cast, get_args

import pytest
from daimon.core.mcp_tool_call import CallFailure, McpCallError
from daimon.core.workflows import tool_client
from daimon.core.workflows.action_step import ToolFailed
from daimon.core.workflows.tool_client import McpToolClient, failure_text

URL = "https://mcp.example.com/mcp"
KINDS = get_args(CallFailure)


def _client(
    monkeypatch: pytest.MonkeyPatch, *, token: str | None, enter: str | None, call: str | None
) -> McpToolClient:
    """A client whose server fails at `initialize` (`enter`) or at `tools/call` (`call`)."""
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

    async def call_tool(name: str, args: object) -> str:
        if call is not None:
            raise McpCallError(cast(CallFailure, call))
        return "ok"

    @asynccontextmanager
    async def session(url: str, token: str | None, **_: object) -> AsyncIterator[SimpleNamespace]:
        if enter is not None:
            raise McpCallError(cast(CallFailure, enter))
        yield SimpleNamespace(call_tool=call_tool)

    monkeypatch.setattr(McpToolClient, "_agent", _agent)
    monkeypatch.setattr(McpToolClient, "_token", _token)
    monkeypatch.setattr(tool_client, "mcp_tool_session", session)
    return McpToolClient(cast(Any, None), cast(Any, None), cast(Any, None), cast(Any, None))


@pytest.mark.parametrize("kind", KINDS)
def test_every_failure_kind_has_plain_words(kind: CallFailure) -> None:
    text = failure_text(kind, "notion")
    assert "notion" in text.lower() and f"({kind})" not in text and "_" not in text, text


async def test_a_refusal_at_initialize_names_the_missing_sign_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A server signed in per person answers 401 before any call; nothing went out."""
    client = _client(monkeypatch, token=None, enter="refused", call=None)
    with pytest.raises(ToolFailed) as caught:
        await client.call(cast(Any, None), URL, "notion-get-self", {})
    err = caught.value
    assert (err.sent, err.transient) == (False, False)
    assert "no sign-in of its own for notion" in str(err), str(err)
    assert "sign-in of the person the workflow runs as" in str(err), str(err)


@pytest.mark.parametrize(
    ("token", "enter", "call", "sent", "transient", "sign_in"),
    [
        ("t", "refused", None, False, False, False),
        (None, None, "refused", True, False, False),
        ("t", "timeout", None, False, True, False),
        ("t", None, "transport", True, True, False),
        ("t", None, "tool_error", True, False, False),
    ],
)
async def test_a_failure_is_sent_only_once_the_call_went_out(
    monkeypatch: pytest.MonkeyPatch,
    token: str | None,
    enter: str | None,
    call: str | None,
    sent: bool,
    transient: bool,
    sign_in: bool,
) -> None:
    client = _client(monkeypatch, token=token, enter=enter, call=call)
    with pytest.raises(ToolFailed) as caught:
        await client.call(cast(Any, None), URL, "notion-get-self", {})
    err = caught.value
    assert (err.sent, err.transient, "sign-in" in str(err)) == (sent, transient, sign_in), str(err)
