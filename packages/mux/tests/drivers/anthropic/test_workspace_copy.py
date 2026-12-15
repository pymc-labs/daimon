"""The workspace copy extension runs only under the operator's move authorization."""

import json

import httpx
import pytest
from mux.contracts.ids import Scope
from mux.drivers.anthropic.resources.workspace_copy import AnthropicWorkspaceCopy
from mux.errors import ScopeViolation
from mux.testing.drivers.anthropic.ma import MARouter
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport

MOVE = Scope.platform(reason="test move", authorization_id="workspace-move")


async def test_workspace_copy_refuses_any_other_authorization() -> None:
    transport = ScriptedTransport(router=MARouter())
    copy = AnthropicWorkspaceCopy(transport.client())
    export = Scope.platform(reason="test export", authorization_id="platform-export")

    with pytest.raises(ScopeViolation):
        await copy.archive_agent(export, "agent_1")

    assert transport.requests == [], "nothing reaches the provider"


async def test_workspace_copy_sends_the_payload_it_is_given() -> None:
    sent: list[dict[str, object]] = []

    def update(request: httpx.Request, _match: object) -> httpx.Response:
        sent.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "agent_1", "version": 3})

    router = MARouter()
    router.add("POST", r"/v1/agents/agent_1", update)
    copy = AnthropicWorkspaceCopy(ScriptedTransport(router=router).client())

    result = await copy.update_agent(
        MOVE, "agent_1", {"version": 2, "metadata": {"daimon_move_bump": None}}
    )

    assert sent == [{"version": 2, "metadata": {"daimon_move_bump": None}}], (
        "a null metadata value reaches the API, so the key is removed"
    )
    assert result["version"] == 3, "the provider's JSON comes back as is"
