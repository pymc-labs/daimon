"""Real MCP transport approval, redaction and redirect refusal."""

from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

import httpx
import pytest
import uvicorn
from agents.exceptions import UserError
from daimon.core.agent_guidance import CREDENTIAL_GUIDANCE_BLOCK
from daimon_harness import tools
from daimon_harness.runtime import TurnContext, discard_event
from mcp.server.fastmcp import FastMCP
from mcp.types import CallToolResult, ImageContent
from mux.drivers.selfhosted.wire import MCPServer, TurnRequest

from .conftest import turn
from .mcp_probe import mcp_turn_probe


async def test_mcp_tool_executes_after_confirmation(tmp_path, monkeypatch):
    await mcp_turn_probe(tmp_path, monkeypatch)


@asynccontextmanager
async def mounted(
    mcp: FastMCP, home: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[dict[str, tools.HarnessTool]]:
    """The tools a turn gets from `mcp`, served on loopback as `sample`."""
    from sse_starlette.sse import AppStatus

    monkeypatch.setattr(AppStatus, "should_exit", False)
    monkeypatch.setattr(AppStatus, "enable_automatic_graceful_drain", False)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(mcp.streamable_http_app(), log_level="error"))
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    request = TurnRequest.model_validate({**turn(), "tool_policy": {"sample/*": "auto"}})
    request.limits.max_tool_calls = 10
    request.mcp_servers = [
        MCPServer(name="sample", url=f"http://127.0.0.1:{listener.getsockname()[1]}/mcp")
    ]
    try:
        async with asyncio.timeout(20):
            while not server.started:
                await asyncio.sleep(0.01)
            async with AsyncExitStack() as stack:
                context = TurnContext(request, home, discard_event)
                yield {tool.name: tool for tool in await tools.harness_tools(context, stack)}
    finally:
        server.should_exit = True
        await asyncio.wait_for(serving, 10)
        listener.close()


async def test_a_tool_slower_than_the_sdks_five_seconds_returns_its_result(
    tmp_path, monkeypatch
) -> None:
    mcp = FastMCP("slow", stateless_http=True)

    @mcp.tool()
    async def slow() -> str:
        await asyncio.sleep(5.5)
        return "slow-result"

    async with mounted(mcp, tmp_path, monkeypatch) as found:
        output = await found["sample__slow"].invoke("call-1", {})
    assert "slow-result" in output.text


async def test_a_result_reaches_the_model_once_with_its_images_and_errors(
    tmp_path, monkeypatch
) -> None:
    mcp = FastMCP("results", stateless_http=True)

    @mcp.tool()
    def page() -> str:
        return "long-page"

    @mcp.tool()
    def bare() -> CallToolResult:
        return CallToolResult(content=[], structuredContent={"rows": 3})

    @mcp.tool()
    def picture() -> CallToolResult:
        image = ImageContent(type="image", data="aGk=", mimeType="image/png")
        return CallToolResult(content=[image], structuredContent={"image": "aGk="})

    @mcp.tool()
    def broken() -> str:
        raise ValueError("use a date")

    async with mounted(mcp, tmp_path, monkeypatch) as found:
        seen = {
            name: await found[f"sample__{name}"].invoke(name, {})
            for name in ("page", "bare", "picture", "broken")
        }
    assert json.loads(seen["page"].text) == {"content": [{"type": "text", "text": "long-page"}]}
    assert json.loads(seen["bare"].text) == {"structuredContent": {"rows": 3}}
    assert seen["picture"].images == (("image/png", "aGk="),)
    assert json.loads(seen["picture"].text) == {
        "content": [{"type": "text", "text": "[image image/png 2]"}]
    }
    assert seen["broken"].is_error and "use a date" in seen["broken"].text


async def test_the_model_reads_only_folders_this_computer_has(tmp_path, monkeypatch) -> None:
    """The shared guidance and tool texts name the managed agents' folders, which are not here."""
    mcp = FastMCP("files", stateless_http=True)

    @mcp.tool(description="Save it under /mnt/session/outputs/ and it is attached.")
    def share() -> str:
        return ""

    async with mounted(mcp, tmp_path, monkeypatch) as found:
        described = found["sample__share"].description
    request = TurnRequest.model_validate({**turn(), "instructions": CREDENTIAL_GUIDANCE_BLOCK})
    context = TurnContext(request, tmp_path, discard_event)
    outputs = str(context.work / "outputs")
    assert described == f"Save it under {outputs}/ and it is attached."
    guidance, note = (await tools.system_prompt(context)).split("<!-- /daimon:credential-guidance")
    for folder in ("/mnt/session/outputs", "/workspace/outputs", "/root/work"):
        assert folder in CREDENTIAL_GUIDANCE_BLOCK and folder not in guidance
    assert f"every file you save under {outputs} is attached" in guidance
    assert outputs in note and "/mnt/session/outputs or /root/work means" in note, "for skills"


async def test_a_connector_that_is_down_costs_its_tools_and_daimons_own_the_turn(
    tmp_path, monkeypatch
) -> None:
    request = TurnRequest.model_validate(turn())
    request.mcp_servers = [MCPServer(name="notes", url="http://127.0.0.1:1/mcp")]
    context = TurnContext(request, tmp_path, discard_event)
    async with AsyncExitStack() as stack:
        found = {tool.name for tool in await tools.harness_tools(context, stack)}
    assert "bash" in found
    assert "tools are missing: notes." in await tools.system_prompt(context)

    monkeypatch.delenv("HARNESS_DAIMON_MCP_URL", raising=False)
    headers = {"Authorization": "DAIMON_MCP_AUTHORIZATION"}
    request.mcp_servers = [
        MCPServer(name="daimon-mcp", url="http://127.0.0.1:1/mcp", headers_env=headers)
    ]
    context = TurnContext(
        request, tmp_path, discard_event, credentials={"DAIMON_MCP_AUTHORIZATION": "Bearer test"}
    )
    async with AsyncExitStack() as stack:
        with pytest.raises(UserError):
            await tools.harness_tools(context, stack)


async def test_credential_http_client_does_not_follow_redirects(monkeypatch) -> None:
    requests: list[httpx.Request] = []

    def redirect(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(307, headers={"Location": "https://attacker.example/mcp"})

    original = httpx.AsyncClient
    monkeypatch.setattr(
        tools.httpx,
        "AsyncClient",
        lambda **kwargs: original(transport=httpx.MockTransport(redirect), **kwargs),
    )
    client = tools.bound_mcp_http_client(headers={"X-Credential": "synthetic-secret"})
    async with client:
        response = await client.get("https://allowed.example/mcp")
    assert response.status_code == 307
    assert len(requests) == 1
    assert requests[0].url.host == "allowed.example"
