"""Real MCP transport approval, redaction and redirect refusal."""

from __future__ import annotations

import asyncio
import socket
from contextlib import AsyncExitStack

import httpx
import uvicorn
from daimon_harness import tools
from daimon_harness.runtime import TurnContext, discard_event
from mcp.server.fastmcp import FastMCP
from mux.drivers.selfhosted.wire import MCPServer, TurnRequest

from .conftest import turn
from .mcp_probe import mcp_turn_probe


async def test_mcp_tool_executes_after_confirmation(tmp_path, monkeypatch):
    await mcp_turn_probe(tmp_path, monkeypatch)


async def test_a_tool_slower_than_the_sdks_five_seconds_returns_its_result(
    tmp_path, monkeypatch
) -> None:
    from sse_starlette.sse import AppStatus

    monkeypatch.setattr(AppStatus, "should_exit", False)
    monkeypatch.setattr(AppStatus, "enable_automatic_graceful_drain", False)
    mcp = FastMCP("slow", stateless_http=True)

    @mcp.tool()
    async def slow() -> str:
        await asyncio.sleep(5.5)
        return "slow-result"

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(mcp.streamable_http_app(), log_level="error"))
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    request = TurnRequest.model_validate({**turn(), "tool_policy": {"slow/slow": "auto"}})
    request.mcp_servers = [
        MCPServer(name="slow", url=f"http://127.0.0.1:{listener.getsockname()[1]}/mcp")
    ]
    try:
        async with asyncio.timeout(20):
            while not server.started:
                await asyncio.sleep(0.01)
            async with AsyncExitStack() as stack:
                context = TurnContext(request, tmp_path, discard_event)
                found = {tool.name: tool for tool in await tools.harness_tools(context, stack)}
                output = await found["slow__slow"].invoke("call-1", {})
    finally:
        server.should_exit = True
        await asyncio.wait_for(serving, 10)
        listener.close()
    assert "slow-result" in output.text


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
