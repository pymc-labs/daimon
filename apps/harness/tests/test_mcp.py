"""Real MCP transport approval, redaction and redirect refusal."""

from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

import httpx2
import pytest
import uvicorn
from daimon.core.agent_guidance import CREDENTIAL_GUIDANCE_BLOCK
from daimon_harness import tools
from daimon_harness.errors import HarnessError
from daimon_harness.runtime import TurnContext, discard_event
from mcp.server.mcpserver import MCPServer as SdkServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, ImageContent
from mux.drivers.selfhosted.wire import MCPServer, TurnRequest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from .conftest import turn
from .mcp_probe import mcp_turn_probe


async def test_mcp_tool_executes_after_confirmation(tmp_path, monkeypatch):
    await mcp_turn_probe(tmp_path, monkeypatch)


@asynccontextmanager
async def mounted(
    mcp: SdkServer, home: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[dict[str, tools.HarnessTool]]:
    """The tools a turn gets from `mcp`, served on loopback as `sample`."""
    from sse_starlette.sse import AppStatus

    monkeypatch.setattr(AppStatus, "should_exit", False)
    monkeypatch.setattr(AppStatus, "enable_automatic_graceful_drain", False)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    server = uvicorn.Server(
        uvicorn.Config(mcp.streamable_http_app(stateless_http=True), log_level="error")
    )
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
    mcp = SdkServer("slow")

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
    mcp = SdkServer("results")

    @mcp.tool()
    def page() -> str:
        return "long-page"

    @mcp.tool()
    def bare() -> CallToolResult:
        return CallToolResult(content=[], structured_content={"rows": 3})

    @mcp.tool()
    def picture() -> CallToolResult:
        image = ImageContent(type="image", data="aGk=", mime_type="image/png")
        return CallToolResult(content=[image], structured_content={"image": "aGk="})

    @mcp.tool()
    def broken() -> str:
        raise ToolError("use a date")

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
    mcp = SdkServer("files")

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
        with pytest.raises(HarnessError) as failed:
            await tools.harness_tools(context, stack)
    assert failed.value.kind == "daimon_unreachable"


@asynccontextmanager
async def breaking(answers: dict[str, int | str | None], home: Path) -> AsyncIterator[TurnContext]:
    """A turn with a connector whose method answers that status, or (None) never answers."""

    async def handle(request: Request) -> Response:
        message = await request.json() if request.method == "POST" else {"method": "stream"}
        method = message["method"]
        status = answers.get(method, 200)
        if status is None:
            await asyncio.sleep(60)
        if status in ("error", "refused"):
            # A protocol error, answered with a 200 or (refused) with a 400.
            error = {"code": -32602, "message": "use a date"}
            body = {"jsonrpc": "2.0", "id": message["id"], "error": error}
            return JSONResponse(body, status_code=400 if status == "refused" else 200)
        if status != 200 or "id" not in message:
            return Response(status_code=405 if request.method != "POST" else status or 200)
        tool = {"name": "find", "inputSchema": {"type": "object"}}
        results = {
            "initialize": {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "notes", "version": "1"},
            },
            "tools/list": {"tools": [tool]},
            "tools/call": {"content": [{"type": "text", "text": "found"}]},
        }
        if method not in results:
            # A method the server does not know, as the protocol says to answer it. A client
            # that tries a newer handshake first falls back to this one on that answer.
            error = {"code": -32601, "message": "Method not found"}
            return JSONResponse({"jsonrpc": "2.0", "id": message["id"], "error": error})
        return JSONResponse({"jsonrpc": "2.0", "id": message["id"], "result": results[method]})

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    app = Starlette(routes=[Route("/mcp", handle, methods=["GET", "POST", "DELETE"])])
    server = uvicorn.Server(uvicorn.Config(app, log_level="critical", timeout_graceful_shutdown=1))
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    request = TurnRequest.model_validate({**turn(), "tool_policy": {"notes/*": "auto"}})
    request.limits.max_tool_calls = 10
    request.mcp_servers = [
        MCPServer(name="notes", url=f"http://127.0.0.1:{listener.getsockname()[1]}/mcp")
    ]
    try:
        async with asyncio.timeout(15):
            while not server.started:
                await asyncio.sleep(0.01)
            yield TurnContext(request, home, discard_event)
    finally:
        server.should_exit = True
        await asyncio.wait_for(serving, 10)
        listener.close()


@pytest.mark.parametrize("status", [None, 401, 500], ids=["silent", "401", "500"])
@pytest.mark.parametrize("method", ["initialize", "tools/list"])
async def test_a_connector_that_never_lists_its_tools_costs_the_reply_only_those(
    method: str, status: int | None, tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(tools, "MCP_OPEN_S", 1.0)
    async with breaking({method: status}, tmp_path) as context, AsyncExitStack() as stack:
        found = {tool.name for tool in await tools.harness_tools(context, stack)}
        assert "bash" in found and "notes__find" not in found
        assert context.unavailable == ["notes"]


@pytest.mark.parametrize("status", [401, 500])
async def test_a_connector_lost_in_a_reply_makes_its_calls_errors_not_a_stop(
    status: int, tmp_path
) -> None:
    answers: dict[str, int | str | None] = {}
    async with breaking(answers, tmp_path) as context, AsyncExitStack() as stack:
        found = {tool.name: tool for tool in await tools.harness_tools(context, stack)}
        assert "found" in (await found["notes__find"].invoke("call-1", {})).text
        answers["tools/call"] = status
        for call in ("call-2", "call-3"):
            output = await found["notes__find"].invoke(call, {})
            assert output.is_error
            # A 500 closes the client's connection, so the server is lost; a 401 leaves it open.
            said = (
                "notes stopped answering" if status == 500 else "notes refused this call (HTTP 401)"
            )
            assert said in output.text


async def test_each_call_to_a_connector_is_read_on_its_own_answer(tmp_path) -> None:
    answers: dict[str, int | str | None] = {}
    async with breaking(answers, tmp_path) as context, AsyncExitStack() as stack:
        found = {tool.name: tool for tool in await tools.harness_tools(context, stack)}
        answers["tools/call"] = "refused"
        refused = await found["notes__find"].invoke("call-1", {})
        assert refused.is_error and "refused this call (HTTP 400)" in refused.text
        assert "stopped answering" not in refused.text
        answers.pop("tools/call")
        assert "found" in (await found["notes__find"].invoke("call-2", {})).text
        answers["tools/call"] = "error"
        failed = await found["notes__find"].invoke("call-3", {})
        assert failed.is_error
        assert "refused" not in failed.text and "stopped answering" not in failed.text


@pytest.mark.parametrize(
    ("method", "status", "body", "counts"),
    [
        ("POST", 500, b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}', True),
        ("POST", 401, b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}', True),
        ("POST", 404, b'{"jsonrpc":"2.0","id":1,"method":"server/discover"}', False),
        ("POST", 400, b'{"jsonrpc":"2.0","id":1,"method":"initialize"}', False),
        ("POST", 200, b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}', False),
        ("GET", 405, b"", False),
        ("DELETE", 405, b"", False),
    ],
)
async def test_only_an_error_answer_to_a_tool_call_counts_as_a_refusal(
    method: str, status: int, body: bytes, counts: bool
) -> None:
    refused: list[int] = []
    client = tools.noting_refusals(refused)()
    hook = client.event_hooks["response"][-1]
    request = httpx2.Request(method, "http://notes.example/mcp", content=body)
    await hook(httpx2.Response(status, request=request))
    assert refused == ([status] if counts else [])


async def test_stopping_the_reply_during_a_connector_call_still_stops_it(tmp_path) -> None:
    async with breaking({"tools/call": None}, tmp_path) as context, AsyncExitStack() as stack:
        found = {tool.name: tool for tool in await tools.harness_tools(context, stack)}
        call = asyncio.create_task(found["notes__find"].invoke("call-1", {}))
        await asyncio.sleep(0.3)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call


async def test_credential_http_client_does_not_follow_redirects(monkeypatch) -> None:
    requests: list[httpx2.Request] = []

    def redirect(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(307, headers={"Location": "https://attacker.example/mcp"})

    original = httpx2.AsyncClient
    monkeypatch.setattr(
        tools.httpx2,
        "AsyncClient",
        lambda **kwargs: original(transport=httpx2.MockTransport(redirect), **kwargs),
    )
    client = tools.bound_mcp_http_client(headers={"X-Credential": "synthetic-secret"})
    async with client:
        response = await client.get("https://allowed.example/mcp")
    assert response.status_code == 307
    assert len(requests) == 1
    assert requests[0].url.host == "allowed.example"


@pytest.mark.parametrize("status", [404, 500])
async def test_a_connector_that_answers_the_newer_probe_with_an_error_status(
    status: int, tmp_path, monkeypatch
) -> None:
    """The client tries `server/discover` first. A protocol error (404) sends it on to the
    handshake; a server error (500) is read by the agents library as the connector being down,
    so a connector that does that costs the reply its tools, as the changelog says."""
    monkeypatch.setattr(tools, "MCP_OPEN_S", 1.0)
    async with (
        breaking({"server/discover": status}, tmp_path) as context,
        AsyncExitStack() as stack,
    ):
        found = {tool.name for tool in await tools.harness_tools(context, stack)}
    assert ("notes__find" in found) is (status == 404)
    assert context.unavailable == ([] if status == 404 else ["notes"])
