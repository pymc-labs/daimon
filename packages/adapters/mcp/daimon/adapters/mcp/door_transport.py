"""Strict transport for a signed receiver. The public relay installs no sender."""

from __future__ import annotations

import asyncio
import json
import ssl
from dataclasses import dataclass
from datetime import datetime

import httpx
import structlog
from daimon.adapters.mcp.identity_relay import read_capped_body
from daimon.core.config import DoorServer
from daimon.core.mcp_identity import RELAY_PATH, IdentitySigner, ReservedAudience
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES, PROTOCOL_VERSION, mcp_headers
from daimon.core.mcp_tool_call import McpCallError, read_bounded_response, sse_data
from daimon_door import Document, JsonValue, strict_json
from starlette.requests import ClientDisconnect, Request

log = structlog.get_logger(__name__)
_METHODS = frozenset(
    {"initialize", "notifications/initialized", "ping", "tools/list", "tools/call"}
)


@dataclass(frozen=True)
class BufferedDoorReply:
    status: int
    answer: dict[str, JsonValue] | None = None
    call_id_digest: str | None = None
    audience: str | None = None


def request_envelope(content: bytes) -> dict[str, JsonValue]:
    """Refuse batches and caller-supplied signing metadata before dispatch."""
    body = strict_json(content.decode("utf-8"))
    if (
        not isinstance(body, dict)
        or body.get("jsonrpc") != "2.0"
        or set(body) - {"jsonrpc", "id", "method", "params"}
    ):
        raise ValueError("invalid envelope")
    method = body.get("method")
    if not isinstance(method, str) or method not in _METHODS:
        raise ValueError("invalid method")
    if method == "notifications/initialized":
        if "id" in body:
            raise ValueError("invalid notification")
    elif not isinstance(body.get("id"), int | str) or isinstance(body["id"], bool):
        raise ValueError("invalid request ID")
    params = body.get("params", {})
    if not isinstance(params, dict) or "_meta" in params:
        raise ValueError("invalid params")
    if method == "tools/call":
        args = params.get("arguments")
        if (
            set(params) - {"name", "arguments"}
            or not isinstance(params.get("name"), str)
            or (args is not None and not isinstance(args, dict))
        ):
            raise ValueError("invalid call")
        body["params"] = {"name": params["name"], "arguments": {} if args is None else args}
    if method == "tools/list" and params:
        raise ValueError("paginated listing")
    return body


def _response_envelope(
    content: bytes, media_type: str, request_id: JsonValue
) -> dict[str, JsonValue]:
    """Require one complete answer for this exact request, including errors."""
    decoded = content.decode("utf-8")
    if media_type == "text/event-stream":
        decoded = decoded.replace("\r\n", "\n").replace("\r", "\n")
        if not decoded.endswith("\n\n"):
            raise ValueError("unfinished response event")
        frames = sse_data(decoded.split("\n"))
        decoded = next(frames, "")
        if next(frames, None) is not None:
            raise ValueError("expected one response event")
    elif media_type != "application/json":
        raise ValueError("unexpected response type")
    answer = strict_json(decoded)
    if (
        not isinstance(answer, dict)
        or answer.get("jsonrpc") != "2.0"
        or set(answer) - {"jsonrpc", "id", "result", "error"}
        or type(answer.get("id")) is not type(request_id)
        or answer.get("id") != request_id
        or ("result" in answer) == ("error" in answer)
    ):
        raise ValueError("invalid response envelope")
    if "result" in answer:
        if not isinstance(answer["result"], dict):
            raise ValueError("invalid response result")
    elif (
        not isinstance(error := answer["error"], dict)
        or type(error.get("code")) is not int
        or not isinstance(error.get("message"), str)
    ):
        raise ValueError("invalid response error")
    return answer


def _catalogue(result: dict[str, JsonValue], reads: frozenset[str]) -> None:
    """Release a single catalogue page containing only authorized reads."""
    tools = result.get("tools")
    if not isinstance(tools, list) or "nextCursor" in result:
        raise ValueError("partial tool catalogue")
    found: dict[str, JsonValue] = {}
    for tool in tools:
        if (
            not isinstance(tool, dict)
            or not isinstance(name := tool.get("name"), str)
            or name in found
        ):
            raise ValueError("invalid tool catalogue")
        found[name] = tool
    result["tools"] = [tool for name, tool in found.items() if name in reads]


def _canonical_post(request: Request, name: str) -> bool:
    # ASGI routing establishes the mount. A proxy may have terminated TLS or removed
    # a path prefix before handing off the request.
    path = f"{RELAY_PATH}/{name}"
    root = request.scope.get("root_path", "").rstrip("/")
    actual = request.scope["path"]
    return (
        request.method == "POST"
        and actual in (path, root + path)
        and request.scope.get("raw_path") == actual.encode("utf-8")
        and not request.scope.get("query_string")
    )


async def buffer_door_reply(
    request: Request,
    server: DoorServer,
    signer: IdentitySigner,
    workspace: str,
    now: datetime,
    document: Document | None,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> BufferedDoorReply:
    """Buffer one exchange using an authorized audience. The caller must recheck before release."""
    if not _canonical_post(request, server.name):
        return BufferedDoorReply(503)
    try:
        content = await read_capped_body(request, limit=MAX_RESPONSE_BYTES)
        if content is None:
            return BufferedDoorReply(413)
        body = request_envelope(content)
    except (ValueError, ClientDisconnect):
        return BufferedDoorReply(400)
    protocol = request.headers.get("MCP-Protocol-Version", PROTOCOL_VERSION)
    if protocol not in ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"):
        return BufferedDoorReply(400)
    method = body["method"]
    reads = frozenset(tool for tool, kind in server.door.tools if kind == "read")
    if method == "tools/call":
        params = body["params"]
        assert isinstance(params, dict)
        name = params["name"]
        assert isinstance(name, str)
        if document is None or name not in reads:
            return BufferedDoorReply(403)
    elif document is not None:
        return BufferedDoorReply(400)

    try:
        token, audience, call_digest = signer.door_token(server, workspace, now, document)
    except ReservedAudience:
        return BufferedDoorReply(503)
    if audience is not None:
        params = body["params"]
        assert isinstance(params, dict)
        params["_meta"] = {"daimon/audience": audience}
    outbound = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()
    if len(outbound) > MAX_RESPONSE_BYTES:
        return BufferedDoorReply(413)
    trust = ssl.create_default_context()
    if server.ca_certificate is not None:
        trust.load_verify_locations(cadata=server.ca_certificate)
    if audience is not None:
        log.info("door.read_signed", server=server.name, call_id_digest=call_digest)
    try:
        status, answer = await _exchange(
            server, trust, token, outbound, protocol, body.get("id"), transport
        )
        if method == "tools/list" and answer is not None and "result" in answer:
            result = answer["result"]
            assert isinstance(result, dict)
            _catalogue(result, reads)
    except (ValueError, McpCallError, httpx.HTTPError, TimeoutError):
        return BufferedDoorReply(502)
    return BufferedDoorReply(status, answer, call_digest, audience)


async def _exchange(
    door: DoorServer,
    trust: ssl.SSLContext,
    token: str,
    outbound: bytes,
    protocol: str,
    request_id: JsonValue,
    transport: httpx.AsyncBaseTransport | None,
) -> tuple[int, dict[str, JsonValue] | None]:
    """Send only to the registered URL and buffer one bounded, stateless answer."""
    headers = mcp_headers(token)
    headers.update(
        {
            "MCP-Protocol-Version": protocol,
            "Content-Type": "application/json",
            "Accept-Encoding": "identity",
        }
    )
    async with (
        asyncio.timeout(30),
        httpx.AsyncClient(
            verify=trust, trust_env=False, follow_redirects=False, timeout=30, transport=transport
        ) as http,
        http.stream("POST", door.url, content=outbound, headers=headers) as upstream,
    ):
        status = upstream.status_code
        if "mcp-session-id" in upstream.headers:
            raise ValueError("stateful receiver")
        if status != 200 and not (request_id is None and status in (202, 204)):
            raise ValueError("unexpected receiver response")
        data = await read_bounded_response(upstream, limit=MAX_RESPONSE_BYTES)
        if request_id is None:
            if data:
                raise ValueError("notification response carried content")
            return status, None
        media_type = upstream.headers.get("content-type", "").partition(";")[0].strip().lower()
        return status, _response_envelope(data, media_type, request_id)
