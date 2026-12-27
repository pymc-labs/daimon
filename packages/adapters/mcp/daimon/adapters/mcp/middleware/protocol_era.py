"""Turn the stateless protocol revision back at the edge, so a client falls back to initialize.

The SDK sends any request whose ``MCP-Protocol-Version`` header is not a handshake
version down its stateless-revision path, whatever ``stateless_http`` says. There
FastMCP keeps the visibility rules ``IdentityMiddleware`` adds under the signed-in
account, for a day, instead of under the request. One request's rules then reach
the account's later and concurrent requests: an admin's tools outlive a demotion,
and one agent's hidden set applies to the same person's other agents.
``StripSessionIdMiddleware`` cannot help, as no session id is involved.

A request of that revision, named in the header or carried in the body's ``_meta``,
is answered with the SDK's own unsupported-version error. It lists the handshake
versions, so the SDK client reads "this server has an initialize" and falls back to
it, as it does against a server that never spoke the new revision. Nothing runs.

The signed-identity relay and the GitHub router are exempt, as for the session id:
they forward to a server that may speak the revision itself.
"""

from __future__ import annotations

import json
from typing import cast

from daimon.adapters.mcp.middleware.session_header import forwarded
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mcp.shared.inbound import ERROR_CODE_HTTP_STATUS
from mcp.types import PROTOCOL_VERSION_META_KEY, UNSUPPORTED_PROTOCOL_VERSION
from mcp.types.version import HANDSHAKE_PROTOCOL_VERSIONS

_VERSION_HEADER = b"mcp-protocol-version"
_MAX_BODY = 1_048_576


def _refusal(requested: str, request_id: object) -> Response:
    body = {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {
            "code": UNSUPPORTED_PROTOCOL_VERSION,
            "message": "Unsupported protocol version",
            "data": {"supported": list(HANDSHAKE_PROTOCOL_VERSIONS), "requested": requested},
        },
    }
    return Response(
        json.dumps(body, separators=(",", ":")),
        status_code=ERROR_CODE_HTTP_STATUS[UNSUPPORTED_PROTOCOL_VERSION],
        media_type="application/json",
    )


def _modern_body(decoded: object) -> tuple[str, object] | None:
    """(the revision, the request's id) when the body names the stateless revision."""
    if not isinstance(decoded, dict):
        return None
    message = cast("dict[str, object]", decoded)
    params = message.get("params")
    meta = cast("dict[str, object]", params).get("_meta") if isinstance(params, dict) else None
    if not isinstance(meta, dict) or PROTOCOL_VERSION_META_KEY not in meta:
        return None
    return str(cast("dict[str, object]", meta)[PROTOCOL_VERSION_META_KEY]), message.get("id")


def _decoded(body: bytes) -> object:
    """The body's JSON; None when it is not JSON, or nests deeper than Python reads."""
    try:
        return json.loads(body)
    except (ValueError, RecursionError):
        return None


class HandshakeEraOnlyMiddleware:
    def __init__(self, app: ASGIApp, *, path: str) -> None:
        self.app = app
        self.path = path

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or forwarded(str(scope["path"]))
            or not str(scope["path"]).rstrip("/").endswith(self.path)
        ):
            await self.app(scope, receive, send)
            return
        named = next((v for k, v in scope["headers"] if k.lower() == _VERSION_HEADER), None)
        requested = None if named is None else named.decode("latin-1")
        if requested is not None and requested not in HANDSHAKE_PROTOCOL_VERSIONS:
            await _refusal(requested, await _request_id(receive))(scope, receive, send)
            return
        if scope["method"] != "POST":
            await self.app(scope, receive, send)
            return
        # No header: the body can still name the revision. Read it, then replay it.
        messages: list[Message] = []
        size = 0
        while True:
            message = await receive()
            messages.append(message)
            size += len(message.get("body", b""))
            if (
                message["type"] != "http.request"
                or not message.get("more_body")
                or size > _MAX_BODY
            ):
                break
        if size <= _MAX_BODY:
            decoded = _decoded(b"".join(m.get("body", b"") for m in messages))
            if (found := _modern_body(decoded)) is not None:
                await _refusal(*found)(scope, receive, send)
                return
        replay = iter(messages)

        async def replayed() -> Message:
            return next(replay, None) or await receive()

        await self.app(scope, replayed, send)


async def _request_id(receive: Receive) -> object:
    """The id of the refused request, so the client can match the answer to it."""
    body = b""
    while True:
        message = await receive()
        body += message.get("body", b"")
        if (
            message["type"] != "http.request"
            or not message.get("more_body")
            or len(body) > _MAX_BODY
        ):
            break
    decoded = _decoded(body)
    return cast("dict[str, object]", decoded).get("id") if isinstance(decoded, dict) else None
