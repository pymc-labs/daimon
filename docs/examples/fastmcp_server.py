"""An MCP server on FastMCP behind Daimon's door: the same two checks as `signed_server.py`,
wired into a framework.

Install:  pip install fastmcp \\
          "daimon-door @ git+https://github.com/pymc-labs/daimon@<commit>#subdirectory=packages/door"
Run:      SERVER_NAME=tools SERVER_WORKSPACE=discord:<guild id> \\
          SIGNED_SERVER_PUBLIC_KEY='<the public key Daimon gave you>' python fastmcp_server.py

`behind_the_door` is the part to copy, with its HTTP middleware, bearer check and tool
middleware. The HTTP middleware reads at most 1,000,000 body bytes (413 beyond) and the
JSON-RPC method they name. FastMCP's bearer check runs `Door.token` on every request with that
method (a refusal is a 401). The tool middleware runs `Door.call` on every tool call (a refusal
is an error result, and the tool does not run). The method is read from the body because
FastMCP answers `initialize` without its middleware and lists its tools through it while
running a call. A tool reads the checked document from
`DOCUMENT`; a write gets exactly the arguments Daimon approved and answers with a `receipt`.
Each tool must say whether it only reads (`readOnlyHint`, the annotation Daimon sorts tools by):
a tool that does not, or that says it only reads and is destructive, stops the server from
being built, so an unmarked tool is never taken as a read or as a write. Which writes need a
person to ask for them in chat is declared with each tool's kind: no hint says it.
FastMCP reads the JSON-RPC envelope itself, after the token is checked, so the answer to an
envelope it cannot read is FastMCP's.

It keeps spent token ids in memory, which is for a demonstration only: a real server keeps them
in one table every process shares (`daimon_door.SpentIds`).
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from contextvars import ContextVar
from typing import Any, Literal

from daimon_door import (
    Document,
    Door,
    Identity,
    MemorySpentIds,
    Placed,
    Refused,
    SpentIds,
    ToolKind,
    request_method,
    write_result,
)
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken, TokenVerifier
from fastmcp.server.dependencies import get_access_token, get_http_request
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import Tool
from fastmcp.tools.base import ToolResult
from mcp.types import CallToolRequestParams, CallToolResult, ContentBlock, ToolAnnotations
from pydantic import ConfigDict, InstanceOf
from starlette.middleware import Middleware as HttpMiddleware
from starlette.requests import ClientDisconnect, Request
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

DOCUMENT: ContextVar[Document] = ContextVar("document")
"""The checked audience document of the tool call running now."""
METHOD: ContextVar[str] = ContextVar("method", default="")
"""The JSON-RPC method of the request being checked; `""` when its body names none."""
MAX_BODY = 1_000_000
"""The most request body bytes read before the token is checked."""
CHECK_FAILED = "Nothing was done: Daimon's signed call could not be checked."
NOT_APPROVED = "Nothing changed: this change was not approved as sent."


class DoorAccess(AccessToken):
    """FastMCP's access token, carrying the identity the door verified."""

    model_config = ConfigDict(arbitrary_types_allowed=True)
    identity: InstanceOf[Identity]


class DoorAuth(TokenVerifier):
    """FastMCP's bearer check, over `Door.token` with the request's method: a refused token is
    FastMCP's 401."""

    def __init__(self, door: Door) -> None:
        super().__init__()
        self.door = door

    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            # FastMCP took one "Bearer " off the header: put one back, so a repeated one is refused.
            identity = await self.door.token(f"Bearer {token}", METHOD.get())
        except Refused:
            return None
        # No `expires_at`: the door has checked `exp` against its own clock.
        return DoorAccess(
            token=token, client_id=identity.issuer, scopes=[], expires_at=None, identity=identity
        )

    def get_middleware(self) -> list[HttpMiddleware]:
        return [HttpMiddleware(RequestMethod), *super().get_middleware()]


class RequestMethod:
    """Reads the request's body and answers 413 as soon as the bytes received pass `MAX_BODY`,
    reading nothing more; the chunk that passes it has already been received. It sets `METHOD`
    from the body's JSON-RPC method for FastMCP's bearer check, which runs inside it. FastMCP
    then gets the same bytes, once. A client that leaves mid-upload gets no answer. A
    body whose method cannot be read is checked as no tool call."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        data = bytearray()
        try:
            async for part in Request(scope, receive).stream():
                if len(part) > MAX_BODY - len(data):
                    await Response(status_code=413)(scope, receive, send)
                    return
                data.extend(part)
        except ClientDisconnect:
            return
        body = bytes(data)
        method, null_meta = request_method(body)
        # FastMCP reads a null `_meta` as none; `DoorMiddleware` hands `Door.call` what was sent.
        Request(scope).state.null_meta = null_meta
        sent = False

        async def replay() -> Message:  # the body once, as read; then the client's own messages
            nonlocal sent
            if sent:
                return await receive()
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        reset = METHOD.set(method)
        try:
            await self.app(scope, replay, send)
        finally:
            METHOD.reset(reset)


class DoorMiddleware(Middleware):
    """`Door.call` on every tool call, before the tool reads its arguments."""

    def __init__(self, door: Door) -> None:
        super().__init__()
        self.door = door

    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        token = get_access_token()
        if not isinstance(token, DoorAccess):
            raise ToolError(CHECK_FAILED)
        request = context.fastmcp_context and context.fastmcp_context.request_context
        meta = request.meta if request else None
        params: dict[str, Any] = {
            "name": context.message.name,
            "arguments": context.message.arguments,
        }
        if getattr(get_http_request().state, "null_meta", False):
            params["_meta"] = None  # sent as null: refused as such
        elif meta is not None:  # `_meta` only when the call sent one
            # A model on FastMCP 3, a plain dict on FastMCP 4.
            params["_meta"] = (meta if isinstance(meta, dict) else meta.model_extra) or {}
        try:
            call = self.door.call(token.identity, params)
            call = self.door.recheck(call, call.tool)
        except Refused as refused:  # an error result; the tool does not run
            raise ToolError(NOT_APPROVED if refused.stage == "approval" else CHECK_FAILED) from None
        # A write runs on exactly the approved arguments, whatever the request's own held.
        message = context.message.model_copy(update={"arguments": call.arguments})
        reset = DOCUMENT.set(call.document)
        try:
            return await call_next(context.copy(message=message))
        finally:
            DOCUMENT.reset(reset)


class Receipt(ToolResult):
    """A write's answer exactly as `write_result` makes it: a plain FastMCP result cannot be an
    error that also carries `_meta`, which an unconfirmed write needs."""

    answer: CallToolResult | None = None

    def to_mcp_result(
        self,
    ) -> list[ContentBlock] | tuple[list[ContentBlock], dict[str, object]] | CallToolResult:
        return self.answer or super().to_mcp_result()


def receipt(
    text: str,
    *,
    outcome: Literal["done", "failed", "unconfirmed"] = "done",
    link: str | None = None,
) -> Receipt:
    """A write's answer: a receipt only, never data (`daimon_door.write_result`)."""
    answer = CallToolResult.model_validate(write_result(text, outcome=outcome, link=link))
    made = Receipt(content=answer.content)  # ToolResult's own __init__ takes no other field
    made.answer = answer
    return made


def behind_the_door(
    name: str,
    keys: str,
    spent: SpentIds,
    tools: tuple[tuple[Tool, ToolKind], ...],
    *,
    workspace: str,
    issuer: str = "daimon",
    clock: Callable[[], float] = time.time,
) -> FastMCP:
    """A FastMCP server named `name` with each tool's kind, serving `workspace`."""
    if type(tools) is not tuple:
        raise ValueError("tools takes a plain tuple of tool and kind pairs")
    framework_tools: list[Tool] = []
    declarations: list[tuple[str, ToolKind]] = []
    for pair in tools:
        if type(pair) is not tuple or len(pair) != 2:
            raise ValueError("each tool takes a plain pair of tool and kind")
        tool, kind = pair
        if not isinstance(tool, Tool):
            raise ValueError("each tool must be a FastMCP tool")
        hints = tool.annotations or ToolAnnotations()
        if not isinstance(hints.read_only_hint, bool):
            raise ValueError(f"{tool.name} must say whether it only reads (readOnlyHint)")
        if hints.read_only_hint and hints.destructive_hint:
            raise ValueError(f"{tool.name} says it only reads and that it is destructive")
        if hints.read_only_hint != (kind == "read"):
            raise ValueError(f"{tool.name} has a readOnlyHint that disagrees with its kind")
        framework_tools.append(tool)
        declarations.append((tool.name, kind))
    door = Door(
        name,
        keys,
        workspace=workspace,
        spent=spent,
        tools=tuple(declarations),
        issuer=issuer,
        clock=clock,
    )
    return FastMCP(
        name, auth=DoorAuth(door), middleware=[DoorMiddleware(door)], tools=framework_tools
    )


# --- Your own tools: replace these with yours ---------------------------------------------------

NOTES = [
    {"space": "support", "text": "Refunds over 100 need a second person."},
    {"space": "sales", "text": "Renewal call with the Acme team on Friday."},
]
PUBLISHED: list[str] = []


def open_spaces() -> set[str]:
    """The Spaces Daimon opened for this call: only a placed call opens any. Spaces off, a call
    Daimon could not place, and a room outside every Space open none."""
    place = DOCUMENT.get().place
    return {space.name for space in place.spaces} if isinstance(place, Placed) else set()


def search_notes() -> str:
    """Search the notes your Spaces open to you."""
    opened = open_spaces()  # your own rule: a note opens with its Space
    found = [note["text"] for note in NOTES if note["space"] in opened]
    return "\n".join(found) or "Nothing in the Spaces open to you here."


def add_note(space: str, text: str) -> Receipt:
    """Add a note to one of your Spaces: its name and the text."""
    if space not in open_spaces():
        return receipt("Nothing changed: that Space is not open to you here.", outcome="failed")
    NOTES.append({"space": space, "text": text})
    # When a write's outcome cannot be known (a service's answer was lost), answer
    # receipt(..., outcome="unconfirmed").
    return receipt(f"Added note {len(NOTES)}.")


def publish_note(space: str, text: str) -> Receipt:
    """Publish a note of one of your Spaces on the public board: its name and the text. A person
    must ask for it in chat."""
    if space not in open_spaces():
        return receipt("Nothing changed: that Space is not open to you here.", outcome="failed")
    PUBLISHED.append(text)
    return receipt(f"Published note {len(PUBLISHED)}.")


WRITE = ToolAnnotations(read_only_hint=False, destructive_hint=False)
TOOLS = (
    (Tool.from_function(search_notes, annotations=ToolAnnotations(read_only_hint=True)), "read"),
    (Tool.from_function(add_note, annotations=WRITE), "write"),
    (Tool.from_function(publish_note, annotations=WRITE), "needs_a_person"),
)


if __name__ == "__main__":
    server = behind_the_door(
        os.environ["SERVER_NAME"],
        os.environ["SIGNED_SERVER_PUBLIC_KEY"],
        MemorySpentIds(),
        TOOLS,
        workspace=os.environ["SERVER_WORKSPACE"],
    )
    server.run(transport="http", port=int(os.environ.get("PORT", "8080")), stateless_http=True)
