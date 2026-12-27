"""The other end of a connection: an MCP server that wants no sign-in, a key or a person's own.

Its answers are shaped on a public server that wants no sign-in, recorded by
`probes/read/mcp_public_server.py`: each answer is one event of an event stream, a
notification is answered 202 with no body, no session id is sent, the tools come in one
page, and a result has `content`, `structuredContent` and `isError`. Observed: those keys, the
protocol version and the server's capabilities. Synthetic: every name and text.
"""

from __future__ import annotations

import gzip
import json
import uuid
from dataclasses import dataclass, field
from typing import Final, Literal
from urllib.parse import parse_qs, urlsplit

import httpx
from daimon.core._models import CredentialRequest, TaskContinuation
from daimon.core.connections import connect
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Step
from daimon.core.stores import mcp_oauth_flows as flows
from daimon.core.stores.credential_requests import peek_credential_request
from daimon.core.stores.domain import CredentialRequestRow
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

URL: Final = "https://mcp.tracker.example.com/mcp"
AUTH: Final = "https://auth.example.com"
KEY: Final = "sk-very-secret"
PROTOCOL_VERSION: Final = "2025-06-18"
CAPABILITIES: Final = {
    "logging": {},
    "prompts": {"listChanged": True},
    "resources": {"subscribe": False, "listChanged": True},
    "tools": {"listChanged": True},
}
Wants = Literal["none", "key", "person"]


def tool(name: str, *, reads: bool = False, words: str = "Does it") -> dict[str, object]:
    return {
        "name": name,
        "description": words,
        "inputSchema": {"type": "object"},
        "annotations": {"readOnlyHint": reads},
    }


@dataclass
class ConnectionServer:
    """An `httpx.MockTransport` handler for the server at `URL` and its sign-in pages at `AUTH`."""

    wants: Wants = "none"
    tools: list[dict[str, object]] = field(
        default_factory=lambda: [tool("find_bug", reads=True), tool("file_bug")]
    )
    answer: httpx.Response | Exception | None = None
    """What every request gets instead."""
    issuer: str = AUTH
    """The sign-in server the MCP server names, and the address its metadata is read from."""
    says: str | None = None
    """What that metadata calls itself, when it is not `issuer`: a server naming another's."""
    instructions: str | None = None
    """What the server tells of using it when it opens, as the public one does."""

    def __call__(self, request: httpx.Request) -> httpx.Response:
        """Like a real server, it compresses a body that has one when the caller accepts gzip."""
        answer = self._answer(request)
        if "gzip" not in request.headers.get("accept-encoding", "") or not answer.content:
            return answer
        headers = {k: v for k, v in answer.headers.items() if k.lower() != "content-length"}
        return httpx.Response(
            answer.status_code,
            headers={**headers, "content-encoding": "gzip"},
            content=gzip.compress(answer.content),
        )

    def _answer(self, request: httpx.Request) -> httpx.Response:
        if isinstance(self.answer, Exception):
            raise self.answer
        if self.answer is not None:
            return self.answer
        if request.headers["host"] == urlsplit(self.issuer).hostname:
            ends = {
                "authorization_endpoint": f"{AUTH}/authorize",
                "token_endpoint": f"{AUTH}/t",
            }
            return httpx.Response(
                200,
                json={
                    "issuer": self.says or self.issuer,
                    "registration_endpoint": f"{AUTH}/r",
                    **ends,
                },
            )
        if "/.well-known/" in request.url.path:
            if self.wants != "person":
                return httpx.Response(404)
            return httpx.Response(
                200, json={"resource": URL, "authorization_servers": [self.issuer]}
            )
        given = request.headers.get("authorization")
        if self.wants != "none" and given != f"Bearer {'at' if self.wants == 'person' else KEY}":
            return httpx.Response(401)
        if request.method != "POST":
            return httpx.Response(405)
        message = json.loads(request.content)
        if "id" not in message:
            return httpx.Response(202, headers={"content-type": "application/json"})
        method = message["method"]
        result: dict[str, object] = {}
        if method == "initialize":
            result = {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": CAPABILITIES,
                "serverInfo": {"name": "Tracker", "version": "1.0.0"},
                **({"instructions": self.instructions} if self.instructions else {}),
            }
        elif method == "tools/list":
            result = {"tools": self.tools}
        elif method == "tools/call":
            said = f"Done {message['params']['name']}."
            result = {
                "content": [{"type": "text", "text": said}],
                "structuredContent": {"result": said},
                "isError": False,
            }
        reply = {"jsonrpc": "2.0", "id": message["id"], "result": result}
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=f"event: message\ndata: {json.dumps(reply)}\n\n".encode(),
        )


async def public_address(_host: str, _port: int) -> str:
    """A resolver that finds every name on the public internet."""
    return "93.184.216.34"


async def finish_sign_in(deps: CallDeps, link: str) -> Step:
    """The person signs in behind the link a press gave them, and comes back."""
    state = parse_qs(urlsplit(link).query)["state"][0]
    async with deps.upstream.sessions.begin() as session:
        flow = await flows.save_flow_client(
            session,
            state=state,
            client_id="cid",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            token_endpoint=f"{AUTH}/t",
            authorization_endpoint=f"{AUTH}/authorize",
            resource=None,
            scope=None,
        )
        assert flow is not None
        row = await peek_credential_request(session, token=flow.request_token)
    assert row is not None
    wire = httpx.MockTransport(lambda _r: httpx.Response(200, json={"access_token": "at"}))
    async with httpx.AsyncClient(transport=wire) as http:
        return await connect.signed_in(
            deps, http, flow=flow, row=row, code="c", configured_client=False
        )


async def request_cards(session: AsyncSession) -> list[CredentialRequestRow]:
    """Every card a person was asked with, oldest first."""
    rows = await session.scalars(select(CredentialRequest).order_by(CredentialRequest.created_at))
    return [CredentialRequestRow.model_validate(row) for row in rows]


async def ready_turns(session: AsyncSession) -> list[tuple[uuid.UUID, str | None, str | None]]:
    """The turns the wake poller starts next: for whom, in which thread, with which words."""
    rows = await session.scalars(
        select(TaskContinuation).where(TaskContinuation.available_at.is_not(None))
    )
    return [(r.requester_account_id, r.thread_id, r.requested_work) for r in rows]


__all__ = [
    "AUTH",
    "KEY",
    "URL",
    "ConnectionServer",
    "Wants",
    "finish_sign_in",
    "public_address",
    "ready_turns",
    "request_cards",
    "tool",
]
