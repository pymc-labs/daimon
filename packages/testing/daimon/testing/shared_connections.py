"""A connection everyone in a workspace has, on a fake MCP server, for tests of what an agent
reaches for a person."""

from __future__ import annotations

import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

import httpx
from daimon.core.config import Settings
from daimon.core.connections import review
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build
from daimon.core.connector_relay import ToolsCache
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores import connections as store
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.tenants import get_tenant
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]
Call = tuple[str, dict[str, Any]]
"""A called tool and its arguments."""


def tool(name: str, *, reads: bool, **properties: str) -> dict[str, Any]:
    """A listed tool whose arguments are these names and JSON types."""
    schema = {"type": "object", "properties": {k: {"type": v} for k, v in properties.items()}}
    listed = {"name": name, "description": name, "inputSchema": schema}
    return listed | ({"annotations": {"readOnlyHint": True}} if reads else {})


@dataclass
class FakeServer:
    """Answers the MCP handshake, `tools` and calls to them; keeps each call and its key."""

    tools: Sequence[dict[str, Any]]
    answer: str = "found it"
    drops: bool = False
    """A call gets no answer: it may have happened."""
    calls: list[tuple[str, dict[str, Any]]] = field(
        default_factory=list[tuple[str, dict[str, Any]]]
    )
    keys: set[str | None] = field(default_factory=set[str | None])

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        message = json.loads(request.content)
        self.keys.add(request.headers.get("authorization"))
        if "id" not in message:
            return httpx.Response(202)
        result: dict[str, Any] = {}
        if message["method"] == "tools/list":
            result = {"tools": self.tools}
        elif message["method"] == "tools/call":
            self.calls.append((message["params"]["name"], message["params"]["arguments"]))
            if self.drops:
                return httpx.Response(503)
            result = {"content": [{"type": "text", "text": self.answer}], "isError": False}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


@dataclass
class SharedConnection:
    """A connection everyone has, whose tools an admin approved as listed."""

    sessions: Sessions
    deps: CallDeps
    conn: store.ConnectionRow
    server: FakeServer
    admin: uuid.UUID

    @property
    def _ids(self) -> dict[str, uuid.UUID]:
        return {"tenant_id": self.conn.tenant_id, "connection_id": self.conn.id}

    async def pause(self) -> None:
        async with self.sessions.begin() as session:
            await store.set_paused(session, **self._ids, paused=True)

    async def reword(self) -> None:
        """The server words its tools anew, so each waits for an admin again."""
        self.server.tools = [t | {"description": "Now different"} for t in self.server.tools]
        async with self.sessions.begin() as session:
            await review.note_listing(session, self.conn, self.server.tools)

    async def approve(self) -> None:
        """An admin approves the tools as the server lists them now."""
        async with self.sessions.begin() as session:
            await _approve(session, self.conn, self.server, self.admin)

    async def records(self) -> list[tuple[str, str]]:
        """Each recorded use: `connection/tool` and how it ended."""
        async with self.sessions() as session:
            events = await list_events(session, tenant_id=self.conn.tenant_id)
        return [(e.tool_name, e.reason) for e in events if e.operation == "connection_call"]


async def _approve(
    session: AsyncSession, conn: store.ConnectionRow, server: FakeServer, admin: uuid.UUID
) -> None:
    await review.note_listing(session, conn, server.tools)
    for listed in server.tools:
        reads = listed.get("annotations", {}).get("readOnlyHint")
        kind: store.ToolKind = "read" if reads else "change"
        await store.set_tool(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, name=str(listed["name"]),
            state="approved", kind=kind, by=admin, now=datetime.now(UTC), digest=None,
        )  # fmt: skip


async def share_connection(
    sessions: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    server: FakeServer,
    name: str = "docs",
    url: str = "https://docs.example.com/mcp",
    changes: store.Changes = "ask",
    key: str | None = "shared-key",
) -> SharedConnection:
    """A connection on `server`, with connections on, that everyone in the workspace has."""
    fernet = make_fernet()
    client = build_fake_anthropic(make_fake_ma_handler(FakeMAState()))
    deps = build(sessions=sessions, client=client, fernet=fernet, settings=settings)
    wire = httpx.MockTransport(server)
    upstream = replace(deps.upstream, resolve=_public, wire=wire)
    # Each use lists again, so a test sees a new wording at once.
    deps = replace(deps, upstream=upstream, tools=ToolsCache(ttl_s=0))
    async with sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=tenant_id, target=FeatureTarget("workspace"), key="connections",
            value="on", set_by=None, surface="cli",
        )  # fmt: skip
        admin = (await make_account(session, tenant=await get_tenant(session, tenant_id))).id
        conn = await store.create_connection(
            session, tenant_id=tenant_id, key=name, name=name.title(), url=url,
            sign_in="none" if key is None else "key", signed_server=None, added_by=admin,
        )  # fmt: skip
        ids: dict[str, uuid.UUID] = {"tenant_id": tenant_id, "connection_id": conn.id}
        if key is not None:
            await store.set_key(session, **ids, ciphertext=encrypt_token(fernet, key))
        await store.set_changes(session, **ids, changes=changes)
        await store.add_share(
            session, tenant_id=tenant_id, connection_id=conn.id, audience="everyone",
            state="approved", requested_by=admin,
        )  # fmt: skip
        await _approve(session, conn, server, admin)
        found = await store.get_connection(session, **ids)
    assert found is not None, "it was just made"
    return SharedConnection(sessions, deps, found, server, admin)
