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
import jwt
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import McpIdentitySettings, Settings, SignedIdentityServer
from daimon.core.connections import review
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build
from daimon.core.connector_relay import ToolsCache
from daimon.core.github_credentials import encrypt_token
from daimon.core.mcp_identity import encode_seed, generate_signing_key
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import connection_moves
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.spaces import named_space_id, put_named_spaces
from daimon.core.stores.tenants import get_tenant
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]
Call = tuple[str, dict[str, Any]]
"""A called tool and its arguments."""

#: What happens to a tool of each level and kind, by who calls it and how: by its own name, with
#: `use_tool` or `make_change`; for an agent with its person there, or `alone`; in a workflow's
#: run, `approved` by a person or not; and where Daimon only reads for someone.
WAYS = (
    "app direct", "app use_tool", "app make_change",
    "agent use_tool", "agent make_change", "alone use_tool", "alone make_change",
    "approved run", "alone run", "alone read",
)  # fmt: skip
_ASKS, _NOBODY, _BY_NAME = "needs_make_change", "nobody_here", "needs_own_name"
_CODES: dict[tuple[store.Level | None, store.ToolKind], list[str]] = {
    ("none", "read"): ["tool_off"] * 10,
    ("none", "change"): ["tool_off"] * 10,
    ("ask", "read"): [
        "ran", "ran", "ran", _ASKS, "ran", _NOBODY, _NOBODY, "ran", _NOBODY, _NOBODY,
    ],
    ("ask", "change"): [
        "ran", _ASKS, "ran", _ASKS, "ran", _NOBODY, _NOBODY, "ran", _NOBODY, _NOBODY,
    ],
    ("full", "read"): ["ran"] * 10,
    ("full", "change"): [
        "ran", _BY_NAME, "ran", "ran", "ran", "ran", "ran", "ran", "ran", _NOBODY,
    ],
}  # fmt: skip
# With no level of an admin's, a read has full access and a change asks first.
_CODES[None, "read"], _CODES[None, "change"] = _CODES["full", "read"], _CODES["ask", "change"]
LEVEL_TABLE = {tool: dict(zip(WAYS, codes, strict=True)) for tool, codes in _CODES.items()}


def tool(name: str, *, reads: bool, **properties: str) -> dict[str, Any]:
    """A listed tool whose arguments are these names and JSON types."""
    schema = {"type": "object", "properties": {k: {"type": v} for k, v in properties.items()}}
    listed = {"name": name, "description": name, "inputSchema": schema}
    return listed | ({"annotations": {"readOnlyHint": True}} if reads else {})


async def share_with_an_unread_space(sessions: Sessions, conn: store.ConnectionRow) -> None:
    """Spaces are on and the connection is shared with one, and Daimon holds no facts now to say
    who belongs to it."""
    named = from_yaml_spaces({"north": {"member_roles": ["710000000000000001"]}})
    async with sessions.begin() as session:
        tenant_id = conn.tenant_id
        policy = TenantAccessPolicy.model_validate(named)
        await set_access_policy(session, tenant_id=tenant_id, policy=policy)
        await put_named_spaces(session, tenant_id=tenant_id, rooms={"north": ()})
        await set_feature_value(
            session, tenant_id=tenant_id, target=FeatureTarget("workspace"), key="spaces",
            value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=tenant_id, connection_id=conn.id, audience="space",
            space_id=named_space_id(tenant_id, "north"), requested_by=None,
        )  # fmt: skip


def moved_row(**given: Any) -> connection_moves.MoveRow:  # noqa: ANN401 - MoveRow's fields
    """The note of a server of an agent that became a connection."""
    fields: dict[str, Any] = {
        "tenant_id": uuid.UUID(int=1),
        "agent_id": "agent_1",
        "name": "docs",
        "agent_name": "helper",
        "url": "https://docs.example.com/mcp",
        "entry": {"toolsets": []},
        "safety": {},
        "connection_id": None,
        "own_connection_id": None,
        "moved_at": datetime(2030, 1, 1, tzinfo=UTC),
    }
    return connection_moves.MoveRow.model_validate(fields | given)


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


@dataclass
class PeopleServer(FakeServer):
    """An operator's signed server that answers per person: a tool named in `only` is listed for
    that user id alone, one in `private` never where others read the answer, and the instructions
    name who they are for. `down` answers nothing."""

    only: dict[str, str] = field(default_factory=dict[str, str])
    private: set[str] = field(default_factory=set[str])
    down: bool = False
    workflows: set[str | None] = field(default_factory=set[str | None])
    """The `workflow` claim of each request."""

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            return httpx.Response(503)
        token = request.headers["authorization"].removeprefix("Bearer ")
        claims = jwt.decode(token, options={"verify_signature": False})
        user = claims["sub"].partition(":")[2]
        self.workflows.add(claims.get("workflow"))
        message = json.loads(request.content)
        if message["method"] == "initialize":
            result: dict[str, Any] = {"instructions": f"instructions for {user}"}
        elif message["method"] == "tools/list":
            theirs = [t for t in self.tools if self.only.get(t["name"], user) == user]
            shared = claims.get("channel") is not None
            result = {"tools": [t for t in theirs if not (shared and t["name"] in self.private)]}
        else:
            return await super().__call__(request)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


@dataclass
class SharedConnection:
    """A connection everyone has, which an admin lets in without a question."""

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
            await store.set_paused(session, **self._ids, paused=True, by=self.admin)

    async def reword(self) -> None:
        """The server words its tools anew."""
        self.server.tools = [t | {"description": "Now different"} for t in self.server.tools]
        async with self.sessions.begin() as session:
            await review.note_listing(session, self.conn, self.server.tools)

    async def set_level(self, name: str, level: store.Level) -> None:
        async with self.sessions.begin() as session:
            await store.set_level(session, **self._ids, name=name, level=level)

    async def records(self) -> list[tuple[str, str]]:
        """Each recorded use: `connection/tool` and how it ended."""
        async with self.sessions() as session:
            events = await list_events(session, tenant_id=self.conn.tenant_id)
        return [(e.tool_name, e.reason) for e in events if e.operation == "connection_call"]


async def share_connection(
    sessions: Sessions,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    server: FakeServer,
    name: str = "docs",
    url: str = "https://docs.example.com/mcp",
    changes: store.Level = "ask",
    key: str | None = "shared-key",
    preapproved: bool = True,
) -> SharedConnection:
    """A connection on `server`, with connections on, that everyone in the workspace has:
    its reads with full access, its changes at the level `changes`. Without `preapproved` each
    person but its admin is asked first."""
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
            preapproved=preapproved,
        )  # fmt: skip
        ids: dict[str, uuid.UUID] = {"tenant_id": tenant_id, "connection_id": conn.id}
        if key is not None:
            await store.set_key(session, **ids, ciphertext=encrypt_token(fernet, key))
        await store.add_share(
            session, tenant_id=tenant_id, connection_id=conn.id, audience="everyone",
            requested_by=admin,
        )  # fmt: skip
        await review.note_listing(session, conn, server.tools)
        for listed in server.tools:
            if not listed.get("annotations", {}).get("readOnlyHint"):
                await store.set_level(session, **ids, name=str(listed["name"]), level=changes)
        found = await store.get_connection(session, **ids)
    assert found is not None, "it was just made"
    return SharedConnection(sessions, deps, found, server, admin)


async def share_people_server(
    sessions: Sessions, settings: Settings, *, tenant_id: uuid.UUID, server: PeopleServer
) -> SharedConnection:
    """The operator's `records` on `server`, as a connection everyone in the workspace has, with
    the rows an earlier release stored of whatever it listed for whom."""
    async with sessions() as session:
        tenant = await get_tenant(session, tenant_id)
    assert tenant is not None, "the workspace is made first"
    entry = SignedIdentityServer(
        name="records", url="https://records.example.com/mcp", issuer="daimon-test",
        audience="records", connection=True,
        workspaces=frozenset({f"{tenant.platform}:{tenant.external_id}"}),
    )  # fmt: skip
    key = SecretStr(encode_seed(generate_signing_key()))
    identity = McpIdentitySettings(signing_key=key, servers=[entry])
    settings = settings.model_copy(update={"mcp_identity": identity})
    client = build_fake_anthropic(make_fake_ma_handler(FakeMAState()))
    deps = build(sessions=sessions, client=client, fernet=make_fernet(), settings=settings)
    wire = httpx.MockTransport(server)
    deps = replace(deps, upstream=replace(deps.upstream, wire=wire), tools=ToolsCache(ttl_s=0))
    async with sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=tenant_id, target=FeatureTarget("workspace"), key="connections",
            value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await store.upsert_signed(
            session, tenant_id=tenant_id, server=entry.name, url=entry.url,
            answers_per_person=True, kept_to_spaces=False,
        )  # fmt: skip
        found = await store.list_connections(session, tenant_id=tenant_id)
        [conn] = [each for each in found if each.key == entry.name]
        await store.add_share(
            session, tenant_id=tenant_id, connection_id=conn.id, audience="everyone",
            requested_by=None,
        )  # fmt: skip
        them = next(iter(server.only.values()), "nobody")
        stored = review.with_instructions(server.tools, f"instructions for {them}")
        await store.note_tools(
            session, tenant_id=tenant_id, connection_id=conn.id, listed=review.tool_notes(stored)
        )
        admin = (await make_account(session, tenant=tenant)).id
    return SharedConnection(sessions, deps, conn, server, admin)
