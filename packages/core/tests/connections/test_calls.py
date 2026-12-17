"""Using a connection: every path decides first, dials only when allowed, and records how it
ended (the connection and tool, who asked, never the arguments or the result)."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime

import httpx
import pytest
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import review
from daimon.core.connections.access import reachable
from daimon.core.connections.calls import (
    OPERATION,
    CallDeps,
    CallReason,
    call,
    list_knowledge,
    list_tools,
    read_knowledge,
    read_skill,
    record,
)
from daimon.core.connections.model import Person
from daimon.core.connections.personal_route import NotYetRoute
from daimon.core.connections.upstream import Refused, UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.stores import connections as store
from daimon.core.stores.security_audit import list_events
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
URL = "https://docs.example.com/mcp"
SKILL_MD = b"---\nname: notes\ndescription: Take notes\n---\nWrite things down.\n"
SKILL_URI = "skill://notes/SKILL.md"
TOOLS = [
    {
        "name": "search",
        "description": "Find pages",
        "inputSchema": {"type": "object"},
        "annotations": {"readOnlyHint": True},
    },
    {"name": "delete", "description": "Remove a page", "inputSchema": {"type": "object"}},
]


class Server:
    """A fake connection: answers the handshake, tools, skills and knowledge; keeps what it
    was asked."""

    def __init__(self) -> None:
        self.methods: list[str] = []
        self.arguments: list[object] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        message = json.loads(request.content)
        method = message["method"]
        self.methods.append(method)
        if method == "notifications/initialized":
            return httpx.Response(202)
        result: dict[str, object] = {}
        match method:
            case "tools/list":
                result = {"tools": TOOLS}
            case "tools/call":
                self.arguments.append(message["params"]["arguments"])
                result = {"content": [{"type": "text", "text": "found it"}], "isError": False}
            case "server/discover":
                result = {
                    "supportedVersions": ["2026-07-28"],
                    "capabilities": {
                        "resources": {},
                        "extensions": {"io.modelcontextprotocol/skills": {}},
                    },
                }
            case "skills/list":
                digest = f"sha256:{hashlib.sha256(SKILL_MD).hexdigest()}"
                result = {
                    "skills": [
                        {
                            "uri": SKILL_URI,
                            "frontmatter": {"name": "notes", "description": "Take notes"},
                            "resources": [
                                {"uri": SKILL_URI, "digest": digest, "size": len(SKILL_MD)}
                            ],
                        }
                    ]
                }
            case "resources/list":
                result = {"resources": [{"uri": "docs://faq", "name": "FAQ"}, {"uri": SKILL_URI}]}
            case "resources/read":
                uri = message["params"]["uri"]
                body = SKILL_MD.decode() if uri == SKILL_URI else "Ask us anything."
                result = {"contents": [{"uri": uri, "text": body}]}
            case _:
                pass
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


class Scene:
    """A workspace with the person who added a connection, a colleague and the server."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], server: Server) -> None:
        self.sessions = sessions
        self.server = server
        self.deps = CallDeps(
            upstream=UpstreamDeps(
                sessions=sessions,
                fernet=make_fernet(),
                identity=McpIdentitySettings(),
                route=NotYetRoute(),
                clock=lambda: NOW,
                resolve=_public,
                wire=httpx.MockTransport(server),
            ),
            tools=ToolsCache(),
            app_root_url="https://daimon.example.com",
        )

    async def build(self, *, sign_in: store.SignIn = "none") -> None:
        async with self.sessions.begin() as session:
            tenant = await make_tenant(session)
            adder = await make_account(session, tenant=tenant)
            colleague = await make_account(session, tenant=tenant)
            self.conn = await store.create_connection(
                session,
                tenant_id=tenant.id,
                key="docs",
                name="Docs",
                url=URL,
                sign_in=sign_in,
                signed_server=None,
                added_by=adder.id,
            )
        self.adder = Person(tenant.id, adder.id, "discord", "u-1", "g-1")
        self.colleague = Person(tenant.id, colleague.id, "discord", "u-2", "g-1")

    async def share_with_everyone(self) -> None:
        async with self.sessions.begin() as session:
            await store.add_share(
                session,
                tenant_id=self.conn.tenant_id,
                connection_id=self.conn.id,
                audience="everyone",
                state="approved",
                requested_by=self.adder.account_id,
            )

    async def approve(self, tool: str, kind: store.ToolKind) -> None:
        """An admin approves a tool, which exists once a listing has recorded it."""
        await list_tools(self.deps, self.adder, await self.reach(self.adder))
        async with self.sessions.begin() as session:
            await store.set_tool(
                session,
                tenant_id=self.conn.tenant_id,
                connection_id=self.conn.id,
                name=tool,
                state="approved",
                kind=kind,
                by=self.adder.account_id,
                now=NOW,
            )

    async def reach(self, person: Person):
        (found,) = await reachable(self.sessions, person, now=NOW)
        return found

    async def records(self) -> list[tuple[str, str]]:
        async with self.sessions() as session:
            events = await list_events(session, tenant_id=self.conn.tenant_id)
        return sorted((e.tool_name, e.reason) for e in events)


@pytest.mark.parametrize(
    ("reason", "outcome", "tool", "tool_name"),
    [
        ("ran", "allowed", "search", "docs/search"),
        ("reads_only", "denied", "delete", "docs/delete"),
        ("failed", "error", "search", "docs/search"),
        ("not_shared", "denied", None, "docs"),
    ],
)
async def test_a_call_is_recorded_with_its_outcome_and_no_arguments(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    reason: CallReason,
    outcome: str,
    tool: str | None,
    tool_name: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
    person = Person(tenant.id, account.id, "discord", "u1")

    await record(committing_sessionmaker, person, connection_key="docs", tool=tool, reason=reason)

    async with committing_sessionmaker() as session:
        (event,) = await list_events(session, tenant_id=tenant.id)
    assert (event.operation, event.tool_name) == (OPERATION, tool_name)
    assert (event.outcome, event.reason) == (outcome, reason)
    assert (event.account_id, event.agent_id) == (account.id, None), "no agent is involved"


@pytest.fixture
def scene(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Scene:
    return Scene(committing_sessionmaker, Server())


async def test_a_call_runs_through_the_gate_and_is_recorded_without_its_arguments(
    scene: Scene,
) -> None:
    await scene.build()

    ran = await call(scene.deps, scene.adder, "docs", "search", {"query": "secret plans"})
    changed = await call(scene.deps, scene.adder, "docs", "delete", {"page": "home"})

    assert isinstance(ran, dict) and ran["content"] == [{"type": "text", "text": "found it"}], (
        f"the server's result passes through, got {ran!r}"
    )
    assert isinstance(changed, Refused) and "only lets people read" in changed.text, (
        f"a change under reads is refused, got {changed!r}"
    )
    assert scene.server.arguments == [{"query": "secret plans"}], "the refused call never left"
    assert await scene.records() == [("docs/delete", "reads_only"), ("docs/search", "ran")]
    async with scene.sessions() as session:
        events = await list_events(session, tenant_id=scene.conn.tenant_id)
    assert "secret plans" not in repr(events), "the record holds no arguments"


async def test_a_call_that_the_gate_refuses_never_reaches_the_server_and_is_recorded(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    stranger = Person(uuid.uuid4(), uuid.uuid4(), "discord", "u-9", "g-1")

    waiting = await call(scene.deps, scene.colleague, "docs", "search", {})
    guessed = await call(scene.deps, scene.colleague, "docs", "nothing", {})
    outsider = await call(scene.deps, stranger, "docs", "search", {})
    async with scene.sessions.begin() as session:
        await store.set_paused(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id, paused=True
        )
    paused = await call(scene.deps, scene.colleague, "docs", "search", {})

    assert [type(r) for r in (waiting, guessed, outsider, paused)] == [Refused] * 4
    assert "waiting for an admin" in waiting.text and "is paused" in paused.text  # type: ignore[union-attr]
    assert "tools/call" not in scene.server.methods, "no refused call was dialled"
    # The stranger belongs to no workspace here, so only their refusal has no row to join.
    reasons = [reason for _, reason in await scene.records()]
    assert reasons == ["no_such_tool", "paused", "tool_waiting"], f"recorded {reasons!r}"


async def test_a_listing_is_cached_for_the_person_and_offers_only_approved_tools(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    await scene.approve("search", "read")
    reach = await scene.reach(scene.colleague)

    first = await list_tools(scene.deps, scene.colleague, reach)
    second = await list_tools(scene.deps, scene.colleague, reach)

    assert [t.name for t in first] == ["search"] and first == second  # type: ignore[union-attr]
    assert scene.server.methods.count("tools/list") == 1, "the second listing came from the cache"
    assert review.ASK_FIRST not in first[0].description  # type: ignore[index]


async def test_a_person_connection_without_a_sign_in_says_where_to_sign_in(scene: Scene) -> None:
    await scene.build(sign_in="person")

    refused = await call(scene.deps, scene.adder, "docs", "search", {})

    assert isinstance(refused, Refused)
    assert refused.text.startswith("Sign in to Docs first: https://daimon.example.com/")
    assert refused.text.endswith(". Then call again.")
    assert await scene.records() == [("docs/search", "sign_in_needed")]


async def test_skills_and_knowledge_follow_review_and_never_open_a_held_skill(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()

    held = await read_skill(scene.deps, scene.colleague, "docs", "notes")
    async with scene.sessions.begin() as session:
        await store.set_skill(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id,
            uri=SKILL_URI, state="approved",
        )  # fmt: skip
    approved = await read_skill(scene.deps, scene.colleague, "docs", "notes")
    via_knowledge = await read_knowledge(scene.deps, scene.colleague, "docs", SKILL_URI)
    faq = await read_knowledge(scene.deps, scene.colleague, "docs", "docs://faq")
    listed = await list_knowledge(scene.deps, scene.colleague, await scene.reach(scene.colleague))

    assert isinstance(held, Refused) and "waiting for an admin" in held.text
    assert approved == SKILL_MD.decode(), "an approved skill is read"
    assert isinstance(via_knowledge, Refused), "a skill's file is no knowledge"
    assert faq == "Ask us anything."
    assert listed == [("FAQ", "docs://faq")], f"knowledge lists no skill files, got {listed!r}"
    assert [r for _, r in await scene.records()] == ["ran", "ran", "skill_waiting", "skill_waiting"]
