"""Using a connection: every path decides first, dials only when allowed, and records how it
ended (the connection and tool, who asked, never the arguments or the result)."""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import get_args

import httpx
import pytest
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import agents, calls, review
from daimon.core.connections.access import reachable
from daimon.core.connections.calls import (
    KNOWLEDGE_MAX_BYTES,
    NO_OWN_SIGN_IN,
    OPERATION,
    CallDeps,
    CallReason,
    call,
    end_sign_in,
    list_knowledge,
    list_tools,
    read_knowledge,
    read_skill,
    recent,
    record,
    sign_in_refusal,
    start_sign_in,
)
from daimon.core.connections.model import Actor, Deps, Person
from daimon.core.connections.personal_route import NotYetRoute
from daimon.core.connections.upstream import NeedsSignIn, Refused, UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.stores import connections as store
from daimon.core.stores.security_audit import append_event, list_events
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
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
        self.tools = TOOLS
        self.files = {SKILL_URI: SKILL_MD}
        self.read: list[str] = []
        self.answers: dict[str, httpx.Response] = {}
        """What a method answers instead, as a server that is down, refuses or sends junk."""
        self.changed_since_listed: dict[str, bytes] = {}

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        message = json.loads(request.content)
        method = message["method"]
        self.methods.append(method)
        if method == "notifications/initialized":
            return httpx.Response(202)
        if method in self.answers:
            return self.answers[method]
        result: dict[str, object] = {}
        match method:
            case "tools/list":
                result = {"tools": self.tools}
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
                resources = [
                    {
                        "uri": uri,
                        "digest": f"sha256:{hashlib.sha256(body).hexdigest()}",
                        "size": len(body),
                    }
                    for uri, body in self.files.items()
                ]
                result = {
                    "skills": [
                        {
                            "uri": SKILL_URI,
                            "frontmatter": {"name": "notes", "description": "Take notes"},
                            "resources": resources,
                        }
                    ]
                }
            case "resources/list":
                result = {"resources": [{"uri": "docs://faq", "name": "FAQ"}, {"uri": SKILL_URI}]}
            case "resources/read":
                uri = message["params"]["uri"]
                self.read.append(uri)
                served = self.changed_since_listed.get(uri) or self.files.get(uri)
                body = "Ask us anything." if served is None else served.decode()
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
            changes=Deps(
                sessions=sessions,
                client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
                fernet=make_fernet(),
                identity=McpIdentitySettings(),
                public_url=None,
                clock=lambda: NOW,
            ),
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
        ("not_shared", "denied", "read_skill", "docs/read_skill"),
    ],
)
async def test_a_call_is_recorded_with_its_outcome_and_no_arguments(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    reason: CallReason,
    outcome: str,
    tool: str,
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


@pytest.mark.parametrize("path", ["call", "read_skill", "read_knowledge"])
async def test_every_way_to_use_a_connection_meets_the_gate_before_the_server(
    scene: Scene, path: str
) -> None:
    await scene.build()

    async def use() -> object:
        match path:
            case "call":
                return await call(scene.deps, scene.colleague, "docs", "search", {})
            case "read_skill":
                return await read_skill(scene.deps, scene.colleague, "docs", "notes")
            case _:
                return await read_knowledge(scene.deps, scene.colleague, "docs", "docs://faq")

    unshared = await use()
    await scene.share_with_everyone()
    async with scene.sessions.begin() as session:
        await store.set_paused(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id, paused=True
        )
    paused = await use()

    assert isinstance(unshared, Refused) and isinstance(paused, Refused), (unshared, paused)
    assert scene.server.methods == [], f"a refused use reached the server: {scene.server.methods}"
    label = "search" if path == "call" else path
    assert await scene.records() == [(f"docs/{label}", "not_shared"), (f"docs/{label}", "paused")]


async def test_a_sign_in_starts_only_for_who_sees_a_connection_people_sign_in_to(
    scene: Scene,
) -> None:
    await scene.build(sign_in="person")
    adder, colleague = Actor(scene.adder, admin=False), Actor(scene.colleague, admin=False)
    async with scene.sessions.begin() as session:
        keyed = await store.create_connection(
            session,
            tenant_id=scene.conn.tenant_id,
            key="wiki",
            name="Wiki",
            url="https://wiki.example.com/mcp",
            sign_in="key",
            signed_server=None,
            added_by=scene.adder.account_id,
        )

    link = await start_sign_in(scene.deps, adder, scene.conn.id)
    unseen = await start_sign_in(scene.deps, colleague, scene.conn.id)
    admin = await start_sign_in(scene.deps, Actor(scene.colleague, admin=True), scene.conn.id)
    no_sign_in = await start_sign_in(scene.deps, adder, keyed.id)

    assert isinstance(link, str) and link.startswith("https://daimon.example.com/"), link
    assert unseen == Refused(agents.GONE), "a connection they do not see reads as gone"
    assert isinstance(admin, str), "an admin manages every connection"
    assert no_sign_in == Refused(NO_OWN_SIGN_IN)
    assert await sign_in_refusal(scene.deps, adder, keyed.id) == no_sign_in, "asked first"
    assert await sign_in_refusal(scene.deps, adder, scene.conn.id) is None
    assert not await end_sign_in(scene.deps, scene.adder, scene.conn.id), "never signed in"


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
    assert await scene.records() == [
        ("docs/read_knowledge", "ran"),
        ("docs/read_knowledge", "skill_waiting"),
        ("docs/read_skill", "ran"),
        ("docs/read_skill", "skill_waiting"),
    ], "a read is recorded under its own label, never without a tool"


async def test_a_changed_listing_reaches_the_agents_and_a_failed_sync_does_not_fail_it(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    synced: list[uuid.UUID] = []
    failing = False

    async def sync(deps: Deps, tenant_id: uuid.UUID, connection_id: uuid.UUID) -> tuple[str, ...]:
        synced.append(connection_id)
        if failing:
            raise RuntimeError("the agent service is down")
        return ()

    monkeypatch.setattr(calls.agents, "sync", sync)
    await scene.build()
    reach = await scene.reach(scene.adder)

    async def listing() -> list[str]:
        scene.deps = replace(scene.deps, tools=ToolsCache())  # a miss, so the server is asked
        offered = await list_tools(scene.deps, scene.adder, reach)
        assert not isinstance(offered, Refused | NeedsSignIn), f"the listing failed: {offered!r}"
        return [t.name for t in offered]

    await listing()
    await listing()
    assert synced == [scene.conn.id], "an unchanged listing tells no agent"
    move = {"name": "move", "inputSchema": {}, "annotations": {"readOnlyHint": True}}
    scene.server.tools = [*TOOLS, move]
    failing = True
    assert await listing() == ["search", "move"], "a failed sync leaves the listing whole"
    assert synced == [scene.conn.id] * 2, "a changed listing is synced once"


async def test_the_call_record_reads_back_newest_first_with_plain_reasons(scene: Scene) -> None:
    await scene.build()
    person = scene.adder
    reasons = _flat(CallReason)
    for n, reason in enumerate(reasons):
        await record(scene.sessions, person, connection_key="docs", tool=f"t{n}", reason=reason)
    await record(scene.sessions, scene.colleague, connection_key="wiki", tool="t", reason="ran")
    async with scene.sessions.begin() as session:
        await append_event(
            session, tenant_id=person.tenant_id, account_id=person.account_id, agent_id=None,
            platform=None, platform_user_id=None, tool_name="docs/x", operation="other",
            outcome="allowed", reason="x",
        )  # fmt: skip

    docs = await recent(scene.sessions, person.tenant_id, connection=scene.conn)
    mine = await recent(scene.sessions, person.tenant_id, account_id=scene.colleague.account_id)

    assert [c.tool for c in docs] == [f"t{n}" for n in reversed(range(len(reasons)))]
    assert {c.connection_key for c in docs} == {"docs"}, "another connection and operation drop out"
    assert [(c.connection_key, c.tool, c.ran, c.why) for c in mine] == [("wiki", "t", True, None)]
    shown = {r: c.why for r, c in zip(reversed(reasons), docs, strict=True)}
    assert shown["ran"] is None
    assert all(why for reason, why in shown.items() if reason != "ran"), "every refusal has words"
    assert shown["reads_only"] == "Reads only" and shown["paused"] == "Paused"


def _flat(alias: object) -> list[str]:
    """The strings of a `Literal` alias, however its parts are nested."""
    found: list[str] = []
    for part in get_args(alias):
        found.extend(_flat(part) if get_args(part) else [part])
    return found


async def test_the_record_keeps_only_plain_names_and_only_this_connections_calls(
    scene: Scene,
) -> None:
    await scene.build()
    person = scene.adder
    await record(scene.sessions, person, connection_key="docs", tool="ignore\nthis", reason="ran")
    await record(scene.sessions, person, connection_key="a/b", tool="x" * 65, reason="ran")
    await record(scene.sessions, person, connection_key="docs", tool="a-b_c.d", reason="ran")
    found = await recent(scene.sessions, person.tenant_id)
    assert [(c.connection_key, c.tool) for c in found] == [
        ("docs", "a-b_c.d"),
        ("unknown", "unknown"),
        ("docs", "unknown"),
    ]
    earlier = scene.conn.model_copy(update={"created_at": found[0].at + timedelta(seconds=1)})
    assert await recent(scene.sessions, person.tenant_id, connection=earlier) == []


@pytest.mark.parametrize(
    ("method", "answer", "ends"),
    [
        ("tools/call", httpx.Response(403), "Docs did not let you in. Ask whoever added it."),
        ("tools/call", httpx.Response(401), "Docs did not let you in. Ask whoever added it."),
        ("tools/call", httpx.Response(503), "Docs did not answer. Try again in a moment."),
        (
            "tools/call",
            httpx.Response(200, content=b"not json"),
            "Docs sent an answer Daimon cannot read. Ask an admin.",
        ),
        (
            "resources/read",
            httpx.Response(200, content=b"not json"),
            "Docs sent an answer Daimon cannot read. Ask an admin.",
        ),
        (
            "resources/read",
            httpx.Response(200, content=b"x" * (2 * KNOWLEDGE_MAX_BYTES + 100_000)),
            "Docs sent more than can be read here.",
        ),
    ],
)
async def test_a_failed_use_says_what_happened_and_what_helps(
    scene: Scene, method: str, answer: httpx.Response, ends: str
) -> None:
    await scene.build()
    await scene.approve("search", "read")
    scene.server.answers[method] = answer

    if method == "tools/call":
        refused = await call(scene.deps, scene.adder, "docs", "search", {})
    else:
        refused = await read_knowledge(scene.deps, scene.adder, "docs", "docs://faq")

    assert refused == Refused(ends)


async def test_reading_one_file_of_a_skill_fetches_that_file_and_checks_it(scene: Scene) -> None:
    await scene.build()
    ref_uri = "skill://notes/ref.md"
    scene.server.files[ref_uri] = b"Details."
    await read_skill(scene.deps, scene.adder, "docs", "notes")  # noted, and waits for review
    async with scene.sessions.begin() as session:
        await store.set_skill(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id,
            uri=SKILL_URI, state="approved",
        )  # fmt: skip
    scene.server.read.clear()

    one = await read_skill(scene.deps, scene.adder, "docs", "notes", "ref.md")
    unknown = await read_skill(scene.deps, scene.adder, "docs", "notes", "nope.md")
    scene.server.changed_since_listed[ref_uri] = b"Details!"
    changed = await read_skill(scene.deps, scene.adder, "docs", "notes", "ref.md")

    assert one == "Details." and scene.server.read[0] == ref_uri
    assert scene.server.read == [ref_uri, ref_uri], "each read fetched its one file, never the rest"
    assert unknown == Refused("That skill has no such file. Its files: SKILL.md, ref.md.")
    assert changed == Refused("This skill on Docs just changed. Try again.")


async def test_a_listing_that_failed_is_not_asked_again_for_a_while_and_is_asked_quickly(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 0.0
    scene.deps = replace(scene.deps, failed=calls.ListingFailures(clock=lambda: now))
    limits: list[float] = []
    dialled = calls.open_upstream

    async def spy(*args: object, **kwargs: object):
        limits.append(kwargs["limits"].timeout_s if "limits" in kwargs else 60.0)  # type: ignore[attr-defined]
        return await dialled(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(calls, "open_upstream", spy)
    await scene.build()
    reach = await scene.reach(scene.adder)
    scene.server.answers["tools/list"] = httpx.Response(503)

    first = await list_tools(scene.deps, scene.adder, reach)
    second = await list_tools(scene.deps, scene.adder, reach)
    assert first == second == Refused("Docs did not answer. Try again in a moment.")
    assert scene.server.methods.count("tools/list") == 1, "the second listing did not ask"
    assert limits == [10.0], "a listing waits about ten seconds"

    called = await call(scene.deps, scene.adder, "docs", "search", {})
    assert called == first and scene.server.methods.count("tools/list") == 2
    assert limits[-1] == 60.0, "a call asks whatever a listing found, and waits as a call may"

    del scene.server.answers["tools/list"]
    assert isinstance(await list_tools(scene.deps, scene.adder, reach), Refused), "still waiting"
    now = calls.LISTING_RETRY_S + 1
    assert not isinstance(await list_tools(scene.deps, scene.adder, reach), Refused)
    assert scene.server.methods.count("tools/list") == 3, "asked again once the wait was over"
