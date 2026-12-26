"""Using a connection: every path decides first, dials only when allowed, and records how it
ended (the connection and tool, who asked, never the arguments or the result)."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import get_args

import httpx
import pytest
from daimon.core.call_place import CallPlace
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import calls, review, standing
from daimon.core.connections.access import reachable
from daimon.core.connections.agent_use import (
    IN_A_RUN,
    NOBODY,
    UNKNOWN,
    YOUR_OWN,
    AgentTurn,
)
from daimon.core.connections.calls import (
    OPERATION,
    ByAgent,
    CallDeps,
    CallReason,
    Verdict,
    call,
    list_tools,
    recent,
    record,
)
from daimon.core.connections.decide import Rule
from daimon.core.connections.model import GONE, Actor, Deps, Offered, Person, Reach, Refused
from daimon.core.connections.sign_in import (
    NO_OWN_SIGN_IN,
    end_sign_in,
    sign_in_refusal,
    start_sign_in,
)
from daimon.core.connections.skills_knowledge import (
    KNOWLEDGE_MAX_BYTES,
    copy_skill,
    list_knowledge,
    list_skills,
    read_knowledge,
    read_skill,
)
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.github_credentials import encrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_skills.install import ServerSkill
from daimon.core.stores import connection_consents, connection_run_asks, connector_tokens
from daimon.core.stores import connections as store
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.security_audit import append_event, list_events
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.shared_helpers import settings as make_settings
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
URL = "https://docs.example.com/mcp"
AGENT = "agent_01Helper"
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
        self.keys: list[str | None] = []
        self.arguments: list[object] = []
        self.tools = TOOLS
        self.files = {SKILL_URI: SKILL_MD}
        self.read: list[str] = []
        self.answers: dict[str, httpx.Response] = {}
        """What a method answers instead, as a server that is down, refuses or sends junk."""
        self.changed_since_listed: dict[str, bytes] = {}
        self.waits: list[tuple[str, float]] = []
        """Each method asked, with the seconds Daimon would wait for its answer."""

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        message = json.loads(request.content)
        method = message["method"]
        self.methods.append(method)
        self.waits.append((method, request.extensions["timeout"]["read"]))
        self.keys.append(request.headers.get("authorization"))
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


def _says(rule: Rule) -> Verdict:
    async def verdict(*_: object) -> Rule:
        return rule

    return verdict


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
                clock=lambda: NOW,
                resolve=_public,
                wire=httpx.MockTransport(server),
            ),
            settings=make_settings(),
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

    async def approve(self, tool: str, level: store.Level) -> None:
        """An admin approves a tool, which exists once a listing has recorded it."""
        await list_tools(self.deps, self.adder, await self.reach(self.adder))
        async with self.sessions.begin() as session:
            await store.set_tool(
                session,
                tenant_id=self.conn.tenant_id,
                connection_id=self.conn.id,
                name=tool,
                level=level,
                by=self.adder.account_id,
                now=NOW,
            )

    async def for_agent(self) -> None:
        """Connections on for the workspace, and On for the agent."""
        async with self.sessions.begin() as session:
            for key, target in (
                ("connections", FeatureTarget("workspace")),
                ("agent_connections", FeatureTarget("agent", agent_id=AGENT)),
            ):
                await set_feature_value(
                    session, tenant_id=self.conn.tenant_id, target=target, key=key, value="on",
                    set_by=None, surface="cli",
                )  # fmt: skip

    async def sign_in_both(self) -> None:
        """Both people signed in to the connection with their own account."""
        async with self.sessions.begin() as session:
            for person in (self.adder, self.colleague):
                await connector_tokens.upsert_connector_token(
                    session, tenant_id=person.tenant_id, account_id=person.account_id,
                    agent_id=self.conn.id, server_url=self.conn.url,
                    access_token_encrypted=encrypt_token(
                        self.deps.upstream.fernet, person.platform_user_id
                    ),
                    refresh_token_encrypted=None, token_endpoint="https://auth.example.com/token",
                    client_id="client", client_secret_encrypted=None,
                    token_endpoint_auth_method="none", scope=None, resource=None,
                    expires_at=None, refresh_owner="daimon", now=NOW,
                )  # fmt: skip

    async def with_shared_key(self) -> None:
        """Everyone has the connection, reached with its own key."""
        ids = {"tenant_id": self.conn.tenant_id, "connection_id": self.conn.id}
        key = encrypt_token(self.deps.upstream.fernet, "shared-key")
        async with self.sessions.begin() as session:
            await store.set_key(session, **ids, ciphertext=key)
        await self.share_with_everyone()

    def agent(self, person: Person, rule: Rule = "allow") -> ByAgent:
        """The agent in a private chat with `person`, in a turn of their own."""
        place = CallPlace(
            person.tenant_id, "turn", "discord", "dm", person.account_id, "u-1", None,
            attended=True,
        )  # fmt: skip
        turn = AgentTurn(place, AGENT, person, "t", own=True, asked=True)
        return ByAgent(turn, _says(rule))

    def routine(self, person: Person | None) -> ByAgent:
        """The agent in a routine of `person`, with nobody there."""
        place = CallPlace(
            self.conn.tenant_id, "routine", "discord", "channel",
            None if person is None else person.account_id, "u-1", "100", attended=False,
        )  # fmt: skip
        return ByAgent(AgentTurn(place, AGENT, person, task=("routine", "r-1")), _says("allow"))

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
        ("tool_off", "denied", "delete", "docs/delete"),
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
    await scene.approve("delete", "none")

    ran = await call(
        scene.deps, scene.adder, "docs", "search", {"query": "secret plans"}, via="direct"
    )
    changed = await call(scene.deps, scene.adder, "docs", "delete", {"page": "home"}, via="direct")

    assert isinstance(ran, dict) and ran["content"] == [{"type": "text", "text": "found it"}], (
        f"the server's result passes through, got {ran!r}"
    )
    assert isinstance(changed, Refused) and "no access" in changed.text, (
        f"a tool with no access is refused, got {changed!r}"
    )
    assert scene.server.arguments == [{"query": "secret plans"}], "the refused call never left"
    assert await scene.records() == [("docs/delete", "tool_off"), ("docs/search", "ran")]
    async with scene.sessions() as session:
        events = await list_events(session, tenant_id=scene.conn.tenant_id)
    assert "secret plans" not in repr(events), "the record holds no arguments"


async def test_a_call_that_the_gate_refuses_never_reaches_the_server_and_is_recorded(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    stranger = Person(uuid.uuid4(), uuid.uuid4(), "discord", "u-9", "g-1")

    waiting = await call(scene.deps, scene.colleague, "docs", "search", {}, via="direct")
    guessed = await call(scene.deps, scene.colleague, "docs", "nothing", {}, via="direct")
    outsider = await call(scene.deps, stranger, "docs", "search", {}, via="direct")
    async with scene.sessions.begin() as session:
        await store.set_paused(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id, paused=True
        )
    paused = await call(scene.deps, scene.colleague, "docs", "search", {}, via="direct")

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
                return await call(scene.deps, scene.colleague, "docs", "search", {}, via="direct")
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
    assert unseen == Refused(GONE), "a connection they do not see reads as gone"
    assert isinstance(admin, str), "an admin manages every connection"
    assert no_sign_in == Refused(NO_OWN_SIGN_IN)
    assert await sign_in_refusal(scene.deps, adder, keyed.id) == no_sign_in, "asked first"
    assert await sign_in_refusal(scene.deps, adder, scene.conn.id) is None
    assert not await end_sign_in(scene.deps.upstream.sessions, scene.adder, scene.conn.id), (
        "never signed in"
    )


async def test_a_listing_is_cached_for_the_person_and_offers_only_approved_tools(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    await scene.approve("search", "full")
    reach = await scene.reach(scene.colleague)

    first = await list_tools(scene.deps, scene.colleague, reach)
    second = await list_tools(scene.deps, scene.colleague, reach)

    assert [t.name for t in first] == ["search"] and first == second  # type: ignore[union-attr]
    assert scene.server.methods.count("tools/list") == 1, "the second listing came from the cache"
    assert review.ASK_FIRST not in first[0].description  # type: ignore[index]


async def test_a_person_connection_without_a_sign_in_says_where_to_sign_in(scene: Scene) -> None:
    await scene.build(sign_in="person")

    refused = await call(scene.deps, scene.adder, "docs", "search", {}, via="direct")

    assert isinstance(refused, Refused)
    assert refused.text.startswith("Sign in to Docs first: https://daimon.example.com/")
    assert refused.text.endswith(". Then call again.")
    assert await scene.records() == [("docs/search", "sign_in_needed")]


async def test_a_routine_uses_what_everyone_has_with_the_connection_s_own_key(
    scene: Scene,
) -> None:
    await scene.build(sign_in="key")
    await scene.for_agent()
    routine = scene.routine(scene.colleague)
    refused = await call(scene.deps, routine, "docs", "search", {}, via="use_tool")
    assert refused == Refused(IN_A_RUN) and scene.server.methods == [], "its owner lacks it"

    await scene.with_shared_key()
    await scene.approve("search", "full")
    await scene.approve("delete", "full")
    scene.server.keys.clear()
    read = await call(scene.deps, routine, "docs", "search", {}, via="use_tool")
    changed = await call(scene.deps, routine, "docs", "delete", {}, via="use_tool")
    for_nobody = await call(scene.deps, scene.routine(None), "docs", "search", {}, via="use_tool")

    assert isinstance(read, dict) and isinstance(changed, dict), (read, changed)
    assert for_nobody == Refused(NOBODY), "claim 3: with nobody known nothing runs"
    assert scene.server.keys and set(scene.server.keys) == {"Bearer shared-key"}, "nobody's own"
    calls_ = await recent(scene.sessions, scene.conn.tenant_id)
    agent_id = derive_agent_uuid(tenant_id=scene.conn.tenant_id, ma_agent_id=AGENT)
    owner = scene.colleague.account_id
    assert [(c.agent_id, c.account_id, c.tool, c.ran, c.why) for c in calls_] == [
        (agent_id, None, "search", False, "Not for this agent and place"),
        (agent_id, owner, "delete", True, None),
        (agent_id, owner, "search", True, None),
        (agent_id, owner, "search", False, "Not for this agent and place"),
    ], "the record names the agent and whom it ran for"


async def test_an_own_sign_in_is_used_for_its_person_alone_and_with_their_yes(scene: Scene) -> None:
    """In their turn and in their routine, never in another person's."""
    await scene.build(sign_in="person")
    await scene.share_with_everyone()
    await scene.for_agent()
    await scene.sign_in_both()
    await scene.approve("search", "full")
    scene.server.keys.clear()

    async def used(agent: ByAgent) -> object:
        return await call(scene.deps, agent, "docs", "search", {}, via="use_tool")

    own = scene.agent(scene.colleague)
    task = replace(own, turn=replace(own.turn, own=False, asked=False))
    routine = scene.routine(scene.colleague)
    assert await used(task) == Refused(YOUR_OWN), "another agent's task"
    assert await used(routine) == Refused(IN_A_RUN), "nobody is there to press"
    assert scene.server.keys == []
    yes = routine.turn.standing[0]
    assert yes is not None
    async with scene.sessions.begin() as session:
        await connection_consents.allow(session, yes, scene.conn.id)
    assert isinstance(await used(own), dict) and isinstance(await used(routine), dict)
    assert set(scene.server.keys) == {"Bearer u-2"}, "their own, nobody else's"
    others = scene.routine(scene.adder)
    assert await used(others) == Refused(IN_A_RUN), "the yes was not theirs"
    assert await end_sign_in(scene.deps.upstream.sessions, scene.colleague, scene.conn.id)
    ask = "Sign in to Docs first: call sign_in_to_connection. Then call again."
    assert await used(own) == Refused(ask), "signed out"


async def test_a_run_without_its_owner_s_yes_leaves_one_note_and_the_next_run_has_it(
    scene: Scene,
) -> None:
    """Claim 3 and 4: the owner is asked once, not once a run; the yes opens this connection
    for this task alone; losing the owner loses it, and the agent learns nothing of it."""
    await scene.build(sign_in="person")
    await scene.share_with_everyone()
    await scene.for_agent()
    await scene.sign_in_both()
    await scene.approve("search", "full")
    routine = scene.routine(scene.colleague)

    async def used(agent: ByAgent, name: str = "docs") -> object:
        return await call(scene.deps, agent, name, "search", {}, via="use_tool")

    async def notes() -> list[tuple[str, str, object]]:
        async with scene.sessions() as session:
            found = await connection_run_asks.list_for_task(session, kind="routine", place_id="r-1")
        return [(row.state, row.agent_id, row.connection_id) for row in found]

    assert [await used(routine), await used(routine)] == [Refused(IN_A_RUN)] * 2
    assert await used(routine, "nothing") == Refused(IN_A_RUN), "the same for what is not there"
    assert await notes() == [("pending", AGENT, scene.conn.id)], "one note, for this connection"

    async with scene.sessions.begin() as session:
        await standing.allow(
            session, tenant_id=scene.conn.tenant_id, account_id=scene.colleague.account_id,
            agent_id=AGENT, kind="routine", place_id="r-1", connection_ids=[scene.conn.id],
        )  # fmt: skip
    assert isinstance(await used(routine), dict), "the next run has it"
    assert await notes() == [("allowed", AGENT, scene.conn.id)]
    other_task = replace(routine, turn=replace(routine.turn, task=("routine", "r-2")))
    assert await used(other_task) == Refused(IN_A_RUN), "not another routine"

    gone = scene.routine(None)
    assert await used(gone) == Refused(NOBODY)
    assert [state for state, *_ in await notes()] == ["failed"], "the yes is lost with its owner"


async def test_an_agent_with_a_person_s_access_is_recorded_with_both(scene: Scene) -> None:
    await scene.build()
    await scene.for_agent()
    await scene.approve("search", "full")

    ran = await call(scene.deps, scene.agent(scene.adder), "docs", "search", {}, via="use_tool")

    assert isinstance(ran, dict), ran
    (made,) = await recent(scene.sessions, scene.conn.tenant_id)
    agent_id = derive_agent_uuid(tenant_id=scene.conn.tenant_id, ma_agent_id=AGENT)
    assert (made.agent_id, made.account_id) == (agent_id, scene.adder.account_id)


async def test_a_rule_can_hold_or_stop_a_read_and_nothing_leaves(scene: Scene) -> None:
    await scene.build()
    await scene.for_agent()
    await scene.approve("search", "full")
    seen: list[tuple[str, str, object]] = []

    async def asks(reach: Reach, tool: Offered, arguments: object) -> Rule:
        seen.append((reach.handle, tool.name, arguments))
        return "ask"

    agent, stopped = scene.agent(scene.adder), scene.agent(scene.adder, "deny")
    asked = await call(
        scene.deps, replace(agent, verdict=asks), "docs", "search", {"q": 1}, via="use_tool"
    )
    denied = [
        await call(scene.deps, stopped, "docs", "search", {}, via=via)
        for via in ("use_tool", "make_change")
    ]

    assert seen == [("docs", "search", {"q": 1})], "the rule sees this call's own values"
    assert isinstance(asked, Refused) and "Call make_change" in asked.text, asked
    assert denied == [Refused("A rule stops this tool here. Ask an admin.")] * 2
    assert "tools/call" not in scene.server.methods, "nothing was run"
    approved = await call(
        scene.deps, scene.agent(scene.adder, "ask"), "docs", "search", {}, via="make_change"
    )
    assert isinstance(approved, dict), "the read a rule asks on runs once approved"


async def test_an_agent_is_never_handed_a_sign_in_link(scene: Scene) -> None:
    await scene.build(sign_in="person")
    await scene.for_agent()

    refused = await call(scene.deps, scene.agent(scene.adder), "docs", "search", {}, via="use_tool")

    assert refused == Refused("Sign in to Docs first: call sign_in_to_connection. Then call again.")


async def test_a_hidden_connection_and_a_made_up_one_read_the_same(scene: Scene) -> None:
    await scene.build()
    await scene.for_agent()
    agent = scene.agent(scene.colleague)

    answers = [
        await call(scene.deps, agent, key, "search", {}, via="use_tool") for key in ("docs", "nope")
    ]

    assert answers == [Refused(UNKNOWN)] * 2, "a name tells nothing about what others have"
    assert scene.server.methods == []


async def test_an_agent_has_only_the_two_tools_to_call_with(scene: Scene) -> None:
    await scene.build()
    with pytest.raises(ValueError, match="use_tool or make_change"):
        await call(scene.deps, scene.agent(scene.adder), "docs", "search", {}, via="direct")


async def test_a_change_that_got_no_answer_says_it_may_have_happened(scene: Scene) -> None:
    await scene.build()
    await scene.approve("delete", "ask")
    scene.server.answers["tools/call"] = httpx.Response(503)

    unsure = await call(scene.deps, scene.adder, "docs", "delete", {}, via="make_change")
    scene.server.answers["tools/call"] = httpx.Response(403)
    refused = await call(scene.deps, scene.adder, "docs", "delete", {}, via="make_change")

    assert unsure == Refused(
        "Docs did not confirm this. It may have happened. Check before you try again."
    )
    assert refused == Refused("Docs did not let you in. Ask whoever added it."), "nothing was done"


async def test_skills_and_knowledge_follow_review_and_never_open_a_held_skill(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()

    held = await read_skill(scene.deps, scene.colleague, "docs", "notes")
    held_copy = await copy_skill(scene.deps, scene.colleague, "docs", "notes")
    async with scene.sessions.begin() as session:
        await store.set_skill(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id,
            uri=SKILL_URI, state="approved",
        )  # fmt: skip
    approved = await read_skill(scene.deps, scene.colleague, "docs", "notes")
    copied = await copy_skill(scene.deps, scene.colleague, "docs", "notes")
    via_knowledge = await read_knowledge(scene.deps, scene.colleague, "docs", SKILL_URI)
    faq = await read_knowledge(scene.deps, scene.colleague, "docs", "docs://faq")
    listed = await list_knowledge(scene.deps, scene.colleague, await scene.reach(scene.colleague))

    assert isinstance(held, Refused) and "waiting for an admin" in held.text
    assert approved == SKILL_MD.decode(), "an approved skill is read"
    assert held_copy == held, "a copy waits for review as a read does"
    assert isinstance(copied, ServerSkill) and copied.files["SKILL.md"] == SKILL_MD, "all of it"
    assert isinstance(via_knowledge, Refused), "a skill's file is no knowledge"
    assert faq == "Ask us anything."
    assert listed == [("FAQ", "docs://faq")], f"knowledge lists no skill files, got {listed!r}"
    assert await scene.records() == [
        ("docs/read_knowledge", "ran"),
        ("docs/read_knowledge", "skill_waiting"),
        *[("docs/read_skill", "ran")] * 2,
        *[("docs/read_skill", "skill_waiting")] * 2,
    ], "a read is recorded under its own label, never without a tool"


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
    assert shown["tool_off"] == "An admin gave this tool no access" and shown["paused"] == "Paused"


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
    ours = {"connection_id": scene.conn.id, "tool": "t", "reason": "ran"}
    await record(scene.sessions, person, connection_key="wiki", **ours)
    found = await recent(scene.sessions, person.tenant_id)
    assert [(c.connection_key, c.tool) for c in found] == [
        ("wiki", "t"),
        ("docs", "a-b_c.d"),
        ("unknown", "unknown"),
        ("docs", "unknown"),
    ]
    by_connection = await recent(scene.sessions, person.tenant_id, connection=scene.conn)
    assert [c.connection_key for c in by_connection] == ["wiki", "docs", "docs"], (
        "a call under an agent's own name for it is this connection's too"
    )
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
    await scene.approve("search", "full")
    scene.server.answers[method] = answer

    if method == "tools/call":
        refused = await call(scene.deps, scene.adder, "docs", "search", {}, via="direct")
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
    scene: Scene,
) -> None:
    now = 0.0
    scene.deps = replace(scene.deps, failed=calls.ListingFailures(clock=lambda: now))
    await scene.build()
    reach = await scene.reach(scene.adder)
    scene.server.answers["tools/list"] = httpx.Response(503)

    first = await list_tools(scene.deps, scene.adder, reach)
    second = await list_tools(scene.deps, scene.adder, reach)
    assert first == second == Refused("Docs did not answer. Try again in a moment.")
    assert scene.server.methods.count("tools/list") == 1, "the second listing did not ask"
    assert ("tools/list", 10.0) in scene.server.waits, "a listing waits about ten seconds"

    called = await call(scene.deps, scene.adder, "docs", "search", {}, via="direct")
    assert called == first and scene.server.methods.count("tools/list") == 2
    assert scene.server.waits[-1] == ("tools/list", 60.0), "a call asks anyway, and waits longer"

    del scene.server.answers["tools/list"]
    assert isinstance(await list_tools(scene.deps, scene.adder, reach), Refused), "still waiting"
    now = calls.LISTING_RETRY_S + 1
    assert not isinstance(await list_tools(scene.deps, scene.adder, reach), Refused)
    assert scene.server.methods.count("tools/list") == 3, "asked again once the wait was over"


async def test_knowledge_that_failed_does_not_hide_the_skills_of_the_same_server(
    scene: Scene,
) -> None:
    await scene.build()
    reach = await scene.reach(scene.adder)
    scene.server.answers["resources/list"] = httpx.Response(503)

    assert isinstance(await list_knowledge(scene.deps, scene.adder, reach), Refused)
    assert not isinstance(await list_skills(scene.deps, scene.adder, reach), Refused)


async def test_a_new_key_is_tried_at_once_though_a_listing_just_failed(scene: Scene) -> None:
    await scene.build(sign_in="key")
    await scene.with_shared_key()
    scene.server.answers["tools/list"] = httpx.Response(503)
    listed = await list_tools(scene.deps, scene.adder, await scene.reach(scene.adder))
    assert isinstance(listed, Refused)

    del scene.server.answers["tools/list"]
    key = encrypt_token(scene.deps.upstream.fernet, "new-key")
    async with scene.sessions.begin() as session:
        await store.set_key(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id, ciphertext=key
        )
    listed = await list_tools(scene.deps, scene.adder, await scene.reach(scene.adder))
    assert not isinstance(listed, Refused), "the failure was the old key's"
    assert scene.server.keys[-1] == "Bearer new-key"


@pytest.mark.parametrize("listing", [list_skills, list_knowledge])
async def test_skills_and_knowledge_of_a_dead_server_hold_up_a_listing_no_longer_than_its_tools(
    scene: Scene, listing: Callable[..., Awaitable[object]]
) -> None:
    now = 0.0
    scene.deps = replace(scene.deps, failed=calls.ListingFailures(clock=lambda: now))
    await scene.build()
    reach = await scene.reach(scene.adder)
    scene.server.answers["server/discover"] = httpx.Response(503)

    first = await listing(scene.deps, scene.adder, reach)
    second = await listing(scene.deps, scene.adder, reach)
    assert first == second == Refused("Docs did not answer. Try again in a moment.")
    assert scene.server.waits == [("server/discover", 10.0)], "asked once, for ten seconds"
    assert not isinstance(await list_tools(scene.deps, scene.adder, reach), Refused), (
        "its tools are still asked for"
    )

    del scene.server.answers["server/discover"]
    assert isinstance(await read_knowledge(scene.deps, scene.adder, "docs", "docs://faq"), str)
    assert scene.server.waits[-1] == ("resources/read", 60.0), (
        "a read asks anyway, and waits longer"
    )
    now = calls.LISTING_RETRY_S + 1
    assert not isinstance(await listing(scene.deps, scene.adder, reach), Refused)
