"""Using a connection: every path decides first, dials only when allowed, and records how it
ended (the connection and tool, who asked, never the arguments or the result)."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast, get_args

import httpx
import pytest
from daimon.core.call_place import CallPlace
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import calls, review
from daimon.core.connections.access import reachable
from daimon.core.connections.agent_use import (
    ASK_THEM,
    LISTS_HERE,
    NOBODY,
    THEY_ARE_ASKED,
    UNKNOWN,
    WAITING,
    YOUR_OWN,
    AgentTurn,
)
from daimon.core.connections.calls import (
    OPERATION,
    UNNAMED,
    ByAgent,
    CallDeps,
    CallReason,
    Stop,
    Verdict,
    call,
    list_tools,
    readable,
    reads_let_through,
    recent,
    record,
    step_let_through,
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
from daimon.core.stores import connection_approvals, connector_tokens
from daimon.core.stores import connections as store
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.security_audit import append_event, list_events
from daimon.core.workflows.signed_step import kept_tools
from daimon.core.workflows.spec import AgentNode
from daimon.testing.connection_server import run_asks
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.shared_helpers import settings as make_settings
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import JsonValue
from sqlalchemy import text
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
            tenant = await make_tenant(session, workspace_id="g-1")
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

    async def share_with_everyone(self, *, yes: bool = True) -> None:
        """Everyone has the connection, and with `yes` the colleague said yes to it."""
        async with self.sessions.begin() as session:
            await store.add_share(
                session,
                tenant_id=self.conn.tenant_id,
                connection_id=self.conn.id,
                audience="everyone",
                requested_by=self.adder.account_id,
            )
        if yes:
            await self.say_yes()

    async def say_yes(self) -> None:
        async with self.sessions.begin() as session:
            await connection_approvals.approve(
                session, tenant_id=self.conn.tenant_id, account_id=self.colleague.account_id,
                connection_id=self.conn.id,
            )  # fmt: skip

    async def pause(self) -> None:
        async with self.sessions.begin() as session:
            await store.set_paused(
                session, tenant_id=self.conn.tenant_id, connection_id=self.conn.id, paused=True,
                by=self.adder.account_id,
            )  # fmt: skip

    async def set_level(self, tool: str, level: store.Level) -> None:
        """An admin sets what a tool may do, which exists once a listing has recorded it."""
        await list_tools(self.deps, self.adder, await self.reach(self.adder))
        async with self.sessions.begin() as session:
            await store.set_level(
                session,
                tenant_id=self.conn.tenant_id,
                connection_id=self.conn.id,
                name=tool,
                level=level,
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
        turn = AgentTurn(place, AGENT, person, asks=True, own=True, asked=True)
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
    await scene.set_level("delete", "none")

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
    await scene.share_with_everyone(yes=False)
    stranger = Person(uuid.uuid4(), uuid.uuid4(), "discord", "u-9", "g-1")

    async def asks(person: Person, tool: str = "search") -> str:
        refused = await call(scene.deps, person, "docs", tool, {}, via="direct")
        assert isinstance(refused, Refused), refused
        return refused.text

    waiting = await asks(scene.colleague)
    assert "Ask the person first" in waiting and "use_my_connections" in waiting, waiting
    assert await asks(scene.colleague, "nothing") == waiting, "nor is a tool's name confirmed"
    assert "shared" not in await asks(stranger), "told of nothing they do not have"
    await scene.pause()
    assert "is paused" in await asks(scene.colleague)

    assert scene.server.methods == [], "nothing was dialled"
    # The stranger belongs to no workspace here, so only their refusal has no row to join.
    reasons = [reason for _, reason in await scene.records()]
    assert reasons == ["needs_yes", "needs_yes", "paused"], f"recorded {reasons!r}"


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
    await scene.share_with_everyone(yes=False)
    unasked = await use()
    await scene.say_yes()
    await scene.pause()
    paused = await use()

    assert [type(r) for r in (unshared, unasked, paused)] == [Refused] * 3
    assert scene.server.methods == [], f"a refused use reached the server: {scene.server.methods}"
    label = "search" if path == "call" else path
    assert await scene.records() == [
        (f"docs/{label}", reason) for reason in ("needs_yes", "not_shared", "paused")
    ]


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


async def test_a_listing_is_cached_for_the_person_and_leaves_out_what_an_admin_turned_off(
    scene: Scene,
) -> None:
    await scene.build()
    await scene.share_with_everyone()
    await scene.set_level("delete", "none")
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
    lacks = Refused(
        f"{UNKNOWN} {LISTS_HERE} If it is theirs and waits for their yes: {THEY_ARE_ASKED}"
    )
    assert refused == lacks and scene.server.methods == [], "its owner lacks it"

    await scene.with_shared_key()
    await scene.set_level("delete", "full")
    scene.server.keys.clear()
    read = await call(scene.deps, routine, "docs", "search", {}, via="use_tool")
    changed = await call(scene.deps, routine, "docs", "delete", {}, via="use_tool")
    for_nobody = await call(scene.deps, scene.routine(None), "docs", "search", {}, via="use_tool")

    assert isinstance(read, dict) and isinstance(changed, dict), (read, changed)
    assert for_nobody == Refused(NOBODY), "claim 3: with nobody known nothing runs"
    assert scene.server.keys and set(scene.server.keys) == {"Bearer shared-key"}, "nobody's own"
    calls_ = await recent(scene.sessions, scene.adder, deps=scene.deps)
    agent_id = derive_agent_uuid(tenant_id=scene.conn.tenant_id, ma_agent_id=AGENT)
    owner = scene.colleague.account_id
    assert [(c.agent_id, c.account_id, c.tool, c.ran, c.why) for c in calls_] == [
        (agent_id, None, "search", False, "Not for this agent and place"),
        (agent_id, owner, "delete", True, None),
        (agent_id, owner, "search", True, None),
        (agent_id, owner, "search", False, "Not for this agent and place"),
    ], "the record names the agent and whom it ran for"


async def test_an_own_sign_in_is_used_for_its_person_alone(scene: Scene) -> None:
    """In their turn, in a task handed to another agent and in their routine; the sign-in is
    their yes."""
    await scene.build(sign_in="person")
    await scene.share_with_everyone(yes=False)
    await scene.for_agent()
    await scene.sign_in_both()

    async def used(agent: ByAgent) -> object:
        return await call(scene.deps, agent, "docs", "search", {}, via="use_tool")

    own = scene.agent(scene.colleague)
    task = replace(own, turn=replace(own.turn, asks=False, own=False, asked=False))
    routine = scene.routine(scene.colleague)
    for agent in (own, task, routine):
        assert isinstance(await used(agent), dict)
    assert set(scene.server.keys) == {"Bearer u-2"}, "their own, nobody else's"
    assert await end_sign_in(scene.deps.upstream.sessions, scene.colleague, scene.conn.id)
    waits = WAITING.format(names="docs")
    assert await used(own) == Refused(f"{waits} {ASK_THEM}"), "signed out, so they are asked"
    assert await used(task) == Refused(f"{waits} {YOUR_OWN}"), "nobody to ask"


async def test_a_run_without_its_owner_s_yes_leaves_one_note_and_their_yes_opens_every_run(
    scene: Scene,
) -> None:
    """Claim 3 and 4: the owner is asked once, not once a run or task; losing the owner loses
    it, and the agent learns nothing of it."""
    await scene.build()
    await scene.share_with_everyone(yes=False)
    await scene.for_agent()
    routine = scene.routine(scene.colleague)
    other_task = replace(routine, turn=replace(routine.turn, task=("routine", "r-2")))

    async def used(agent: ByAgent, name: str = "docs") -> object:
        return await call(scene.deps, agent, name, "search", {}, via="use_tool")

    async def notes(task: str = "r-1") -> list[tuple[str, str, object]]:
        async with scene.sessions() as session:
            found = await run_asks(session, kind="routine", place_id=task)
        return [(row.state, row.agent_id, row.connection_id) for row in found]

    waits = Refused(f"{WAITING.format(names='docs')} {THEY_ARE_ASKED}")
    assert [await used(routine), await used(routine), await used(other_task)] == [waits] * 3
    assert isinstance(await used(routine, "nothing"), Refused)
    assert await notes() == [("pending", AGENT, scene.conn.id)], "one note, for this connection"
    assert await notes("r-2") == [], "and none for another task"
    assert scene.server.methods == []

    await scene.say_yes()
    assert isinstance(await used(routine), dict) and isinstance(await used(other_task), dict)

    gone = scene.routine(None)
    assert await used(gone) == Refused(NOBODY)
    assert [state for state, *_ in await notes()] == ["failed"], "the admins picked for it hear"


async def test_an_agent_with_a_person_s_access_is_recorded_with_both(scene: Scene) -> None:
    await scene.build()
    await scene.for_agent()

    ran = await call(scene.deps, scene.agent(scene.adder), "docs", "search", {}, via="use_tool")

    assert isinstance(ran, dict), ran
    (made,) = await recent(scene.sessions, scene.adder, deps=scene.deps)
    agent_id = derive_agent_uuid(tenant_id=scene.conn.tenant_id, ma_agent_id=AGENT)
    assert (made.agent_id, made.account_id) == (agent_id, scene.adder.account_id)


async def test_a_rule_can_hold_or_stop_a_read_and_nothing_leaves(scene: Scene) -> None:
    await scene.build()
    await scene.for_agent()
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


class Records:
    """A company data server, reached by the service's own sender. A contained step has its
    `read_item` and `finish`."""

    def __init__(self, scene: Scene) -> None:
        self.scene, self.asked = scene, list[str]()
        words = {"description": "Reviewed", "input_schema": {"type": "object"}}
        entry = {
            "name": "records", "url": URL, "issuer": "example", "audience": "records",
            "workspaces": ["discord:g-1"], "channel_scoped": False,
            "door": {
                "tools": [["pay", "write"]],
                "step_tools": {
                    "read_item": words | {"kind": "read"},
                    "finish": words | {"kind": "write"},
                },
            },
        }  # fmt: skip
        identity = McpIdentitySettings.model_validate({"servers": [entry]})
        upstream = replace(scene.deps.upstream, identity=identity, sender=self)
        settings = scene.deps.settings.model_copy(update={"mcp_identity": identity})
        self.deps = replace(scene.deps, upstream=upstream, settings=settings)
        self.instructions = None

    def open(self, *_: object, **__: object) -> Records:
        return self

    async def list_tools(self) -> list[dict[str, JsonValue]]:
        self.asked.append("its tools")
        return [
            {"name": "read_item", "annotations": {"readOnlyHint": True}},
            {"name": "finish"},
            {"name": "pay"},
        ]

    async def call_tool_result(
        self, name: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, JsonValue]:
        self.asked.append(name)
        return {"content": [], "isError": False}

    async def reach(self) -> Reach:
        """The shared connection, as the one this server is declared for."""
        row = {"name": "records", "id": self.scene.conn.id}
        sql = (
            "update connections set signed_server = :name, sign_in = 'signed',"
            " kept_to_spaces = true, answers_per_person = true where id = :id"
        )
        async with self.scene.sessions.begin() as session:
            await session.execute(text(sql), row)
        return replace(await self.scene.reach(self.scene.adder), called="docs")

    def closed(self, *tools: str, rule: Rule = "alone") -> ByAgent:
        """A contained step of a workflow's live run that lists `tools`."""
        run = self.scene.routine(self.scene.adder)
        # In a private place: a room would need its Spaces known, and the server kept to them.
        place = replace(run.turn.place, kind="dm", room_id=None)
        turn = replace(
            run.turn, place=place, task=("workflow", "w"), step="closed",
            step_tools=frozenset(tools),
        )  # fmt: skip
        return ByAgent(turn, _says(rule))


async def test_only_a_running_steps_own_tool_may_end_it(scene: Scene) -> None:
    """Every other exact call only reads, whoever approved what. The step's tools are the
    declaration's, so the server is never asked for its own list."""
    await scene.build()
    await scene.for_agent()
    await scene.share_with_everyone()
    records = Records(scene)
    exact, step = await records.reach(), records.closed("docs/read_item", "docs/finish", "docs/pay")

    async def use(who: ByAgent, tool: str, where: Reach | str = exact) -> object:
        return await call(records.deps, who, where, tool, {}, via="use_tool")

    assert isinstance(await use(step, "finish"), dict) and records.asked == ["finish"]
    live = replace(step, turn=replace(step.turn, step="live"))
    assert isinstance(await use(live, "finish"), Refused)
    assert records.asked == ["finish", "its tools"], "the same list for a step that is not closed"
    for who, tool in (
        (records.closed("docs/finish", rule="deny"), "finish"),
        (records.closed("docs/read_item"), "finish"),
        (records.closed("other/finish"), "finish"),
        (step, "pay"),
        (step, "made_up"),
    ):
        assert isinstance(await use(who, tool), Refused), (who, tool)
    assert records.asked.count("finish") == 1 and "pay" not in records.asked


@pytest.mark.parametrize("by", ["target", "name"])
@pytest.mark.parametrize(
    ("tool", "step"),
    [
        ("read_item", {"tools": ["docs/finish"]}),
        ("read_item", {"writes": {"docs/finish": "allow", "docs/read_item": "refuse"}}),
        ("finish", {"tools": ["docs/read_item"]}),
    ],
    ids=["unlisted", "refused", "an unlisted end"],
)
async def test_a_closed_step_has_no_tool_but_those_it_holds(
    scene: Scene, tool: str, step: dict[str, object], by: str
) -> None:
    """Its server lists and declares them all. Whyever the step does not hold one, no call runs it,
    nothing says that it would run, and the server is not asked for its list, nor is that kept."""
    await scene.build()
    await scene.for_agent()
    records = Records(scene)
    exact = await records.reach()
    held = kept_tools(AgentNode.model_validate({
        "kind": "agent", "instructions": "x", "contained": {"profile": "closed"},
        "tools": ["docs/read_item", "docs/finish"], "writes": "allow",
    } | step))  # fmt: skip
    assert len(held) == 1

    where = exact if by == "target" else "docs"
    for rule in ("allow", "alone"):
        caller = records.closed(*held, rule=rule)
        for via in ("use_tool", "make_change"):
            refused = await call(records.deps, caller, where, tool, {}, via=via)
            assert refused == Refused("Docs has no tool with that name.")
        for ask in (True, False):
            let = await reads_let_through(records.deps, caller, exact, [tool], ask=ask)
            assert let == frozenset()
        assert isinstance(await readable(records.deps, caller, "docs", tool), Refused)
    assert records.asked == []
    async with scene.sessions() as session:
        kept = await store.list_tools(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id
        )
    assert "read_item" not in [row.name for row in kept]


@pytest.mark.parametrize(
    ("tool", "level", "rule", "runs"),
    [
        ("read_item", None, "allow", True),
        ("read_item", "full", "allow", True),
        ("read_item", "ask", "allow", False),
        ("read_item", "none", "allow", False),
        ("finish", None, "alone", True),
        ("finish", "full", "alone", True),
        ("finish", "ask", "alone", False),
        ("finish", "none", "alone", False),
        ("finish", None, "allow", False),
        ("finish", "full", "allow", False),
    ],
)
async def test_an_admins_level_holds_for_a_running_steps_tool(
    scene: Scene, tool: str, level: store.Level | None, rule: Rule, runs: bool
) -> None:
    """A level only refuses. A read runs without one, and a change only where publishing approved it
    (`alone`), though a row from before gives it full access."""
    await scene.build()
    await scene.for_agent()
    records = Records(scene)
    exact = await records.reach()

    step = records.closed("docs/read_item", "docs/finish", rule=rule)
    async with scene.sessions.begin() as session:
        await review.note_listing(session, scene.conn, [{"name": "read_item"}, {"name": "finish"}])
        if level is not None:
            await store.set_level(
                session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id, name=tool,
                level=level,
            )  # fmt: skip

    listed = [
        str(entry["name"]) for entry in (await step_let_through(records.deps, step, exact))[0]
    ]
    result = await call(records.deps, step, exact, tool, {}, via="use_tool")

    assert (tool in listed, isinstance(result, dict)) == (runs, runs), result
    assert records.asked == ([tool] if runs else [])


@pytest.mark.parametrize("by", ["target", "name"])
@pytest.mark.parametrize("taken", ["the tool", "the connection"])
async def test_a_steps_call_is_decided_again_after_the_last_wait(
    scene: Scene, taken: str, by: str
) -> None:
    """While its connection opened, an admin took the right away."""
    await scene.build()
    await scene.for_agent()
    records = Records(scene)
    exact, step = await records.reach(), records.closed("docs/read_item", "docs/finish")

    async def take() -> None:
        async with scene.sessions.begin() as session:
            ids = {"tenant_id": scene.conn.tenant_id, "connection_id": scene.conn.id}
            if taken == "the connection":
                await store.set_paused(session, **ids, paused=True, by=None)
                return
            await review.note_listing(session, scene.conn, [{"name": "finish"}])
            await store.set_level(session, **ids, name="finish", level="none")

    where = exact if by == "target" else "docs"
    found = await call(records.deps, step, where, "finish", {}, via="use_tool", sending=take)
    assert isinstance(found, Refused) and records.asked == [], found


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_a_closed_step_has_nothing_on_an_ordinary_connection(
    scene: Scene, platform: str
) -> None:
    """Whatever it lists, by the name it gives or at the connection itself. The server is never
    asked, for its tools or for what it knows."""
    await scene.build()
    await scene.for_agent()
    exact = replace(await scene.reach(scene.adder), called="docs")
    step = Records(scene).closed("docs/search", "docs/delete")
    step = replace(step, turn=replace(step.turn, place=replace(step.turn.place, platform=platform)))
    assert step.turn.where == ("closed" if platform == "discord" else "nowhere")
    for tool in ("search", "delete"):
        for where in ("docs", exact):
            refused = await call(scene.deps, step, where, tool, {}, via="use_tool")
            assert refused == Refused("Docs has no tool with that name.")
        for ask in (True, False):
            assert not await reads_let_through(scene.deps, step, exact, [tool], ask=ask)
        assert isinstance(await readable(scene.deps, step, "docs", tool), Refused)
    assert await list_tools(scene.deps, step, exact) == []
    assert await step_let_through(scene.deps, step, exact) == (
        [], Refused("Docs has no tool with that name.")
    )  # fmt: skip
    assert await read_knowledge(scene.deps, step, "docs", "docs://faq") == Refused(
        "Docs has only tools."
    )
    assert scene.server.methods == []


async def test_a_closed_steps_list_has_the_levels_its_calls_have(scene: Scene) -> None:
    """A read no admin set, and not one that an admin made ask."""
    await scene.build()
    await scene.for_agent()
    records = Records(scene)
    exact, step = await records.reach(), records.closed("docs/read_item")

    async def levels() -> object:
        found = await list_tools(records.deps, step, exact)
        assert isinstance(found, list)
        return [(tool.name, tool.level) for tool in found]

    assert await levels() == [("read_item", "full")]
    async with scene.sessions.begin() as session:
        await review.note_listing(session, scene.conn, [{"name": "read_item"}])
        await store.set_level(
            session, tenant_id=scene.conn.tenant_id, connection_id=scene.conn.id,
            name="read_item", level="ask",
        )  # fmt: skip
    assert await levels() == []


async def test_why_a_step_lacks_a_tool_is_first_what_may_pass(scene: Scene) -> None:
    """One that is no step's is refused for good, and the others' rules could not be read now."""
    await scene.build()
    await scene.for_agent()
    records = Records(scene)
    exact, step = await records.reach(), records.closed("docs/pay", "docs/read_item")

    async def busy(*_: object) -> Rule:
        raise Stop("rule_denied", "Not now.", again=True)

    found = await step_let_through(records.deps, replace(step, verdict=busy), exact)
    assert found == ([], Refused("Not now.", again=True))

    def unread() -> AsyncSession:
        raise OSError

    upstream = replace(records.deps.upstream, sessions=cast(Any, unread))
    tools, why = await step_let_through(replace(records.deps, upstream=upstream), step, exact)
    assert (tools, why is not None and why.again) == ([], True), "nor what the agent may use"
    found = await step_let_through(records.deps, step, exact)
    assert [tool["name"] for tool in found[0]] == ["read_item"]
    assert found[1] == Refused("Docs has no tool with that name.")


async def test_an_exact_call_keeps_its_signed_server(scene: Scene) -> None:
    """The same id and address under another declaration is another target."""
    await scene.build()
    await scene.for_agent()
    found = replace(await scene.reach(scene.adder), called="docs")
    other = replace(found, connection=found.connection.model_copy(update={"signed_server": "x"}))
    agent = scene.agent(scene.adder)
    assert isinstance(await call(scene.deps, agent, found, "search", {}, via="use_tool"), dict)
    assert isinstance(await call(scene.deps, agent, other, "search", {}, via="use_tool"), Refused)


async def test_a_steps_list_hides_what_a_rule_stops(scene: Scene) -> None:
    """The list and the call ask the same rules."""
    await scene.build()
    await scene.for_agent()
    records = Records(scene)
    exact, step = await records.reach(), records.closed("docs/read_item", "docs/finish")

    async def rule(reach: Reach, tool: Offered, arguments: object) -> Rule:
        return "deny" if tool.name == "read_item" else "alone"

    async def names(who: ByAgent) -> list[object]:
        return [tool["name"] for tool in (await step_let_through(records.deps, who, exact))[0]]

    assert await names(step) == ["read_item", "finish"]
    assert await names(replace(step, verdict=rule)) == ["finish"]
    assert await names(replace(step, verdict=_says("allow"))) == ["read_item"], "needs its yes"
    assert await names(records.closed("docs/finish")) == ["finish"]
    await scene.pause()
    assert await names(step) == []
    assert records.asked == []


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
    await scene.set_level("delete", "ask")
    scene.server.answers["tools/call"] = httpx.Response(503)

    unsure = await call(scene.deps, scene.adder, "docs", "delete", {}, via="make_change")
    scene.server.answers["tools/call"] = httpx.Response(403)
    refused = await call(scene.deps, scene.adder, "docs", "delete", {}, via="make_change")

    assert unsure == Refused(
        "Docs did not confirm this. It may have happened. Check before you try again."
    )
    assert refused == Refused("Docs did not let you in. Ask whoever added it."), "nothing was done"


async def test_skills_and_knowledge_are_read_after_the_yes(scene: Scene) -> None:
    await scene.build()
    await scene.share_with_everyone(yes=False)
    waits = await read_skill(scene.deps, scene.colleague, "docs", "notes")
    assert isinstance(waits, Refused) and scene.server.methods == []
    assert await copy_skill(scene.deps, scene.colleague, "docs", "notes") == waits
    await scene.say_yes()

    read = await read_skill(scene.deps, scene.colleague, "docs", "notes")
    copied = await copy_skill(scene.deps, scene.colleague, "docs", "notes")
    via_knowledge = await read_knowledge(scene.deps, scene.colleague, "docs", SKILL_URI)
    faq = await read_knowledge(scene.deps, scene.colleague, "docs", "docs://faq")
    listed = await list_knowledge(scene.deps, scene.colleague, await scene.reach(scene.colleague))

    assert read == SKILL_MD.decode()
    assert isinstance(copied, ServerSkill) and copied.files["SKILL.md"] == SKILL_MD, "all of it"
    assert isinstance(via_knowledge, Refused), "a skill's file is no knowledge"
    assert faq == "Ask us anything."
    assert listed == [("FAQ", "docs://faq")], f"knowledge lists no skill files, got {listed!r}"
    assert await scene.records() == [
        ("docs/read_knowledge", "no_such_tool"),
        ("docs/read_knowledge", "ran"),
        *[("docs/read_skill", "needs_yes")] * 2,
        *[("docs/read_skill", "ran")] * 2,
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

    docs = await recent(scene.sessions, person, connection=scene.conn, deps=scene.deps)
    his = scene.colleague.account_id
    mine = await recent(scene.sessions, person, account_id=his, deps=scene.deps)

    assert [c.tool for c in docs] == [f"t{n}" for n in reversed(range(len(reasons)))]
    assert {c.connection_key for c in docs} == {"docs"}, "another connection and operation drop out"
    assert [(c.connection_key, c.tool, c.ran, c.why) for c in mine] == [
        ("wiki", UNNAMED, True, None)
    ], "no connection of theirs has that name"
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
    found = await recent(scene.sessions, person, deps=scene.deps)
    assert [(c.connection_key, c.tool) for c in found] == [
        ("wiki", "t"),
        ("docs", "a-b_c.d"),
        ("unknown", UNNAMED),
        ("docs", "unknown"),
    ]
    by_connection = await recent(scene.sessions, person, connection=scene.conn, deps=scene.deps)
    assert [c.connection_key for c in by_connection] == ["wiki", "docs", "docs"], (
        "a call under an agent's own name for it is this connection's too"
    )
    earlier = scene.conn.model_copy(update={"created_at": found[0].at + timedelta(seconds=1)})
    assert await recent(scene.sessions, person, connection=earlier, deps=scene.deps) == []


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
