"""One card connects a server and gives it to the agent: who presses what, what each press
writes, and when the agent goes on."""

from __future__ import annotations

import asyncio
import json
import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from daimon.core._models import CredentialRequest, TaskContinuation
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import agents, connect, requests
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed, Step
from daimon.core.connections.model import Actor, Decided, Refused
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.posted_controls.cards import card_for_request, card_text
from daimon.core.stores import agent_owners, connection_agent_people, connection_consents
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores import mcp_oauth_flows as flows
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.domain import CredentialRequestRow
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy import select

from .conftest import AGENT_ID, NOW, World

URL = "https://mcp.tracker.example.com/mcp"
AUTH = "https://auth.example.com"
KEY = "sk-very-secret"
WORK = "file this bug"
Wants = Literal["none", "key", "person"]
Who = Literal["admin", "owner", "member"]


def _tool(name: str, *, reads: bool = False, words: str = "Does it") -> dict[str, object]:
    return {
        "name": name,
        "description": words,
        "inputSchema": {"type": "object"},
        "annotations": {"readOnlyHint": reads},
    }


@dataclass
class Server:
    """A server that wants no sign-in, a key or a person's own sign-in."""

    wants: Wants = "none"
    tools: list[dict[str, object]] = field(
        default_factory=lambda: [_tool("find_bug", reads=True), _tool("file_bug")]
    )
    answer: httpx.Response | Exception | None = None
    """What every request gets instead."""

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if isinstance(self.answer, Exception):
            raise self.answer
        if self.answer is not None:
            return self.answer
        if request.headers["host"] == "auth.example.com":
            ends = {
                "authorization_endpoint": f"{AUTH}/authorize",
                "token_endpoint": f"{AUTH}/t",
            }
            return httpx.Response(
                200, json={"issuer": AUTH, "registration_endpoint": f"{AUTH}/r", **ends}
            )
        if "/.well-known/" in request.url.path:
            if self.wants != "person":
                return httpx.Response(404)
            return httpx.Response(200, json={"resource": URL, "authorization_servers": [AUTH]})
        given = request.headers.get("authorization")
        if self.wants != "none" and given != f"Bearer {'at' if self.wants == 'person' else KEY}":
            return httpx.Response(401)
        if request.method != "POST":
            return httpx.Response(405)
        message = json.loads(request.content)
        if message["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = {"tools": self.tools} if message["method"] == "tools/list" else {}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


@dataclass
class Scene:
    """An agent owned by the workspace's member; `other_member` owns nothing."""

    world: World
    server: Server
    deps: CallDeps
    agent: Any

    def who(self, who: Who) -> Actor:
        return {
            "admin": self.world.admin,
            "owner": self.world.member,
            "member": self.world.other_member,
        }[who]

    async def ask(self, actor: Actor, *, private: bool = False, url: str = URL) -> Any:
        return await connect.propose(
            self.deps,
            actor,
            self.agent,
            url=url,
            name=None,
            conversation="t-1" if private else None,
        )

    async def post(
        self, actor: Actor, found: Proposed, kind: Any = "connect", **more: Any
    ) -> CredentialRequestRow:
        """The row a chat tool saves with the card it posts."""
        async with self.deps.upstream.sessions.begin() as session:
            return await create_credential_request(
                session,
                token=uuid.uuid4().hex,
                kind=kind,
                tenant_id=self.world.tenant_id,
                agent_id=derive_agent_uuid(tenant_id=self.world.tenant_id, ma_agent_id=AGENT_ID),
                account_id=actor.person.account_id,
                target=found.name,
                mcp_server_url=found.url,
                requester_platform_user_id=actor.person.platform_user_id,
                channel_id="c-1",
                expires_at=more.pop("expires_at", NOW + timedelta(minutes=10)),
                idempotency_key=uuid.uuid4(),
                target_ma_agent_id=AGENT_ID,
                target_name="helper",
                requested_work=WORK,
                platform="discord",
                parent_channel_id="c-1",
                origin_thread_id="t-1",
                connection_id=found.connection_id,
                shown=found.shown.model_dump(mode="json"),
                own_turn=True,
                **more,
            )

    async def card(self, actor: Actor, *, private: bool = False) -> CredentialRequestRow:
        found = await self.ask(actor, private=private)
        assert isinstance(found, Proposed), found
        return await self.post(actor, found)

    async def press(
        self, actor: Actor, row: CredentialRequestRow, *, key: str | None = None
    ) -> Step:
        return await connect.press(self.deps, actor, row.token, key=key, located=True)

    async def through(self, actor: Actor, row: CredentialRequestRow) -> Step:
        """Press, and enter the key or sign in where the server wants it."""
        step = await self.press(actor, row)
        if step.kind == "form":
            return await self.press(actor, row, key=KEY)
        return await self.sign_in(step) if step.kind == "link" else step

    async def sign_in(self, step: Step) -> Step:
        assert step.link is not None and step.row is not None and step.state == "received"
        state = parse_qs(urlsplit(step.link).query)["state"][0]
        async with self.deps.upstream.sessions.begin() as session:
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
        wire = httpx.MockTransport(lambda _r: httpx.Response(200, json={"access_token": "at"}))
        async with httpx.AsyncClient(transport=wire) as http:
            return await connect.signed_in(
                self.deps, http, flow=flow, row=step.row, code="c", configured_client=False
            )

    async def connection(self) -> store.ConnectionRow | None:
        async with self.deps.upstream.sessions() as session:
            found = await store.list_connections(session, tenant_id=self.world.tenant_id)
        assert len(found) < 2
        return found[0] if found else None

    async def given(self) -> bool:
        async with self.deps.upstream.sessions() as session:
            return bool(
                await store.agent_connections(
                    session, tenant_id=self.world.tenant_id, agent_id=AGENT_ID
                )
            )

    async def tool_states(self) -> dict[str, str]:
        conn = await self.connection()
        assert conn is not None
        async with self.deps.upstream.sessions() as session:
            rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return {row.name: row.state for row in rows}

    async def open(self) -> list[Any]:
        async with self.deps.upstream.sessions() as session:
            return await queue.list_open(session, tenant_id=self.world.tenant_id)

    async def goes_on(self) -> list[tuple[uuid.UUID, str | None, str | None, bool]]:
        """The turns that wait to start: for whom, where, with which words, ready to start."""
        async with self.deps.upstream.sessions() as session:
            rows = (await session.scalars(select(TaskContinuation))).all()
        return [
            (r.requester_account_id, r.thread_id, r.requested_work, r.available_at is not None)
            for r in rows
        ]


@pytest.fixture
async def scene(world: World) -> Scene:
    server = Server()
    made_by = {"daimon_account": str(world.member.person.account_id)}
    world.state.agents[AGENT_ID]["metadata"].update(made_by)
    agent = await world.deps.client.beta.agents.retrieve(AGENT_ID)
    async with world.deps.sessions.begin() as session:
        await agent_owners.set_owner(
            session,
            tenant_id=world.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=AGENT_ID),
            owner_account_id=world.member.person.account_id,
            source="created",
        )
    deps = CallDeps(
        upstream=UpstreamDeps(
            sessions=world.deps.sessions,
            fernet=world.deps.fernet,
            identity=McpIdentitySettings(),
            clock=lambda: NOW,
            resolve=_public,
            wire=httpx.MockTransport(server),
        ),
        settings=make_settings(),
        tools=ToolsCache(),
        app_root_url="https://daimon.example.com",
        changes=world.deps,
    )
    return Scene(world, server, deps, agent)


# Who presses what (the table in the design)


@pytest.mark.parametrize("wants", ["none", "key", "person"])
@pytest.mark.parametrize("who", ["admin", "owner", "member"])
async def test_one_card_ends_in_the_agent_going_on(scene: Scene, who: Who, wants: Wants) -> None:
    scene.server.wants, actor = wants, scene.who(who)
    row = await scene.card(actor)
    asked = card_text(card_for_request(row, state="requested"))
    assert URL in asked and "helper" in asked, "the address and the agent are in view"
    assert await scene.connection() is None, "nothing is saved before the press"

    step = await scene.through(actor, row)

    assert (step.kind, step.state) == ("done", "applied"), step
    conn = await scene.connection()
    assert conn is not None and (conn.changes, conn.sign_in) == ("ask", wants)
    assert conn.added_by == actor.person.account_id
    at_once = who == "admin" and wants == "none"
    assert conn.reviewed is at_once
    want = "approved" if at_once else "waiting"
    assert await scene.tool_states() == {"find_bug": want, "file_bug": want}
    [*waits] = await scene.open()
    assert [r.kind for r in waits] == (
        [] if at_once else ["agent"] if who == "member" else ["tools"]
    ), "one request for the admins, and none where the asker was one and approved on the card"
    words = (actor.person.account_id, "t-1", WORK, True)
    assert await scene.goes_on() == ([] if who == "member" else [words])
    assert await scene.given() is (who != "member")

    if waits:
        assert waits[0].form_id == (None if who == "owner" else row.token)
        done = await requests.decide(
            scene.deps.changes, scene.world.other_admin, waits[0].id, approve=True
        )
        assert isinstance(done, Decided)
        assert await scene.open() == [], "one admin press ends it"
    assert await scene.given() and await scene.goes_on() == [words], "once, as the asker"
    assert set((await scene.tool_states()).values()) == {"approved"}
    async with scene.deps.upstream.sessions() as session:
        assert await connection_agent_people.allowed(
            session,
            tenant_id=conn.tenant_id,
            agent_id=AGENT_ID,
            account_id=actor.person.account_id,
        ) == ({conn.id} if wants == "person" else set()), "their press was their yes"


@pytest.mark.parametrize("approve", [True, False])
async def test_a_member_in_a_private_chat_goes_on_at_once(scene: Scene, approve: bool) -> None:
    actor = scene.who("member")
    row = await scene.card(actor, private=True)
    assert "You can use it in this chat at once." in card_text(
        card_for_request(row, state="requested")
    )
    await scene.through(actor, row)
    assert len(await scene.goes_on()) == 1 and not await scene.given()
    key = ConsentKey(scene.world.tenant_id, actor.person.account_id, AGENT_ID, "discord", "t-1")
    async with scene.deps.upstream.sessions() as session:
        assert await connection_consents.is_allowed(session, key, now=datetime.now(UTC)), (
            "the press was their yes there"
        )
    [waits] = await scene.open()
    await requests.decide(scene.deps.changes, scene.world.admin, waits.id, approve=approve)
    assert len(await scene.goes_on()) == 1, "an approval does not run the work twice"
    assert await scene.given() is approve


async def test_nothing_goes_on_when_an_admin_declines(scene: Scene) -> None:
    actor = scene.who("member")
    await scene.through(actor, await scene.card(actor))
    [waits] = await scene.open()
    await requests.decide(scene.deps.changes, scene.world.admin, waits.id, approve=False)
    assert await scene.goes_on() == [] and not await scene.given()


@pytest.mark.parametrize("sign_in", ["person", "signed"])
async def test_a_later_person_presses_once(scene: Scene, sign_in: store.SignIn) -> None:
    later = scene.who("member")
    async with scene.deps.upstream.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.world.tenant_id, key="tracker", name="Tracker", url=URL,
            sign_in=sign_in, signed_server="records" if sign_in == "signed" else None,
            added_by=None,
        )  # fmt: skip
        await agents.add_to_agent(session, conn, AGENT_ID, by=None)
    shown = await connect.sign_in_card(scene.deps, later, conn, AGENT_ID)
    assert not isinstance(shown, Refused)
    row = await scene.post(
        later, Proposed(conn.name, conn.url, conn.id, shown), "connection_sign_in"
    )
    scene.server.wants = "person"
    step = await scene.press(later, row)
    assert step.kind == ("link" if sign_in == "person" else "done"), "a signed one has no page"
    if step.kind == "link":
        await scene.sign_in(step)
    else:
        assert shown.account and shown.account in card_text(
            card_for_request(row, state="requested")
        )
    async with scene.deps.upstream.sessions() as session:
        assert await connection_agent_people.allowed(
            session,
            tenant_id=conn.tenant_id,
            agent_id=AGENT_ID,
            account_id=later.person.account_id,
        ) == {conn.id}
    assert len(await scene.goes_on()) == 1 and await scene.open() == []


async def test_an_address_someone_added(scene: Scene) -> None:
    """Whoever may use it is offered that one; anyone else learns only that it is there."""
    owner, stranger = scene.who("owner"), scene.who("member")
    async with scene.deps.upstream.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.world.tenant_id, key="ours", name="Our secret project",
            url=URL, sign_in="none", signed_server=None, added_by=owner.person.account_id,
        )  # fmt: skip
    assert await scene.ask(stranger) == Refused(connect.ELSEWHERE)
    found = await scene.ask(owner)
    assert isinstance(found, Proposed) and found.connection_id == conn.id
    row = await scene.post(owner, found)
    assert (await scene.through(owner, row)).kind == "done" and await scene.given()
    again = await scene.ask(owner)
    assert isinstance(again, Refused) and "already has" in again.text


# Cards that end without a yes


async def test_a_card_works_once_and_for_its_person_only(scene: Scene) -> None:
    admin, other = scene.who("admin"), scene.who("member")
    row = await scene.card(admin)
    assert (await scene.press(other, row)).kind == "refused"
    ends = await asyncio.gather(scene.press(admin, row), scene.press(admin, row))
    assert sorted(step.kind for step in ends) == ["done", "refused"]
    assert len(await scene.goes_on()) == 1 and await scene.connection() is not None

    late = await scene.post(
        admin,
        replace_address(await scene.ask(admin, url="https://b.example.com/mcp")),
        expires_at=NOW,
    )
    step = await scene.press(admin, late)
    assert step.kind == "refused" and "Ask Daimon to connect" in step.text
    assert len(await scene.goes_on()) == 1


def replace_address(found: Any) -> Proposed:
    assert isinstance(found, Proposed), found
    return found


async def test_a_refused_key_can_be_entered_again(
    scene: Scene, caplog: pytest.LogCaptureFixture
) -> None:
    admin = scene.who("admin")
    scene.server.wants = "key"
    row = await scene.card(admin)
    wrong = "sk-wrong-and-secret"
    for key in ("  ", "x" * 5000, wrong):
        step = await scene.press(admin, row, key=key)
        assert (step.kind, step.row) == ("refused", None), "the card stays"
        assert wrong not in step.text and wrong not in caplog.text
    assert await scene.connection() is None
    step = await scene.press(admin, row, key=KEY)
    assert step.kind == "done" and step.row is not None
    assert KEY not in step.row.model_dump_json() and KEY not in caplog.text


# Between the card and the press


@pytest.mark.parametrize("change", ["agent_gone", "pinned", "demoted", "added", "asks_for_sign_in"])
async def test_what_changed_since_the_card_ends_it(scene: Scene, change: str) -> None:
    actor = scene.who("owner" if change in ("pinned", "demoted") else "admin")
    row = await scene.card(actor)
    owner_of = derive_agent_uuid(tenant_id=scene.world.tenant_id, ma_agent_id=AGENT_ID)
    async with scene.deps.upstream.sessions.begin() as session:
        if change == "agent_gone":
            scene.world.state.agents.pop(AGENT_ID)
        elif change == "asks_for_sign_in":
            scene.server.wants = "key"
        elif change == "demoted":
            await agent_owners.clear_owner(
                session, tenant_id=scene.world.tenant_id, agent_id=owner_of
            )
        elif change == "added":
            await store.create_connection(
                session, tenant_id=scene.world.tenant_id, key="x", name="X", url=URL,
                sign_in="none", signed_server=None, added_by=None,
            )  # fmt: skip
        else:
            await set_access_policy(
                session,
                tenant_id=scene.world.tenant_id,
                policy=TenantAccessPolicy(
                    channel_rules={"C9": ChannelRule(readers="own", writers="own")},
                    agent_rules={"helper": AgentRule(runs_in=("C9",))},
                ),
            )
    step = await scene.press(actor, row)
    assert (step.kind, step.state) == ("refused", "refused") and step.row is not None
    assert await scene.goes_on() == [] and not await scene.given()
    assert "Ask Daimon" in card_text(card_for_request(step.row, state=step.state))
    assert (await scene.press(actor, row)).text != step.text, "the card is spent"


async def test_a_press_approves_only_the_wordings_on_its_card(scene: Scene) -> None:
    admin = scene.who("admin")
    row = await scene.card(admin)
    scene.server.tools = [_tool("find_bug", reads=True), _tool("file_bug", words="New words")]
    step = await scene.press(admin, row)
    assert step.kind == "done"
    assert await scene.tool_states() == {"find_bug": "approved", "file_bug": "waiting"}
    [waits] = await scene.open()
    assert (waits.kind, waits.form_id) == ("tools", row.token)


# A server that is hostile, slow or down


@pytest.mark.parametrize(
    ("answer", "says"),
    [
        (httpx.ReadTimeout("slow"), "in time"),
        (httpx.ConnectError("down"), "could not be reached"),
        (httpx.Response(302, headers={"location": "http://127.0.0.1/"}), "somewhere else"),
        (httpx.Response(200, text="<html>hello</html>"), "No tools"),
        (httpx.Response(200, content=b"x" * (2 * 1024 * 1024)), "No tools"),
    ],
)
async def test_a_server_that_does_not_answer_gets_no_card(
    scene: Scene, answer: Any, says: str
) -> None:
    scene.server.answer = answer
    found = await scene.ask(scene.who("admin"))
    assert isinstance(found, Refused) and says in found.text


async def test_five_hundred_tools_are_counted_and_none_approved(scene: Scene) -> None:
    admin = scene.who("admin")
    scene.server.tools = [_tool(f"tool_{n}_with_a_long_name") for n in range(500)]
    row = await scene.card(admin)
    text = card_text(card_for_request(row, state="requested"))
    assert "It has 500 tools." in text and len(text) < 1000
    assert (await scene.press(admin, row)).kind == "done"
    assert set((await scene.tool_states()).values()) == {"waiting"}
    assert [r.kind for r in await scene.open()] == ["tools"]


async def test_a_server_that_went_down_does_not_hold_the_press(scene: Scene) -> None:
    owner = scene.who("owner")
    row = await scene.card(owner)
    scene.server.answer = httpx.ConnectError("down")
    assert (await scene.press(owner, row)).kind == "done"
    assert await scene.given() and len(await scene.goes_on()) == 1


async def test_names_from_a_server_are_plain_and_short(scene: Scene) -> None:
    scene.server.tools = [_tool("**@everyone** [x](https://bad.example.com)" + "y" * 200)]
    text = card_text(card_for_request(await scene.card(scene.who("admin")), state="requested"))
    assert "**" not in text and "@everyone" not in text and "y" * 80 not in text


async def test_no_card_without_encryption_keys(scene: Scene) -> None:
    scene.server.wants = "key"
    scene.deps = replace(scene.deps, upstream=replace(scene.deps.upstream, fernet=None))
    assert isinstance(await scene.ask(scene.who("admin")), Refused)
    async with scene.deps.upstream.sessions() as session:
        assert (await session.scalars(select(CredentialRequest))).all() == []
