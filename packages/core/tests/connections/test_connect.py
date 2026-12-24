"""One card connects a server for the person who presses it: what each press writes, and when
the agent goes on."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import httpx
import pytest
from daimon.core._models import CredentialRequest, TaskContinuation
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import connect
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed, Step
from daimon.core.connections.model import Actor, Refused
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.posted_controls.cards import card_for_request, card_text
from daimon.core.stores import connection_consents
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.domain import CredentialRequestRow
from daimon.testing.connection_server import (
    KEY,
    URL,
    ConnectionServer,
    Wants,
    finish_sign_in,
    public_address,
    tool,
)
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy import select

from .conftest import AGENT_ID, NOW, World

WORK = "file this bug"
Who = Literal["admin", "member"]


@dataclass
class Scene:
    world: World
    server: ConnectionServer
    deps: CallDeps

    def who(self, who: Who) -> Actor:
        return self.world.admin if who == "admin" else self.world.member

    async def ask(self, actor: Actor, *, private: bool = False, url: str = URL) -> Any:
        return await connect.propose(
            self.deps,
            actor,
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
        return await connect.press(self.deps, actor, row.token, key=key)

    async def through(self, actor: Actor, row: CredentialRequestRow) -> Step:
        """Press, and enter the key or sign in where the server wants it."""
        step = await self.press(actor, row)
        if step.kind == "form":
            return await self.press(actor, row, key=KEY)
        return await self.sign_in(step) if step.kind == "link" else step

    async def sign_in(self, step: Step) -> Step:
        assert step.link is not None and step.row is not None and step.state == "received"
        return await finish_sign_in(self.deps, step.link)

    async def connection(self) -> store.ConnectionRow | None:
        async with self.deps.upstream.sessions() as session:
            found = await store.list_connections(session, tenant_id=self.world.tenant_id)
        assert len(found) < 2
        return found[0] if found else None

    async def yeses(self, actor: Actor) -> set[uuid.UUID | None]:
        """What the person allowed the agent in the private chat `t-1`."""
        key = ConsentKey(self.world.tenant_id, actor.person.account_id, AGENT_ID, "discord", "t-1")
        async with self.deps.upstream.sessions() as session:
            return set(await connection_consents.held(session, key, now=datetime.now(UTC)))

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
    server = ConnectionServer()
    deps = CallDeps(
        upstream=UpstreamDeps(
            sessions=world.deps.sessions,
            fernet=world.deps.fernet,
            identity=McpIdentitySettings(),
            clock=lambda: NOW,
            resolve=public_address,
            wire=httpx.MockTransport(server),
        ),
        settings=make_settings(),
        tools=ToolsCache(),
        app_root_url="https://daimon.example.com",
        changes=world.deps,
    )
    return Scene(world, server, deps)


# Who presses what


@pytest.mark.parametrize("private", [True, False])
@pytest.mark.parametrize("wants", ["none", "key", "person"])
@pytest.mark.parametrize("who", ["admin", "member"])
async def test_one_card_connects_it_for_the_person_alone_and_the_work_goes_on(
    scene: Scene, who: Who, wants: Wants, private: bool
) -> None:
    """Claim 4: a press in a private chat is a yes for that connection there; in a room it is
    no yes, for an admin neither."""
    scene.server.wants, actor = wants, scene.who(who)
    row = await scene.card(actor, private=private)
    asked = card_text(card_for_request(row, state="requested"))
    assert URL in asked and "Only you have it." in asked, "the address and whose it is, in view"
    where = "in this chat until tomorrow." if private else "in a private chat with you."
    assert f"helper can use it {where}" in asked
    assert await scene.connection() is None, "nothing is saved before the press"

    step = await scene.through(actor, row)

    assert (step.kind, step.state) == ("done", "applied"), step
    conn = await scene.connection()
    assert conn is not None and (conn.changes, conn.sign_in) == ("ask", wants)
    assert conn.added_by == actor.person.account_id and not conn.reviewed
    async with scene.deps.upstream.sessions() as session:
        assert await store.list_shares(session, tenant_id=conn.tenant_id) == [], "theirs alone"
    assert await scene.tool_states() == {"find_bug": "waiting", "file_bug": "waiting"}
    assert await scene.open() == [], "no admin is asked: nobody else has it"
    assert await scene.goes_on() == [(actor.person.account_id, "t-1", WORK, True)]
    assert await scene.yeses(actor) == ({conn.id} if private else set()), "never for all"


@pytest.mark.parametrize("private", [True, False])
@pytest.mark.parametrize("sign_in", ["person", "signed"])
async def test_a_later_person_presses_once(
    scene: Scene, sign_in: store.SignIn, private: bool
) -> None:
    later = scene.who("member")
    async with scene.deps.upstream.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.world.tenant_id, key="tracker", name="Tracker", url=URL,
            sign_in=sign_in, signed_server="records" if sign_in == "signed" else None,
            added_by=None,
        )  # fmt: skip
    where = "t-1" if private else None
    unseen = await connect.sign_in_card(scene.deps, later, conn, conversation=where)
    assert isinstance(unseen, Refused), "nobody shared it with them"
    async with scene.deps.upstream.sessions.begin() as session:
        await store.add_share(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, audience="everyone",
            state="approved", requested_by=None,
        )  # fmt: skip
    found = await connect.sign_in_card(scene.deps, later, conn, conversation=where)
    if sign_in == "signed":
        assert isinstance(found, Refused), "Daimon signs them in itself, so there is no card"
        return
    assert isinstance(found, Proposed) and found.kind == "connection_sign_in", found
    row = await scene.post(later, found, "connection_sign_in")
    scene.server.wants = "person"
    step = await scene.press(later, row)
    assert step.kind == "link"
    await scene.sign_in(step)
    assert len(await scene.goes_on()) == 1
    assert [r.kind for r in await scene.open()] == ["tools"], "everyone has it, so an admin reviews"
    assert await scene.yeses(later) == ({conn.id} if private else set())
    assert isinstance(
        await connect.sign_in_card(scene.deps, later, conn, conversation=where), Refused
    ), "they are signed in already"


async def test_an_address_someone_added(scene: Scene) -> None:
    """Whoever has it is told so; anyone else learns only that it is there."""
    owner, stranger = scene.who("admin"), scene.who("member")
    async with scene.deps.upstream.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.world.tenant_id, key="ours", name="Our secret project",
            url=URL, sign_in="key", signed_server=None, added_by=owner.person.account_id,
        )  # fmt: skip
    assert await scene.ask(stranger) == Refused(connect.ELSEWHERE)
    found = await scene.ask(owner)
    assert isinstance(found, Proposed) and found.connection_id == conn.id, "its key is missing"
    scene.server.wants = "key"
    row = await scene.post(owner, found)
    assert (await scene.through(owner, row)).kind == "done"
    assert await scene.ask(owner) == Refused(connect.HAVE_IT)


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


@pytest.mark.parametrize("change", ["added", "asks_for_sign_in"])
async def test_what_changed_since_the_card_ends_it(scene: Scene, change: str) -> None:
    actor = scene.who("admin")
    row = await scene.card(actor)
    if change == "asks_for_sign_in":
        scene.server.wants = "key"
    else:
        async with scene.deps.upstream.sessions.begin() as session:
            await store.create_connection(
                session, tenant_id=scene.world.tenant_id, key="x", name="X", url=URL,
                sign_in="none", signed_server=None, added_by=None,
            )  # fmt: skip
    step = await scene.press(actor, row)
    assert (step.kind, step.state) == ("refused", "refused") and step.row is not None
    assert await scene.goes_on() == [] and await scene.yeses(actor) == set()
    assert "Ask Daimon" in card_text(card_for_request(step.row, state=step.state))
    assert (await scene.press(actor, row)).text != step.text, "the card is spent"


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


async def test_five_hundred_tools_leave_the_card_short_and_none_approved(scene: Scene) -> None:
    admin = scene.who("admin")
    scene.server.tools = [tool(f"tool_{n}_with_a_long_name") for n in range(500)]
    row = await scene.card(admin)
    text = card_text(card_for_request(row, state="requested"))
    assert len(text) < 1000
    assert (await scene.press(admin, row)).kind == "done"
    assert set((await scene.tool_states()).values()) == {"waiting"}


async def test_a_server_that_went_down_does_not_hold_the_press(scene: Scene) -> None:
    owner = scene.who("member")
    row = await scene.card(owner)
    scene.server.answer = httpx.ConnectError("down")
    assert (await scene.press(owner, row)).kind == "done"
    assert await scene.connection() is not None and len(await scene.goes_on()) == 1


async def test_names_from_a_server_are_plain_and_short(scene: Scene) -> None:
    scene.server.tools = [tool("**@everyone** [x](https://bad.example.com)" + "y" * 200)]
    text = card_text(card_for_request(await scene.card(scene.who("admin")), state="requested"))
    assert "**" not in text and "@everyone" not in text and "y" * 80 not in text


async def test_no_card_without_encryption_keys(scene: Scene) -> None:
    scene.server.wants = "key"
    scene.deps = replace(scene.deps, upstream=replace(scene.deps.upstream, fernet=None))
    assert isinstance(await scene.ask(scene.who("admin")), Refused)
    async with scene.deps.upstream.sessions() as session:
        assert (await session.scalars(select(CredentialRequest))).all() == []
