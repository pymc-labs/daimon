"""One card connects a server for the person who presses it: what each press writes, and when
the agent goes on."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

import httpx
import pytest
from daimon.core._models import CredentialRequest, TaskContinuation
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import calls, connect, keys, requests
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect import Proposed, Step
from daimon.core.connections.here import Here
from daimon.core.connections.model import KEYS_OFF, Actor, Done, Refused
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.posted_controls.cards import ALREADY_USED_MESSAGE, card_for_request, card_text
from daimon.core.stores import connection_consents
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.credential_requests import (
    create_credential_request,
    peek_credential_request,
)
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
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from .conftest import AGENT_ID, NOW, World
from .support import named_space

WORK = "file this bug"
Who = Literal["admin", "member"]
READERS = "People in #growth can read the answers."
ROOM = Here("t-1", READERS)
PRIVATE = Here("t-1", stands=True)


@dataclass
class Scene:
    world: World
    server: ConnectionServer
    deps: CallDeps

    def who(self, who: Who) -> Actor:
        return self.world.admin if who == "admin" else self.world.member

    async def ask(self, actor: Actor, *, here: Here = ROOM, url: str = URL) -> Any:
        return await connect.propose(
            self.deps,
            actor,
            url=url,
            name=None,
            here=here,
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

    async def card(self, actor: Actor, *, here: Here = ROOM) -> CredentialRequestRow:
        found = await self.ask(actor, here=here)
        assert isinstance(found, Proposed), found
        return await self.post(actor, found)

    async def press(
        self,
        actor: Actor,
        row: CredentialRequestRow,
        *,
        choice: str | None = "me",
        key: str | None = None,
    ) -> Step:
        return await connect.press(self.deps, actor, row.token, choice=choice, key=key)

    async def through(
        self, actor: Actor, row: CredentialRequestRow, *, choice: str | None = "me"
    ) -> Step:
        """Press, and enter the key or sign in where the server wants it."""
        step = await self.press(actor, row, choice=choice)
        if step.kind == "form":
            return await self.press(actor, row, choice=choice, key=KEY)
        return await self.sign_in(step) if step.kind == "link" else step

    async def sign_in(self, step: Step) -> Step:
        assert step.link is not None and step.row is not None and step.state == "received"
        return await finish_sign_in(self.deps, step.link)

    async def connection(self) -> store.ConnectionRow | None:
        async with self.deps.upstream.sessions() as session:
            found = await store.list_connections(session, tenant_id=self.world.tenant_id)
        assert len(found) < 2
        return found[0] if found else None

    async def yeses(self, actor: Actor, *, private: bool = False) -> set[uuid.UUID]:
        """What the person allowed the agent in the conversation `t-1`, or in every private chat."""
        ids = (self.world.tenant_id, actor.person.account_id, AGENT_ID)
        key = ConsentKey(*ids, "discord", "t-1")
        if private:
            key = ConsentKey(*ids, "", "", "private")
        async with self.deps.upstream.sessions() as session:
            return set(await connection_consents.held(session, key, now=datetime.now(UTC)))

    async def tool_levels(self) -> dict[str, store.Level | None]:
        conn = await self.connection()
        assert conn is not None
        async with self.deps.upstream.sessions() as session:
            rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return {row.name: row.level for row in rows}

    async def stored(self, conn: store.ConnectionRow) -> store.ConnectionRow:
        async with self.deps.upstream.sessions() as session:
            found = await store.get_connection(
                session, tenant_id=conn.tenant_id, connection_id=conn.id
            )
        assert found is not None
        return found

    async def tool_names(self, conn: store.ConnectionRow) -> set[str]:
        async with self.deps.upstream.sessions() as session:
            rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return {row.name for row in rows}

    async def shares(self) -> list[tuple[str, str]]:
        async with self.deps.upstream.sessions() as session:
            rows = await store.list_shares(session, tenant_id=self.world.tenant_id)
        return [(row.audience, row.state) for row in rows]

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


@pytest.mark.parametrize("choice", ["everyone", "me"])
@pytest.mark.parametrize("wants", ["none", "key", "person"])
@pytest.mark.parametrize("who", ["admin", "member"])
async def test_the_first_press_answers_everything_and_the_work_goes_on(
    scene: Scene, who: Who, wants: Wants, choice: str
) -> None:
    """One press says who has it and that the agent may use it in this conversation. An admin's
    share stands at once and approves the tools; a member's asks the admins."""
    scene.server.wants, actor = wants, scene.who(who)
    row = await scene.card(actor)
    card = card_for_request(row, state="requested")
    assert [button.label for button in card.buttons] == [
        "For everyone here", "Only for me", "Cancel",
    ]  # fmt: skip
    asked = card_text(card)
    assert card.headline.endswith("Connect Example?") and READERS in asked
    assert URL.removeprefix("https://") in asked and "https://" not in asked
    approves = "tools with full access: find_bug" if wants == "none" else "for you to approve"
    assert (approves in asked) == (who == "admin"), "an admin sees what a share approves"
    assert await scene.connection() is None, "nothing is saved before the press"

    step = await scene.through(actor, row, choice=choice)

    assert (step.kind, step.state) == ("done", "applied") and step.row is not None, step
    conn = await scene.connection()
    assert conn is not None and conn.sign_in == wants
    assert conn.added_by == actor.person.account_id
    says = card_text(card_for_request(step.row, state="applied"))
    here = "helper can use it here until tomorrow." in says
    match who, choice:
        case "admin", "everyone" if wants == "none":
            assert await scene.shares() == [("everyone", "approved")]
            assert await scene.tool_levels() == {"find_bug": "full", "file_bug": "ask"}
            assert "Everyone here can use it." in says and "that ask first: file_bug" in says
            assert await scene.open() == [] and not here
        case "admin", "everyone":
            # The card could name no tool before the key or sign-in: they wait for the admin.
            assert await scene.shares() == [("everyone", "approved")]
            assert await scene.tool_levels() == {"find_bug": None, "file_bug": None}
            [asks] = await scene.open()
            assert asks.kind == "tools" and set(asks.payload["tools"].values()) == {
                "find_bug", "file_bug",
            }  # fmt: skip
            assert "Everyone here can use it." in says and "once an admin approves them" in says
            assert not here
        case "member", "everyone":
            assert await scene.shares() == [("everyone", "pending")]
            [asks] = await scene.open()
            assert asks.kind == "share" and asks.requested_by == actor.person.account_id
            assert set(asks.payload["tools"].values()) == {"find_bug", "file_bug"}
            assert "An admin has to share it, in the web app or by asking Daimon." in says and here
        case _:
            assert await scene.shares() == [] and await scene.open() == [], "nobody is asked"
            assert says.startswith("✅ Example is connected for you.") and here
    if (who, choice, wants) != ("admin", "everyone", "none"):
        assert await scene.tool_levels() == {"find_bug": None, "file_bug": None}
    if (who, choice) != ("admin", "everyone"):
        assert not conn.reviewed
    assert await scene.goes_on() == [(actor.person.account_id, "t-1", WORK, True)]
    assert await scene.yeses(actor) == {conn.id}, "never for all"
    assert await scene.yeses(actor, private=True) == set(), "nor for their private chats"


async def test_in_a_private_chat_nobody_else_reads(scene: Scene) -> None:
    actor = scene.who("member")
    row = await scene.card(actor, here=PRIVATE)
    asked = card_text(card_for_request(row, state="requested"))
    lasts = "helper can use it in your private chats until you stop it."
    assert "can read the answers" not in asked and lasts in asked
    step = await scene.press(actor, row)
    assert step.kind == "done" and step.row is not None
    assert lasts in card_text(card_for_request(step.row, state="applied"))
    assert len(await scene.yeses(actor, private=True)) == 1, "one that stands"
    assert await scene.yeses(actor) == set()


async def test_a_press_in_a_turn_that_is_not_theirs_is_no_yes(scene: Scene) -> None:
    """In a task another agent handed over the press connects it; the agent still asks."""
    actor = scene.who("member")
    step = await scene.press(actor, await scene.card(actor, here=Here(None, READERS)))
    assert step.row is not None and await scene.yeses(actor) == set()
    assert await scene.yeses(actor, private=True) == set()
    text = card_text(card_for_request(step.row, state="applied"))
    assert "helper asks you before it uses it." in text


@pytest.mark.parametrize("gone", [False, True])
async def test_in_a_room_of_one_space_it_is_for_that_space(scene: Scene, gone: bool) -> None:
    """A Space that went before the press leaves it theirs alone, never everyone's."""
    actor = scene.who("admin")
    space = await named_space(scene.world.deps.sessions, scene.world.tenant_id, "Growth")
    here = replace(ROOM, space=(uuid.uuid4() if gone else space, "Growth"))
    row = await scene.card(actor, here=here)
    assert card_for_request(row, state="requested").buttons[0].label == "For Growth"
    step = await scene.press(actor, row, choice="everyone")
    assert step.row is not None and step.kind == "done"
    text = card_text(card_for_request(step.row, state="applied"))
    assert ("People in Growth can use it." in text) == (not gone)
    assert ("connected for you" in text) == gone
    assert await scene.shares() == ([] if gone else [("space", "approved")])


@pytest.mark.parametrize("choice", ["cancel", None, "all"])
async def test_cancel_connects_nothing_and_an_unknown_answer_is_none(
    scene: Scene, choice: str | None
) -> None:
    actor = scene.who("member")
    row = await scene.card(actor)
    step = await scene.press(actor, row, choice=choice)
    assert await scene.connection() is None and await scene.goes_on() == []
    if choice != "cancel":
        assert (step.kind, step.row) == ("refused", None), "the card stays"
        assert (await scene.press(actor, row)).kind == "done"
        return
    assert (step.kind, step.state) == ("done", "refused") and step.row is not None
    text = card_text(card_for_request(step.row, state="refused"))
    assert "Example is not connected." in text
    assert (await scene.press(actor, row)).kind == "refused", "the card is spent"


async def test_an_admin_approves_only_the_tools_the_card_named(scene: Scene) -> None:
    """A tool the server adds between the card and the press waits for a request of its own."""
    admin = scene.who("admin")
    row = await scene.card(admin)
    scene.server.tools = [*scene.server.tools, tool("wipe")]
    step = await scene.press(admin, row, choice="everyone")
    assert (await scene.tool_levels())["wipe"] is None
    assert [asks.kind for asks in await scene.open()] == ["tools"]
    assert step.row is not None and "wipe" not in card_text(
        card_for_request(step.row, state="applied")
    )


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
    where = PRIVATE if private else ROOM
    unseen = await connect.sign_in_card(scene.deps, later, conn, here=where)
    assert isinstance(unseen, Refused), "nobody shared it with them"
    async with scene.deps.upstream.sessions.begin() as session:
        await store.add_share(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, audience="everyone",
            state="approved", requested_by=None,
        )  # fmt: skip
    found = await connect.sign_in_card(scene.deps, later, conn, here=where)
    if sign_in == "signed":
        assert isinstance(found, Refused), "Daimon signs them in itself, so there is no card"
        return
    assert isinstance(found, Proposed) and found.kind == "connection_sign_in", found
    row = await scene.post(later, found, "connection_sign_in")
    card = card_for_request(row, state="requested")
    assert len(card.buttons) == 1 and (READERS in card_text(card)) == (not private)
    scene.server.wants = "person"
    step = await scene.press(later, row, choice=None)
    assert step.kind == "link"
    await scene.sign_in(step)
    assert len(await scene.goes_on()) == 1
    assert [r.kind for r in await scene.open()] == ["tools"], "everyone has it, so an admin reviews"
    assert await scene.yeses(later, private=private) == {conn.id}
    assert await scene.yeses(later, private=not private) == set(), "the one the card said"
    lasts = "in your private chats until you stop it." if private else "here until tomorrow."
    assert lasts in card_text(card)
    assert isinstance(await connect.sign_in_card(scene.deps, later, conn, here=where), Refused), (
        "they are signed in already"
    )


@pytest.mark.parametrize(("has", "asks"), [("admin", "member"), ("member", "admin")])
async def test_an_address_someone_added_for_themselves_is_connected_on_its_own(
    scene: Scene, has: Who, asks: Who
) -> None:
    """A private copy is not found by anyone else, an admin included: they get the normal card,
    and it says nothing of whose the other is. Whoever has it is told so."""
    owner, other = scene.who(has), scene.who(asks)
    async with scene.deps.upstream.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=scene.world.tenant_id, key="ours", name="Our secret project",
            url=URL, sign_in="key", signed_server=None, added_by=owner.person.account_id,
        )  # fmt: skip
    found = await scene.ask(other)
    assert isinstance(found, Proposed) and found.connection_id is None, "their own, new card"
    shown = card_text(card_for_request(await scene.post(other, found), state="requested"))
    assert "Our secret project" not in shown
    scene.server.wants = "key"
    found = await scene.ask(owner)
    assert isinstance(found, Proposed) and found.connection_id == conn.id, "its key is missing"
    row = await scene.post(owner, found)
    assert (await scene.through(owner, row, choice=None)).kind == "done"
    assert await scene.ask(owner) == Refused(connect.HAVE_IT)


@pytest.mark.parametrize(("has", "asks"), [("admin", "member"), ("member", "admin")])
async def test_a_second_person_connects_their_own_copy(scene: Scene, has: Who, asks: Who) -> None:
    """The press makes their copy, though somebody else's private one is at the same address."""
    owner, other = scene.who(has), scene.who(asks)
    async with scene.deps.upstream.sessions.begin() as session:
        await store.create_connection(
            session, tenant_id=scene.world.tenant_id, key="ours", name="Ours", url=URL,
            sign_in="none", signed_server=None, added_by=owner.person.account_id,
        )  # fmt: skip
    step = await scene.press(other, await scene.card(other))
    assert step.kind == "done"
    async with scene.deps.upstream.sessions() as session:
        found = await store.list_connections(session, tenant_id=scene.world.tenant_id)
    assert sorted(c.added_by for c in found) == sorted(
        [owner.person.account_id, other.person.account_id]
    )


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


async def test_a_press_that_comes_second_leaves_the_first_ones_answer(scene: Scene) -> None:
    """Both saw an open card, and the first was done before the second looked for the server."""
    admin = scene.who("admin")
    row, sessions = await scene.card(admin), scene.deps.upstream.sessions
    first: list[Step] = []

    class Overtaken:
        """The sessions of the second press: the first press runs once it has read the card."""

        begin = sessions.begin

        @asynccontextmanager
        async def __call__(self) -> AsyncIterator[AsyncSession]:
            async with sessions() as session:
                yield session
            if not first:
                first.append(await scene.press(admin, row))

    late = replace(
        scene.deps, upstream=replace(scene.deps.upstream, sessions=cast(Any, Overtaken()))
    )
    second = await connect.press(late, admin, row.token, choice="me")
    assert [step.kind for step in first] == ["done"]
    assert (second.kind, second.text, second.row) == ("refused", ALREADY_USED_MESSAGE, None)
    async with sessions() as session:
        kept = await peek_credential_request(session, token=row.token)
    assert kept is not None and kept.outcome == "applied", "the card says what the first did"


async def test_a_press_whose_process_died_is_answered_later_and_once(scene: Scene) -> None:
    """The chat app was answered first, and nothing else happened."""
    admin, now = scene.who("admin"), [NOW]
    deps = replace(scene.deps, upstream=replace(scene.deps.upstream, clock=lambda: now[0]))
    row = await scene.card(admin)
    assert await connect.hold(deps, row, "me")
    assert not await connect.hold(deps, row, "everyone"), "a second press waits for the first"
    assert await connect.held(deps, "discord") == [], "it may still be running"
    now[0] += timedelta(minutes=2)
    assert await connect.held(deps, "slack") == [], "another adapter's"
    [(found, choice)] = await connect.held(deps, "discord")
    assert (found.token, choice) == (row.token, "me")
    assert await connect.held(deps, "discord") == [], "one process takes it"
    assert (await connect.press(deps, admin, found.token, choice=choice)).kind == "done"
    now[0] += timedelta(minutes=2)
    assert await connect.held(deps, "discord") == [] and not await connect.hold(deps, row, "me")
    assert len(await scene.goes_on()) == 1


async def test_a_press_that_failed_can_be_made_again(scene: Scene) -> None:
    row = await scene.card(scene.who("admin"))
    assert await connect.hold(scene.deps, row, "me")
    await connect.let_go(scene.deps, row)
    assert await connect.hold(scene.deps, row, "everyone")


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


async def test_a_shared_key_is_tried_before_it_is_kept_on_every_path(scene: Scene) -> None:
    """The web saves a key as chat does: the server must take it, or nothing is saved."""
    scene.server.wants = "key"
    member, admin = scene.who("member"), scene.who("admin")
    added = await requests.add(scene.deps.changes, member, name="Wiki", url=URL, sign_in="key")
    assert isinstance(added, Done) and (conn := added.connection) is not None
    for wrong in ("  ", "x" * 5000, "sk-wrong-and-secret"):
        refused = await keys.set_key(scene.deps, member, conn.id, wrong)
        assert isinstance(refused, Refused) and "sk-wrong" not in refused.text
    assert "did not accept this key" in refused.text
    assert (await scene.stored(conn)).key_ciphertext is None, "a refused key is never saved"
    assert await scene.tool_names(conn) == set(), "nothing was listed with it"

    assert isinstance(await keys.set_key(scene.deps, member, conn.id, f" {KEY} "), Done)
    assert isinstance(await keys.set_key(scene.deps, admin, conn.id, KEY), Done)
    sealed = (await scene.stored(conn)).key_ciphertext
    assert sealed is not None and scene.deps.upstream.fernet is not None
    assert KEY.encode() not in sealed and scene.deps.upstream.fernet.decrypt(sealed) == KEY.encode()
    assert await scene.tool_names(conn) == {"find_bug", "file_bug"}, "its tools are noted"

    off = replace(
        scene.deps,
        changes=replace(scene.deps.changes, fernet=None),
        upstream=replace(scene.deps.upstream, fernet=None),
    )
    assert await keys.set_key(off, member, conn.id, KEY) == Refused(KEYS_OFF)


async def test_the_adder_goes_on_with_waiting_tools_until_an_admin_reviews_them(
    scene: Scene,
) -> None:
    """An admin who shares a key server for everyone is no worse off than a member who does."""
    scene.server.wants = "key"
    admin, member = scene.who("admin"), scene.who("member")
    step = await scene.through(admin, await scene.card(admin), choice="everyone")
    assert (step.kind, step.state) == ("done", "applied")
    conn = await scene.connection()
    assert conn is not None and not conn.reviewed
    assert await scene.shares() == [("everyone", "approved")]
    assert await scene.tool_levels() == {"find_bug": None, "file_bug": None}

    async def use(who: Actor, name: str) -> object:
        return await calls.call(scene.deps, who.person, conn.key, name, {}, via="direct")

    assert not isinstance(await use(admin, "find_bug"), Refused), "a read runs for the adder"
    assert not isinstance(await use(admin, "file_bug"), Refused), "a change asks first, then runs"
    assert isinstance(await use(member, "find_bug"), Refused), "no one else has a waiting tool"
    assert isinstance(await use(member, "file_bug"), Refused)
    assert not (await scene.stored(conn)).reviewed

    [asks] = await scene.open()
    assert asks.kind == "tools"
    decided = await requests.decide(
        scene.deps.changes, admin, asks.id, approve=True, seen=set(asks.payload["tools"])
    )
    assert not isinstance(decided, Refused)
    assert (await scene.stored(conn)).reviewed and await scene.open() == []
    assert await scene.tool_levels() == {"find_bug": "full", "file_bug": "ask"}
    for who in (admin, member):
        assert not isinstance(await use(who, "find_bug"), Refused), "after the review both can"

    scene.server.tools[0] = tool("find_bug", reads=True, words="Finds it another way")
    scene.deps = replace(scene.deps, tools=ToolsCache())
    assert isinstance(await use(admin, "find_bug"), Refused), "once reviewed, a reworded tool waits"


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
                sign_in="none", signed_server=None, added_by=actor.person.account_id,
            )  # fmt: skip
    step = await scene.press(actor, row)
    assert (step.kind, step.state) == ("refused", "refused") and step.row is not None
    assert await scene.goes_on() == [] and await scene.yeses(actor) == set()
    assert "Ask Daimon" in card_text(card_for_request(step.row, state=step.state))
    assert (await scene.press(actor, row)).text != step.text, "the card is spent"


# A link that nobody used


async def test_a_card_whose_sign_in_link_ran_out_is_drawn_as_expired_once(scene: Scene) -> None:
    actor = scene.who("member")
    scene.server.wants = "person"
    row = await scene.card(actor)
    async with scene.deps.upstream.sessions.begin() as session:
        await session.execute(
            update(CredentialRequest)
            .where(CredentialRequest.token == row.token)
            .values(posted_message_id="m-1")
        )
    step = await scene.press(actor, row)
    assert step.kind == "link" and step.state == "received"
    assert await connect.lapsed(scene.deps, "discord") == [], "the link is still good"

    later = NOW + timedelta(minutes=11)
    scene.deps = replace(scene.deps, upstream=replace(scene.deps.upstream, clock=lambda: later))
    assert await connect.lapsed(scene.deps, "slack") == [], "another platform's cards are not read"
    [lapsed] = await connect.lapsed(scene.deps, "discord")
    assert lapsed.token == row.token
    card = card_for_request(lapsed, state="expired")
    assert "expired" in card.headline and "Ask" in card_text(card) and "again" in card_text(card)
    assert await connect.lapsed(scene.deps, "discord") == [], "drawn once"


async def test_a_card_whose_person_signed_in_is_not_drawn_as_expired(scene: Scene) -> None:
    actor = scene.who("member")
    scene.server.wants = "person"
    row = await scene.card(actor)
    async with scene.deps.upstream.sessions.begin() as session:
        await session.execute(
            update(CredentialRequest)
            .where(CredentialRequest.token == row.token)
            .values(posted_message_id="m-1")
        )
    assert (await scene.through(actor, row)).kind == "done"
    later = NOW + timedelta(minutes=11)
    scene.deps = replace(scene.deps, upstream=replace(scene.deps.upstream, clock=lambda: later))
    assert await connect.lapsed(scene.deps, "discord") == []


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


@pytest.mark.parametrize("wants", ["key", "person"])
async def test_a_server_that_compresses_is_still_asked_what_sign_in_it_wants(
    scene: Scene, wants: Wants
) -> None:
    """The stand-in gzips whatever the caller accepts, as real servers do."""
    scene.server.wants = wants
    admin = scene.who("admin")
    step = await scene.press(admin, await scene.card(admin))
    assert step.kind == ("form" if wants == "key" else "link"), step


@pytest.mark.parametrize(
    ("down", "says"),
    [(httpx.ReadTimeout("slow"), "in time"), (httpx.ConnectError("down"), "could not be reached")],
)
async def test_a_sign_in_server_that_does_not_answer_is_not_taken_for_a_key(
    scene: Scene, down: Exception, says: str
) -> None:
    """The server answers 401, then its sign-in metadata never arrives: say so, try again."""
    scene.server.wants = "person"
    original = scene.server

    def wire(request: httpx.Request) -> httpx.Response:
        if "/.well-known/" in request.url.path:
            raise down
        return original(request)

    scene.deps = replace(
        scene.deps, upstream=replace(scene.deps.upstream, wire=httpx.MockTransport(wire))
    )
    found = await scene.ask(scene.who("admin"))
    assert isinstance(found, Refused) and says in found.text and "try again" in found.text


async def test_five_hundred_tools_leave_the_card_short_and_none_approved(scene: Scene) -> None:
    admin = scene.who("admin")
    scene.server.tools = [tool(f"tool_{n}_with_a_long_name") for n in range(500)]
    row = await scene.card(admin)
    text = card_text(card_for_request(row, state="requested"))
    assert len(text) < 1000 and "and 488 more" in text
    assert (await scene.press(admin, row)).kind == "done"
    assert set((await scene.tool_levels()).values()) == {None}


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
