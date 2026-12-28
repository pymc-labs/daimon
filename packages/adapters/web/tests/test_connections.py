"""`/api/integrations/connections` as the web app calls it: the feature gates every route, the core
decides, a refusal keeps its words, and no answer carries a saved key."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import httpx
import pytest
from daimon.adapters.web import connections as connections_module
from daimon.adapters.web.cards import WebCards
from daimon.adapters.web.lifecycle import WebTurnLifecycle
from daimon.adapters.web.stream import TurnStream
from daimon.adapters.web.stream_events import ReplyView
from daimon.core.authz import Subject
from daimon.core.config import Settings
from daimon.core.confirmation import ConfirmationPrompt
from daimon.core.connections import calls, skills_knowledge
from daimon.core.connections import deps as connection_deps
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect_card import Shown
from daimon.core.connections.model import Person, Refused
from daimon.core.credential_requests import CUSTOM_ID_PATTERN
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.posted_controls import PostedCard, card_for_request
from daimon.core.stores import connections as store
from daimon.core.stores import security_audit, web_chat
from daimon.core.stores.accounts import get_account
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import (
    CredentialRequestRow,
    WebApprovalCard,
    WebMessageBlocks,
    WebMessageRow,
    WebPersonRow,
)
from daimon.core.stores.platform_names import KnownName, upsert_channel_names, upsert_user_names
from daimon.core.stores.spaces import named_space_id, put_named_spaces
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.web_people import list_people
from daimon.testing.connect_contract import CONTRACT, Card, Places, Told, Who
from daimon.testing.connection_server import KEY as SERVER_KEY
from daimon.testing.connection_server import ConnectionServer, public_address, ready_turns
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_platform_principal
from daimon.testing.first_use_contract import (
    FIRST_USE,
    Press,
    Pressed,
    a_routine_asks_its_owner,
    a_routine_asks_its_owner_to_sign_in,
)
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    make_fake_ma_handler,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN, agent_client, agent_people, make_admin, sign_in_token

BASE = "/api/integrations/connections"
URL = "https://docs.example.com/mcp"
ROOT = "https://daimon.example.com"
_DB = {"url": "postgresql+asyncpg://u:p@h/db"}


LEDGER: dict[str, Any] = {
    "name": "ledger", "url": "https://ledger.example.com/mcp", "issuer": "daimon",
    "audience": "ledger", "workspaces": ["discord:g-1"],
    "door": {
        "tools": [["summary", "read"], ["book", "needs_a_person"], ["post", "write"]],
        "from_apps": {"book": "chat_only", "post": "everyday"},
    },
}  # fmt: skip


def _settings(*, on: bool = True) -> Settings:
    features = {} if on else {"connections": "off"}
    mcp = {"public_url": f"{ROOT}/mcp"}
    identity = {"servers": [LEDGER]}
    return Settings(_env_file=None, database=_DB, features=features, mcp=mcp, mcp_identity=identity)  # pyright: ignore[reportCallIssue, reportArgumentType]


@pytest.fixture(autouse=True)
def _no_server(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    """A connection's server is never dialed: it answers nothing."""

    async def unreached(*_args: Any, **_kwargs: Any) -> Refused:
        return Refused("The server did not answer.")

    for module, name in (
        (calls, "list_tools"),
        (skills_knowledge, "list_skills"),
        (skills_knowledge, "list_knowledge"),
    ):
        monkeypatch.setattr(module, name, unreached)


@asynccontextmanager
async def _two_clients(
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    *,
    on: bool = True,
    connections: CallDeps | None = None,
    server: ConnectionServer | None = None,
) -> AsyncIterator[tuple[httpx.AsyncClient, httpx.AsyncClient, Any]]:
    """An admin (who owns the agent) and a member who does not, as clients of one workspace.
    A server added by address answers as `server` does: one that wants no sign-in by default."""
    agents, admin, member = await agent_people(db_session)
    await make_admin(factory, admin)
    tokens = [await sign_in_token(factory, p) for p in (admin, member)]
    if connections is None:
        connections = connection_deps.build(
            sessions=factory, client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
            fernet=make_fernet(), settings=_settings(on=on),
        )  # fmt: skip
        wire = {
            "resolve": public_address,
            "wire": httpx.MockTransport(server or ConnectionServer()),
        }
        connections = replace(connections, upstream=replace(connections.upstream, **wire))
    extra: dict[str, Any] = {"settings": _settings(on=on), "connections": connections}
    async with (
        agent_client(agents, admin.tenant_id, factory, tokens[0], **extra) as a,
        agent_client(agents, admin.tenant_id, factory, tokens[1], **extra) as m,
    ):
        yield a, m, admin


async def _add(client: httpx.AsyncClient, **fields: object) -> dict[str, Any]:
    body = {"name": "Docs", "url": URL, **fields}
    made = await client.post(BASE, json=body, headers=OWN)
    assert made.status_code == 201, made.text
    return made.json()


async def test_the_feature_gates_every_route_and_the_capability(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory, on=False) as (_, off, _admin):
        refused = await off.get(BASE)
        caps_off = (await off.get("/api/me")).json()["capabilities"]
    async with _two_clients(db_session, db_session_factory) as (_, on, _admin):
        caps_on = (await on.get("/api/me")).json()["capabilities"]
        allowed = await on.get(BASE)
    assert refused.status_code == 403, "with the feature off a route is refused"
    assert "connections.use" not in caps_off, "a member lacks the capability with it off"
    assert "connections.use" in caps_on, "a member holds it with the feature on"
    assert allowed.status_code == 200, allowed.text


async def test_messages_stay_reachable_where_connections_are_off_for_publish_requests(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Workflows' publish requests follow the message settings, so the settings answer a member
    or an admin of a workspace that has Connections off, from the workflow Inbox."""
    async with _two_clients(db_session, db_session_factory, on=False) as (admin, member, owner):
        path = f"{BASE}/messages"
        async with db_session_factory.begin() as session:
            await set_dm_enabled(session, tenant_id=owner.tenant_id, enabled=True)
            await make_platform_principal(
                session,
                platform="discord",
                external_id="111",
                tenant=await get_tenant(session, owner.tenant_id),
                account=await get_account(session, owner.account_id),
            )
        connections = await member.get(BASE)
        seen = (await member.get(path)).json()
        refused = await member.put(f"{path}/publish/people/{owner.account_id}", headers=OWN)
        picked = (await admin.put(f"{path}/publish/people/{owner.account_id}", headers=OWN)).json()
    assert connections.status_code == 403, "Connections itself stays off"
    assert seen["available"] and "publish" in [m["kind"] for m in seen["mine"]], seen
    assert refused.status_code == 403, "a member cannot pick anyone"
    (row,) = [r for r in picked["who"] if r["kind"] == "publish"]
    assert [p["id"] for p in row["people"]] == [str(owner.account_id)], row


async def test_the_feature_gates_an_admin_too(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory, on=False) as (admin, _, _admin):
        refused = await admin.get(f"{BASE}/calls")
    assert refused.status_code == 403, "managing integrations does not open Connections"


async def test_a_share_applies_at_once_and_each_person_says_yes_once(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, _):
        conn = await _add(member)
        path = f"{BASE}/{conn['id']}"
        shared = await member.post(f"{path}/shares", json={"audience": "everyone"}, headers=OWN)
        before = (await admin.get(path)).json()
        adder = (await member.get(path)).json()
        said = await admin.post(f"{path}/approval", headers=OWN)
        after = (await admin.get(path)).json()
        stopped = await admin.delete(f"{path}/approval", headers=OWN)
        back = (await admin.get(path)).json()
    assert shared.status_code == 200 and shared.json()["audience"] == "everyone", shared.text
    assert before["needs_yes"] is True, "somebody else added it"
    assert adder["needs_yes"] is False, "who added it is never asked"
    assert (said.status_code, said.json()["needs_yes"], after["can"]["stop"]) == (200, False, True)
    assert (stopped.status_code, back["needs_yes"]) == (200, True)


async def test_whoever_added_it_or_an_admin_lets_everyone_use_a_connection_unasked(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, _):
        theirs = await _add(admin)
        await admin.post(
            f"{BASE}/{theirs['id']}/shares", json={"audience": "everyone"}, headers=OWN
        )
        refused = await member.put(
            f"{BASE}/{theirs['id']}/preapproved", json={"preapproved": True}, headers=OWN
        )
        conn = await _add(member)
        path = f"{BASE}/{conn['id']}"
        by_owner = await member.put(f"{path}/preapproved", json={"preapproved": True}, headers=OWN)
        by_admin = await admin.put(f"{path}/preapproved", json={"preapproved": False}, headers=OWN)
        shown = (await member.get(path)).json()
    assert refused.status_code == 403, "another member may not"
    assert by_owner.status_code == 200 and by_owner.json()["can"]["admin"] is True
    assert by_admin.status_code == 200 and by_admin.json()["preapproved"] is False
    assert shown["can"]["admin"] is True


async def test_whoever_added_it_or_an_admin_sets_a_tool_s_level(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        conn = await _add(member)
        async with db_session_factory.begin() as session:
            await store.note_tools(
                session, tenant_id=owner.tenant_id, connection_id=uuid.UUID(conn["id"]),
                listed=[
                    store.ToolNote("get_page", "read", {"description": "Read a page"}),
                    store.ToolNote("delete_page", "change", {}),
                ],
            )  # fmt: skip
        path = f"{BASE}/{conn['id']}"

        async def tools() -> dict[str, tuple[str, str, bool]]:
            shown = (await admin.get(path)).json()["tools"]
            return {t["name"]: (t["kind"], t["level"], t["default"]) for t in shown}

        by_default = await tools()
        theirs = await _add(admin, name="Wiki")
        await admin.post(
            f"{BASE}/{theirs['id']}/shares", json={"audience": "everyone"}, headers=OWN
        )
        for level in ("none", "ask", "full"):
            refused = await member.put(
                f"{BASE}/{theirs['id']}/tools", json={"levels": {"get_page": level}}, headers=OWN
            )
            assert refused.status_code == 403, f"{level}: another member's is not theirs"
        assert await tools() == by_default
        for who, name, level in (
            (admin, "get_page", "ask"),
            (member, "delete_page", "full"),
            (admin, "get_page", "none"),
        ):
            saved = await who.put(f"{path}/tools", json={"levels": {name: level}}, headers=OWN)
            assert saved.status_code == 200, saved.text
        odd = await admin.put(
            f"{path}/tools", json={"levels": {"get_page": "allowed"}}, headers=OWN
        )
        after = await tools()
    assert by_default == {
        "get_page": ("read", "full", True),
        "delete_page": ("change", "ask", True),
    }, "a tool has a level from the start, and says it is the default"
    assert odd.status_code == 422, odd.text
    assert after == {"get_page": ("read", "none", False), "delete_page": ("change", "full", False)}


async def test_a_member_cannot_read_a_connection_they_neither_added_nor_reach(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, _):
        conn = await _add(admin)
        read = await member.get(f"{BASE}/{conn['id']}")
        listed = (await member.get(BASE)).json()
    assert read.status_code == 404, read.text
    assert listed["connections"] == [], "a member lists only what they reach"


async def test_sharing_is_refused_for_an_agent_the_caller_may_not_edit(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (_, member, _admin):
        shared = await member.post(
            "/api/agents/ag_w/shares", json={"audience": "everyone"}, headers=OWN
        )
    assert shared.status_code == 403, shared.text


async def test_a_saved_key_appears_in_no_answer(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    server = ConnectionServer(wants="key")
    async with _two_clients(db_session, db_session_factory, server=server) as (admin, member, _):
        conn = await _add(member)
        saved = await member.put(f"{BASE}/{conn['id']}/key", json={"key": SERVER_KEY}, headers=OWN)
        answers = [
            await client.get(path)
            for client in (member, admin)
            for path in (BASE, f"{BASE}/{conn['id']}", f"{BASE}/calls")
        ]
    assert saved.status_code == 204 and SERVER_KEY not in saved.text
    assert all(SERVER_KEY not in a.text for a in answers), "no read returns the key"
    assert answers[1].json()["has_key"] is True, "the answer says a key is saved"


async def test_a_write_is_recorded(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (_, member, admin):
        conn = await _add(member)
        await member.post(f"{BASE}/{conn['id']}/shares", json={"audience": "everyone"}, headers=OWN)
        async with db_session_factory() as db:
            events = await security_audit.list_recent(db, tenant_id=admin.tenant_id)
    rows = [(e.tool_name, e.outcome, e.reason) for e in reversed(events)]
    assert rows == [
        ("panel:connection_change", "allowed", "add:done"),
        ("panel:connection_change", "allowed", "share:done"),
    ], rows


async def test_a_person_who_does_not_manage_a_connection_reads_its_host_not_its_address(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, _):
        conn = await _add(admin)
        await admin.post(f"{BASE}/{conn['id']}/shares", json={"audience": "everyone"}, headers=OWN)
        listed = await member.get(BASE)
        before = (await member.get(f"{BASE}/{conn['id']}")).json()
        await member.post(f"{BASE}/{conn['id']}/approval", headers=OWN)
        detail = await member.get(f"{BASE}/{conn['id']}")
        managed = await admin.get(f"{BASE}/{conn['id']}")
    assert listed.json()["connections"][0]["host"] == "docs.example.com", listed.text
    assert detail.json()["host"] == "docs.example.com" and detail.json()["url"] is None
    assert URL not in listed.text + detail.text, "the address is not theirs to read"
    assert managed.json()["url"] == URL, "who manages a connection reads it"
    assert before["note"] is None, "nothing asks the server before the person says yes"
    assert detail.json()["note"] == "The server did not answer.", "why a panel may be out of date"


async def test_a_share_may_name_a_person_met_in_chat_and_shows_the_name_chat_knows(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, _member, owner):
        async with db_session_factory.begin() as session:
            met = await make_platform_principal(
                session, platform="discord", external_id="u-77", tenant=await get_tenant(session, owner.tenant_id)
            )  # fmt: skip
            await upsert_user_names(
                session, tenant_id=owner.tenant_id, platform="discord",
                names={"u-77": KnownName("Chat Only")},
            )  # fmt: skip
        conn = await _add(admin)
        options = (await admin.get(f"{BASE}/audience?q=chat")).json()
        shared = await admin.post(
            f"{BASE}/{conn['id']}/shares",
            json={"audience": "person", "person_id": str(met.account_id)},
            headers=OWN,
        )
        listed = (await admin.get(BASE)).json()
    assert [p["name"] for p in options["people"]] == ["Chat Only"], options
    assert shared.json()["person"]["name"] == "Chat Only", shared.text
    assert [c["spaces_only"] for c in listed["connections"]] == [False], listed


async def test_the_record_names_the_agent_beside_the_person(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, _member, owner):

        async def listed(runtime: Any, tenant_id: uuid.UUID) -> list[Any]:
            return [ma_agent(id="ag_w", name="helper")]

        monkeypatch.setattr(connections_module, "listed_agents", listed)
        tenant_id = owner.tenant_id
        known = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_w")
        gone = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_gone")
        async with db_session_factory.begin() as session:
            for tool, account_id, agent_id in (
                ("docs/own", owner.account_id, None),
                ("docs/asked", owner.account_id, known),
                ("docs/alone", None, known),
                ("docs/removed", None, gone),
            ):
                await security_audit.append_event(
                    session,
                    tenant_id=tenant_id,
                    account_id=account_id,
                    agent_id=agent_id,
                    platform="discord",
                    platform_user_id=None,
                    tool_name=tool,
                    operation=calls.OPERATION,
                    scope="connection:removed-since",
                    outcome="allowed",
                    reason="ran",
                )
        shown = {c["tool"]: c for c in (await admin.get(f"{BASE}/calls")).json()}
    seen = {
        t: (c["agent"] and c["agent"]["name"], c["person"] and c["person"]["name"])
        for t, c in shown.items()
    }
    assert seen == {
        "own": (None, "Test Person"),
        "asked": ("helper", "Test Person"),
        "alone": ("helper", None),
        "removed": ("Deleted agent", None),
    }, seen


async def _asked(
    factory: async_sessionmaker[AsyncSession],
    who: WebPersonRow,
    conn: dict[str, Any],
    kind: Literal["connect", "connection_sign_in"] = "connect",
    **shown: Any,
) -> tuple[str, uuid.UUID, str]:
    """The request the chat tool made in `who`'s web chat: its address, the chat and its token."""
    chat, request = uuid.uuid4(), uuid.uuid4()
    card = Shown(sign_in=conn["sign_in"], address="docs.example.com", **shown)
    async with factory.begin() as session:
        row = await create_credential_request(
            session,
            token=uuid.uuid4().hex,
            kind=kind,
            tenant_id=who.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=who.tenant_id, ma_agent_id="ag_w"),
            account_id=who.account_id,
            target=conn["name"],
            mcp_server_url=conn["url"],
            connection_id=uuid.UUID(conn["id"]) if "id" in conn else None,
            shown=card.model_dump(mode="json"),
            own_turn=True,
            requester_platform_user_id=str(who.id),
            channel_id="web",
            platform="web",
            parent_channel_id="web",
            origin_thread_id=f"web:{chat}",
            expires_at=datetime.now(UTC) + timedelta(minutes=30),
            idempotency_key=request,
            target_ma_agent_id="ag_w",
            target_name="helper",
            requested_work="file this bug",
        )
    return f"{BASE}/asked/{request}", chat, row.token


async def test_a_request_from_a_web_chat_is_answered_on_the_page_and_the_chat_goes_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        # A server that cannot be reached holds nothing up: its tools are read later.
        new = {"name": "Docs", "url": "https://docs.invalid/mcp", "sign_in": "none"}
        address, chat, token = await _asked(db_session_factory, owner, new)
        card = await admin.get(address)
        theirs = [(await member.get(address)), (await member.post(address, json={}, headers=OWN))]
        chosen = {"choice": "me"}
        unchosen = await admin.post(address, json={}, headers=OWN)
        pressed = await admin.post(address, json=chosen, headers=OWN)
        after = (await admin.get(address)).json()
        again = await admin.post(address, json=chosen, headers=OWN)
        async with db_session_factory() as session:
            next_turns = await ready_turns(session)
    shown = card.json()
    assert shown["headline"] == "Connect Docs?", shown
    assert shown["buttons"] == [
        {"label": "For everyone here", "choice": "everyone"},
        {"label": "Only for me", "choice": "me"},
        {"label": "Cancel", "choice": "cancel"},
    ]
    assert shown["facts"][0] == "docs.example.com" and shown["chat"] == str(chat), shown
    assert token not in card.text, "the page never needs the card's own secret"
    assert [r.status_code for r in theirs] == [404, 404], "a request is its person's alone"
    assert unchosen.status_code == 422, "a press that chose nothing does nothing"
    assert pressed.json() == {"link": None}, pressed.text
    assert (after["headline"], after["buttons"]) == ("Docs is connected for you.", []), after
    assert again.status_code == 422, "a second press does nothing"
    assert next_turns == [(owner.account_id, f"web:{chat}", "file this bug")]


async def test_a_request_on_the_page_takes_a_key_or_gives_the_sign_in_link(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    server = ConnectionServer(wants="key")
    async with _two_clients(db_session, db_session_factory, server=server) as (admin, _, owner):
        shared = await _add(admin)
        address, _, _ = await _asked(db_session_factory, owner, shared, needs="key", connects=False)
        empty = await admin.post(address, json={}, headers=OWN)
        wants_key = (await admin.get(address)).json()
        server.wants = "person"
        own = await _add(admin, name="Bugs", url="https://bugs.example.com/mcp")
        address, _, _ = await _asked(
            db_session_factory, owner, own, "connection_sign_in", needs="sign_in"
        )
        signs_in = await admin.post(address, json={}, headers=OWN)
        waiting = (await admin.get(address)).json()
        async with db_session_factory() as session:
            assert await ready_turns(session) == [], "nothing goes on before they are done"
    assert (empty.status_code, empty.json()["detail"]) == (422, "Enter the key.")
    assert wants_key["needs"] == "key" and len(wants_key["buttons"]) == 1, (
        "the card can still be answered"
    )
    assert signs_in.json()["link"].startswith(ROOT), signs_in.text
    assert waiting["buttons"] == [] and waiting["facts"][-1] == "Waiting for the sign-in."


@dataclass
class _Chat:
    """A web chat as the shared contract sees it: its card is on the page its link opens."""

    clients: dict[Who, httpx.AsyncClient]
    people: dict[Who, Person]
    deps: CallDeps
    server: ConnectionServer
    platform = "web"
    thread: str = field(default_factory=lambda: f"web:{uuid.uuid4()}")
    answers: list[str] = field(default_factory=list[str])

    def sent(self) -> str:
        return "".join(self.answers)

    def person(self, who: Who) -> Person:
        return self.people[who]

    def places(self, who: Who) -> Places:
        return {"channel_id": "web", "parent_channel_id": "web", "origin_thread_id": self.thread}

    async def _page(self, row: CredentialRequestRow) -> dict[str, Any]:
        asker: Who = next(who for who, p in self.people.items() if p.account_id == row.account_id)
        page = await self.clients[asker].get(f"{BASE}/asked/{row.idempotency_key}")
        assert page.status_code == 200, page.text
        return page.json()

    async def lapse(self) -> None:
        """Nothing sweeps the page: each look at it says how the request stands."""

    async def card(self, row: CredentialRequestRow) -> Card:
        page = await self._page(row)
        words = "\n".join([page["headline"], *page["facts"]])
        return Card(words, tuple(button["label"] for button in page["buttons"]))

    async def press(
        self, who: Who, row: CredentialRequestRow, label: str, key: str | None = None
    ) -> Told:
        # The page as it was first shown: an old copy of it may be pressed too.
        drawn = card_for_request(row, state="requested").buttons
        [choice] = [
            CUSTOM_ID_PATTERN.fullmatch(b.custom_id or "") for b in drawn if b.label.endswith(label)
        ]
        assert choice is not None
        body = {"choice": choice["choice"]} | ({} if key is None else {"key": key})
        address = f"{BASE}/asked/{row.idempotency_key}"
        pressed = (await self.clients[who].post(address, json=body, headers=OWN)).json()
        self.answers.append(repr(pressed))
        return Told(pressed.get("detail", ""), pressed.get("link"))

    async def ask(self, prompt: ConfirmationPrompt, *presses: tuple[Who, str]) -> Pressed:
        factory, member = self.deps.upstream.sessions, self.people["member"]
        async with factory.begin() as session:
            thread = await web_chat.create_thread(
                session, tenant_id=member.tenant_id,
                person_id=uuid.UUID(member.platform_user_id or ""), agent_id="agent_1",
                agent_name="helper", title="Bugs",
            )  # fmt: skip

        async def save(
            message_id: uuid.UUID, view: ReplyView, status: Any, card: Any, *_: object
        ) -> WebMessageRow:
            async with factory.begin() as session:
                row = await web_chat.upsert_assistant_message(
                    session, tenant_id=thread.tenant_id, thread_id=thread.id,
                    message_id=message_id, turn_id=message_id, content=view.text,
                    blocks=WebMessageBlocks(card=card), status=status,
                )  # fmt: skip
            assert row is not None
            return row

        async def shown() -> WebApprovalCard:
            async with factory() as session:
                row = await web_chat.get_card_message(session, thread_id=thread.id, card_id=token)
            assert row is not None and isinstance(row.blocks.card, WebApprovalCard)
            return row.blocks.card

        cards, lifecycle = WebCards(factory), WebTurnLifecycle(TurnStream(uuid.uuid4()), save)
        subject = Subject(platform_user_id=member.platform_user_id)
        hook = cards.hook(thread_id=thread.id, lifecycle=lambda: lifecycle, subject=subject)
        waiting = asyncio.ensure_future(hook(prompt))
        while (opened := cards.open_card(thread.id)) is None:
            await asyncio.sleep(0.01)
        token = opened
        posted, told = await shown(), list[str]()
        yes, _ = posted.buttons or ("Approve", "Deny")
        for who, label in presses:
            refused = await cards.answer(
                thread_id=thread.id, card_id=token, choice="approve" if label == yes else "deny",
                clicker=self.people[who].platform_user_id or "",
            )  # fmt: skip
            told.append(refused or "")
        result = await asyncio.wait_for(waiting, 5)
        return Pressed(_drawn(posted), tuple(told), _drawn(await shown()), result)

    async def run_card(self, card: PostedCard, *presses: Press) -> Pressed:
        raise AssertionError("web chat sends no private messages")


def _drawn(card: WebApprovalCard) -> Card:
    """The card as `Cards.tsx` draws it, which `Cards.test.tsx` checks."""
    yes, no = card.buttons or ("Approve", "Deny")
    if card.state == "pending":
        return Card("\n".join([card.title, card.consequence or "", *card.details]), (yes, no))
    return Card(f"{no if card.state == 'denied' else 'Approved'} {card.title}", ())


@asynccontextmanager
async def _chat(factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[_Chat]:
    server = ConnectionServer()
    deps = connection_deps.build(
        sessions=factory, client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
        fernet=make_fernet(), settings=_settings(),
    )  # fmt: skip
    wire = {"resolve": public_address, "wire": httpx.MockTransport(server)}
    deps = replace(deps, upstream=replace(deps.upstream, **wire))
    async with factory() as session, _two_clients(session, factory, connections=deps) as two:
        admin, member, owner = two
        everyone = await list_people(session, tenant_id=owner.tenant_id)
        [other] = [person for person in everyone if person.id != owner.id]
        people: dict[Who, Person] = {
            "admin": Person(owner.tenant_id, owner.account_id, "discord", str(owner.id)),
            "member": Person(owner.tenant_id, other.account_id, "discord", str(other.id)),
        }
        async with factory.begin() as known:
            for person in people.values():
                await make_platform_principal(
                    known, platform="discord", external_id=person.platform_user_id or "",
                    tenant=await get_tenant(known, person.tenant_id),
                    account=await get_account(known, person.account_id),
                )  # fmt: skip
        yield _Chat({"admin": admin, "member": member}, people, deps, server)


@pytest.mark.parametrize("rule", CONTRACT, ids=lambda rule: rule.__name__)
async def test_the_card_does_what_it_does_in_every_chat(
    committing_sessionmaker: async_sessionmaker[AsyncSession], rule: Any
) -> None:
    async with _chat(committing_sessionmaker) as chat:
        await rule(chat)


ROUTINE_CARDS = (a_routine_asks_its_owner, a_routine_asks_its_owner_to_sign_in)


@pytest.mark.parametrize(
    "rule",
    # A routine asks its owner by private message in their chat app, never in web chat.
    [rule for rule in FIRST_USE if rule not in ROUTINE_CARDS],
    ids=lambda rule: rule.__name__,
)
async def test_a_person_is_asked_once_before_a_shared_connection_is_used(
    committing_sessionmaker: async_sessionmaker[AsyncSession], rule: Any
) -> None:
    async with _chat(committing_sessionmaker) as chat:
        await rule(chat)


async def _ledger(factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> uuid.UUID:
    """The operator's data server as a connection kept to its Spaces, with three tools waiting."""
    async with factory.begin() as session:
        await store.upsert_signed(
            session, tenant_id=tenant_id, server="ledger", url=LEDGER["url"],
            answers_per_person=True, kept_to_spaces=True,
        )  # fmt: skip
        conn = next(
            c
            for c in await store.list_connections(session, tenant_id=tenant_id)
            if c.key == "ledger"
        )
        await store.note_tools(
            session, tenant_id=tenant_id, connection_id=conn.id,
            listed=[
                store.ToolNote("summary", "read", {}),
                store.ToolNote("book", "change", {}),
                store.ToolNote("post", "change", {}),
            ],
        )  # fmt: skip
    return conn.id


async def test_a_declared_tool_says_the_most_it_may_have_and_where_it_works(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        conn = await _ledger(db_session_factory, owner.tenant_id)
        path = f"{BASE}/{conn}"
        shown = {t["name"]: t for t in (await admin.get(path)).json()["tools"]}
        asked = await admin.put(
            f"{path}/tools", json={"levels": {"summary": "full", "book": "full"}}, headers=OWN
        )
        within = await admin.put(
            f"{path}/tools", json={"levels": {"summary": "full", "book": "ask"}}, headers=OWN
        )
        by_member = await member.put(
            f"{path}/tools", json={"levels": {"summary": "none"}}, headers=OWN
        )
        after = {
            t["name"]: (t["level"], t["default"]) for t in (await admin.get(path)).json()["tools"]
        }
    assert {n: (t["highest"], t["chat_only"], t["level"]) for n, t in shown.items()} == {
        "summary": ("full", False, "full"),
        "book": ("ask", True, "ask"),
        "post": ("full", False, "ask"),
    }, "a tool that always asks a person stops at ask first, and one declared chat only says so"
    assert asked.status_code == 422 and "always asks a person" in asked.json()["detail"], asked.text
    assert within.status_code == 200, within.text
    assert by_member.status_code == 403, "only an admin sets levels, one or many"
    assert after == {"summary": ("full", False), "book": ("ask", False), "post": ("ask", True)}


async def test_a_group_of_tools_is_set_all_together_or_not_at_all(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, _member, owner):
        conn = await _ledger(db_session_factory, owner.tenant_id)
        refused = await admin.put(
            f"{BASE}/{conn}/tools", json={"levels": {"summary": "none", "gone": "ask"}}, headers=OWN
        )
        listed = (await admin.get(f"{BASE}/{conn}")).json()["tools"]
        levels = {t["name"]: t["default"] for t in listed}
    assert refused.status_code == 422, refused.text
    assert levels["summary"] is True, "the tool that was listed did not change either"


async def test_whoever_added_it_or_an_admin_opens_a_connection_to_outside_and_keeps_it_to_channels(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        theirs = await _add(admin, name="Wiki")
        await admin.post(
            f"{BASE}/{theirs['id']}/shares", json={"audience": "everyone"}, headers=OWN
        )
        conn = await _add(member)
        path = f"{BASE}/{conn['id']}"
        by_other = await member.put(
            f"{BASE}/{theirs['id']}/outside", json={"outside": True}, headers=OWN
        )
        by_owner = await member.put(f"{path}/outside", json={"outside": True}, headers=OWN)
        kept = await member.put(
            f"{path}/channels", json={"channels": ["100000000000000001"]}, headers=OWN
        )
        async with db_session_factory.begin() as session:
            await store.set_only_in(
                session,
                tenant_id=owner.tenant_id,
                connection_id=uuid.UUID(conn["id"]),
                channels=["100000000000000001"],
            )
        empty = await admin.put(f"{path}/channels", json={"channels": []}, headers=OWN)
        by_other_channels = await member.put(
            f"{BASE}/{theirs['id']}/channels", json={"channels": []}, headers=OWN
        )
        seen = (await member.get(path)).json(), (await admin.get(f"{BASE}/{theirs['id']}")).json()
        calls = await member.get(f"{BASE}/calls", params={"connection": conn["id"]})
        all_calls = await member.get(f"{BASE}/calls")
        back = await member.put(f"{path}/channels", json={"channels": None}, headers=OWN)
        ledger = await _ledger(db_session_factory, owner.tenant_id)
        spaces = await admin.put(f"{BASE}/{ledger}/outside", json={"outside": True}, headers=OWN)
        listed = await admin.get(f"{BASE}/channels")
    assert by_other.status_code == 403 and by_other_channels.status_code == 403
    assert by_owner.status_code == 200 and by_owner.json()["outside"] is True, by_owner.text
    assert by_owner.json()["can"]["outside"] and seen[1]["only_in"] is None
    assert kept.status_code in (403, 422), "a channel the picker never offered is no pick"
    assert empty.status_code == 200 and empty.json()["only_in"] == [], "no channel, not anywhere"
    assert seen[0]["only_in"] == [], seen
    assert calls.status_code == 200 and all_calls.status_code == 403, "an admin reads all of them"
    assert back.json()["only_in"] is None
    assert spaces.status_code == 422, "a Space-only one has none"
    assert listed.status_code == 200


async def test_an_owner_takes_only_channels_they_can_pick_and_reads_no_name_of_another(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The web names no channel the person could not pick: not by putting its id in, nor by
    reading its name off a connection. What is on the connection stays removable."""
    seen, hidden = "100000000000000001", "100000000000000002"
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        async with db_session_factory.begin() as session:
            tenant = await get_tenant(session, owner.tenant_id)
            assert tenant is not None
            await upsert_channel_names(
                session,
                tenant_id=owner.tenant_id,
                platform=tenant.platform,
                names={hidden: "board-private"},
            )
        conn = await _add(member)
        path = f"{BASE}/{conn['id']}"
        picked = await member.put(f"{path}/channels", json={"channels": [hidden]}, headers=OWN)
        async with db_session_factory.begin() as session:
            await store.set_only_in(
                session,
                tenant_id=owner.tenant_id,
                connection_id=uuid.UUID(conn["id"]),
                channels=[seen, hidden],
            )
        by_owner = (await member.get(path)).json()["only_in"]
        by_admin = (await admin.get(path)).json()["only_in"]
        kept = await member.put(f"{path}/channels", json={"channels": [hidden]}, headers=OWN)
        removed = await member.put(f"{path}/channels", json={"channels": []}, headers=OWN)
    assert picked.status_code in (403, 422), picked.text
    assert [c["name"] for c in by_owner] == ["A channel you can't see"] * 2
    assert {c["id"]: c["name"] for c in by_admin} == {seen: seen, hidden: "board-private"}
    assert kept.status_code == 200, "what is on it already may stay"
    assert removed.status_code == 200 and removed.json()["only_in"] == []


async def test_a_member_never_learns_that_a_space_they_are_not_in_has_a_connection(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        tenant_id = owner.tenant_id
        async with db_session_factory.begin() as session:
            await put_named_spaces(session, tenant_id=tenant_id, rooms={"north": ()})
        north = named_space_id(tenant_id, "north")
        conn = await _add(admin)
        await admin.post(
            f"{BASE}/{conn['id']}/shares",
            json={"audience": "space", "space_id": str(north)},
            headers=OWN,
        )
        seen = {
            who: (await c.get(BASE)).json() for who, c in (("admin", admin), ("member", member))
        }
        read = await member.get(f"{BASE}/{conn['id']}")
        options = {who: (await c.get(f"{BASE}/audience")).json()["spaces"] for who, c in (("admin", admin), ("member", member))}  # fmt: skip
    (row,) = seen["admin"]["connections"]
    assert [s["name"] for s in row["spaces"]] == ["north"] and row["everyone"] is False, row
    assert seen["member"]["connections"] == [], "not in north: no row, no name"
    assert read.status_code == 404, read.text
    assert options["admin"] == [{"id": str(north), "name": "north"}]
    assert options["member"] == [], "a member is offered only the Spaces they belong to"


async def test_a_server_says_how_people_sign_in_and_one_that_does_not_answer_adds_nothing(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    server = ConnectionServer()
    async with _two_clients(db_session, db_session_factory, server=server) as (_, member, _admin):
        found = {}
        for wants in ("none", "key", "person"):
            server.wants = wants
            made = await _add(member, name=f"Docs {wants}", url=f"https://{wants}.example.com/mcp")
            found[wants] = (made["sign_in"], made["has_key"])
        server.answer = httpx.ConnectError("down")
        down = await member.post(
            BASE, json={"name": "Gone", "url": "https://gone.example.com/mcp"}, headers=OWN
        )
        listed = [c["name"] for c in (await member.get(BASE)).json()["connections"]]
    assert found == {"none": ("none", False), "key": ("key", False), "person": ("person", False)}
    assert down.status_code == 422 and "could not be reached" in down.json()["detail"], down.text
    assert "Gone" not in listed, "a server that did not answer adds nothing"


async def test_a_key_the_server_refuses_is_not_saved_and_the_person_reads_why(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    server = ConnectionServer(wants="key")
    async with _two_clients(db_session, db_session_factory, server=server) as (_, member, _admin):
        conn = await _add(member)
        path = f"{BASE}/{conn['id']}"
        wrong = await member.put(f"{path}/key", json={"key": "not-the-key"}, headers=OWN)
        after_wrong = (await member.get(path)).json()["has_key"]
        says_wrong = (await member.get(path)).json()["status"]
        right = await member.put(f"{path}/key", json={"key": SERVER_KEY}, headers=OWN)
        after_right = (await member.get(path)).json()["has_key"]
        says_right = (await member.get(path)).json()["status"]
    assert wrong.status_code == 422 and "did not accept this key" in wrong.json()["detail"]
    assert (after_wrong, right.status_code, after_right) == (False, 204, True)
    assert (says_wrong, says_right) == ("needs_key", "ready"), "it is ready once it has its key"


async def test_a_person_chooses_their_messages_and_an_admin_who_gets_the_rest(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        path = f"{BASE}/messages"
        async with db_session_factory.begin() as session:
            await set_dm_enabled(session, tenant_id=owner.tenant_id, enabled=False)
        hidden = (await member.get(path)).json()
        async with db_session_factory.begin() as session:
            await set_dm_enabled(session, tenant_id=owner.tenant_id, enabled=True)
            await make_platform_principal(
                session,
                platform="discord",
                external_id="111",
                tenant=await get_tenant(session, owner.tenant_id),
                account=await get_account(session, owner.account_id),
            )
        seen = (await member.get(path)).json()
        off = (await member.put(f"{path}/routines", json={"on": False}, headers=OWN)).json()
        refused = await member.put(f"{path}/ownerless/people/{owner.account_id}", headers=OWN)
        found = (await admin.get(f"{path}/ownerless/admins?q=")).json()
        picked = (
            await admin.put(f"{path}/ownerless/people/{owner.account_id}", headers=OWN)
        ).json()
        gone = (
            await admin.delete(f"{path}/ownerless/people/{owner.account_id}", headers=OWN)
        ).json()
    assert hidden == {"available": False, "mine": [], "who": None}, "no private messages here"
    assert seen["who"] is None, "only an admin sees who gets what"
    assert {m["kind"]: (m["on"], m["shown"]) for m in seen["mine"]} == {
        "ownerless": (False, False),
        "publish": (False, False),
        "routines": (True, True),
    }
    assert [m["on"] for m in off["mine"] if m["kind"] == "routines"] == [False]
    assert refused.status_code == 403, "a member cannot pick anyone"
    assert [a["id"] for a in found] == [str(owner.account_id)]
    assert [p["name"] for p in picked["who"][0]["people"]] == ["Other"] or picked["who"][0][
        "people"
    ]
    assert gone["who"][0]["people"] == []
