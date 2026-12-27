"""`/api/integrations/connections` as the web app calls it: the feature gates every route, the core
decides, a refusal keeps its words, and no answer carries a saved key."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import httpx
import pytest
from daimon.adapters.web import connections as connections_module
from daimon.core.config import Settings
from daimon.core.connections import calls, connect, skills_knowledge
from daimon.core.connections import deps as connection_deps
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect_card import Shown
from daimon.core.connections.model import Person, Refused
from daimon.core.credential_requests import CUSTOM_ID_PATTERN
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.posted_controls import card_for_request
from daimon.core.stores import connection_consents as consents
from daimon.core.stores import connections as store
from daimon.core.stores import security_audit
from daimon.core.stores.accounts import get_account
from daimon.core.stores.credential_requests import (
    create_credential_request,
    update_credential_request_message,
)
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import CredentialRequestRow, WebPersonRow
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.spaces import named_space_id, put_named_spaces
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.web_people import list_people
from daimon.testing.connect_contract import CONTRACT, Card, Places, Told, Who
from daimon.testing.connection_server import KEY as SERVER_KEY
from daimon.testing.connection_server import ConnectionServer, public_address, ready_turns
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_platform_principal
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
    assert (before["needs_yes"], before["shared_by"]) == (True, before["added_by"]["name"])
    assert adder["needs_yes"] is False, "who added it is never asked"
    assert (said.status_code, said.json()["needs_yes"], after["can"]["stop"]) == (200, False, True)
    assert (stopped.status_code, back["needs_yes"]) == (200, True)


async def test_an_admin_lets_everyone_use_a_connection_without_being_asked(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, _):
        conn = await _add(member)
        path = f"{BASE}/{conn['id']}"
        await member.post(f"{path}/shares", json={"audience": "everyone"}, headers=OWN)
        refused = await member.put(f"{path}/preapproved", json={"preapproved": True}, headers=OWN)
        set_on = await admin.put(f"{path}/preapproved", json={"preapproved": True}, headers=OWN)
        shown = (await admin.get(path)).json()
    assert refused.status_code == 403, "only an admin pre-approves"
    assert set_on.status_code == 200 and set_on.json()["preapproved"] is True
    assert (shown["needs_yes"], shown["can"]["admin"]) == (False, True)


async def test_only_an_admin_sets_a_tool_s_level(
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
        for level in ("none", "ask", "full"):
            refused = await member.put(
                f"{path}/tools", json={"levels": {"get_page": level}}, headers=OWN
            )
            assert refused.status_code == 403, f"{level}: who added it is no admin"
        assert await tools() == by_default
        for name, level in (("get_page", "ask"), ("delete_page", "full"), ("get_page", "none")):
            saved = await admin.put(f"{path}/tools", json={"levels": {name: level}}, headers=OWN)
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
        detail = await member.get(f"{BASE}/{conn['id']}")
        managed = await admin.get(f"{BASE}/{conn['id']}")
    assert listed.json()["connections"][0]["host"] == "docs.example.com", listed.text
    assert detail.json()["host"] == "docs.example.com" and detail.json()["url"] is None
    assert URL not in listed.text + detail.text, "the address is not theirs to read"
    assert managed.json()["url"] == URL, "who manages a connection reads it"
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
    pressed: set[str] = field(default_factory=set[str])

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
        """A chat that posted these cards is the one that ends them: mark them posted, then sweep."""
        async with self.deps.upstream.sessions.begin() as session:
            for token in self.pressed:
                await update_credential_request_message(
                    session, token=token, posted_message_id="web"
                )
        await connect.lapsed(self.deps, self.platform)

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
        self.pressed.add(row.token)
        return Told(pressed.get("detail", ""), pressed.get("link"))


@pytest.mark.parametrize("rule", CONTRACT, ids=lambda rule: rule.__name__)
async def test_the_card_does_what_it_does_in_every_chat(
    committing_sessionmaker: async_sessionmaker[AsyncSession], rule: Any
) -> None:
    factory, server = committing_sessionmaker, ConnectionServer()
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
        await rule(_Chat({"admin": admin, "member": member}, people, deps, server))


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
        seen = ["d1", "d2", "d3"]
        asked = await admin.put(
            f"{path}/tools",
            json={"levels": {"summary": "full", "book": "full"}, "seen": seen},
            headers=OWN,
        )
        within = await admin.put(
            f"{path}/tools",
            json={"levels": {"summary": "full", "book": "ask"}, "seen": seen},
            headers=OWN,
        )
        by_member = await member.put(
            f"{path}/tools", json={"levels": {"summary": "none"}}, headers=OWN
        )
        after = {t["name"]: t["level"] for t in (await admin.get(path)).json()["tools"]}
    assert {n: (t["highest"], t["chat_only"], t["suggested"]) for n, t in shown.items()} == {
        "summary": ("full", False, "full"),
        "book": ("ask", True, "ask"),
        "post": ("full", False, "ask"),
    }, "a tool that always asks a person stops at ask first, and one declared chat only says so"
    assert asked.status_code == 422 and "always asks a person" in asked.json()["detail"], asked.text
    assert [t["level"] for t in within.json()] == ["full", "ask"], within.text
    assert by_member.status_code == 403, "only an admin sets levels, one or many"
    assert after == {"summary": "full", "book": "ask", "post": None}, "a refusal changed nothing"


async def test_a_group_of_tools_is_set_in_one_review_or_not_at_all(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, _member, owner):
        conn = await _ledger(db_session_factory, owner.tenant_id)
        refused = await admin.put(
            f"{BASE}/{conn}/tools",
            json={"levels": {"summary": "none", "gone": "ask"}, "seen": ["d1", "d2", "d3"]},
            headers=OWN,
        )
        levels = {
            t["name"]: t["level"] for t in (await admin.get(f"{BASE}/{conn}")).json()["tools"]
        }
    assert refused.status_code == 422, refused.text
    assert levels["summary"] is None, "the tool that was listed did not change either"


async def test_only_an_admin_opens_a_connection_to_people_from_outside_and_only_after_everyone_has_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        conn = await _add(member)
        path = f"{BASE}/{conn['id']}"
        early = await admin.put(f"{path}/outside", json={"outside": True}, headers=OWN)
        await admin.post(f"{path}/shares", json={"audience": "everyone"}, headers=OWN)
        by_member = await member.put(f"{path}/outside", json={"outside": True}, headers=OWN)
        on = await admin.put(f"{path}/outside", json={"outside": True}, headers=OWN)
        seen = {
            who: (await c.get(path)).json() for who, c in (("admin", admin), ("member", member))
        }
        ledger = await _ledger(db_session_factory, owner.tenant_id)
        kept = await admin.put(f"{BASE}/{ledger}/outside", json={"outside": True}, headers=OWN)
        kept_doc = (await admin.get(f"{BASE}/{ledger}")).json()
        listed = (await admin.get(BASE)).json()["connections"]
    assert early.status_code == 422, "it needs everyone here first"
    assert by_member.status_code == 403, "the person who added it is no admin"
    assert on.status_code == 200 and on.json()["outside"] is True, on.text
    assert seen["admin"]["can"]["outside"] and not seen["member"]["can"]["outside"]
    assert kept.status_code == 422 and not kept_doc["can"]["outside"], "a Space-only one has none"
    assert {c["name"]: c["everyone"] for c in listed} == {"Docs": True, "ledger": False}, listed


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


async def _waiting(
    factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, conn: dict[str, Any]
) -> uuid.UUID:
    """Two tools wait on the connection, as the server listed them."""
    conn_id = uuid.UUID(conn["id"])
    async with factory.begin() as session:
        await store.note_tools(
            session, tenant_id=tenant_id, connection_id=conn_id,
            listed=[store.ToolNote("look", "read", {}), store.ToolNote("edit", "change", {})],
        )  # fmt: skip
    return conn_id


async def _reworded(
    factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, conn_id: uuid.UUID
) -> None:
    async with factory.begin() as session:
        await store.note_tools(
            session, tenant_id=tenant_id, connection_id=conn_id,
            listed=[store.ToolNote("edit", "change", {})],
        )  # fmt: skip


async def _levels(admin: httpx.AsyncClient, path: str) -> dict[str, str | None]:
    return {t["digest"]: t["level"] for t in (await admin.get(path)).json()["tools"]}


async def test_what_an_admin_approves_is_what_the_page_showed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        conn = await _add(member)
        conn_id = await _waiting(db_session_factory, owner.tenant_id, conn)
        path = f"{BASE}/{conn['id']}"
        shown = await _levels(admin, path)
        await _reworded(db_session_factory, owner.tenant_id, conn_id)
        body = {"levels": {"edit": "ask"}, "seen": ["d2"]}
        stale = await admin.put(f"{path}/tools", json=body, headers=OWN)
        held = await _levels(admin, path)
        fresh = await admin.put(f"{path}/tools", json=body | {"seen": ["d2", "d3"]}, headers=OWN)
        approved = await _levels(admin, path)
    assert shown == {"d1": None, "d2": None}
    assert (stale.status_code, stale.json()["detail"]) == (409, "This changed. Look again.")
    assert held == {"d1": None, "d2": None, "d3": None}, "nothing was approved"
    assert fresh.status_code == 200, fresh.text
    assert approved == {"d1": None, "d2": "ask", "d3": "ask"}


async def test_a_first_share_decided_on_the_page_takes_what_the_page_showed_and_its_levels(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        conn = await _add(member)
        await _waiting(db_session_factory, owner.tenant_id, conn)
        path = f"{BASE}/{conn['id']}"
        asked = await member.post(f"{path}/shares", json={"audience": "everyone"}, headers=OWN)
        [request] = (await admin.get(f"{BASE}/requests")).json()
        unseen = await admin.post(
            f"{BASE}/requests/{request['id']}/decision", json={"approve": True}, headers=OWN
        )
        picked = {"approve": True, "levels": {"look": "ask", "edit": "none"}}
        decided = await admin.post(
            f"{BASE}/requests/{request['id']}/decision",
            json=picked | {"seen": request["digests"]},
            headers=OWN,
        )
        after = await _levels(admin, path)
        # A second connection: the admin's own first share, with a wording that came after.
        other = await _add(member, name="Other", url="https://other.example.com/mcp")
        other_id = await _waiting(db_session_factory, owner.tenant_id, other)
        await _reworded(db_session_factory, owner.tenant_id, other_id)
        stale = await admin.post(
            f"{BASE}/{other['id']}/shares",
            json={"audience": "everyone", "seen": ["d1", "d2"]},
            headers=OWN,
        )
        none_yet = await _levels(admin, f"{BASE}/{other['id']}")
        shared = (await admin.get(f"{BASE}/{other['id']}")).json()["shares"]
        current = await admin.post(
            f"{BASE}/{other['id']}/shares",
            json={"audience": "everyone", "seen": ["d1", "d2", "d3"]},
            headers=OWN,
        )
    assert asked.status_code == 202 and sorted(request["digests"]) == ["d1", "d2"], request
    assert (unseen.status_code, unseen.json()["detail"]) == (409, "This changed. Look again.")
    assert decided.status_code == 204, decided.text
    assert after == {"d1": "ask", "d2": "none"}, "the levels the admin picked"
    assert stale.status_code == 409 and shared == [] and set(none_yet.values()) == {None}
    assert current.status_code == 200, current.text


async def test_a_person_sees_and_stops_only_their_own_yes_to_an_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with _two_clients(db_session, db_session_factory) as (admin, member, owner):
        conn = await _add(admin)
        path = f"{BASE}/{conn['id']}/agents"
        async with db_session_factory.begin() as session:
            people = {p.account_id for p in await list_people(session, tenant_id=owner.tenant_id)}
            for account_id in people:
                for agent_id in ("ag_w", "ag_x"):
                    key = consents.private_key(
                        tenant_id=owner.tenant_id, account_id=account_id, agent_id=agent_id
                    )
                    await consents.allow(session, key, uuid.UUID(conn["id"]))
        assert len(people) == 2, "the admin and the member"
        before = {a["id"] for a in (await member.get(path)).json()}
        stopped = await member.delete(f"{path}/ag_w", headers=OWN)
        after = [a["id"] for a in (await member.get(path)).json()]
        others = {a["id"] for a in (await admin.get(path)).json()}
    assert stopped.status_code == 204, stopped.text
    assert before == {"ag_w", "ag_x"}, "each agent they allowed"
    assert after == ["ag_x"], "the one they stopped is gone"
    assert others == {"ag_w", "ag_x"}, "nobody else's yes ends with it"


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
        off = (await member.put(f"{path}/answers", json={"on": False}, headers=OWN)).json()
        refused = await member.put(f"{path}/share/people/{owner.account_id}", headers=OWN)
        found = (await admin.get(f"{path}/share/admins?q=")).json()
        picked = (await admin.put(f"{path}/share/people/{owner.account_id}", headers=OWN)).json()
        gone = (await admin.delete(f"{path}/share/people/{owner.account_id}", headers=OWN)).json()
    assert hidden == {"available": False, "mine": [], "who": None}, "no private messages here"
    assert seen["who"] is None, "only an admin sees who gets what"
    assert {m["kind"]: (m["on"], m["shown"]) for m in seen["mine"]} == {
        "share": (False, False),
        "review": (False, False),
        "ownerless": (False, False),
        "publish": (False, False),
        "answers": (True, True),
        "routines": (True, True),
    }
    assert [m["on"] for m in off["mine"] if m["kind"] == "answers"] == [False]
    assert refused.status_code == 403, "a member cannot pick anyone"
    assert [a["id"] for a in found] == [str(owner.account_id)]
    assert [p["name"] for p in picked["who"][0]["people"]] == ["Other"] or picked["who"][0][
        "people"
    ]
    assert gone["who"][0]["people"] == []
