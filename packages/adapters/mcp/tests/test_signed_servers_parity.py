"""One list of cases for who reaches a signed server, on Claude, OpenAI and Gemini.

A Claude session brings its own relay credential to `/mcp-identity/{name}`. An OpenAI or
Gemini turn brings the turn's one credential to `/connectors/{key}`, and Daimon signs for it.
Each case runs over the three with real credentials on real Postgres. A refusal must send the
server nothing at all, and no case may show the credential, the signature or the person's
email in a log line or in an answer.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import datetime as dt
import json
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Final, Literal

import httpx
import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, ConnectorRelay, RelayTurn
from daimon.adapters.mcp.identity_relay import (
    RELAY_METHODS,
    RELAY_ROUTE,
    SignedServers,
    build_identity_relay_route,
)
from daimon.core import host_calls
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DoorServer,
    DoorSettings,
    McpSettings,
    Settings,
    SignedIdentityServer,
)
from daimon.core.connector_relay import Connector
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.mcp_auth import (
    NO_CONFIRMATION_LABEL,
    OPENAI_TEMPLATE_MCP_LABEL,
    mint_agent_mcp_token,
)
from daimon.core.mcp_identity import (
    IdentitySigner,
    RelayBinding,
    SigningKey,
    generate_signing_key,
    relay_url,
)
from daimon.core.routine_approval import revision_now
from daimon.core.stores.domain import Role
from daimon.core.stores.host_call_cards import HostCallCardRow, list_cards
from daimon.core.stores.routines import get_routine
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.core.turn_hold import TurnHold
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route
from structlog.testing import capture_logs

from .test_identity_relay import OWNER, QUICK, SECRET, SERVER, _Person, _person, _routine, _token
from .test_identity_relay_access import _switch
from .test_identity_relay_room import BY_MARK, CONTAINED, TEAM, _facts
from .test_identity_relay_wake import _continuation
from .test_identity_relay_workflow import _person as _workflow_person
from .test_identity_relay_workflow import _running

type Sessions = async_sessionmaker[AsyncSession]
type Provider = Literal["claude", "openai", "gemini"]

PUBLIC: Final = "https://daimon.example.com/mcp"
ROOM: Final = "chan-1"
AGENT: Final = "Agent A"
#: The agent's own name for the server, which is not the server's name in its address.
KEY: Final = "records"
EMAIL: Final = "person.of.the.turn@example.com"
#: What a server that takes a fixed key is sent, in place of a signature.
STATIC_KEY: Final = "fixed-key-of-the-server"
LISTED = SERVER.model_copy(
    update={"agents": (AGENT,), "workspaces": frozenset({"discord:guild-1"})}
)
PROVIDERS: Final[tuple[Provider, ...]] = ("claude", "openai", "gemini")
_LABELS = {"openai": OPENAI_TEMPLATE_MCP_LABEL, "gemini": NO_CONFIRMATION_LABEL}


@dataclass
class SignedServer:
    """The remote server: every request that reached it."""

    requests: list[httpx.Request] = field(default_factory=list[httpx.Request])

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        message = json.loads(request.content)
        if "id" not in message:
            return httpx.Response(202)
        result: dict[str, Any] = {}
        if message["method"] == "tools/list":
            result = {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}} for name in ("read", "write")
                ]
            }
        elif message["method"] == "tools/call":
            result = {"content": [{"type": "text", "text": "company data"}]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})

    def methods(self) -> list[str]:
        return [json.loads(request.content)["method"] for request in self.requests]


@dataclass
class Case:
    """One turn on one provider, the server it asks for, and what everything answered."""

    sessions: Sessions
    provider: Provider
    person: _Person
    key: SigningKey = field(default_factory=generate_signing_key)
    server: SignedIdentityServer = LISTED
    upstream: SignedServer = field(default_factory=SignedServer)
    credential: str = ""
    seen: list[str] = field(default_factory=list[str])
    logs: list[Any] = field(default_factory=list[Any])
    app: Starlette | None = None
    anthropic: AsyncAnthropic | None = None

    def build(self) -> Starlette:
        """Both relays over one server declaration, as the MCP service mounts them."""
        auth = DaimonJWTVerifier(secret=SECRET, sessionmaker=self.sessions)
        clients = {
            self.server.name: httpx.AsyncClient(transport=httpx.MockTransport(self.upstream.handle))
        }

        async def load(_turn: RelayTurn, _origin: object) -> Mapping[str, Connector]:
            url = relay_url(PUBLIC, self.server.name)
            return {KEY: Connector(KEY, url, "ask", {"read": "auto", "write": "ask"})}

        async def no_sign_in(_turn: RelayTurn, _connector: Connector) -> str | None:
            return None

        async def post_card(_turn: RelayTurn, _origin: object, row: HostCallCardRow) -> bool:
            async def post(_card: object) -> str:
                return "msg-card"

            return await host_calls.post_call_card(self.sessions, row, post=post)

        signed = SignedServers(
            servers={self.server.name: self.server},
            sessionmaker=self.sessions,
            tokens=IdentitySigner(self.key, door_names=frozenset()),
            clients=clients,
            clock=lambda: dt.datetime.now(dt.UTC),
            public_url=PUBLIC,
            turn_wait=QUICK,
            bearers={self.server.name: SecretStr(STATIC_KEY)},
            anthropic=self.anthropic,
        )
        identity_relay = build_identity_relay_route(signed, auth=auth)
        connectors = ConnectorRelay(
            auth=auth,
            settings=_settings(),
            sessionmaker=self.sessions,
            public_url=PUBLIC,
            load_connectors=load,
            token_for=no_sign_in,
            post_card=post_card,
            signed=signed,
        )
        return Starlette(
            routes=[
                Route(RELAY_ROUTE, identity_relay, methods=RELAY_METHODS),
                Route(CONNECTOR_ROUTE, connectors.handle, methods=["GET", "POST", "DELETE"]),
            ]
        )

    async def rpc(self, method: str, params: Mapping[str, Any] | None = None) -> httpx.Response:
        self.app = self.app or self.build()
        path = (
            f"/mcp-identity/{self.server.name}"
            if self.provider == "claude"
            else f"/connectors/{KEY}"
        )
        with capture_logs() as logs:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=self.app), base_url="https://daimon.example.com"
            ) as client:
                response = await client.post(
                    path,
                    json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
                    headers={"authorization": f"Bearer {self.credential}"},
                )
        self.logs += logs
        self.seen.append(response.text)
        return response

    async def ask(self, tool: str = "read") -> bool:
        """List the tools, then call `tool`; whether the server's data came back."""
        await self.rpc("tools/list")
        response = await self.rpc("tools/call", {"name": tool, "arguments": {}})
        return response.status_code == 200 and "company data" in response.text

    def assert_nothing_leaks(self) -> None:
        shown = json.dumps(self.logs, default=str) + "".join(self.seen)
        signatures = [
            r.headers["authorization"].removeprefix("Bearer ") for r in self.upstream.requests
        ]
        for secret in (self.credential, *signatures, EMAIL, STATIC_KEY):
            assert secret and secret not in shown, "a credential or an address was shown"
        for request in self.upstream.requests:
            assert self.credential not in str(request.headers) + request.content.decode()


def _settings() -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(jwt_secret=SecretStr(SECRET.decode()), public_url=HttpUrl(PUBLIC)),
        features={"mcp_connector_relay": "on", "host_call_gate": "on"},
    )


async def _turn(
    sessions: Sessions,
    person: _Person,
    provider: Provider,
    *,
    hold: TurnHold | None = None,
    foreign: bool = False,
    agent: str = AGENT,
    thread: str = "thread-1",
) -> tuple[str, uuid.UUID]:
    """A person's live turn on `provider` and the one credential that provider holds for it."""
    now, claude = dt.datetime.now(dt.UTC), provider == "claude"
    session_key = uuid.uuid4()
    async with sessions.begin() as db:
        if claude:
            await create_thread_session(
                db, id=session_key, tenant_id=person.tenant_id, platform="discord",
                thread_id=thread, account_id=person.account_id, ma_session_id=f"sess-{session_key}",
                ma_agent_id="agent_a", channel_id=ROOM,
            )  # fmt: skip
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id=ROOM, thread_id=thread, responder_ma_agent_id="agent_a",
            responder_name=agent, configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER, now=now,
            expires_at=now + dt.timedelta(hours=1), sender_foreign=foreign, shared_channel=False,
            platform_channel_id=thread, platform_message_id=f"msg-{thread}",
        )  # fmt: skip
        grant = str(origin.id)
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id=grant, human_invocation=True
        )
    if claude:
        binding = RelayBinding(agent, session_key, grant=grant)
        return await _token(sessions, person, binding, hold=hold), origin.id
    return await _provider_token(sessions, person, provider, grant=grant, hold=hold), origin.id


async def _provider_token(
    sessions: Sessions,
    person: _Person,
    provider: Provider,
    *,
    grant: str,
    hold: TurnHold | None = None,
    **claims: Any,
) -> str:
    """What the turn mints and binds (`TemplateMCPCredential.mint`), with `claims` added."""
    async with sessions.begin() as db:
        token = await mint_agent_mcp_token(
            db, account_id=person.account_id, tenant_id=person.tenant_id,
            agent_id=person.agent_id, label=_LABELS[provider], secret=SECRET,
            now=dt.datetime.now(dt.UTC), ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True, surface="provider_turn", hold=hold,
        )  # fmt: skip
    signed = pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})
    return pyjwt.encode({**signed, "chat_session_id": grant, **claims}, SECRET, algorithm="HS256")


@asynccontextmanager
async def _case(sessions: Sessions, provider: Provider, **turn: Any) -> AsyncIterator[Case]:
    """A turn in a room only the team reads; what it showed is checked for secrets at the end."""
    person = await _person(sessions)
    async with sessions.begin() as db:
        await db.execute(
            text(
                "INSERT INTO account_external_ids (tenant_id, account_id, kind, value, how)"
                " VALUES (:tenant, :account, 'email', :email, 'admin')"
            ),
            {"tenant": person.tenant_id, "account": person.account_id, "email": EMAIL},
        )
    await _switch(sessions, person, "audience_hold", "on")
    await _facts(sessions, person, {ROOM: TEAM})
    case = Case(sessions, provider, person)
    case.credential, _ = await _turn(sessions, person, provider, **turn)
    yield case
    case.assert_nothing_leaks()


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_a_listed_agent_reaches_the_server_and_its_request_is_signed(
    db_session_factory: Sessions, provider: Provider
) -> None:
    async with _case(db_session_factory, provider) as case:
        assert await case.ask(), f"the server answers: {case.seen}"
        for request in case.upstream.requests:
            token = request.headers["authorization"].removeprefix("Bearer ")
            claims = pyjwt.decode(
                token, case.key.public_key(), algorithms=["EdDSA"], audience=LISTED.audience
            )
            assert claims["sub"] == "discord:user-1", "signed as the person who asked"
            assert claims["agent_name"] == AGENT and claims["wake"] == "turn", claims


@pytest.mark.parametrize("spaces", ["off", "on"])
@pytest.mark.parametrize("provider", PROVIDERS)
async def test_a_person_s_own_private_chat_is_open_on_every_provider(
    db_session_factory: Sessions, provider: Provider, spaces: str
) -> None:
    async with _case(db_session_factory, provider, thread="dm:user-1") as case:
        await _sql(case, "UPDATE turn_origins SET platform_channel_id = 'dm-channel-1'")
        await _switch(case.sessions, case.person, "spaces", spaces)
        assert await case.ask(), case.seen
        token = case.upstream.requests[-1].headers["authorization"].removeprefix("Bearer ")
        claims = pyjwt.decode(
            token, case.key.public_key(), algorithms=["EdDSA"], audience=LISTED.audience
        )
        assert (claims["sub"], claims["room"]) == ("discord:user-1", "dm"), claims


async def _other_agents_server(case: Case) -> None:
    case.server = LISTED.model_copy(update={"agents": ("Someone Else",)})


async def _other_workspaces_server(case: Case) -> None:
    case.server = LISTED.model_copy(update={"workspaces": frozenset({"discord:guild-2"})})


async def _outside_reader(case: Case) -> None:
    await _facts(case.sessions, case.person, {ROOM: CONTAINED})


async def _unresolved_room(case: Case) -> None:
    await _facts(case.sessions, case.person, {"another-room": TEAM})


async def _marked_room_with_spaces(case: Case) -> None:
    await _switch(case.sessions, case.person, "spaces", "on")
    await _facts(case.sessions, case.person, {ROOM: BY_MARK})


async def _expired(case: Case) -> None:
    await _sql(case, "UPDATE mcp_tokens SET expires_at = now() - interval '1 second'")


async def _turn_over(case: Case) -> None:
    await _sql(case, "UPDATE turn_origins SET expires_at = now() - interval '1 second'")


async def _reused_after_its_turn(case: Case) -> None:
    """The turn let its grant go: the same credential again names no running turn."""
    await _sql(case, "UPDATE turn_origins SET chat_session_id = 'next-turn'")


async def _revoked(case: Case) -> None:
    await _sql(case, "UPDATE mcp_tokens SET revoked_at = now()")


async def _signed_elsewhere(case: Case) -> None:
    claims = pyjwt.decode(case.credential, options={"verify_signature": False})
    case.credential = pyjwt.encode(claims, b"x" * 32, algorithm="HS256")


async def _sql(case: Case, statement: str) -> None:
    async with case.sessions.begin() as db:
        await db.execute(text(statement))


REFUSALS = {
    "wrong agent": _other_agents_server,
    "wrong workspace": _other_workspaces_server,
    "outside reader in the room": _outside_reader,
    "room nobody can resolve": _unresolved_room,
    "marked room with Spaces on": _marked_room_with_spaces,
    "expired credential": _expired,
    "revoked credential": _revoked,
    "credential of another issuer": _signed_elsewhere,
}


@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("refusal", REFUSALS)
async def test_a_refused_turn_sends_the_server_nothing(
    db_session_factory: Sessions, provider: Provider, refusal: str
) -> None:
    async with _case(db_session_factory, provider) as case:
        await REFUSALS[refusal](case)
        for method, params in (("tools/list", {}), ("tools/call", {"name": "read"})):
            response = await case.rpc(method, params)
            assert "company data" not in response.text and '"read"' not in response.text
            assert "Reconnect" not in response.text, "signing in again never helps here"
        assert case.upstream.requests == [], f"nothing was sent: {case.upstream.methods()}"


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_a_held_turn_sends_the_server_nothing(
    db_session_factory: Sessions, provider: Provider
) -> None:
    async with _case(
        db_session_factory, provider, hold=TurnHold("discord", ROOM, client=False)
    ) as case:
        await _facts(case.sessions, case.person, {ROOM: CONTAINED})
        assert not await case.ask()
        assert case.upstream.requests == []


@pytest.mark.parametrize("provider", PROVIDERS)
async def test_a_room_that_changes_space_mid_turn_closes_and_opens_again(
    db_session_factory: Sessions, provider: Provider
) -> None:
    """One turn, its tool list already read: each request is decided on the room as it is now."""
    async with _case(db_session_factory, provider) as case:
        await _switch(case.sessions, case.person, "spaces", "on")
        assert await case.ask(), "a team room is open with Spaces on"
        await _facts(case.sessions, case.person, {ROOM: BY_MARK})
        sent = len(case.upstream.requests)
        assert not await case.ask() and len(case.upstream.requests) == sent, "now it is closed"
        await _switch(case.sessions, case.person, "spaces", "off")
        assert await case.ask(), "with Spaces off the mark closes nothing"


# --- where a provider's turn is refused and a Claude session is not, or cannot be -------------


async def _no_list(case: Case) -> None:
    case.server = SERVER


async def _pinned(case: Case) -> None:
    await _sql(case, "UPDATE mcp_tokens SET label = 'operator-file'")


async def _outside_sender(case: Case) -> None:
    await _sql(case, "UPDATE turn_origins SET sender_foreign = true")


async def _timer_turn(case: Case) -> None:
    await _sql(case, "UPDATE turn_origins SET human_invocation = false, platform_message_id = NULL")


async def _other_agents_turn(case: Case) -> None:
    await _sql(case, "UPDATE turn_origins SET responder_ma_agent_id = 'agent_b'")


async def _anothers_grant(case: Case) -> None:
    """A colleague's own valid credential that names this person's running turn."""
    from .test_identity_relay import _colleague

    grant = pyjwt.decode(case.credential, options={"verify_signature": False})["chat_session_id"]
    colleague = await _colleague(case.sessions, case.person)
    case.credential = await _provider_token(case.sessions, colleague, case.provider, grant=grant)


async def _shared_thread(case: Case) -> None:
    """A shared thread's credential names who asked beside whose session it is."""
    await _claims(case, requester_account_id=str(case.person.account_id))


async def _claims(case: Case, **claims: Any) -> None:
    grant = pyjwt.decode(case.credential, options={"verify_signature": False})["chat_session_id"]
    case.credential = await _provider_token(
        case.sessions, case.person, case.provider, grant=grant, **claims
    )


async def _helpers_turn(case: Case) -> None:
    """A turn another agent asked for: it has the person's admission and no message of theirs."""
    await _sql(
        case, "UPDATE turn_origins SET helper_of = gen_random_uuid(), platform_message_id = NULL"
    )


async def _attached_server(case: Case) -> None:
    case.server = DoorServer(
        name="tools", url="https://tools.example.com/mcp", issuer="daimon", audience="tools",
        workspaces=frozenset({"discord:guild-1"}), agents=(AGENT,), door=DoorSettings(tools=()),
    )  # fmt: skip


PROVIDER_REFUSALS = {
    "server with no list": _no_list,
    "operator's pinned credential": _pinned,
    "outside sender": _outside_sender,
    "timer": _timer_turn,
    "another agent's turn": _other_agents_turn,
    "turn over": _turn_over,
    "credential reused after its turn": _reused_after_its_turn,
    "credential of another person": _anothers_grant,
    "shared thread": _shared_thread,
    "another agent's helper": _helpers_turn,
    "attached server": _attached_server,
}


@pytest.mark.parametrize("provider", ["openai", "gemini"])
@pytest.mark.parametrize("refusal", PROVIDER_REFUSALS)
async def test_a_provider_turn_daimon_cannot_vouch_for_sends_nothing(
    db_session_factory: Sessions, provider: Provider, refusal: str
) -> None:
    async with _case(db_session_factory, provider) as case:
        await PROVIDER_REFUSALS[refusal](case)
        assert not await case.ask()
        assert case.upstream.requests == [], f"nothing was sent: {case.upstream.methods()}"
        assert not any("Reconnect" in answer for answer in case.seen)


async def test_a_claude_session_still_uses_a_server_that_names_no_agents(
    db_session_factory: Sessions,
) -> None:
    """The deliberate difference: no list means any agent on Claude, and none elsewhere."""
    async with _case(db_session_factory, "claude") as case:
        await _no_list(case)
        assert await case.ask()


async def test_a_provider_turns_credential_is_refused_at_claudes_route(
    db_session_factory: Sessions,
) -> None:
    async with _case(db_session_factory, "gemini") as case:
        case.app = case.build()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=case.app), base_url="https://daimon.example.com"
        ) as client:
            response = await client.post(
                f"/mcp-identity/{LISTED.name}",
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                headers={"authorization": f"Bearer {case.credential}"},
            )
        assert response.status_code == 403 and case.upstream.requests == []


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_a_write_waits_for_its_card_and_only_the_pressed_call_is_sent(
    db_session_factory: Sessions, provider: Provider
) -> None:
    """On Claude the session itself asks before a write reaches the relay. A provider's turn
    gets Daimon's card, and an ended room rule still stops the pressed call."""
    async with _case(db_session_factory, provider) as case:
        assert not await case.ask("write")
        assert "tools/call" not in case.upstream.methods(), "an unapproved write is never sent"
        async with case.sessions() as db:
            [card] = await list_cards(db, tenant_id=case.person.tenant_id)

        async def admin(_: str) -> bool:
            return True

        pressed = await host_calls.press_host_call(
            sessionmaker=case.sessions, enabled=True, tenant_id=case.person.tenant_id,
            card_id=card.id, action="approve", clicker="user-1", message_id="msg-card",
            current_admin=admin, now=dt.datetime.now(dt.UTC), queue_wake=False,
        )  # fmt: skip
        assert pressed is not None and pressed.approved
        turns_own = case.credential
        grant = pyjwt.decode(turns_own, options={"verify_signature": False})["chat_session_id"]
        async with case.sessions.begin() as db:
            token = await mint_agent_mcp_token(
                db, account_id=case.person.account_id, tenant_id=case.person.tenant_id,
                agent_id=case.person.agent_id, label="internal:one-shot", secret=SECRET,
                now=dt.datetime.now(dt.UTC), ttl_days=60 / 86400,  # pyright: ignore[reportArgumentType]
                chat_execution=True, surface="provider_turn",
            )  # fmt: skip
        claims = pyjwt.decode(token, SECRET, algorithms=["HS256"])
        case.credential = pyjwt.encode(
            {**claims, "chat_session_id": grant, "confirmed_call": str(card.id)},
            SECRET, algorithm="HS256",
        )  # fmt: skip
        sent = len(case.upstream.requests)
        await _facts(case.sessions, case.person, {ROOM: CONTAINED})
        await case.rpc("tools/call", {"name": "write", "arguments": {}})
        assert len(case.upstream.requests) == sent, "an approval does not open a closed room"
        await _facts(case.sessions, case.person, {ROOM: TEAM})
        ran = await case.rpc("tools/call", {"name": "write", "arguments": {}})
        assert "company data" in ran.text, ran.text
        assert case.upstream.methods().count("tools/call") == 1
        await case.rpc("tools/call", {"name": "write", "arguments": {}})
        assert case.upstream.methods().count("tools/call") == 1, "one press runs one call"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_a_server_that_takes_a_fixed_key_gets_it_from_daimon_alone(
    db_session_factory: Sessions, provider: Provider
) -> None:
    """The same decision, with the key in place of a signature; its holder never sees it."""
    async with _case(db_session_factory, provider) as case:
        case.server = SignedIdentityServer(
            name="tools", url="https://tools.example.com/mcp", auth="bearer",
            workspaces=frozenset({"discord:guild-1"}), agents=(AGENT,),
        )  # fmt: skip
        assert await case.ask()
        assert {r.headers["authorization"] for r in case.upstream.requests} == {
            f"Bearer {STATIC_KEY}"
        }
        sent = len(case.upstream.requests)
        await _facts(case.sessions, case.person, {ROOM: CONTAINED})
        assert not await case.ask() and len(case.upstream.requests) == sent


@pytest.mark.parametrize("managed", [True, False], ids=["seeded", "a workspace's own namesake"])
@pytest.mark.parametrize("provider", PROVIDERS)
async def test_a_renamed_built_in_agent_keeps_its_place_on_the_list(
    db_session_factory: Sessions, provider: Provider, managed: bool
) -> None:
    async with _case(db_session_factory, provider, agent="default") as case:
        agent = ma_agent(
            id="agent_a", name="default", tenant_id=case.person.tenant_id,
            metadata={"daimon_managed": "true"} if managed else None,
        )  # fmt: skip
        router = MARouter()
        router.add(
            "GET", r"/v1/agents", lambda _r, _m: list_response([agent.model_dump(mode="json")])
        )
        case.anthropic = build_fake_anthropic(router.dispatch)
        case.server = LISTED.model_copy(update={"agents": ("daimon",)})
        assert await case.ask() is managed
        assert bool(case.upstream.requests) is managed


async def _fires(case: Case, **destination: str) -> tuple[uuid.UUID, uuid.UUID]:
    """The case's turn becomes a run of a new routine of its person, with a live fire."""
    routine = await _routine(case.sessions, case.person, **destination)
    execution = uuid.uuid4()
    async with case.sessions.begin() as db:
        row = await get_routine(db, routine, tenant_id=case.person.tenant_id)
        assert row is not None
        await db.execute(
            text(
                "INSERT INTO lead_intake_executions (tenant_id, id, routine_id, expires_at,"
                " routine_revision) VALUES (:tenant, :id, :routine, now() + interval '5 minutes', :rev)"
            ),
            {"tenant": case.person.tenant_id, "id": execution, "routine": routine,
             "rev": await revision_now(db, row)},
        )  # fmt: skip
    await _sql(
        case,
        "UPDATE turn_origins SET human_invocation = false, platform_message_id = NULL,"
        " attended = false",
    )
    await _claims(case, routine_id=str(routine), execution_id=str(execution))
    return routine, execution


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_a_routines_run_is_signed_as_that_routine_while_it_stays_as_it_began(
    db_session_factory: Sessions, provider: Provider
) -> None:
    async with _case(db_session_factory, provider) as case:
        routine, _ = await _fires(case, destination_kind="channel", destination_id=ROOM)
        assert await case.ask(), case.seen
        token = case.upstream.requests[-1].headers["authorization"].removeprefix("Bearer ")
        claims = pyjwt.decode(
            token, case.key.public_key(), algorithms=["EdDSA"], audience=LISTED.audience
        )
        assert claims["routine"] == str(routine) and claims["owner"] == "discord:user-1", claims
        sent = len(case.upstream.requests)
        await _facts(case.sessions, case.person, {ROOM: CONTAINED})
        assert not await case.ask() and len(case.upstream.requests) == sent, "its room's rule"
        await _facts(case.sessions, case.person, {ROOM: TEAM})
        await _sql(case, "UPDATE routines SET trigger_message = 'something else'")
        assert not await case.ask() and len(case.upstream.requests) == sent, "edited since"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_a_queued_turn_in_its_own_thread_is_signed_with_its_reason_and_no_person(
    db_session_factory: Sessions, provider: Provider
) -> None:
    async with _case(db_session_factory, provider) as case:
        await _continuation(case.sessions, case.person, grant="g-wake")
        case.credential = await _provider_token(
            case.sessions, case.person, provider, grant="g-wake"
        )
        case.server = LISTED.model_copy(update={"agents": ("Helper",)})
        await _facts(case.sessions, case.person, {ROOM: TEAM, "thr-1": TEAM})
        await case.rpc("tools/list")
        token = case.upstream.requests[-1].headers["authorization"].removeprefix("Bearer ")
        claims = pyjwt.decode(
            token, case.key.public_key(), algorithms=["EdDSA"], audience=LISTED.audience
        )
        assert claims["wake"] == "timer" and claims.get("sub") != "discord:user-1", claims


async def _fire_over(case: Case) -> None:
    await _fires(case, destination_kind="channel", destination_id=ROOM)
    await _sql(case, "UPDATE lead_intake_executions SET expires_at = now() - interval '1 second'")


async def _fire_of_no_known_revision(case: Case) -> None:
    await _fires(case, destination_kind="channel", destination_id=ROOM)
    await _sql(case, "UPDATE lead_intake_executions SET routine_revision = NULL")


async def _run_without_its_mark(case: Case) -> None:
    await _fires(case, destination_kind="channel", destination_id=ROOM)
    await _claims(case)


async def _private_run(case: Case) -> None:
    await _sql(case, f"UPDATE platform_principals SET external_id = '{OWNER}'")
    await _fires(case, destination_kind="dm", owner=OWNER)


ROUTINE_REFUSALS = {
    "fire over": _fire_over,
    "fire of no known revision": _fire_of_no_known_revision,
    "run without its mark": _run_without_its_mark,
    "run that posts in a private chat": _private_run,
}


@pytest.mark.parametrize("provider", ["openai", "gemini"])
@pytest.mark.parametrize("refusal", ROUTINE_REFUSALS)
async def test_a_routines_run_daimon_cannot_prove_sends_nothing(
    db_session_factory: Sessions, provider: Provider, refusal: str
) -> None:
    async with _case(db_session_factory, provider) as case:
        await ROUTINE_REFUSALS[refusal](case)
        assert not await case.ask()
        assert case.upstream.requests == []


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_a_workflows_step_is_signed_as_that_workflow_until_it_ends(
    db_session: AsyncSession, provider: Provider
) -> None:
    world, run_id, lane = await _running(db_session, {"at": "home"})
    person = _workflow_person(world)
    await _facts(world.sm, person, {"555": TEAM})
    case = Case(world.sm, provider, person)
    case.server = LISTED.model_copy(update={"agents": ("helper",)})
    case.credential, _ = await _turn(world.sm, person, provider, agent="helper")
    await _claims(case, workflow_run_id=str(run_id), execution_id=str(lane_grant(run_id, lane)))
    # Its calls are the step's own decider's (`running_step_decider`); who asks is this one.
    assert '"read"' in (await case.rpc("tools/list")).text, case.seen
    token = case.upstream.requests[-1].headers["authorization"].removeprefix("Bearer ")
    claims = pyjwt.decode(
        token, case.key.public_key(), algorithms=["EdDSA"], audience=LISTED.audience
    )
    assert claims["workflow"] == str(world.workflow_id), claims
    sent = len(case.upstream.requests)
    await _sql(case, "UPDATE workflow_runs SET status = 'succeeded'")
    assert '"read"' not in (await case.rpc("tools/list")).text
    assert len(case.upstream.requests) == sent, "its run is over"
    case.assert_nothing_leaks()


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_a_private_workflow_step_sends_the_server_nothing(
    db_session: AsyncSession, provider: Provider
) -> None:
    world, run_id, lane = await _running(db_session, {"memory": "personal"})
    person = _workflow_person(world)
    await _facts(world.sm, person, {"555": TEAM, ROOM: TEAM})
    case = Case(world.sm, provider, person)
    case.server = LISTED.model_copy(update={"agents": ("helper",)})
    case.credential, _ = await _turn(world.sm, person, provider, agent="helper")
    await _claims(case, workflow_run_id=str(run_id), execution_id=str(lane_grant(run_id, lane)))
    assert not await case.ask()
    assert case.upstream.requests == [], case.upstream.methods()
    case.assert_nothing_leaks()
