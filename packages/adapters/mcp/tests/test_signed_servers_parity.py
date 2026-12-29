"""One list of cases for who reaches a signed server, on Claude and on every other host.

A Claude session brings its own relay credential to `/mcp-identity/{name}`. An OpenAI, Gemini
or self-hosted turn brings the turn's one credential to `/connectors/{key}`, and Daimon signs
for it. Each case runs over them all with real credentials on real Postgres. A refusal must send the
server nothing at all, and no case may show the credential, the signature or the person's
email in a log line or in an answer.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import datetime as dt
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping
from contextlib import AbstractContextManager, asynccontextmanager, nullcontext
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any, Final, Literal

import httpx
import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, ConnectorRelay, RelayTurn
from daimon.adapters.mcp.door_relay import SessionRequest
from daimon.adapters.mcp.identity_relay import (
    REFUSED_TEXT,
    RELAY_METHODS,
    RELAY_ROUTE,
    SignedCaller,
    SignedServers,
    build_identity_relay_route,
    caller_source,
)
from daimon.adapters.mcp.provider_signing import SignedReach, SignedRefused
from daimon.core import host_calls
from daimon.core.caller import SessionTurn
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DoorServer,
    DoorSettings,
    McpIdentitySettings,
    McpSettings,
    Settings,
    SignedIdentityServer,
)
from daimon.core.connector_relay import Connector, Permission
from daimon.core.continuity.wakes import claim_wake, list_dispatchable_wakes, start_wake
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache
from daimon.core.mcp_auth import (
    GEMINI_PINNED_MCP_LABEL,
    NO_CONFIRMATION_LABEL,
    OPENAI_PINNED_MCP_LABEL,
    OPENAI_TEMPLATE_MCP_LABEL,
    mint_agent_mcp_token,
    mint_chat_mcp_token,
)
from daimon.core.mcp_identity import (
    IdentitySigner,
    RelayBinding,
    SigningKey,
    generate_signing_key,
    relay_url,
)
from daimon.core.routine_approval import revision_now
from daimon.core.stores.domain import Platform, Role
from daimon.core.stores.host_call_cards import HostCallCardRow, list_cards
from daimon.core.stores.routines import get_routine
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session, create_origin, get_session_origin
from daimon.core.turn.admission import Admission, admit
from daimon.core.turn_hold import RequesterOrg, TurnHold
from daimon.core.turn_origin import ExecutionFlags, execution_origin, turn_origin, wake_turn
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import (
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route
from structlog.testing import capture_logs

from .test_identity_relay import OWNER, QUICK, SECRET, SERVER, _Person, _person, _routine, _token
from .test_identity_relay_access import _switch
from .test_identity_relay_room import BY_MARK, CONTAINED, TEAM, _facts
from .test_identity_relay_wake import _continuation
from .test_identity_relay_workflow import _person as _workflow_person
from .test_identity_relay_workflow import _running

type Sessions = async_sessionmaker[AsyncSession]
type Provider = Literal["claude", "openai", "gemini", "selfhosted"]

PUBLIC: Final = "https://daimon.example.com/mcp"
ROOM: Final = "chan-1"
AGENT: Final = "Agent A"
#: The agent's own name for the server, which is not the server's name in its address.
KEY: Final = "records"
EMAIL: Final = "person.of.the.turn@example.com"
#: What a server that takes a fixed key is sent, in place of a signature.
STATIC_KEY: Final = "fixed-key-of-the-server"
LISTED = SERVER.model_copy(
    update={
        "agents": (AGENT,),
        "workspaces": frozenset({f"{app}:guild-1" for app in ("discord", "slack", "teams", "web")}),
    }
)
HOSTS: Final[tuple[Provider, ...]] = ("openai", "gemini", "selfhosted")
PROVIDERS: Final[tuple[Provider, ...]] = ("claude", *HOSTS)
_LABELS = {"openai": OPENAI_TEMPLATE_MCP_LABEL, "gemini": NO_CONFIRMATION_LABEL}
#: `test_a_pinned_deployments_own_turn_is_never_labelled_a_templates` holds both to it.
_PINNED = {
    "openai": OPENAI_PINNED_MCP_LABEL,
    "gemini": GEMINI_PINNED_MCP_LABEL,
    "selfhosted": "operator-key",
}


@dataclass(frozen=True)
class At:
    """Where a person asks, as each app's own turn records it, and what its wake records."""

    parent: str = ROOM
    thread: str = "thread-1"
    #: The channel their message is in, and that message.
    channel: str = "thread-1"
    message: str = "msg-thread-1"
    platform: Platform = "discord"
    #: What the turn a press wakes records as its channel, and as its message (web only).
    woken: str = "thread-1"
    cue: str | None = None


#: The shapes that the four apps make; `tests/parity/test_approved_signed_writes.py` holds
#: each thread, the Teams private chat and the web chat to the app's own turns. Discord posts
#: no approval card in a private chat and answers a room in a thread: those two shapes show
#: that the proof does not depend on that.
PLACES: Final[dict[str, At]] = {
    "discord thread": At(),
    "discord thread opened for the answer": At(channel=ROOM, message="thread-1"),
    "discord room": At(thread=ROOM, channel=ROOM, woken=ROOM),
    "discord private chat": At("dm:user-1", "dm:user-1", "dm-channel-1", woken="dm:user-1"),
    "slack thread": At("C1", "171.01", "C1", "171.02", "slack", "C1"),
    "slack private chat": At("D1", "dm:user-1", "D1", "171.02", "slack", "D1"),
    "teams thread": At(
        "19:room@thread.tacv2", "19:room@thread.tacv2;messageid=1",
        "19:room@thread.tacv2;messageid=1", "2", "teams", "19:room@thread.tacv2;messageid=1",
    ),
    "teams private chat": At("a:chat", "a:chat", "a:chat", "2", "teams", "a:chat"),
    "web chat": At("web:user-1", "web:t1", "web:t1", "m1", "web", "web:t1", cue="m3"),
}  # fmt: skip


def _posted(row: HostCallCardRow) -> str:
    """The message a card is posted as; the web's is the card's own id."""
    return f"hcc:{row.id}" if row.platform == "web" else "msg-card"


@dataclass
class SignedServer:
    """The remote server: every request that reached it."""

    requests: list[httpx.Request] = field(default_factory=list[httpx.Request])
    write_schema: dict[str, Any] = field(default_factory=lambda: {"type": "object"})

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        message = json.loads(request.content)
        if "id" not in message:
            return httpx.Response(202)
        result: dict[str, Any] = {}
        if message["method"] == "tools/list":
            result = {
                "tools": [
                    {
                        "name": name,
                        "inputSchema": self.write_schema if name == "write" else {"type": "object"},
                    }
                    for name in ("read", "write")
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
    signed: SignedServers | None = None
    anthropic: AsyncAnthropic | None = None
    settings: Settings | None = None
    door: DoorServer | None = None
    door_requests: list[SessionRequest] = field(default_factory=list[SessionRequest])
    relay: ConnectorRelay | None = None
    auth: DaimonJWTVerifier | None = None
    connector_permissions: Mapping[str, Permission] = field(
        default_factory=lambda: {"read": "auto", "write": "ask"}
    )

    def build(self) -> Starlette:
        """Both relays over one server declaration, as the MCP service mounts them."""
        settings = self.settings or _settings()
        if self.door is not None:
            settings = settings.model_copy(
                update={
                    "mcp_identity": McpIdentitySettings.model_validate(
                        {"servers": [self.door.model_dump(mode="json")]}
                    )
                }
            )
        auth = DaimonJWTVerifier(secret=SECRET, sessionmaker=self.sessions, settings=settings)
        self.auth = auth
        clients = {
            self.server.name: httpx.AsyncClient(transport=httpx.MockTransport(self.upstream.handle))
        }

        async def load(_turn: RelayTurn, _origin: object) -> Mapping[str, Connector]:
            if self.door is not None:
                return {}
            url = relay_url(PUBLIC, self.server.name)
            return {KEY: Connector(KEY, url, "ask", self.connector_permissions)}

        async def load_agent(
            _turn: RelayTurn, _origin: object
        ) -> tuple[Mapping[str, Connector], BetaManagedAgentsAgent]:
            return {}, ma_agent(id="agent_a", name="Helper")

        async def signed_door(request: SessionRequest) -> JSONResponse:
            self.door_requests.append(request)
            return JSONResponse({"jsonrpc": "2.0", "id": 1, "result": {"signed": True}})

        async def no_sign_in(_turn: RelayTurn, _connector: Connector) -> str | None:
            return None

        async def post_card(_turn: RelayTurn, _origin: object, row: HostCallCardRow) -> bool:
            async def post(_card: object) -> str:
                return _posted(row)

            return await host_calls.post_call_card(self.sessions, row, post=post)

        self.signed = signed = SignedServers(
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
            settings=settings,
            sessionmaker=self.sessions,
            public_url=PUBLIC,
            load_connectors=load,
            token_for=no_sign_in,
            post_card=post_card,
            signed=signed,
            signed_door=signed_door if self.door is not None else None,
            load_hosted_agent=load_agent if self.door is not None else None,
        )
        self.relay = connectors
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

    def claims(self) -> dict[str, Any]:
        """What the last request to reach the server was signed with, but the per-token ones."""
        token = self.upstream.requests[-1].headers["authorization"].removeprefix("Bearer ")
        signed = pyjwt.decode(
            token, self.key.public_key(), algorithms=["EdDSA"], audience=LISTED.audience
        )
        return {name: signed[name] for name in signed if name not in ("iat", "exp", "jti")}

    def refusals(self) -> set[str]:
        return {str(log["reason"]) for log in self.logs if "reason" in log}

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
    at: At = PLACES["discord thread"],
) -> tuple[str, uuid.UUID]:
    """A person's live turn on `provider` and the one credential that provider holds for it."""
    now, claude = dt.datetime.now(dt.UTC), provider == "claude"
    session_key = uuid.uuid4()
    async with sessions.begin() as db:
        if claude:
            await create_thread_session(
                db, id=session_key, tenant_id=person.tenant_id, platform=at.platform,
                thread_id=at.thread, account_id=person.account_id, ma_session_id=f"sess-{session_key}",
                ma_agent_id="agent_a", channel_id=at.parent,
            )  # fmt: skip
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform=at.platform,
            parent_channel_id=at.parent, thread_id=at.thread, responder_ma_agent_id="agent_a",
            responder_name=agent, configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER, now=now,
            expires_at=now + dt.timedelta(hours=1), sender_foreign=foreign, shared_channel=False,
            platform_channel_id=at.channel, platform_message_id=at.message,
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
    pinned: bool = False,
    seal_ids: Collection[str] = (),
    **claims: Any,
) -> str:
    """What the turn mints and binds (`TemplateMCPCredential.mint`, or for a harness
    `mint_turn_mcp_authorization`), with `claims` added. A `pinned` harness credential is an
    agent key whose claims say it is a harness turn's."""
    if provider == "selfhosted":
        claims["anthropic_disabled"] = True
    if provider == "selfhosted" and not pinned:
        async with sessions.begin() as db:
            token, _, _ = await mint_chat_mcp_token(
                db, account_id=person.account_id, agent_id=person.agent_id, secret=SECRET,
                now=dt.datetime.now(dt.UTC), ttl=dt.timedelta(minutes=10), hold=hold,
                seal_ids=seal_ids, anthropic_disabled=True,
            )  # fmt: skip
        return _bound(token, grant, claims)
    async with sessions.begin() as db:
        token = await mint_agent_mcp_token(
            db, account_id=person.account_id, tenant_id=person.tenant_id,
            agent_id=person.agent_id, label=(_PINNED if pinned else _LABELS)[provider],
            secret=SECRET, template_turn=not pinned,
            seal_ids=() if provider == "selfhosted" else seal_ids,
            now=dt.datetime.now(dt.UTC), ttl_days=600 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True, hold=hold,
            surface=None if provider == "selfhosted" else "provider_turn",
        )  # fmt: skip
    return _bound(token, grant, claims)


def _bound(token: str, grant: str, claims: Mapping[str, Any]) -> str:
    signed = pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})
    return pyjwt.encode({**signed, "chat_session_id": grant, **claims}, SECRET, algorithm="HS256")


async def _on(sessions: Sessions, at: At) -> _Person:
    """The person of every case, in a workspace of `at`'s app."""
    async with sessions.begin() as db:
        tenant = await make_tenant(db, platform=at.platform, workspace_id="guild-1")
        principal = await make_platform_principal(
            db, platform=at.platform, external_id="user-1", tenant=tenant
        )
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_a")
    return _Person(tenant.id, principal.account_id, agent_id)


@asynccontextmanager
async def _case(sessions: Sessions, provider: Provider, **turn: Any) -> AsyncIterator[Case]:
    """A turn in a room only the team reads; what it showed is checked for secrets at the end."""
    at = turn.get("at", PLACES["discord thread"])
    person = await _person(sessions) if at.platform == "discord" else await _on(sessions, at)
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
    async with _case(db_session_factory, provider, at=PLACES["discord private chat"]) as case:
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
        if provider != "claude":
            assert case.refusals() == {"held_session"}, case.logs
            assert REFUSED_TEXT in case.seen[-1], case.seen


async def _admitted(case: Case) -> Admission:
    """The person's turn in the room, admitted as every app admits one, for an agent that has
    the case's server attached."""
    tenant_id = case.person.tenant_id
    async with case.sessions.begin() as db:
        tenant = await get_tenant(db, tenant_id)
        assert tenant is not None
        await make_tenant_config(db, tenant=tenant, agent_name=AGENT, environment_name="default")
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("10"))
    address = {"type": "url", "name": KEY, "url": relay_url(PUBLIC, case.server.name)}
    router = resolved_agent_env_router(
        ma_agent(id="agent_a", name=AGENT, tenant_id=tenant_id, mcp_servers=[address]),
        ma_environment(id="env_1", name="default", tenant_id=tenant_id),
    )
    servers = McpIdentitySettings(servers=[case.server])
    deps = replace(
        plain_turn_deps(
            build_fake_anthropic(router.dispatch), case.sessions, resolver_cache=ResolverCache()
        ),
        public_url=PUBLIC,
        relay_unscoped=servers.unscoped_names,
    )
    return await admit(
        deps, origin="chat", tenant_id=tenant_id, requester_org=RequesterOrg.HOST,
        platform="discord", external_user_id="user-1", channel_id=ROOM, thread_id="thread-1",
        role=Role.USER, now=dt.datetime.now(dt.UTC),
    )  # fmt: skip


@pytest.mark.parametrize("scoped", [False, True], ids=["checks each asker", "channel scoped"])
@pytest.mark.parametrize("provider", PROVIDERS)
async def test_a_team_room_opens_a_server_unless_its_channel_scope_holds_the_turn(
    db_session_factory: Sessions, provider: Provider, scoped: bool
) -> None:
    """A server left at `channel_scoped: true` holds every turn in a room. Claude's held turn
    still reaches it; a held turn on another provider reaches no connector at all, so there
    such a server opens in private chats only. One that checks each asker opens on all."""
    async with _case(db_session_factory, provider) as case:
        case.server = LISTED.model_copy(update={"channel_scoped": scoped})
        admission = await _admitted(case)
        assert (admission.hold is not None) is scoped, admission.hold
        case.credential, _ = await _turn(case.sessions, case.person, provider, hold=admission.hold)
        opens = provider == "claude" or not scoped
        assert await case.ask() is opens, case.seen
        assert bool(case.upstream.requests) is opens
        if not opens:
            assert case.refusals() == {"held_session"}, case.logs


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


async def _pinned_sealed(case: Case) -> None:
    await _claims(case, pinned=True, seal_ids=(ROOM,))


async def _pinned_routine(case: Case) -> None:
    routine, execution = await _fires(case, destination_kind="channel", destination_id=ROOM)
    await _claims(case, pinned=True, routine_id=str(routine), execution_id=str(execution))


async def _pinned_queued(case: Case) -> None:
    """The same queued turn opens for a template (`..._is_signed_with_its_reason_...`)."""
    await _continuation(case.sessions, case.person, grant="g-wake")
    case.server = LISTED.model_copy(update={"agents": ("Helper",)})
    await _facts(case.sessions, case.person, {ROOM: TEAM, "thr-1": TEAM})
    case.credential = await _provider_token(
        case.sessions, case.person, case.provider, grant="g-wake", pinned=True
    )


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
    "pinned deployment, sealed turn": _pinned_sealed,
    "pinned deployment, routine": _pinned_routine,
    "pinned deployment, queued turn": _pinned_queued,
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


@pytest.mark.parametrize("provider", HOSTS)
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


@pytest.mark.parametrize("provider", ["gemini", "selfhosted"])
async def test_a_provider_turns_credential_is_refused_at_claudes_route(
    db_session_factory: Sessions, provider: Provider
) -> None:
    async with _case(db_session_factory, provider) as case:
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


async def _press_write(case: Case) -> HostCallCardRow:
    """The person's turn asks for a write and ends; then they press Approve on its card."""
    assert not await case.ask("write")
    assert "tools/call" not in case.upstream.methods(), "an unapproved write is never sent"
    async with case.sessions() as db:
        [card] = await list_cards(db, tenant_id=case.person.tenant_id)
    await _sql(case, "DELETE FROM turn_origins")

    async def admin(_: str) -> bool:
        return False

    pressed = await host_calls.press_host_call(
        sessionmaker=case.sessions, enabled=True, tenant_id=case.person.tenant_id,
        card_id=card.id, action="approve", clicker="user-1", message_id=_posted(card),
        current_admin=admin, now=dt.datetime.now(dt.UTC),
        # The web's press route runs the wake turn itself.
        queue_wake=card.platform != "web",
    )  # fmt: skip
    assert pressed is not None and pressed.approved
    case.upstream.requests.clear()
    return card


async def _woken(
    case: Case,
    card: HostCallCardRow,
    at: At = PLACES["discord thread"],
    *,
    meanwhile: Callable[[Case], Awaitable[None]] | None = None,
    call: str = "write",
    hold: TurnHold | None = None,
) -> str:
    """The turn the press wakes, up to its first message: Daimon runs the approved call in
    it (`run_confirmed_calls`). `meanwhile` happens after its credential was made."""
    turn: AbstractContextManager[None] = nullcontext()
    if card.platform != "web":
        now = dt.datetime.now(dt.UTC)
        [row] = await list_dispatchable_wakes(
            case.sessions, tenant_id=card.tenant_id, platform=card.platform,
            thread_id=card.thread_id, now=now,
        )  # fmt: skip
        claim = await claim_wake(case.sessions, idempotency_key=row.idempotency_key, now=now)
        assert claim is not None and await start_wake(case.sessions, claim, now=now)
        turn = wake_turn(claim.owner)

    def connector(key: str) -> host_calls.CallTool:
        assert key == KEY

        async def run(token: str, name: str, args: Mapping[str, object]) -> object:
            case.credential = token
            if meanwhile is not None:
                await meanwhile(case)
            await case.rpc("tools/call", {"name": call if name == "write" else name,
                                          "arguments": dict(args)})  # fmt: skip
            return None

        return run

    async def own_tool(_token: str, _name: str, _args: Mapping[str, object]) -> object:
        raise AssertionError("a connector's call runs through its relay")

    with turn:
        async with turn_origin(
            case.sessions, tenant_id=card.tenant_id, account_id=card.requester_account_id,
            platform=card.platform, attended=True, parent_channel_id=card.channel_id,
            thread_id=card.thread_id, platform_channel_id=at.woken, platform_message_id=at.cue,
            responder_ma_agent_id=card.executing_ma_agent_id, responder_name=AGENT,
            role=Role.USER, sender_foreign=False, shared_channel=False,
        ) as origin:  # fmt: skip
            with execution_origin(origin.id, ExecutionFlags(hold=hold)):
                return await host_calls.run_confirmed_calls(
                    host_calls.ConfirmedCallRunner(
                        sessionmaker=case.sessions, secret=SECRET, tenant_id=card.tenant_id,
                        platform=card.platform, thread_id=card.thread_id,
                        executing_agent_id=case.person.agent_id, call_tool=own_tool,
                        clock=lambda: dt.datetime.now(dt.UTC), call_connector=connector,
                    )
                )  # fmt: skip


@pytest.mark.parametrize("where", PLACES)
@pytest.mark.parametrize("provider", HOSTS)
async def test_an_approved_write_is_signed_as_claude_signs_it_for_that_person_there(
    db_session_factory: Sessions, provider: Provider, where: str
) -> None:
    """On Claude the session asks first, so the write runs in the person's own turn. Here it
    runs in the turn the press wakes, and the server is told the same."""
    at = PLACES[where]
    async with _case(db_session_factory, provider, at=at) as case:
        card = await _press_write(case)
        told = await _woken(case, card, at)
        assert "company data" in told, (told, case.logs)
        assert case.upstream.methods().count("tools/call") == 1
        approved = case.claims()
        token, _ = await _turn(case.sessions, case.person, "claude", at=at)
        claude = replace(
            case, provider="claude", credential=token, upstream=SignedServer(), app=None
        )
        assert await claude.ask("write"), claude.seen
        assert approved == claude.claims(), "the same claims as in the person's own turn"
        assert (approved["sub"], approved["wake"]) == (f"{at.platform}:user-1", "turn")
        await case.rpc("tools/call", {"name": "write", "arguments": {}})
        assert case.upstream.methods().count("tools/call") == 1, "one press runs one call"


@pytest.mark.parametrize("provider", HOSTS)
async def test_a_write_a_queued_turn_asked_for_keeps_that_turns_reason(
    db_session_factory: Sessions, provider: Provider
) -> None:
    """Such a turn names no person on Claude, and so neither does the write it asked for."""
    async with _case(db_session_factory, provider) as case:
        await _facts(case.sessions, case.person, {ROOM: TEAM, "thr-1": TEAM})
        case.server = LISTED.model_copy(update={"agents": ("Helper", AGENT)})
        claude = replace(case, provider="claude", upstream=SignedServer(), app=None)
        claude.credential = await _continuation(
            case.sessions, case.person, reason="private_input_applied", human=True, grant="g-wake"
        )
        await _sql(case, "UPDATE turn_origins SET human_invocation = false")
        assert await claude.ask("write"), claude.seen
        case.credential = await _provider_token(
            case.sessions, case.person, provider, grant="g-wake"
        )
        card = await _press_write(case)
        await _sql(case, "DELETE FROM task_continuations WHERE reason <> 'confirmed_call'")
        told = await _woken(case, card, At(thread="thr-1", woken="thr-1"))
        assert "company data" in told, (told, case.logs)
        expected = {**claude.claims(), "agent_name": AGENT}
        assert case.claims() == expected and "sub" not in expected, case.claims()
        assert expected["wake"] == "private_input_applied"


async def _room_closed(case: Case) -> None:
    await _facts(case.sessions, case.person, {ROOM: CONTAINED})


async def _off_the_list(case: Case) -> None:
    case.server, case.app = LISTED.model_copy(update={"agents": ("Someone Else",)}), None


def _card(change: str) -> Callable[[Case], Awaitable[None]]:
    async def apply(case: Case) -> None:
        await _sql(case, f"UPDATE host_call_cards SET {change}")

    return apply


async def _another_tenants_card(case: Case) -> None:
    async with case.sessions.begin() as db:
        other = await make_tenant(db, platform="discord", workspace_id="guild-9")
    await _sql(case, f"UPDATE host_call_cards SET tenant_id = '{other.id}'")


async def _another_persons_card(case: Case) -> None:
    from .test_identity_relay import _colleague

    other = await _colleague(case.sessions, case.person)
    await _sql(case, f"UPDATE host_call_cards SET requester_account_id = '{other.account_id}'")


#: What stops a pressed call after its credential was made. Each must send nothing.
STOPPED: Final[dict[str, Callable[[Case], Awaitable[None]]]] = {
    "room closed since the press": _room_closed,
    "agent taken off the server's list": _off_the_list,
    "card of another workspace": _another_tenants_card,
    "card of another person": _another_persons_card,
    "card for another platform account": _card("requester_platform_user_id = 'user-2'"),
    "card of another agent": _card("executing_agent_id = gen_random_uuid()"),
    "card of another agent's record": _card("executing_ma_agent_id = 'agent_b'"),
    "card from another app": _card("platform = 'slack'"),
    "card from another channel": _card("channel_id = 'chan-9'"),
    "card from another thread": _card("thread_id = 'thread-9'"),
    "card for another tool": _card("tool_name = 'read'"),
    "card for other arguments": _card("args_digest = 'other'"),
    "card for another connector": _card(
        "reference = jsonb_set(reference::jsonb, '{server_key}', '\"other\"')"
    ),
    "card for Daimon's own tool": _card(
        "reference = jsonb_set(reference::jsonb, '{route}', '\"daimon\"')"
    ),
    "card that names no asking turn": _card("reference = reference::jsonb - 'asked'"),
    "card run out": _card("expires_at = now() - interval '1 second'"),
    "card not pressed": _card("status = 'pending'"),
    "card denied": _card("status = 'denied'"),
    "card another request is running": _card("status = 'executing', executing_at = now()"),
    "card already used": _card("status = 'applied'"),
    "turn over": _turn_over,
    "outside sender": _outside_sender,
}


@pytest.mark.parametrize("provider", ["gemini", "selfhosted"])
@pytest.mark.parametrize("why", STOPPED)
async def test_a_pressed_call_that_no_longer_matches_its_card_sends_nothing(
    db_session_factory: Sessions, provider: Provider, why: str
) -> None:
    async with _case(db_session_factory, provider) as case:
        card = await _press_write(case)
        await _woken(case, card, meanwhile=STOPPED[why])
        assert case.upstream.requests == [], f"nothing was sent: {case.upstream.methods()}"


async def test_a_pressed_call_runs_only_what_its_card_shows(db_session_factory: Sessions) -> None:
    async with _case(db_session_factory, "openai") as case:
        card = await _press_write(case)

        async def lists(case: Case) -> None:
            assert "company data" not in (await case.rpc("tools/list")).text

        await _woken(case, card, call="read", meanwhile=lists)
        assert case.upstream.requests == [], case.upstream.methods()


async def test_a_pressed_call_in_a_held_turn_sends_nothing(db_session_factory: Sessions) -> None:
    async with _case(db_session_factory, "openai") as case:
        card = await _press_write(case)
        await _woken(case, card, hold=TurnHold("discord", ROOM, client=False))
        assert case.upstream.requests == [] and "held_session" in case.refusals()


@pytest.mark.parametrize("provider", HOSTS)
async def test_a_room_that_closes_after_the_check_is_sent_no_handshake(
    db_session_factory: Sessions, provider: Provider
) -> None:
    """The server hears nothing at all, where a Claude session's own handshake still passes."""
    async with _case(db_session_factory, provider) as case:
        case.app = case.build()
        assert case.signed is not None
        claims = pyjwt.decode(case.credential, options={"verify_signature": False})
        async with case.sessions() as db:
            origin = await get_session_origin(
                db, tenant_id=case.person.tenant_id, account_id=case.person.account_id,
                platform="discord", chat_session_id=claims["chat_session_id"],
                now=dt.datetime.now(dt.UTC),
            )  # fmt: skip
        assert origin is not None
        who = SignedCaller(
            caller_source(
                {"platform": "discord", "external_id": "guild-1", "platform_user_id": "user-1"},
                tenant_id=case.person.tenant_id, account_id=case.person.account_id,
                agent_id=case.person.agent_id, binding=RelayBinding(AGENT),
            ),
            provider_turn=SessionTurn(origin, granted=True),
        )  # fmt: skip

        async def caller() -> SignedCaller:
            return who

        reach = SignedReach(case.signed, case.server, caller)
        await reach.check("tools/list", {})
        await _room_closed(case)
        with pytest.raises(SignedRefused):
            async with reach.open():
                raise AssertionError("the server was opened")
        assert case.upstream.requests == [], case.upstream.methods()
        case.upstream.requests.clear()
        await _facts(case.sessions, case.person, {ROOM: TEAM})
        assert await case.ask()


@pytest.mark.parametrize("provider", HOSTS)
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


@pytest.mark.parametrize("provider", HOSTS)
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


@pytest.mark.parametrize("provider", HOSTS)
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


@pytest.mark.parametrize("provider", HOSTS)
@pytest.mark.parametrize("refusal", ROUTINE_REFUSALS)
async def test_a_routines_run_daimon_cannot_prove_sends_nothing(
    db_session_factory: Sessions, provider: Provider, refusal: str
) -> None:
    async with _case(db_session_factory, provider) as case:
        await ROUTINE_REFUSALS[refusal](case)
        assert not await case.ask()
        assert case.upstream.requests == []


@pytest.mark.parametrize("provider", HOSTS)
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


async def test_invalid_workflow_write_creates_no_proposal(db_session: AsyncSession) -> None:
    world, run_id, lane = await _running(
        db_session, {"at": "home", "writes": {"records/write": "ask"}}
    )
    step = (await world.steps(run_id))["a"]
    async with world.sm.begin() as session:
        await session.execute(
            text(
                "INSERT INTO workflow_attempts (id, tenant_id, step_id, number, started_at) "
                "VALUES (:id, :tenant, :step, 1, now())"
            ),
            {"id": uuid.uuid4(), "tenant": world.tenant_id, "step": step.id},
        )
    person = _workflow_person(world)
    await _facts(world.sm, person, {"555": TEAM})
    case = Case(world.sm, "gemini", person)
    case.connector_permissions = {"read": "auto", "write": "auto"}
    case.server = LISTED.model_copy(update={"agents": ("helper",)})
    case.upstream.write_schema = {
        "type": "object",
        "properties": {"title": {"type": "string"}},
        "required": ["title"],
    }
    case.credential, _ = await _turn(world.sm, person, "gemini", agent="helper")
    await _claims(case, workflow_run_id=str(run_id), execution_id=str(lane_grant(run_id, lane)))
    listed = await case.rpc("tools/list")
    assert '"write"' in listed.text, (listed.text, case.refusals())
    response = await case.rpc("tools/call", {"name": "write", "arguments": {}})
    async with world.sm() as session:
        proposals = await session.scalar(
            text("SELECT count(*) FROM workflow_proposals WHERE tenant_id = :tenant"),
            {"tenant": world.tenant_id},
        )
    assert proposals == 0, (proposals, response.text)
    assert "title" in response.text, (response.text, case.refusals())
    assert "tools/call" not in case.upstream.methods()


@pytest.mark.parametrize("provider", HOSTS)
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
