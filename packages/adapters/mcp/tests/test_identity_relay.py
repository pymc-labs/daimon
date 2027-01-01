"""The identity relay signs who is calling and forwards to the opted-in server only."""

# pyright: reportPrivateImportUsage=false

from __future__ import annotations

import asyncio
import datetime as dt
import json
import ssl
import uuid
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import jwt as pyjwt
import pytest
import structlog
from anthropic import AsyncAnthropic
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import NameOID
from daimon.adapters.mcp import identity_relay
from daimon.adapters.mcp.auth import verifier as verifier_module
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.identity_relay import (
    MAX_BODY_BYTES,
    RELAY_METHODS,
    RELAY_ROUTE,
    SignedServers,
    TurnWait,
    build_identity_relay_route,
    build_relay_clients,
    known_servers,
)
from daimon.adapters.mcp.tools import _session_gate
from daimon.core.agent_chat_requester import EarlierTurn, record_driver
from daimon.core.config import DoorServer, McpIdentitySettings, SignedIdentityServer
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.evals.world.dispatch import FakeWorld
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.mcp_identity import (
    IdentitySigner,
    RelayBinding,
    SigningKey,
    encode_seed,
    generate_signing_key,
    identity_signer,
)
from daimon.core.mcp_oauth.discovery import read_mcp_catalogue
from daimon.core.mcp_vault import chat_mcp_credential, relay_read_token
from daimon.core.ops_events import OpsEvent
from daimon.core.stores import watches
from daimon.core.stores.domain import Role
from daimon.core.stores.routines import create_routine, get_routine
from daimon.core.stores.session_settle_state import SessionProvenance
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import create_thread_session, mark_dead
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.core.turn_hold import TurnHold
from daimon.testing.eval_world import eval_case, make_eval_principal, make_running_item
from daimon.testing.factories import make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.stopped_clock import stopped_clock
from daimon.testing.wire import compare_wire, recorded_transport
from fastmcp.server.auth.providers import jwt as fastmcp_jwt
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.routing import Route

from .harness import exact_answer, marked_twin

#: A send whose session carries no provenance stamp.
NO_PROVENANCE = SessionProvenance(grant=None, channel_id=None, account_id=None)

SECRET = b"r" * 32
SERVER = SignedIdentityServer(
    name="tools",
    url="https://tools.example.com/mcp",
    issuer="daimon-test",
    audience="https://tools.example.com",
)


def test_known_servers_selects_configured_entries_in_order() -> None:
    identity = McpIdentitySettings(
        servers=[
            SERVER,
            SignedIdentityServer(
                name="catalog",
                url="https://catalog.example.com/mcp",
                auth="bearer",
                workspaces=frozenset({"discord:example"}),
                agents=("analyst",),
            ),
            SignedIdentityServer(
                name="reference",
                url="https://reference.example.com/mcp",
                issuer="daimon-test",
                audience="https://reference.example.com",
            ),
        ]
    )

    selected = known_servers(identity)
    assert list(selected) == ["tools", "catalog", "reference"], "keep configured order"
    for server in identity.servers:
        assert selected[server.name] is server, "select the configured entry itself"
    assert known_servers(McpIdentitySettings()) == {}, "empty settings select no servers"


def test_known_servers_keeps_a_typed_door_without_an_ordinary_client() -> None:
    door = DoorServer(
        name="orchard-ledger",
        url="https://orchard.example/mcp",
        issuer="daimon",
        audience="orchard-ledger",
        workspaces=["discord:1"],
        agents=["Orchard"],
        door={"tools": []},
    )
    identity = McpIdentitySettings(servers=[SERVER, door])
    assert identity.ordinary_servers == (SERVER,)
    assert known_servers(identity) == {"tools": SERVER, "orchard-ledger": door}
    assert known_servers(identity)["orchard-ledger"] is door


def _public_ca() -> tuple[str, bytes]:
    key = Ed25519PrivateKey.generate()
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "synthetic relay CA")])
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(dt.datetime(2025, 1, 1, tzinfo=dt.UTC))
        .not_valid_after(dt.datetime(2035, 1, 1, tzinfo=dt.UTC))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, algorithm=None)
    )
    return (
        certificate.public_bytes(serialization.Encoding.PEM).decode(),
        certificate.public_bytes(serialization.Encoding.DER),
    )


class _Upstream:
    def __init__(self, *, down: bool = False, busy: bool = False, status: int = 200) -> None:
        self.requests: list[httpx.Request] = []
        self.down = down
        self.busy = busy
        self.status = status

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            raise httpx.ConnectError("refused", request=request)
        if self.busy:
            raise httpx.PoolTimeout("no free connection", request=request)
        self.requests.append(request)
        return httpx.Response(
            self.status,
            content=b'{"jsonrpc":"2.0","id":1,"result":{}}',
            headers={"content-type": "application/json", "mcp-session-id": "up-1"},
        )


@dataclass
class _Person:
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID


async def _person(factory: async_sessionmaker[AsyncSession]) -> _Person:
    """A Discord person in guild-1 who talks to agent_a."""
    async with factory() as db, db.begin():
        tenant = await make_tenant(db, platform="discord", workspace_id="guild-1")
        principal = await make_platform_principal(
            db, platform="discord", external_id="user-1", tenant=tenant
        )
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_a")
    return _Person(tenant.id, principal.account_id, agent_id)


async def _colleague(factory: async_sessionmaker[AsyncSession], person: _Person) -> _Person:
    """user-2, in the same guild and talking to the same agent as `person`."""
    async with factory() as db, db.begin():
        tenant = await get_tenant(db, person.tenant_id)
        principal = await make_platform_principal(
            db, platform="discord", external_id="user-2", tenant=tenant
        )
    return _Person(person.tenant_id, principal.account_id, person.agent_id)


async def _token(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    relay: RelayBinding | None,
    hold: TurnHold | None = None,
) -> str:
    async with factory() as db, db.begin():
        token, _, _ = await mint_chat_mcp_token(
            db, account_id=person.account_id, agent_id=person.agent_id, secret=SECRET,
            now=dt.datetime.now(dt.UTC), relay=relay, hold=hold,
        )  # fmt: skip
    return token


async def _chat_session(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    thread: str,
    *,
    turn: bool = True,
    foreign: bool = False,
    human: bool | None = True,
    dm: bool = False,
    channel: str | None = None,
    grant: str | None = None,
    message: str | None = None,
    mapping_id: uuid.UUID | None = None,
) -> tuple[str, uuid.UUID]:
    """A person's chat session in `thread`, optionally running their turn there.

    With a `grant` the session has an execution grant, which its turn holds.
    Returns the session's relay credential and its mapping row id.
    """
    mapping_id = mapping_id or uuid.uuid4()
    async with factory() as db, db.begin():
        await create_thread_session(
            db, id=mapping_id, tenant_id=person.tenant_id, platform="discord",
            thread_id=thread, account_id=person.account_id,
            ma_session_id=f"sess_{grant or thread}",
            ma_agent_id="agent_a", channel_id=channel,
        )  # fmt: skip
        if turn:
            await _start_turn(
                db, person, thread, grant=grant, message=message, foreign=foreign,
                human=human, dm=dm,
            )  # fmt: skip
    token = await _token(factory, person, RelayBinding("Agent A", mapping_id, grant=grant))
    return token, mapping_id


async def _start_turn(
    db: AsyncSession,
    person: _Person,
    thread: str,
    *,
    grant: str | None,
    message: str | None = None,
    foreign: bool = False,
    human: bool | None = True,
    dm: bool = False,
) -> None:
    """The person's turn in `thread`, holding `grant` if there is one."""
    now = dt.datetime.now(dt.UTC)
    origin = await create_origin(
        db, tenant_id=person.tenant_id, account_id=person.account_id,
        platform="discord", parent_channel_id="chan-1", thread_id=thread,
        responder_ma_agent_id="agent_a", responder_name="Helper",
        configuration_target_ma_agent_id=None, configuration_target_name=None,
        role=Role.USER, expires_at=now + dt.timedelta(hours=1), now=now,
        sender_foreign=foreign, shared_channel=False,
        platform_channel_id=None if dm else thread,
        platform_message_id=message or f"msg-{thread}",
    )  # fmt: skip
    await bind_origin_session(
        db, origin_id=origin.id, chat_session_id=grant, human_invocation=human
    )


#: A routine's DM owner is a Discord id.
OWNER = "1234"


async def _owner(factory: async_sessionmaker[AsyncSession]) -> _Person:
    """A Discord person in guild-1, with a numeric id, who talks to agent_a."""
    async with factory() as db, db.begin():
        tenant = await make_tenant(db, platform="discord", workspace_id="guild-1")
        principal = await make_platform_principal(
            db, platform="discord", external_id=OWNER, tenant=tenant
        )
    return _Person(
        tenant.id,
        principal.account_id,
        derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_a"),
    )


async def _dm_fire(
    factory: async_sessionmaker[AsyncSession], person: _Person, *, combined: bool = True
) -> tuple[uuid.UUID, str, str]:
    """A live fire of the owner's DM routine: its execution, and its unattended turn in a
    fresh `dm:` scope holding the session's grant, with no message and no channel.
    Returns the routine id, the turn's combined relay credential (or with `combined`
    False the one a session gets today) and the credential a session gets today."""
    now = dt.datetime.now(dt.UTC)
    routine_id = await _routine(factory, person, destination_kind="dm", owner=OWNER)
    scope, mapping_id, execution = f"dm:{uuid.uuid4()}", uuid.uuid4(), uuid.uuid4()
    async with factory() as db, db.begin():
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
        assert row is not None
        await db.execute(
            text(
                "INSERT INTO lead_intake_executions (tenant_id, id, routine_id, expires_at)"
                " VALUES (:tenant, :id, :routine, :expires)"
            ),
            {"tenant": person.tenant_id, "id": execution, "routine": routine_id,
             "expires": now + dt.timedelta(minutes=5)},
        )  # fmt: skip
        await create_thread_session(
            db, id=mapping_id, tenant_id=person.tenant_id, platform="discord",
            thread_id=scope, account_id=person.account_id, ma_session_id="sess_dm",
            ma_agent_id="agent_a",
        )  # fmt: skip
        origin = await create_origin(
            db, tenant_id=person.tenant_id, account_id=person.account_id, platform="discord",
            parent_channel_id=scope, thread_id=scope, responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, attended=False, own_dm_reach=True,
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id="g-dm", human_invocation=False
        )
    today = RelayBinding("Agent A", mapping_id, grant="g-dm")
    binding = RelayBinding(
        "Agent A", mapping_id, grant="g-dm", routine_id=routine_id, owner=OWNER,
        destination="dm::", execution=execution, revision=row.updated_at.isoformat(),
        dm_channel="555",
    )  # fmt: skip
    return (
        routine_id,
        await _token(factory, person, binding if combined else today),
        await _token(factory, person, today),
    )


#: A turn wait short enough that no test sits out the real one.
QUICK = TurnWait(timeout_s=0.05, poll_initial_s=0.01, poll_max_s=0.01)
#: A turn wait long enough that a test can tell a request was not held.
#: A test that writes while a request waits takes `committing_sessionmaker`, so that the
#: relay and the test hold separate connections, as the service's own sessions do.
SLOW = TurnWait(timeout_s=5.0, poll_initial_s=0.01, poll_max_s=0.02)


def _relay(
    factory: async_sessionmaker[AsyncSession],
    upstream: _Upstream,
    key: SigningKey | None,
    server: SignedIdentityServer = SERVER,
    bearers: dict[str, SecretStr] | None = None,
    anthropic: AsyncAnthropic | None = None,
    turn_wait: TurnWait = QUICK,
    world: FakeWorld | None = None,
    *,
    clock: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    sessions: async_sessionmaker[AsyncSession] | None = None,
    signer: IdentitySigner | None = None,
    beside: tuple[SignedIdentityServer, ...] = (),
    app_out: list[Starlette] | None = None,
    jwt_secret: bytes = SECRET,
    expected_wire: list[dict[str, object]] | None = None,
    identity: McpIdentitySettings | None = None,
) -> httpx.AsyncClient:
    """The relay route for `server`, and for the `beside` entries of the same deployment.
    The relay reads through `sessions` (the token check through `factory`) and signs with
    `signer`, else with `key`."""
    servers = (
        known_servers(identity)
        if identity is not None
        else {listed.name: listed for listed in (server, *beside)}
    )
    client_names = (
        {entry.name for entry in identity.ordinary_servers}
        if identity is not None
        else set(servers)
    )
    app = Starlette()
    if app_out is not None:
        app_out.append(app)
    app.add_route(
        RELAY_ROUTE,
        build_identity_relay_route(
            SignedServers(
                servers=servers,
                sessionmaker=sessions or factory,
                tokens=(
                    identity_signer(identity)
                    if identity is not None
                    else signer
                    or (IdentitySigner(key, door_names=frozenset()) if key is not None else None)
                ),
                bearers=bearers,
                anthropic=anthropic,
                clients={
                    name: httpx.AsyncClient(
                        transport=(
                            recorded_transport(upstream.handle, expected_wire)
                            if expected_wire is not None
                            else httpx.MockTransport(upstream.handle)
                        )
                    )
                    for name in client_names
                },
                clock=clock,
                turn_wait=turn_wait,
            ),
            auth=DaimonJWTVerifier(secret=jwt_secret, sessionmaker=factory),
            world=world,
        ),
        methods=RELAY_METHODS,
    )
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://d.test")


def _identity(request: httpx.Request, key: SigningKey) -> dict[str, object]:
    token = request.headers["authorization"].removeprefix("Bearer ")
    return pyjwt.decode(token, key.public_key(), algorithms=["EdDSA"], audience=SERVER.audience)


async def test_first_upstream_chunk_reaches_caller_before_completion(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    release = asyncio.Event()
    finished = asyncio.Event()

    class Chunks(httpx.AsyncByteStream):
        async def __aiter__(self):  # type: ignore[override]
            yield b"data: first\n\n"
            await release.wait()
            finished.set()
            yield b"data: last\n\n"

    class Upstream(_Upstream):
        def handle(self, request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            return httpx.Response(
                200, headers={"content-type": "text/event-stream"}, stream=Chunks()
            )

    apps: list[Starlette] = []
    async with _relay(db_session_factory, Upstream(), generate_signing_key(), app_out=apps):
        (route,) = apps[0].routes
        assert isinstance(route, Route), "the existing relay route is used"

        async def receive() -> dict[str, object]:
            return {"type": "http.request", "body": b"", "more_body": False}

        request = Request(
            {
                "type": "http",
                "http_version": "1.1",
                "method": "GET",
                "scheme": "https",
                "path": "/mcp-identity/tools",
                "raw_path": b"/mcp-identity/tools",
                "root_path": "",
                "query_string": b"",
                "headers": [(b"authorization", f"Bearer {token}".encode())],
                "server": ("d.test", 443),
                "client": ("test", 1),
                "path_params": {"name": "tools"},
            },
            receive,
        )
        endpoint = asyncio.create_task(route.endpoint(request))
        ready, _ = await asyncio.wait({endpoint}, timeout=2)
        if not ready:
            release.set()  # a buffered endpoint can finish before the assertion fails
            await asyncio.wait({endpoint}, timeout=2)
            pytest.fail("the relay waited for the upstream's final chunk before answering")
        response = endpoint.result()
        try:
            first = await asyncio.wait_for(anext(response.body_iterator), 2)
            assert first == b"data: first\n\n", "the first chunk reaches the caller unchanged"
            assert not finished.is_set(), "the upstream is still waiting for its final chunk"
            release.set()
            rest = [chunk async for chunk in response.body_iterator]
            assert rest == [b"data: last\n\n"], "the remaining chunk also arrives unchanged"
        finally:
            release.set()
            if response.background is not None:
                await response.background()


def test_relay_ca_is_scoped_to_one_https_client(monkeypatch: pytest.MonkeyPatch) -> None:
    pem, der = _public_ca()
    private = SignedIdentityServer(
        name="private",
        url=SERVER.url,
        issuer=SERVER.issuer,
        audience=SERVER.audience,
        ca_certificate=pem,
    )
    ordinary = SERVER.model_copy(update={"name": "ordinary"})
    captured: list[object] = []

    class CaptureClient:
        def __init__(self, **kwargs: object) -> None:
            captured.append(kwargs.get("verify"))

    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.httpx.AsyncClient", CaptureClient)
    build_relay_clients([private, ordinary])
    custom, normal = captured
    assert isinstance(custom, ssl.SSLContext)
    assert custom.verify_mode == ssl.CERT_REQUIRED and custom.check_hostname
    assert der in custom.get_ca_certs(binary_form=True)
    assert normal is True

    with pytest.raises(ValueError, match="valid PEM certificate"):
        SignedIdentityServer(
            name="invalid",
            url=SERVER.url,
            issuer=SERVER.issuer,
            audience=SERVER.audience,
            ca_certificate="not a PEM certificate",
        )


async def _call(client: httpx.AsyncClient, token: str) -> httpx.Response:
    return await client.post("/mcp-identity/tools", headers={"authorization": f"Bearer {token}"})


@pytest.mark.parametrize("mixed", [False, True])
async def test_person_turn_is_signed_and_forwarded(
    db_session_factory: async_sessionmaker[AsyncSession],
    mixed: bool,
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream, key = _Upstream(), generate_signing_key()
    if mixed:
        identity = McpIdentitySettings.model_validate(
            {
                "signing_key": encode_seed(key),
                "servers": [
                    SERVER.model_dump(),
                    {
                        "name": "orchard-ledger",
                        "url": "https://orchard.example/mcp",
                        "issuer": "daimon",
                        "audience": "orchard-ledger",
                        "workspaces": ["discord:1"],
                        "door": {"tools": []},
                    },
                    {
                        **SERVER.model_dump(),
                        "name": "example-alias",
                        "url": "https://orchard.example:443/a/../mcp/?alias=1",
                    },
                ],
            }
        )
    async with _relay(
        db_session_factory, upstream, key, identity=identity if mixed else None
    ) as client:
        if mixed:
            refused = await client.post(
                "/mcp-identity/orchard-ledger",
                json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
                headers={"authorization": f"Bearer {token}"},
            )
            assert (refused.status_code, refused.content) == (503, b"")
            assert upstream.requests == [], "the reserved route sends no request"
            alias = await client.post(
                "/mcp-identity/example-alias",
                json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
                headers={"authorization": f"Bearer {token}"},
            )
            assert (alias.status_code, alias.json()) == (
                200,
                {"jsonrpc": "2.0", "id": 1, "result": {}},
            )
            (alias_request,) = upstream.requests
            assert alias_request.url.host == "orchard.example"
            assert _identity(alias_request, key)["sub"] == "discord:user-1"
        response = await client.post(
            "/mcp-identity/tools",
            content=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
            headers={
                "authorization": f"Bearer {token}",
                "content-type": "application/json",
                "mcp-session-id": "up-1",
            },
        )
    assert response.status_code == 200, "the server's answer passes back"
    assert response.headers["mcp-session-id"] == "up-1", "the server's session id passes back"
    assert len(upstream.requests) == (2 if mixed else 1), "each ordinary route forwards once"
    sent = upstream.requests[-1]
    assert str(sent.url) == SERVER.url, "the request goes to the configured server"
    assert sent.headers["mcp-session-id"] == "up-1", "the client's session id is forwarded"
    claims = _identity(sent, key)
    assert claims["sub"] == "discord:user-1", "the person who asked is named"
    assert claims["ws"] == "discord:guild-1", "the guild is named"
    assert (claims["channel"], claims["msg"]) == ("thread-1", "msg-thread-1"), "the turn's message"
    assert claims["agent"] == str(person.agent_id), "the agent"
    assert claims["agent_name"] == "Helper", "the name the turn answered under"
    assert claims["iss"] == "daimon-test", "the configured issuer"
    assert token not in json.dumps(dict(sent.headers)), "Daimon's own credential stays here"


async def test_reserved_audience_on_an_ordinary_relay_refuses_before_upstream(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream, key = _Upstream(), generate_signing_key()
    forged = SERVER.model_copy(update={"audience": "orchard-ledger"})
    signer = IdentitySigner(key, door_names=frozenset({"orchard-ledger"}))
    async with _relay(db_session_factory, upstream, key, server=forged, signer=signer) as client:
        response = await client.post(
            "/mcp-identity/tools", headers={"authorization": f"Bearer {token}"}
        )
    assert (response.status_code, response.content) == (503, b"")
    assert upstream.requests == []


async def test_identity_relay_only_accepts_a_relay_credential(db_session_factory):
    from structlog.testing import capture_logs

    person = await _person(db_session_factory)
    receiver = DoorServer.model_validate(
        {
            "name": "reports",
            "url": "https://reports.example/mcp",
            "issuer": "example",
            "audience": "reports",
            "agents": ["reader"],
            "workspaces": ["discord:guild-1"],
            "channel_scoped": False,
            "door": {"tools": [["summary", "read"]]},
        }
    )
    async with db_session_factory.begin() as db:
        ordinary, restricted = [
            (
                await chat_mcp_credential(
                    db,
                    account_id=person.account_id,
                    agent_id=person.agent_id,
                    jwt_secret=SECRET,
                    public_url=url,
                    now=dt.datetime.now(dt.UTC),
                    chat_session_id="session-grant",
                    session_kind="room",
                    receiver_name=name,
                )
            )["auth"]["token"]
            for url, name in (
                ("https://d.test/mcp", None),
                ("https://d.test/mcp/connectors/reports", "reports"),
            )
        ]
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key, beside=(receiver,)) as client:
        with capture_logs() as logs:
            assert (await _call(client, ordinary)).status_code == 403
            assert (await _call(client, restricted)).status_code == 401
            legacy = await client.post(
                "/mcp-identity/reports", headers={"Authorization": f"Bearer {restricted}"}
            )
            assert legacy.status_code == 503
    assert [
        entry["reason"] for entry in logs if entry["event"] == "mcp_identity.relay_refused"
    ] == ["not_session_credential", "token_rejected", "receiver_not_ready"]
    assert not upstream.requests


async def test_a_room_routine_calls_its_packs_beside_a_data_server_it_does_not_mount(
    db_session_factory, monkeypatch
):
    from daimon.core.call_place import CallPlace
    from daimon.core.headless_runner import run_turn
    from daimon.core.mcp_identity import RELAY_CLAIM, parse_relay_claim, routine_destination_key
    from daimon.core.stores.execution_grants import bind_routine_execution
    from daimon.core.tool_safety import OPEN_TOOL_SAFETY
    from mux.testing.drivers.anthropic.ma import NotHandled, sse_response

    from packages.core.tests.test_session_preparation import (
        _RECEIVER_ROOM,
        _RECEIVER_USER,
        _receiver_creation_world,
    )

    tokens = {}

    def scripted(request):
        path = request.url.path
        if request.method == "POST" and path.endswith("/credentials"):
            auth = json.loads(request.content)["auth"]
            if "/mcp-identity/pack-" in auth["mcp_server_url"]:
                tokens[auth["mcp_server_url"]] = auth["token"]
        if request.method == "POST" and path.endswith("/events"):
            return httpx.Response(200, json={"data": None})
        if request.method == "GET" and path.endswith("/events/stream"):
            at = dt.datetime.now(dt.UTC).isoformat()
            return sse_response(
                [
                    {
                        "id": "evt-answer",
                        "type": "agent.message",
                        "processed_at": at,
                        "content": [{"type": "text", "text": "Routine finished."}],
                    },
                    {
                        "id": "evt-end",
                        "type": "session.status_idle",
                        "processed_at": at,
                        "stop_reason": {"type": "end_turn"},
                    },
                ]
            )
        raise NotHandled

    deps, create, transport, _, _ = await _receiver_creation_world(
        db_session_factory,
        monkeypatch,
        packs=2,
        request_observer=scripted,
    )
    settings = deps.settings
    admission = create.args[1]
    tenant_id = create.keywords["tenant_id"]
    account_id = create.keywords["session_account_id"]
    agent = admission.agent
    person = _Person(
        tenant_id, account_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
    )

    routine_id = await _routine(
        db_session_factory,
        person,
        owner=_RECEIVER_USER,
        agent_id=agent.id,
        destination_kind="channel",
        destination_id=_RECEIVER_ROOM,
    )
    async with db_session_factory() as db:
        routine = await get_routine(db, routine_id, tenant_id=tenant_id)
    assert routine is not None
    execution = uuid.uuid4()
    secret = settings.mcp.jwt_secret.get_secret_value().encode()
    upstream, key = _Upstream(), generate_signing_key()
    packs = settings.mcp_identity.ordinary_servers
    try:
        async with bind_routine_execution(
            db_session_factory,
            tenant_id,
            routine_id,
            execution,
            lifetime_s=600,
            started_private=False,
        ):
            result = await run_turn(
                anthropic=deps.anthropic,
                agent_id=agent.id,
                environment_id=admission.environment.id,
                trigger_message="Summarize the report",
                platform="discord",
                routine_id=routine_id,
                runs_as_user=_RECEIVER_USER,
                routine_destination=routine_destination_key(routine),
                room_routine=CallPlace(
                    tenant_id,
                    "routine",
                    "discord",
                    "channel",
                    None,
                    _RECEIVER_USER,
                    _RECEIVER_ROOM,
                    routine_id=routine_id,
                ),
                mcp_settings=settings.mcp,
                feature_settings=settings,
                tool_safety=OPEN_TOOL_SAFETY,
                account_id=account_id,
                tenant_id=tenant_id,
                agent_uuid=person.agent_id,
                session_factory=db_session_factory,
                membership_resolver=deps.membership_resolver,
            )
            assert result == "Routine finished."
            assert transport.creates == 1
            (session,) = transport.state.sessions.values()
            assert settings.mcp_identity.doors
            assert not [s for s in session.agent.mcp_servers if "/connectors/" in s.url]
            assert len(tokens) == 2
            verifier = DaimonJWTVerifier(secret=secret, sessionmaker=db_session_factory)
            async with _relay(
                db_session_factory,
                upstream,
                key,
                packs[0],
                beside=(packs[1],),
                jwt_secret=secret,
            ) as client:
                for address, token in tokens.items():
                    access = await verifier.verify_token(token)
                    assert access is not None
                    binding = parse_relay_claim(access.claims[RELAY_CLAIM])
                    assert (binding.session_key, binding.grant) == (None, None)
                    assert (binding.routine_id, binding.owner, binding.execution) == (
                        routine_id,
                        _RECEIVER_USER,
                        execution,
                    )
                    response = await client.post(
                        httpx.URL(address).path,
                        content=_tool_call(),
                        headers={"Authorization": f"Bearer {token}"},
                    )
                    assert response.status_code == 200
        assert len(upstream.requests) == 2
        for request, pack in zip(
            upstream.requests, sorted(packs, key=lambda p: p.name), strict=True
        ):
            forwarded = pyjwt.decode(
                request.headers["authorization"].removeprefix("Bearer "),
                key.public_key(),
                algorithms=["EdDSA"],
                audience=pack.audience,
            )
            assert forwarded["routine"] == str(routine_id)
            assert forwarded["owner"] == f"discord:{_RECEIVER_USER}"
    finally:
        await deps.anthropic.close()


async def test_two_live_turns_each_get_their_own_message_and_each_call_its_own_jti(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    first, _ = await _chat_session(db_session_factory, person, "thread-1")
    second, _ = await _chat_session(db_session_factory, person, "thread-2")
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key) as client:
        await _call(client, second)
        await _call(client, first)
        await _call(client, first)
    named = [_identity(request, key)["msg"] for request in upstream.requests]
    assert named == ["msg-thread-2", "msg-thread-1", "msg-thread-1"], "each session, its turn"
    ids = {_identity(request, key)["jti"] for request in upstream.requests}
    assert len(ids) == 3, "every request gets its own token, even the same turn's next call"


async def test_routine_beside_a_live_turn_names_no_person(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _chat_session(db_session_factory, person, "thread-1")
    routine = await _token(db_session_factory, person, RelayBinding("Agent A"))
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key) as client:
        await _call(client, routine)
    claims = _identity(upstream.requests[0], key)
    assert not {"sub", "msg", "channel"} & set(claims), "a routine is never the chat turn"
    assert claims["ws"] == "discord:guild-1", "the workspace is still named"
    assert claims["agent_name"] == "Agent A", "the agent is named outside a turn too"


async def test_stale_idle_and_foreign_sessions_name_no_person(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    stale, stale_id = await _chat_session(db_session_factory, person, "thread-1")
    async with db_session_factory() as db, db.begin():
        await mark_dead(db, id=stale_id)
    await _chat_session(db_session_factory, person, "thread-1")  # its successor's turn
    idle, _ = await _chat_session(db_session_factory, person, "thread-2", turn=False)
    foreign, _ = await _chat_session(db_session_factory, person, "thread-3", foreign=True)
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key) as client:
        for token in (stale, idle, foreign):
            await _call(client, token)
    for case, request in zip(("replaced", "idle", "foreign"), upstream.requests, strict=True):
        assert "sub" not in _identity(request, key), f"a {case} session names no person"


_LIST = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
AGENT_CHAT_WIRE = dict(
    zip(
        ("g-person", "g-key"),
        (
            json.loads(line)
            for line in Path(__file__)
            .with_name("agent_chat_creation_wire.jsonl")
            .read_text()
            .splitlines()
        ),
        strict=True,
    )
)
AGENT_CHAT_REQUESTER_WIRE = dict(
    zip(
        ("g-person", "g-key"),
        (
            json.loads(line)
            for line in Path(__file__)
            .with_name("agent_chat_creation_requester_wire.jsonl")
            .read_text()
            .splitlines()
        ),
        strict=True,
    )
)


class _Listing(_Upstream):
    """A server that lists its shared tool only to a person its signed caller names."""

    def __init__(self, key: SigningKey) -> None:
        super().__init__()
        self.key = key

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        named = "sub" in _identity(request, self.key)
        tools = [{"name": "search"}, *([{"name": "shared_find"}] if named else [])]
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"tools": tools}})


class _Catalogue(_Upstream):
    """A signed server that answers the handshake and lists one read-only tool, only to a
    caller its signature names."""

    def __init__(self, key: SigningKey) -> None:
        super().__init__()
        self.key = key

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        body = json.loads(request.content)
        if "sub" not in _identity(request, self.key):
            return httpx.Response(401)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result: dict[str, object] = {"protocolVersion": "2025-06-18", "capabilities": {}}
        if body["method"] == "tools/list":
            result = {"tools": [{"name": "shared_find", "annotations": {"readOnlyHint": True}}]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})


class _ThroughRelay(httpx.AsyncBaseTransport):
    """Carries a request Daimon makes to the relay's public URL into the relay under test."""

    def __init__(self, relay: httpx.AsyncClient) -> None:
        self.relay = relay
        self.bearers: list[str] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.bearers.append(request.headers["authorization"].removeprefix("Bearer "))
        answer = await self.relay.send(request)
        headers = {k: v for k, v in answer.headers.items() if k != "content-length"}
        return httpx.Response(answer.status_code, headers=headers, content=answer.content)


async def test_daimons_own_list_of_a_signed_servers_tools_mid_turn_is_signed_as_that_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Daimon reads a signed server's tool hints with a twin of the session's own relay
    credential, at the relay: handshake and listing are signed as the running turn's person,
    each with its own assertion, at once. With the turn over the same read is refused."""
    person = await _person(db_session_factory)
    _, mapping_id = await _chat_session(db_session_factory, person, "thread-1", grant="g-1")
    relay_url = "https://d.test/mcp-identity/tools"
    now = dt.datetime.now(dt.UTC)
    async with db_session_factory() as db, db.begin():
        mounted = await chat_mcp_credential(
            db, account_id=person.account_id, agent_id=person.agent_id, jwt_secret=SECRET,
            public_url=relay_url, now=now, relay=RelayBinding("Agent A", mapping_id, grant="g-1"),
        )  # fmt: skip

    def vault(request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("GET", "/v1/vaults/vlt_1/credentials")
        listed = {
            "id": "vcrd_1",
            "type": "vault_credential",
            "vault_id": "vlt_1",
            "created_at": "2026-10-01T00:00:00Z",
            "updated_at": "2026-10-01T00:00:00Z",
            "metadata": mounted["metadata"],
            "auth": {k: v for k, v in mounted["auth"].items() if k != "token"},
        }
        return httpx.Response(200, json={"data": [listed], "has_more": False})

    vault_client = AsyncAnthropic(
        api_key="sk-test", http_client=httpx.AsyncClient(transport=httpx.MockTransport(vault))
    )

    def read_token() -> AbstractAsyncContextManager[str | None]:
        return relay_read_token(
            vault_client,
            vault_ids=["vlt_1"],
            account_id=person.account_id,
            agent_id=person.agent_id,
            jwt_secret=SECRET,
            relay_url=relay_url,
            clock=lambda: dt.datetime.now(dt.UTC),
            session_factory=db_session_factory,
            scope=Scope.legacy_host_authorized(call_site="test"),
        )

    key = generate_signing_key()
    upstream = _Catalogue(key)
    async with _relay(db_session_factory, upstream, key, turn_wait=SLOW) as relay:
        through = _ThroughRelay(relay)
        original = httpx.AsyncClient

        def reader_client(**kwargs: Any) -> httpx.AsyncClient:
            # Only a client made without a transport of its own: the catalogue reader's.
            kwargs.setdefault("transport", through)
            return original(**kwargs)

        monkeypatch.setattr(httpx, "AsyncClient", reader_client)
        async with read_token() as twin:
            assert twin is not None and twin != mounted["auth"]["token"]
            with structlog.testing.capture_logs() as logs:
                tools = await read_mcp_catalogue(relay_url, twin)
        assert [tool["annotations"] for tool in tools] == [{"readOnlyHint": True}]
        methods = [json.loads(request.content)["method"] for request in upstream.requests]
        assert methods == ["initialize", "notifications/initialized", "tools/list"]
        assert upstream.requests[2].content == (
            b'{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}'
        ), "the temporary listing credential's request bytes"
        signed = [_identity(request, key) for request in upstream.requests]
        assert {(c["sub"], c["channel"], c["msg"]) for c in signed} == {
            ("discord:user-1", "thread-1", "msg-thread-1")
        }, "every request is signed as the turn's person, in its place"
        assert len({c["jti"] for c in signed}) == 3, "each with an assertion of its own"
        assert through.bearers == [twin] * 3, "Daimon's reusable credential, never an assertion"
        assert twin not in json.dumps([dict(r.headers) for r in upstream.requests]), (
            "which stays at the relay"
        )
        assert not [line for line in logs if line["event"] == "mcp_identity.turn_awaited"]

        # The read over, its credential is revoked: the relay's verifier refuses it.
        assert (await _post(relay, twin, _LIST)).status_code == 401
        with pytest.raises(ValueError):
            await read_mcp_catalogue(relay_url, twin)
        assert len(upstream.requests) == 3, "nothing more reaches the server with it"
        assert (await _post(relay, mounted["auth"]["token"], _LIST)).status_code == 200, (
            "the session's own credential is untouched"
        )

    async with db_session_factory() as db, db.begin():
        await db.execute(text("UPDATE turn_origins SET chat_session_id = NULL"))
    refused = _Catalogue(key)
    async with _relay(db_session_factory, refused, key) as relay:
        through.relay = relay
        async with read_token() as late:
            assert late is not None
            with pytest.raises(ValueError):
                await read_mcp_catalogue(relay_url, late)
        assert (await _post(relay, late, _LIST)).status_code == 401, "a failed read ends it too"
    assert refused.requests == [], "the turn over, the list is not read as nobody's"


_LET_GO = {
    "grant not held": "UPDATE turn_origins SET chat_session_id = NULL",
    "grant moved": "UPDATE turn_origins SET chat_session_id = 'g-other'",
    "turn expired": "UPDATE turn_origins SET expires_at = now() - interval '1 second'",
}


class _Stalled:
    """A database session that never opens: every read through it stalls."""

    async def __aenter__(self) -> AsyncSession:
        await asyncio.Event().wait()
        raise AssertionError("the wait is cancelled first")

    async def __aexit__(self, *_: object) -> None:
        return None


@pytest.mark.parametrize("case", ["row not written", "lookup stalls", *_LET_GO])
async def test_the_wait_for_a_turn_is_bounded_and_ends_in_a_retry(
    db_session_factory: async_sessionmaker[AsyncSession], case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A turn session's tool listing whose turn is not written, holds the grant no more, or
    cannot be read in time is refused once the wait ends: never answered as nobody's, and
    never left hanging, a stalled database read included."""
    person = await _person(db_session_factory)
    if case == "row not written":
        token = await _token(
            db_session_factory, person, RelayBinding("Agent A", uuid.uuid4(), grant="g-x")
        )
    else:
        token, _ = await _chat_session(db_session_factory, person, "thread-1", grant="g-x")
        if case in _LET_GO:
            async with db_session_factory() as db, db.begin():
                await db.execute(text(_LET_GO[case]))
    upstream = _Upstream()
    looked = asyncio.Event()
    wait_for_turn = identity_relay._await_turn

    async def observe[T](lookup: Callable[[], Awaitable[T]]) -> T:
        if case == "lookup stalls":
            looked.set()
        found = await lookup()
        looked.set()
        return found

    async def wait_with_observer(lookup, wait):
        return await wait_for_turn(lambda: observe(lookup), wait)

    monkeypatch.setattr(identity_relay, "_await_turn", wait_with_observer)
    async with _relay(
        db_session_factory,
        upstream,
        generate_signing_key(),
        sessions=_Stalled if case == "lookup stalls" else None,  # type: ignore[arg-type]
    ) as client:
        with stopped_clock() as clock:
            async with asyncio.TaskGroup() as tasks:
                listing = tasks.create_task(_post(client, token, _LIST))
                await clock.finish(looked.wait())
                await clock.advance(QUICK.timeout_s + 0.001)
                response = await clock.finish(listing)
    assert response.status_code == 503, "refused, so the provider connects again later"
    assert response.headers["retry-after"] == "5", "with a retry hint"
    assert upstream.requests == [], "never answered as nobody's"


async def test_sessions_with_no_turn_to_wait_for_are_relayed_at_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Only a turn session's handshake and tool listing to a signed server wait. A routine's
    or other headless credential, an idle session with no grant, a foreign sender's turn, a
    pending session's call or standing stream, and a bearer server, whose tools do not depend
    on who asks, are relayed at once and as before."""
    person = await _person(db_session_factory)
    headless = await _token(db_session_factory, person, RelayBinding("Agent A"))
    idle, _ = await _chat_session(db_session_factory, person, "thread-2", turn=False)
    foreign, _ = await _chat_session(
        db_session_factory, person, "thread-3", foreign=True, grant="g-f"
    )
    pending = await _token(
        db_session_factory, person, RelayBinding("Agent A", uuid.uuid4(), grant="g-p")
    )
    upstream, key = _Upstream(), generate_signing_key()
    batch = json.dumps([json.loads(_LIST), json.loads(_tool_call()), json.loads(_LIST)])
    with structlog.testing.capture_logs() as logs:
        async with _relay(db_session_factory, upstream, key, turn_wait=SLOW) as client:
            statuses = [
                (await _post(client, token, _LIST)).status_code
                for token in (headless, idle, foreign)
            ]
            statuses.append((await _post(client, pending, _tool_call())).status_code)
            statuses.append((await _post(client, pending, batch)).status_code)
            stream = await client.get(
                "/mcp-identity/tools", headers={"authorization": f"Bearer {pending}"}
            )
    assert statuses == [200, 200, 200, 200, 200], "relayed as before"
    relayed = [line for line in logs if line["event"] == "mcp_identity.request_relayed"]
    assert [line["method"] for line in relayed] == [
        *["tools/list"] * 3,
        "tools/call",
        "tools/list,tools/call",
        None,
    ], "each line names its method, a batch its distinct ones, a stream none"
    assert [line["tool"] for line in relayed] == [None, None, None, "send", "send", None], (
        "a batch names the tool it calls"
    )
    assert {line["held_ms"] for line in relayed} == {0}, "and that none was held"
    assert [line["http"] for line in relayed] == [*["POST"] * 5, "GET"], "and its verb"
    fields = {"event", "log_level", "server", "tenant_id", "tool", "agent_id", "status"}
    fields |= {"person", "auth", "http", "method", "held_ms"}
    assert all(set(line) == fields for line in relayed), "never a tool's input"
    many = [{"method": f"m{n}" + "x" * 60} for n in range(9)]
    assert identity_relay._methods(many) == ",".join(  # pyright: ignore[reportPrivateUsage]
        [*(f"m{n}" + "x" * 46 for n in range(4)), "+5"]
    ), "a long batch is clipped"
    oversized = b'{"jsonrpc":"2.0","id":18446744073709551616,"method":"tools/list"}'
    with structlog.testing.capture_logs() as oversized_logs:
        async with _relay(
            db_session_factory, _Upstream(), None, BEARER_SERVER, bearers=_BEARERS
        ) as client:
            assert (await _post(client, pending, oversized)).status_code == 200
    assert [
        line["method"] for line in oversized_logs if line["event"] == "mcp_identity.request_relayed"
    ] == ["tools/list"], "the oversized integer keeps the logged listing method"
    assert stream.status_code == 200, "a standing stream lists nothing and is not held"
    assert all("sub" not in _identity(r, key) for r in upstream.requests), "and names nobody"
    bearer = _Upstream()
    with structlog.testing.capture_logs() as bearer_logs:
        async with _relay(
            db_session_factory, bearer, None, BEARER_SERVER, bearers=_BEARERS, turn_wait=SLOW
        ) as client:
            assert (await _post(client, pending, _LIST)).status_code == 200, "a bearer server too"
    assert not [
        line for line in logs + bearer_logs if line["event"] == "mcp_identity.turn_awaited"
    ], "none of them waited for a turn"


async def test_a_closed_room_logs_lists_and_calls_without_their_contents(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.audience_facts import RoomFacts
    from daimon.core.stores.audience_facts import StoredRoom, publish_facts
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value

    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-closed", grant="closed")
    now = dt.datetime.now(dt.UTC)
    async with db_session_factory() as db, db.begin():
        await set_feature_value(
            db, tenant_id=person.tenant_id, target=FeatureTarget("workspace"),
            key="audience_hold", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await publish_facts(
            db, tenant_id=person.tenant_id, now=now, fresh_until=now + dt.timedelta(hours=1),
            rooms={"chan-1": StoredRoom(RoomFacts(True, False))},
        )  # fmt: skip
    upstream = _Upstream()
    with structlog.testing.capture_logs() as logs:
        async with _relay(db_session_factory, upstream, generate_signing_key()) as client:
            listed = await _post(client, token, _LIST)
            called = await _post(client, token, _tool_call())
    assert listed.json()["result"]["tools"] == []
    assert called.json()["result"]["isError"] is True
    assert upstream.requests == []
    closed = [entry for entry in logs if entry["event"] == "mcp_identity.room_closed"]
    assert [(entry["server"], entry["tool"], entry["reason"]) for entry in closed] == [
        ("tools", None, "outside_readers"),
        ("tools", "send", "outside_readers"),
    ]
    assert "hi" not in json.dumps(closed)


_NOT_ONLY_LISTING = {
    "method is a list": {"jsonrpc": "2.0", "id": 1, "method": []},
    "method is an object": {"jsonrpc": "2.0", "id": 1, "method": {"tools/list": 1}},
    "list beside a call": [
        json.loads(_LIST),
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "send"}},
    ],
    "list beside a bad method": [json.loads(_LIST), {"jsonrpc": "2.0", "method": [1]}],
}


@pytest.mark.parametrize("case", _NOT_ONLY_LISTING)
async def test_a_body_that_is_not_only_a_listing_is_relayed_at_once(
    db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    """A pending session's body with a method that is not a string, or a batch mixing a
    listing with anything else, waits for no turn and is relayed as on main, never a crash."""
    message = _NOT_ONLY_LISTING[case]
    assert not identity_relay._is_poll_message(message, "send"), "nor is it a watch poll"
    person = await _person(db_session_factory)
    pending = await _token(
        db_session_factory, person, RelayBinding("Agent A", uuid.uuid4(), grant="g-p")
    )
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key, turn_wait=SLOW) as client:
        with structlog.testing.capture_logs() as logs:
            response = await _post(client, pending, json.dumps(message))
    assert response.status_code == 200, "relayed as before"
    assert "sub" not in _identity(upstream.requests[0], key), "as nobody's, as before"
    assert not [line for line in logs if line["event"] == "mcp_identity.turn_awaited"], (
        "without waiting for a turn"
    )


async def test_a_late_call_never_takes_the_next_turns_claims(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Turn A lets its session's grant go, and the person's next turn B takes it. A call the
    session sent in between is relayed at once as nobody's, as before: held, it would be
    signed with B's message, room and wake."""
    person = await _person(committing_sessionmaker)
    token, _ = await _chat_session(
        committing_sessionmaker, person, "thread-1", grant="g-1", message="msg-a"
    )
    async with committing_sessionmaker() as db, db.begin():
        await db.execute(text("UPDATE turn_origins SET chat_session_id = NULL"))
    received = asyncio.Event()

    class Upstream(_Upstream):
        def handle(self, request: httpx.Request) -> httpx.Response:
            response = super().handle(request)
            received.set()
            return response

    upstream, key = Upstream(), generate_signing_key()
    async with _relay(committing_sessionmaker, upstream, key, turn_wait=SLOW) as client:
        late = asyncio.create_task(_post(client, token, _tool_call()))
        await asyncio.wait_for(received.wait(), 1)
        async with committing_sessionmaker() as db, db.begin():
            await _start_turn(db, person, "thread-1", grant="g-1", message="msg-b")
        response = await late
        await _post(client, token, _tool_call())  # B's own call
    assert response.status_code == 200, "relayed, not held"
    late_claims, b_claims = (_identity(r, key) for r in upstream.requests)
    assert upstream.requests[0].content == (
        b'{"jsonrpc": "2.0", "id": 1, "method": "tools/call", '
        b'"params": {"name": "send", "arguments": {"text": "hi"}}}'
    ), "a delayed call forwards its original body"
    assert not {"sub", "msg"} & set(late_claims), "the late call names nobody, never turn B"
    assert b_claims["msg"] == "msg-b", "turn B's own call is B's"


async def test_only_a_relay_credential_from_an_allowed_workspace_is_relayed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    own = await _token(db_session_factory, person, None)
    other_workspace = SERVER.model_copy(update={"workspaces": frozenset({"discord:guild-2"})})
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, generate_signing_key()) as client:
        chat = await _call(client, own)
        too_big = await client.post(
            "/mcp-identity/tools",
            content=b"x" * (MAX_BODY_BYTES + 1),
            headers={"authorization": f"Bearer {token}"},
        )
    async with _relay(
        db_session_factory, upstream, generate_signing_key(), other_workspace
    ) as client:
        refused = await _call(client, token)
    assert chat.status_code == 403, "Daimon's own chat credential is not a relay credential"
    assert too_big.status_code == 413, "an oversized body is refused"
    assert refused.status_code == 403, "a server limited to other workspaces is refused"
    assert upstream.requests == [], "nothing was forwarded"


async def test_unknown_server_and_bad_credentials_never_reach_a_server(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, generate_signing_key()) as client:
        unknown = await client.post(
            "/mcp-identity/other", headers={"authorization": f"Bearer {token}"}
        )
        missing = await client.post("/mcp-identity/tools")
        forged = await client.post(
            "/mcp-identity/tools", headers={"authorization": "Bearer not-a-token"}
        )
    assert unknown.status_code == 404, "only configured servers are relayed"
    assert (missing.status_code, forged.status_code) == (401, 401), "a credential is required"
    assert [
        (
            answer.status_code,
            tuple((name.lower(), value) for name, value in answer.headers.raw),
            tuple(answer.iter_bytes()),
        )
        for answer in (unknown, missing, forged)
    ] == [
        (404, ((b"content-length", b"0"),), ()),
        (401, ((b"content-length", b"0"),), ()),
        (401, ((b"content-length", b"0"),), ()),
    ], "each relay refusal returns its exact answer"
    assert upstream.requests == [], "nothing was forwarded"


async def test_a_content_free_credential_is_no_credential_here(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The mail-deciding step's mark makes a session's relay credential as good as a forged
    one: nothing is forwarded, and an unknown server's refusal names no tenant."""
    reported: list[OpsEvent] = []
    monkeypatch.setattr(
        identity_relay, "report_ops_event", lambda sm, event, *, logged: reported.append(event)
    )
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, generate_signing_key()) as client:

        async def ping(bearer: str, server: str = "tools") -> httpx.Response:
            return await client.post(
                f"/mcp-identity/{server}",
                json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
                headers={"authorization": f"Bearer {bearer}"},
            )

        bearers = (marked_twin(token, SECRET), "not-a-token", token)
        marked, invalid = await ping(bearers[0]), await ping(bearers[1])
        assert upstream.requests == [], "no refused request is forwarded"
        unmarked = await ping(token)
        unknown = [await ping(bearer, "other") for bearer in bearers]
    assert exact_answer(marked) == exact_answer(invalid) == (401, [(b"content-length", b"0")], b"")
    assert (unmarked.status_code, len(upstream.requests)) == (200, 1)
    assert [answer.status_code for answer in unknown] == [404, 404, 404]
    assert [event.tenant_id for event in reported] == [None, None, person.tenant_id]


async def test_unreachable_server_is_a_bad_gateway_and_a_full_pool_a_retry(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    async with _relay(db_session_factory, _Upstream(down=True), generate_signing_key()) as client:
        down = await _call(client, token)
    async with _relay(db_session_factory, _Upstream(busy=True), generate_signing_key()) as client:
        busy = await _call(client, token)
    assert down.status_code == 502, "a server that cannot be reached is a 502"
    assert busy.status_code == 503, "every connection to the server is in use"
    assert busy.headers["retry-after"] == "5", "the caller is told when to retry"
    assert [
        (
            answer.status_code,
            tuple((name.lower(), value) for name, value in answer.headers.raw),
            tuple(answer.iter_bytes()),
        )
        for answer in (down, busy)
    ] == [
        (502, ((b"content-length", b"0"),), ()),
        (503, ((b"retry-after", b"5"), (b"content-length", b"0")), ()),
    ], "failed and timed-out upstream calls return their exact answers"


async def test_each_relay_failure_is_an_issue_with_its_own_reason(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Busy, unconfigured and an upstream 503 differ; a valid credential to an unknown
    server is still its tenant's issue."""
    reported: list[OpsEvent] = []
    monkeypatch.setattr(
        identity_relay, "report_ops_event", lambda sm, event, *, logged: reported.append(event)
    )
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    key = generate_signing_key()
    async with _relay(db_session_factory, _Upstream(busy=True), key) as client:
        await _call(client, token)
        await client.post("/mcp-identity/other", headers={"authorization": f"Bearer {token}"})
    async with _relay(db_session_factory, _Upstream(), None, BEARER_SERVER) as client:
        await _post(client, token, _tool_call())
    async with _relay(db_session_factory, _Upstream(status=503), key) as client:
        upstream_error = await _call(client, token)
    assert (
        upstream_error.status_code,
        tuple((name.lower(), value) for name, value in upstream_error.headers.raw),
        tuple(upstream_error.iter_bytes()),
    ) == (
        503,
        ((b"content-type", b"application/json"), (b"mcp-session-id", b"up-1")),
        (b'{"jsonrpc":"2.0","id":1,"result":{}}',),
    ), "the upstream error is returned unchanged"
    assert [(e.code, e.tenant_id, e.reason, e.subject_key) for e in reported] == [
        ("bridge.relay_failed", person.tenant_id, "relay_busy", "tools"),
        ("bridge.relay_refused", person.tenant_id, "404", None),
        ("bridge.relay_failed", person.tenant_id, "relay_unconfigured", "tools"),
        ("bridge.relay_failed", person.tenant_id, "503", "tools"),
    ]


async def test_relay_log_identifies_calls_without_accepting_untrusted_log_text(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    routine_id = await _routine(db_session_factory, person)
    routine_token = await _token(
        db_session_factory,
        person,
        RelayBinding("Agent A", routine_id=routine_id, owner="user-1"),
    )
    strange = "x" * 63 + "\nforged=1" + "y" * 100

    def call(name: object) -> str:
        return json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name}}
        )

    with structlog.testing.capture_logs() as logs:
        async with _relay(
            db_session_factory, _Upstream(), None, BEARER_SERVER, bearers=_BEARERS
        ) as client:
            assert (await _post(client, token, _tool_call())).status_code == 200
            assert (await _post(client, routine_token, _tool_call())).status_code == 200
            assert (await _post(client, token, _LIST)).status_code == 200
            assert (await _post(client, token, call(strange))).status_code == 200
            assert (await _post(client, token, call(42))).status_code == 200
        async with _relay(
            db_session_factory, _Upstream(status=503), None, BEARER_SERVER, bearers=_BEARERS
        ) as client:
            assert (await _post(client, token, _tool_call())).status_code == 503

    relayed = [line for line in logs if line["event"] == "mcp_identity.request_relayed"]
    failed = [line for line in logs if line["event"] == "mcp_identity.relay_failed"]
    assert [line["tool"] for line in relayed] == ["send", "send", None, "x" * 63 + "?", None]
    assert [line["agent_id"] for line in relayed] == [str(person.agent_id)] * 5
    assert relayed[1]["routine_id"] == str(routine_id)
    assert all("routine_id" not in line for i, line in enumerate(relayed) if i != 1)
    assert [(line["tool"], line["agent_id"]) for line in failed] == [("send", str(person.agent_id))]


BEARER_KEY = "bearer-key-1"
BEARER_SERVER = SignedIdentityServer(
    name="tools",
    url="https://tools.example.com/mcp",
    auth="bearer",
    workspaces=frozenset({"discord:guild-1"}),
    agents=("Agent A", "Helper"),
    requester_meta=True,
)
_BEARERS = {"tools": SecretStr(BEARER_KEY)}


def _tool_call(**meta: object) -> str:
    params: dict[str, object] = {"name": "send", "arguments": {"text": "hi"}}
    if meta:
        params["_meta"] = meta
    return json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params})


async def _post(client: httpx.AsyncClient, token: str, body: str | bytes) -> httpx.Response:
    return await client.post(
        "/mcp-identity/tools",
        content=body,
        headers={"authorization": f"Bearer {token}", "content-type": "application/json"},
    )


def _sent_meta(request: httpx.Request) -> dict[str, object]:
    return json.loads(request.content)["params"]["_meta"]


async def test_bearer_person_turn_is_stamped_and_the_key_replaces_the_credential(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        response = await _post(client, token, _tool_call())
    assert response.status_code == 200, "the server's answer passes back"
    (sent,) = upstream.requests
    assert sent.headers["authorization"] == f"Bearer {BEARER_KEY}", "the configured key is sent"
    assert token not in json.dumps(dict(sent.headers)), "the inbound credential stays here"
    assert _sent_meta(sent) == {
        "requester_platform_user_id": "user-1",
        "requester_conversation": {
            "place_type": "thread",
            "channel_id": "thread-1",
            "parent_channel_id": "chan-1",
        },
        "requester_kind": "person",
    }, "the live turn's asker and place are stamped"


WAKE_SERVER = BEARER_SERVER.model_copy(update={"wake_tools": frozenset({"send"})})


@pytest.fixture
def callbacks_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    monkeypatch.setenv("DAIMON_WATCHES__CALLBACK_BASE_URL", "https://hooks.example.com")


async def _wake_watches(factory: async_sessionmaker[AsyncSession]) -> list[tuple[str, object]]:
    async with factory() as db:
        rows = await db.execute(
            text("SELECT thread_id, expires_at FROM watches WHERE source = 'callback'")
        )
        return [(str(thread), expires_at) for thread, expires_at in rows]


async def _wake_urls(
    factory: async_sessionmaker[AsyncSession], token: str, *bodies: str
) -> list[object]:
    upstream = _Upstream()
    async with _relay(factory, upstream, None, WAKE_SERVER, bearers=_BEARERS) as client:
        for body in bodies:
            response = await _post(client, token, body)
            assert response.status_code == 200, "the call runs, with or without a link"
    return [_sent_meta(sent).get("wake_url") for sent in upstream.requests]


async def test_wake_tool_calls_get_their_own_links_to_one_watch_per_conversation(
    db_session_factory: async_sessionmaker[AsyncSession], callbacks_on: None
) -> None:
    """Each job gets a link that still works when the next one starts; they share one watch,
    which lasts a day after the latest call."""
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1", channel="chan-1")
    other = json.dumps(
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "read"}}
    )
    before = dt.datetime.now(dt.UTC)
    first, second, third = await _wake_urls(
        db_session_factory,
        token,
        _tool_call(wake_url="https://forged.example"),
        _tool_call(),
        other,
    )
    assert str(first).startswith("https://hooks.example.com/callbacks/watches/"), (
        "a person's wake tool call carries Daimon's link, not the caller's"
    )
    assert isinstance(second, str) and second != first, "the next job gets its own link"
    assert second.rsplit("/", 2)[1] == str(first).rsplit("/", 2)[1], "to the same watch"
    assert third is None, "another tool gets no link"
    ((thread, expires_at),) = await _wake_watches(db_session_factory)
    assert thread == "thread-1", "one callback watch, bound to the asking thread"
    assert isinstance(expires_at, dt.datetime)
    assert abs(expires_at - (before + dt.timedelta(days=1))) < dt.timedelta(minutes=1), (
        "the watch lasts a day"
    )


async def test_a_wake_watch_follows_the_conversation_to_its_newest_session(
    db_session_factory: async_sessionmaker[AsyncSession], callbacks_on: None
) -> None:
    """A relay-scoped thread gets a fresh session every turn: the link made in one turn
    must still reach the thread after the person talks again."""
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1", channel="chan-1")
    await _wake_urls(db_session_factory, token, _tool_call())
    async with db_session_factory() as db, db.begin():
        await create_thread_session(
            db, tenant_id=person.tenant_id, platform="discord", thread_id="thread-1",
            account_id=person.account_id, ma_session_id="sess_next", ma_agent_id="agent_a",
            channel_id="chan-1", created_at=dt.datetime.now(dt.UTC) + dt.timedelta(seconds=1),
        )  # fmt: skip
    async with db_session_factory() as db:
        bound = (await db.execute(text("SELECT session_id FROM watches"))).scalars().all()
    assert bound == ["sess_next"], "the wake watch moved to the thread's newest session"


async def test_a_wake_link_made_in_a_dm_wakes_that_dm(
    db_session_factory: async_sessionmaker[AsyncSession], callbacks_on: None
) -> None:
    """A DM's jobs get links too: each post runs a fresh private turn in the owner's DM,
    so the watch holds no session, and a later job's link shares its one watch."""
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "dm:scope-1", channel="chan-1")
    first, second = await _wake_urls(db_session_factory, token, _tool_call(), _tool_call())
    assert isinstance(first, str) and isinstance(second, str), "a DM's job gets a wake link"
    assert first.rsplit("/", 2)[1] == second.rsplit("/", 2)[1], "both jobs share one watch"
    async with db_session_factory() as db:
        rows = (await db.execute(text("SELECT delivery, session_id FROM watches"))).all()
    assert [tuple(row) for row in rows] == [("dm", None)], "it reports in the owner's DM"


@pytest.mark.parametrize("case", ["unattended", "owner limit", "helper"])
async def test_a_wake_tool_call_that_cannot_have_a_link_still_runs_without_one(
    db_session_factory: async_sessionmaker[AsyncSession], callbacks_on: None, case: str
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(
        db_session_factory, person, "thread-1", channel="chan-1", human=case != "unattended"
    )
    if case == "owner limit":
        await _fill_owner_watches(db_session_factory, person)
    if case == "helper":
        async with db_session_factory() as db, db.begin():
            await db.execute(text("UPDATE turn_origins SET helper_of = id"))
    (wake_url,) = await _wake_urls(db_session_factory, token, _tool_call())
    assert wake_url is None, f"{case}: no link"
    made = len(await _wake_watches(db_session_factory))
    assert made == (25 if case == "owner limit" else 0), f"{case}: no wake watch is made"


async def _fill_owner_watches(factory: async_sessionmaker[AsyncSession], person: _Person) -> None:
    """The owner already holds the most live watches one person may."""
    binding = ContinuationRequest(
        tenant_id=person.tenant_id, platform="discord", parent_channel_id="chan-1",
        thread_id="thread-1", requester_account_id=person.account_id,
        requester_external_user_id="user-1", target_ma_agent_id="agent_a",
        target_name="Helper", requested_work=None, reason="watch_fired",
        idempotency_key=uuid.uuid4(),
    )  # fmt: skip
    async with factory() as db, db.begin():
        for _ in range(25):
            await watches.register_callback_watch(
                db, binding, instructions="Report.", lifetime=dt.timedelta(days=1),
                now=dt.datetime.now(dt.UTC),
            )  # fmt: skip


async def test_a_wake_link_is_made_without_the_approval_card(
    db_session_factory: async_sessionmaker[AsyncSession],
    callbacks_on: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deliberate: `create_watch` needs the owner's card, a wake link does not. The person's
    own call started the job, the link goes only to the server they called and never to a
    channel, and it can only wake their conversation to report."""

    async def no_card(*args: object, **kwargs: object) -> None:
        raise AssertionError("a wake link never asks for the approval card")

    monkeypatch.setattr(_session_gate, "session_card_gap", no_card)
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1", channel="chan-1")
    (wake_url,) = await _wake_urls(db_session_factory, token, _tool_call())
    assert wake_url is not None, "the link is made with no card"


async def test_forged_requester_fields_are_replaced_on_a_person_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    forged = _tool_call(
        requester_platform_user_id="666",
        requester_conversation={"place_type": "dm", "channel_id": "evil"},
        requester_kind="routine",
        wake_url="https://evil.example.com",
    )
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token, forged)
    meta = _sent_meta(upstream.requests[0])
    assert meta["requester_platform_user_id"] == "user-1", "a forged asker is overwritten"
    assert meta["requester_conversation"] != {"place_type": "dm", "channel_id": "evil"}, (
        "a forged place is overwritten"
    )
    assert meta["requester_kind"] == "person", "a forged kind is overwritten"
    assert upstream.requests[0].content == (
        b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"send",'
        b'"arguments":{"text":"hi"},"_meta":{"requester_platform_user_id":"user-1",'
        b'"requester_kind":"person","requester_conversation":{"place_type":"thread",'
        b'"channel_id":"thread-1","parent_channel_id":"chan-1"}}}}'
    ), "forged requester fields and authority are replaced byte for byte"


async def test_forged_requester_fields_are_stripped_when_no_person_is_live(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    routine = await _token(db_session_factory, person, RelayBinding("Agent A"))
    idle, _ = await _chat_session(db_session_factory, person, "thread-2", turn=False)
    foreign, _ = await _chat_session(db_session_factory, person, "thread-3", foreign=True)
    upstream = _Upstream()
    forged = _tool_call(requester_platform_user_id="666", requester_conversation={"x": "y"})
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        for token in (routine, idle, foreign):
            await _post(client, token, forged)
    assert len(upstream.requests) == 3, "the calls still go through, as the key owner's"
    for case, request in zip(("routine", "idle", "foreign"), upstream.requests, strict=True):
        assert _sent_meta(request) == {}, f"a {case} call carries no requester, forged or not"
    assert upstream.requests[2].content == (
        b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"send",'
        b'"arguments":{"text":"hi"},"_meta":{}}}'
    ), "a foreign turn forwards exactly the empty requester stamp"


async def _routine(
    factory: async_sessionmaker[AsyncSession], person: _Person, **fields: object
) -> uuid.UUID:
    async with factory() as db, db.begin():
        row = await create_routine(
            db,
            tenant_id=person.tenant_id,
            created_by_user_id=fields.pop("owner", "user-1"),  # type: ignore[arg-type]
            agent_id=fields.pop("agent_id", "agent_a"),  # type: ignore[arg-type]
            agent_name="Agent A",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="go",
            **fields,  # type: ignore[arg-type]
        )
    return row.id


@pytest.mark.parametrize(
    ("fields", "conversation"),
    [
        (
            {"destination_kind": "channel", "destination_id": "chan-9"},
            {"place_type": "channel", "channel_id": "chan-9", "parent_channel_id": None},
        ),
        (
            {"destination_kind": "thread", "destination_id": "thr-9", "channel_id": "chan-9"},
            {"place_type": "thread", "channel_id": "thr-9", "parent_channel_id": "chan-9"},
        ),
        (
            {"destination_kind": "dm", "owner": "1234"},
            {"place_type": "dm", "channel_id": None, "parent_channel_id": None},
        ),
        ({}, None),
    ],
)
async def test_routine_run_is_stamped_with_its_owner_delivery_place_and_kind(
    db_session_factory: async_sessionmaker[AsyncSession],
    fields: dict[str, object],
    conversation: dict[str, object] | None,
) -> None:
    person = await _person(db_session_factory)
    routine_id = await _routine(db_session_factory, person, **fields)
    owner = str(fields.get("owner", "user-1"))
    token = await _token(
        db_session_factory, person, RelayBinding("Agent A", routine_id=routine_id, owner=owner)
    )
    upstream = _Upstream()
    forged = _tool_call(
        requester_platform_user_id="666",
        requester_conversation={"place_type": "dm", "channel_id": "evil"},
        requester_kind="person",
    )
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token, forged)
    expected: dict[str, object] = {
        "requester_platform_user_id": owner,
        "requester_kind": "routine",
    }
    if conversation is not None:
        expected["requester_conversation"] = conversation
    assert _sent_meta(upstream.requests[0]) == expected, "the owner, not a forged asker"


async def test_a_routine_credential_that_names_no_live_routine_stamps_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    async with db_session_factory() as db, db.begin():
        other = _Person(
            (await make_tenant(db, platform="discord", workspace_id="guild-2")).id,
            person.account_id,
            person.agent_id,
        )
    cases = {
        "deleted": uuid.uuid4(),
        "another tenant's": await _routine(
            db_session_factory, other, destination_kind="channel", destination_id="c"
        ),
        "another agent's": await _routine(db_session_factory, person, agent_id="agent_b"),
        "ownerless": await _routine(db_session_factory, person, owner=None),
        "handed to someone else": await _routine(db_session_factory, person, owner="user-2"),
    }
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        for routine_id in cases.values():
            token = await _token(
                db_session_factory,
                person,
                RelayBinding("Agent A", routine_id=routine_id, owner="user-1"),
            )
            await _post(
                client,
                token,
                _tool_call(requester_platform_user_id="666", requester_kind="routine"),
            )
    assert [_sent_meta(r) for r in upstream.requests] == [{}] * len(cases), (
        "a routine that is gone, foreign, another agent's or ownerless names nobody"
    )


async def test_an_ownership_change_after_the_run_started_credits_nobody(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    routine_id = await _routine(db_session_factory, person)
    token = await _token(
        db_session_factory,
        person,
        RelayBinding("Agent A", routine_id=routine_id, owner="user-1"),
    )
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token, _tool_call())
        async with db_session_factory() as db, db.begin():
            await db.execute(
                text("UPDATE routines SET created_by_user_id = 'user-2' WHERE id = :id"),
                {"id": routine_id},
            )
        await _post(client, token, _tool_call())
    first, second = (_sent_meta(r) for r in upstream.requests)
    assert first["requester_platform_user_id"] == "user-1", "the owner the run started for"
    assert second == {}, "the new owner is not credited with the old run's calls"


@pytest.mark.parametrize("human", [None, False])
@pytest.mark.parametrize("dm", [False, True])
async def test_an_unattended_turn_is_stamped_as_a_routine_not_a_person(
    db_session_factory: async_sessionmaker[AsyncSession], human: bool | None, dm: bool
) -> None:
    """A wake (watch, timer, continuation) or a DM routine has an origin that no
    person started: it names the person it acts for, with kind "routine"."""
    person = await _person(db_session_factory)
    thread = "dm:scope-1" if dm else "thread-1"
    token, _ = await _chat_session(db_session_factory, person, thread, human=human, dm=dm)
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token, _tool_call(requester_kind="person"))
    meta = _sent_meta(upstream.requests[0])
    assert meta["requester_kind"] == "routine", "only a person's own message is kind person"
    assert meta["requester_platform_user_id"] == "user-1"
    assert meta["requester_conversation"] == (
        {"place_type": "dm", "channel_id": None, "parent_channel_id": None}
        if dm
        else {"place_type": "thread", "channel_id": "thread-1", "parent_channel_id": "chan-1"}
    )


async def test_a_dm_routines_credential_stamps_its_owner_as_today_and_nobody_once_its_turn_ends(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The routine a DM fire binds beside its session never names a requester by itself:
    with its turn gone the call stamps nothing, as a session's call does today."""
    person = await _owner(db_session_factory)
    _, combined, today = await _dm_fire(db_session_factory, person)
    body = _tool_call(requester_platform_user_id="666", requester_kind="person")
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        for token in (combined, today):
            await _post(client, token, body)
        async with db_session_factory() as db, db.begin():
            await db.execute(text("DELETE FROM turn_origins"))
        for token in (combined, today):
            await _post(client, token, body)
    live, live_today, ended, ended_today = (_sent_meta(r) for r in upstream.requests)
    assert (
        live
        == live_today
        == {
            "requester_platform_user_id": OWNER,
            "requester_conversation": {
                "place_type": "dm",
                "channel_id": None,
                "parent_channel_id": None,
            },
            "requester_kind": "routine",
        }
    ), "the owner, in the DM not yet opened, as a routine: unchanged"
    assert ended == ended_today == {}, "no turn, no requester, whatever the routine"


async def test_two_live_turns_and_a_replaced_session_stamp_no_requester(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, mapping_id = await _chat_session(db_session_factory, person, "thread-1")
    await _chat_session(db_session_factory, person, "thread-1")  # a second turn in the thread
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token, _tool_call(requester_platform_user_id="666"))
        async with db_session_factory() as db, db.begin():
            await mark_dead(db, id=mapping_id)
        await _post(client, token, _tool_call(requester_platform_user_id="666"))
    assert [_sent_meta(r) for r in upstream.requests] == [{}, {}], (
        "ambiguous or stale turns name nobody"
    )


async def test_concurrent_turns_by_two_people_in_one_thread_each_name_their_asker(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Each call is stamped from the turn that holds its session's grant: a queued
    turn of the same person beside it does not make the call anonymous."""
    first = await _person(db_session_factory)
    second = await _colleague(db_session_factory, first)
    token_1, _ = await _chat_session(
        db_session_factory, first, "thread-1", grant="grant-1", message="msg-1"
    )
    token_2, _ = await _chat_session(
        db_session_factory, second, "thread-1", grant="grant-2", message="msg-2"
    )
    await _chat_session(db_session_factory, first, "thread-1", message="msg-queued")
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token_2, _tool_call(requester_platform_user_id="user-1"))
        await _post(client, token_1, _tool_call(requester_platform_user_id="user-2"))
    stamped = [_sent_meta(r).get("requester_platform_user_id") for r in upstream.requests]
    assert stamped == ["user-2", "user-1"], "each call names the person whose turn made it"
    signer, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, signer, key) as client:
        await _call(client, token_1)
    assert _identity(signer.requests[0], key)["msg"] == "msg-1", "the running turn, not the queued"


async def test_the_turn_holding_the_grant_is_named_until_it_lets_go(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A session row replaced under a running turn still names that turn; once the
    turn releases the grant, nobody is named, and a grant never names another account."""
    person = await _person(db_session_factory)
    token, mapping_id = await _chat_session(db_session_factory, person, "thread-1", grant="g-1")
    other = await _colleague(db_session_factory, person)
    # A credential of another account naming the first person's grant.
    borrowed = await _token(
        db_session_factory, other, RelayBinding("Agent A", mapping_id, grant="g-1")
    )
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        async with db_session_factory() as db, db.begin():
            await mark_dead(db, id=mapping_id)
        await _post(client, token, _tool_call())
        await _post(client, borrowed, _tool_call())
        async with db_session_factory() as db, db.begin():
            origin_id = (
                await db.execute(text("SELECT id FROM turn_origins WHERE chat_session_id = 'g-1'"))
            ).scalar_one()
            await bind_origin_session(db, origin_id=origin_id, chat_session_id=None)
        await _post(client, token, _tool_call(requester_platform_user_id="user-1"))
    held, borrowed_meta, released = (_sent_meta(r) for r in upstream.requests)
    assert held["requester_platform_user_id"] == "user-1", "the turn holding the grant is named"
    assert borrowed_meta == {}, "a grant names only its own account's turn"
    assert released == {}, "a released grant names nobody, and a forged field is dropped"


async def test_a_platform_the_server_does_not_understand_is_never_stamped(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value

    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db, platform="slack", workspace_id="T1")
        for key in ("audience_hold", "spaces"):
            await set_feature_value(
                db, tenant_id=tenant.id, target=FeatureTarget("workspace"),
                key=key, value="on", set_by=None, surface="cli",
            )  # fmt: skip
        principal = await make_platform_principal(
            db, platform="slack", external_id="U1", tenant=tenant
        )
    person = _Person(
        tenant.id,
        principal.account_id,
        derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_a"),
    )
    mapping_id = uuid.uuid4()
    now = dt.datetime.now(dt.UTC)
    async with db_session_factory() as db, db.begin():
        await create_thread_session(
            db, id=mapping_id, tenant_id=tenant.id, platform="slack", thread_id="t1",
            account_id=person.account_id, ma_session_id="sess_t1", ma_agent_id="agent_a",
        )  # fmt: skip
        await create_origin(
            db, tenant_id=tenant.id, account_id=person.account_id, platform="slack",
            parent_channel_id="C1", thread_id="t1", responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, platform_channel_id="C1", platform_message_id="m1",
        )  # fmt: skip
    token = await _token(db_session_factory, person, RelayBinding("Agent A", mapping_id))
    server = BEARER_SERVER.model_copy(update={"workspaces": frozenset({"slack:T1"})})
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, None, server, bearers=_BEARERS) as client:
        await _post(client, token, _tool_call(requester_platform_user_id="666"))
    assert _sent_meta(upstream.requests[0]) == {}, "only platforms the field is defined for"


async def test_batches_and_other_methods_follow_the_same_rule(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    ping = {"jsonrpc": "2.0", "id": 2, "method": "ping"}
    batch = json.dumps([json.loads(_tool_call(requester_platform_user_id="666")), ping])
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token, batch)
        get = await client.get("/mcp-identity/tools", headers={"authorization": f"Bearer {token}"})
        deleted = await client.delete(
            "/mcp-identity/tools", headers={"authorization": f"Bearer {token}"}
        )
    sent = json.loads(upstream.requests[0].content)
    assert sent[0]["params"]["_meta"]["requester_platform_user_id"] == "user-1", "batch call"
    assert sent[1] == ping, "a non-call is untouched"
    assert (get.status_code, deleted.status_code) == (200, 200), "GET and DELETE pass through"
    assert [r.method for r in upstream.requests] == ["POST", "GET", "DELETE"]
    assert all(r.headers["authorization"] == f"Bearer {BEARER_KEY}" for r in upstream.requests), (
        "every method is sent with the key"
    )
    assert upstream.requests[1].content == b"", "a GET body is not rewritten"
    assert upstream.requests[2].content == b"", "a DELETE body is not forwarded"
    assert [(r.method, str(r.url)) for r in upstream.requests] == [
        ("POST", "https://tools.example.com/mcp"),
        ("GET", "https://tools.example.com/mcp"),
        ("DELETE", "https://tools.example.com/mcp"),
    ], "each method reaches the same configured URL"


_PARSER_BODIES = {
    "whitespace": b' { "jsonrpc" : "2.0", "method" : "ping" } ',
    "batch": b"[{"
    + b'"jsonrpc":"2.0","id":1,"method":"ping"},{"jsonrpc":"2.0","id":2,"method":"tools/list"}]',
    "duplicate keys": b'{"method":"ping","method":"tools/list"}',
    "bad utf8": b"\xff\xfe",
    "large integer": b'{"id":' + b"9" * 5000 + b"}",
    "overflow": b'{"jsonrpc":"2.0","id":1e400,"method":"ping"}',
}


_PARSER_WIRE = {
    record["case"]: record
    for record in (
        json.loads(line)
        for line in Path(__file__)
        .with_name("identity_relay_parser_wire.jsonl")
        .read_text()
        .splitlines()
    )
}


@pytest.mark.parametrize("auth", ["signed", "bearer"])
@pytest.mark.parametrize("stamped", [True, False])
@pytest.mark.parametrize("body_name", list(_PARSER_BODIES))
async def test_parser_input_forwarded_bytes_or_refusal(
    db_session_factory: async_sessionmaker[AsyncSession],
    auth: str,
    stamped: bool,
    body_name: str,
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    configured = SERVER if auth == "signed" else BEARER_SERVER
    configured = configured.model_copy(update={"requester_meta": stamped})
    key = Ed25519PrivateKey.from_private_bytes(b"\x01" * 32) if auth == "signed" else None
    async with _relay(db_session_factory, upstream, key, configured, bearers=_BEARERS) as client:
        response = await _post(client, token, _PARSER_BODIES[body_name])
    case = f"{auth}:{stamped}:{body_name}"
    recorded = _PARSER_WIRE[case]
    assert response.status_code == recorded["status"], case
    assert [request.content for request in upstream.requests] == (
        [] if recorded["body"] is None else [recorded["body"].encode("latin1")]
    ), f"{case}: forwarded body bytes or refusal changed"


async def test_forged_requester_fields_on_any_method_are_stripped(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    forged = {"requester_platform_user_id": "666", "requester_kind": "person", "keep": "me"}
    messages = [
        {"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": {"_meta": forged}},
        {"jsonrpc": "2.0", "id": 2, "method": "prompts/get", "params": {"_meta": dict(forged)}},
    ]
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        await _post(client, token, json.dumps(messages))
        deleted = await client.request(
            "DELETE",
            "/mcp-identity/tools",
            content=_tool_call(requester_platform_user_id="666"),
            headers={"authorization": f"Bearer {token}"},
        )
    sent = json.loads(upstream.requests[0].content)
    assert [m["params"]["_meta"] for m in sent] == [{"keep": "me"}] * 2, "only the forged keys go"
    assert deleted.status_code == 200
    assert upstream.requests[1].content == b"", "a DELETE carries no body upstream"


async def test_a_body_that_cannot_be_re_encoded_is_a_bad_request(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    surrogate = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"\\ud800"}}'
    deep = b"[" * 50_000 + b"]" * 50_000
    unreadable = (surrogate, deep)
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        statuses = [(await _post(client, token, body)).status_code for body in unreadable]
    assert statuses == [400] * 2, "a lone surrogate or runaway nesting is no 500"
    assert upstream.requests == [], "nothing was forwarded"
    # A server that is not stamped never needed the body read: it is forwarded as it came.
    plain = BEARER_SERVER.model_copy(update={"requester_meta": False})
    with structlog.testing.capture_logs() as logs:
        async with _relay(db_session_factory, upstream, None, plain, bearers=_BEARERS) as client:
            statuses = [(await _post(client, token, body)).status_code for body in (deep,)]
    assert statuses == [200], "relayed, not a 500"
    assert [request.content for request in upstream.requests] == [deep], "untouched"
    relayed = [line for line in logs if line["event"] == "mcp_identity.request_relayed"]
    assert [line["method"] for line in relayed] == [None], "and logged with no method"


@pytest.mark.parametrize(
    "body",
    [
        b"not json",
        b"[]",
        b'{"method":"tools/call","params":{"_meta":{"requester_platform_user_id":"1",'
        b'"requester_platform_user_id":"2"}}}',
        b'{"method":"tools/call","params":"x"}',
    ],
)
async def test_unreadable_call_bodies_are_refused_not_forwarded(
    db_session_factory: async_sessionmaker[AsyncSession], body: bytes
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    async with _relay(
        db_session_factory, upstream, None, BEARER_SERVER, bearers=_BEARERS
    ) as client:
        response = await _post(client, token, body)
    assert response.status_code == 400, "a body that cannot be stamped is a 400"
    assert upstream.requests == [], "nothing reaches the server unchecked"


async def test_an_agent_outside_the_allowlist_is_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    server = BEARER_SERVER.model_copy(update={"agents": ("Someone Else",)})
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, None, server, bearers=_BEARERS) as client:
        refused = await _post(client, token, _tool_call())
    assert refused.status_code == 403, "an agent the server does not list is refused"
    assert upstream.requests == [], "the key is never sent for it"


async def test_an_agent_listed_by_id_passes_under_any_name_it_signs(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A rename moves the name a new session signs, never the agent's id."""
    person = await _person(db_session_factory)
    old_token, mapping_id = await _chat_session(db_session_factory, person, "thread-1")
    new_token = await _token(db_session_factory, person, RelayBinding("Renamed", mapping_id))
    server = BEARER_SERVER.model_copy(update={"agents": (str(person.agent_id).upper(),)})
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, None, server, bearers=_BEARERS) as client:
        old = await _post(client, old_token, _tool_call())
        new = await _post(client, new_token, _tool_call())
    assert (old.status_code, new.status_code) == (200, 200), "an id entry covers either name"
    assert len(upstream.requests) == 2, "both calls reached the server"


async def test_an_agent_named_like_a_listed_id_is_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    _, mapping_id = await _chat_session(db_session_factory, person, "thread-1")
    other_id = str(uuid.uuid4())
    token = await _token(db_session_factory, person, RelayBinding(other_id, mapping_id))
    server = BEARER_SERVER.model_copy(update={"agents": (other_id,)})
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, None, server, bearers=_BEARERS) as client:
        refused = await _post(client, token, _tool_call())
    assert refused.status_code == 403, "an id entry never matches a name; this agent's id differs"
    assert upstream.requests == [], "the key is never sent for it"


async def test_a_name_only_entry_refuses_the_agent_under_its_new_name(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    _, mapping_id = await _chat_session(db_session_factory, person, "thread-1")
    token = await _token(db_session_factory, person, RelayBinding("Renamed", mapping_id))
    server = BEARER_SERVER.model_copy(update={"agents": ("Agent A",)})
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, None, server, bearers=_BEARERS) as client:
        refused = await _post(client, token, _tool_call())
    assert refused.status_code == 403, "the old name no longer matches the signed name"
    assert upstream.requests == [], "the key is never sent for it"


async def test_a_bearer_server_without_its_key_fails_closed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    async with _relay(db_session_factory, upstream, None, BEARER_SERVER) as client:
        response = await _post(client, token, _tool_call())
    assert response.status_code == 503, "no key means no request, not an unauthenticated one"
    assert upstream.requests == [], "nothing was forwarded"


async def test_a_signed_server_does_not_stamp_unless_asked(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    upstream = _Upstream()
    body = _tool_call(requester_platform_user_id="666")
    async with _relay(db_session_factory, upstream, generate_signing_key()) as client:
        await _post(client, token, body)
    assert upstream.requests[0].content == body.encode(), "bodies pass byte for byte by default"


@pytest.mark.parametrize(
    ("signed", "listed", "managed", "relayed"),
    [
        ("default", "daimon", True, True),
        ("daimon", "default", True, True),
        ("default", "daimon", False, False),
    ],
    ids=["renamed-seeded", "old-credential", "own-default"],
)
async def test_an_allowlist_naming_the_builtin_when_its_name_changed_then_admits_only_seeded(
    signed: str,
    listed: str,
    managed: bool,
    relayed: bool,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token = await _token(db_session_factory, person, RelayBinding(signed))
    agent = ma_agent(
        id="agent_a",
        name="default",
        tenant_id=person.tenant_id,
        metadata={"daimon_managed": "true"} if managed else None,
    )
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, m: list_response([agent.model_dump(mode="json")]))
    server = BEARER_SERVER.model_copy(update={"agents": (listed,)})
    upstream = _Upstream()
    async with _relay(
        db_session_factory,
        upstream,
        None,
        server,
        bearers=_BEARERS,
        anthropic=build_fake_anthropic(router.dispatch),
    ) as client:
        response = await _post(client, token, _tool_call())
    assert (response.status_code != 403) is relayed, "the rename keeps the seeded agent listed"
    assert bool(upstream.requests) is relayed, "a workspace's own namesake is never relayed"


async def test_an_eval_caller_is_answered_by_its_world_and_nothing_goes_upstream(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    case = eval_case({"mcp_servers": [{"name": "tools", "kind": "relay", "tools": [
        {"name": "lookup", "input_schema": {"type": "object"}}]}]})  # fmt: skip
    async with db_session_factory() as db, db.begin():
        principal = await make_eval_principal(db)
        item_id = await make_running_item(db, principal.tenant_id, case)
    person = _Person(principal.tenant_id, principal.account_id, uuid.uuid4())
    async with db_session_factory() as db, db.begin():
        bound, _, _ = await mint_chat_mcp_token(
            db, account_id=person.account_id, agent_id=person.agent_id, secret=SECRET,
            now=dt.datetime.now(dt.UTC), relay=RelayBinding("Agent A"), eval_item_id=item_id,
        )  # fmt: skip
    unbound = await _token(db_session_factory, person, RelayBinding("Agent A"))
    upstream, world = _Upstream(), FakeWorld(db_session_factory, None, tmp_path)
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    async with _relay(db_session_factory, upstream, generate_signing_key(), world=world) as client:
        answered, refused = [
            await client.post(
                "/mcp-identity/tools", content=body, headers={"authorization": f"Bearer {token}"}
            )  # fmt: skip
            for token in (bound, unbound)
        ]
    assert answered.json()["result"]["tools"][0]["name"] == "lookup", "the world answers"
    assert refused.status_code == 403, "an eval caller bound to no item is refused"
    assert upstream.requests == [], "nothing went upstream"


@pytest.mark.parametrize(
    ("mode", "contained", "relay", "status"),
    [
        ("off", True, False, 200),
        ("shadow", True, False, 200),
        ("on", True, False, 403),
        ("on", True, True, 403),
        ("on", False, True, 200),
        ("on", False, False, 200),
    ],
    ids=str,
)
async def test_a_held_token_is_refused_only_for_a_contained_room_in_audience_mode_on(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    contained: bool,
    relay: bool,
    status: int,
) -> None:
    """A room outsiders may read has no identity server in `on`, so a leftover held token gets
    no answer. A relay-only hold of an internal room keeps working."""
    from daimon.core.channel_audience import ChannelAudience

    person = await _person(db_session_factory)
    _, mapping_id = await _chat_session(db_session_factory, person, "thread-9")
    token = await _token(
        db_session_factory,
        person,
        RelayBinding("Agent A", mapping_id),
        TurnHold("discord", "chan-1", client=False, relay=relay),
    )

    async def read(*_: object, **__: object) -> str:
        return mode

    async def audience(*_: object, **__: object) -> ChannelAudience:
        return ChannelAudience(
            contained=contained, known=not contained, narrow=False, source="facts"
        )

    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.read_audience_mode", read)
    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.settled_audience", audience)
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key) as client:
        response = await _call(client, token)
    assert response.status_code == status
    assert len(upstream.requests) == (1 if status == 200 else 0)
    if mode == "on" and contained and not relay:
        assert (
            tuple((name.lower(), value) for name, value in response.headers.raw),
            tuple(response.iter_bytes()),
        ) == (
            ((b"content-length", b"0"),),
            (),
        ), "a held session gets the exact refusal"


@pytest.mark.parametrize(
    ("client", "by_mark", "status"),
    [(True, True, 403), (False, True, 200), (True, False, 200)],
    ids=str,
)
async def test_a_token_held_as_an_outsiders_is_refused_in_a_team_room(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    client: bool,
    by_mark: bool,
    status: int,
) -> None:
    """A room an admin marked as a team room is not contained, and the turn of a person with
    no internal role there is held as before the mark: its leftover token gets no answer.
    An internal person's hold of the same room keeps working."""
    from daimon.core.channel_audience import ChannelAudience

    person = await _person(db_session_factory)
    _, mapping_id = await _chat_session(db_session_factory, person, "thread-9")
    token = await _token(
        db_session_factory,
        person,
        RelayBinding("Agent A", mapping_id),
        TurnHold("discord", "chan-1", client=client),
    )

    async def read(*_: object, **__: object) -> str:
        return "on"

    async def audience(*_: object, **__: object) -> ChannelAudience:
        return ChannelAudience(
            contained=False, known=True, narrow=False, source="facts", team_by_mark=by_mark
        )

    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.read_audience_mode", read)
    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.settled_audience", audience)
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key) as relay:
        assert (await _call(relay, token)).status_code == status


async def test_a_held_token_with_an_unreadable_room_is_refused_in_mode_on(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    person = await _person(db_session_factory)
    _, mapping_id = await _chat_session(db_session_factory, person, "thread-9")
    token = await _token(
        db_session_factory,
        person,
        RelayBinding("Agent A", mapping_id),
        TurnHold("discord", "chan-1", client=False, relay=True),
    )

    async def read(*_: object, **__: object) -> str:
        return "on"

    async def broken(*_: object, **__: object) -> object:
        raise RuntimeError("database down")

    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.read_audience_mode", read)
    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.settled_audience", broken)
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key) as client:
        assert (await _call(client, token)).status_code == 403


AGENT_CHAT_SERVER = WAKE_SERVER.model_copy(update={"agent_chat_requester": True})
_FORGED = _tool_call(
    requester_platform_user_id="666",
    requester_conversation={"place_type": "dm", "channel_id": "evil"},
    requester_kind="person",
    wake_url="https://evil.example.com",
)


async def _agent_chat(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    *,
    signed_in: bool | None,
    session_id: str = "sesn_chat",
    channel_id: str | None = None,
) -> str:
    """An agent-chat session's relay credential; `signed_in` is its recorded driver."""
    if signed_in is not None:
        await record_driver(
            factory,
            managed_session_id=session_id,
            provenance=SessionProvenance(grant=None, channel_id=channel_id, account_id=None),
            signed_in_person=signed_in,
            session_status=None,
            earlier=EarlierTurn(open=False),
            new_session=True,
        )
    return await _token(factory, person, RelayBinding("Agent A", agent_chat=session_id))


async def _agent_chat_meta(
    factory: async_sessionmaker[AsyncSession],
    token: str,
    server: SignedIdentityServer,
    expected_body: bytes | None = None,
) -> dict[str, object]:
    upstream = _Upstream()
    async with _relay(factory, upstream, None, server, bearers=_BEARERS) as client:
        response = await _post(client, token, _FORGED)
    assert response.status_code == 200, "the call runs whoever drives it"
    if expected_body is not None:
        assert upstream.requests[0].content == expected_body, "the old credential's exact body"
    return _sent_meta(upstream.requests[0])


async def test_an_agent_chat_turn_a_signed_in_person_drives_names_them_with_no_place(
    db_session_factory: async_sessionmaker[AsyncSession], callbacks_on: None
) -> None:
    person = await _person(db_session_factory)
    token = await _agent_chat(db_session_factory, person, signed_in=True)
    assert await _agent_chat_meta(db_session_factory, token, AGENT_CHAT_SERVER) == {
        "requester_platform_user_id": "user-1",
        "requester_kind": "agent_chat",
    }, "the signed-in person is named from their account, never from the request"
    assert await _wake_watches(db_session_factory) == [], "and no wake link is made"


@pytest.mark.parametrize(
    ("signed_in", "server", "case"),
    [
        (True, WAKE_SERVER, "a server that has not opted in"),
        (False, AGENT_CHAT_SERVER, "a turn an agent, coding or CLI key drives"),
        (None, AGENT_CHAT_SERVER, "a session with no recorded driver"),
    ],
)
async def test_an_agent_chat_turn_otherwise_names_nobody(
    db_session_factory: async_sessionmaker[AsyncSession],
    signed_in: bool | None,
    server: SignedIdentityServer,
    case: str,
) -> None:
    person = await _person(db_session_factory)
    token = await _agent_chat(db_session_factory, person, signed_in=signed_in)
    assert await _agent_chat_meta(db_session_factory, token, server) == {}, (
        f"{case}: forged requester fields are only removed"
    )


async def test_a_credential_minted_before_the_agent_chat_binding_names_nobody(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Such a session gains the binding on its next continue (`refresh_relay_vault`); until
    then the relay cannot tell which session calls, so it names nobody."""
    person = await _person(db_session_factory)
    await _agent_chat(db_session_factory, person, signed_in=True)
    token = await _token(db_session_factory, person, RelayBinding("Agent A"))
    assert (
        await _agent_chat_meta(
            db_session_factory,
            token,
            AGENT_CHAT_SERVER,
            b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"send",'
            b'"arguments":{"text":"hi"},"_meta":{}}}',
        )
        == {}
    )


async def _agent_chat_claims(
    factory: async_sessionmaker[AsyncSession], token: str
) -> dict[str, object]:
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(factory, upstream, key) as client:
        response = await _post(client, token, _FORGED)
    assert response.status_code == 200, "the call runs whoever drives it"
    return _identity(upstream.requests[0], key)


async def test_an_agent_chat_turn_a_signed_in_person_drives_is_signed_as_theirs_with_no_place(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token = await _agent_chat(db_session_factory, person, signed_in=True)
    claims = await _agent_chat_claims(db_session_factory, token)
    assert (claims["sub"], claims["ws"], claims["chat"]) == (
        "discord:user-1",
        "discord:guild-1",
        "agent",
    ), "the signed-in person, from their account, and that it is an agent chat"
    assert not {"channel", "msg", "room", "routine", "wake", "owner"} & claims.keys(), "no place"


@pytest.mark.parametrize(
    ("signed_in", "channel_id", "bound", "case"),
    [
        (False, None, True, "a turn an agent, coding or CLI key drives"),
        (None, None, True, "a session with no recorded driver"),
        (True, "chan-1", True, "a session an admin may read by its channel"),
        (True, None, False, "a credential minted before the binding"),
    ],
)
async def test_an_agent_chat_turn_otherwise_signs_nobody(
    db_session_factory: async_sessionmaker[AsyncSession],
    signed_in: bool | None,
    channel_id: str | None,
    bound: bool,
    case: str,
) -> None:
    person = await _person(db_session_factory)
    token = await _agent_chat(
        db_session_factory, person, signed_in=signed_in, channel_id=channel_id
    )
    if not bound:
        token = await _token(db_session_factory, person, RelayBinding("Agent A"))
    claims = await _agent_chat_claims(db_session_factory, token)
    assert not {"sub", "chat", "channel", "msg", "room"} & claims.keys(), case
    assert claims["agent"] == str(person.agent_id), "the agent is still named"


@pytest.mark.parametrize("requester_meta", [False, True])
async def test_a_new_agent_chats_first_listing_waits_for_its_driver(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    requester_meta: bool,
) -> None:
    """The provider lists a new agent chat's tools with the credential it was created with,
    before its driver is recorded, and keeps that list: it waits for the record and is
    signed as the person, or as nobody for a key's turn; never recorded, it is refused."""
    fixed_now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz: dt.tzinfo | None = None) -> dt.datetime:
            return fixed_now

    monkeypatch.setattr(dt, "datetime", Clock)
    monkeypatch.setattr(verifier_module, "datetime", Clock)
    monkeypatch.setattr(pyjwt.api_jwt, "datetime", Clock)
    fixed_seconds = SimpleNamespace(time=lambda: fixed_now.timestamp())
    monkeypatch.setattr(fastmcp_jwt, "time", fixed_seconds)
    person = await _person(committing_sessionmaker)
    key = Ed25519PrivateKey.from_private_bytes(b"\x01" * 32)
    server = SERVER.model_copy(update={"requester_meta": requester_meta})
    expected = AGENT_CHAT_REQUESTER_WIRE if requester_meta else AGENT_CHAT_WIRE
    exchanges: list[tuple[httpx.Request, httpx.Response]] = []

    class PinnedSigner(IdentitySigner):
        def token(self, claims: Any, *, now: dt.datetime) -> str:
            with patch.object(
                uuid, "uuid4", return_value=uuid.UUID(hex="0123456789abcdef0123456789abcdef")
            ):
                return super().token(claims, now=now)

    async def listed(grant: str, signed_in: bool | None, wait: TurnWait) -> httpx.Response:
        token = await _token(
            committing_sessionmaker, person, RelayBinding("Agent A", chat_grant=grant)
        )
        looked = asyncio.Event()
        original = identity_relay.find_agent_chat_session

        async def observed(*args: Any, **kwargs: Any) -> Any:
            found = await original(*args, **kwargs)
            if found is None:
                looked.set()
            return found

        with patch.object(identity_relay, "find_agent_chat_session", observed):
            upstream = _Listing(key)
            async with _relay(
                committing_sessionmaker,
                upstream,
                key,
                server,
                turn_wait=wait,
                clock=lambda: fixed_now,
                signer=PinnedSigner(key, door_names=frozenset()),
                expected_wire=[expected[grant]] if signed_in is not None else [],
            ) as client:
                listing = asyncio.create_task(_post(client, token, _LIST))
                # The look, or an answer that came without one: its own error is then raised.
                look = asyncio.create_task(looked.wait())
                await asyncio.wait((look, listing), return_when=asyncio.FIRST_COMPLETED)
                look.cancel()
                if signed_in is not None:
                    await record_driver(
                        committing_sessionmaker,
                        managed_session_id=f"sesn_{grant}",
                        provenance=SessionProvenance(
                            grant=grant, channel_id=None, account_id=person.account_id
                        ),
                        signed_in_person=signed_in,
                        session_status=None,
                        earlier=EarlierTurn(open=False),
                        new_session=True,
                    )
                response = await listing
                if upstream.requests:
                    exchanges.append((upstream.requests[0], response))
                return response

    def tools(response: httpx.Response) -> list[str]:
        return [tool["name"] for tool in response.json()["result"]["tools"]]

    assert tools(await listed("g-person", True, SLOW)) == ["search", "shared_find"]
    assert tools(await listed("g-key", False, SLOW)) == ["search"], "a key's turn names nobody"
    assert len(exchanges) == len(expected), "both creation listings reached the receiver"
    for (request, response), recorded in zip(exchanges, expected.values(), strict=True):
        compare_wire(request, recorded, response=response)
    refused = await listed("g-never", None, QUICK)
    assert (refused.status_code, refused.headers["retry-after"]) == (503, "5")
    # Another account's credential with the same grant finds no session, and a call never waits.
    other = await _colleague(committing_sessionmaker, person)
    token = await _token(
        committing_sessionmaker, other, RelayBinding("Agent A", chat_grant="g-person")
    )
    assert "sub" not in await _agent_chat_claims(committing_sessionmaker, token)
