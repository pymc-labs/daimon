"""Signed reads through the HTTP handler and an isolated receiver."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import ssl
import traceback
from collections import deque
from collections.abc import Mapping
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from itertools import product
from threading import Timer
from time import time
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import asyncpg
import httpx
import pytest
from aiohttp import web
from anthropic.types.beta import BetaManagedAgentsAgent
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.x509.oid import NameOID
from daimon.adapters.mcp import door_relay
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, ConnectorRelay
from daimon.core import door_decision, door_routine
from daimon.core.company_data_calls import CallLog, OpenCall
from daimon.core.config import DoorServer, Settings
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    SessionCredential,
    bind_execution_session,
    mint_agent_mcp_token,
    mint_chat_mcp_token,
)
from daimon.core.mcp_identity import IdentitySigner, generate_signing_key
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import mux_state
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.turn_origins import bind_origin_session
from daimon.core.turn_hold import TurnHold
from daimon.core.turn_origin import current_execution_origin_id
from daimon.testing.db import statements
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon_door import Door, MemorySpentIds
from mux.profiles.gemini import INLINE_REUSE
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP
from mux.testing.drivers.anthropic.ma import MARouter, list_response
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy import event, exc, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route
from structlog.testing import capture_logs

from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_contained_entrances import ALLOWED, LiveProvider, save_local_agent
from packages.core.tests.test_door_decision import (
    ADDRESS,
    AGENT_PATH,
    NORTH,
    SECRET,
    SESSION_PATH,
    ReadSetup,
    _open_north,
)
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_signed_evidence import (
    AGENT,
    ASKER,
    GENERAL,
    OTHER,
    TEAM,
    VR,
    _at,
    _ordinary,
    _set_spaces,
    _tie_address,
)
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

PATH = "/mcp/connectors/tools"
_STORED = "SELECT * FROM company_data_calls ORDER BY at"
PING = {"jsonrpc": "2.0", "id": 9, "method": "ping"}
LIST = {"jsonrpc": "2.0", "id": 9, "method": "tools/list"}
NOTIFICATION = {"jsonrpc": "2.0", "method": "notifications/initialized"}
CALL = {
    "jsonrpc": "2.0",
    "id": 9,
    "method": "tools/call",
    "params": {"name": "read", "arguments": {"filter": {"active": True, "limit": 1}}},
}
RESULT = b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"28"}]}}'
PRIVATE_RESULT = (
    b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"28",'
    b'"_meta":{"note":"private-block"}}],"structuredContent":{"count":28,'
    b'"_meta":"private-structured","daimon/note":"private-field"},"isError":false,'
    b'"_meta":{"daimon/withheld":true},"debug":"private-result"}}'
)
PROJECTED = (
    b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"28"}],'
    b'"structuredContent":{"count":28},"isError":false}}'
)
PRIVATE_ERROR = (
    b'{"jsonrpc":"2.0","id":9,"error":{"code":-32000,"message":"read failed",'
    b'"data":{"detail":"private-error"}}}'
)
GENERIC = (
    '{"jsonrpc":"2.0","id":9,"error":{"code":-32000,'
    '"message":"I can’t use this data server here."}}'
).encode()
MENTION = (
    b'{"jsonrpc":"2.0","id":9,"error":{"code":-32000,'
    b'"message":"Please mention me once more in this thread so I can check the data."}}'
)
INCAPABLE = (
    '{"jsonrpc":"2.0","id":9,"error":{"code":-32000,'
    '"message":"I can’t use this data server in this conversation. '
    'Please start a new conversation and mention me there."}}'
).encode()
UNCATEGORIZED = (
    b'{"jsonrpc":"2.0","id":9,"error":{"code":-32000,'
    b'"message":"I can only use this data server in a channel with a confirmed category. '
    b'Please mention me in an eligible channel."}}'
)
CALL_FAILED = "I couldn’t use this data server. Please try again."


def _tool_error(message, request_id=9):
    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {"isError": True, "content": [{"type": "text", "text": message}]},
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()


DISCOVERY_SECRET = "é" * 16


def _digest(token_id):
    return base64.urlsafe_b64encode(hashlib.sha256(token_id.encode()).digest()).decode().rstrip("=")


def _events(logs, event):
    return [entry for entry in logs if entry["event"] == event]


def _refusal(logs, status, reason, server="tools"):
    assert _events(logs, "mcp_identity.relay_refused") == [
        {
            "event": "mcp_identity.relay_refused",
            "log_level": "info" if reason == "no_bearer" else "warning",
            "status": status,
            "reason": reason,
            "server": server,
        }
    ]


def _read_events(logs, name):
    return [(entry["server"], entry["call_id_digest"]) for entry in _events(logs, name)]


def _settings(url="https://receiver.example/mcp", *, ca=None, other_servers=(), **changes):
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://app.example/mcp", "jwt_secret": DISCOVERY_SECRET},
            "mcp_identity": {
                "servers": [
                    {
                        "name": "tools",
                        "audience": "tools",
                        "issuer": "example",
                        "url": url,
                        "ca_certificate": ca,
                        "agents": ["reader"],
                        "workspaces": ["discord:19"],
                        "channel_scoped": False,
                        "door": {"tools": [["read", "read"], ["summary", "read"]]},
                    }
                    | changes,
                    *other_servers,
                ]
            },
        }
    )


@pytest.fixture
async def call_log(db_nullpool_engine):
    calls = CallLog(async_sessionmaker(db_nullpool_engine, expire_on_commit=False), gather_s=0.01)
    try:
        yield calls
    finally:
        await calls.close()


@contextmanager
def _recorded(ended):
    """Run what is inside as one recorded call and keep how it ended. Nothing is stored."""
    call = OpenCall(uuid4(), None, None, "tools", "read", "chat", "discord")
    try:
        with CallLog(None, capacity=0).call(call):
            yield call
    finally:
        ended.append((call.outcome, call.reason))


class Entry:
    def __init__(
        self,
        settings,
        signer,
        *,
        discord=None,
        provider=None,
        sessions=None,
        credential=None,
    ):
        self.settings = settings
        self.discord = discord
        self.signer = signer
        self.provider = provider
        self.sessions = sessions
        self.credential = credential
        self.receives = []
        self.ended = []

    async def request(
        self,
        body=PING,
        *,
        path=PATH,
        content=None,
        raise_app_exceptions=True,
        credential=None,
        **handler_options,
    ):
        handler = door_relay.build_door_handler(
            settings=self.settings,
            discord=self.discord,
            signer=self.signer,
            client=self.provider,
            sessions=self.sessions,
            **handler_options,
        )

        async def relayed(request):
            served = door_relay.served_receiver(self.settings, "tools")
            raw = await request.body()
            session_request = door_relay.SessionRequest(
                credential or self.credential, *served, json.loads(raw), raw
            )
            with _recorded(self.ended) as self.last:
                return await handler(session_request)

        mounted = Starlette(routes=[Route(path, relayed, methods=["POST"])])

        async def app(scope, receive, send):
            async def counted():
                message = await receive()
                self.receives.append(message)
                return message

            await mounted(scope, counted, send)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions),
            base_url="http://app.example",
        ) as client:
            return await client.post(path, json=body if content is None else None, content=content)


@pytest.fixture
def entry():
    cfg = _settings()
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"tools"}), doors=cfg.mcp_identity.doors
    )
    return Entry(cfg, signer)


def _server_tls(tmp_path):
    ca_key, host_key = generate_signing_key(), generate_signing_key()
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test authority")])
    host_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "loopback")])
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder()
        .issuer_name(ca_name)
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=1))
    )
    ca = (
        certificate.subject_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False
        )
        .add_extension(
            x509.KeyUsage(False, False, False, False, False, True, True, False, False),
            critical=True,
        )
        .sign(ca_key, algorithm=None)
    )
    host = (
        certificate.subject_name(host_name)
        .public_key(host_key.public_key())
        .serial_number(x509.random_serial_number())
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ip_address("127.0.0.1"))]), False
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, algorithm=None)
    )
    host_certificate, host_private = tmp_path / "host.pem", tmp_path / "host.key"
    host_certificate.write_bytes(host.public_bytes(serialization.Encoding.PEM))
    host_private.write_bytes(
        host_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(host_certificate, host_private)
    return context, ca.public_bytes(serialization.Encoding.PEM).decode()


@pytest.fixture
async def wire(tmp_path):
    context, ca = _server_tls(tmp_path)
    signing_key = generate_signing_key()
    observed = SimpleNamespace(
        ca=ca,
        posts=[],
        calls=[],
        signatures=[],
        replies=deque(),
        answers=None,
        receiver=None,
        failures=[],
        signing_key=signing_key,
    )

    async def reply(request):
        observed.posts.append(request.path)
        try:
            assert request.method == "POST"
            assert request.headers["Content-Type"] == "application/json"
            assert request.headers["Accept-Encoding"] == "identity"
            assert request.headers["Accept"] == "application/json, text/event-stream"
            assert "x-private" not in request.headers
            envelope = await request.json()
            version = envelope.get("params", {}).get("protocolVersion", "2025-06-18")
            assert request.headers["MCP-Protocol-Version"] == version
            identity = await observed.receiver.token(
                request.headers["Authorization"], envelope["method"]
            )
            call = None
            if envelope["method"] == "tools/call":
                call = observed.receiver.recheck(
                    observed.receiver.call(identity, envelope["params"]), envelope["params"]["name"]
                )
            else:
                assert identity.document_sha is None
                assert "_meta" not in envelope.get("params", {})
            observed.calls.append((envelope, identity, call))
            response = observed.answers or observed.replies.popleft()
            if callable(response):
                return await response(request)
            return response
        except Exception as error:
            observed.failures.append(error)
            return web.Response(status=500)

    app = web.Application()
    app.router.add_post("/mcp", reply)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=context)
        await site.start()
        observed.url = f"https://127.0.0.1:{runner.addresses[0][1]}/mcp"

        def signer_for(declaration, *, clock=time):
            (workspace,) = declaration.workspaces
            observed.receiver = Door(
                declaration.name,
                [signing_key.public_key()],
                workspace=workspace,
                issuer=declaration.issuer,
                spent=MemorySpentIds(),
                tools=declaration.door.tools,
                clock=clock,
            )
            signer = IdentitySigner(
                signing_key,
                door_names=frozenset({declaration.name}),
                doors=(declaration,),
            )
            sign = signer.door_token

            def observe_sign(*args):
                observed.signatures.append(args[3])
                return sign(*args)

            return SimpleNamespace(
                door_names=signer.door_names,
                door_token=observe_sign,
                approved_write_token=signer.approved_write_token,
            )

        observed.signer_for = signer_for
        yield observed
        assert not observed.failures
        assert not observed.replies
    finally:
        await runner.cleanup()


def _json_reply(body, *, headers=None):
    return web.Response(body=body, content_type="application/json", headers=headers)


@pytest.fixture
async def discovery(sessions, wire):
    settings = _settings(wire.url, ca=wire.ca)
    (declaration,) = settings.mcp_identity.doors

    async def unexpected_provider(_request):
        pytest.fail("the provider received a receiver tool list request")

    async with sessions.begin() as writer:
        tenant = await make_tenant(writer, platform="discord", workspace_id="19")
        account = await make_account(writer, tenant=tenant)
    async with build_async_anthropic(
        transport=httpx.MockTransport(unexpected_provider),
        api_key="test",
        base_url="https://provider.example",
        max_retries=2,
    ) as provider:
        yield SimpleNamespace(
            entry=Entry(
                settings, wire.signer_for(declaration), provider=provider, sessions=sessions
            ),
            account_id=account.id,
            grant=str(uuid4()),
            tenant=tenant,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT),
        )


@pytest.mark.parametrize("pack_path", ["pack", "../mcp/connectors/tools"])
async def test_pack_credential_cannot_call_a_receiver(discovery, pack_path):
    from daimon.core.mcp_identity import RelayBinding, relay_url
    from daimon.core.mcp_vault import chat_mcp_credential

    endpoint = discovery.entry
    settings = endpoint.settings
    async with endpoint.sessions.begin() as db:
        pack = await chat_mcp_credential(
            db,
            account_id=discovery.account_id,
            agent_id=discovery.agent_id,
            jwt_secret=DISCOVERY_SECRET.encode(),
            now=datetime.now(UTC),
            public_url=relay_url(str(settings.mcp.public_url), pack_path),
            relay=RelayBinding("reader", session_key=uuid4(), grant=discovery.grant),
        )
    token = pack["auth"]["token"]

    async def unexpected(*_args):
        pytest.fail("the pack credential must not reach the signed handler or load connectors")

    relay = ConnectorRelay(
        auth=DaimonJWTVerifier(secret=DISCOVERY_SECRET.encode(), sessionmaker=endpoint.sessions),
        settings=settings,
        sessionmaker=endpoint.sessions,
        public_url=str(settings.mcp.public_url),
        load_connectors=unexpected,
        token_for=unexpected,
        post_card=unexpected,
        signed_door=unexpected,
    )
    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="https://app.example",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        assert (await client.post(PATH, json=CALL)).status_code == 401
        listing = await client.post(PATH, json=LIST)
        assert listing.status_code == 200 and listing.json()["result"]["tools"] == []


@pytest.fixture
async def signed_call(read_setup, wire):
    setup = read_setup
    settings = setup.request["settings"]
    (original,) = settings.mcp_identity.doors
    declaration = DoorServer.model_validate(
        original.model_dump() | {"url": wire.url, "ca_certificate": wire.ca}
    )
    settings = Settings.model_validate(
        settings.model_dump() | {"mcp_identity": {"servers": [declaration]}}
    )
    (registration,) = eligible_door_registrations(settings)
    (slot,) = setup.snapshot.declared_receivers
    setup.snapshot = setup.snapshot.model_copy(
        update={"declared_receivers": (slot.model_copy(update={"digest": registration.digest}),)}
    )
    await setup.change_mapping(effective_config=setup.snapshot.model_dump(mode="json"))
    setup.request.update(settings=settings, registration=registration)
    return Entry(
        settings,
        wire.signer_for(declaration),
        discord=setup.discord.reader,
        provider=setup.request["client"],
        sessions=setup.sessions,
        credential=setup.issued.credential,
    )


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_private_job_drive_search_reaches_the_receiver_as_owner(
    signed_call, read_setup, wire, monkeypatch
):
    from daimon.core.private_job import tools_digest
    from daimon_door import OwnerRead

    from packages.core.tests.test_door_decision import changed_declaration
    from packages.core.tests.test_door_routine import start_fire

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    (original,) = signed_call.settings.mcp_identity.doors
    door = original.door.model_dump(mode="json")
    door["tools"].append(["google_workspace_read", "read"])
    settings = changed_declaration(signed_call.settings, door=door)
    (declaration,) = settings.mcp_identity.doors
    (registration,) = eligible_door_registrations(settings)
    (slot,) = setup.snapshot.declared_receivers
    setup.snapshot = setup.snapshot.model_copy(
        update={"declared_receivers": (slot.model_copy(update={"digest": registration.digest}),)}
    )
    await setup.change_mapping(effective_config=setup.snapshot.model_dump(mode="json"))
    signed_call.settings = settings
    signed_call.signer = wire.signer_for(declaration)
    _, credential = await start_fire(setup, digest=tools_digest(settings))
    setup.queue()
    wire.replies.append(_json_reply(RESULT))

    response = await signed_call.request(
        CALL | {"params": {"name": "google_workspace_read", "arguments": {"find": "plan"}}},
        credential=credential,
    )
    assert (response.status_code, response.content) == (200, RESULT)
    assert len(wire.calls) == 1
    assert isinstance(wire.calls[0][2].document.operation, OwnerRead)


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize("skew", [False, True], ids=["unchanged", "new-declaration"])
async def test_relay_lists_writes_installed_in_the_room(signed_call, read_setup, wire, skew):
    from packages.core.tests.test_door_decision import skewed_declaration

    (slot,) = read_setup.snapshot.declared_receivers
    snapshot = read_setup.snapshot.model_copy(
        update={"declared_receivers": (slot.model_copy(update={"writes": ("revise",)}),)}
    )
    await read_setup.change_mapping(effective_config=snapshot.model_dump(mode="json"))
    if skew:
        signed_call.settings = skewed_declaration(signed_call.settings, "add-agent")
    (declaration,) = signed_call.settings.mcp_identity.doors
    now = read_setup.clock.now()
    signed_call.signer = wire.signer_for(declaration, clock=now.timestamp)
    wire.replies.append(
        _json_reply(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "result": {
                        "tools": [
                            {"name": name, "inputSchema": {}}
                            for name in ("read", "summary", "revise")
                        ]
                    },
                }
            ).encode()
        )
    )
    response = await signed_call.request(LIST, path=RELAY, utc_now=read_setup.clock.now)
    assert response.status_code == 200
    assert [tool["name"] for tool in response.json()["result"]["tools"]] == [
        "read",
        "summary",
        "revise",
    ]


async def test_signed_size_includes_the_audience(signed_call, read_setup, wire):
    read_setup.queue()
    call = CALL | {
        "params": {"name": "read", "arguments": {"text": "x" * (MAX_RESPONSE_BYTES - 256)}}
    }
    with capture_logs() as logs:
        response = await signed_call.request(call)
    assert (response.status_code, response.content) == (200, _tool_error(CALL_FAILED))
    assert len(signed_call.receives) == 2
    assert len(wire.signatures) == 1 and not wire.calls
    assert await read_setup.stored() == (None, None)
    _refusal(logs, 200, "request_too_large")
    assert not _read_events(logs, "door.read_signed")
    assert not _read_events(logs, "door.read_released")


RELAY = "/mcp/connectors/tools"


def _session_credential(discovery, **changes):
    return SessionCredential(
        **{
            "tenant_id": discovery.tenant.id,
            "account_id": discovery.account_id,
            "agent_id": discovery.agent_id,
            "grant": discovery.grant,
            "hold": None,
            "jti": uuid4(),
            "expires_at": datetime.now(UTC) + timedelta(minutes=5),
            "asker_user_id": "1",
        }
        | changes
    )


@pytest.mark.parametrize(
    "case",
    [
        "answered",
        "operator-denied",
        "held",
        "disconnected",
        "paginated",
        "receiver",
        "receiver-error",
        "unreadable",
        "no-key",
        "expired",
    ],
)
async def test_a_session_tool_list_answers_whatever_fails(discovery, wire, case):
    """The wire provides schemas. Local discovery uses neither provider nor live turn."""
    endpoint, changes = discovery.entry, {}
    if case == "disconnected":
        engine = endpoint.sessions.kw["bind"].sync_engine

        @event.listens_for(engine, "before_cursor_execute")
        def drop(connection, cursor, statement, *_):
            if "FROM thread_sessions" in statement:
                connection.connection.driver_connection.terminate()

    elif case == "held":
        changes["hold"] = TurnHold("discord", GENERAL, client=False)
    elif case == "expired":
        changes["expires_at"] = datetime.now(UTC)
    elif case == "operator-denied":
        policy = endpoint.settings.tool_safety.model_validate({"denied": ["tools/read"]})
        endpoint.settings.tool_safety = policy
    elif case == "no-key":
        endpoint.signer = IdentitySigner(generate_signing_key(), door_names=frozenset(), doors=())
    catalogue = (
        b'{"jsonrpc":"2.0","id":9,"result":{"tools":['
        b'{"name":"summary","inputSchema":{}},{"name":"unlisted","inputSchema":{}},'
        b'{"name":"read","inputSchema":{}}]}}'
    )
    listed = {"answered", "operator-denied", "held"}
    replies = {
        **{name: _json_reply(catalogue) for name in listed},
        "receiver": web.Response(status=503),
        "receiver-error": _json_reply(PRIVATE_ERROR),
        "unreadable": _json_reply(b'{"jsonrpc":"2.0","id":9,"result":{}}'),
    }
    if case in replies:
        wire.replies.append(replies[case])

    with capture_logs() as logs:
        response = await endpoint.request(
            LIST | ({"params": {"cursor": "2"}} if case == "paginated" else {}),
            path=RELAY,
            credential=_session_credential(discovery, **changes),
        )
    if case == "disconnected":
        event.remove(engine, "before_cursor_execute", drop)
    tools = (
        b'{"name":"summary","inputSchema":{}}'
        if case == "operator-denied"
        else (
            b'{"name":"summary","inputSchema":{}},{"name":"read","inputSchema":{}}'
            if case in listed
            else b""
        )
    )
    assert (response.status_code, response.content) == (
        200,
        b'{"jsonrpc":"2.0","id":9,"result":{"tools":[' + tools + b"]}}",
    )
    assert len(wire.posts) == (case in replies)
    assert len(_events(logs, "door.list_unavailable")) == (case not in listed)
    assert "private-error" not in repr(logs)


@pytest.mark.parametrize(
    ("reason", "message"),
    [
        ("access", "I can’t use this data server here."),
        ("changed", "I can’t use this data server here."),
        ("invalid", "I can’t use this data server here."),
        ("invocation", "Please mention me once more in this thread so I can check the data."),
        (
            "incapable",
            "I can’t use this data server in this conversation. "
            "Please start a new conversation and mention me there.",
        ),
        (
            "uncategorized",
            "I can only use this data server in a channel with a confirmed category. "
            "Please mention me in an eligible channel.",
        ),
        ("cancelled", "This run was stopped before reading company data."),
        ("expired", "I couldn’t use this data server. Please try again."),
        ("unavailable", "I couldn’t use this data server. Please try again."),
    ],
)
async def test_a_session_call_returns_decision_refusals_as_tool_errors(
    entry, monkeypatch, admitted_session_credential, reason, message
):
    async def refuse(*args, **kwargs):
        raise door_relay.ReadRefused(reason)

    monkeypatch.setattr(door_relay, "decide_read", refuse)
    response = await entry.request(CALL, path=RELAY, credential=admitted_session_credential)
    assert response.status_code == 200
    assert response.json() == {
        "jsonrpc": "2.0",
        "id": CALL["id"],
        "result": {"isError": True, "content": [{"type": "text", "text": message}]},
    }
    assert entry.ended == [("failed" if reason == "unavailable" else "refused", reason)]


@pytest.fixture
def admitted_session_credential():
    return SessionCredential(
        tenant_id=uuid4(),
        account_id=uuid4(),
        agent_id=uuid4(),
        grant="session-grant",
        hold=None,
        jti=uuid4(),
        expires_at=_at(10),
        asker_user_id=None,
    )


async def test_a_malformed_session_call_reaches_nobody(
    entry, admitted_session_credential, monkeypatch
):
    async def unexpected(*args, **kwargs):
        pytest.fail("A malformed request reached the read decision")

    monkeypatch.setattr(door_relay, "decide_read", unexpected)
    for params in ({"name": "read", "arguments": {}, "extra": 1}, {"arguments": {}}, []):
        response = await entry.request(
            CALL | {"params": params}, path=RELAY, credential=admitted_session_credential
        )
        assert response.status_code == 200
        assert response.json()["result"]["isError"] is True


@asynccontextmanager
async def _running(awaitable):
    task = asyncio.create_task(awaitable)
    try:
        yield task
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def _arrive(event: asyncio.Event, request: asyncio.Task) -> None:
    """Wait for the step, not for a clock: the request ending first reports its own error.

    A real-time timer on another thread (some tests freeze the loop's clock) ends a run in
    which neither happens. Its 30 seconds are never reached otherwise.
    """
    loop = asyncio.get_running_loop()
    wedged = asyncio.Event()
    timer = Timer(30, loop.call_soon_threadsafe, args=(wedged.set,))
    timer.start()
    try:
        async with _running(event.wait()) as observation, _running(wedged.wait()) as stuck:
            await asyncio.wait((observation, request, stuck), return_when=asyncio.FIRST_COMPLETED)
            if not event.is_set():
                if request.done():
                    await request
                pytest.fail("the request did not reach the expected operation")
    finally:
        timer.cancel()


@pytest.mark.parametrize(
    "read_setup", [False, True], indirect=True, ids=["safety-off", "safety-on"]
)
async def test_installed_write_is_never_signed(signed_call, read_setup, wire):
    write = CALL | {"params": {"name": "revise", "arguments": {}}}
    read_setup.queue()
    response = await signed_call.request(write)
    assert (response.status_code, response.content) == (
        200,
        _tool_error("A person needs to request and confirm this in chat."),
    )
    assert not wire.calls and not wire.signatures

    read_setup.queue()
    wire.replies.append(_json_reply(RESULT))
    response = await signed_call.request(CALL)
    assert (response.status_code, response.content) == (200, RESULT)
    assert len(wire.calls) == 1, "the read beside it still works"


_HOSTED_CASES = (
    "room",
    "private",
    "stopped",
    "shared",
    "held",
    "sealed",
    "routine",
    "source-unavailable",
    "own-url",
    "missing-mention",
    "withdrawn-room",
    "withdrawn-private",
    "parallel",
    "unscoped-relay",
    "scoped-relay",
)
#: The same turns' calls through the server's connection: the same answers and records. A
#: harness has no other way there.
_BY_CONNECTION = tuple(
    f"{case} by connection"
    for case in (
        *("room", "private", "stopped", "shared", "held", "sealed", "routine"),
        *("source-unavailable", "missing-mention", "withdrawn-room", "parallel"),
    )
)


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize(
    ("profile", "case"),
    [
        *product((PERSISTENT_WORKSPACE, INLINE_REUSE), (*_HOSTED_CASES, *_BY_CONNECTION)),
        *product((LOOP,), _BY_CONNECTION),
    ],
)
async def test_hosted_company_reads_through_the_connector_relay(
    signed_call, read_setup, wire, profile, case, monkeypatch, call_log
):
    from daimon.core.caller_proof import REFUSE_NO_ELIGIBLE_SPACE
    from daimon.core.mux_compat import create_owned_agent, retrieve_agent
    from daimon.core.stores.direct_messages import (
        DirectMessageRow,
        get_conversation_by_scope,
        start_conversation,
    )
    from daimon.core.stores.domain import Role
    from daimon.core.stores.turn_origins import create_origin, revoke_origin_read_stamp
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.runtime_manifest import hosted_receiver_names
    from mux.contracts.ids import ModelRef, ThreadRef
    from mux.contracts.resources import AgentSpec, MCPConnection, ProviderBinding
    from mux.state.lease import Slot
    from structlog.testing import capture_logs

    case, _, connection = case.partition(" by ")
    setup = read_setup
    slot, origin, lease = setup.lease.slot, setup.origin, setup.lease
    settings = signed_call.settings.model_copy(update={"features": {"mcp_connector_relay": "on"}})
    if case == "private":
        # These agents are offered no change, so they are never asked to settle a team.
        (door,) = settings.mcp_identity.doors
        entry = door.model_dump(mode="json")
        entry["door"]["tools"].append(["connected_teams", "read"])
        settings = Settings.model_validate(
            settings.model_dump() | {"mcp_identity": {"servers": [entry]}}
        )
        signed_call.signer = wire.signer_for(settings.mcp_identity.doors[0])
    pack = case in {"unscoped-relay", "scoped-relay"}
    if pack:
        from daimon.core.mcp_identity import relay_url

        settings = Settings.model_validate(
            settings.model_dump()
            | {
                "mcp_identity": {
                    "servers": [
                        *settings.mcp_identity.doors,
                        {
                            "name": "pack",
                            "issuer": "example",
                            "audience": "pack",
                            "url": "https://pack.example/mcp",
                            "channel_scoped": case == "scoped-relay",
                        },
                    ]
                }
            }
        )
        attached = (
            MCPConnection(name="pack", url=relay_url(str(settings.mcp.public_url), "pack")),
        )
    else:
        attached = None
    agent_id = setup.issued.facts.authority.agent_id
    now = datetime.now(UTC)
    private = case in ("private", "withdrawn-private")
    ma_agent_id = AGENT
    owned = case in {"room", "private", "sealed"} or pack
    record_scope = resource_scope(
        tenant_id=str(origin.tenant_id), account_id=str(origin.account_id)
    )
    if case == "room":
        setup.queue()
        assert isinstance(await setup.read(door_decision), door_decision.ReadDecision)
    elif case == "missing-mention":
        await setup.change_origin(direct_mention_message_id=None)
        with pytest.raises(door_decision.ReadRefused) as refused:
            await setup.read(door_decision)
        assert refused.value.reason == "invocation"
        await setup.change_origin(direct_mention_message_id=origin.platform_message_id)
    claude_requests = list(setup.script.requests)
    if owned:
        record = await create_owned_agent(
            signed_call.provider,
            AgentSpec(
                name="reader",
                model=ModelRef(provider=profile.provider, id="example"),
                mcp_servers=attached,
            ),
            scope=record_scope,
            records=setup.sessions,
        )
        ma_agent_id = record.id
        assert ma_agent_id.startswith("sh_agent_" if profile is LOOP else "dm_agent_")
        agent_id = derive_agent_uuid(tenant_id=origin.tenant_id, ma_agent_id=ma_agent_id)
        preparation = SimpleNamespace(
            platform="discord",
            thread_id="dm:owner" if private else origin.thread_id,
            tenant_id=origin.tenant_id,
            verified_counterpart=None,
            target_spec=SimpleNamespace(model=ModelRef(provider=profile.provider, id="example")),
            admission=Admission(
                account_id=origin.account_id,
                agent=record,
                environment=None,
                config=None,
                origin_seal_ids=frozenset({GENERAL}) if case == "sealed" else frozenset(),
            ),
        )
        # Nothing is mounted, and the turn records who asks where it may read by connection.
        assert hosted_receiver_names(settings, preparation) == (
            () if case in {"sealed", "scoped-relay"} else ("tools",)
        )
        if not private:
            await setup.change_origin(responder_ma_agent_id=ma_agent_id)

    async def private_origin(db, message, *, routine=False):
        return await create_origin(
            db,
            tenant_id=origin.tenant_id,
            account_id=origin.account_id,
            platform="discord",
            parent_channel_id="510",
            thread_id=slot.thread.thread_id,
            responder_ma_agent_id=ma_agent_id,
            responder_name="reader",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            now=_at(1),
            expires_at=_at(90),
            sender_foreign=False,
            shared_channel=False,
            own_dm_reach=True,
            platform_channel_id="510",
            platform_message_id=message,
            attended=not routine,
        )

    async with setup.sessions.begin() as db:
        if private:
            dm = f"dm:{uuid4()}"
            slot = Slot(
                thread=ThreadRef(channel=slot.thread.channel, thread_id=dm),
                account_id=slot.account_id,
            )
            lease = await mux_state.acquire_lease(
                db,
                slot,
                holder="private-worker",
                turn_id="private-turn",
                clock=setup.clock.read,
                ttl=timedelta(seconds=90),
            )
            origin = await private_origin(db, "511")
            await start_conversation(
                db,
                conversation=DirectMessageRow(
                    platform="discord",
                    route_key="510",
                    external_user_id=ASKER,
                    tenant_id=origin.tenant_id,
                    account_id=origin.account_id,
                    workspace_id=setup.room.raw.guild_id,
                    channel_id="510",
                    scope_id=dm,
                    source_url="https://discord.example",
                    context="",
                    memory_read_only=False,
                    history=[],
                    recent_message_ids=["511"],
                    claimed_at=_at(1),
                ),
            )
        old = await mux_state.read_execution_binding(db, slot, lock=False)
        generation = 0 if isinstance(old, str) else old.generation
        await mux_state.put_binding(
            db,
            ProviderBinding(
                id="hosted-private" if isinstance(old, str) else old.id,
                generation=generation + 1,
                thread=slot.thread,
                provider=profile.provider,
                profile=profile.profile_id,
                legacy_account_id=slot.account_id,
                config_revision=1,
                native_refs={"session": "hosted", "agent": "hosted-agent"},
            ),
            expected_generation=generation,
        )

    scope = resource_scope(
        tenant_id=slot.tenant_id, account_id=slot.account_id, authorization_id="admitted-turn"
    )

    async def turn_token(origin, lease, *, routine=False):
        async with setup.sessions.begin() as db:
            stamp = await bind_origin_session(
                db,
                origin_id=origin.id,
                chat_session_id=str(origin.id),
                human_invocation=not routine,
                attended=not routine,
                lease=lease,
                direct_mention_message_id=None if private else origin.platform_message_id,
                direct_mention_user_id=None if private else ASKER,
                mention_check=lambda: True,
                private_user_id=ASKER if private else None,
            )
            if not routine:
                assert stamp == (str(origin.id), lease.holder, lease.fence)
            if case.startswith("withdrawn"):
                assert stamp is not None
                await revoke_origin_read_stamp(
                    db, origin_id=origin.id, expected_binding=stamp, hosted=True
                )
            hold = TurnHold("discord", GENERAL, False) if case == "held" else None
            seal_ids = (GENERAL,) if case == "sealed" else ()
            if profile is LOOP:
                token, _, _ = await mint_chat_mcp_token(
                    db,
                    account_id=origin.account_id,
                    agent_id=agent_id,
                    secret=SECRET.encode(),
                    now=now,
                    ttl=timedelta(minutes=7),
                    hold=hold,
                    seal_ids=seal_ids,
                    anthropic_disabled=True,
                )
            else:
                token = await mint_agent_mcp_token(
                    db,
                    account_id=origin.account_id,
                    tenant_id=origin.tenant_id,
                    agent_id=agent_id,
                    label="offline provider turn",
                    secret=SECRET.encode(),
                    now=now,
                    ttl_days=0.005,
                    chat_execution=True,
                    surface="provider_turn",
                    hold=hold,
                    seal_ids=seal_ids,
                )
        origin_token = current_execution_origin_id.set(origin.id)
        try:
            return await bind_execution_session(
                setup.sessions,
                token=token,
                secret=SECRET.encode(),
                scope=scope,
                agent_id=agent_id,
                now=_at(3),
                requester_account_id=origin.account_id if case == "shared" else None,
            )
        finally:
            current_execution_origin_id.reset(origin_token)

    token = await turn_token(origin, lease, routine=case == "routine")
    if case == "missing-mention":
        await setup.change_origin(direct_mention_message_id=None)

    async def connectors(_turn, _origin):
        return {}

    loads = 0

    async def load_agent(_turn, _origin):
        from anthropic.types.beta import BetaManagedAgentsAgent

        nonlocal loads
        loads += 1
        if case == "source-unavailable":
            return None
        if owned:
            assert _origin.responder_ma_agent_id == ma_agent_id
            return {}, await retrieve_agent(
                signed_call.provider, ma_agent_id, scope=record_scope, records=setup.sessions
            )
        saved = setup.saved
        if case == "own-url":
            own_url = (
                f"{str(settings.mcp.public_url).rstrip('/')}/connectors/tools"
                if profile == INLINE_REUSE
                else wire.url
            )
            saved = saved | {"mcp_servers": [{"type": "url", "name": "own", "url": own_url}]}
        return {}, BetaManagedAgentsAgent.model_validate(saved)

    async def unexpected(*_args):
        pytest.fail("the agent's own connector path must not run a signed read")

    async def stop_after_send(_request):
        async with setup.sessions.begin() as db:
            await mux_state.begin_operation(
                db,
                scope,
                key=f"{lease.turn_id}:cancel:0",
                request_digest="cancel",
                operation_id="stop",
                now=_at(3),
                slot=slot,
            )
        return _json_reply(RESULT)

    async def parallel_tool(_request):
        await setup.change_origin(reach_read=True, serves_helpers=True)
        return _json_reply(RESULT)

    stop_reads = []
    read_cancel = mux_state.read_execution_cancel

    async def track_stop(db, scope, key):
        stop_reads.append(key)
        return await read_cancel(db, scope, key)

    monkeypatch.setattr(mux_state, "read_execution_cancel", track_stop)
    verifier = DaimonJWTVerifier(secret=SECRET.encode(), sessionmaker=setup.sessions)
    relay = ConnectorRelay(
        auth=verifier,
        settings=settings,
        sessionmaker=setup.sessions,
        public_url=str(settings.mcp.public_url),
        load_connectors=connectors,
        load_hosted_agent=load_agent,
        token_for=unexpected,
        post_card=unexpected,
        clock=lambda: _at(3),
        calls=call_log,
        signed_door=door_relay.build_door_handler(
            settings=settings,
            discord=signed_call.discord,
            signer=signed_call.signer,
            client=signed_call.provider,
            sessions=setup.sessions,
        ),
    )
    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as client:
        tool_calls = 0

        async def send(body):
            nonlocal tool_calls
            tool_calls += body["method"] == "tools/call"
            if connection and (body["method"] == "tools/call" or profile is LOOP):
                access = await verifier.verify_token(token)
                raw = json.dumps(body).encode()
                answer = await relay.answer("tools", access.claims, body, raw, connection=True)
                return json.loads(answer.body)["result"]
            response = await client.post(
                "/mcp" + CONNECTOR_ROUTE.format(server_key="tools"),
                json=body,
                headers={"Authorization": f"Bearer {token}"},
            )
            assert response.status_code == 200
            return response.json()["result"]

        eligible = case in ("room", "private", "stopped", "parallel", "unscoped-relay")
        catalogue = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 9,
                "result": {
                    "tools": [
                        {"name": name, "inputSchema": {"type": "object"}}
                        for name in ("read", "google_mail_draft", "revise", "connected_teams")
                    ],
                },
            }
        )
        if eligible:
            wire.replies.extend(
                (
                    _json_reply(catalogue),
                    stop_after_send
                    if case == "stopped"
                    else parallel_tool
                    if case == "parallel"
                    else _json_reply(RESULT),
                )
            )
        with capture_logs() as logs:
            listed = await send(LIST)
        assert [tool["name"] for tool in listed["tools"]] == (["read"] if eligible else [])
        refusals = [
            entry
            for entry in logs
            if entry["event"] in ("door.hosted_request_refused", "door.list_unavailable")
        ]
        if case in {"room", "unscoped-relay"}:
            assert refusals == []
        elif case == "scoped-relay":
            assert any(entry.get("reason") == "receiver_not_offered" for entry in refusals)
        elif case == "missing-mention":
            assert refusals == [
                {
                    "event": "door.hosted_request_refused",
                    "log_level": "info",
                    "server": "tools",
                    "method": "tools/list",
                    "reason": "invocation",
                }
            ]
        if case == "stopped":
            refusal = "This run was stopped before I could return the answer."
        elif case.startswith("withdrawn"):
            refusal = "This run was stopped before reading company data."
        elif case == "source-unavailable":
            refusal = CALL_FAILED
        else:
            refusal = REFUSE_NO_ELIGIBLE_SPACE
        write_refusal = (
            refusal
            if case == "source-unavailable"
            else "I can read company data, but I can’t make changes or save Gmail drafts here."
        )
        for tool in ("google_mail_draft", "revise"):
            refused = await send(CALL | {"params": {"name": tool, "arguments": {}}})
            assert refused["isError"]
            assert refused["content"][0]["text"] == write_refusal
        if case == "private":
            sent = len(wire.calls)
            refused = await send(
                CALL | {"params": {"name": "connected_teams", "arguments": {"tool": "note"}}}
            )
            assert refused.get("isError") is True
            assert len(wire.calls) == sent
        stop_reads.clear()
        with capture_logs() as logs:
            result = await send(CALL)
        if case == "missing-mention":
            assert [
                entry
                for entry in logs
                if entry["event"] in ("door.hosted_request_refused", "mcp_identity.relay_refused")
            ] == [
                {
                    "event": "door.hosted_request_refused",
                    "log_level": "info",
                    "server": "tools",
                    "method": "tools/call",
                    "reason": "invocation",
                }
            ]
            assert result == {
                "isError": True,
                "content": [
                    {
                        "type": "text",
                        "text": "Please mention me once more in this thread so I can check the data.",
                    }
                ],
            }
        elif case in ("room", "private", "parallel", "unscoped-relay"):
            assert result == json.loads(RESULT)["result"]
            # Initial pin, pre-dispatch confirmation and buffered reply confirmation.
            assert stop_reads == [f"{lease.turn_id}:cancel:0"] * 3
        else:
            assert result["isError"] is True
            assert result["content"][0]["text"] == refusal
        if case == "stopped":
            assert await verifier.verify_token(token) is not None
        if case.startswith("withdrawn"):
            async with setup.sessions.begin() as db:
                await bind_origin_session(
                    db,
                    origin_id=origin.id,
                    chat_session_id=None,
                    expected_binding=(str(origin.id), lease.holder, lease.fence),
                )
            assert (await send(LIST))["tools"] == []
            assert (await send(CALL))["content"][0]["text"] == REFUSE_NO_ELIGIBLE_SPACE
        if case == "private":
            async with setup.sessions.begin() as db:
                binding = await mux_state.read_execution_binding(db, slot, lock=False)
                await mux_state.release_lease(db, lease)
                routine_lease = await mux_state.acquire_lease(
                    db,
                    slot,
                    holder="routine-worker",
                    turn_id="private-routine",
                    clock=setup.clock.read,
                    ttl=timedelta(seconds=90),
                )
                routine_origin = await private_origin(db, None, routine=True)
            token = await turn_token(routine_origin, routine_lease, routine=True)
            assert (await send(LIST))["tools"] == []
            assert (await send(CALL))["isError"] is True

            async with setup.sessions.begin() as db:
                assert await mux_state.read_execution_binding(db, slot, lock=False) == binding
                await mux_state.release_lease(db, routine_lease)
                lease = await mux_state.acquire_lease(
                    db,
                    slot,
                    holder="private-worker",
                    turn_id="private-follow-up",
                    clock=setup.clock.read,
                    ttl=timedelta(seconds=90),
                )
                origin = await private_origin(db, "512")
                conversation = await get_conversation_by_scope(
                    db,
                    tenant_id=origin.tenant_id,
                    account_id=origin.account_id,
                    scope_id=slot.thread.thread_id,
                )
                assert conversation is not None
                await start_conversation(
                    db,
                    conversation=conversation.model_copy(
                        update={"recent_message_ids": [*conversation.recent_message_ids, "512"]}
                    ),
                )
            token = await turn_token(origin, lease)
            wire.replies.extend((_json_reply(catalogue), _json_reply(RESULT)))
            assert [tool["name"] for tool in (await send(LIST))["tools"]] == ["read"]
            stop_reads.clear()
            assert await send(CALL) == json.loads(RESULT)["result"]
            assert stop_reads == [f"{lease.turn_id}:cancel:0"] * 3

    await call_log.close()
    async with setup.sessions() as db:
        rows = [dict(r) for r in (await db.execute(text(_STORED))).mappings()]
    assert len(rows) == tool_calls, "each call is one row, the refused ones too"
    first_by_tool = {}
    for row in rows:
        first_by_tool.setdefault(row["tool"], row)
    refused = "failed" if case == "source-unavailable" else "refused"
    assert first_by_tool["revise"]["outcome"] == refused
    ended = (first_by_tool["read"]["outcome"], first_by_tool["read"]["reason"])
    if eligible and case != "stopped":
        assert ended == ("answered", None)
        assert first_by_tool["read"]["place"] == ("private" if case == "private" else "room")
        assert first_by_tool["read"]["server_ms"] <= first_by_tool["read"]["ms"]
    else:
        assert ended[0] == refused and ended[1], ended
    assert {row["account_id"] for row in rows} == {setup.issued.credential.account_id}

    if case == "source-unavailable":
        assert loads == 4, "a failed source read is never cached"
    assert len(wire.calls) == (2 if eligible else 0) + (2 if case == "private" else 0)
    assert setup.script.requests == claude_requests


@pytest.mark.parametrize("lost_ack", [False, True])
async def test_signed_read_commits_dispatch_before_one_exchange(
    signed_call,
    read_setup,
    wire,
    monkeypatch,
    lost_ack,
):
    setup = read_setup
    setup.queue()
    committing, finish_commit, receiving, finish_reply = (asyncio.Event() for _ in range(4))
    real_commit = AsyncSession.commit
    commits = 0

    async def commit(session):
        nonlocal commits
        commits += 1
        if commits == 1:
            committing.set()
            await finish_commit.wait()
            await real_commit(session)
            if lost_ack:
                raise exc.OperationalError("commit", None, RuntimeError("private-commit-detail"))
        else:
            await real_commit(session)

    async def reply(_request):
        receiving.set()
        await finish_reply.wait()
        return _json_reply(RESULT)

    if not lost_ack:
        wire.replies.append(reply)
    monkeypatch.setattr(AsyncSession, "commit", commit)
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL)) as task:
                await _arrive(committing, task)
                assert not wire.signatures and not wire.calls
                assert not task.done()
                finish_commit.set()
                if lost_ack:
                    response = await task
                    assert not wire.signatures and not wire.posts
                    assert (response.status_code, response.content) == (
                        200,
                        _tool_error(CALL_FAILED),
                    )
                    assert await setup.stored() == (None, None)
                    assert not _read_events(logs, "door.read_released")
                    _refusal(logs, 200, "unavailable")
                    return

                await _arrive(receiving, task)
                assert not setup.checkouts
                assert await setup.stored() == (None, None)
                assert len(wire.signatures) == len(wire.calls) == 1
                envelope, identity, call = wire.calls[0]
                assert envelope["id"] == 9
                assert (call.tool, call.arguments) == (
                    "read",
                    {"filter": {"active": True, "limit": 1}},
                )
                assert type(call.arguments["filter"]["active"]) is bool
                assert not _read_events(logs, "door.read_released")
                finish_reply.set()
                response = await task
        assert (response.status_code, response.content) == (200, RESULT)
        assert commits == 2, "dispatch and release each confirm under their own lock"
        assert await setup.stored() == (None, None)
        events = [("tools", _digest(identity.token_id))]
        assert (
            _read_events(logs, "door.read_signed")
            == _read_events(logs, "door.read_released")
            == events
        )
    finally:
        finish_commit.set()
        finish_reply.set()


async def test_room_read_stops_before_release_when_its_turn_is_unbound(
    signed_call, read_setup, wire
):
    setup = read_setup
    setup.queue()
    receiving, finish_reply = asyncio.Event(), asyncio.Event()

    async def reply(_request):
        receiving.set()
        await finish_reply.wait()
        return _json_reply(RESULT)

    wire.replies.append(reply)
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL)) as task:
                await _arrive(receiving, task)
                await setup.change_origin(chat_session_id=None)
                finish_reply.set()
                response = await task
        assert response.content == _tool_error("I can’t use this data server here.")
        assert not _read_events(logs, "door.read_released")
    finally:
        finish_reply.set()


@pytest.mark.parametrize("change", ["viewer", "space"])
async def test_room_read_stops_before_release_when_its_space_changes(
    signed_call, read_setup, wire, change
):
    setup = read_setup
    setup.queue()
    receiving, finish_reply = asyncio.Event(), asyncio.Event()

    async def reply(_request):
        receiving.set()
        await finish_reply.wait()
        return _json_reply(RESULT)

    wire.replies.append(reply)
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL)) as task:
                await _arrive(receiving, task)
                if change == "viewer":
                    raw = replace(
                        setup.room.raw,
                        roles={**setup.room.raw.roles, "91": VR},
                        members=tuple(
                            replace(member, role_ids=("91",)) if member.id == OTHER else member
                            for member in setup.room.raw.members
                        ),
                    )
                    await setup.room.publish(raw, _ordinary(raw, team_rooms=(GENERAL,)))
                    setup.discord.load(raw)
                    await mark_material_change(setup.sessions, setup.room.tenant_id)
                else:
                    await _set_spaces(
                        setup.room,
                        {
                            "south": {
                                "member_roles": [TEAM],
                                "rooms": [GENERAL],
                                "mcp_servers": ["tools"],
                            }
                        },
                    )
                finish_reply.set()
                response = await task
        assert response.json()["result"]["isError"] is True
        assert not _read_events(logs, "door.read_released")
    finally:
        finish_reply.set()


@pytest.mark.parametrize(
    ("upstream", "expected", "rpc_id", "sse"),
    [
        (PRIVATE_RESULT, PROJECTED, 9, False),
        (
            PRIVATE_RESULT.replace(b'"id":9', b'"id":"9"').replace(
                b'"isError":false', b'"isError":true'
            ),
            b'{"jsonrpc":"2.0","id":"9","result":{"content":[{"type":"text","text":"28"}],'
            b'"structuredContent":{"count":28},"isError":true}}',
            "9",
            False,
        ),
        (
            PRIVATE_ERROR,
            _tool_error(CALL_FAILED),
            9,
            True,
        ),
    ],
)
async def test_signed_read_releases_only_the_projected_answer(
    signed_call,
    read_setup,
    wire,
    upstream,
    expected,
    rpc_id,
    sse,
):
    read_setup.queue()
    wire.replies.append(
        web.Response(body=b"data: " + upstream + b"\n\n", content_type="text/event-stream")
        if sse
        else _json_reply(upstream, headers={"Set-Cookie": "receiver=private-cookie"})
    )
    with capture_logs() as logs:
        response = await signed_call.request(CALL | {"id": rpc_id})
    assert (response.status_code, response.content) == (200, expected)
    assert not {"mcp-session-id", "set-cookie", "location"} & response.headers.keys()
    assert await read_setup.stored() == (None, None)
    ((envelope, identity, _call),) = wire.calls
    assert envelope["id"] == rpc_id and type(envelope["id"]) is type(rpc_id)
    matches = [("tools", _digest(identity.token_id))]
    assert _read_events(logs, "door.read_signed") == matches
    if "error" in json.loads(upstream):
        assert not _read_events(logs, "door.read_released")
        _refusal(logs, 200, "exchange_failed")
        assert signed_call.ended == [("failed", "exchange_failed")]
    else:
        wrong = json.loads(upstream)["result"].get("isError") is True
        assert signed_call.ended == [("tool_error" if wrong else "answered", None)]
        assert _read_events(logs, "door.read_released") == matches
    for private in (
        read_setup.issued.token,
        identity.token_id,
        "private-cookie",
        "private-error",
        "private-structured",
    ):
        assert private not in repr(logs)


@pytest.mark.parametrize("outcome", ["answered", "receiver failed", "signing failed"])
async def test_the_receiver_alone_is_told_the_address_and_settings(
    signed_call, read_setup, wire, caplog, outcome
):
    setup = read_setup
    await _open_north(setup, NORTH)
    await _tie_address(setup.room, value=ADDRESS)
    signer, raised = signed_call.signer, None
    if outcome == "signing failed":

        def sign(_server, _workspace, _now, document):
            raise RuntimeError(f"cannot sign {document}")

        signed_call.signer = SimpleNamespace(door_names=signer.door_names, door_token=sign)
    else:
        wire.replies.append(
            _json_reply(PRIVATE_RESULT) if outcome == "answered" else web.Response(status=500)
        )
    setup.queue()
    content = b""
    caplog.set_level("DEBUG")
    with capture_logs() as logs:
        if outcome == "signing failed":
            with pytest.raises(RuntimeError, match="^cannot sign Document") as raised:
                await signed_call.request(CALL)
        else:
            response = await signed_call.request(CALL)
            content = response.content
            assert response.status_code == 200
            if outcome == "receiver failed":
                assert content == _tool_error(CALL_FAILED)
    documents = [call.document for _, _, call in wire.calls]
    assert len(documents) == (0 if raised else 1)
    for document in documents:
        assert document.caller.person.email == ADDRESS
        assert [space.settings for space in document.place.spaces] == [NORTH]
    shown = "".join(traceback.format_exception(raised.value)) if raised else ""
    # Quoted: the hex of a random id can hold a bare f-1.
    for private in (ADDRESS, "'f-1'", '"f-1"', "another-only", "south-only"):
        assert private not in repr(logs) + caplog.text + shown + content.decode()


@pytest.mark.parametrize("change", ["boolean", "number", "nested", "tool"])
async def test_signed_read_requires_the_dispatch_input_at_signing(
    signed_call,
    read_setup,
    wire,
    change,
    monkeypatch,
):
    admitted = None
    mutations = []

    normalize = door_relay.SessionRequest.admitted

    def inspect_request(request):
        nonlocal admitted
        admitted = normalize(request)
        assert admitted.body == CALL
        return admitted

    monkeypatch.setattr(door_relay.SessionRequest, "admitted", inspect_request)

    async def mutate(request):
        if request.url.path != SESSION_PATH:
            return
        assert admitted is not None
        params = admitted.body["params"]
        if change == "tool":
            params["name"] = "summary"
        else:
            key, value = {
                "boolean": ("active", 1),
                "number": ("limit", 1.0),
                "nested": ("limit", 2),
            }[change]
            params["arguments"]["filter"][key] = value
        mutations.append(change)

    read_setup.interleave = mutate
    read_setup.queue()
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    assert mutations == [change]
    assert not wire.posts
    assert not wire.signatures and not wire.calls
    assert (response.status_code, response.content) == (
        200,
        _tool_error(json.loads(GENERIC)["error"]["message"]),
    )
    assert await read_setup.stored() == (None, None)
    _refusal(logs, 200, "access")
    assert not _read_events(logs, "door.read_released")


@pytest.mark.parametrize(
    "case",
    [
        "truncated",
        "wrong-id",
        "malformed",
        "redirect",
        "stateful",
        "encoded",
        "oversize",
        "timeout",
        "wrong-audience",
        "missing-digest",
    ],
)
async def test_signed_read_discards_incomplete_exchange_without_release(
    signed_call,
    read_setup,
    wire,
    monkeypatch,
    case,
):
    async def truncated(request):
        reply = web.StreamResponse(
            headers={"Content-Type": "application/json", "Content-Length": "200"}
        )
        await reply.prepare(request)
        await reply.write(b'{"jsonrpc":"2.0",')
        request.transport.close()
        return reply

    if case == "timeout":
        stream = httpx.Response.aiter_bytes

        async def read(response, *args, **kwargs):
            if response.url == wire.url:
                raise httpx.ReadTimeout("private-timeout")
            async for chunk in stream(response, *args, **kwargs):
                yield chunk

        monkeypatch.setattr(httpx.Response, "aiter_bytes", read)
    elif case in ("wrong-audience", "missing-digest"):
        signer = signed_call.signer

        def sign(server, workspace, now, document):
            if case == "wrong-audience":
                document.place.spaces[0].settings["extra"] = True
            token, audience, digest = signer.door_token(server, workspace, now, document)
            return token, audience, None if case == "missing-digest" else digest

        signed_call.signer = SimpleNamespace(door_names=signer.door_names, door_token=sign)

    replies = {
        "truncated": truncated,
        "wrong-id": _json_reply(RESULT.replace(b'"id":9', b'"id":"9"')),
        "malformed": _json_reply(b'{"jsonrpc":"2.0","id":9,"result":{},"error":{}}'),
        "redirect": web.Response(status=307, headers={"Location": "/other"}),
        "stateful": _json_reply(RESULT, headers={"MCP-Session-Id": "private-session"}),
        "encoded": _json_reply(RESULT, headers={"Content-Encoding": "gzip"}),
        "oversize": _json_reply(b" " * (MAX_RESPONSE_BYTES + 1)),
    }
    wire.replies.append(replies.get(case, _json_reply(RESULT)))
    read_setup.queue()
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    assert wire.posts == ["/mcp"]
    assert (response.status_code, response.content) == (200, _tool_error(CALL_FAILED))
    assert len(read_setup.script.requests) == 2
    assert await read_setup.stored() == (None, None)
    assert len(_read_events(logs, "door.read_signed")) == 1
    assert not _read_events(logs, "door.read_released")
    reason = (
        "invalid_response" if case in ("wrong-audience", "missing-digest") else "exchange_failed"
    )
    _refusal(logs, 200, reason)
    assert signed_call.ended == [("failed", reason)]


def _serve_provider(setup):
    router = MARouter()
    router.add("GET", AGENT_PATH, lambda *_: httpx.Response(200, json=setup.saved))
    router.add("GET", SESSION_PATH, lambda *_: httpx.Response(200, json=setup.effective))
    setup.script.router = router


async def test_signed_read_keeps_each_exchange_with_its_own_dispatch(signed_call, read_setup, wire):
    setup = read_setup
    first_receiving, second_receiving, release_first, release_second = (
        asyncio.Event() for _ in range(4)
    )

    async def first(_request):
        first_receiving.set()
        await release_first.wait()
        return _json_reply(RESULT)

    second_result = b'{"jsonrpc":"2.0","id":"9","result":{"content":[{"type":"text","text":"46"}]}}'

    async def second(_request):
        second_receiving.set()
        await release_second.wait()
        return _json_reply(second_result)

    _serve_provider(setup)
    wire.replies.extend([first, second])
    second_call = CALL | {
        "id": "9",
        "params": {"name": "summary", "arguments": {"marker": "second"}},
    }
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL)) as first_answer:
                await _arrive(first_receiving, first_answer)
                async with _running(signed_call.request(second_call)) as second_answer:
                    await _arrive(second_receiving, second_answer)
                    release_second.set()
                    later = await second_answer
                    assert not first_answer.done()
                    release_first.set()
                    earlier = await first_answer
    finally:
        release_first.set()
        release_second.set()
    assert (later.status_code, later.content) == (200, second_result)
    assert (earlier.status_code, earlier.content) == (200, RESULT)
    assert await setup.stored() == (None, None)
    assert len(wire.signatures) == 2
    assert [(body["id"], call.tool, call.arguments) for body, _, call in wire.calls] == [
        (9, "read", {"filter": {"active": True, "limit": 1}}),
        ("9", "summary", {"marker": "second"}),
    ]
    digests = [("tools", _digest(identity.token_id)) for _, identity, _ in wire.calls]
    assert _read_events(logs, "door.read_signed") == digests
    assert _read_events(logs, "door.read_released") == digests[::-1]
    assert len(set(digests)) == 2
    assert [r.path for r in setup.script.requests] == [AGENT_PATH, SESSION_PATH] * 2
    assert not setup.checkouts


@pytest.mark.parametrize("case", ["missing-content", "invalid-content", "serialization"])
async def test_signed_read_projection_failure_discards_the_reply(
    signed_call,
    read_setup,
    wire,
    monkeypatch,
    case,
):
    body = {
        "missing-content": b'{"jsonrpc":"2.0","id":9,"result":{"structuredContent":{"count":28}}}',
        "invalid-content": b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":9}]}}',
        "serialization": RESULT,
    }[case]
    if case == "serialization":
        render = JSONResponse.render

        def serialize(response, content):
            if content.get("result") == json.loads(RESULT)["result"]:
                raise TypeError("private-serialization")
            return render(response, content)

        monkeypatch.setattr(JSONResponse, "render", serialize)
    read_setup.queue()
    wire.replies.append(_json_reply(body))
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    assert (response.status_code, response.content) == (200, _tool_error(CALL_FAILED))
    assert await read_setup.stored() == (None, None)
    assert len(_read_events(logs, "door.read_signed")) == 1
    assert not _read_events(logs, "door.read_released")
    _refusal(logs, 200, "invalid_response")
    assert len(wire.calls) == len(wire.signatures) == 1


@pytest.mark.parametrize("stage", ["body", "receiver"])
async def test_signed_read_cancellation_discards_private_material(
    signed_call,
    read_setup,
    wire,
    stage,
):
    setup = read_setup
    reached, unblock = asyncio.Event(), asyncio.Event()
    content = None

    async def pause():
        reached.set()
        await unblock.wait()

    async def receive(_request):
        if stage == "receiver":
            await pause()
        return _json_reply(RESULT)

    if stage == "body":

        async def chunks():
            await pause()
            yield json.dumps(CALL).encode()

        content = chunks()
    else:
        setup.queue()
        wire.replies.append(receive)
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL, content=content)) as task:
                await _arrive(reached, task)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
    finally:
        unblock.set()

    assert await setup.stored() == (None, None)
    assert len(wire.calls) == len(wire.signatures) == int(stage != "body")
    assert not _events(logs, "mcp_identity.relay_refused")
    assert not _read_events(logs, "door.read_released")


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("exchange", "request_expired"),
        ("serialization", "request_expired"),
        ("signing-handoff", "request_expired"),
        ("sender", "request_expired"),
        ("authority", "expired"),
        ("sender-rejected", "receiver_not_ready"),
    ],
)
async def test_door_handler_bounds_the_entire_request(
    signed_call,
    read_setup,
    wire,
    monkeypatch,
    case,
    reason,
):
    setup = read_setup
    loop = asyncio.get_running_loop()
    now = 49.0
    monkeypatch.setattr(loop, "time", lambda: now)
    blocked, unblocked = asyncio.Event(), asyncio.Event()
    timeouts = []
    signing_samples = []
    handoff_samples = []
    timeout_at = asyncio.timeout_at
    render = JSONResponse.render
    dispatch_start = {
        "authority": 98.0,  # its 20-second budget ends before the request's
        "sender": 101.0,
        "signing-handoff": 101.0,
    }.get(case, 100.0)

    def observe(deadline):
        timeouts.append(deadline)
        return timeout_at(deadline)

    def monotonic():
        nonlocal now
        if case == "signing-handoff" and setup.script.requests and not handoff_samples:
            handoff_samples.append(now)
            now = 119.0
        return now

    def utc_now():
        nonlocal now
        signing_samples.append(now)
        if case == "authority":
            now = 118.0
        elif case == "sender":
            now = 119.0
        return datetime.now(UTC)

    admit = door_relay.SessionRequest.admitted

    def advance_at_admission(request):
        nonlocal now
        now = dispatch_start
        return admit(request)

    monkeypatch.setattr(door_relay.SessionRequest, "admitted", advance_at_admission)

    async def respond(_request):
        if case == "exchange":
            blocked.set()
            await unblocked.wait()
        return _json_reply(RESULT)

    def serialize(response, content):
        nonlocal now
        data = render(response, content)
        now = 119.0
        return data

    monkeypatch.setattr(asyncio, "timeout_at", observe)
    if case == "serialization":
        monkeypatch.setattr(JSONResponse, "render", serialize)
    if case == "sender-rejected":
        (declaration,) = signed_call.settings.mcp_identity.doors
        changed = DoorServer.model_validate(declaration.model_dump() | {"issuer": "different"})
        signed_call.signer = IdentitySigner(
            generate_signing_key(), door_names=frozenset({"tools"}), doors=(changed,)
        )
    has_exchange = case in ("exchange", "serialization")
    setup.queue()
    if has_exchange:
        wire.replies.append(respond)
    request = signed_call.request(CALL, monotonic=monotonic, utc_now=utc_now)
    try:
        with capture_logs() as logs:
            async with _running(request) as task:
                if case == "exchange":
                    await _arrive(blocked, task)
                    assert not task.done()
                    now = 119.0
                    for _ in range(3):
                        await asyncio.sleep(0)
                    unblocked.set()
                response = await task
    finally:
        unblocked.set()
    if case in ("authority", "sender"):
        assert signing_samples == [dispatch_start]
        assert now == (118.0 if case == "authority" else 119.0)
        assert not wire.posts
    elif case == "signing-handoff":
        assert handoff_samples == [dispatch_start]
        assert not signing_samples
        assert not wire.posts
    assert (response.status_code, response.content) == (200, _tool_error(CALL_FAILED))
    assert timeouts[0] == 119.0
    _refusal(logs, 200, reason)
    assert len(wire.calls) == len(wire.signatures) == int(has_exchange)
    assert not _read_events(logs, "door.read_released")
    assert len(_read_events(logs, "door.read_signed")) == int(has_exchange)
    assert await setup.stored() == (None, None)
    assert not setup.checkouts


@pytest.mark.parametrize(
    ("read_setup", "expected", "released"),
    [(None, RESULT, 1), ("private", _tool_error(CALL_FAILED), 0)],
    indirect=["read_setup"],
    ids=["room", "private"],
)
async def test_signed_read_reply_after_signing_deadline(
    signed_call, read_setup, wire, monkeypatch, expected, released
):
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    monkeypatch.setattr(door_routine, "database_clock", read_setup.clock.read)

    async def respond(_request):
        nonlocal now
        # Advance after the receiver accepts the signed call, past the 20 s read window.
        now = 121.0
        return _json_reply(RESULT)

    _serve_provider(read_setup)
    wire.replies.append(respond)
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    assert len(wire.calls) == 1
    assert _read_events(logs, "door.read_signed") == [("tools", _digest(wire.calls[0][1].token_id))]
    assert (response.status_code, response.content) == (200, expected)
    assert len(_read_events(logs, "door.read_released")) == released
    if released:
        assert not _events(logs, "mcp_identity.relay_refused")
    else:
        _refusal(logs, 200, "unavailable")
    assert len(read_setup.script.requests) == 2
    assert await read_setup.stored() == (None, None)


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize(
    ("change", "released"),
    [
        ("none", True),
        ("drive", True),
        ("fire-ended", False),
        ("credential-revoked", False),
        ("readers-changed", False),
        ("facts-unknown", False),
        ("owner-lost", False),
        ("thread-sealed", False),
    ],
)
async def test_room_routine_read_rechecks_after_a_slow_reply(
    signed_call, read_setup, wire, monkeypatch, change, released
):
    from daimon.core.routine_approval import revision_now
    from daimon.core.stores.execution_grants import retire_routine_execution
    from daimon.core.stores.routines import create_routine
    from daimon.testing.builders import new_routine_execution

    setup = read_setup
    if change == "drive":
        from packages.core.tests.test_door_decision import changed_declaration

        (original,) = signed_call.settings.mcp_identity.doors
        door = original.door.model_dump(mode="json")
        door["tools"].append(["google_workspace_read", "read"])
        settings = changed_declaration(signed_call.settings, door=door)
        (declaration,) = settings.mcp_identity.doors
        (registration,) = eligible_door_registrations(settings)
        (slot,) = setup.snapshot.declared_receivers
        setup.snapshot = setup.snapshot.model_copy(
            update={
                "declared_receivers": (slot.model_copy(update={"digest": registration.digest}),)
            }
        )
        await setup.change_mapping(effective_config=setup.snapshot.model_dump(mode="json"))
        signed_call.settings = settings
        signed_call.signer = wire.signer_for(declaration)
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    async with setup.sessions.begin() as db:
        routine = await create_routine(
            db,
            tenant_id=setup.room.tenant_id,
            created_by_user_id=ASKER,
            agent_id=AGENT,
            agent_name="reader",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="Summarize",
            destination_kind="channel",
            destination_id=GENERAL,
            channel_id=GENERAL,
        )
        execution = await new_routine_execution(
            db,
            tenant_id=routine.tenant_id,
            routine_id=routine.id,
            expires_at=_at(90),
            revision=await revision_now(db, routine),
        )
    signed_call.credential = replace(
        setup.issued.credential,
        routine_execution=(routine.id, execution),
        connection=change == "drive",
    )
    setup.queue(agent_only=True)

    async def respond(_request):
        nonlocal now
        now = 121.0
        if change == "fire-ended":
            async with setup.sessions.begin() as db:
                await retire_routine_execution(db, routine.tenant_id, routine.id, execution)
        elif change == "credential-revoked":
            await setup.change_token(revoked_at=_at(3))
        elif change == "readers-changed":
            raw = replace(
                setup.room.raw,
                roles={**setup.room.raw.roles, "91": VR},
                members=tuple(
                    replace(member, role_ids=("91",)) if member.id == OTHER else member
                    for member in setup.room.raw.members
                ),
            )
            await setup.room.publish(raw, _ordinary(raw, team_rooms=(GENERAL,)))
            setup.discord.load(raw)
            await mark_material_change(setup.sessions, setup.room.tenant_id)
        elif change == "facts-unknown":
            from daimon.core import discord_admission

            monkeypatch.setattr(discord_admission, "_MAX_SENDS", 1)
            monkeypatch.setattr(discord_admission, "_POLL_S", 0.001)
            monkeypatch.setattr(discord_admission, "_SCAN_S", 0.01)
            await mark_material_change(setup.sessions, setup.room.tenant_id)

            async def unavailable(_request):
                return httpx.Response(503, json={"message": "unavailable"})

            setup.discord.before = unavailable
        elif change == "owner-lost":
            raw = replace(
                setup.room.raw,
                members=tuple(
                    replace(member, role_ids=()) if member.id == ASKER else member
                    for member in setup.room.raw.members
                ),
            )
            await setup.room.publish(raw, _ordinary(raw, team_rooms=(GENERAL,)))
            setup.discord.load(raw)
            await mark_material_change(setup.sessions, setup.room.tenant_id)
        elif change == "thread-sealed":
            await _set_spaces(
                setup.room,
                {
                    "north": {
                        "member_roles": [TEAM],
                        "rooms": [GENERAL],
                        "mcp_servers": ["tools"],
                    }
                },
                sealed_channel_ids=(GENERAL,),
            )
        return _json_reply(RESULT)

    _serve_provider(setup)
    wire.replies.append(respond)
    with capture_logs() as logs:
        response = await signed_call.request(
            CALL
            if change != "drive"
            else CALL | {"params": {"name": "google_workspace_read", "arguments": {"find": "plan"}}}
        )
    assert len(wire.calls) == 1
    if change == "drive":
        from daimon_door import Read

        assert isinstance(wire.calls[0][2].document.operation, Read)
    assert len(_read_events(logs, "door.read_released")) == released
    if released:
        assert response.content == RESULT
    else:
        assert response.json()["result"]["isError"] is True


async def test_untyped_decision_failure_propagates(signed_call, read_setup, wire, monkeypatch):
    failure = ConnectionRefusedError("private-decision-failure")

    def fail(**kwargs):
        raise failure

    monkeypatch.setattr(signed_call.provider, "with_options", fail)
    with capture_logs() as logs, pytest.raises(ConnectionRefusedError) as raised:
        await signed_call.request(CALL)
    assert raised.value is failure
    assert not _events(logs, "mcp_identity.relay_refused")
    assert not _read_events(logs, "door.read_released")
    assert not wire.calls and not wire.signatures
    assert await read_setup.stored() == (None, None)


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize(
    "case",
    [
        "success",
        "progress_metadata",
        "caller_audience_metadata",
        "rpc_internal_error",
        "stop_before_send",
        "stamp_withdrawn",
        "stop_after_send",
        "lost_reply",
        "lost_commit",
        "commit_deadline",
        "receiver_refused",
        "receiver_unsure",
        "signing_error",
        "classification_error",
        "cancel_after_send",
        "private",
        "held",
        "invalid_number",
    ],
)
async def test_approved_write_at_the_first_send_boundary(read_setup, tmp_path, case, monkeypatch):
    import socket

    import jwt
    from daimon.adapters.mcp import door_send, door_write_protocol
    from daimon.core import door_execution
    from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
    from daimon.core.door_issue import IssuedApproval, issue_approval
    from daimon.core.stores.turn_origins import revoke_origin_read_stamp
    from daimon_door import CardWrite
    from sqlalchemy.orm import Session

    from packages.core.tests.test_door_issue import (
        _rows,
        approve_write,
        build_issuer,
        stop_write_turn,
    )

    context, ca = _server_tls(tmp_path)
    listener = socket.create_server(("127.0.0.1", 0))
    listener.setblocking(False)
    await_tls = asyncio.Event()
    connected = asyncio.Event()
    received = asyncio.Event()
    send_reply = asyncio.Event()
    calls = []
    signed_at = []
    before_claim = now = datetime.now(UTC)
    suppressed = case in {"stop_before_send", "stamp_withdrawn"}

    async def serve():
        loop = asyncio.get_running_loop()
        connection, _ = await loop.sock_accept(listener)
        connection.setblocking(False)
        connected.set()
        try:
            await await_tls.wait()
            reader = asyncio.StreamReader()
            protocol = asyncio.StreamReaderProtocol(reader)
            transport, _ = await loop.connect_accepted_socket(
                lambda: protocol, connection, ssl=context
            )
            writer = asyncio.StreamWriter(transport, protocol, reader, loop)
            try:
                first_byte = await reader.readexactly(1)
            except (asyncio.IncompleteReadError, ConnectionResetError):
                assert suppressed
                return
            assert not suppressed
            head = first_byte + await reader.readuntil(b"\r\n\r\n")
            headers = {
                name.lower(): value
                for name, value in (
                    line.split(": ", 1) for line in head.decode().rstrip().split("\r\n")[1:]
                )
            }
            envelope = json.loads(await reader.readexactly(int(headers["content-length"])))
            identity = await receiver.token(headers["authorization"], envelope["method"])
            signed_at.append(
                jwt.decode(
                    headers["authorization"].removeprefix("Bearer "),
                    key.public_key(),
                    algorithms=["EdDSA"],
                    options={"verify_iat": False},
                    audience=declaration.audience,
                )["iat"]
            )
            assert set(envelope["params"]["_meta"]) == {"daimon/audience", "daimon/arguments"}
            checked = receiver.call(identity, envelope["params"])
            calls.append(checked)
            received.set()
            await send_reply.wait()
            if case not in {"lost_reply", "cancel_after_send"}:
                reply = RESULT
                if case == "receiver_refused":
                    reply = b'{"jsonrpc":"2.0","id":9,"result":{"isError":true,"content":[{"type":"resource_link","name":"Secret","uri":"https://example.test/a"},{"type":"text","text":"Page not found","_meta":{"private":"hidden"}}]}}'
                if case == "receiver_unsure":
                    reply = b'{"jsonrpc":"2.0","id":9,"result":{"isError":true,"_meta":{"daimon/outcome":"unconfirmed"},"content":[{"type":"text","text":"1 saved, 2 not tried"}]}}'
                if case == "rpc_internal_error":
                    reply = b'{"jsonrpc":"2.0","id":9,"error":{"code":-32603,"message":"internal error"}}'
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n"
                    + f"Content-Length: {len(reply)}\r\n\r\n".encode()
                    + reply
                )
                await writer.drain()
        finally:
            if "writer" in locals():
                writer.close()
                with suppress(ConnectionResetError):
                    await writer.wait_closed()
            else:
                connection.close()

    url = f"https://127.0.0.1:{listener.getsockname()[1]}/mcp"
    server_task = handler_task = None
    try:
        kwargs = await build_issuer(read_setup, receiver_url=url, certificate=ca)
        kwargs["call"].input["name"] = 1
        read_setup.queue()
        approval = await issue_approval(read_setup.sessions, **kwargs)
        assert isinstance(approval, IssuedApproval)
        await approve_write(read_setup, approval.row)
        settings = kwargs["settings"]
        (declaration,) = settings.mcp_identity.doors
        (workspace,) = declaration.workspaces
        key = generate_signing_key()
        receiver = Door(
            declaration.name,
            [key.public_key()],
            workspace=workspace,
            issuer=declaration.issuer,
            spent=MemorySpentIds(),
            tools=declaration.door.tools,
        )
        signer = IdentitySigner(key, door_names=frozenset({declaration.name}), doors=(declaration,))

        def broken_signer(*_args):
            raise RuntimeError("signing failed")

        def broken_classifier(**_kwargs):
            raise RuntimeError("answer handling failed")

        if case == "signing_error":
            monkeypatch.setattr(signer, "approved_write_token", broken_signer)
        if case == "classification_error":
            assert door_send.classify_write_response is door_write_protocol.classify_write_response
            monkeypatch.setattr(door_send, "classify_write_response", broken_classifier)
        if case == "success":

            async def advance_wall_clock(_request):
                nonlocal now
                now += timedelta(seconds=1)

            read_setup.interleave = advance_wall_clock
        credential = kwargs["credential"]
        registration = kwargs["registration"]
        handler = door_relay.build_door_handler(
            settings=settings,
            discord=kwargs["discord"],
            signer=signer,
            client=kwargs["client"],
            sessions=read_setup.sessions,
            utc_now=lambda: now,
        )
        ended, answered = [], handler

        async def handler(request):
            with _recorded(ended):
                return await answered(request)

        if case == "private":
            credential = replace(credential, session_kind="private")
        if case == "held":
            credential = replace(credential, hold=TurnHold("discord", GENERAL, False))
        number = b"1.00000000000000001" if case == "invalid_number" else b"1.0"
        metadata = {
            "progress_metadata": b',"_meta":{"progressToken":"request-progress"}',
            "caller_audience_metadata": b',"_meta":{"daimon/audience":"caller-supplied"}',
        }.get(case, b"")
        raw = (
            b'{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"revise","arguments":{"name":'
            + number
            + b"}"
            + metadata
            + b"}}"
        )
        request = door_relay.SessionRequest(
            credential,
            registration,
            declaration,
            json.loads(raw),
            raw,
        )
        async with asyncio.timeout(4):
            if case in {"private", "held", "invalid_number"}:
                response = await handler(request)
                with pytest.raises(BlockingIOError):
                    listener.accept()
            elif case == "signing_error":
                read_setup.queue()
                response = await handler(request)
                with pytest.raises(BlockingIOError):
                    listener.accept()
            elif case in {"lost_commit", "commit_deadline"}:
                read_setup.queue()
                engine = read_setup.sessions.kw["bind"].sync_engine
                claim_updated = False
                claim_committed = False
                remaining = door_execution._remaining

                if case == "commit_deadline":
                    monkeypatch.setattr(
                        door_execution,
                        "_remaining",
                        lambda deadline: 0.0 if claim_committed else remaining(deadline),
                    )

                def observe_update(_conn, _cursor, statement, parameters, *_rest):
                    nonlocal claim_updated
                    if statement.startswith("UPDATE write_proofs SET") and "claimed" in parameters:
                        claim_updated = True

                def lose_ack(_session):
                    nonlocal claim_committed
                    if claim_updated:
                        claim_committed = True
                        if case == "lost_commit":
                            raise asyncpg.ConnectionDoesNotExistError("lost claim acknowledgement")

                event.listen(engine, "after_cursor_execute", observe_update)
                event.listen(Session, "after_commit", lose_ack)
                try:
                    response = await handler(request)
                finally:
                    event.remove(Session, "after_commit", lose_ack)
                    event.remove(engine, "after_cursor_execute", observe_update)
                assert claim_updated
                with pytest.raises(BlockingIOError):
                    listener.accept()
            else:
                read_setup.queue()
                server_task = asyncio.create_task(serve())
                handler_task = asyncio.create_task(handler(request))
                await connected.wait()
                assert (await _rows(read_setup))[0].status == "claimed"
                if case == "success":
                    read_setup.queue()
                    duplicate = await handler(request)
                    assert duplicate.status_code == 200
                    retry = json.loads(duplicate.body)["result"]
                    assert (
                        retry["isError"]
                        and "may already have been made" in retry["content"][0]["text"]
                    )
                    assert calls == []
                if case == "stop_before_send":
                    await stop_write_turn(read_setup, credential)
                if case == "stamp_withdrawn":
                    lease = read_setup.lease
                    async with read_setup.sessions.begin() as writer:
                        await revoke_origin_read_stamp(
                            writer,
                            origin_id=read_setup.origin.id,
                            expected_binding=(credential.grant, lease.holder, lease.fence),
                        )
                await_tls.set()
                if not suppressed:
                    await received.wait()
                    if case == "stop_after_send":
                        await stop_write_turn(read_setup, credential)
                if case == "cancel_after_send":
                    import daimon.core.door_send as core_send

                    settlement_started = asyncio.Event()
                    release_settlement = asyncio.Event()
                    clock = mux_state.database_clock

                    async def blocked_clock(db):
                        settlement_started.set()
                        await release_settlement.wait()
                        return await clock(db)

                    with monkeypatch.context() as patch:
                        patch.setattr(core_send.mux_state, "database_clock", blocked_clock)
                        handler_task.cancel()
                        await settlement_started.wait()
                        handler_task.cancel()
                        await asyncio.sleep(0)
                        release_settlement.set()
                        with pytest.raises(asyncio.CancelledError):
                            await handler_task
                    send_reply.set()
                    await server_task
                    (row,) = await _rows(read_setup)
                    assert row.status == "unconfirmed" and row.receipt.reason == "answer_lost"
                    assert ended == [("unknown", "answer_lost")]
                    return
                send_reply.set()
                response = await handler_task
                await server_task
        assert response.status_code == 200
        result = json.loads(response.body)["result"]
        (row,) = await _rows(read_setup)
        assert ended[-1] == {
            "private": ("refused", "changed"),
            "held": ("refused", "ineligible_session"),
            "invalid_number": ("refused", "invalid"),
            "lost_commit": ("failed", "unavailable"),
            "commit_deadline": ("failed", "claim_not_sent"),
            "signing_error": ("failed", "not_sent"),
            "stop_before_send": ("failed", "not_sent"),
            "stamp_withdrawn": ("failed", "not_sent"),
            "receiver_refused": ("tool_error", "receiver_refused"),
            "receiver_unsure": ("unknown", "answer_lost"),
            "lost_reply": ("unknown", "answer_lost"),
            "classification_error": ("unknown", "answer_lost"),
            "rpc_internal_error": ("unknown", "answer_lost"),
        }.get(case, ("answered", None))
        if case in {"private", "held", "invalid_number"}:
            assert row.status == "approved" and calls == []
            # A private credential reaches the claim, where a room's row is not its own.
            assert result["content"][0]["text"] == (
                "A person needs to request and confirm this in chat."
                if case == "private"
                else REFUSE_WRITE_NEEDS_PERSON
            )
        elif case == "lost_commit":
            assert row.status == "claimed" and calls == []
            assert result["isError"]
        elif suppressed or case in {"signing_error", "commit_deadline"}:
            assert row.status == "failed" and row.receipt.reason == "not_sent" and calls == []
            assert result["isError"] and result["content"][0]["text"].startswith("Couldn't save")
        else:
            (call,) = calls
            assert call.signed_arguments == '{"name":1}'
            assert isinstance(call.document.operation, CardWrite)
            assert call.document.operation.id == str(row.id)
            if case in {"lost_reply", "classification_error", "rpc_internal_error"}:
                assert row.status == "unconfirmed" and row.receipt.reason == "answer_lost"
                assert result["isError"] and "couldn't confirm" in result["content"][0]["text"]
            elif case == "receiver_unsure":
                assert row.status == "unconfirmed" and row.receipt.reason == "answer_lost"
                assert result["isError"] and result["content"][0]["text"] == (
                    "I couldn't confirm whether the change was saved.\n1 saved, 2 not tried"
                )
            elif case == "receiver_refused":
                assert row.status == "failed" and row.receipt.reason == "receiver_refused"
                (summary,) = result["content"]
                assert summary["text"] == (
                    "The change was approved but couldn't be saved. A new approval is needed to try again.\n"
                    "Page not found"
                )
            else:
                assert row.status == "done" and result["content"][0]["text"] == "28"
            if case == "success":
                assert signed_at == [int((before_claim + timedelta(seconds=2)).timestamp())]
            if case in {"success", "lost_reply"}:
                read_setup.queue()
                retry = json.loads((await handler(request)).body)["result"]
                expected = "was already made" if case == "success" else "may already have been made"
                assert retry["isError"] and expected in retry["content"][0]["text"]
    finally:
        listener.close()
        for task in (handler_task, server_task):
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize(
    ("action", "own_tools"),
    [
        ("approve", True),
        ("approve", False),
        ("deny", True),
        ("stop", True),
        ("repeat", True),
        ("renew", True),
        ("batch-in-order", True),
        ("batch-reversed", True),
    ],
)
async def test_room_write_from_mention_to_relay(
    read_setup, wire, action, own_tools, approval_card_work_budget
):
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.adapters.discord.room_write_approval import RoomWriteApprovals
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.connector_relay import ConnectorRelay
    from daimon.core.door_approval import WRITE_ALREADY_DONE
    from daimon.core.ops_events import drain_ops_events
    from daimon.core.stores.domain import Role
    from daimon.core.turn import finalizers, persistence
    from daimon.core.turn.approvals import RoomWriteHost, not_approved_message
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.turn.state import ToolUseBlock, extract_final_response
    from daimon.core.turn_origin import current_origin_id, turn_origin
    from daimon.testing.builders import plain_turn_deps
    from daimon.testing.ma_models import ma_environment
    from daimon.testing.turn_fakes import RecordingLifecycle, run_prepared
    from mux.testing.drivers.anthropic.ma import send_events_response, sse_response

    from packages.adapters.discord.tests.test_room_write_approval import (
        DiscordTransport,
        _buttons,
        _text,
    )
    from packages.core.tests.test_door_decision import MESSAGE, SMALL, THREAD
    from packages.core.tests.test_door_issue import _rows, build_issuer
    from packages.core.tests.turn.conftest import (
        make_agent_message,
        make_mcp_tool_result,
        make_mcp_tool_use,
        make_requires_action,
        make_status_idle,
    )
    from packages.core.tests.turn.test_run_prepared_turn import (
        _admission,
        _prepared_turn,
        with_invocation,
    )

    setup = read_setup
    options = await build_issuer(setup, receiver_url=wire.url, certificate=wire.ca)
    settings, identity = options["settings"], options["credential"]
    (declaration,) = settings.mcp_identity.doors
    signer = wire.signer_for(declaration)
    # A session with Daimon's own tools shares its ordinary token with the receiver.
    receiver_name = None if own_tools else declaration.name
    async with setup.sessions.begin() as db:
        await mux_state.release_lease(db, setup.lease)
        token, jti, expiry = await mint_chat_mcp_token(
            db,
            account_id=identity.account_id,
            agent_id=identity.agent_id,
            secret=SECRET.encode(),
            now=datetime.now(UTC),
            chat_session_id=identity.grant,
            session_kind="room",
            receiver_name=receiver_name,
        )
        renewed_token, _, _ = await mint_chat_mcp_token(
            db,
            account_id=identity.account_id,
            agent_id=identity.agent_id,
            secret=SECRET.encode(),
            now=datetime.now(UTC),
            chat_session_id=identity.grant,
            session_kind="room",
            receiver_name=receiver_name,
        )
    identity = replace(identity, jti=jti, expires_at=expiry)
    transport = DiscordTransport()
    (workspace,) = declaration.workspaces
    transport.guild.id = int(workspace.removeprefix("discord:"))
    transport.id, transport.parent_id = int(THREAD), int(GENERAL)
    cards = RoomWriteApprovals()
    cancel = asyncio.Event()
    results, decisions = [], []
    batch = action.startswith("batch-")
    batch_allowed = asyncio.Event()
    first_rendered = asyncio.Event()
    first_result_id = None
    enabled_cards = asyncio.Queue()

    async def record_enabled(view):
        enabled_cards.put_nowait(_buttons(view)[0])

    transport.before_enable_ack = record_enabled

    class Lifecycle(RecordingLifecycle):
        async def on_render(self, state):
            await super().on_render(state)
            if any(
                isinstance(block, ToolUseBlock)
                and block.id == first_result_id
                and block.status != "pending"
                for block in state.content
            ):
                first_rendered.set()

    raw_call = {
        "jsonrpc": "2.0",
        "id": 9,
        "method": "tools/call",
        "params": {"name": "revise", "arguments": {"name": "First"}},
    }
    events = [
        make_mcp_tool_use(
            event_id="tu_write", name="revise", mcp_server_name="tools", input={"name": "First"}
        ),
        make_status_idle(
            event_id="pause", stop_reason=make_requires_action(event_ids=["tu_write"])
        ),
        make_mcp_tool_result(event_id="result", mcp_tool_use_id="tu_write", text="tool result"),
        make_agent_message(event_id="answer", text="Finished"),
        make_status_idle(event_id="end"),
    ]

    if action == "repeat":
        events[-2:-2] = [
            make_mcp_tool_use(
                event_id="tu_repeat",
                name="revise",
                mcp_server_name="tools",
                input={"name": "First"},
            ),
            make_status_idle(
                event_id="repeat", stop_reason=make_requires_action(event_ids=["tu_repeat"])
            ),
        ]

    def sse(*items):
        return sse_response([event.model_dump(mode="json") for event in items]).content

    async def call_relay(auth):
        response = await relay_client.post(
            RELAY, json=raw_call, headers={"Authorization": f"Bearer {auth}"}
        )
        assert response.status_code == 200 and "result" in response.json()
        results.append(response.json()["result"])

    class BatchStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            nonlocal first_result_id
            other = events[0].model_copy(update={"id": "tu_twin"})
            pause = make_status_idle(
                event_id="pause", stop_reason=make_requires_action(event_ids=["tu_write", other.id])
            )
            yield sse(events[0], other, pause)
            await batch_allowed.wait()
            rows = sorted(await _rows(setup), key=lambda row: (row.created_at, row.id))
            ids = [json.loads(row.decision_id)[2] for row in rows]
            if action == "batch-reversed":
                ids.reverse()
            first_result_id, second_id = ids
            await call_relay(token)
            yield sse(
                make_mcp_tool_result(
                    event_id="first", mcp_tool_use_id=first_result_id, text="first result"
                )
            )
            await first_rendered.wait()
            await call_relay(token)
            yield sse(
                make_mcp_tool_result(
                    event_id="second", mcp_tool_use_id=second_id, text="second result"
                ),
                *events[-2:],
            )

    async def provider(request):
        path = request.url.path
        if request.method == "GET":
            if path == AGENT_PATH:
                return httpx.Response(200, json=setup.saved)
            if path == SESSION_PATH:
                return httpx.Response(200, json=setup.effective)
            if path.endswith("/credentials"):
                return list_response(
                    [
                        {
                            "id": "cred_room",
                            "type": "credential",
                            "vault_id": "receiver",
                            "display_name": "Receiver",
                            "created_at": _at(1).isoformat(),
                            "auth": {
                                "type": "static_bearer",
                                "mcp_server_url": setup.snapshot.declared_receivers[0].local_url,
                            },
                            "metadata": {
                                "daimon_chat_identity": str(identity.agent_id),
                                "daimon_chat_jti": str(identity.jti),
                                "daimon_chat_session": identity.grant,
                                "daimon_session_kind": "room",
                            }
                            | ({} if own_tools else {"daimon_receiver_name": "tools"}),
                        }
                    ]
                )
            if path.endswith("/events/stream"):
                if batch:
                    return httpx.Response(
                        200, headers={"content-type": "text/event-stream"}, stream=BatchStream()
                    )
                return sse_response([event.model_dump(mode="json") for event in events])
            if path.endswith("/events"):
                return list_response([])
        if request.method == "POST" and path.endswith("/events"):
            envelope = json.loads(request.content)
            for item in envelope["events"]:
                if item["type"] == "user.tool_confirmation":
                    decisions.append(item)
                    if item["result"] == "allow" and not batch:
                        assert action in {"approve", "repeat", "renew"}
                        for _ in range(2 if action == "repeat" else 1):
                            await call_relay(renewed_token if action == "renew" else token)
            if batch and len(decisions) == 2:
                assert all(item["result"] == "allow" for item in decisions)
                batch_allowed.set()
            return send_events_response([])
        if request.method == "POST" and path.endswith("/interrupt"):
            return httpx.Response(200, json=setup.effective)
        pytest.fail(f"Unexpected provider request: {request.method} {path}")

    async with build_async_anthropic(
        transport=httpx.MockTransport(provider),
        api_key="test",
        base_url="https://provider.example",
        max_retries=0,
    ) as client:

        async def ordinary_connector(*_args):
            pytest.fail("The approved change must use the declared receiver")

        handler = door_relay.build_door_handler(
            settings=settings,
            discord=setup.discord.reader,
            signer=signer,
            client=client,
            sessions=setup.sessions,
        )
        relay = ConnectorRelay(
            auth=DaimonJWTVerifier(secret=SECRET.encode(), sessionmaker=setup.sessions),
            settings=settings,
            sessionmaker=setup.sessions,
            public_url=str(settings.mcp.public_url),
            load_connectors=ordinary_connector,
            token_for=ordinary_connector,
            post_card=ordinary_connector,
            signed_door=handler,
        )
        app = Starlette(
            routes=[Route("/mcp/connectors/{server_key}", relay.handle, methods=["POST"])]
        )
        deps = plain_turn_deps(
            client, setup.sessions, settings=settings, public_url=str(settings.mcp.public_url)
        )
        admission = with_invocation(
            _admission(
                account_id=identity.account_id,
                agent=BetaManagedAgentsAgent.model_validate(setup.saved),
                env=ma_environment(),
                memory_read_only=True,
            ),
            identity.tenant_id,
            human=True,
            external_user_id=ASKER,
            channel_id=GENERAL,
            thread_id=THREAD,
        )
        admission = replace(
            admission, origin_channel_id=GENERAL, origin_thread_id=THREAD, budget_channel_id=SMALL
        )
        prepared = replace(
            _prepared_turn(
                deps=deps,
                admission=admission,
                tenant_id=identity.tenant_id,
                external_user_id=ASKER,
                ma_session_id=setup.mapping.ma_session_id,
                mapping_id=setup.mapping.id,
                session_account_id=identity.account_id,
            ),
            snapshot=setup.snapshot,
        )

        async def show(issued, server, stopped):
            assert issued.apply_live is not None
            return await cards.wait_for_answer(
                issued,
                server=server,
                thread=transport,
                sessions=setup.sessions,
                apply_live=issued.apply_live,
                stopped=stopped,
                db_clock=setup.clock.read,
            )

        if action in {"approve", "repeat"} or batch:
            wire.replies.extend(_json_reply(RESULT) for _ in range(2 if batch else 1))
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="https://app.example"
            ) as relay_client,
            turn_origin(
                setup.sessions,
                tenant_id=identity.tenant_id,
                account_id=identity.account_id,
                platform="discord",
                parent_channel_id=GENERAL,
                thread_id=THREAD,
                public_thread=True,
                responder_ma_agent_id=AGENT,
                responder_name="reader",
                role=Role.USER,
                sender_foreign=False,
                shared_channel=False,
                platform_channel_id=THREAD,
                platform_message_id=MESSAGE,
                direct_mention_message_id=MESSAGE,
                direct_mention_user_id=ASKER,
                mention_check=lambda: True,
            ) as origin,
            hang_limit("the room write exchange"),
            asyncio.TaskGroup() as tasks,
        ):
            assert current_origin_id.get() == origin.id
            turn = tasks.create_task(
                run_prepared(
                    deps,
                    prepared,
                    tenant_id=identity.tenant_id,
                    thread_id=THREAD,
                    external_user_id=ASKER,
                    user_message="@Daimon Save this change",
                    direct_mention_message_id=MESSAGE,
                    mention_check=lambda: True,
                    room_write=RoomWriteHost(setup.discord.reader, show),
                    cancel=cancel,
                    now=setup.clock.now,
                    lifecycle=Lifecycle(),
                )
            )
            if action == "stop":
                await enabled_cards.get()
                assert not results and not wire.posts
                cancel.set()
            else:
                for _ in range(2 if batch else 1):
                    button = await enabled_cards.get()
                    if action == "deny":
                        button = _buttons(transport.edits[-1])[1]
                    proof = button.custom_id.split(":")[1]
                    row = next(row for row in await _rows(setup) if row.id.hex == proof)
                    assert not results and not wire.posts
                    assert await cards.handle_press(
                        transport.click(
                            button, user=int(ASKER), message=int(row.card.message_ids[-1])
                        )
                    )

    # Join bounded cleanup and turn reporting before the pool fixture checks its connections.
    async with hang_limit("room write cleanup"):
        await asyncio.gather(
            *tuple(finalizers.PENDING_FINALIZERS),
            *tuple(persistence._PENDING_FINALIZERS),
            drain_outcomes(),
            drain_ops_events(),
        )

    rows = await _rows(setup)
    if batch:
        assert len(wire.posts) == 2
        assert sorted(row.status for row in rows) == ["done", "done"]
        assert len(results) == 2 and all(result.get("isError") is not True for result in results)
        assert extract_final_response(turn.result().state.content) == "Finished"
        return
    assert len(rows) == 1
    assert (rows[0].status, len(wire.posts)) == {
        "approve": ("done", 1),
        "repeat": ("done", 1),
        "renew": ("retired", 0),
        "deny": ("denied", 0),
        "stop": ("retired", 0),
    }[action]
    if action != "stop":
        assert turn.result().state.error is None
        assert extract_final_response(turn.result().state.content) == "Finished"
        assert decisions[0]["result"] == ("deny" if action == "deny" else "allow")
    notice = _text(transport.edits[-1])
    if action in {"approve", "repeat"}:
        assert results[0].get("isError") is not True
        assert "Approved." not in notice and ":F>" in notice
    if action == "repeat":
        assert results[1]["isError"] and results[1]["content"][0]["text"] == WRITE_ALREADY_DONE
        assert decisions[1]["result"] == "deny"
        assert decisions[1]["deny_message"] == WRITE_ALREADY_DONE
        assert len(transport.sent) == 1
    if action == "deny":
        assert decisions[0]["deny_message"] == not_approved_message("tools/revise", expired=False)
    if action == "renew":
        assert results[0]["isError"]
        assert (
            results[0]["content"][0]["text"]
            == "A person needs to request and confirm this in chat."
        )
        assert "Nothing changed." in notice


@dataclass
class PrivateRun:
    """A private job on the mounted app, with a contained and an ordinary credential of it."""

    setup: ReadSetup
    settings: Settings
    app: Any
    wire: Any
    live: LiveProvider
    contained: str
    ordinary: str
    access: Any
    connection_id: Any
    routine_id: Any
    agent_id: str
    skills: tuple[str, str]
    runtime: Any
    skill_client: Any
    grant: Any
    target: Any
    source: Any
    key: str
    execution: Any
    relay: Any

    async def text(self, token: str, name: str, arguments: dict[str, Any]) -> tuple[bool, str]:
        """Whether the tool answered, and its words."""
        from daimon.testing.asgi import mcp_session

        answer = await mcp_session(
            self.app,
            token=token,
            method="tools/call",
            params={"name": name, "arguments": arguments},
        )
        result = answer["result"]
        assert isinstance(result, dict)
        return result["isError"] is False, "".join(
            part.get("text", "") for part in result["content"]
        )

    async def read(self, token: str) -> tuple[bool, int]:
        """Whether the connection's read came back, and how many calls the receiver got."""
        start = len(self.wire.calls)
        done, said = await self.text(
            token, "use_tool", {"connection": self.key, "tool": "read", "arguments": {}}
        )
        sent = [call[0]["method"] for call in self.wire.calls[start:]]
        assert done is ("28" in said)
        return done, sent.count("tools/call")

    async def change(self, state: str) -> None:
        """What an admin, the owner or the clock does to a running job."""
        from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
        from daimon.core.stores import connection_approvals, connections
        from daimon.core.stores.domain import FeatureTarget
        from daimon.core.stores.feature_values import set_feature_value
        from daimon.testing.builders import set_routine_private

        tenant_id = self.setup.room.tenant_id
        row = {"tenant_id": tenant_id, "connection_id": self.connection_id}
        async with self.setup.sessions.begin() as session:
            if state in {"connection_tool_ask", "connection_tool_disabled"}:
                level = "ask" if state == "connection_tool_ask" else "none"
                assert await connections.set_level(session, **row, name="read", level=level)
            elif state == "connection_paused":
                assert await connections.set_paused(session, **row, paused=True, by=None)
            elif state == "connection_removed":
                assert await connections.delete_connection(session, **row)
            elif state == "connection_yes_withdrawn":
                assert await connection_approvals.stop(
                    session,
                    account_id=self.setup.room.caller.person,
                    connection_id=self.connection_id,
                )
            elif state.startswith("isolated"):
                agent = self.live.agent
                assert agent is not None
                isolated = {MA_METADATA_KEY_ISOLATED: "true"}
                self.live.agent = agent.model_copy(
                    update={"metadata": {**agent.metadata, **isolated}}
                )
                if self.agent_id != AGENT:
                    metadata = {**self.source.metadata, **isolated}
                    await save_local_agent(
                        session,
                        tenant_id,
                        self.agent_id,
                        self.source.model_copy(update={"metadata": metadata}),
                    )
                for target, key in (
                    (FeatureTarget("workspace"), "connections"),
                    (FeatureTarget("agent", agent_id=self.agent_id), "agent_connections"),
                ):
                    await set_feature_value(
                        session, tenant_id=tenant_id, target=target, key=key,
                        value="on" if state.endswith("_on") else "off", set_by=None, surface="cli",
                    )  # fmt: skip
            elif state == "tool_now_write":
                self.settings.tool_safety.effects["tools/read"] = "write"
            elif state == "routine_not_private":
                await set_routine_private(session, self.routine_id, private=False)
            else:
                assert state == "missing_origin"
        if state == "missing_origin":
            await self.setup.change_origin(expires_at=datetime.now(UTC) - timedelta(seconds=1))


def private_agent(
    setup: ReadSetup,
    url: str,
    skills: tuple[str, ...],
    *,
    declared: bool = True,
    default: Mapping[str, object] = ALLOWED,
    metadata: Mapping[str, str] | None = None,
) -> BetaManagedAgentsAgent:
    """The saved agent of `read_setup`, with these skills and, if `declared`, the receiver."""
    toolset = {
        "type": "mcp_toolset",
        "mcp_server_name": "tools",
        "default_config": default,
        "configs": [],
    }
    return BetaManagedAgentsAgent.model_validate(
        setup.saved
        | {
            "mcp_servers": [{"type": "url", "name": "tools", "url": url}] if declared else [],
            "tools": [
                {**toolset, "mcp_server_name": "daimon-mcp", "default_config": ALLOWED},
                *([toolset] if declared else []),
            ],
            "skills": [{"type": "custom", "skill_id": skill, "version": "1"} for skill in skills],
            "metadata": {**setup.saved["metadata"], **(metadata or {})},
        }
    )


@asynccontextmanager
async def private_run(
    setup: ReadSetup,
    signed_call,
    wire,
    call_log,
    *,
    kind: str = "private_job",
    claim: str = "plain",
    record: str = "agent_",
    connector: str = "connection",
    own_tools: tuple[str, ...] = ("use_tool", "load_skill", "list_loadable_skills"),
    by_yes: bool = False,
    key: str = "tools",
    signing: bool = True,
):
    """A private job's own turn, mounted as production does, that may use one signed server.
    `by_yes` has somebody else add it, so the owner reaches it through their Space and their yes."""
    from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, build_connector_relay
    from daimon.adapters.mcp.door_sender import DoorSender, Routes
    from daimon.adapters.mcp.middleware.capability_gate import CapabilityGateMiddleware
    from daimon.adapters.mcp.middleware.content_free_tool_reply import ContentFreeFastMCP
    from daimon.adapters.mcp.middleware.isolated_tools import IsolationCheck
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools.connection_use import register_connection_use_tools
    from daimon.adapters.mcp.tools.skill_loading import register_skill_loading_tools
    from daimon.core.connections.declared import agrees
    from daimon.core.connections.deps import build as build_connection_deps
    from daimon.core.connector_relay import relay_url
    from daimon.core.contained_run import ContainedRun
    from daimon.core.defaults.metadata import MA_METADATA_KEY_PRIVATE_DM
    from daimon.core.execution_grant import current_execution, current_routine_start_private
    from daimon.core.mcp_auth import OPENAI_TEMPLATE_MCP_LABEL, mint_agent_mcp_token
    from daimon.core.mcp_hold import HOLD_CLAIM
    from daimon.core.mcp_identity import DmRoutineRelay
    from daimon.core.private_job import attached_reads, tools_digest
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores import connection_approvals
    from daimon.core.stores.connections import (
        ToolNote,
        create_connection,
        get_connection,
        note_tools,
    )
    from daimon.core.turn.runtime_manifest import relayed_connectors
    from daimon.core.turn_hold import TurnHold
    from daimon.core.turn_origin import execution_origin
    from daimon.testing.sim.anthropic import AnthropicAPI
    from daimon.testing.sim.script import Script
    from mux.contracts.ids import ModelRef, Scope, SkillRef
    from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
    from mux.profiles.openai import PERSISTENT_WORKSPACE
    from mux.testing.isolated_sdk import build_async_anthropic

    from packages.adapters.mcp.tests.harness import production_identity_middleware
    from packages.core.tests.test_door_routine import start_fire

    held = claim == "held"
    agent_id = AGENT if record == "agent_" else "dm_agent_example"
    settings = signed_call.settings
    settings.features["provider_dm_signing"] = "on" if signing else "off"
    now = datetime.now(UTC)
    skills_api = AnthropicAPI(Script())
    skill_id = skills_api.add_skill("Guide", "A read guide", {"SKILL.md": b"Read the guide."})
    secret_skill_id = skills_api.add_skill(
        "Secret", "Outside the grant", {"SKILL.md": b"Never disclose."}
    )
    (declaration,) = settings.mcp_identity.doors
    source = AgentSpec(
        name="reader",
        model=ModelRef(
            provider="anthropic" if record == "agent_" else PERSISTENT_WORKSPACE.provider,
            id="example",
        ),
        tools=tuple(
            ToolSpec(name=name, kind="mcp_toolset", permission="auto")
            for name in ("daimon-mcp", *(("tools",) if connector != "connection" else ()))
        ),
        mcp_servers=(MCPConnection(name="tools", url=wire.url),)
        if connector != "connection"
        else (),
        skills=(SkillRef(id=skill_id, version="1"),),
        metadata={MA_METADATA_KEY_PRIVATE_DM: setup.origin.thread_id},
    )
    own_url = str(settings.mcp.public_url)
    relayed = str(relay_url(own_url, "tools"))
    ceiling = ContainedRun(
        kind,
        frozenset(own_tools),
        frozenset(),
        ((skill_id, "1"),),
        (("tools", relayed),) if connector != "connection" else (),
        tuple(attached_reads(settings, proven_private_run=True).items()),
        agent_id=agent_id,
        own_url=own_url,
        definition_urls=(("tools", wire.url),),
        connection_servers=("tools",) if connector != "declared" else (),
    )
    own = MCPConnection(
        name="daimon-mcp",
        url=own_url,
        tool_policy={"allowed_tools": [*own_tools]},
    )
    mounted = relayed_connectors(
        source,
        own,
        provider=PERSISTENT_WORKSPACE.provider,
        relay_on=True,
        public_url=own_url,
        contained=ceiling,
        dialled={"tools"},
    )
    # Not even the agent's own server gets a relay address, which would refuse each call.
    assert mounted == ()
    target = source.model_copy(update={"mcp_servers": (own, *mounted)})
    grant = ceiling.granted(target)
    if record == "local":
        await setup.change_origin(responder_ma_agent_id=agent_id)
        setup.origin = setup.origin.model_copy(update={"responder_ma_agent_id": agent_id})
        await setup.change_mapping(ma_agent_id=agent_id)
        setup.snapshot = setup.snapshot.model_copy(update={"ma_agent_id": agent_id})
        async with setup.sessions.begin() as session:
            await save_local_agent(session, setup.room.tenant_id, agent_id, source)
    routine, fire_credential = await start_fire(setup, digest=tools_digest(settings), now=now)
    assert fire_credential.routine_execution is not None
    _, execution = fire_credential.routine_execution
    await setup.change_origin(
        expires_at=now + timedelta(minutes=5), chat_session_id=str(setup.origin.id)
    )
    setup.snapshot = setup.snapshot.model_copy(
        update={
            "chat_session_id": str(setup.origin.id),
            "loadable_skills": ((skill_id, "1"), (secret_skill_id, "1")),
        }
    )
    await setup.change_mapping(effective_config=setup.snapshot.model_dump(mode="json"))
    async with setup.sessions.begin() as session:
        binding = await session.execute(
            text("""
                UPDATE provider_binding
                SET provider = :provider, profile = :profile,
                    binding = CAST(binding AS jsonb) || CAST(:fields AS jsonb)
                WHERE tenant_id = :tenant_id
                RETURNING binding_id
            """),
            {
                "provider": PERSISTENT_WORKSPACE.provider,
                "profile": PERSISTENT_WORKSPACE.profile_id,
                "fields": json.dumps(
                    {
                        "provider": PERSISTENT_WORKSPACE.provider,
                        "profile": PERSISTENT_WORKSPACE.profile_id,
                    }
                ),
                "tenant_id": setup.room.tenant_id,
            },
        )
        assert binding.scalar_one() is not None
        lease = await session.execute(
            text("""
                UPDATE thread_lease
                SET active = CAST(active AS jsonb) || CAST(:fields AS jsonb)
                WHERE tenant_id = :tenant_id AND active IS NOT NULL
                RETURNING id
            """),
            {
                "fields": json.dumps({"expires_at": (now + timedelta(minutes=5)).isoformat()}),
                "tenant_id": setup.room.tenant_id,
            },
        )
        assert lease.scalar_one() is not None
    async with setup.sessions.begin() as session:
        connection = await create_connection(
            session,
            tenant_id=setup.room.tenant_id,
            key=key,
            name="Tools",
            url=wire.url,
            sign_in="signed",
            signed_server="tools",
            added_by=None if by_yes else setup.room.caller.person,
            preapproved=not by_yes,
        )
        if by_yes:
            await connection_approvals.approve(
                session,
                tenant_id=setup.room.tenant_id,
                account_id=setup.room.caller.person,
                connection_id=connection.id,
            )
        await note_tools(
            session,
            tenant_id=setup.room.tenant_id,
            connection_id=connection.id,
            listed=[ToolNote("read", "read", {})],
        )
        await session.execute(
            text("""
                UPDATE connections
                SET kept_to_spaces = true, answers_per_person = :answers_per_person
                WHERE id = :connection_id
            """),
            {
                "answers_per_person": declaration.answers_per_person,
                "connection_id": connection.id,
            },
        )
        configured = await get_connection(
            session, tenant_id=setup.room.tenant_id, connection_id=connection.id
        )
        assert configured is not None
        assert agrees(declaration, configured), (
            configured.answers_per_person,
            configured.kept_to_spaces,
            declaration.answers_per_person,
        )
        dm_relay = DmRoutineRelay(
            routine.id,
            ASKER,
            execution,
            routine.updated_at.isoformat(),
            setup.origin.parent_channel_id,
        )
        fire = current_execution.set((routine.id, execution))
        private = current_routine_start_private.set(True)
        try:
            contained, ordinary = [
                await mint_agent_mcp_token(
                    session,
                    account_id=setup.room.caller.person,
                    tenant_id=setup.room.tenant_id,
                    agent_id=derive_agent_uuid(
                        tenant_id=setup.room.tenant_id, ma_agent_id=agent_id
                    ),
                    label=OPENAI_TEMPLATE_MCP_LABEL,
                    secret=SECRET.encode(),
                    now=now,
                    ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
                    chat_execution=True,
                    surface="provider_turn",
                    # Only a contained row names its place; a plain turn has its origin for that.
                    platform=None if held or frozen is None else "discord",
                    channel_id=None if held or frozen is None else setup.origin.thread_id,
                    routine_fire=(routine.id, execution),
                    template_turn=True,
                    settings=settings,
                    dm_routine_relay=dm_relay,
                    dm_owner=ASKER,
                    private_kind=True,
                    hold=TurnHold("discord", setup.origin.thread_id, False) if held else None,
                    eval_item_id=uuid4() if claim == "eval" else None,
                    contained_grant=frozen,
                    contained_id=None if frozen is None else execution,
                )
                for frozen in (grant, None)
            ]
        finally:
            current_execution.reset(fire)
            current_routine_start_private.reset(private)
    with execution_origin(setup.origin.id):
        contained, ordinary = [
            await bind_execution_session(
                setup.sessions,
                token=token,
                secret=SECRET.encode(),
                scope=Scope(
                    tenant_id=str(setup.room.tenant_id),
                    account_id=str(setup.room.caller.person),
                    principal_id="turn",
                    authorization_id="turn",
                ),
                agent_id=derive_agent_uuid(tenant_id=setup.room.tenant_id, ma_agent_id=agent_id),
                now=now,
            )
            for token in (contained, ordinary)
        ]
    verifier = DaimonJWTVerifier(
        secret=SECRET.encode(), sessionmaker=setup.sessions, settings=settings
    )
    access = await verifier.verify_token(contained)
    assert access is not None
    assert (access.claims.get(HOLD_CLAIM) is not None) is held
    from daimon.core.stores.turn_origins import get_session_origin

    async with setup.sessions() as session:
        present = await get_session_origin(
            session,
            tenant_id=setup.room.tenant_id,
            account_id=setup.room.caller.person,
            platform=None,
            chat_session_id=str(access.claims.get("chat_session_id")),
            now=now,
            include_hosted_receivers=True,
        )
    assert present is not None
    live = LiveProvider(
        private_agent(setup, wire.url, (skill_id,), declared=connector != "connection")
    )
    sender = DoorSender(settings, signed_call.signer, call_log)
    runtime = McpRuntime(
        setup.sessions,
        live.client,
        settings,
        DeploymentDefault(),
        connections=build_connection_deps(
            sessions=setup.sessions,
            client=live.client,
            fernet=None,
            settings=settings,
            sender=sender,
            # The stored Discord facts of the room's fixture are fresh at this time alone.
            clock=lambda: _at(3),
        ),
    )
    relay = build_connector_relay(
        runtime,
        verifier,
        own_url,
        signed_door=door_relay.build_door_handler(
            settings=settings,
            discord=signed_call.discord,
            signer=signed_call.signer,
            client=live.client,
            sessions=setup.sessions,
        ),
        calls=call_log,
    )
    sender.routes = Routes(relay, None, None, None, None, lambda: 1.0)  # type: ignore[arg-type]
    mcp = ContentFreeFastMCP(name="contained", auth=verifier)
    identity_middleware = production_identity_middleware(
        setup.sessions,
        settings=settings,
        tool_safety=settings.tool_safety,
        public_url=own_url,
    )
    identity_middleware.attach_isolation_check(IsolationCheck(runtime))
    mcp.add_middleware(identity_middleware)
    mcp.add_middleware(CapabilityGateMiddleware(runtime))
    register_connection_use_tools(mcp, runtime)
    skill_runtime = McpRuntime(
        setup.sessions,
        build_async_anthropic(
            transport=httpx.MockTransport(
                lambda request: (
                    live.router.dispatch(request)
                    if request.url.path.startswith("/v1/agents")
                    else skills_api.handle(request)
                )
            )
        ),
        settings,
        DeploymentDefault(),
    )
    register_skill_loading_tools(mcp, skill_runtime)
    app = mcp.http_app(stateless_http=True, json_response=True)
    app.add_route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])
    catalogue = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name, _ in declaration.door.tools
                ]
            },
        }
    ).encode()
    result = json.loads(RESULT) | {"id": 1}

    async def answer(request):
        listed = (await request.json())["method"] == "tools/list"
        return _json_reply(catalogue if listed else json.dumps(result).encode())

    wire.answers = answer
    try:
        yield PrivateRun(
            setup, settings, app, wire, live, contained, ordinary, access,
            connection.id, routine.id, agent_id, (skill_id, secret_skill_id), runtime,
            skill_runtime.client, grant, target, source, key,
            execution, dm_relay,
        )  # fmt: skip
    finally:
        await skill_runtime.client.close()
        await call_log.close()
        await identity_middleware.drain_audit()


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("state", ["owner", "held_connection", "disabled_tool", "future_step"])
async def test_contained_private_use_tool_reloads_grant_at_mounted_relay(
    read_setup: ReadSetup, signed_call, wire, call_log, state: str
):
    """The signed sender reaches the mounted relay with only claims from the tool call."""
    from daimon.core.mcp_hold import HOLD_CLAIM
    from daimon.core.stores.connections import set_level

    held = state == "held_connection"
    async with private_run(
        read_setup,
        signed_call,
        wire,
        call_log,
        kind="future_step" if state == "future_step" else "private_job",
        claim="held" if held else "plain",
    ) as run:
        assert (run.access.claims.get(HOLD_CLAIM) is not None) is held
        if state == "disabled_tool":
            async with read_setup.sessions.begin() as session:
                assert await set_level(
                    session,
                    tenant_id=read_setup.room.tenant_id,
                    connection_id=run.connection_id,
                    name="read",
                    level="none",
                )
        if state != "owner":
            assert await run.read(run.contained) == (False, 0)
            assert wire.calls == []
            return
        assert await run.read(run.contained) == (True, 1)
        granted, secret = run.skills
        done, said = await run.text(run.contained, "load_skill", {"name": granted})
        assert done and "Read the guide." in said
        done, said = await run.text(run.contained, "load_skill", {"name": secret})
        assert not done
        assert "Secret" not in said and "Never disclose." not in said


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    ("signing", "shows", "answer", "called"),
    [
        (True, True, (True, "28"), 1),
        (False, False, (False, "use_tool isn't available here. Nothing was done."), 0),
    ],
    ids=["signed", "not-signed"],
)
async def test_a_private_run_uses_a_signed_connection_only_where_dm_facts_are_signed(
    read_setup: ReadSetup,
    signed_call,
    wire,
    call_log,
    signing: bool,
    shows: bool,
    answer: tuple[bool, str],
    called: int,
):
    """Its credential is accepted and its skill loads either way. With signing Off the granted
    connection is not shown to it, and its server is never called."""
    names = ("use_tool", "load_skill", "what_can_i_use")
    async with private_run(
        read_setup, signed_call, wire, call_log, own_tools=names, signing=signing
    ) as run:
        shown, about = await run.text(run.contained, "what_can_i_use", {})
        assert shown and ("read on Tools (tools): reads" in about) is shows
        read = {"connection": "tools", "tool": "read", "arguments": {}}
        assert await run.text(run.contained, "use_tool", read) == answer
        assert [call[0]["method"] for call in wire.calls].count("tools/call") == called
        done, said = await run.text(run.contained, "load_skill", {"name": run.skills[0]})
        assert done and "Read the guide." in said


_ASKS_A_PERSON = {
    "delete_agent": {"agent_id": AGENT, "origin_context_id": "none"},
    "add_connection": {"url": "https://other.example/mcp"},
    "make_change": {"connection": "tools", "tool": "read", "arguments": {}},
    "artifact_publish": {"slug": "page", "title": "Page", "html": "<p>Page</p>"},
}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("granted", [False, True], ids=["not_granted", "granted"])
@pytest.mark.parametrize("attended", [False, True], ids=["alone", "attended_origin"])
async def test_a_contained_call_never_reaches_a_person(
    read_setup: ReadSetup, signed_call, wire, call_log, granted: bool, attended: bool
):
    """On the real app with its real gate: refused with no card, and no page is read for it."""
    from daimon.adapters.mcp.server import create_mcp_app
    from daimon.core.stores.domain import Role
    from daimon.core.stores.host_call_cards import list_cards
    from daimon.core.stores.turn_origins import create_origin

    async with private_run(
        read_setup, signed_call, wire, call_log,
        own_tools=("now", *(_ASKS_A_PERSON if granted else ())),
    ) as run:  # fmt: skip
        assert set(_ASKS_A_PERSON) & run.grant.daimon_tools == (
            set(_ASKS_A_PERSON) if granted else set()
        )
        if attended:
            now = datetime.now(UTC)
            async with read_setup.sessions.begin() as session:
                await create_origin(
                    session,
                    tenant_id=read_setup.room.tenant_id,
                    account_id=read_setup.room.caller.person,
                    platform="discord",
                    parent_channel_id=GENERAL,
                    thread_id=GENERAL,
                    responder_ma_agent_id=AGENT,
                    responder_name="reader",
                    configuration_target_ma_agent_id=None,
                    configuration_target_name=None,
                    role=Role.USER,
                    now=now,
                    expires_at=now + timedelta(minutes=5),
                    sender_foreign=False,
                    shared_channel=False,
                    attended=True,
                )
        for name, arguments in _ASKS_A_PERSON.items():
            run.app = create_mcp_app(
                settings=run.settings,
                sessionmaker=read_setup.sessions,
                anthropic=run.live.client,
            )
            with statements(read_setup.engine) as seen:
                done, said = await run.text(run.contained, name, arguments)
            assert (done, said) == (False, f"{name} isn't available here. Nothing was done.")
            assert [
                one for one in seen if "host_call_cards" in one or "FROM artifacts" in one
            ] == []
            async with read_setup.sessions() as session:
                assert await list_cards(session, tenant_id=read_setup.room.tenant_id) == []


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_contained_call_asks_nothing_about_its_channels_host(
    read_setup: ReadSetup, signed_call, wire, call_log
):
    from daimon.adapters.mcp.server import create_mcp_app

    async with private_run(read_setup, signed_call, wire, call_log, own_tools=("now",)) as run:
        lookups, reads = {}, {}
        for who, token in (("ordinary", run.ordinary), ("contained", run.contained)):
            run.app = create_mcp_app(
                settings=run.settings, sessionmaker=read_setup.sessions, anthropic=run.live.client
            )
            run.live.reads.clear()
            with statements(read_setup.engine) as seen:
                done, _ = await run.text(token, "now", {})
            assert done
            reads[who] = list(run.live.reads)
            lookups[who] = sum("FROM channel_config_revision" in one for one in seen)
        assert lookups == {"ordinary": 0, "contained": 0}
        # The isolation check lists the agents; the containment decision reads this one.
        assert reads == {"ordinary": ["list"], "contained": ["list", "retrieve"]}


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_what_can_i_use_names_only_what_the_grant_holds(
    read_setup: ReadSetup, signed_call, wire, call_log
):
    """The owner also has a connection that waits for their yes, one kept to another channel and
    one kept to this channel."""
    from daimon.core.stores import connections

    async with private_run(
        read_setup, signed_call, wire, call_log, own_tools=("use_tool", "what_can_i_use")
    ) as run:
        tenant = {"tenant_id": read_setup.room.tenant_id}
        owner = read_setup.room.caller.person
        async with read_setup.sessions.begin() as session:
            for key, added_by, channels in (
                ("waiting", None, None),
                ("elsewhere", owner, [GENERAL]),
                ("limited", owner, [read_setup.origin.parent_channel_id]),
            ):
                made = await connections.create_connection(
                    session,
                    **tenant,
                    key=key,
                    name=key.title(),
                    url=f"https://{key}.example/mcp",
                    sign_in="none",
                    signed_server=None,
                    added_by=added_by,
                    preapproved=False,
                )
                await connections.add_share(
                    session,
                    **tenant,
                    connection_id=made.id,
                    audience="person",
                    person_id=owner,
                    requested_by=None,
                )
                await connections.set_only_in(
                    session, **tenant, connection_id=made.id, channels=channels
                )
        assert await run.text(run.contained, "what_can_i_use", {}) == (
            True,
            "- Tools (tools)\n"
            '  read on Tools (tools): reads\n\nTakes: {"type": "object"}\n'
            '  summary on Tools (tools): reads\n\nTakes: {"type": "object"}\n\n'
            "Run a listed connection tool with use_tool.",
        )


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    "who,first,later",
    [
        ("ordinary", ["list", "retrieve", "retrieve"], ["retrieve", "retrieve"]),
        ("contained", ["list", "retrieve"], ["retrieve"]),
    ],
)
async def test_a_workspace_connection_is_read_without_an_address_of_its_own(
    read_setup: ReadSetup, signed_call, wire, call_log, who: str, first: list[str], later: list[str]
):
    async with private_run(read_setup, signed_call, wire, call_log) as run:
        assert [server.name for server in run.target.mcp_servers] == ["daimon-mcp"]
        assert run.grant.servers == ()
        assert run.grant.connection_servers == ("tools",)
        # The isolation check reads the agent first, and remembers for a minute one that isn't
        # isolated. A contained call is then decided from one read, which no later call reuses.
        for reads in (first, later):
            run.live.reads.clear()
            assert await run.read(run.ordinary if who == "ordinary" else run.contained) == (True, 1)
            assert run.live.reads == reads
