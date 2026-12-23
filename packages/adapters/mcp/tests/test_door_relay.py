"""Signed reads through the HTTP handler and an isolated receiver."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import ssl
import traceback
from collections import deque
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address
from threading import Timer
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
import pytest
from aiohttp import web
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.x509.oid import NameOID
from daimon.adapters.mcp import door_relay, door_transport
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE, ConnectorRelay
from daimon.core.config import DoorServer, Settings
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mcp_auth import (
    DoorAuthority,
    SessionCredential,
    bind_execution_session,
    mint_agent_mcp_token,
    mint_chat_mcp_token,
    mint_door_mcp_token,
)
from daimon.core.mcp_identity import IdentitySigner, RelayBinding, generate_signing_key
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import UnflushedReadState, mux_state
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.turn_origins import bind_origin_session
from daimon.core.turn_hold import TurnHold
from daimon.core.turn_origin import current_execution_origin_id
from daimon.testing.db import statements
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon_door import Door, MemorySpentIds
from mux.profiles.gemini import INLINE_REUSE
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.testing.drivers.anthropic.ma import MARouter, list_response
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from mux.testing.isolated_sdk import build_async_anthropic
from pydantic import BaseModel, SecretStr, ValidationError
from sqlalchemy import event, exc
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Mount, Route
from structlog.testing import capture_logs

from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import (
    ADDRESS,
    AGENT_PATH,
    NORTH,
    SECRET,
    SESSION_PATH,
    _open_north,
)
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_signed_evidence import AGENT, ASKER, GENERAL, _at, _tie_address
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

PATH = "/mcp-identity/tools"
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


async def test_live_discord_room_factory(read_setup):
    from daimon.adapters.mcp.server import create_mcp_app
    from daimon.core.mcp_identity import encode_seed

    setup = read_setup
    settings = setup.request["settings"]
    settings.mcp_identity.signing_key = SecretStr(encode_seed(generate_signing_key()))
    shared = []

    async def also_personal(request):
        """The personal entry point reads through the same reader: it joins this scan."""
        reader = app.state.decide_personal.keywords["discord"]
        setup.discord.server.hooks.clear()
        shared.append(asyncio.create_task(setup.discord.observe(reader=reader)))
        await asyncio.sleep(0)
        return httpx.Response(403, json={"code": 50013})

    setup.discord.server.hooks["members"] = also_personal
    app = create_mcp_app(
        settings=settings, sessionmaker=setup.sessions, anthropic=setup.request["client"]
    )
    headers = {"authorization": f"Bearer {setup.issued.token}"}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as http:
        refused = await http.post(PATH, json=CALL)
        assert (refused.status_code, refused.content) == (401, b"")
        assert setup.discord.bot_reads == 0 and not setup.script.requests

        settings.environment.name = "staging"
        setup.queue()
        response = await http.post(PATH, headers=headers, json=CALL)
        assert (response.status_code, response.content) == (200, GENERIC)
        assert setup.discord.bot_reads == 0, "a lane bot reads only its configured servers"

        settings.environment.name = ""
        setup.queue()
        response = await http.post(PATH, headers=headers, json=CALL)
    assert (response.status_code, response.content) == (200, GENERIC)
    assert await asyncio.gather(*shared) == ["bot_refused"]
    assert setup.discord.bot_reads == 1
    assert setup.discord.server.reads == {"guild": 1, "channels": 1, "threads": 1, "members": 1}
    assert await setup.stored() == (None, None)


class Entry:
    def __init__(
        self,
        settings,
        signer,
        *,
        discord=None,
        provider=None,
        sessions=None,
        token="rejected-bearer",
    ):
        self.settings = settings
        self.discord = discord
        self.signer = signer
        self.provider = provider
        self.sessions = sessions
        self.token = token
        self.resolver = new_resolver_cache()
        self.receives = []

    async def request(
        self,
        body=PING,
        *,
        path=PATH,
        prefix="",
        method="POST",
        headers=None,
        content=None,
        scope_changes=None,
        raise_app_exceptions=True,
        credential=None,
        **handler_options,
    ):
        handler = door_relay.build_door_handler(
            settings=self.settings,
            discord=self.discord,
            signer=self.signer,
            client=self.provider,
            resolver=self.resolver,
            sessions=self.sessions,
            **handler_options,
        )
        inner = Starlette(
            routes=[Route("/mcp-identity/{name:path}", handler, methods=["GET", "POST"])]
        )
        if credential is not None:

            async def relayed(request):
                served = door_relay.served_receiver(self.settings, "tools")
                raw = await request.body()
                return await handler(
                    door_relay.SessionRequest(credential, *served, json.loads(raw), raw)
                )

            inner = Starlette(routes=[Route(path, relayed, methods=["POST"])])
        mounted = Starlette(routes=[Mount(prefix, app=inner)]) if prefix else inner

        async def app(scope, receive, send):
            async def counted():
                message = await receive()
                self.receives.append(message)
                return message

            if scope_changes is None:
                await mounted(scope, counted, send)
            else:
                request = Request(
                    scope | {"path_params": {"name": "tools"}} | scope_changes, counted
                )
                response = await handler(request)
                await response(scope, counted, send)

        if headers is None:
            headers = {
                "authorization": f"Bearer {self.token}",
                "x-private": "private-client-header",
            }
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions),
            base_url="http://app.example",
        ) as client:
            return await client.request(
                method,
                prefix + path,
                headers=headers,
                json=body if content is None else None,
                content=content,
            )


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
        ca=ca, posts=[], calls=[], signatures=[], replies=deque(), receiver=None, failures=[]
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
            response = observed.replies.popleft()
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

        def signer_for(declaration):
            (workspace,) = declaration.workspaces
            observed.receiver = Door(
                declaration.name,
                [signing_key.public_key()],
                workspace=workspace,
                issuer=declaration.issuer,
                spent=MemorySpentIds(),
                tools=declaration.door.tools,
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
async def discovery(sessions, origin_clock, wire):
    settings = _settings(wire.url, ca=wire.ca)
    (registration,) = eligible_door_registrations(settings)
    (declaration,) = settings.mcp_identity.doors
    script = ScriptedTransport()

    async def respond(request):
        assert request.method == "GET" and request.content == b""
        assert request.headers["x-api-key"] == "test"
        response = script.dispatch(request)
        if state.on_lookup is not None:
            await state.on_lookup()
        return response

    async with origin_clock(_at(3)) as clock:
        async with sessions.begin() as writer:
            tenant = await make_tenant(writer, platform="discord", workspace_id="19")
            account = await make_account(writer, tenant=tenant)
            agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT)
            issued = await mint_door_mcp_token(
                writer,
                settings=settings,
                authority=DoorAuthority(
                    registration,
                    tenant.id,
                    account.id,
                    agent_id,
                    RelayBinding("reader", session_key=uuid4(), grant=str(uuid4())),
                    None,
                    frozenset(),
                ),
                jti=uuid4(),
                secret=DISCOVERY_SECRET.encode(),
                now=_at(1),
            )
        saved = ma_agent(id=AGENT, tenant_id=tenant.id, name="reader", model="example")
        async with build_async_anthropic(
            transport=httpx.MockTransport(respond),
            api_key="test",
            base_url="https://provider.example",
            max_retries=2,
        ) as provider:
            endpoint = Entry(
                settings,
                wire.signer_for(declaration),
                provider=provider,
                sessions=sessions,
                token=issued.token,
            )
            payload = saved.model_dump(mode="json")

            def queue(*, cold=False, status=200, **changes):
                response = (
                    list_response([payload | changes])
                    if cold and status == 200
                    else httpx.Response(status, json=payload | changes)
                )
                script.queue(ScriptedReply("GET", "/v1/agents" if cold else AGENT_PATH, response))

            state = SimpleNamespace(
                saved=saved,
                on_lookup=None,
                entry=endpoint,
                issued=issued,
                script=script,
                queue=queue,
                clock=clock,
                tenant=tenant,
                agent_id=agent_id,
            )
            yield state
            script.assert_consumed()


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
    assert registration.local_url == "https://app.example/mcp-identity/tools"
    async with setup.sessions.begin() as writer:
        setup.issued = await mint_door_mcp_token(
            writer,
            settings=settings,
            authority=replace(setup.issued.facts.authority, registration=registration),
            jti=uuid4(),
            secret=SECRET.encode(),
            now=_at(1),
        )
    mount = setup.snapshot.door_mount
    (slot,) = mount.slots
    slot = slot.model_copy(
        update={"digest": registration.digest, "first_jti": str(setup.issued.facts.jti)}
    )
    setup.snapshot = setup.snapshot.model_copy(
        update={"door_mount": mount.model_copy(update={"slots": (slot,)})}
    )
    await setup.change_mapping(effective_config=setup.snapshot.model_dump(mode="json"))
    setup.request.update(settings=settings, registration=registration, token=setup.issued.token)
    return Entry(
        settings,
        wire.signer_for(declaration),
        discord=setup.discord.reader,
        provider=setup.request["client"],
        sessions=setup.sessions,
        token=setup.issued.token,
    )


@pytest.mark.parametrize(
    ("case", "server"),
    [
        ("missing-name", None),
        ("unknown", None),
        ("slash", None),
        ("query", None),
        ("encoded", None),
        ("raw-path", None),
        ("method", None),
        ("ineligible", None),
        ("scoped", None),
        ("write-only", None),
        ("missing-secret", "tools"),
        ("short-secret", "tools"),
        ("signer-name", "tools"),
    ],
)
@pytest.mark.parametrize("prefix", ["", "/edge"])
async def test_door_handler_refuses_unavailable_routes_before_receiving(
    entry, case, server, prefix
):
    options = {
        "missing-name": {"scope_changes": {"path_params": {}}},
        "unknown": {"path": "/mcp-identity/unregistered-path-sentinel"},
        "slash": {"path": PATH + "/"},
        "query": {"path": PATH + "?query=1"},
        "encoded": {"path": "/mcp-identity/%74ools"},
        "raw-path": {"scope_changes": {"raw_path": None}},
        "method": {"method": "GET"},
    }.get(case, {})
    if case == "ineligible":
        entry.settings = _settings("https://app.example/mcp-identity/tools")
    elif case == "scoped":
        entry.settings = _settings(channel_scoped=True)
    elif case == "write-only":
        entry.settings = _settings(door={"tools": [["replace", "write"]]})
    elif case == "missing-secret":
        entry.settings.mcp.jwt_secret = None
    elif case == "short-secret":
        entry.settings.mcp.jwt_secret = SecretStr("é" * 15 + "x")
    elif case == "signer-name":
        entry.signer = IdentitySigner(generate_signing_key(), door_names=frozenset())

    with capture_logs() as logs:
        response = await entry.request(prefix=prefix, **options)
    assert (response.status_code, response.content) == (503, b"")
    assert not entry.receives
    _refusal(logs, 503, "receiver_not_ready", server)
    assert "unregistered-path-sentinel" not in repr(logs)


@pytest.mark.parametrize(
    "headers",
    [
        [],
        [("authorization", "Basic ignored")],
        [("authorization", "Bearer ")],
        [("authorization", "Bearer first"), ("authorization", "Bearer second")],
        [("authorization", "Bearer ab,cd")],
        [("authorization", "Bearer ab\tcd")],
        [("authorization", " Bearer extra")],
        [("authorization", "Bearer extra ")],
        [("authorization", "Bearer  extra")],
    ],
)
async def test_door_handler_requires_one_bearer(entry, headers):
    with capture_logs() as logs:
        response = await entry.request(CALL | {"params": {"name": ""}}, headers=headers)
    assert (response.status_code, response.content) == (401, b"")
    assert not entry.receives
    _refusal(logs, 401, "no_bearer")


@pytest.mark.parametrize("kind", ["invalid", "ordinary"])
async def test_rejected_discovery_credential_does_not_reach_provider(discovery, wire, kind):
    token = "rejected-bearer"
    if kind == "ordinary":
        authority = discovery.issued.facts.authority
        async with discovery.entry.sessions.begin() as writer:
            token, _, _ = await mint_chat_mcp_token(
                writer,
                account_id=authority.account_id,
                agent_id=authority.agent_id,
                secret=DISCOVERY_SECRET.encode(),
                now=_at(1),
            )
    with capture_logs() as logs:
        response = await discovery.entry.request(headers={"authorization": f"bEaReR {token}"})
    assert (response.status_code, response.content) == (401, b"")
    assert not wire.calls and not wire.signatures and not discovery.script.requests
    _refusal(logs, 401, "token_rejected")


@pytest.mark.parametrize("name", ["", "   ", " read", "read ", " read ", "\tread\n"])
@pytest.mark.parametrize("valid_bearer", [False, True])
async def test_door_handler_admits_the_body_once(discovery, wire, name, valid_bearer):
    endpoint = discovery.entry
    body = CALL | {"params": {"name": name}}
    if not valid_bearer:
        endpoint.token = "rejected-bearer"
    with capture_logs() as logs, statements(endpoint.sessions.kw["bind"]) as sql:
        response = await endpoint.request(body)
    assert not sql
    assert (response.status_code, response.content) == (400, b"")
    assert [(chunk["more_body"], bool(chunk["body"])) for chunk in endpoint.receives] == [
        (True, True),
        (False, False),
    ]
    assert not discovery.script.requests and not wire.signatures and not wire.calls
    _refusal(logs, 400, "malformed_request")


@pytest.mark.parametrize(
    ("case", "status", "receives"),
    [
        ("valid", 200, 3),
        ("protocol", 400, 2),
        ("metadata", 200, 2),
        ("malformed", 400, 2),
        ("declared-size", 413, 0),
        ("streamed-size", 413, 2),
    ],
)
async def test_admission_consumes_only_the_expected_body(
    discovery,
    wire,
    case,
    status,
    receives,
):
    endpoint = discovery.entry
    headers = {"authorization": f"Bearer {endpoint.token}"}
    body = LIST
    content = None
    if case == "valid":
        discovery.queue(cold=True)
        wire.replies.append(_json_reply(b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}'))

        async def chunks():
            yield b'{"jsonrpc":"2.0",'
            yield b'"id":9,"method":"tools/list"}'

        content = chunks()
    elif case == "protocol":
        headers["mcp-protocol-version"] = "unsupported"
    elif case == "metadata":
        body = LIST | {"params": {"_meta": {"daimon/audience": "caller-value"}}}
        discovery.queue(cold=True)
        # The simulated receiver refuses any `_meta` on a listing.
        wire.replies.append(_json_reply(b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}'))
    elif case == "malformed":
        body = CALL | {"params": {"name": 9}}
    elif case == "declared-size":
        headers["content-length"] = str(MAX_RESPONSE_BYTES + 1)
    elif case == "streamed-size":

        async def chunks():
            yield b" " * MAX_RESPONSE_BYTES
            yield b"x"
            pytest.fail("the over-limit chunk should end admission")

        content = chunks()
    with capture_logs() as logs:
        response = await endpoint.request(body, headers=headers, content=content)
    assert (response.status_code, response.content) == (
        status,
        b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}' if status == 200 else b"",
    )
    assert len(endpoint.receives) == receives
    assert len(wire.calls) == (1 if status == 200 else 0)
    assert not _read_events(logs, "door.read_signed")
    assert not _read_events(logs, "door.read_released")
    if status != 200:
        _refusal(logs, status, "request_too_large" if status == 413 else "malformed_request")


async def test_signed_size_includes_the_audience(signed_call, read_setup, wire):
    read_setup.queue()
    call = CALL | {
        "params": {"name": "read", "arguments": {"text": "x" * (MAX_RESPONSE_BYTES - 256)}}
    }
    with capture_logs() as logs:
        response = await signed_call.request(call)
    assert (response.status_code, response.content) == (413, b"")
    assert len(signed_call.receives) == 2
    assert len(wire.signatures) == 1 and not wire.calls
    assert await read_setup.stored() == (None, None)
    _refusal(logs, 413, "request_too_large")
    assert not _read_events(logs, "door.read_signed")
    assert not _read_events(logs, "door.read_released")


async def test_discovery_works_before_the_session_exists(discovery, wire):
    initialize = {
        "jsonrpc": "2.0",
        "id": 9,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {"roots": {"listChanged": True}},
            "clientInfo": {"name": "editor", "version": "1", "extra": "discard"},
        },
    }
    cases = [
        (
            initialize,
            _json_reply(
                b'{"jsonrpc":"2.0","id":9,"result":{"protocolVersion":"2025-06-18",'
                b'"serverInfo":{"name":"tools","version":"1","title":"private-title"},'
                b'"capabilities":{"tools":{"listChanged":true},"resources":{}},"instructions":"private"}}',
            ),
            200,
            b'{"jsonrpc":"2.0","id":9,"result":{"protocolVersion":"2025-06-18",'
            b'"capabilities":{"tools":{}},"serverInfo":{"name":"tools","version":"1"}}}',
        ),
        (
            PING,
            _json_reply(b'{"jsonrpc":"2.0","id":9,"result":{"private":true}}'),
            200,
            b'{"jsonrpc":"2.0","id":9,"result":{}}',
        ),
        (
            LIST,
            _json_reply(b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}'),
            200,
            b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}',
        ),
        (
            LIST,
            _json_reply(
                b'{"jsonrpc":"2.0","id":9,"result":{"tools":['
                b'{"name":"unlisted","inputSchema":{"type":"object"}},'
                b'{"name":"summary","inputSchema":{"type":"object","properties":'
                b'{"_meta":{"type":"string"}}}}]}}',
                headers={"Set-Cookie": "receiver=private-cookie"},
            ),
            200,
            b'{"jsonrpc":"2.0","id":9,"result":{"tools":[{"name":"summary",'
            b'"inputSchema":{"type":"object","properties":{"_meta":{"type":"string"}}}}]}}',
        ),
        (
            LIST,
            _json_reply(
                b'{"jsonrpc":"2.0","id":9,"result":{"tools":['
                b'{"name":"read","inputSchema":{"type":"object","_meta":{"private":true}}}]}}',
            ),
            502,
            b"",
        ),
        (
            LIST | {"id": "9"},
            _json_reply(PRIVATE_ERROR.replace(b'"id":9', b'"id":"9"')),
            200,
            b'{"jsonrpc":"2.0","id":"9","error":{"code":-32000,"message":"read failed"}}',
        ),
        *((NOTIFICATION, web.Response(status=status), status, b"") for status in (200, 202, 204)),
    ]
    engine = discovery.entry.sessions.kw["bind"]
    router = MARouter()
    router.add_agent(discovery.saved)
    discovery.script.router = router
    discovery.queue(cold=True)
    with capture_logs() as logs, statements(engine) as sql:
        for request, upstream, status, content in cases:
            wire.replies.append(upstream)
            response = await discovery.entry.request(
                request,
                prefix="/edge",
                headers={"authorization": f"bEaReR {discovery.entry.token}"},
            )
            assert (response.status_code, response.content) == (status, content)
            assert not {"mcp-session-id", "set-cookie", "location"} & response.headers.keys()
    assert len(wire.calls) == len(cases) == len(wire.signatures)
    assert all(document is None for document in wire.signatures)
    assert len({identity.token_id for _, identity, _ in wire.calls}) == len(cases)
    assert wire.calls[0][0]["params"] == {
        "protocolVersion": "2025-11-25",
        "capabilities": {},
        "clientInfo": {"name": "editor", "version": "1"},
    }
    assert not any(
        name in query.lower()
        for query in sql
        for name in ("turn_origins", "thread_sessions", "thread_leases")
    )
    assert [request.path for request in discovery.script.requests] == [
        "/v1/agents",
        *([AGENT_PATH] * (len(cases) - 1)),
    ]
    token_reads = [query.lower() for query in sql if "from mcp_tokens" in query.lower()]
    assert len(token_reads) == 2 * len(cases)
    assert sum("for share" in query for query in token_reads) == len(cases)
    assert not _read_events(logs, "door.read_signed")
    assert not _read_events(logs, "door.read_released")
    for secret in (discovery.entry.token, "private-cookie", "private-title", "private-error"):
        assert secret not in repr(logs)


async def _use_local_agent(discovery):
    from daimon.core.mux_backend import managed_agents, resource_scope

    from packages.core.tests.test_agent_record_routing import _agent_spec

    endpoint = discovery.entry
    authority = discovery.issued.facts.authority
    scope = resource_scope(tenant_id=str(authority.tenant_id), account_id=str(authority.account_id))
    creator = managed_agents(endpoint.provider, scope=scope, records=endpoint.sessions)
    agent = await creator.agents.create_owned(scope, _agent_spec("reader"), key="local-agent")
    async with endpoint.sessions.begin() as writer:
        issued = await mint_door_mcp_token(
            writer,
            settings=endpoint.settings,
            authority=replace(
                authority,
                agent_id=derive_agent_uuid(tenant_id=authority.tenant_id, ma_agent_id=agent.ref.id),
            ),
            jti=uuid4(),
            secret=DISCOVERY_SECRET.encode(),
            now=_at(1),
        )
    endpoint.token = issued.token
    return agent.ref.id


async def _warm_local_agent(discovery):
    agent_id = await _use_local_agent(discovery)
    discovery.queue(cold=True)
    warm = await discovery.entry.request()
    assert (warm.status_code, warm.content) == (200, GENERIC)
    return agent_id


async def _warm_discovery(discovery, wire):
    discovery.queue(cold=True)
    wire.replies.append(_json_reply(b'{"jsonrpc":"2.0","id":9,"result":{}}'))
    response = await discovery.entry.request()
    assert (response.status_code, response.content) == (
        200,
        b'{"jsonrpc":"2.0","id":9,"result":{}}',
    )
    wire.posts.clear()
    wire.calls.clear()
    wire.signatures.clear()


RELAY = "/mcp/connectors/tools"


def _session_credential(discovery, **changes):
    authority = discovery.issued.facts.authority
    return SessionCredential(
        **{
            "tenant_id": authority.tenant_id,
            "account_id": authority.account_id,
            "agent_id": authority.agent_id,
            "grant": authority.relay.grant,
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
    assert not discovery.script.requests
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


def _validation_error():
    class SavedRecord(BaseModel):
        name: str

    try:
        SavedRecord.model_validate({"name": None})
    except ValidationError as error:
        return error
    pytest.fail("the fixture must produce a validation error")


def _wrapped(error):
    return exc.StatementError("private-error-detail", None, None, error)


def _caused(error, cause):
    error.__cause__ = cause
    return error


def _contextual(error, context):
    error.__context__ = context
    return error


class _ServerCode(Exception):
    def __init__(self, code):
        super().__init__("private-error-detail")
        self.pgcode = code


def _repeated_group():
    shared = asyncpg.InterfaceError("test driver failure")
    return ExceptionGroup("failed", [shared, shared])


def _cyclic_statement():
    error = _wrapped(None)
    error.orig = error
    return error


_RESOLVER_FAILURES = {
    "dbapi": (lambda: exc.DBAPIError(None, None, ValueError()), 503),
    "disconnection": (exc.DisconnectionError, 503),
    "rollback": (exc.PendingRollbackError, 503),
    "pool-timeout": (exc.TimeoutError, 503),
    "postgres": (asyncpg.PostgresError, 503),
    "interface": (lambda: asyncpg.InterfaceError("test driver failure"), 503),
    "driver-internal": (lambda: asyncpg.InternalClientError("test driver failure"), 503),
    "connection-code": (lambda: _ServerCode("08006"), 503),
    "privilege-code": (lambda: _ServerCode("42501"), 503),
    "wrapped-driver": (lambda: _wrapped(asyncpg.InterfaceError("test driver failure")), 503),
    "adapter-cause": (lambda: _wrapped(_caused(ValueError(), _ServerCode("42501"))), 503),
    "all-database": (
        lambda: ExceptionGroup(
            "failed",
            [
                asyncpg.InterfaceError("test driver failure"),
                ExceptionGroup("failed", [exc.TimeoutError()]),
            ],
        ),
        503,
    ),
    "wrapped-database-group": (
        lambda: _wrapped(ExceptionGroup("failed", [_ServerCode("42501")])),
        503,
    ),
    "provider-timeout": (TimeoutError, 503),
    "os-error": (OSError, None),
    "unknown-connection": (ConnectionRefusedError, None),
    "value-error": (ValueError, None),
    "sa-invalid-request": (exc.InvalidRequestError, None),
    "missing-origin": (lambda: _wrapped(None), None),
    "wrapped-programming": (lambda: _wrapped(TypeError()), None),
    "wrapped-os": (lambda: _wrapped(OSError()), None),
    "programming-cause": (
        lambda: _caused(RuntimeError(), asyncpg.InterfaceError("test driver failure")),
        None,
    ),
    "programming-context": (
        lambda: _contextual(RuntimeError(), asyncpg.InterfaceError("test driver failure")),
        None,
    ),
    "mixed-group": (
        lambda: ExceptionGroup(
            "failed", [exc.TimeoutError(), ExceptionGroup("failed", [TypeError()])]
        ),
        None,
    ),
    "repeated-identity": (_repeated_group, None),
    "cyclic-wrapper": (_cyclic_statement, None),
    "wrapped-mixed-group": (
        lambda: _wrapped(
            ExceptionGroup("failed", [asyncpg.InterfaceError("test driver failure"), TypeError()])
        ),
        None,
    ),
    "cancelled": (asyncio.CancelledError, None),
    "cancelled-group": (
        lambda: BaseExceptionGroup(
            "cancel", [asyncio.CancelledError(), asyncpg.InterfaceError("test driver failure")]
        ),
        None,
    ),
    "validation": (_validation_error, 200),
    "unflushed": (UnflushedReadState, 200),
    "multiple-results": (exc.MultipleResultsFound, 200),
}


@pytest.mark.parametrize(
    ("case", "status", "reason"),
    [
        ("deleted", 200, "access"),
        ("moved", 200, "access"),
        ("archived", 200, "access"),
        ("renamed", 200, "access"),
        ("native", 200, "access"),
        ("invalid-id", 200, "access"),
        pytest.param(
            "malformed",
            200,
            "access",
            marks=pytest.mark.xfail(
                strict=True,
                raises=TypeError,
                reason="The provider adapter raises before returning the stored tool list.",
            ),
        ),
        ("unreadable-array", 200, "access"),
        ("provider", 503, "unavailable"),
        ("listing-400", 503, "unavailable"),
        ("listing-404", 503, "unavailable"),
        ("local-list", 503, "unavailable"),
        ("local-owns", 503, "unavailable"),
        ("local-retrieve", 503, "unavailable"),
        ("wrong-workspace", 401, "token_rejected"),
        ("wrong-name", 401, "token_rejected"),
        *(
            pytest.param(("resolver", factory), status, None, id=label)
            for label, (factory, status) in _RESOLVER_FAILURES.items()
        ),
    ],
)
async def test_discovery_requires_the_current_workspace_and_stored_agent(
    discovery,
    wire,
    monkeypatch,
    case,
    status,
    reason,
):
    if isinstance(case, tuple):
        await _check_resolver_failure(discovery, wire, monkeypatch, case[1], status)
        return
    endpoint = discovery.entry
    if case in ("wrong-workspace", "wrong-name"):
        from sqlalchemy import text

        if case == "wrong-workspace":
            async with endpoint.sessions.begin() as writer:
                await writer.execute(
                    text("UPDATE tenants SET external_id = '20' WHERE id = :id"),
                    {"id": discovery.tenant.id},
                )
        else:
            (declaration,) = endpoint.settings.mcp_identity.doors
            endpoint.settings = _settings(
                declaration.url, ca=declaration.ca_certificate, agents=["other-agent"]
            )

    elif case == "native":
        await _use_local_agent(discovery)
        discovery.queue(cold=True)
    elif case.startswith("local-"):
        operation = case.removeprefix("local-")
        if operation == "list":
            discovery.queue(cold=True)
        else:
            await _warm_local_agent(discovery)

        pool = endpoint.sessions.kw["bind"].pool
        connect = pool.connect
        attempts = 0
        checkouts = []

        def refuse():
            checkouts.append(tuple(request.path for request in discovery.script.requests))
            if operation == "list":
                raise ConnectionRefusedError()
            if operation == "owns":
                raise OSError()
            raise _wrapped(OSError())

        def checkout():
            nonlocal attempts
            attempts += 1
            # Verification opens the first connection. Retrieval follows ownership.
            if attempts == (3 if operation == "retrieve" else 2):
                refuse()
            return connect()

        monkeypatch.setattr(pool, "connect", checkout)
        with capture_logs() as logs:
            response = await endpoint.request(raise_app_exceptions=False)
        assert (
            checkouts,
            response.status_code,
            response.content,
            wire.signatures,
            wire.posts,
        ) == ([("/v1/agents",)], status, b"", [], [])
        _refusal(logs, status, reason)
        return
    elif case.startswith("listing-"):
        discovery.queue(cold=True, status=int(case.removeprefix("listing-")))
    elif case in ("deleted", "provider"):
        await _warm_discovery(discovery, wire)
        discovery.queue(status=404 if case == "deleted" else 503)
    else:
        await _warm_discovery(discovery, wire)
        changes = {
            "moved": {"metadata": {MA_METADATA_KEY_TENANT: str(uuid4())}},
            "archived": {"archived_at": _at(4).isoformat()},
            "renamed": {"name": "other-agent"},
            "invalid-id": {"id": "agent_other"},
            "malformed": {"tools": None},
            "unreadable-array": {
                "mcp_servers": [{"type": "url", "name": "broken", "url": "relative"}]
            },
        }[case]
        discovery.queue(**changes)

    with capture_logs() as logs:
        response = await endpoint.request()
    assert not wire.posts and not wire.signatures
    assert (response.status_code, response.content) == (status, GENERIC if status == 200 else b"")
    _refusal(logs, status, reason)


@pytest.mark.parametrize("change", ["revoked", "expired", "renamed"])
async def test_discovery_confirms_authority_before_signing(discovery, wire, change):
    endpoint = discovery.entry

    async def change_credential():
        if change == "revoked":
            async with endpoint.sessions.begin() as db:
                assert await revoke_mcp_token(db, jti=discovery.issued.facts.jti, now=_at(4))
        elif change == "expired":
            await discovery.clock.set(discovery.issued.facts.expires_at)

    discovery.on_lookup = change_credential
    discovery.queue(cold=True, name="other-agent" if change == "renamed" else "reader")
    with capture_logs() as logs:
        response = await endpoint.request()
    assert (response.status_code, response.content) == (200, GENERIC)
    assert not wire.posts and not wire.signatures
    assert len(discovery.script.requests) == 1
    _refusal(logs, 200, "access")
    assert not _read_events(logs, "door.read_signed")
    assert not _read_events(logs, "door.read_released")


@pytest.mark.parametrize(
    ("case", "status"),
    [("deleted-local", 403), ("failed-exchange", 502), ("acknowledged", 204)],
)
async def test_discovery_refusal_never_invents_a_notification_id(
    discovery,
    wire,
    case,
    status,
):
    if case == "deleted-local":
        from sqlalchemy import text

        agent_id = await _warm_local_agent(discovery)
        async with discovery.entry.sessions.begin() as writer:
            deleted = await writer.execute(
                text("DELETE FROM selfhosted_agents WHERE id = :id"), {"id": agent_id}
            )
            assert deleted.rowcount == 1
    else:
        discovery.queue(cold=True)
        wire.replies.append(web.Response(status=204 if case == "acknowledged" else 500))

    with capture_logs() as logs:
        response = await discovery.entry.request(NOTIFICATION)
    assert (response.status_code, response.content) == (status, b"")
    assert len(wire.calls) == int(case != "deleted-local")
    if case != "acknowledged":
        _refusal(logs, status, "access" if status == 403 else "exchange_failed")
    assert "private-provider-detail" not in repr(logs)


@asynccontextmanager
async def _running(awaitable):
    task = asyncio.create_task(awaitable)
    try:
        yield task
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def _arrive(event):
    # This watchdog only fails a test whose expected step is never reached.
    loop = asyncio.get_running_loop()
    watchdog = asyncio.Event()
    timer = Timer(3, loop.call_soon_threadsafe, args=(watchdog.set,))
    timer.start()
    try:
        async with _running(event.wait()) as observation, _running(watchdog.wait()) as failed:
            await asyncio.wait((observation, failed), return_when=asyncio.FIRST_COMPLETED)
            assert event.is_set(), "the request did not reach the expected operation"
    finally:
        timer.cancel()


async def _check_resolver_failure(
    discovery,
    wire,
    monkeypatch,
    make_error,
    status,
):
    error = make_error()

    def fail(**kwargs):
        raise error

    monkeypatch.setattr(discovery.entry.provider, "with_options", fail)

    with capture_logs() as logs:
        if status is None:
            with pytest.raises(type(error)) as raised:
                await discovery.entry.request()
            assert raised.value is error
            assert not _events(logs, "mcp_identity.relay_refused")
        else:
            response = await discovery.entry.request()
            assert (response.status_code, response.content) == (
                status,
                GENERIC if status == 200 else b"",
            )
            _refusal(logs, status, "access" if status == 200 else "unavailable")

    assert not wire.calls and not wire.signatures
    assert not _read_events(logs, "door.read_signed")
    assert not _read_events(logs, "door.read_released")
    assert "private-error-detail" not in repr(logs)


@pytest.mark.parametrize(
    ("make_error", "unavailable"),
    [
        (ConnectionRefusedError, True),
        (lambda: _ServerCode("08006"), True),
        (lambda: _ServerCode("42501"), True),
        (OSError, True),
        (_validation_error, True),
        (RuntimeError, False),
        (exc.InvalidRequestError, False),
        (lambda: ExceptionGroup("failed", [exc.TimeoutError(), TypeError()]), False),
    ],
)
@pytest.mark.parametrize("boundary", ["verify", "confirm"])
async def test_discovery_classifies_database_only_failures_through_transaction_exit(
    discovery,
    wire,
    monkeypatch,
    make_error,
    unavailable,
    boundary,
):
    error = make_error()
    endpoint = discovery.entry
    if boundary == "verify":
        close = AsyncSession.close

        async def fail_close(db):
            monkeypatch.setattr(AsyncSession, "close", close)
            await close(db)
            raise error

        monkeypatch.setattr(AsyncSession, "close", fail_close)
    else:
        discovery.queue(cold=True)
        begin = endpoint.sessions.begin

        @asynccontextmanager
        async def transaction():
            async with begin() as db:
                yield db
            raise error

        monkeypatch.setattr(endpoint.sessions, "begin", transaction)

    with capture_logs() as logs:
        if unavailable:
            status = 200 if isinstance(error, ValidationError) and boundary != "verify" else 503
            response = await endpoint.request()
            assert (response.status_code, response.content) == (
                status,
                GENERIC if status == 200 else b"",
            )
            _refusal(logs, status, "access" if status == 200 else "unavailable")
        else:
            with pytest.raises(type(error)) as raised:
                await endpoint.request()
            assert raised.value is error
            assert not _events(logs, "mcp_identity.relay_refused")
    assert not wire.calls and not wire.signatures
    assert not _read_events(logs, "door.read_released")


@pytest.mark.parametrize(
    "read_setup", [False, True], indirect=True, ids=["safety-off", "safety-on"]
)
async def test_installed_write_is_never_signed(signed_call, read_setup, wire):
    write = CALL | {"params": {"name": "revise", "arguments": {}}}
    with capture_logs() as logs:
        response = await signed_call.request(write)
    assert (response.status_code, response.content) == (200, GENERIC)
    _refusal(logs, 200, "access")
    assert not wire.calls and not wire.signatures and not read_setup.script.requests

    read_setup.queue()
    wire.replies.append(_json_reply(RESULT))
    response = await signed_call.request(CALL)
    assert (response.status_code, response.content) == (200, RESULT)
    assert len(wire.calls) == 1, "the read beside it still works"


@pytest.mark.parametrize("profile", [PERSISTENT_WORKSPACE, INLINE_REUSE])
@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize(
    "case",
    [
        "room",
        "private",
        "stopped",
        "shared",
        "held",
        "sealed",
        "routine",
        "source-unavailable",
        "own-url",
        "withdrawn-room",
        "withdrawn-private",
        "parallel",
    ],
)
async def test_hosted_company_reads_through_the_connector_relay(
    signed_call, read_setup, wire, profile, case, monkeypatch
):
    from daimon.core.caller_proof import REFUSE_NO_ELIGIBLE_SPACE
    from daimon.core.mux_compat import create_owned_agent, retrieve_agent, source_agent_record
    from daimon.core.stores.direct_messages import (
        DirectMessageRow,
        get_conversation_by_scope,
        start_conversation,
    )
    from daimon.core.stores.domain import BackendAgent, Role
    from daimon.core.stores.turn_origins import create_origin, revoke_origin_read_stamp
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.runtime_manifest import _hosted_receiver_names
    from mux.contracts.ids import ModelRef, ThreadRef
    from mux.contracts.resources import AgentSpec, ProviderBinding
    from mux.state.lease import Slot

    setup = read_setup
    slot, origin, lease = setup.lease.slot, setup.origin, setup.lease
    settings = signed_call.settings.model_copy(update={"features": {"mcp_connector_relay": "on"}})
    agent_id = setup.issued.facts.authority.agent_id
    now = datetime.now(UTC)
    private = case in ("private", "withdrawn-private")
    ma_agent_id = AGENT
    owned = case in ("room", "private")
    record_scope = resource_scope(
        tenant_id=str(origin.tenant_id), account_id=str(origin.account_id)
    )
    if owned:
        record = await create_owned_agent(
            signed_call.provider,
            AgentSpec(name="reader", model=ModelRef(provider=profile.provider, id="example")),
            scope=record_scope,
            records=setup.sessions,
        )
        ma_agent_id = record.id
        assert ma_agent_id.startswith("dm_agent_")
        agent_id = derive_agent_uuid(tenant_id=origin.tenant_id, ma_agent_id=ma_agent_id)
        source = BackendAgent(
            tenant_id=origin.tenant_id,
            agent_id=agent_id,
            name=record.name,
            configuration_digest="test",
            source=source_agent_record(record, record_scope),
        )
        preparation = SimpleNamespace(
            platform="discord",
            thread_id="dm:owner" if private else origin.thread_id,
            tenant_id=origin.tenant_id,
            deps=SimpleNamespace(settings=settings, sessionmaker=setup.sessions),
            admission=Admission(
                account_id=origin.account_id, agent=record, environment=None, config=None
            ),
        )
        assert await _hosted_receiver_names(
            preparation, source, provider=profile.provider, on_name_conflict=None
        ) == ("tools",)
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
                hold=TurnHold("discord", GENERAL, False) if case == "held" else None,
                seal_ids=(GENERAL,) if case == "sealed" else (),
            )
        with current_execution_origin_id.set(origin.id):
            return await bind_execution_session(
                setup.sessions,
                token=token,
                secret=SECRET.encode(),
                scope=scope,
                agent_id=agent_id,
                now=_at(3),
                requester_account_id=origin.account_id if case == "shared" else None,
            )

    token = await turn_token(origin, lease, routine=case == "routine")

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
        signed_door=door_relay.build_door_handler(
            settings=settings,
            discord=signed_call.discord,
            signer=signed_call.signer,
            client=signed_call.provider,
            resolver=signed_call.resolver,
            sessions=setup.sessions,
        ),
    )
    app = Starlette(routes=[Route("/mcp" + CONNECTOR_ROUTE, relay.handle, methods=["POST"])])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://app.example"
    ) as client:

        async def send(body):
            response = await client.post(
                "/mcp" + CONNECTOR_ROUTE.format(server_key="tools"),
                json=body,
                headers={"Authorization": f"Bearer {token}"},
            )
            assert response.status_code == 200
            return response.json()["result"]

        eligible = case in ("room", "private", "stopped", "parallel")
        if eligible:
            wire.replies.extend(
                (
                    _json_reply(
                        json.dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": 9,
                                "result": {
                                    "tools": [
                                        {"name": name, "inputSchema": {"type": "object"}}
                                        for name in ("read", "google_mail_draft", "revise")
                                    ]
                                },
                            }
                        )
                    ),
                    stop_after_send
                    if case == "stopped"
                    else parallel_tool
                    if case == "parallel"
                    else _json_reply(RESULT),
                )
            )
        listed = await send(LIST)
        assert [tool["name"] for tool in listed["tools"]] == (["read"] if eligible else [])
        refusal = (
            "I couldn’t use this data server. Please try again."
            if case in ("stopped", "source-unavailable") or case.startswith("withdrawn")
            else REFUSE_NO_ELIGIBLE_SPACE
        )
        write_refusal = (
            refusal
            if case == "source-unavailable"
            else "I can read company data, but I can’t make changes or save Gmail drafts here."
        )
        for tool in ("google_mail_draft", "revise"):
            refused = await send(CALL | {"params": {"name": tool, "arguments": {}}})
            assert refused["isError"]
            assert refused["content"][0]["text"] == write_refusal
        stop_reads.clear()
        result = await send(CALL)
        if case in ("room", "private", "parallel"):
            assert result == json.loads(RESULT)["result"]
            # Initial pin, pre-dispatch confirmation and buffered reply confirmation.
            assert stop_reads == [f"{lease.turn_id}:cancel:0"] * 3
        else:
            assert result["isError"] is True
            assert result["content"][0]["text"] == refusal
        if case == "stopped":
            assert await verifier.verify_token(token) is not None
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
            wire.replies.append(_json_reply(RESULT))
            stop_reads.clear()
            assert await send(CALL) == json.loads(RESULT)["result"]
            assert stop_reads == [f"{lease.turn_id}:cancel:0"] * 3

    if case == "source-unavailable":
        assert loads == 4, "a failed source read is never cached"
    assert len(wire.calls) == (2 if eligible else 0) + (1 if case == "private" else 0)
    assert not setup.script.requests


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
                await _arrive(committing)
                assert not wire.signatures and not wire.calls
                assert not task.done()
                finish_commit.set()
                if lost_ack:
                    response = await task
                    assert not wire.signatures and not wire.posts
                    assert (response.status_code, response.content) == (503, b"")
                    assert await setup.stored() == (None, None)
                    assert not _read_events(logs, "door.read_released")
                    _refusal(logs, 503, "unavailable")
                    return

                await _arrive(receiving)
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
        assert commits == 1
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
            b'{"jsonrpc":"2.0","id":9,"error":{"code":-32000,"message":"read failed"}}',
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
    assert (
        _read_events(logs, "door.read_signed")
        == _read_events(logs, "door.read_released")
        == matches
    )
    for private in (
        signed_call.token,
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
            assert response.status_code == (200 if outcome == "answered" else 502)
    documents = [call.document for _, _, call in wire.calls]
    assert len(documents) == (0 if raised else 1)
    for document in documents:
        assert document.caller.person.email == ADDRESS
        assert [space.settings for space in document.place.spaces] == [NORTH]
    shown = "".join(traceback.format_exception(raised.value)) if raised else ""
    # Quoted: the hex of a random id can hold a bare f-1.
    for private in (ADDRESS, "'f-1'", '"f-1"', "another-only", "south-only"):
        assert private not in repr(logs) + caplog.text + shown + content.decode()


@pytest.mark.parametrize(
    ("reason", "status", "body"),
    [
        ("credential", 401, b""),
        ("invocation", 200, MENTION),
        ("incapable", 200, INCAPABLE),
        ("uncategorized", 200, UNCATEGORIZED),
        ("access", 200, GENERIC),
        ("changed", 200, GENERIC),
        ("invalid", 200, GENERIC),
        ("cancelled", 503, b""),
        ("expired", 503, b""),
        ("unavailable", 503, b""),
    ],
)
async def test_signed_read_maps_every_decision_refusal(
    signed_call,
    read_setup,
    wire,
    reason,
    status,
    body,
):
    if reason == "credential":
        signed_call.token = "rejected-bearer"
    elif reason == "invocation":
        await read_setup.change_origin(direct_mention_message_id=None)
    elif reason == "uncategorized":
        read_setup.discord.channel(GENERAL)["parent_id"] = None
        read_setup.queue()
    elif reason == "incapable":
        await read_setup.change_mapping(
            effective_config=read_setup.snapshot.model_copy(update={"door_mount": None}).model_dump(
                mode="json"
            )
        )
    elif reason == "access":

        async def revoke(request):
            if request.url.path == SESSION_PATH:
                await read_setup.change_token(revoked_at=_at(3))

        read_setup.interleave = revoke
        read_setup.queue()
    elif reason in ("changed", "unavailable"):
        read_setup.queue(
            status=404 if reason == "changed" else 503,
            saved={"error": {"message": "offline"}},
            agent_only=True,
        )
    elif reason == "invalid":
        await read_setup.change_origin(responder_ma_agent_id="")
    elif reason == "expired":
        await read_setup.change_origin(expires_at=_at(3))
    else:
        from daimon.core.mux_backend import resource_scope

        assert reason == "cancelled"
        scope = resource_scope(
            tenant_id=str(read_setup.room.tenant_id),
            account_id=str(read_setup.room.caller.person),
            authorization_id="admitted-turn",
        )
        async with read_setup.sessions.begin() as writer:
            await mux_state.begin_operation(
                writer,
                scope,
                key="turn-1:cancel:0",
                request_digest="cancel-request",
                operation_id="cancel-operation",
                now=read_setup.clock.now(),
                slot=read_setup.lease.slot,
            )

    with capture_logs() as logs:
        response = await signed_call.request(CALL | {"id": "9"})
    assert (response.status_code, response.content) == (
        status,
        body.replace(b'"id":9', b'"id":"9"'),
    )
    assert not wire.calls and not wire.signatures
    assert await read_setup.stored() == (None, None)
    _refusal(logs, status, reason)
    assert not _read_events(logs, "door.read_released")


@pytest.mark.parametrize("change", ["boolean", "number", "nested", "tool"])
async def test_signed_read_requires_the_dispatch_input_at_signing(
    signed_call,
    read_setup,
    wire,
    change,
):
    admitted = None
    mutations = []

    async def parse(request, server):
        nonlocal admitted
        admitted = await door_transport.parse_door_request(request, server)
        assert isinstance(admitted, door_transport.DoorRequest)
        assert admitted.body == CALL
        return admitted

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
        response = await signed_call.request(CALL, parse_request=parse)
    assert mutations == [change]
    assert not wire.posts
    assert not wire.signatures and not wire.calls
    assert (response.status_code, response.content) == (200, GENERIC)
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
    assert (response.status_code, response.content) == (502, b"")
    assert len(read_setup.script.requests) == 2
    assert await read_setup.stored() == (None, None)
    assert len(_read_events(logs, "door.read_signed")) == 1
    assert not _read_events(logs, "door.read_released")
    _refusal(
        logs,
        502,
        "invalid_response" if case in ("wrong-audience", "missing-digest") else "exchange_failed",
    )


async def test_signed_read_revocation_applies_to_the_next_request(signed_call, read_setup, wire):
    async def revoke(_request):
        await read_setup.change_token(revoked_at=_at(3))
        return _json_reply(PRIVATE_RESULT)

    read_setup.queue()
    wire.replies.append(revoke)
    with capture_logs() as logs:
        first = await signed_call.request(CALL)
        assert (first.status_code, first.content) == (200, PROJECTED)
        second = await signed_call.request(CALL)
    assert (second.status_code, second.content) == (401, b"")
    _refusal(logs, 401, "credential")
    assert len(wire.calls) == len(wire.signatures) == 1
    assert len(read_setup.script.requests) == 2
    assert await read_setup.stored() == (None, None)


def _serve_provider(setup):
    router = MARouter()
    router.add("GET", AGENT_PATH, lambda *_: httpx.Response(200, json=setup.saved))
    router.add("GET", SESSION_PATH, lambda *_: httpx.Response(200, json=setup.effective))
    setup.script.router = router


async def test_signed_read_outlives_signing_deadline(signed_call, read_setup, wire, monkeypatch):
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)

    async def respond(_request):
        nonlocal now
        now = 120.0
        return _json_reply(RESULT)

    _serve_provider(read_setup)
    wire.replies.append(respond)
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    assert (response.status_code, response.content) == (200, RESULT)
    assert len(_read_events(logs, "door.read_released")) == 1
    assert len(read_setup.script.requests) == 2
    assert await read_setup.stored() == (None, None)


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
                await _arrive(first_receiving)
                async with _running(signed_call.request(second_call)) as second_answer:
                    await _arrive(second_receiving)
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

        def serialize(*args, **kwargs):
            raise TypeError("private-serialization")

        monkeypatch.setattr(JSONResponse, "render", serialize)
    read_setup.queue()
    wire.replies.append(_json_reply(body))
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    assert (response.status_code, response.content) == (502, b"")
    assert await read_setup.stored() == (None, None)
    assert len(_read_events(logs, "door.read_signed")) == 1
    assert not _read_events(logs, "door.read_released")
    _refusal(logs, 502, "invalid_response")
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
                await _arrive(reached)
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
        ("body", "request_expired"),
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

    async def chunks():
        nonlocal now
        if case == "body":
            blocked.set()
            await unblocked.wait()
        now = dispatch_start
        yield json.dumps(CALL).encode()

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
    if case != "body":
        setup.queue()
    if has_exchange:
        wire.replies.append(respond)
    request = signed_call.request(CALL, content=chunks(), monotonic=monotonic, utc_now=utc_now)
    try:
        with capture_logs() as logs:
            async with _running(request) as task:
                if case in ("body", "exchange"):
                    await _arrive(blocked)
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
    assert (response.status_code, response.content) == (503, b"")
    assert timeouts[0] == 119.0
    _refusal(logs, 503, reason)
    assert len(wire.calls) == len(wire.signatures) == int(has_exchange)
    assert not _read_events(logs, "door.read_released")
    assert len(_read_events(logs, "door.read_signed")) == int(has_exchange)
    assert await setup.stored() == (None, None)
    assert not setup.checkouts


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


async def test_discovery_deadline_includes_agent_retrieval(discovery, wire, monkeypatch):
    await _warm_discovery(discovery, wire)
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)

    async def expire():
        nonlocal now
        now = 170.0

    discovery.on_lookup = expire
    discovery.queue()
    with capture_logs() as logs:
        response = await discovery.entry.request()
    assert (response.status_code, response.content) == (503, b"")
    assert not wire.calls and not wire.signatures
    _refusal(logs, 503, "request_expired")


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
        handler = door_relay.build_door_handler(
            settings=settings,
            discord=kwargs["discord"],
            signer=signer,
            client=kwargs["client"],
            resolver=new_resolver_cache(),
            sessions=read_setup.sessions,
            utc_now=lambda: now,
        )
        credential = kwargs["credential"]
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
            kwargs["registration"],
            declaration,
            json.loads(raw),
            raw,
        )
        async with asyncio.timeout(4):
            if case in {"private", "held", "invalid_number"}:
                response = await handler(request)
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
                    return
                send_reply.set()
                response = await handler_task
                await server_task
        assert response.status_code == 200
        result = json.loads(response.body)["result"]
        (row,) = await _rows(read_setup)
        if case in {"private", "held", "invalid_number"}:
            assert row.status == "approved" and calls == []
            assert result["content"][0]["text"] == REFUSE_WRITE_NEEDS_PERSON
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
async def test_room_write_from_mention_to_relay(read_setup, wire, action, own_tools):
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.adapters.discord.room_write_approval import RoomWriteApprovals
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.connector_relay import ConnectorRelay
    from daimon.core.door_approval import WRITE_ALREADY_DONE
    from daimon.core.ops_events import drain_ops_events
    from daimon.core.stores.domain import Role
    from daimon.core.stores.platform_names import KnownName
    from daimon.core.turn import persistence, run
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
            resolver=new_resolver_cache(),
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
            asyncio.timeout(4),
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
                    room_write=RoomWriteHost(setup.discord.reader, KnownName("Garden"), show),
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
    async with asyncio.timeout(2):
        await asyncio.gather(
            *tuple(run._PENDING_FINALIZERS),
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
        assert "Approved." not in notice and "at" in notice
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
