"""Signed reads through the HTTP handler and an isolated receiver."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import ssl
from collections import deque
from contextlib import asynccontextmanager
from copy import deepcopy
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
from daimon.core.config import DoorServer, Settings
from daimon.core.door_decision import ReadRefused
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mcp_auth import DoorAuthority, mint_chat_mcp_token, mint_door_mcp_token
from daimon.core.mcp_identity import IdentitySigner, RelayBinding, generate_signing_key
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon.core.stores import UnflushedReadState, mux_state
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.testing.db import statements
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon_door import Door, MemorySpentIds
from mux.testing.drivers.anthropic.ma import list_response
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from mux.testing.isolated_sdk import build_async_anthropic
from pydantic import BaseModel, SecretStr, ValidationError
from sqlalchemy import exc
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.routing import Mount, Route
from structlog.testing import capture_logs

from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import AGENT_PATH, SECRET, _expected_storage
from packages.core.tests.test_door_decision import api as api
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_signed_evidence import AGENT, GENERAL, OTHER, _at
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


def _settings(url="https://receiver.example/mcp", *, ca=None, **changes):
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

    async def post(target):
        transport = httpx.ASGITransport(app=target)
        async with httpx.AsyncClient(transport=transport, base_url="https://app.example") as http:
            return await http.post(PATH, headers=headers, json=CALL)

    assert (await post(app)).status_code == 503, "the public route stays closed"
    assert setup.discord.bot_reads == 0 and not setup.script.requests

    setup.queue()
    routes = [Route("/mcp-identity/{name:path}", app.state.signed_room, methods=["POST"])]
    response = await post(Starlette(routes=routes))
    assert (response.status_code, response.content) == (200, GENERIC)
    assert await asyncio.gather(*shared) == ["denied"]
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
    ):
        handler = door_relay.build_door_handler(
            settings=self.settings,
            discord=self.discord,
            signer=self.signer,
            client=self.provider,
            resolver=self.resolver,
            sessions=self.sessions,
        )
        inner = Starlette(
            routes=[Route("/mcp-identity/{name:path}", handler, methods=["GET", "POST"])]
        )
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
def entry(monkeypatch):
    cfg = _settings()
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"tools"}), doors=cfg.mcp_identity.doors
    )

    def forbidden(*args, **kwargs):
        pytest.fail("unadmitted request reached authentication, signing or exchange")

    monkeypatch.setattr(signer, "door_token", forbidden)
    for name in ("decide_read", "verify_door_mcp_token", "buffer_door_reply"):
        monkeypatch.setattr(door_relay, name, forbidden)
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
async def wire(tmp_path, monkeypatch):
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
            assert request.headers["MCP-Protocol-Version"] == "2025-06-18"
            assert "x-private" not in request.headers
            envelope = await request.json()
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

            monkeypatch.setattr(signer, "door_token", observe_sign)
            return signer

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

    def respond(request):
        assert request.method == "GET" and request.content == b""
        assert request.headers["x-api-key"] == "test"
        return script.dispatch(request)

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

            yield SimpleNamespace(
                entry=endpoint,
                issued=issued,
                script=script,
                queue=queue,
                clock=clock,
                tenant=tenant,
                agent_id=agent_id,
            )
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
async def test_door_handler_admits_the_body_once(discovery, wire, monkeypatch, name, valid_bearer):
    def forbidden(*args, **kwargs):
        pytest.fail("malformed call reached authentication or authorization")

    for name_to_patch in ("decide_read", "verify_door_mcp_token", "buffer_door_reply"):
        monkeypatch.setattr(door_relay, name_to_patch, forbidden)
    endpoint = discovery.entry
    body = CALL | {"params": {"name": name}}
    if not valid_bearer:
        endpoint.token = "rejected-bearer"
    with capture_logs() as logs:
        response = await endpoint.request(body)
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
        ("metadata", 400, 2),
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
        discovery.queue()
        wire.replies.append(_json_reply(b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}'))

        async def chunks():
            yield b'{"jsonrpc":"2.0",'
            yield b'"id":9,"method":"tools/list"}'

        content = chunks()
    elif case == "protocol":
        headers["mcp-protocol-version"] = "unsupported"
    elif case == "metadata":
        body = LIST | {"params": {"_meta": {"daimon/audience": "caller-value"}}}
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
        b'{"jsonrpc":"2.0","id":9,"result":{"tools":[]}}' if case == "valid" else b"",
    )
    assert len(endpoint.receives) == receives
    assert len(wire.calls) == (1 if case == "valid" else 0)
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
    with capture_logs() as logs, statements(engine) as sql:
        for index, (request, upstream, status, content) in enumerate(cases):
            discovery.queue(cold=index == 0)
            discovery.queue(version=2)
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
        for name in ("turn_origins", "thread_sessions", "thread_leases", "door_release")
    )
    assert [request.path for request in discovery.script.requests] == [
        "/v1/agents",
        *([AGENT_PATH] * (len(cases) * 2 - 1)),
    ]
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
    discovery.queue()
    wire.replies.append(_json_reply(b'{"jsonrpc":"2.0","id":9,"result":{}}'))
    response = await discovery.entry.request()
    assert (response.status_code, response.content) == (
        200,
        b'{"jsonrpc":"2.0","id":9,"result":{}}',
    )
    wire.posts.clear()
    wire.calls.clear()
    wire.signatures.clear()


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
        await _check_resolver_failure(discovery, wire, monkeypatch, case[1], status, lookup=1)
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
        from daimon.core.stores.selfhosted_resources import SelfHostedAgents

        operation = case.removeprefix("local-")
        if operation == "list":
            discovery.queue(cold=True)
        else:
            await _warm_local_agent(discovery)

        original = getattr(SelfHostedAgents, operation)
        checkouts = []

        def refuse():
            checkouts.append(tuple(request.path for request in discovery.script.requests))
            if operation == "list":
                raise ConnectionRefusedError()
            if operation == "owns":
                raise OSError()
            raise _wrapped(OSError())

        async def read(store, *args, **kwargs):
            with monkeypatch.context() as patch:
                patch.setattr(store.sessionmaker.kw["bind"].pool, "connect", refuse)
                return await original(store, *args, **kwargs)

        monkeypatch.setattr(SelfHostedAgents, operation, read)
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
            "unreadable-array": {},
        }[case]
        discovery.queue(**changes)
        if case == "unreadable-array":
            real_resolve = door_relay.find_agent_by_derived_uuid_cached

            async def missing_tools(*args, **kwargs):
                saved = await real_resolve(*args, **kwargs)
                assert saved is not None
                return saved.model_copy(update={"tools": None})

            monkeypatch.setattr(door_relay, "find_agent_by_derived_uuid_cached", missing_tools)

    with capture_logs() as logs:
        response = await endpoint.request()
    assert not wire.posts and not wire.signatures
    assert (response.status_code, response.content) == (status, GENERIC if status == 200 else b"")
    _refusal(logs, status, reason)


@pytest.mark.parametrize(
    ("stage", "change"),
    [
        *(
            (stage, change)
            for stage in ("provider", "receiver")
            for change in ("revoked", "expired", "renamed")
        ),
        *(pytest.param("resolver", error, id=label) for label, error in _RESOLVER_FAILURES.items()),
    ],
)
async def test_discovery_rechecks_authority_before_signing_and_return(
    discovery,
    wire,
    monkeypatch,
    stage,
    change,
):
    if stage == "resolver":
        factory, status = change
        await _check_resolver_failure(discovery, wire, monkeypatch, factory, status, lookup=2)
        return
    entered, finish = asyncio.Event(), asyncio.Event()
    real_resolve = door_relay.find_agent_by_derived_uuid_cached
    observations = 0

    async def resolve(*args, **kwargs):
        nonlocal observations
        saved = await real_resolve(*args, **kwargs)
        observations += 1
        if stage == "provider" and observations == 1:
            entered.set()
            await finish.wait()
        return saved

    async def reply(_request):
        entered.set()
        await finish.wait()
        return _json_reply(PRIVATE_ERROR)

    endpoint = discovery.entry
    monkeypatch.setattr(door_relay, "find_agent_by_derived_uuid_cached", resolve)
    if stage == "receiver":
        discovery.queue(cold=True)
        discovery.queue(name="other-agent" if change == "renamed" else "reader")
        wire.replies.append(reply)
    else:
        discovery.queue(cold=True, name="other-agent" if change == "renamed" else "reader")

    with capture_logs() as logs:
        async with _running(endpoint.request()) as task:
            await _arrive(entered)
            if change == "revoked":
                async with endpoint.sessions.begin() as db:
                    assert await revoke_mcp_token(db, jti=discovery.issued.facts.jti, now=_at(4))
            elif change == "expired":
                await discovery.clock.set(discovery.issued.facts.expires_at)
            finish.set()
            response = await task
    count = int(stage == "receiver")
    assert (response.status_code, response.content) == (200, GENERIC)
    assert len(wire.calls) == len(wire.signatures) == count
    assert observations == count + 1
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
        if case == "acknowledged":
            discovery.queue()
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
    lookup,
):
    error = make_error()
    real_find = door_relay.find_agent_by_derived_uuid_cached
    resolved = 0

    async def find(*args, **kwargs):
        nonlocal resolved
        resolved += 1
        if resolved == lookup:
            raise error
        return await real_find(*args, **kwargs)

    monkeypatch.setattr(door_relay, "find_agent_by_derived_uuid_cached", find)
    monkeypatch.setattr(
        door_relay,
        "public_door_answer",
        lambda *_: pytest.fail("failed discovery reached public projection"),
    )
    if lookup == 2:
        discovery.queue(cold=True)
        wire.replies.append(_json_reply(PRIVATE_ERROR))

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

    assert resolved == lookup
    assert len(wire.calls) == len(wire.signatures) == lookup - 1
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
@pytest.mark.parametrize("boundary", ["verify", "confirm-first", "confirm-second"])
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
        real_snapshot = door_relay.read_only_snapshot

        @asynccontextmanager
        async def snapshot(*args):
            async with real_snapshot(*args) as db:
                yield db
            raise error

        monkeypatch.setattr(door_relay, "read_only_snapshot", snapshot)
    else:
        discovery.queue(cold=True)
        if boundary == "confirm-second":
            discovery.queue()
            wire.replies.append(_json_reply(PRIVATE_ERROR))
        begin = endpoint.sessions.begin
        transactions = 0

        @asynccontextmanager
        async def transaction():
            nonlocal transactions
            transactions += 1
            async with begin() as db:
                yield db
            if transactions == (1 if boundary == "confirm-first" else 2):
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
    assert len(wire.calls) == len(wire.signatures) == int(boundary == "confirm-second")
    assert not _read_events(logs, "door.read_released")


@pytest.mark.parametrize("lost_ack", [False, True])
async def test_signed_read_commits_dispatch_before_one_exchange(
    signed_call,
    read_setup,
    wire,
    monkeypatch,
    lost_ack,
):
    setup = read_setup
    expected = await _expected_storage(setup)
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
        setup.queue()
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
        assert await setup.stored() == expected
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
    assert await read_setup.stored() == await _expected_storage(read_setup)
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
    monkeypatch,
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
    else:

        async def refused(*args, **kwargs):
            raise ReadRefused(reason)

        monkeypatch.setattr(door_relay, "decide_read", refused)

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
    monkeypatch,
    change,
):
    real_decide = door_relay.decide_read
    real_parse = door_relay.parse_door_request
    admitted = None

    async def parse(*args):
        nonlocal admitted
        admitted = await real_parse(*args)
        return admitted

    async def decide(*args, **kwargs):
        dispatch = await real_decide(*args, **kwargs)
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
        return dispatch

    monkeypatch.setattr(door_relay, "parse_door_request", parse)
    monkeypatch.setattr(door_relay, "decide_read", decide)
    read_setup.queue()
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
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

        async def read_timeout(*args, **kwargs):
            raise httpx.ReadTimeout("private-timeout")

        monkeypatch.setattr(door_transport, "read_bounded_response", read_timeout)

    real_buffer = door_relay.buffer_door_reply
    if case in ("wrong-audience", "missing-digest"):

        async def buffer(*args, **kwargs):
            reply = await real_buffer(*args, **kwargs)
            return replace(
                reply,
                **({"audience": "{}"} if case == "wrong-audience" else {"call_id_digest": None}),
            )

        monkeypatch.setattr(door_relay, "buffer_door_reply", buffer)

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


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("revoked", "access"),
        ("restriction", "access"),
        ("viewer", "access"),
        ("mapping", "changed"),
        ("override", "access"),
    ],
)
@pytest.mark.parametrize("with_error", [False, True])
async def test_signed_read_rechecks_changes_while_receiver_is_working(
    signed_call,
    read_setup,
    wire,
    case,
    reason,
    with_error,
):
    from daimon.core.channel_visibility import DISCORD_VIEW_CHANNEL
    from daimon.core.stores.discord_raw_facts import MEMBER, Overwrite

    from packages.core.tests.test_signed_evidence import _channel, _ordinary, _set_tool

    setup = read_setup
    reached, finish = asyncio.Event(), asyncio.Event()

    async def reply(_request):
        reached.set()
        await finish.wait()
        return _json_reply(PRIVATE_ERROR if with_error else PRIVATE_RESULT)

    setup.queue()
    wire.replies.append(reply)
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL)) as task:
                await _arrive(reached)
                assert not setup.checkouts
                if case == "revoked":
                    await setup.change_token(revoked_at=_at(3))
                elif case == "restriction":
                    await _set_tool(setup.room, "tools/read", "ask")
                elif case == "viewer":
                    raw = _channel(
                        setup.room.raw,
                        GENERAL,
                        overwrites=(Overwrite(MEMBER, OTHER, 0, DISCORD_VIEW_CHANNEL),),
                    )
                    await setup.room.republish(raw, _ordinary(raw))
                elif case == "mapping":
                    await setup.change_mapping(ma_session_id="session-changed")
                else:
                    changed_session = deepcopy(setup.effective)
                    changed_session["agent"]["tools"][0]["configs"] = [
                        changed_session["agent"]["tools"][0]["configs"][1]
                    ]
                if case != "revoked":
                    setup.queue(session=changed_session if case == "override" else None)
                finish.set()
                response = await task
        assert (response.status_code, response.content) == (200, GENERIC)
        assert b"read failed" not in response.content
        assert await setup.stored() == (None, None)
        assert len(wire.calls) == len(wire.signatures) == 1
        assert not _read_events(logs, "door.read_released")
        _refusal(logs, 200, reason)
    finally:
        finish.set()


async def test_signed_read_keeps_each_exchange_with_its_own_dispatch(
    signed_call,
    read_setup,
    wire,
    api,
    monkeypatch,
):
    from daimon.core import session_fence_retry

    from packages.core.tests.test_door_decision import SESSION_PATH

    setup = read_setup
    first_receiving, second_receiving, release_first, release_second = (
        asyncio.Event() for _ in range(4)
    )
    writing, finish_write, second_release_get = (asyncio.Event() for _ in range(3))
    write = api.record_door_release_in
    commit = AsyncSession.commit
    committed = asyncio.Event()
    winning_db = None

    async def observe_write(db, **kwargs):
        nonlocal winning_db
        winning_db = db
        written = await write(db, **kwargs)
        assert written
        writing.set()
        await finish_write.wait()
        return written

    async def observe_commit(db):
        await commit(db)
        if db is winning_db:
            committed.set()

    async def wait_for_commit(_delay):
        await committed.wait()

    async def observe_provider(request):
        if writing.is_set() and request.url.path == SESSION_PATH:
            second_release_get.set()

    async def first(_request):
        first_receiving.set()
        await release_first.wait()
        return _json_reply(RESULT)

    second_result = b'{"jsonrpc":"2.0","id":"9","result":{"content":[{"type":"text","text":"46"}]}}'

    async def second(_request):
        second_receiving.set()
        await release_second.wait()
        return _json_reply(second_result)

    monkeypatch.setattr(api, "record_door_release_in", observe_write)
    monkeypatch.setattr(AsyncSession, "commit", observe_commit)
    monkeypatch.setattr(
        session_fence_retry,
        "asyncio",
        SimpleNamespace(
            get_running_loop=asyncio.get_running_loop,
            timeout_at=asyncio.timeout_at,
            sleep=wait_for_commit,
        ),
    )
    setup.interleave = observe_provider
    for _ in range(4):
        setup.queue()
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
                    await _arrive(writing)
                    assert await setup.stored() == (None, None)
                    release_first.set()
                    await _arrive(second_release_get)
                    finish_write.set()
                    accepted = await second_answer
                    refused = await first_answer
    finally:
        for event in (release_first, release_second, finish_write):
            event.set()
    assert (accepted.status_code, accepted.content) == (200, second_result)
    assert (refused.status_code, refused.content) == (200, MENTION)
    expected = await _expected_storage(setup)
    expected[1]["receivers"][0]["tool_key"] = "tools/summary"
    assert await setup.stored() == expected
    assert [(envelope["id"], call.arguments) for envelope, _, call in wire.calls] == [
        (9, {"filter": {"active": True, "limit": 1}}),
        ("9", {"marker": "second"}),
    ]
    digests = [("tools", _digest(identity.token_id)) for _, identity, _ in wire.calls]
    assert _read_events(logs, "door.read_signed") == digests
    assert _read_events(logs, "door.read_released") == digests[1:]


async def _store_stop(setup, scope, key):
    async with setup.sessions.begin() as writer:
        await mux_state.begin_operation(
            writer,
            scope,
            key=key,
            request_digest="cancel-request",
            operation_id="cancel-operation",
            now=setup.clock.now(),
            slot=setup.lease.slot,
        )
        await mux_state.advance_operation(
            writer,
            scope,
            key,
            "failed",
            now=setup.clock.now(),
            clock=mux_state.database_clock,
            fence=setup.lease,
        )


@pytest.mark.parametrize(
    ("case", "durable", "reason"),
    [
        ("before-commit", False, "unavailable"),
        ("lost-ack", True, "unavailable"),
        ("before-stop", True, "cancelled"),
        ("failed-stop-read", True, "unavailable"),
        ("after-stop", True, None),
        ("blocked-commit", True, None),
        ("blocked-stop-read", True, None),
    ],
)
async def test_signed_read_requires_acknowledged_commit_and_stop_clearance(
    signed_call,
    read_setup,
    wire,
    api,
    monkeypatch,
    case,
    durable,
    reason,
):
    from daimon.core.mux_backend import resource_scope

    setup = read_setup
    expected = await _expected_storage(setup)
    real_write = api.record_door_release_in
    real_commit = AsyncSession.commit
    real_cancel = mux_state.read_execution_cancel
    real_project = door_relay.public_door_answer
    entered, finish = asyncio.Event(), asyncio.Event()
    release_db = None
    committed = False
    projections = []
    writes = []

    async def write(db, **kwargs):
        nonlocal release_db
        release_db = db
        writes.append(db)
        return await real_write(db, **kwargs)

    async def commit(db):
        nonlocal committed
        if db is release_db:
            if case == "blocked-commit":
                entered.set()
                await finish.wait()
            if case == "before-commit":
                raise exc.OperationalError("commit", None, RuntimeError("private-failure"))
        await real_commit(db)
        if db is release_db:
            committed = True
            if case == "lost-ack":
                raise exc.OperationalError("commit", None, RuntimeError("private-failure"))
            if case == "before-stop":
                scope = resource_scope(
                    tenant_id=str(setup.room.tenant_id), account_id=str(setup.room.caller.person)
                )
                await _store_stop(setup, scope, "turn-1:cancel:0")

    async def read_cancel(db, scope, key):
        if db is release_db and committed:
            if case == "blocked-stop-read":
                entered.set()
                await finish.wait()
            if case == "failed-stop-read":
                raise exc.OperationalError("read", None, RuntimeError("private-failure"))
        found = await real_cancel(db, scope, key)
        if db is release_db and committed and case == "after-stop":
            assert found == "missing"
            await _store_stop(setup, scope, key)
        return found

    def project(*args):
        projections.append(True)
        return real_project(*args)

    monkeypatch.setattr(api, "record_door_release_in", write)
    monkeypatch.setattr(AsyncSession, "commit", commit)
    monkeypatch.setattr(mux_state, "read_execution_cancel", read_cancel)
    monkeypatch.setattr(door_relay, "public_door_answer", project)
    setup.queue()
    setup.queue()
    wire.replies.append(_json_reply(RESULT))
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL)) as task:
                if case.startswith("blocked"):
                    await _arrive(entered)
                    assert not task.done()
                    assert await setup.stored() == (expected if committed else (None, None))
                    assert not projections
                    assert not _read_events(logs, "door.read_released")
                    finish.set()
                response = await task
    finally:
        finish.set()

    assert await setup.stored() == (expected if durable else (None, None))
    assert len(writes) == len(wire.calls) == len(wire.signatures) == 1
    if reason is None:
        assert (response.status_code, response.content) == (200, RESULT)
        assert len(projections) == len(_read_events(logs, "door.read_released")) == 1
    else:
        assert (response.status_code, response.content) == (503, b"")
        assert not projections and not _read_events(logs, "door.read_released")
        _refusal(logs, 503, reason)


@pytest.mark.parametrize("case", ["missing-content", "invalid-content", "serialization"])
async def test_signed_read_projection_failure_keeps_the_committed_obligation(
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

        monkeypatch.setattr(door_relay, "JSONResponse", serialize)
    read_setup.queue()
    read_setup.queue()
    wire.replies.append(_json_reply(body))
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    assert (response.status_code, response.content) == (502, b"")
    assert await read_setup.stored() == await _expected_storage(read_setup)
    assert len(_read_events(logs, "door.read_signed")) == 1
    assert not _read_events(logs, "door.read_released")
    _refusal(logs, 502, "invalid_response")
    if case != "serialization":
        repeat = await signed_call.request(CALL)
        assert (repeat.status_code, repeat.content) == (200, MENTION)
    assert len(wire.calls) == len(wire.signatures) == 1


@pytest.mark.parametrize("stage", ["dispatch", "release", "serialization", "fresh-release"])
async def test_signed_read_checks_authority_at_signing_projection_and_return(
    signed_call,
    read_setup,
    wire,
    monkeypatch,
    stage,
):
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    real_decide = door_relay.decide_read
    real_response = door_relay.JSONResponse
    release_deadline = None

    async def decide(*args, **kwargs):
        nonlocal now, release_deadline
        decision = await real_decide(*args, **kwargs)
        if decision.phase == stage:
            assert decision.deadline == (120.0 if stage == "dispatch" else 119.0)
            now = decision.deadline
        if decision.phase == "release":
            release_deadline = decision.deadline
        return decision

    def serialize(*args, **kwargs):
        nonlocal now
        response = real_response(*args, **kwargs)
        if stage == "serialization":
            assert release_deadline == 119.0
            now = release_deadline
        return response

    async def exchange(_request):
        nonlocal now
        if stage == "fresh-release":
            now = 120.0
        return _json_reply(RESULT)

    monkeypatch.setattr(door_relay, "decide_read", decide)
    monkeypatch.setattr(door_relay, "JSONResponse", serialize)
    read_setup.queue()
    if stage != "dispatch":
        wire.replies.append(exchange)
        read_setup.queue()
    with capture_logs() as logs:
        response = await signed_call.request(CALL)
    if stage == "fresh-release":
        assert (response.status_code, response.content) == (200, RESULT)
        assert len(_read_events(logs, "door.read_released")) == 1
    else:
        assert (response.status_code, response.content) == (503, b"")
        assert not _read_events(logs, "door.read_released")
        _refusal(logs, 503, "expired")
    count = int(stage != "dispatch")
    assert len(wire.calls) == len(wire.signatures) == count
    assert await read_setup.stored() == (
        await _expected_storage(read_setup) if count else (None, None)
    )


@pytest.mark.parametrize("stage", ["body", "receiver", "writer", "stop"])
async def test_signed_read_cancellation_discards_private_material(
    signed_call,
    read_setup,
    wire,
    api,
    monkeypatch,
    stage,
):
    setup = read_setup
    reached, unblock = asyncio.Event(), asyncio.Event()
    real_write = api.record_door_release_in
    real_cancel = mux_state.read_execution_cancel
    real_commit = AsyncSession.commit
    release_db = None
    committed = False
    content = None

    async def pause():
        reached.set()
        await unblock.wait()

    async def write(db, **kwargs):
        nonlocal release_db
        release_db = db
        written = await real_write(db, **kwargs)
        if stage == "writer":
            await pause()
        return written

    async def commit(db):
        nonlocal committed
        await real_commit(db)
        if db is release_db:
            committed = True

    async def read_cancel(db, scope, key):
        if stage == "stop" and db is release_db and committed:
            await pause()
        return await real_cancel(db, scope, key)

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
        if stage != "receiver":
            setup.queue()
    monkeypatch.setattr(api, "record_door_release_in", write)
    monkeypatch.setattr(mux_state, "read_execution_cancel", read_cancel)
    monkeypatch.setattr(AsyncSession, "commit", commit)
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL, content=content)) as task:
                await _arrive(reached)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
    finally:
        unblock.set()

    assert await setup.stored() == (
        await _expected_storage(setup) if stage == "stop" else (None, None)
    )
    assert len(wire.calls) == len(wire.signatures) == int(stage != "body")
    assert not _events(logs, "mcp_identity.relay_refused")
    assert not _read_events(logs, "door.read_released")


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("body", "request_expired"),
        ("exchange", "request_expired"),
        ("release", "request_expired"),
        ("serialization", "request_expired"),
        ("cleanup", "request_expired"),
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
    api,
    monkeypatch,
    case,
    reason,
):
    setup = read_setup
    loop = asyncio.get_running_loop()
    now = 49.0
    monkeypatch.setattr(loop, "time", lambda: now)
    timeouts = []
    real_timeout_at = asyncio.timeout_at
    real_decide = door_relay.decide_read
    real_body = door_transport._request_body
    real_write = api.record_door_release_in
    real_close = AsyncConnection.close
    real_json = door_relay.JSONResponse
    real_buffer = door_relay.buffer_door_reply
    during_body, during_close, during_exchange, unblocked = (asyncio.Event() for _ in range(4))
    advance_from_cleanup = asyncio.Event()
    sender_replies = []
    validations = 0
    release_connection = None

    def timeout_at(deadline):
        timeouts.append(deadline)
        return real_timeout_at(deadline)

    async def chunks():
        nonlocal now
        if case == "body":
            during_body.set()
            await unblocked.wait()
        now = {"signing-handoff": 99.0, "authority": 98.0}.get(case, 100.0)
        # A 50-second admission leaves time for two requests with shorter limits.
        yield json.dumps(CALL).encode()

    async def decide(*args, **kwargs):
        nonlocal now
        if case == "release" and "previous" in kwargs:
            # Expire the one enclosing scope during a release await.
            now = 119.0
        decision = await real_decide(*args, **kwargs)
        if decision.phase == "dispatch" and case in ("signing-handoff", "authority"):
            assert decision.deadline == (119.0 if case == "signing-handoff" else 118.0)
            now = decision.deadline
        return decision

    def validate(body):
        nonlocal now, validations
        normalized = real_body(body)
        validations += 1
        if case == "sender" and validations == 2:
            now = 119.0
        return normalized

    async def respond(_request):
        nonlocal now
        if case == "exchange":
            during_exchange.set()
            await unblocked.wait()
        if case == "cleanup":
            now = 114.0
        return _json_reply(RESULT)

    def construct(*args, **kwargs):
        nonlocal now
        response = real_json(*args, **kwargs)
        if case == "serialization":
            now = 119.0
        return response

    async def write(db, **kwargs):
        nonlocal release_connection
        release_connection = db.bind
        return await real_write(db, **kwargs)

    async def close(connection):
        if case == "cleanup" and connection is release_connection and not during_close.is_set():
            during_close.set()
            await advance_from_cleanup.wait()
        await real_close(connection)

    async def buffer(*args, **kwargs):
        answer = await real_buffer(*args, **kwargs)
        sender_replies.append(answer.status)
        return answer

    monkeypatch.setattr(asyncio, "timeout_at", timeout_at)
    monkeypatch.setattr(door_relay, "decide_read", decide)
    monkeypatch.setattr(door_transport, "_request_body", validate)
    monkeypatch.setattr(api, "record_door_release_in", write)
    monkeypatch.setattr(AsyncConnection, "close", close)
    monkeypatch.setattr(door_relay, "JSONResponse", construct)
    monkeypatch.setattr(door_relay, "buffer_door_reply", buffer)
    if case == "sender-rejected":
        (declaration,) = signed_call.settings.mcp_identity.doors
        changed = DoorServer.model_validate(declaration.model_dump() | {"issuer": "different"})
        signed_call.signer = IdentitySigner(
            generate_signing_key(), door_names=frozenset({"tools"}), doors=(changed,)
        )
    has_exchange = case in ("exchange", "release", "serialization", "cleanup")
    if case != "body":
        setup.queue()
    if has_exchange:
        wire.replies.append(respond)
    if case in ("serialization", "cleanup"):
        setup.queue()
    try:
        with capture_logs() as logs:
            async with _running(signed_call.request(CALL, content=chunks())) as task:
                if case in ("body", "exchange", "cleanup"):
                    stage = {
                        "body": during_body,
                        "exchange": during_exchange,
                        "cleanup": during_close,
                    }
                    await _arrive(stage[case])
                    assert not task.done()
                    if case == "cleanup":
                        assert await setup.stored() == await _expected_storage(setup)
                    now = 119.0
                    # Allow the outer timeout's scheduled cancellation to reach the handler.
                    await asyncio.sleep(0)
                    await asyncio.sleep(0)
                    await asyncio.sleep(0)
                    if case == "cleanup":
                        assert not task.done()
                        assert not _read_events(logs, "door.read_released")
                        now = 120.0
                        advance_from_cleanup.set()
                response = await task
    finally:
        unblocked.set()
        advance_from_cleanup.set()
    assert (response.status_code, response.content) == (503, b"")
    assert timeouts[0] == 119.0
    _refusal(logs, 503, reason)
    assert len(wire.calls) == len(wire.signatures) == int(has_exchange)
    assert not _read_events(logs, "door.read_released")
    assert len(_read_events(logs, "door.read_signed")) == int(has_exchange)
    if case == "sender":
        assert sender_replies == [503]
    assert await setup.stored() == (
        await _expected_storage(setup) if case in ("serialization", "cleanup") else (None, None)
    )
    assert not setup.checkouts


@pytest.mark.parametrize("stage", ["dispatch", "release"])
async def test_untyped_decision_failure_propagates(
    signed_call,
    read_setup,
    wire,
    monkeypatch,
    stage,
):
    failure = ConnectionRefusedError("private-decision-failure")
    decide = door_relay.decide_read

    async def failing_decision(*args, **kwargs):
        phase = "release" if "previous" in kwargs else "dispatch"
        if phase == stage:
            raise failure
        return await decide(*args, **kwargs)

    monkeypatch.setattr(door_relay, "decide_read", failing_decision)
    if stage == "release":
        read_setup.queue()
        wire.replies.append(_json_reply(PRIVATE_ERROR))
    with capture_logs() as logs, pytest.raises(ConnectionRefusedError) as raised:
        await signed_call.request(CALL)
    assert raised.value is failure
    assert not _events(logs, "mcp_identity.relay_refused")
    assert not _read_events(logs, "door.read_released")
    assert len(wire.calls) == int(stage == "release")
    assert await read_setup.stored() == (None, None)


async def test_discovery_deadline_includes_agent_retrieval(discovery, wire, monkeypatch):
    loop = asyncio.get_running_loop()
    now = 100.0
    monkeypatch.setattr(loop, "time", lambda: now)
    real_find = door_relay.find_agent_by_derived_uuid_cached
    retrieving, finish = asyncio.Event(), asyncio.Event()

    async def find(*args, **kwargs):
        agent = await real_find(*args, **kwargs)
        retrieving.set()
        await finish.wait()
        return agent

    monkeypatch.setattr(door_relay, "find_agent_by_derived_uuid_cached", find)
    discovery.queue(cold=True)
    try:
        with capture_logs() as logs:
            async with _running(discovery.entry.request()) as task:
                await _arrive(retrieving)
                now = 170.0
                response = await task
    finally:
        finish.set()
    assert (response.status_code, response.content) == (503, b"")
    assert not wire.calls and not wire.signatures
    _refusal(logs, 503, "request_expired")
