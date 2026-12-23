from __future__ import annotations

import asyncio
import errno
import json
import socket
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import httpx
import jwt
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import NameOID
from daimon.core._models import ErasedAccount, ErasureWork
from daimon.core.config import DoorServer, McpIdentitySettings, Settings
from daimon.core.door_registration import erasure_destination, erasure_receivers
from daimon.core.erasure_fanout import exchange_erasure
from daimon.core.erasure_queue import sweep_erasure
from daimon.core.mcp_identity import IdentitySigner, ReservedAudience, encode_seed, identity_signer
from daimon.core.purge import purge_account
from daimon.core.stores import accounts, erasure_work
from daimon.core.stores.erasure_work import ErasureWorkRow
from daimon.testing.factories import make_account, make_tenant
from daimon_door import Door, MemorySpentIds, Refused, digest, key_id
from sqlalchemy import event, select, update
from sqlalchemy.exc import PendingRollbackError, ProgrammingError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

ACCOUNT = UUID(int=1)
OTHER_ACCOUNT = UUID(int=2)
REQUEST = UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
WORKSPACE = "discord:1"
URL = "https://records.example/mcp"
ORIGIN = "https://records.example:443"
TARGET = ORIGIN + "/daimon/v1/erasure"
ROUTE = {"workspace": WORKSPACE, "server": "records", "issuer": "daimon", "origin": ORIGIN}
OTHER_ROUTE = {**ROUTE, "server": "records-other", "origin": "https://other.example:443"}
NOW = datetime.fromtimestamp(1_800_000_000, UTC)
PREVIEW = b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}'
ERASE = b'{"v":1,"op":"erase","erased":true,"counts":{"records":2}}'
PERSON = (
    b'{"person":{"account_id":"00000000-0000-0000-0000-000000000001",'
    b'"chat_users":[],"emails":[],"github_ids":[]},'
    b'"request_id":"3732b570-4f02-562a-86b0-cf1b31cef65b","v":1}'
)
PREVIEW_BODY = b'{"op":"preview",' + PERSON[1:]
ERASE_BODY = b'{"op":"erase",' + PERSON[1:]
PUBLIC_IP = "3000::1"
SECRET_TEXT = "synthetic-private-input"
TABLE = ErasureWork.__table__


def _clock() -> datetime:
    return NOW


def _timestamp() -> float:
    return NOW.timestamp()


def _declaration(**overrides: object) -> DoorServer:
    return DoorServer.model_validate(
        {
            "name": "records",
            "url": URL,
            "issuer": "daimon",
            "audience": "records",
            "workspaces": [WORKSPACE],
            "door": {"tools": [], "erasure": True},
            **overrides,
        }
    )


def _settings(*entries, key=None, **overrides) -> Settings:
    identity = {"servers": entries}
    if key is not None:
        identity["signing_key"] = encode_seed(key)
    return Settings(
        _env_file=None,
        database={"url": "postgresql+asyncpg://example@database.invalid/example"},
        mcp_identity=identity,
        **overrides,
    )


def _ordinary(url: str, *, name: str = "ordinary", bearer: bool = False) -> dict:
    if bearer:
        return {
            "name": name,
            "url": url,
            "auth": "bearer",
            "agents": ["example"],
            "workspaces": [WORKSPACE],
        }
    return {"name": name, "url": url, "issuer": "example-issuer", "audience": name}


@pytest.fixture
def key() -> Ed25519PrivateKey:
    return Ed25519PrivateKey.generate()


@pytest.fixture
def sessions(db_clean, db_committing_engine):
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


@pytest.fixture
async def live_work(sessions) -> ErasureWorkRow:
    async with sessions.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        await make_account(session, id=ACCOUNT, tenant=tenant)
        return await erasure_work.ensure_work(session, account_id=ACCOUNT, **ROUTE)


@pytest.fixture
async def pending(sessions, live_work) -> ErasureWorkRow:
    async with sessions.begin() as session:
        await accounts.delete_account(session, account_id=ACCOUNT)
    return live_work


@pytest.fixture
async def erase_work(sessions, pending) -> ErasureWorkRow:
    async with sessions.begin() as session:
        assert await erasure_work.apply_answer(session, work=pending, body=PREVIEW)
    return replace(pending, op="erase")


async def _pending(sessions, request_id=REQUEST):
    async with sessions() as session:
        return await erasure_work.get_pending(session, request_id=request_id)


async def _allow_dispatch() -> bool:
    return True


async def _dispatch(
    sessions, settings, *, signer, request_id=REQUEST, may_dispatch=_allow_dispatch
) -> bool:
    return await exchange_erasure(
        sessions,
        settings=settings,
        signer=signer,
        request_id=request_id,
        clock=_clock,
        may_dispatch=may_dispatch,
    )


async def _pass(sessions, settings, *, stopping=lambda: False) -> bool:
    return await sweep_erasure(
        sessions,
        settings=settings,
        signer=identity_signer(settings.mcp_identity),
        clock=_clock,
        stopping=stopping,
        may_dispatch=_allow_dispatch,
    )


def _assert_warning(logs, work: ErasureWorkRow | None, reason: str) -> None:
    assert logs == [
        {
            "event": "erasure.exchange_failed",
            "log_level": "warning",
            "request_id": str(REQUEST),
            "server": work.server if work is not None else None,
            "op": work.op if work is not None else None,
            "reason": reason,
        }
    ], "the event must contain only the fixed operational fields"


class _ReplyStream(httpx.AsyncByteStream):
    def __init__(
        self,
        chunks: tuple[bytes, ...],
        *,
        interrupt: Exception | None = None,
        close_error: Exception | None = None,
        observe: Callable[[], None] = lambda: None,
    ) -> None:
        self.chunks = chunks
        self.interrupt = interrupt
        self.close_error = close_error
        self.observe = observe
        self.read: list[bytes] = []

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self.chunks:
            self.observe()
            self.read.append(chunk)
            yield chunk
        if self.interrupt is not None:
            raise self.interrupt

    async def aclose(self) -> None:
        if self.close_error is not None:
            raise self.close_error


def _reply(body: bytes, *, status: int = 200, headers=None) -> httpx.Response:
    return httpx.Response(
        status,
        headers={"Content-Type": "application/json"} if headers is None else headers,
        stream=_ReplyStream((body,)),
    )


class _Wire(httpx.AsyncBaseTransport):
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.constructors: list[dict[str, object]] = []
        self.queries: list[tuple[str, int]] = []
        self.addresses = [PUBLIC_IP, "3000::2"]
        self.replies: list[Callable[[httpx.Request], Awaitable[httpx.Response]]] = []
        self.observe: Callable[[], None] = lambda: None

    def transport(self, **kwargs: object) -> _Wire:
        self.constructors.append(kwargs)
        return self

    def resolve(
        self, host: str, port: int
    ) -> list[tuple[socket.AddressFamily, socket.SocketKind, int, str, tuple[str, int]]]:
        self.observe()
        self.queries.append((host, port))
        return [
            (
                socket.AF_INET6 if ":" in address else socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                (address, port),
            )
            for address in self.addresses
        ]

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.observe()
        self.requests.append(request)
        assert self.replies, "an unplanned outbound request reached the transport"
        return await self.replies.pop(0)(request)

    async def aclose(self) -> None:
        self.observe()

    def queue(self, reply: httpx.Response | Exception) -> None:
        async def send(_: httpx.Request) -> httpx.Response:
            if isinstance(reply, Exception):
                raise reply
            return reply

        self.replies.append(send)


@pytest.fixture
async def wire(monkeypatch: pytest.MonkeyPatch) -> _Wire:
    wire = _Wire()
    loop = asyncio.get_running_loop()
    getaddrinfo = loop.getaddrinfo
    receiver_endpoints = {
        ("records.example", 443),
        ("other.example", 9443),
        ("receiver.local", 443),
        ("127.0.0.1", 443),
        ("bücher.example", 443),
        ("xn--bcher-kva.example", 443),
    }

    async def resolve(host: bytes | str | None, port: bytes | str | int | None, **kwargs: int):
        # Asyncpg also uses this loop to resolve new database connections.
        if isinstance(host, str) and isinstance(port, int) and (host, port) in receiver_endpoints:
            return wire.resolve(host, port)
        return await getaddrinfo(host, port, **kwargs)

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", wire.transport)
    monkeypatch.setattr(loop, "getaddrinfo", resolve)
    return wire


@dataclass
class _ReceiverRecords:
    answers: dict[str, bytes] = field(default_factory=dict)
    deletions: list[str] = field(default_factory=list)


def _door(key: Ed25519PrivateKey, name: str = "records") -> Door:
    return Door(
        name,
        [key.public_key()],
        workspace=WORKSPACE,
        issuer="daimon",
        spent=MemorySpentIds(_timestamp),
        tools=(),
        clock=_timestamp,
    )


def _receiver(door: Door, records: _ReceiverRecords, *, lose_reply: bool = False):
    async def answer(request: httpx.Request) -> httpx.Response:
        try:
            erasure = await door.erasure(request.headers["authorization"], request.content)
        except Refused:
            return _reply(b"", status=401)
        if erasure.op == "preview":
            return _reply(PREVIEW)
        if erasure.request_id not in records.answers:
            records.answers[erasure.request_id] = ERASE
            records.deletions.append(erasure.account_id)
        if lose_reply:
            raise httpx.ReadError(SECRET_TEXT)
        return _reply(records.answers[erasure.request_id])

    return answer


def _watch_encoding(monkeypatch):
    attempted = []
    encode = jwt.encode

    def observed(*args, **kwargs):
        attempted.append(True)
        return encode(*args, **kwargs)

    monkeypatch.setattr(jwt, "encode", observed)
    return attempted


def test_erasure_selection_uses_opt_in_and_workspace() -> None:
    records = _declaration()
    opted_out = _declaration(
        name="opted-out", audience="opted-out", door={"tools": [], "erasure": False}
    )
    omitted = _declaration(name="omitted", audience="omitted", door={"tools": []})
    slack = _declaration(
        name="other-path",
        audience="other-path",
        url="https://records.example/other",
        workspaces=["slack:workspace-1"],
        door={"tools": [["lookup", "read"]], "erasure": True},
    )
    teams = _declaration(name="outside", audience="outside", workspaces=["teams:workspace-1"])
    second = _declaration(name="second", audience="second", url="https://other.example/mcp")
    settings = _settings(opted_out, records, teams, omitted, slack, second)
    doors = settings.mcp_identity.doors
    workspaces = frozenset({WORKSPACE, "slack:workspace-1"})
    assert erasure_receivers((*doors, records), workspaces=workspaces) == (
        ("discord:1", "records", "daimon", "https://records.example:443"),
        ("slack:workspace-1", "other-path", "daimon", "https://records.example:443"),
        ("discord:1", "second", "daimon", "https://other.example:443"),
    ), "opted-in workspace routes survive empty read setup and origin conflicts"
    assert erasure_receivers((opted_out, omitted), workspaces=workspaces) == ()
    assert erasure_receivers(doors, workspaces=frozenset()) == ()


@pytest.mark.parametrize(
    ("url", "origin"),
    [
        ("https://Records.Example/mcp", "https://records.example:443"),
        ("https://records.example.:443/other", "https://records.example:443"),
        ("https://bücher.example/mcp", "https://xn--bcher-kva.example:443"),
        ("https://records.example:9443/a/b", "https://records.example:9443"),
        ("https://records.example:8443/mcp", "https://records.example:8443"),
        ("https://[2606:4700:4700::1111]/mcp", "https://[2606:4700:4700::1111]:443"),
    ],
)
def test_erasure_origin_matches_the_http_destination(url, origin) -> None:
    door = _declaration(url=url)
    work = ErasureWorkRow(REQUEST, ACCOUNT, **{**ROUTE, "origin": origin}, op="preview")
    assert erasure_receivers((door,), workspaces=frozenset({WORKSPACE})) == (
        (WORKSPACE, "records", "daimon", origin),
    ), "the stored origin uses the HTTP hostname and effective port without the MCP path"
    assert erasure_destination(_settings(door), work=work) == (door, origin + "/daimon/v1/erasure")


@pytest.mark.parametrize(
    "url",
    [
        "https://./mcp",
        "https://records.example:0/mcp",
        "https://records.example:65536/mcp",
        "https://example@records.example/mcp",
        "https://records.example/mcp?query",
        "https://records.example/mcp#fragment",
        "https://[fe80::1%25example]/mcp",
        "https://records%2eexample/mcp",
    ],
)
def test_invalid_origins_fail_the_entire_selection(url) -> None:
    # Copy without revalidation to exercise the selection boundary even for inputs
    # already rejected by declaration parsing.
    invalid = _declaration(name="invalid", audience="invalid").model_copy(update={"url": url})
    with pytest.raises(ValueError, match=r"^Invalid erasure receiver origin\.$"):
        erasure_receivers((_declaration(), invalid), workspaces=frozenset({WORKSPACE}))


def test_untrimmed_issuer_fails_the_entire_selection() -> None:
    invalid = _declaration(name="invalid", audience="invalid", issuer=" daimon")
    with pytest.raises(ValueError, match=r"^Invalid erasure identity\.$"):
        erasure_receivers((_declaration(), invalid), workspaces=frozenset({WORKSPACE}))


@pytest.mark.parametrize(
    "change",
    [
        "removed",
        "renamed",
        "opted-out",
        "workspace",
        "issuer",
        "hostname",
        "port",
        "ordinary",
        "signer-without-door",
        "stale-signer",
    ],
)
async def test_only_the_current_exact_receiver_can_sign(
    change,
    sessions,
    pending,
    key,
    wire,
    monkeypatch,
) -> None:
    original = _declaration()
    settings = _settings(original, key=key)
    exact_signer = identity_signer(settings.mcp_identity)
    assert exact_signer is not None
    changed = {
        "renamed": {"name": "renamed", "audience": "renamed"},
        "opted-out": {"door": {"tools": [], "erasure": False}},
        "workspace": {"workspaces": ["slack:workspace-1"]},
        "issuer": {"issuer": "other-issuer"},
        "hostname": {"url": "https://other.example/mcp"},
        "port": {"url": "https://records.example:9443/mcp"},
    }
    reason = "registration_missing"
    if change == "removed":
        current = _settings(key=key)
    elif change == "ordinary":
        current = _settings(_ordinary(URL, name="records"), key=key)
    elif change in ("signer-without-door", "stale-signer"):
        current = settings
        declarations = (
            ()
            if change == "signer-without-door"
            else (_declaration(url="https://records.example/old-path"),)
        )
        reason = "registration_conflict"
    else:
        current = _settings(_declaration(**changed[change]), key=key)

    if reason == "registration_conflict":
        signer = identity_signer(_settings(*declarations, key=key).mcp_identity)
        expected_destination = (original, TARGET)
    else:
        signer = identity_signer(current.mcp_identity)
        expected_destination = reason
    assert signer is not None
    encoded = _watch_encoding(monkeypatch)
    try:
        signer.erasure_request(settings=current, work=pending, now=NOW)
    except ReservedAudience as refused:
        signing_refusal = str(refused)
    else:
        signing_refusal = None
    assert encoded == [], "a mismatched declaration must be refused before encoding"
    assert signing_refusal == reason
    assert erasure_destination(current, work=pending) == expected_destination
    with capture_logs() as logs:
        assert not await _dispatch(sessions, current, signer=signer)
    _assert_warning(logs, pending, reason)
    assert encoded == wire.requests == []
    assert await _pending(sessions) == pending

    wire.replies.append(_receiver(_door(key), _ReceiverRecords()))
    assert await _dispatch(sessions, settings, signer=exact_signer)
    assert await _pending(sessions) == replace(pending, op="erase")


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("own-upstream", "registration_conflict"),
        ("root", "registration_conflict"),
        ("root-credentials", "registration_conflict"),
        ("root-query", "registration_conflict"),
        ("root-fragment", "registration_conflict"),
        ("ordinary", "registration_conflict"),
        ("bearer", "registration_conflict"),
        ("watch", "registration_conflict"),
        ("oauth", "registration_conflict"),
        ("other-path", "registration_conflict"),
        ("empty-agents", "registration_conflict"),
        ("opted-out", "registration_conflict"),
        ("encoded", "registration_conflict"),
        ("trailing-dot", "registration_conflict"),
        ("unproved", "registration_conflict"),
        ("invalid-other-destination", "registration_conflict"),
        ("corrupt-empty", "registration_conflict"),
        ("duplicates-with-opt-out", "registration_conflict"),
        ("invalid-with-opt-out", "registration_conflict"),
        ("invalid-workspace", "registration_conflict"),
        ("unexpected-registry-error", "registration_conflict"),
        ("issuer-with-collision", "registration_missing"),
        ("distinct-path", None),
        ("distinct-port", None),
    ],
)
async def test_erasure_destination_must_be_unambiguous(
    case,
    reason,
    sessions,
    pending,
    key,
    wire,
    monkeypatch,
) -> None:
    door = _declaration()
    entries = [door]
    settings_fields = {}
    if case == "own-upstream":
        entries = [_declaration(url=TARGET)]
    elif case.startswith("root"):
        settings_fields["mcp"] = {
            "public_url": {
                "root": TARGET,
                "root-credentials": "https://example@management.example/mcp",
                "root-query": "https://management.example/mcp?query",
                "root-fragment": "https://management.example/mcp#fragment",
            }[case]
        }
    elif case in ("ordinary", "bearer", "encoded", "trailing-dot", "distinct-path"):
        address = {
            "encoded": "https://records.example/daimon/v1/%65rasure?example=1",
            "trailing-dot": "https://records.example./daimon/v1/erasure",
            "distinct-path": "https://records.example/ordinary",
        }.get(case, TARGET)
        entries.append(_ordinary(address, bearer=case == "bearer"))
    elif case == "watch":
        settings_fields["watches"] = {
            "pollable_tools": [
                {
                    "server": TARGET,
                    "tool": "status",
                    "credential": "none",
                    "returns_chat": False,
                }
            ]
        }
    elif case == "oauth":
        settings_fields["mcp_oauth"] = {
            "clients": [
                {
                    "authorization_server_host": "login.example",
                    "mcp_servers": [TARGET],
                    "client_id": "example-client",
                    "client_secret": SECRET_TEXT,
                }
            ]
        }
    elif case in ("other-path", "empty-agents", "opted-out", "distinct-port"):
        entries.append(
            _declaration(
                name="other",
                audience="other",
                url="https://records.example:9443/other"
                if case == "distinct-port"
                else "https://records.example/other",
                agents=[] if case == "empty-agents" else ["example"],
                workspaces=["teams:workspace-2"],
                door={"tools": [], "erasure": case != "opted-out"},
            )
        )
    elif case == "unproved":
        entries.append(_ordinary("https://./mcp"))
    elif case == "corrupt-empty":
        entries = []
    elif case == "issuer-with-collision":
        entries = [_declaration(issuer="other-issuer"), _ordinary(TARGET)]
    current = _settings(*entries, key=key, **settings_fields)
    signer = identity_signer(current.mcp_identity)
    assert signer is not None

    if case == "corrupt-empty":
        current.mcp_identity.servers.append(door)
    elif case in (
        "duplicates-with-opt-out",
        "invalid-other-destination",
        "invalid-with-opt-out",
        "invalid-workspace",
    ):
        opted_out = _declaration(door={"tools": [], "erasure": False})
        other = _declaration(name="other", audience="other", url="https://other.example/mcp")
        broken = {
            "invalid-other-destination": (
                door,
                other.model_copy(update={"url": "https://./mcp"}),
            ),
            "duplicates-with-opt-out": (opted_out, door),
            "invalid-with-opt-out": (opted_out.model_copy(update={"url": "https://./mcp"}),),
            "invalid-workspace": (door.model_copy(update={"workspaces": frozenset()}),),
        }[case]
        monkeypatch.setattr(McpIdentitySettings, "doors", property(lambda _: broken))
    elif case == "unexpected-registry-error":

        def unavailable(_):
            raise RuntimeError(SECRET_TEXT)

        monkeypatch.setattr(McpIdentitySettings, "ordinary_servers", property(unavailable))

    if reason is None:
        assert erasure_destination(current, work=pending) == (door, TARGET)
        wire.replies.append(_receiver(_door(key), _ReceiverRecords()))
        assert await _dispatch(sessions, current, signer=signer)
        assert await _pending(sessions) == replace(pending, op="erase")
    else:
        encoded = _watch_encoding(monkeypatch)
        assert erasure_destination(current, work=pending) == reason
        with pytest.raises(ReservedAudience, match=f"^{reason}$"):
            signer.erasure_request(settings=current, work=pending, now=NOW)
        with capture_logs() as logs:
            assert not await _dispatch(sessions, current, signer=signer)
        _assert_warning(logs, pending, reason)
        assert encoded == wire.requests == []
        assert await _pending(sessions) == pending


async def test_missing_signer_leaves_the_request_outstanding(sessions, pending, key, wire) -> None:
    declaration = _declaration()
    settings = _settings(declaration)
    assert identity_signer(settings.mcp_identity) is None
    with capture_logs() as logs:
        assert not await _dispatch(sessions, settings, signer=None)
    _assert_warning(logs, pending, "signer_missing")
    assert wire.requests == []
    assert await _pending(sessions) == pending

    settings = _settings(declaration, key=key)
    wire.replies.append(_receiver(_door(key), _ReceiverRecords()))
    assert await _dispatch(sessions, settings, signer=identity_signer(settings.mcp_identity))


@pytest.mark.parametrize("purged", [False, True], ids=["plain-deletion", "purge"])
async def test_exchange_requires_committed_account_absence(
    purged,
    sessions,
    live_work,
    key,
    wire,
    monkeypatch,
) -> None:
    settings = _settings(_declaration(), key=key)
    signer = identity_signer(settings.mcp_identity)
    encoded = _watch_encoding(monkeypatch)
    with capture_logs() as logs:
        assert not await _dispatch(sessions, settings, signer=signer, request_id=UUID(int=0))
        assert not await _dispatch(sessions, settings, signer=signer)
        async with sessions() as deleting:
            assert await accounts.delete_account(deleting, account_id=ACCOUNT) == 1
            assert not await _dispatch(sessions, settings, signer=signer)
            await deleting.rollback()
        assert not await _dispatch(sessions, settings, signer=signer)
    assert logs == encoded == wire.requests == []

    if purged:

        async def no_provider_calls(session_ids):
            assert not session_ids

        await purge_account(
            doors=(),
            confirmation=None,
            sm=sessions,
            account_id=ACCOUNT,
            delete_provider=no_provider_calls,
        )
    else:
        async with sessions.begin() as deleting:
            assert await accounts.delete_account(deleting, account_id=ACCOUNT) == 1
    async with sessions() as observing:
        assert (await observing.get(ErasedAccount, ACCOUNT) is not None) is purged

    wire.replies.append(_receiver(_door(key), _ReceiverRecords()))
    assert await _dispatch(sessions, settings, signer=signer)
    work = replace(live_work, op="erase")
    assert await _pending(sessions) == work
    async with sessions.begin() as acknowledging:
        assert (
            await erasure_work.acknowledge(
                acknowledging,
                work=work,
                local_user="example-operator",
            )
            == "recorded"
        )
    with capture_logs() as logs:
        assert not await _dispatch(sessions, settings, signer=signer)
    assert logs == []
    assert len(encoded) == len(wire.requests) == 1


async def test_signed_preview_then_erase_commits_one_step_each(
    sessions,
    key,
    wire,
) -> None:
    async with sessions.begin() as session:
        home = await make_tenant(session, workspace_id="1")
        await make_account(session, id=ACCOUNT, tenant=home)
        tenant = await make_tenant(session, workspace_id="2")
        await make_account(session, id=OTHER_ACCOUNT, tenant=tenant)
        untouched = await erasure_work.ensure_work(session, account_id=OTHER_ACCOUNT, **ROUTE)
        other = await erasure_work.ensure_work(session, account_id=ACCOUNT, **OTHER_ROUTE)

    settings = _settings(_declaration(), key=key)
    deletion = await purge_account(
        sm=sessions, account_id=ACCOUNT, doors=settings.mcp_identity.doors, confirmation=None
    )
    live_work = await _pending(sessions)
    assert live_work == ErasureWorkRow(
        UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        ACCOUNT,
        "discord:1",
        "records",
        "daimon",
        "https://records.example:443",
        "preview",
    )
    assert deletion.receiver_cleanup_queued is True

    signer = IdentitySigner(
        key,
        door_names=settings.mcp_identity.door_names,
        doors=settings.mcp_identity.doors,
        ttl=timedelta(seconds=5),
    )
    records = _ReceiverRecords()
    answer = _receiver(_door(key), records)

    def check_request(request: httpx.Request, body: bytes, op: str, logs: list) -> str:
        assert request.method == "POST"
        assert request.url.path == "/daimon/v1/erasure"
        assert request.url.port is None, "the default HTTPS port needs no wire suffix"
        assert request.headers["host"] == "records.example"
        assert request.headers["content-type"] == request.headers["accept"] == "application/json"
        assert set(request.headers) == {
            "host",
            "authorization",
            "content-type",
            "accept",
            "accept-encoding",
            "connection",
            "user-agent",
            "content-length",
        }, "no MCP credentials or protocol headers are included"
        assert request.content == body, "the exact canonical bytes carry only the account ID"
        token = request.headers["authorization"].removeprefix("Bearer ")
        assert jwt.get_unverified_header(token) == {
            "alg": "EdDSA",
            "typ": "JWT",
            "kid": key_id(key.public_key()),
        }
        claims = jwt.decode(
            token,
            key.public_key(),
            algorithms=["EdDSA"],
            audience="records",
            options={"verify_iat": False, "verify_exp": False},
        )
        token_id = claims.pop("jti")
        assert UUID(hex=token_id).version == 4
        assert claims == {
            "iss": "daimon",
            "aud": "records",
            "iat": 1_800_000_000,
            "exp": 1_800_000_120,
            "purpose": "erasure",
            "op": op,
            "body_sha": digest(body.decode("utf-8")),
        }, f"wrong signed claims, exchange events: {logs}"
        return token_id

    wire.replies.extend((answer, answer))
    with capture_logs() as logs:
        preview_committed = await _dispatch(sessions, settings, signer=signer)
        assert len(wire.requests) == 1
        preview_token_id = check_request(wire.requests[0], PREVIEW_BODY, "preview", logs)
        assert preview_committed
        assert await _pending(sessions) == replace(live_work, op="erase")
        assert records.answers == {} and records.deletions == []

        assert await _dispatch(sessions, settings, signer=signer)
        assert len(wire.requests) == 2
        erase_token_id = check_request(wire.requests[1], ERASE_BODY, "erase", logs)
        assert await _pending(sessions) == "missing"
        assert not await _dispatch(sessions, settings, signer=signer)
    assert logs == []
    assert len(wire.requests) == 2, "a removed request cannot be sent again"
    assert records.answers == {str(REQUEST): ERASE}
    assert records.deletions == [str(ACCOUNT)]
    async with sessions() as session:
        assert await accounts.get_account(session, OTHER_ACCOUNT) is not None
        assert await erasure_work.for_account(session, account_id=OTHER_ACCOUNT) == (untouched,)
        assert await erasure_work.for_account(session, account_id=ACCOUNT) == (other,)

    assert preview_token_id != erase_token_id
    assert wire.queries == [("records.example", 443), ("records.example", 443)]


async def test_changed_body_and_spent_token_are_refused(sessions, pending, key, wire) -> None:
    settings = _settings(_declaration(), key=key)
    signer = identity_signer(settings.mcp_identity)
    door = _door(key)

    async def altered(request: httpx.Request) -> httpx.Response:
        credential = request.headers["authorization"]
        changed = request.content.replace(b'"v":1', b'"v":2')
        with pytest.raises(Refused) as refused:
            await door.erasure(credential, changed)
        assert refused.value.code == "erasure_body_differs"
        with pytest.raises(Refused) as reused:
            await door.erasure(credential, request.content)
        assert reused.value.code == "already_used"
        return _reply(b"", status=401)

    wire.replies.append(altered)
    with capture_logs() as logs:
        assert not await _dispatch(sessions, settings, signer=signer)
    _assert_warning(logs, pending, "refused")
    assert await _pending(sessions) == pending

    wire.replies.append(_receiver(door, _ReceiverRecords()))
    assert await _dispatch(sessions, settings, signer=signer)
    request = wire.requests[-1]
    with pytest.raises(Refused) as reused:
        await door.erasure(request.headers["authorization"], request.content)
    assert reused.value.code == "already_used"


async def test_pass_restarts_after_an_erase_reply_is_lost(sessions, erase_work, key, wire) -> None:
    records = _ReceiverRecords()
    settings = _settings(_declaration(), key=key)
    wire.replies.append(_receiver(_door(key), records, lose_reply=True))
    with capture_logs() as logs:
        assert not await _pass(sessions, settings)
    _assert_warning(logs, erase_work, "unreachable")
    assert wire.requests[0].content == ERASE_BODY, "the first erase uses the recorded identity"
    assert records.answers == {str(REQUEST): ERASE}
    assert records.deletions == [str(ACCOUNT)]
    assert await _pending(sessions) == erase_work

    replayed = _receiver(_door(key), records)
    replies = []

    async def replay(request):
        reply = await replayed(request)
        replies.append(await reply.aread())
        return _reply(replies[-1], status=reply.status_code)

    wire.replies.append(replay)
    restarted_settings = _settings(_declaration(), key=key)
    restarted_sessions = async_sessionmaker(sessions.kw["bind"], expire_on_commit=False)
    assert await _pass(restarted_sessions, restarted_settings)
    assert await _pending(sessions) == "missing"
    first, second = wire.requests
    assert first.content == second.content == ERASE_BODY
    assert first.headers["authorization"] != second.headers["authorization"]
    assert replies == [ERASE]
    assert records.deletions == [str(ACCOUNT)]


def _public_ca() -> tuple[str, bytes]:
    key = Ed25519PrivateKey.generate()
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "synthetic receiver CA")])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(datetime(2025, 1, 1, tzinfo=UTC))
        .not_valid_after(datetime(2035, 1, 1, tzinfo=UTC))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, algorithm=None)
    )
    return (
        cert.public_bytes(serialization.Encoding.PEM).decode(),
        cert.public_bytes(serialization.Encoding.DER),
    )


async def test_exchange_keeps_public_address_pinning_and_receiver_trust(
    sessions,
    live_work,
    key,
    wire,
    monkeypatch,
) -> None:
    updated_ca, updated_der = _public_ca()
    previous_ca, previous_der = _public_ca()
    primary = _declaration(ca_certificate=previous_ca)
    other = _declaration(
        name="records-other", audience="records-other", url="https://other.example:9443/mcp"
    )
    other_route = {**OTHER_ROUTE, "origin": "https://other.example:9443"}
    async with sessions.begin() as session:
        separate = await erasure_work.ensure_work(session, account_id=ACCOUNT, **other_route)
        await accounts.delete_account(session, account_id=ACCOUNT)

    options = []
    real_client = httpx.AsyncClient

    def observe_client(**kwargs):
        options.append(kwargs)
        return real_client(**kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", observe_client)
    current = _declaration(ca_certificate=updated_ca)
    before = _settings(primary, other, key=key)
    after = _settings(current, other, key=key)
    wire.replies.append(_receiver(_door(key), _ReceiverRecords()))
    wire.queue(_reply(PREVIEW))
    assert await _dispatch(sessions, after, signer=identity_signer(after.mcp_identity))
    assert await _dispatch(
        sessions,
        before,
        signer=identity_signer(before.mcp_identity),
        request_id=separate.request_id,
    )
    assert await _pending(sessions) == replace(live_work, op="erase")
    assert await _pending(sessions, separate.request_id) == replace(separate, op="erase")

    first, second = wire.requests
    assert [request.url.host for request in wire.requests] == [PUBLIC_IP, PUBLIC_IP]
    assert first.headers["host"] == first.extensions["sni_hostname"] == "records.example"
    assert second.extensions["sni_hostname"] == "other.example"
    assert second.headers["host"] == "other.example:9443"
    assert second.url.port == 9443
    assert [request.headers["accept-encoding"] for request in wire.requests] == [
        "identity",
        "identity",
    ]
    assert wire.queries == [("records.example", 443), ("other.example", 9443)]
    for arguments in options:
        assert arguments["trust_env"] is arguments["follow_redirects"] is False
        assert arguments["timeout"] == 30
    custom, default = wire.constructors
    context = custom.get("verify")
    assert isinstance(context, ssl.SSLContext), "the inner transport must receive receiver trust"
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    assert updated_der in context.get_ca_certs(binary_form=True)
    assert previous_der not in context.get_ca_certs(binary_form=True)
    default_context = default["verify"]
    assert isinstance(default_context, ssl.SSLContext)
    assert updated_der not in default_context.get_ca_certs(binary_form=True)
    assert default_context is not context
    assert custom["trust_env"] is default["trust_env"] is False


@pytest.mark.parametrize(
    ("host", "addresses", "resolved"),
    [
        ("127.0.0.1", [PUBLIC_IP], False),
        ("receiver.local", [PUBLIC_IP], False),
        ("records.example", ["127.0.0.1"], True),
        ("records.example", [PUBLIC_IP, "127.0.0.1"], True),
        ("records.example", [], True),
        ("bücher.example", [PUBLIC_IP], False),
    ],
)
async def test_unproved_address_never_reaches_the_wire(
    host,
    addresses,
    resolved,
    sessions,
    live_work,
    key,
    wire,
) -> None:
    door = _declaration(url=f"https://{host}/mcp")
    settings = _settings(door, key=key)
    (route,) = erasure_receivers((door,), workspaces=frozenset({WORKSPACE}))
    workspace, server, issuer, origin = route
    async with sessions.begin() as session:
        work = await erasure_work.ensure_work(
            session,
            account_id=ACCOUNT,
            workspace=workspace,
            server=server,
            issuer=issuer,
            origin=origin,
        )
        await accounts.delete_account(session, account_id=ACCOUNT)
    wire.addresses = addresses
    with capture_logs() as logs:
        assert not await _dispatch(
            sessions,
            settings,
            signer=identity_signer(settings.mcp_identity),
            request_id=work.request_id,
        )
    assert logs == [
        {
            "event": "erasure.exchange_failed",
            "log_level": "warning",
            "request_id": str(work.request_id),
            "server": "records",
            "op": "preview",
            "reason": "registration_conflict",
        }
    ]
    assert wire.requests == []
    assert wire.queries == ([(host, 443)] if resolved else [])
    assert await _pending(sessions, work.request_id) == work


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("connect", "unreachable"),
        ("tls", "unreachable"),
        ("timeout", "unreachable"),
        ("partial-stream", "unreachable"),
        ("stream-close", "unreachable"),
        ("client-close", "unreachable"),
        (301, "invalid_answer"),
        (307, "invalid_answer"),
        (201, "invalid_answer"),
        (202, "invalid_answer"),
        (204, "invalid_answer"),
        (401, "refused"),
        (403, "refused"),
        (429, "busy"),
        (500, "busy"),
        (503, "busy"),
    ],
)
async def test_http_failure_never_confirms_work(
    case,
    reason,
    sessions,
    pending,
    key,
    wire,
    monkeypatch,
) -> None:
    work = pending
    if case != "connect":
        async with sessions.begin() as session:
            assert await erasure_work.apply_answer(session, work=pending, body=PREVIEW)
        work = replace(pending, op="erase")
    settings = _settings(_declaration(), key=key)
    deadline_arguments = []
    deadline = None
    if isinstance(case, int):
        wire.queue(
            _reply(
                ERASE,
                status=case,
                headers={
                    "Content-Type": "application/json",
                    "Location": "https://elsewhere.example/target",
                },
            )
        )
    elif case == "connect":
        wire.queue(httpx.ConnectError(SECRET_TEXT))
    elif case == "tls":
        wire.queue(ssl.SSLCertVerificationError(SECRET_TEXT))
    elif case == "timeout":

        class Deadline:
            active = False

            async def __aenter__(self):
                self.active = True

            async def __aexit__(self, *_):
                self.active = False

        deadline = Deadline()

        def inject_timeout(seconds):
            deadline_arguments.append(seconds)
            return deadline

        async def answer(_):
            if deadline.active:
                raise TimeoutError(SECRET_TEXT)
            return _reply(ERASE)

        monkeypatch.setattr(asyncio, "timeout", inject_timeout)
        wire.replies.append(answer)
    elif case == "partial-stream":
        wire.queue(
            httpx.Response(
                200,
                headers={"Content-Type": "application/json"},
                stream=_ReplyStream((ERASE[:10],), interrupt=httpx.ReadError(SECRET_TEXT)),
            )
        )
    elif case == "stream-close":
        wire.queue(
            httpx.Response(
                200,
                headers={"Content-Type": "application/json"},
                stream=_ReplyStream((ERASE,), close_error=OSError(SECRET_TEXT)),
            )
        )
    else:

        async def close():
            raise OSError(SECRET_TEXT)

        monkeypatch.setattr(wire, "aclose", close)
        wire.queue(_reply(ERASE))
    with capture_logs() as logs:
        assert not await _dispatch(
            sessions, settings, signer=identity_signer(settings.mcp_identity)
        )
    _assert_warning(logs, work, reason)
    assert await _pending(sessions) == work
    assert len(wire.requests) == 1
    assert wire.queries == [("records.example", 443)]
    if deadline is not None:
        assert deadline_arguments == [30]
        assert not deadline.active


JSON_HEADER = ("content-type", "application/json")


@pytest.mark.parametrize(
    ("headers", "size", "accepted"),
    [
        pytest.param([], 0, False, id="absent-type"),
        pytest.param([JSON_HEADER] * 2, 0, False, id="repeated-type"),
        pytest.param(
            [("content-type", "application/json, application/json")], 0, False, id="comma-joined"
        ),
        pytest.param([("content-type", "text/plain")], 0, False, id="wrong-type"),
        pytest.param([("content-type", "text/event-stream")], 0, False, id="event-stream"),
        pytest.param(
            [("content-type", "application/json; charset=latin-1")], 0, False, id="foreign-charset"
        ),
        pytest.param(
            [("content-type", "application/json; charset=utf-8; CHARSET=utf-8")],
            0,
            False,
            id="repeated-charset",
        ),
        pytest.param(
            [("content-type", "application/json; charset=utf-8; charset=latin-1")],
            0,
            False,
            id="conflicting-charset",
        ),
        pytest.param([JSON_HEADER, ("mcp-session-id", "example")], 0, False, id="stateful"),
        pytest.param([JSON_HEADER, ("content-encoding", "gzip")], 0, False, id="gzip"),
        pytest.param([JSON_HEADER, ("content-encoding", "br")], 0, False, id="foreign-encoding"),
        pytest.param(
            [("content-type", ' Application/JSON ; charset="UTF-8"')],
            262144,
            True,
            id="exact-limit",
        ),
        pytest.param([JSON_HEADER], 262145, False, id="one-past-limit"),
    ],
)
async def test_only_bounded_stateless_json_reaches_the_store(
    headers,
    size,
    accepted,
    sessions,
    erase_work,
    key,
    wire,
    monkeypatch,
) -> None:
    original = erasure_work.apply_answer
    received = []

    async def observe(session, *, work, body):
        received.append(body)
        return await original(session, work=work, body=body)

    monkeypatch.setattr(erasure_work, "apply_answer", observe)
    padding = b" " * max(0, size - len(ERASE))
    chunks = (ERASE, padding) if size else (ERASE,)
    if size == 262145:
        chunks += (b"unused",)
    stream = _ReplyStream(chunks)
    wire.queue(httpx.Response(200, headers=headers, stream=stream))
    settings = _settings(_declaration(), key=key)
    with capture_logs() as logs:
        assert (
            await _dispatch(
                sessions,
                settings,
                signer=identity_signer(settings.mcp_identity),
            )
            is accepted
        )
    assert len(wire.requests) == 1
    if accepted:
        assert received == [ERASE + padding]
        assert logs == []
        assert await _pending(sessions) == "missing"
    else:
        _assert_warning(logs, erase_work, "invalid_answer")
        assert received == []
        assert stream.read == ([ERASE, padding] if size else [])
        assert await _pending(sessions) == erase_work


@pytest.mark.parametrize(
    ("op", "body", "accepted"),
    [
        pytest.param("preview", ERASE, False, id="erase-instead-of-preview"),
        pytest.param("erase", PREVIEW, False, id="preview-instead-of-erase"),
        pytest.param(
            "erase", b'{"v":1,"op":"erase","erased":false,"counts":{}}', False, id="unconfirmed"
        ),
        pytest.param("erase", b'{"v":1,"op":"erase","erased":true}', False, id="missing-counts"),
        pytest.param("erase", b"private example text", False, id="not-json"),
        pytest.param(
            "erase",
            b'{"v":1,"op":"erase","erased":true,"counts":{"records":-1}}',
            False,
            id="negative-count",
        ),
        pytest.param("erase", b"\xff", False, id="malformed-utf8"),
        pytest.param(
            "erase",
            b'{"v":1,"v":1,"op":"erase","erased":true,"counts":{}}',
            False,
            id="duplicate-key",
        ),
        pytest.param(
            "erase", b'{"v":1,"op":"erase","erased":true,"counts":{}}', True, id="empty-counts"
        ),
        pytest.param(
            "erase",
            b'{"v":1,"op":"erase","erased":true,"counts":{"records":0}}',
            True,
            id="zero-counts",
        ),
    ],
)
async def test_invalid_answers_cannot_advance_real_work(
    op,
    body,
    accepted,
    sessions,
    pending,
    key,
    wire,
    monkeypatch,
) -> None:
    if op == "erase":
        async with sessions.begin() as session:
            assert await erasure_work.apply_answer(session, work=pending, body=PREVIEW)
    work = replace(pending, op=op)
    original = erasure_work.apply_answer
    received = []

    async def observe(session, *, work, body):
        received.append(body)
        return await original(session, work=work, body=body)

    monkeypatch.setattr(erasure_work, "apply_answer", observe)
    wire.queue(_reply(body))
    settings = _settings(_declaration(), key=key)
    with capture_logs() as logs:
        assert (
            await _dispatch(
                sessions,
                settings,
                signer=identity_signer(settings.mcp_identity),
            )
            is accepted
        )
    assert received == [body]
    if accepted:
        assert logs == []
        assert await _pending(sessions) == "missing"
    else:
        _assert_warning(logs, work, "invalid_answer")
        assert await _pending(sessions) == work


async def _race(sessions, key, wire, winner, *, body) -> bool:
    settings = _settings(_declaration(), key=key)
    entered, release = asyncio.Event(), asyncio.Event()
    door = _door(key)

    async def reply(request):
        await door.erasure(request.headers["authorization"], request.content)
        entered.set()
        await release.wait()
        return _reply(body)

    async def send():
        try:
            return await _dispatch(
                sessions, settings, signer=identity_signer(settings.mcp_identity)
            )
        finally:
            entered.set()

    wire.replies.append(reply)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        sending = tasks.create_task(send())
        await entered.wait()
        assert not sending.done(), "the sender must still be waiting for the accepted reply"
        async with sessions.begin() as session:
            await winner(session)
        release.set()
    return sending.result()


@pytest.mark.parametrize("op", ["preview", "erase"])
async def test_acknowledgement_wins_during_http(op, sessions, pending, key, wire) -> None:
    if op == "erase":
        async with sessions.begin() as session:
            assert await erasure_work.apply_answer(session, work=pending, body=PREVIEW)
    work = replace(pending, op=op)

    recorded = []

    async def winner(session):
        assert (
            await erasure_work.acknowledge(
                session,
                work=work,
                local_user="example-operator",
            )
            == "recorded"
        )
        recorded.append(
            (await session.execute(select(TABLE).where(TABLE.c.request_id == REQUEST))).one()
        )

    with capture_logs() as logs:
        assert not await _race(
            sessions,
            key,
            wire,
            winner,
            body=PREVIEW if op == "preview" else ERASE,
        )
    assert logs == []
    assert await _pending(sessions) == "acknowledged"
    async with sessions() as session:
        row = (await session.execute(select(TABLE).where(TABLE.c.request_id == REQUEST))).one()
        assert row == recorded[0]
        assert json.loads(row.acknowledged_by)[1] == "example-operator"
        assert row.acknowledged_at is not None


@pytest.mark.parametrize(("op", "body"), [("preview", PREVIEW), ("erase", ERASE)])
async def test_a_late_preview_cannot_advance_erase(op, body, sessions, pending, key, wire) -> None:
    if op == "erase":
        async with sessions.begin() as session:
            assert await erasure_work.apply_answer(session, work=pending, body=PREVIEW)
    work = replace(pending, op=op)

    async def winner(session):
        assert await erasure_work.apply_answer(session, work=work, body=body)

    with capture_logs() as logs:
        assert not await _race(sessions, key, wire, winner, body=body)
    assert logs == []
    assert await _pending(sessions) == (
        replace(pending, op="erase") if op == "preview" else "missing"
    )


@pytest.fixture
def observe_pool(db_committing_engine):
    engine = db_committing_engine.sync_engine
    checked_out = set()
    statements = []

    def checkout(_, record, __):
        checked_out.add(record)

    def checkin(_, record):
        checked_out.remove(record)

    def observe_sql(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement)

    listeners = (
        ("checkout", checkout),
        ("checkin", checkin),
        ("before_cursor_execute", observe_sql),
    )
    for name, listener in listeners:
        event.listen(engine, name, listener)
    try:
        yield checked_out, statements
    finally:
        for name, listener in listeners:
            event.remove(engine, name, listener)


async def test_no_database_checkout_survives_the_exchange(
    sessions,
    pending,
    key,
    wire,
    observe_pool,
) -> None:
    checked_out, statements = observe_pool
    statements.clear()
    observed = []
    dispatch_checks = []

    async def may_dispatch() -> bool:
        assert checked_out == set(), "the fresh read must close before ownership is checked"
        assert len(statements) == 1, "check dispatch after the fresh work read"
        dispatch_checks.append(True)
        return True

    def outside_transaction():
        assert checked_out == set(), "DNS, HTTP and cleanup must run without a DB checkout"
        observed.append(True)

    wire.observe = outside_transaction
    wire.queue(
        httpx.Response(
            200,
            headers=[JSON_HEADER],
            stream=_ReplyStream(
                (PREVIEW[:12], PREVIEW[12:]),
                observe=outside_transaction,
            ),
        )
    )
    settings = _settings(_declaration(), key=key)
    assert await _dispatch(
        sessions, settings, signer=identity_signer(settings.mcp_identity), may_dispatch=may_dispatch
    )
    assert dispatch_checks == [True]
    assert len(observed) == 5, "observe resolution, transport entry, two chunks and client close"
    lookup, apply = statements
    assert lookup.startswith("SELECT") and "EXISTS" in lookup and "FOR UPDATE" not in lookup
    assert apply.startswith("UPDATE erasure_work ") and "NOT (EXISTS" in apply
    assert "RETURNING" in apply
    assert checked_out == set()
    assert await _pending(sessions) == replace(pending, op="erase")


@pytest.mark.parametrize(
    ("op", "failure"),
    [
        ("preview", "corrupt"),
        ("preview", "read"),
        ("preview", "write"),
        ("preview", "close-read"),
        ("preview", "close-write"),
        ("preview", "before-commit"),
        ("preview", "after-commit"),
        ("erase", "before-commit"),
        ("erase", "after-commit"),
    ],
)
async def test_store_failure_and_uncertain_commit_never_claim_success(
    op,
    failure,
    sessions,
    pending,
    key,
    wire,
) -> None:
    if op == "erase":
        async with sessions.begin() as session:
            assert await erasure_work.apply_answer(session, work=pending, body=PREVIEW)
    work = replace(pending, op=op)
    if failure == "corrupt":
        async with sessions.begin() as session:
            await session.execute(
                update(TABLE).where(TABLE.c.request_id == REQUEST).values(issuer=SECRET_TEXT)
            )

    opened = []
    statements = []

    class FailingSession(AsyncSession):
        async def __aenter__(self):
            opened.append(self)
            return await super().__aenter__()

        async def __aexit__(self, *exc):
            await super().__aexit__(*exc)
            if (failure == "close-read" and self is opened[0]) or (
                failure == "close-write" and len(opened) == 2 and self is opened[1]
            ):
                raise RuntimeError(SECRET_TEXT)

        async def execute(self, statement, *args, **kwargs):
            statements.append("read")
            if failure == "read":
                raise RuntimeError(SECRET_TEXT)
            return await super().execute(statement, *args, **kwargs)

        async def scalar(self, statement, *args, **kwargs):
            statements.append("write")
            if failure == "write":
                raise RuntimeError(SECRET_TEXT)
            return await super().scalar(statement, *args, **kwargs)

        async def commit(self):
            if failure == "before-commit":
                raise RuntimeError(SECRET_TEXT)
            await super().commit()
            if failure == "after-commit":
                raise RuntimeError(SECRET_TEXT)

    failing = async_sessionmaker(sessions.kw["bind"], class_=FailingSession)
    settings = _settings(_declaration(), key=key)
    signer = identity_signer(settings.mcp_identity)
    before_send = failure in ("corrupt", "read", "close-read")
    if not before_send:
        wire.queue(_reply(PREVIEW if op == "preview" else ERASE))
    with capture_logs() as logs:
        assert not await _dispatch(failing, settings, signer=signer)
    _assert_warning(logs, None if failure in ("corrupt", "read") else work, "store_failed")
    assert len(opened) == (1 if before_send else 2)
    assert statements == (["read"] if before_send else ["read", "write"])
    assert len(wire.requests) == (0 if before_send else 1)

    if failure == "corrupt":
        async with sessions() as session:
            assert (
                await session.scalar(select(TABLE.c.issuer).where(TABLE.c.request_id == REQUEST))
                == SECRET_TEXT
            )
        return
    if failure in ("after-commit", "close-write"):
        expected = replace(pending, op="erase") if op == "preview" else "missing"
    else:
        expected = work
    assert await _pending(sessions) == expected

    if failure in ("before-commit", "after-commit"):
        wire.requests.clear()
        if expected != "missing":
            wire.queue(_reply(PREVIEW if expected.op == "preview" else ERASE))
        with capture_logs() as logs:
            assert await _dispatch(sessions, settings, signer=signer) is (expected != "missing")
        assert logs == []
        expected_bodies = (
            []
            if expected == "missing"
            else [PREVIEW_BODY if expected.op == "preview" else ERASE_BODY]
        )
        assert [request.content for request in wire.requests] == expected_bodies


@pytest.mark.parametrize("phase", ["stream", "commit"])
async def test_cancellation_does_not_confirm_or_retry(
    phase,
    sessions,
    pending,
    key,
    wire,
    observe_pool,
) -> None:
    entered = asyncio.Event()
    keep_waiting = asyncio.Event()

    class HeldStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            entered.set()
            await keep_waiting.wait()
            yield PREVIEW

    class HeldCommit(AsyncSession):
        async def commit(self):
            entered.set()
            await keep_waiting.wait()
            await super().commit()

    if phase == "stream":
        sending_sessions = sessions
        wire.queue(httpx.Response(200, headers=[JSON_HEADER], stream=HeldStream()))
    else:
        sending_sessions = async_sessionmaker(sessions.kw["bind"], class_=HeldCommit)
        wire.queue(_reply(PREVIEW))

    settings = _settings(_declaration(), key=key)
    with capture_logs() as logs:
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
            task = tasks.create_task(
                _dispatch(sending_sessions, settings, signer=identity_signer(settings.mcp_identity))
            )
            await entered.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert logs == []
    assert observe_pool[0] == set()
    assert len(wire.requests) == 1
    assert await _pending(sessions) == pending


async def test_exchange_failure_logs_are_closed(sessions, pending, key, wire, monkeypatch) -> None:
    settings = _settings(_declaration(), key=key)
    signer = identity_signer(settings.mcp_identity)
    assert signer is not None
    with pytest.raises(ValueError, match=r"^Invalid erasure request\.$"):
        signer.erasure_request(settings=settings, work=replace(pending, op="foreign"), now=NOW)

    def signing_failed(*_, **__):
        raise RuntimeError(f"{SECRET_TEXT} https://records.example example-token")

    monkeypatch.setattr(jwt, "encode", signing_failed)
    with capture_logs() as logs:
        assert not await _dispatch(sessions, settings, signer=signer)
    _assert_warning(logs, pending, "signer_missing")
    assert wire.requests == []
    assert await _pending(sessions) == pending


async def _seed_request(sessions, account: int, *, route=ROUTE, live: bool = False):
    async with sessions.begin() as session:
        await make_account(session, id=UUID(int=account))
        work = await erasure_work.ensure_work(session, account_id=UUID(int=account), **route)
        if not live:
            await accounts.delete_account(session, account_id=work.account_id)
    return work


async def test_pass_visits_each_snapshot_request_once(sessions, pending, key, wire) -> None:
    route = {**OTHER_ROUTE, "origin": "https://other.example:9443"}
    second = await _seed_request(sessions, 2)
    separate = await _seed_request(sessions, 3, route=route)
    await _seed_request(sessions, 4, live=True)
    acknowledged = await _seed_request(sessions, 5)
    async with sessions.begin() as session:
        assert (
            await erasure_work.acknowledge(
                session, work=acknowledged, local_user="example-operator"
            )
            == "recorded"
        )

    settings = _settings(
        _declaration(),
        _declaration(
            name="records-other", audience="records-other", url="https://other.example:9443/mcp"
        ),
        key=key,
    )
    records = _ReceiverRecords()
    answer = _receiver(_door(key), records)
    other_answer = _receiver(_door(key, "records-other"), records)

    async def insert_during_http(request):
        await _seed_request(sessions, 6)
        return await answer(request)

    wire.replies.extend((insert_during_http, other_answer, answer))
    assert await _pass(sessions, settings)
    assert wire.requests[0].content == PREVIEW_BODY
    assert [json.loads(request.content) for request in wire.requests[1:]] == [
        {
            "v": 1,
            "op": "preview",
            "request_id": "4a5d3e60-e25c-50d3-8bee-8765ee58bf39",
            "person": {
                "account_id": "00000000-0000-0000-0000-000000000003",
                "chat_users": [],
                "emails": [],
                "github_ids": [],
            },
        },
        {
            "v": 1,
            "op": "preview",
            "request_id": "b528a884-09dd-59a8-9a2b-813ada110a62",
            "person": {
                "account_id": "00000000-0000-0000-0000-000000000002",
                "chat_users": [],
                "emails": [],
                "github_ids": [],
            },
        },
    ]
    assert [r.headers["host"] for r in wire.requests] == [
        "records.example",
        "other.example:9443",
        "records.example",
    ]
    for work in (pending, separate, second):
        assert await _pending(sessions, work.request_id) == replace(work, op="erase")

    wire.replies.extend((answer, other_answer, answer, answer))
    assert await _pass(sessions, settings)
    assert [
        (body["request_id"], body["op"])
        for body in map(lambda request: json.loads(request.content), wire.requests[3:])
    ] == [
        ("3732b570-4f02-562a-86b0-cf1b31cef65b", "erase"),
        ("4a5d3e60-e25c-50d3-8bee-8765ee58bf39", "erase"),
        ("9885c42e-002c-5c3d-91ef-8aaf86f6bcda", "preview"),
        ("b528a884-09dd-59a8-9a2b-813ada110a62", "erase"),
    ]
    for work in (pending, separate, second):
        assert await _pending(sessions, work.request_id) == "missing"


@pytest.mark.parametrize("failure", ["timeout", "busy", "refused", "malformed", "corrupt"])
async def test_one_failed_receiver_cannot_starve_the_next(
    sessions, pending, key, wire, failure
) -> None:
    later = await _seed_request(
        sessions, 3, route={**OTHER_ROUTE, "origin": "https://other.example:9443"}
    )
    settings = _settings(
        _declaration(),
        _declaration(
            name="records-other", audience="records-other", url="https://other.example:9443/mcp"
        ),
        key=key,
    )
    if failure == "corrupt":
        async with sessions.begin() as session:
            await session.execute(
                update(TABLE).where(TABLE.c.request_id == REQUEST).values(issuer="wrong")
            )
    else:
        wire.queue(
            {
                "timeout": httpx.ReadTimeout(SECRET_TEXT),
                "busy": _reply(b"", status=503),
                "refused": _reply(b"", status=403),
                "malformed": _reply(b"{}"),
            }[failure]
        )
    wire.replies.append(_receiver(_door(key, "records-other"), _ReceiverRecords()))
    assert not await _pass(sessions, settings)
    assert [r.headers["host"] for r in wire.requests] == (
        ["other.example:9443"]
        if failure == "corrupt"
        else ["records.example", "other.example:9443"]
    )
    assert await _pending(sessions, later.request_id) == replace(later, op="erase")
    async with sessions() as session:
        assert (
            await session.scalar(select(TABLE.c.op).where(TABLE.c.request_id == REQUEST))
            == "preview"
        )


@pytest.mark.parametrize("transition", ["acknowledge", "erase"])
async def test_pass_rechecks_work_after_discovery(
    sessions, pending, key, wire, monkeypatch, transition
) -> None:
    later = await _seed_request(sessions, 2)
    if transition == "erase":
        async with sessions.begin() as session:
            assert await erasure_work.apply_answer(session, work=later, body=PREVIEW)
        later = replace(later, op="erase")
    entered = asyncio.Event()
    release = asyncio.Event()
    answer = _receiver(_door(key), _ReceiverRecords())
    signed = _watch_encoding(monkeypatch)

    async def held(request):
        entered.set()
        await release.wait()
        return await answer(request)

    wire.replies.append(held)
    settings = _settings(_declaration(), key=key)
    async with asyncio.timeout(3), asyncio.TaskGroup() as group:
        attempt = group.create_task(_pass(sessions, settings))
        await entered.wait()
        async with sessions.begin() as session:
            if transition == "acknowledge":
                assert (
                    await erasure_work.acknowledge(
                        session, work=later, local_user="example-operator"
                    )
                    == "recorded"
                )
            else:
                assert await erasure_work.apply_answer(session, work=later, body=ERASE)
        release.set()

    assert [request.content for request in wire.requests] == [PREVIEW_BODY]
    assert signed == [True], "classified work must never reach signing"
    assert not attempt.result(), "the skipped request did not advance in this pass"
    assert await _pending(sessions, later.request_id) == (
        "acknowledged" if transition == "acknowledge" else "missing"
    )


@pytest.mark.parametrize(
    "change", ["removed", "opt-out", "renamed", "workspace", "issuer", "origin"]
)
async def test_removed_receiver_waits_for_exact_restoration(
    sessions, erase_work, key, wire, change
) -> None:
    changes = {
        "opt-out": {"door": {"tools": [], "erasure": False}},
        "renamed": {"name": "replacement", "audience": "replacement"},
        "workspace": {"workspaces": ["discord:2"]},
        "issuer": {"issuer": "other"},
        "origin": {"url": "https://other.example:9443/mcp"},
    }
    declarations = () if change == "removed" else (_declaration(**changes[change]),)
    with capture_logs() as logs:
        assert not await _pass(sessions, _settings(*declarations, key=key))
    _assert_warning(logs, erase_work, "registration_missing")
    assert wire.requests == []
    assert await _pending(sessions) == erase_work
    wire.replies.append(_receiver(_door(key), _ReceiverRecords()))
    assert await _pass(sessions, _settings(_declaration(), key=key))
    assert [request.content for request in wire.requests] == [ERASE_BODY]
    assert await _pending(sessions) == "missing"


class _DatabaseRefusal(Exception):
    def __init__(self, sqlstate):
        super().__init__(SECRET_TEXT)
        self.sqlstate = sqlstate


@pytest.mark.parametrize(
    ("phase", "error", "expected"),
    [
        pytest.param(
            "checkout",
            ConnectionRefusedError(SECRET_TEXT),
            {"error_type": "ConnectionRefusedError"},
            id="raw-refusal",
        ),
        pytest.param(
            "checkout",
            PoolTimeoutError(SECRET_TEXT),
            {"error_type": "TimeoutError"},
            id="pool-timeout",
        ),
        pytest.param(
            "read",
            ProgrammingError("SELECT", {}, _DatabaseRefusal("42501")),
            {"error_type": "ProgrammingError", "sqlstate": "42501"},
            id="wrapped-42501",
        ),
        pytest.param(
            "read",
            ProgrammingError("SELECT", {}, _DatabaseRefusal("08P01")),
            {"error_type": "ProgrammingError", "sqlstate": "08P01"},
            id="wrapped-08P01",
        ),
        pytest.param(
            "read",
            _DatabaseRefusal("42501"),
            {"error_type": "_DatabaseRefusal", "sqlstate": "42501"},
            id="direct-42501",
        ),
        pytest.param(
            "read",
            _DatabaseRefusal("08P01"),
            {"error_type": "_DatabaseRefusal", "sqlstate": "08P01"},
            id="direct-08P01",
        ),
        pytest.param(
            "close",
            PendingRollbackError(SECRET_TEXT),
            {"error_type": "PendingRollbackError"},
            id="close",
        ),
        pytest.param(
            "checkout",
            PermissionError(errno.EACCES, SECRET_TEXT, "/private/ca.pem"),
            {"error_type": "PermissionError", "errno": errno.EACCES},
            id="permission",
        ),
        pytest.param(
            "checkout",
            FileNotFoundError(errno.ENOENT, SECRET_TEXT, "/private/ca.pem"),
            {"error_type": "FileNotFoundError", "errno": errno.ENOENT},
            id="missing-file",
        ),
        pytest.param(
            "read",
            OSError(SECRET_TEXT),
            {"error_type": "OSError"},
            id="unclassified",
        ),
        pytest.param(
            "read",
            OSError(
                "Multiple exceptions: "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed ('192.0.2.1', 5432), "
                f"[Errno {errno.EACCES}] Permission denied"
            ),
            {"error_type": "OSError"},
            id="mixed-refusal",
        ),
        pytest.param(
            "read",
            ssl.SSLCertVerificationError(SECRET_TEXT),
            {"error_type": "SSLCertVerificationError"},
            id="certificate",
        ),
        pytest.param(
            "read",
            asyncpg.InterfaceError(SECRET_TEXT),
            {"error_type": "InterfaceError"},
            id="interface",
        ),
        pytest.param(
            "read",
            asyncpg.TargetServerAttributeNotMatched(SECRET_TEXT),
            {"error_type": "TargetServerAttributeNotMatched"},
            id="no-primary",
        ),
        pytest.param(
            "close",
            ExceptionGroup(SECRET_TEXT, [OSError(), TimeoutError()]),
            {
                "error_type": "ExceptionGroup",
                "members": [{"error_type": "OSError"}, {"error_type": "TimeoutError"}],
            },
            id="group",
        ),
    ],
)
async def test_pass_discovery_failure_sends_nothing_and_recovers(
    sessions, pending, key, wire, phase, error, expected
) -> None:
    class FailingSession(AsyncSession):
        async def execute(self, *args, **kwargs):
            if phase == "read":
                raise error
            return await super().execute(*args, **kwargs)

        async def __aexit__(self, *exc):
            await super().__aexit__(*exc)
            if phase == "close":
                raise error

    def refuse_checkout(*_args):
        raise error

    failing = async_sessionmaker(sessions.kw["bind"], class_=FailingSession)
    settings = _settings(_declaration(), key=key)
    engine = sessions.kw["bind"].sync_engine
    with capture_logs() as logs:
        if phase == "checkout":
            event.listen(engine, "checkout", refuse_checkout)
        try:
            assert not await _pass(failing, settings)
        finally:
            if phase == "checkout":
                event.remove(engine, "checkout", refuse_checkout)
    assert logs == [
        {
            "event": "scheduler.erasure_discovery_failed",
            "reason": "store_failed",
            "log_level": "warning",
            **expected,
        }
    ]
    assert SECRET_TEXT not in repr(logs)
    assert "/private/ca.pem" not in repr(logs)
    assert "192.0.2.1" not in repr(logs)
    assert "Multiple exceptions:" not in repr(logs)
    assert wire.requests == []
    assert await _pending(sessions) == pending
    wire.replies.append(_receiver(_door(key), _ReceiverRecords()))
    assert await _pass(sessions, settings)
    assert await _pending(sessions) == replace(pending, op="erase")


async def test_dispatch_requires_ownership_after_work_read(
    sessions, pending, key, wire, monkeypatch, observe_pool
) -> None:
    checked_out, statements = observe_pool
    checked_ownership = []
    signed = _watch_encoding(monkeypatch)

    async def lost_ownership():
        assert not checked_out and len(statements) == 1, "the fresh read finished before the probe"
        checked_ownership.append(True)
        return False

    settings = _settings(_declaration(), key=key)
    with capture_logs() as logs:
        assert not await _dispatch(
            sessions,
            settings,
            signer=identity_signer(settings.mcp_identity),
            may_dispatch=lost_ownership,
        )
    assert checked_ownership == [True]
    assert signed == wire.requests == logs == []
    assert await _pending(sessions) == pending


@pytest.mark.parametrize("later_request", [False, True])
async def test_pass_stops_between_requests(sessions, pending, key, wire, later_request) -> None:
    later = await _seed_request(sessions, 2) if later_request else None
    stop = asyncio.Event()
    answer = _receiver(_door(key), _ReceiverRecords())

    async def finish_then_stop(request):
        stop.set()
        return await answer(request)

    wire.replies.append(finish_then_stop)
    assert await _pass(sessions, _settings(_declaration(), key=key), stopping=stop.is_set) is (
        not later_request
    )
    assert [request.content for request in wire.requests] == [PREVIEW_BODY]
    assert await _pending(sessions) == replace(pending, op="erase")
    if later is not None:
        assert await _pending(sessions, later.request_id) == later
