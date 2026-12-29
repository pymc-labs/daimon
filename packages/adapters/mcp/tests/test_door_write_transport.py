"""One guarded first write to a signed receiver, against real TLS peers and PostgreSQL."""

from __future__ import annotations

import ast
import asyncio
import builtins
import errno
import importlib
import inspect
import json
import math
import re
import socket
import ssl
import textwrap
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from daimon.core.config import DoorServer
from daimon.core.door_registration import registration_digest
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES, PROTOCOL_VERSION
from daimon.core.stores import mux_state
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.domain import WriteProofRow
from daimon.core.stores.mux_state import fixed_clock
from pydantic import ValidationError
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    AsyncSessionTransaction,
    AsyncTransaction,
)

from packages.core.tests.conftest import wait_for_origin_lock
from packages.core.tests.write_proof_support import ARGS, Case, at, settlement
from packages.core.tests.write_proof_support import case as case

from .test_door_relay import _server_tls

TOKEN = "e30.e30.eA"
BODY = (
    b'{"jsonrpc":"2.0","id":9,"method":"tools/call",'
    b'"params":{"name":"change","arguments":{"value":1}}}'
)
ANSWER = b'{"jsonrpc":"2.0","id":9,"result":{"content":[]}}'
SSE = b'data: {"jsonrpc":"2.0","id":9,"result":{"content":[]}}\n\n'
URL = "https://127.0.0.1:9443/tools"
PROTOCOLS = ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25")
INVALID = "invalid write exchange"
NOT_SENT = "write not sent"
UNCONFIRMED = "write outcome unconfirmed"
ISOLATION = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE"
WATCHDOG = 10.0
BASE_WIRE = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}"


class UnexpectedConnection(Exception):
    """A second connection that no test provisioned."""


class UnexpectedRead(Exception):
    """A read past the bytes a scripted answer supplies."""


class ScriptedFault(Exception):
    """A failure a test injects at a named point."""


@pytest.fixture
def transport():
    return importlib.import_module("daimon.adapters.mcp.door_write_transport")


@pytest.fixture
def shipped_io_default(transport, monkeypatch: pytest.MonkeyPatch) -> None:
    """Record the shipped request deadline without waiting for it."""
    monkeypatch.setattr(transport, "_IO_SECONDS", 30.0)
    defaults = dict(transport.exchange_guarded.__kwdefaults__ or {})
    defaults["io_seconds"] = 30.0
    monkeypatch.setattr(transport.exchange_guarded, "__kwdefaults__", defaults)


def declaration(ca_pem: str | None, *, url: str = URL, name: str = "sample") -> DoorServer:
    return DoorServer.model_validate(
        {
            "name": name,
            "url": url,
            "issuer": "service",
            "audience": name,
            "workspaces": ["discord:19"],
            "agents": ["example"],
            "channel_scoped": False,
            "ca_certificate": ca_pem,
            "door": {"tools": [["change", "write"]]},
        }
    )


def configure(
    case: Case,
    server: DoorServer,
    attachment_changes: dict[str, object] | None = None,
    subject_changes: dict[str, object] | None = None,
) -> Case:
    evidence = case.subject.evidence
    attachment = evidence.attachment.model_copy(
        update={
            "upstream_url": server.url,
            "registration_digest": registration_digest(server),
            **(attachment_changes or {}),
        }
    )
    subject = replace(
        case.subject,
        evidence=evidence.model_copy(update={"attachment": attachment}),
        **(subject_changes or {}),
    )
    return replace(case, subject=subject)


def request_bytes(
    target: str,
    authority: str,
    *,
    token: str = TOKEN,
    protocol: str = PROTOCOL_VERSION,
    body: bytes = BODY,
) -> bytes:
    lines = [
        f"POST {target} HTTP/1.1",
        f"Host: {authority}",
        "Accept: application/json, text/event-stream",
        f"MCP-Protocol-Version: {protocol}",
        f"Authorization: Bearer {token}",
        "Content-Type: application/json",
        "Accept-Encoding: identity",
        f"Content-Length: {len(body)}",
        "Connection: close",
    ]
    return "\r\n".join(lines).encode("ascii") + b"\r\n\r\n" + body


def response(
    status: str = "200 OK",
    headers: tuple[str, ...] = (),
    body: bytes = b"",
    *,
    length: bool = True,
) -> bytes:
    lines = [f"HTTP/1.1 {status}", *headers]
    if length:
        lines.append(f"Content-Length: {len(body)}")
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + body


def chunked(status: str, headers: tuple[str, ...], *chunks: bytes) -> bytes:
    head = response(status, (*headers, "Transfer-Encoding: chunked"), length=False)
    encoded = b"".join(f"{len(chunk):x}".encode() + b"\r\n" + chunk + b"\r\n" for chunk in chunks)
    return head + encoded + b"0\r\n\r\n"


async def captured(operation: Callable[[], Awaitable[Any]]) -> tuple[Any, BaseException | None]:
    result = None
    error = None
    try:
        result = await operation()
    except (Exception, asyncio.CancelledError) as caught:
        error = caught
    return result, error


async def collect(task: asyncio.Task[Any]) -> tuple[Any, BaseException | None]:
    done, _ = await asyncio.wait({task}, timeout=WATCHDOG)
    assert task in done, "watchdog: a retained task did not finish"
    return await captured(lambda: task)


async def reached(event: asyncio.Event, *producers: asyncio.Future[Any]) -> bool:
    waiter = asyncio.ensure_future(event.wait())
    try:
        await asyncio.wait(
            {waiter, *producers}, timeout=WATCHDOG, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        waiter.cancel()
        with suppress(asyncio.CancelledError):
            await waiter
    return event.is_set()


async def pid_of(future: asyncio.Future[int], producer: asyncio.Future[Any]) -> int | None:
    await asyncio.wait({future, producer}, timeout=WATCHDOG, return_when=asyncio.FIRST_COMPLETED)
    return future.result() if future.done() else None


def assert_public(
    error: BaseException | None, kind: type[BaseException], text_: str, *secrets: str
) -> None:
    assert type(error) is kind
    assert error.__cause__ is None
    assert error.__suppress_context__ is True
    assert error.args == (text_,)
    assert str(error) == text_
    assert repr(error) == f"{kind.__name__}({text_!r})"
    formatted = "".join(traceback.format_exception(error))
    for secret in secrets:
        assert secret not in formatted
        assert secret not in repr(error.args)


def canary() -> str:
    return "-".join(("private", uuid4().hex))


@dataclass
class Reply:
    """What a disposable receiver does once the client's request has arrived."""

    wire: tuple[bytes, ...] = (response(headers=("Content-Type: application/json",), body=ANSWER),)
    close: str = "clean"
    target: int | None = None
    hold: asyncio.Event | None = None
    alpn: bool = False
    context: ssl.SSLContext | None = None
    respond: bool = True
    read_after: asyncio.Event | None = None


class Peer:
    """A disposable TLS receiver on one end of a local socket pair."""

    def __init__(self, sock: socket.socket, context: ssl.SSLContext, reply: Reply) -> None:
        self.sock = sock
        self.reply = reply
        self.request = b""
        self.application_bytes = 0
        self.fragments: list[bytes] = []
        self.handshake_done = False
        self.established = asyncio.Event()
        self.half_closed = asyncio.Event()
        self.handshake_error: BaseException | None = None
        self.end: BaseException | str | None = None
        self.read_started = False
        self.request_complete = asyncio.Event()
        self.records_sent = 0
        self.shutdown_started = asyncio.Event()
        self.errors: list[BaseException] = []
        self.tls = context.wrap_socket(
            sock, server_side=True, do_handshake_on_connect=False, suppress_ragged_eofs=False
        )

    async def _ready(self, *, write: bool) -> None:
        loop = asyncio.get_running_loop()
        fd = self.tls.fileno()
        ready = loop.create_future()

        def wake() -> None:
            if not ready.done():
                ready.set_result(None)

        (loop.add_writer if write else loop.add_reader)(fd, wake)
        try:
            await ready
        finally:
            (loop.remove_writer if write else loop.remove_reader)(fd)

    async def _io(self, operation: Callable[[], Any]) -> Any:
        while True:
            try:
                return operation()
            except ssl.SSLWantReadError:
                await self._ready(write=False)
            except ssl.SSLWantWriteError:
                await self._ready(write=True)

    def _complete(self) -> bool:
        if self.reply.target is not None:
            return len(self.request) >= self.reply.target
        head, separator, rest = self.request.partition(b"\r\n\r\n")
        if not separator:
            return False
        found = re.search(rb"\r\nContent-Length: ([0-9]+)", head)
        return found is not None and len(rest) >= int(found.group(1))

    async def run(self) -> None:
        try:
            try:
                await self._io(self.tls.do_handshake)
            except (ssl.SSLError, OSError) as error:
                self.handshake_error = error
                return
            self.handshake_done = True
            self.established.set()
            if self.reply.read_after is not None:
                await self.reply.read_after.wait()
            while not self._complete():
                self.read_started = True
                try:
                    data = await self._io(lambda: self.tls.recv(65536))
                except (ssl.SSLError, OSError) as error:
                    self.end = error
                    return
                if not data:
                    self.end = "eof"
                    return
                self.fragments.append(data)
                self.application_bytes += len(data)
                self.request += data
            self.request_complete.set()
            if self.reply.hold is not None:
                await self.reply.hold.wait()
            if not self.reply.respond:
                await self._ready(write=False)
                self.end = "client-closed"
                return
            try:
                for record in self.reply.wire:
                    view = memoryview(record)
                    while view:
                        sent = await self._io(lambda view=view: self.tls.send(view))
                        view = view[sent:]
                    self.records_sent += 1
            except (BrokenPipeError, ConnectionResetError) as error:
                self.end = error
                return
            if self.reply.close == "ragged":
                with socket.socket(fileno=self.tls.detach()) as stream:
                    stream.setblocking(False)
                    stream.shutdown(socket.SHUT_WR)
                    self.half_closed.set()
                    loop = asyncio.get_running_loop()
                    while await loop.sock_recv(stream, 65536):
                        pass
                return
            self.shutdown_started.set()
            try:
                self.tls.unwrap()
            except ssl.SSLWantReadError:
                await self._ready(write=False)
            except (ssl.SSLError, OSError) as error:
                self.end = error
        except asyncio.CancelledError:
            raise
        except BaseException as error:  # recorded for the test, never raised in the peer
            self.errors.append(error)
        finally:
            self.tls.close()


@dataclass
class ClockRecord:
    session: AsyncSession
    session_tx: AsyncSessionTransaction | None
    conn: AsyncConnection
    root: AsyncTransaction | None
    driver: Any
    physical: object
    pid: int
    value: datetime
    task: asyncio.Task[Any] | None


@dataclass
class Statement:
    task: asyncio.Task[Any] | None
    pid: int
    sql: str
    parameters: Any
    options: dict[str, Any]

    @property
    def normal(self) -> str:
        return " ".join(self.sql.replace('"', "").lower().split())


def normalize_where(sql: str) -> list[str]:
    normal = " ".join(sql.replace('"', "").lower().split())
    where = normal.partition(" where ")[2]
    for end in (" for ", " order by ", " limit "):
        where = where.partition(end)[0]
    columns = []
    for predicate in where.split(" and "):
        column = predicate.split("=")[0].strip().split(".")[-1]
        columns.append(column)
    return columns


class Rig:
    """Every observation and controlled input of one exchange."""

    def __init__(
        self,
        transport: Any,
        monkeypatch: pytest.MonkeyPatch,
        engine: AsyncEngine | None,
    ) -> None:
        self.transport = transport
        self.monkeypatch = monkeypatch
        self.engine = engine
        self.loop = asyncio.get_running_loop()
        self.sample = self.loop.time()
        self.now = self.sample
        self.db_instant = at(4)
        self.trace: list[str] = []
        self.clock_trace: list[str] = []
        self.connects = 0
        self.connect_args: list[tuple[str, int]] = []
        self.replies: list[tuple[ssl.SSLContext, Reply]] = []
        self.peers: list[Peer] = []
        self.peer_tasks: set[asyncio.Task[None]] = set()
        self.raw_clients: list[socket.socket] = []
        self.client: ssl.SSLSocket | None = None
        self.clients: list[ssl.SSLSocket] = []
        self.client_fd = -1
        self.client_fds: dict[ssl.SSLSocket, int] = {}
        self.wrap_arguments: list[dict[str, Any]] = []
        self.alpn_offers: list[list[str]] = []
        self.handshakes = 0
        self.cert_failures: list[BaseException] = []
        self.on_handshake: Callable[[ssl.SSLSocket], None] | None = None
        self.alpn_answer: str | None = None
        self.alpn_selected: list[str | None] = []
        self.send_calls = 0
        self.first_attempts = 0
        self.supplied: list[Any] = []
        self.accepted: list[bytes] = []
        self.send_tasks: list[asyncio.Task[Any] | None] = []
        self.send_fds: list[int] = []
        self.send_script: Callable[[int, Any], Any] | None = None
        self.on_accept: Callable[[int], None] | None = None
        self.owned_at_send: bool | None = None
        self.guard_open_at_send: list[bool] = []
        self.probes: list[tuple[int, bytes | type[OSError]]] = []
        self.blocking_probes: list[int] = []
        self.recv_calls = 0
        self.received = bytearray()
        self.read_ends: list[bytes | type[OSError]] = []
        self.on_recv: Callable[[int], None] | None = None
        self.on_recv_eof: Callable[[], None] | None = None
        self.frame_calls = 0
        self.frames: list[tuple[str, int, bytes]] = []
        self.on_frame: Callable[[], None] | None = None
        self.guard_entries = 0
        self.guard_open = False
        self.guard_ended = asyncio.Event()
        self.on_guard_entry: Callable[[], None] | None = None
        self.on_guard_exit: Callable[[], Awaitable[None]] | None = None
        self.lock_calls: list[tuple[UUID, UUID, UUID]] = []
        self.locked_rows: list[WriteProofRow | None] = []
        self.on_locked: Callable[[WriteProofRow | None], WriteProofRow | None] | None = None
        self.clock_calls = 0
        self.clock_records: list[ClockRecord] = []
        self.reached_clock = asyncio.Event()
        self.on_clock: Callable[[ClockRecord], Awaitable[None]] | None = None
        self.writable_calls = 0
        self.originals: dict[str, Any] = {}
        self.finish_entries = 0
        self.in_finish = False
        self.on_finish_entry: Callable[[], Awaitable[None]] | None = None
        self.response_entries = 0
        self.on_response_entry: Callable[[], Awaitable[None]] | None = None
        self.ready_calls: list[tuple[bool, bool]] = []
        self.on_continuation_ready: Callable[[bool], Awaitable[bool]] | None = None
        self.writable_results: list[bool] = []
        self.on_writable: Callable[[bool], None] | None = None
        self.statements: list[Statement] = []
        self.guard_task: asyncio.Task[Any] | None = None
        self.guard_pid: asyncio.Future[int] = self.loop.create_future()
        self.passed_select = asyncio.Event()
        self.checkouts: list[tuple[asyncio.Task[Any] | None, int]] = []
        self.invalidations = 0
        self.statement_hooks: list[Callable[[Statement, bool], None]] = []
        self._listeners: list[tuple[str, Callable[..., None]]] = []

    # Inputs -------------------------------------------------------------

    def provide(self, context: ssl.SSLContext, reply: Reply | None = None) -> None:
        self.replies.append((context, reply if reply is not None else Reply()))

    @property
    def dispatch_deadline(self) -> float:
        return self.sample + 20.0

    @property
    def request_deadline(self) -> float:
        return self.sample + 70.0

    # Installation -------------------------------------------------------

    def install(self) -> None:
        self._connect()
        self._tls()
        self._time()
        self._helpers()
        if self.engine is not None:
            self._database()

    def _connect(self) -> None:
        async def connect(host: str, port: int, deadline: float) -> socket.socket:
            self.connects += 1
            self.connect_args.append((host, port))
            self.trace.append("connect")
            if not self.replies:
                raise UnexpectedConnection
            context, reply = self.replies.pop(0)
            client, server = socket.socketpair()
            client.setblocking(False)
            server.setblocking(False)
            if reply.alpn:
                context.set_alpn_protocols(["http/1.1"])
            peer = Peer(server, context, reply)
            self.peers.append(peer)
            task = asyncio.create_task(peer.run())
            self.peer_tasks.add(task)
            self.raw_clients.append(client)
            return client

        self.monkeypatch.setattr(self.transport, "_connect", connect)

    def _tls(self) -> None:
        rig = self
        saved_wrap = ssl.SSLContext.wrap_socket
        saved_alpn = ssl.SSLContext.set_alpn_protocols
        saved_handshake = ssl.SSLSocket.do_handshake
        saved_selected = ssl.SSLSocket.selected_alpn_protocol
        saved_send = ssl.SSLSocket.send
        saved_recv = ssl.SSLSocket.recv
        self.originals["send"] = saved_send

        def wrap_socket(self: ssl.SSLContext, sock: socket.socket, *args: Any, **kwargs: Any):
            result = saved_wrap(self, sock, *args, **kwargs)
            if not kwargs.get("server_side", False) and any(sock is raw for raw in rig.raw_clients):
                rig.client = result
                rig.clients.append(result)
                rig.client_fd = result.fileno()
                rig.client_fds[result] = result.fileno()
                rig.wrap_arguments.append(dict(kwargs))
            return result

        def set_alpn_protocols(self: ssl.SSLContext, protocols: list[str]) -> None:
            if not any(self is context for context, _ in rig.replies) and not any(
                self is peer_context for peer_context in rig.server_contexts
            ):
                rig.alpn_offers.append(list(protocols))
            saved_alpn(self, protocols)

        def do_handshake(self: ssl.SSLSocket, *args: Any) -> None:
            if self not in rig.client_fds:
                return saved_handshake(self, *args)
            try:
                saved_handshake(self, *args)
            except ssl.SSLCertVerificationError as error:
                rig.cert_failures.append(error)
                raise
            rig.handshakes += 1
            rig.trace.append("handshake")
            if rig.on_handshake is not None:
                rig.on_handshake(self)
            return None

        def selected_alpn_protocol(self: ssl.SSLSocket) -> str | None:
            selected = saved_selected(self)
            if self in rig.client_fds:
                rig.trace.append("alpn")
                rig.alpn_selected.append(selected)
                if rig.alpn_answer is not None:
                    return rig.alpn_answer
            return selected

        def send(self: ssl.SSLSocket, data: Any, flags: int = 0) -> int:
            if self not in rig.client_fds:
                return saved_send(self, data, flags)
            index = rig.send_calls
            rig.send_calls += 1
            if not rig.accepted:
                rig.first_attempts += 1
            rig.trace.append("send")
            rig.supplied.append(data)
            rig.send_tasks.append(asyncio.current_task())
            rig.send_fds.append(self.fileno())
            rig.guard_open_at_send.append(rig.guard_open)
            if index == 0:
                rig.owned_at_send = rig.ownership(self)
            action = rig.send_script(index, data) if rig.send_script is not None else None
            claimed: int | None = None
            if isinstance(action, BaseException):
                raise action
            if action == "zero":
                return 0
            if isinstance(action, tuple) and action[0] == "prefix-raise":
                count = saved_send(self, data[: action[1]], flags)
                if count > 0:
                    rig.accepted.append(bytes(data[:count]))
                    rig.trace.append("accepted")
                raise action[2]
            if isinstance(action, tuple) and action[0] == "prefix":
                count = saved_send(self, data[: action[1]], flags)
            elif isinstance(action, tuple) and action[0] == "claim":
                count = saved_send(self, data, flags)
                claimed = action[1](count)
            else:
                count = saved_send(self, data, flags)
            if count > 0:
                rig.accepted.append(bytes(data[:count]))
                rig.trace.append("accepted")
                if rig.on_accept is not None:
                    rig.on_accept(count)
            return count if claimed is None else claimed

        def recv(self: ssl.SSLSocket, buflen: int = 1024, flags: int = 0) -> bytes:
            if self not in rig.client_fds:
                return saved_recv(self, buflen, flags)
            if rig.in_writable:
                if self.getblocking():
                    rig.blocking_probes.append(buflen)
                    raise ScriptedFault("blocking readiness read")
                try:
                    data = saved_recv(self, buflen, flags)
                except OSError as error:
                    rig.probes.append((buflen, type(error)))
                    raise
                rig.probes.append((buflen, data))
                return data
            rig.recv_calls += 1
            if rig.on_recv is not None:
                rig.on_recv(rig.recv_calls)
            try:
                data = saved_recv(self, buflen, flags)
            except (ssl.SSLWantReadError, ssl.SSLWantWriteError):
                raise
            except OSError as error:
                rig.read_ends.append(type(error))
                raise
            if data:
                rig.received.extend(data)
            else:
                rig.read_ends.append(b"")
            if not data and rig.on_recv_eof is not None:
                rig.on_recv_eof()
            return data

        self.server_contexts: list[ssl.SSLContext] = []
        self.monkeypatch.setattr(ssl.SSLContext, "wrap_socket", wrap_socket)
        self.monkeypatch.setattr(ssl.SSLContext, "set_alpn_protocols", set_alpn_protocols)
        self.monkeypatch.setattr(ssl.SSLSocket, "do_handshake", do_handshake)
        self.monkeypatch.setattr(ssl.SSLSocket, "selected_alpn_protocol", selected_alpn_protocol)
        self.monkeypatch.setattr(ssl.SSLSocket, "send", send)
        self.monkeypatch.setattr(ssl.SSLSocket, "recv", recv)

    def _time(self) -> None:
        self.monkeypatch.setattr(self.transport, "_now", lambda: self.now)

    def _helpers(self) -> None:
        rig = self
        transport = self.transport
        saved_frame = transport._frame

        def frame(server: DoorServer, token: str, protocol: str, body: bytes):
            rig.frame_calls += 1
            rig.trace.append("frame_enter")
            value = saved_frame(server, token, protocol, body)
            rig.frames.append(value)
            rig.trace.append("frame")
            if rig.on_frame is not None:
                rig.on_frame()
            return value

        self.monkeypatch.setattr(transport, "_frame", frame)

        if hasattr(transport, "_guard"):
            saved_guard = transport._guard

            @asynccontextmanager
            async def guard(
                engine: AsyncEngine, claim: WriteProofRow, deadline: float, before_send
            ):
                rig.guard_entries += 1
                rig.trace.append("guard_enter")
                if rig.on_guard_entry is not None:
                    rig.on_guard_entry()
                try:
                    async with saved_guard(engine, claim, deadline, before_send):
                        rig.guard_open = True
                        yield
                finally:
                    rig.guard_open = False
                    rig.trace.append("guard_end")
                    rig.guard_ended.set()
                    if rig.on_guard_exit is not None:
                        await rig.on_guard_exit()

            self.monkeypatch.setattr(transport, "_guard", guard)

        if hasattr(transport, "_writable"):
            saved_writable = transport._writable

            def writable(tls: ssl.SSLSocket, fd: int) -> bool:
                rig.writable_calls += 1
                rig.trace.append("writable")
                rig.in_writable = True
                try:
                    value = saved_writable(tls, fd)
                finally:
                    rig.in_writable = False
                rig.writable_results.append(value)
                if rig.on_writable is not None:
                    rig.on_writable(value)
                return value

            self.in_writable = False
            self.monkeypatch.setattr(transport, "_writable", writable)

        for name in ("_frame", "_guard", "_writable", "_finish", "_response", "_ready"):
            if hasattr(transport, name):
                self.originals[name] = getattr(transport, name)

        if hasattr(transport, "_finish"):
            saved_finish = transport._finish

            async def finish(
                tls: ssl.SSLSocket, frame: bytes, offset: int, deadline: float
            ) -> None:
                rig.finish_entries += 1
                rig.trace.append("continuation")
                if rig.on_finish_entry is not None:
                    await rig.on_finish_entry()
                rig.in_finish = True
                try:
                    return await saved_finish(tls, frame, offset, deadline)
                finally:
                    rig.in_finish = False

            self.monkeypatch.setattr(transport, "_finish", finish)

        if hasattr(transport, "_response"):
            saved_response = transport._response

            async def response_(tls: ssl.SSLSocket, deadline: float) -> Any:
                rig.response_entries += 1
                rig.trace.append("response")
                if rig.on_response_entry is not None:
                    await rig.on_response_entry()
                return await saved_response(tls, deadline)

            self.monkeypatch.setattr(transport, "_response", response_)

        if hasattr(transport, "_ready"):
            saved_ready = transport._ready

            async def ready(tls: ssl.SSLSocket, *, write: bool) -> None:
                rig.ready_calls.append((write, rig.in_finish))
                handled = (
                    rig.in_finish
                    and rig.on_continuation_ready is not None
                    and await rig.on_continuation_ready(write)
                )
                if not handled:
                    await saved_ready(tls, write=write)

            self.monkeypatch.setattr(transport, "_ready", ready)

        if hasattr(proofs, "lock_dispatch_proof"):
            saved_lock = proofs.lock_dispatch_proof

            async def lock(
                session: AsyncSession, *, tenant: UUID, run: UUID, proof: UUID
            ) -> WriteProofRow | None:
                rig.lock_calls.append((tenant, run, proof))
                row = await saved_lock(session, tenant=tenant, run=run, proof=proof)
                rig.locked_rows.append(row)
                rig.trace.append("locked")
                rig.clock_trace.append("locked")
                if rig.on_locked is not None:
                    return rig.on_locked(row)
                return row

            self.monkeypatch.setattr(proofs, "lock_dispatch_proof", lock)

        saved_clock = mux_state.database_clock

        async def clock(session: AsyncSession) -> datetime:
            rig.clock_calls += 1
            rig.trace.append("clock")
            rig.clock_trace.append("clock")
            conn = await session.connection()
            driver = conn.sync_connection.connection.driver_connection
            value = await saved_clock(session)
            record = ClockRecord(
                session,
                session.get_transaction(),
                conn,
                conn.get_transaction(),
                driver,
                getattr(driver, "_top_xact", None),
                driver.get_server_pid(),
                value,
                asyncio.current_task(),
            )
            rig.clock_records.append(record)
            rig.reached_clock.set()
            if rig.on_clock is not None:
                await rig.on_clock(record)
            return rig.db_instant

        self.monkeypatch.setattr(mux_state, "database_clock", clock)

    def _database(self) -> None:
        assert self.engine is not None
        sync_engine = self.engine.sync_engine
        rig = self

        def before(conn, cursor, statement, parameters, context, executemany) -> None:
            task = asyncio.current_task()
            pid = conn.connection.driver_connection.get_server_pid()
            options = dict(context.execution_options) if context is not None else {}
            recorded = Statement(task, pid, statement, parameters, options)
            rig.statements.append(recorded)
            if task is rig.guard_task and rig.is_proof_select(recorded):
                rig.trace.append("proof_select")
                if not rig.guard_pid.done():
                    rig.guard_pid.set_result(pid)
            for hook in rig.statement_hooks:
                hook(recorded, False)

        def after(conn, cursor, statement, parameters, context, executemany) -> None:
            recorded = Statement(asyncio.current_task(), 0, statement, parameters, {})
            if recorded.task is rig.guard_task and rig.is_proof_select(recorded):
                rig.passed_select.set()
            for hook in rig.statement_hooks:
                hook(recorded, True)

        def checkout(dbapi, record, proxy) -> None:
            rig.checkouts.append((asyncio.current_task(), dbapi.driver_connection.get_server_pid()))

        def invalidate(dbapi, record, exception) -> None:
            rig.invalidations += 1

        for name, listener in (
            ("before_cursor_execute", before),
            ("after_cursor_execute", after),
            ("checkout", checkout),
            ("invalidate", invalidate),
        ):
            event.listen(sync_engine, name, listener)
            self._listeners.append((name, listener))

    def remove_listeners(self) -> None:
        if self.engine is None:
            return
        for name, listener in self._listeners:
            event.remove(self.engine.sync_engine, name, listener)
        self._listeners.clear()

    # Observations -------------------------------------------------------

    @staticmethod
    def is_proof_select(statement: Statement) -> bool:
        normal = statement.normal
        return normal.startswith("select") and " from write_proofs" in normal

    def guard_statements(self) -> list[Statement]:
        return [statement for statement in self.statements if statement.task is self.guard_task]

    def proof_selects(self) -> list[Statement]:
        return [s for s in self.guard_statements() if self.is_proof_select(s)]

    def ownership(self, tls: ssl.SSLSocket) -> bool:
        task = asyncio.current_task()
        record = next((item for item in reversed(self.clock_records) if item.task is task), None)
        if record is None:
            return False
        return bool(
            self.guard_open
            and asyncio.current_task() is record.task
            and record.session_tx is not None
            and record.session.get_transaction() is record.session_tx
            and record.session_tx.is_active
            and record.root is not None
            and record.conn.get_transaction() is record.root
            and record.root.is_active
            and not record.conn.closed
            and not record.conn.invalidated
            and record.physical is not None
            and getattr(record.driver, "_top_xact", None) is record.physical
            and record.driver.is_in_transaction()
            and tls.fileno() == self.client_fds.get(tls)
        )

    # Cleanup ------------------------------------------------------------

    async def close(self) -> list[BaseException]:
        for client in self.clients:
            client.close()
        for raw in self.raw_clients:
            raw.close()
        failures: list[BaseException] = []
        for task in list(self.peer_tasks):
            if not task.done():
                task.cancel()
            with suppress(asyncio.CancelledError):
                try:
                    await task
                except Exception as error:
                    failures.append(error)
        for peer in self.peers:
            failures.extend(peer.errors)
        self.remove_listeners()
        return failures


@dataclass
class Owner:
    """The test caller's single-use right, bound before the entry is called."""

    claim: WriteProofRow
    server: DoorServer
    token: str
    protocol: str
    body: Any
    dispatch_deadline: float
    request_deadline: float
    owner: asyncio.Task[Any] | None
    trace: list[str]
    used: bool = False
    consumptions: int = 0
    consume_calls: int = 0
    script: Callable[[Owner], Any] | None = None

    def consume(self) -> bool:
        if self.used or asyncio.current_task() is not self.owner:
            return False
        self.used = True
        self.consumptions += 1
        self.trace.append("consume")
        return True

    def holder(self) -> bool:
        self.consume_calls += 1
        if self.script is not None:
            return self.script(self)
        return self.consume()


@dataclass
class World:
    rig: Rig
    case: Case
    server: DoorServer
    claim: WriteProofRow
    server_context: ssl.SSLContext
    ca_pem: str
    engine: AsyncEngine
    second_pem: str = ""
    prepared: WriteProofRow | None = None


@pytest.fixture
async def rig(transport, monkeypatch) -> AsyncIterator[Rig]:
    created = Rig(transport, monkeypatch, None)
    created.install()
    try:
        yield created
    finally:
        await created.close()


async def make_world(
    base: Case,
    engine: AsyncEngine,
    transport: Any,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    server_of: Callable[[str, str], DoorServer] | None = None,
    prepare: Callable[[Case], Awaitable[WriteProofRow]] | None = None,
    subject_changes: dict[str, object] | None = None,
    attachment_changes: dict[str, object] | None = None,
    claim: bool = True,
) -> World:
    """Disposable authorities, one committed claim and the installed observers."""
    directory = tmp_path / "receiver"
    directory.mkdir()
    server_context, ca_pem = _server_tls(directory)
    second = tmp_path / "second"
    second.mkdir()
    _, second_pem = _server_tls(second)
    server = server_of(ca_pem, second_pem) if server_of is not None else declaration(ca_pem)
    configured = configure(base, server, attachment_changes, subject_changes)
    prepared = await prepare(configured) if prepare is not None else None
    row = await configured.answered(timeout=90)
    if claim:
        row = await configured.claimed()
        assert row.claimed_at == at(3)
        assert row.status == "claimed"
    world_rig = Rig(transport, monkeypatch, engine)
    world_rig.install()
    world_rig.server_contexts.append(server_context)
    return World(
        world_rig,
        configured,
        server,
        row,
        server_context,
        ca_pem,
        engine,
        second_pem,
        prepared,
    )


@pytest.fixture
def database(request: pytest.FixtureRequest) -> tuple[Case, AsyncEngine] | None:
    """The real database only for the parameters that run a full TLS exchange."""
    if not request.node.callspec.id.startswith(TLS_PREFIXES):
        return None
    return request.getfixturevalue("case"), request.getfixturevalue("db_committing_engine")


TLS_PREFIXES = ("tls-", "surplus-later-record", "ragged")  # parameters with a full exchange


@pytest.fixture
async def world(
    case, db_committing_engine, transport, monkeypatch, tmp_path
) -> AsyncIterator[World]:
    built = await make_world(case, db_committing_engine, transport, monkeypatch, tmp_path)
    try:
        yield built
    finally:
        await built.rig.close()


def bind(world: World, **changes: Any) -> Owner:
    values: dict[str, Any] = {
        "claim": world.claim,
        "server": world.server,
        "token": TOKEN,
        "protocol": PROTOCOL_VERSION,
        "body": BODY,
        "dispatch_deadline": world.rig.dispatch_deadline,
        "request_deadline": world.rig.request_deadline,
        "owner": asyncio.current_task(),
        "trace": world.rig.trace,
    }
    values.update(changes)
    return Owner(**values)


async def _no_stop_check(_session: AsyncSession) -> None:
    pass


async def exchange(
    transport: Any, world: World, owner: Owner, *, before_send=_no_stop_check
) -> Any:
    return await transport.exchange_write(
        engine=world.engine,
        claim=owner.claim,
        server=owner.server,
        token=owner.token,
        protocol=owner.protocol,
        body=owner.body,
        dispatch_deadline=owner.dispatch_deadline,
        request_deadline=owner.request_deadline,
        consume=owner.holder,
        before_send=before_send,
    )


def start(
    transport: Any, world: World, **changes: Any
) -> tuple[asyncio.Task[Any], asyncio.Future[Owner]]:
    """Run one invocation in a retained child that owns its right."""
    bound: asyncio.Future[Owner] = asyncio.get_running_loop().create_future()

    async def child() -> Any:
        owner = bind(world, **({"owner": asyncio.current_task()} | changes))
        bound.set_result(owner)
        return await exchange(transport, world, owner)

    task = asyncio.create_task(child())
    world.rig.guard_task = task
    return task, bound


async def run_once(
    transport: Any, world: World, **changes: Any
) -> tuple[Any, BaseException | None, Owner]:
    task, bound = start(transport, world, **changes)
    result, error = await collect(task)
    return result, error, bound.result()


async def committed(world: World) -> WriteProofRow:
    return (await world.case.rows())[world.claim.id]


async def probe(world: World, proof: UUID, suffix: str) -> bool:
    """Try one lock without waiting; report whether it was acquired."""
    async with world.case.factory() as db, db.begin():
        try:
            await db.execute(
                text(f"SELECT id FROM write_proofs WHERE id=:id {suffix}"), {"id": proof}
            )
        except DBAPIError as error:
            assert getattr(error.orig, "sqlstate", None) == "55P03"
            return False
        return True


async def assert_released(world: World) -> None:
    assert await probe(world, world.claim.id, "FOR NO KEY UPDATE NOWAIT") is True
    async with world.engine.connect() as conn:
        assert await conn.scalar(text("SELECT 1")) == 1


async def settle_peers(rig: Rig) -> list[BaseException]:
    failures: list[BaseException] = []
    for task in list(rig.peer_tasks):
        done, _ = await asyncio.wait({task}, timeout=WATCHDOG)
        if task not in done:
            task.cancel()
        with suppress(asyncio.CancelledError):
            try:
                await task
            except Exception as error:
                failures.append(error)
        assert task in done, "watchdog: a receiver did not finish"
    for peer in rig.peers:
        failures.extend(peer.errors)
    return failures


def assert_success(result: Any, error: BaseException | None, expected: tuple[Any, ...]) -> None:
    assert error is None
    assert result == expected
    assert type(result) is tuple
    assert [type(value) for value in result] == [int, str, bool, bytes]


# Production import isolation


def _component(name: str | None) -> bool:
    return name is not None and "door_write_transport" in name.split(".")


_SENDERS = ("exchange_write", "exchange_guarded")


def scan(source: str) -> list[int]:
    if not any(name in source for name in ("door_write_transport", *_SENDERS)):
        return []
    found: list[int] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            if any(_component(alias.name) for alias in node.names):
                found.append(node.lineno)
        elif isinstance(node, ast.ImportFrom):
            if _component(node.module) or any(
                alias.name in ("door_write_transport", *_SENDERS) for alias in node.names
            ):
                found.append(node.lineno)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if _component(node.value.lstrip(".")) and node.value.lstrip(".").endswith(
                "door_write_transport"
            ):
                found.append(node.lineno)
        elif (
            isinstance(node, ast.Name)
            and node.id in _SENDERS
            or isinstance(node, ast.Attribute)
            and node.attr in _SENDERS
        ):
            found.append(node.lineno)
    return found


def test_write_transport_has_only_the_approved_send_importer() -> None:
    root = Path(__file__).resolve().parents[4]
    target = root / "packages/adapters/mcp/daimon/adapters/mcp/door_write_transport.py"
    assert target.is_file()

    positive_controls = [
        "import daimon.adapters.mcp.door_write_transport as transport",
        "from .door_write_transport import exchange_write as send",
        "from .door_send import exchange_guarded",
        "from . import door_write_transport as transport",
        "from daimon.adapters.mcp import door_write_transport",
        'importlib.import_module("daimon.adapters.mcp.door_write_transport")',
        '__import__("daimon.adapters.mcp.door_write_transport")',
    ]
    negative_control = "from .door_transport import buffer_door_reply"
    assert all(scan(source) for source in positive_controls)
    assert not scan(negative_control)

    sources: dict[str, str] = {}
    for top in ("packages", "apps", "scripts", "plugin"):
        for path in sorted((root / top).rglob("*.py")):
            relative = path.relative_to(root)
            parts = relative.parts
            if (
                "tests" in parts
                or relative.as_posix().startswith("packages/testing/")
                or "__pycache__" in parts
                or ".venv" in parts
                or path == target
            ):
                continue
            sources[relative.as_posix()] = path.read_text(encoding="utf-8")
    initializer = "packages/adapters/mcp/daimon/adapters/mcp/__init__.py"
    assert initializer in sources

    importers = [(relative, line) for relative, source in sources.items() for line in scan(source)]
    send_path = "packages/adapters/mcp/daimon/adapters/mcp/door_send.py"
    confirm_path = "packages/adapters/mcp/daimon/adapters/mcp/company_data_changes.py"
    assert {relative for relative, _ in importers} == {send_path, confirm_path}


# Verified exchange and exact response values


@dataclass
class Unused:
    """The observation of a receiver no connection ever reached."""

    request: bytes = b""
    application_bytes: int = 0
    handshake_done: bool = False
    handshake_error: BaseException | None = None
    end: object = None
    records_sent: int = 0


def peer_at(rig: Rig, index: int = 0) -> Peer | Unused:
    return rig.peers[index] if len(rig.peers) > index else Unused()


async def test_one_verified_exchange_returns_exact_values(world: World, transport) -> None:
    rig = world.rig
    rig.provide(world.server_context)
    expected_frame = request_bytes("/tools", "127.0.0.1:9443")
    before = await committed(world)

    result, error, owner = await run_once(transport, world)
    peer = peer_at(rig)

    assert peer.request == expected_frame, error
    assert_success(result, error, (200, "application/json", False, ANSWER))
    assert rig.connects == 1
    assert owner.consumptions == 1
    assert rig.first_attempts == 1
    frame_index = rig.trace.index("frame")
    handshake_index = rig.trace.index("handshake")
    proof_select_index = rig.trace.index("proof_select")
    assert frame_index < proof_select_index
    assert handshake_index < proof_select_index
    owned_at_send = rig.owned_at_send
    assert owned_at_send is True
    client = rig.clients[0]
    assert client.fileno() == -1
    assert await committed(world) == before
    assert rig.lock_calls == [(world.claim.tenant_id, world.claim.run_id, world.claim.id)]
    assert await settle_peers(rig) == []
    await assert_released(world)


async def guarded(world: World, owner: Owner, guard: Any, **changes: Any) -> Any:
    return await world.rig.transport.exchange_guarded(
        server=owner.server,
        token=owner.token,
        protocol=owner.protocol,
        body=owner.body,
        dispatch_deadline=owner.dispatch_deadline,
        request_deadline=owner.request_deadline,
        consume=owner.holder,
        guard=guard,
        **changes,
    )


async def test_a_guard_can_commit_and_close_before_the_first_byte(world: World) -> None:
    """The order one stored change needs: a stop after the commit can never lead to a send."""
    rig = world.rig
    rig.provide(world.server_context)

    @asynccontextmanager
    async def commit_first(deadline: float) -> AsyncIterator[None]:
        assert deadline <= rig.dispatch_deadline
        assert "handshake" in rig.trace and "send" not in rig.trace
        async with world.engine.begin() as db:
            await db.execute(text("SELECT 1"))
        rig.trace.append("committed")
        yield

    owner = bind(world)
    result = await guarded(world, owner, commit_first)
    assert result == (200, "application/json", False, ANSWER)
    order = [step for step in rig.trace if step in ("committed", "consume", "send")]
    assert order[:3] == ["committed", "consume", "send"]
    assert (owner.consumptions, rig.first_attempts, rig.guard_entries) == (1, 1, 0)
    assert await settle_peers(rig) == []


async def test_a_guard_that_refuses_sends_nothing(world: World, transport) -> None:
    rig = world.rig
    rig.provide(world.server_context)

    @asynccontextmanager
    async def refuse(_deadline: float) -> AsyncIterator[None]:
        raise ValueError("no longer allowed")
        yield

    owner = bind(world)
    result, error = await captured(lambda: guarded(world, owner, refuse))
    assert result is None and type(error) is transport.WriteSuppressed
    assert (owner.consumptions, rig.first_attempts) == (0, 0)
    assert peer_at(rig).application_bytes == 0


@pytest.mark.parametrize(("seconds", "limit"), [(None, 30.0), (125.0, 125.0)])
@pytest.mark.usefixtures("shipped_io_default")
async def test_the_caller_can_wait_longer_for_the_answer(
    world: World, transport, monkeypatch: pytest.MonkeyPatch, seconds: float | None, limit: float
) -> None:
    rig = world.rig
    recorder = TimeoutRecorder()
    monkeypatch.setattr(transport, "asyncio", Forwarding(asyncio, timeout_at=recorder.timeout_at))
    rig.provide(world.server_context)
    owner = bind(world, request_deadline=rig.sample + 500)
    given = {} if seconds is None else {"io_seconds": seconds}
    await guarded(world, owner, lambda _deadline: nullcontext(), **given)
    assert recorder.deadlines[-1] == rig.sample + limit
    assert await settle_peers(rig) == []


async def test_a_wait_with_no_end_is_refused(world: World, transport) -> None:
    for seconds in (math.inf, math.nan):
        owner = bind(world)
        with pytest.raises(transport.WriteSuppressed):
            await guarded(world, owner, lambda _deadline: nullcontext(), io_seconds=seconds)
    assert (world.rig.connects, owner.consumptions) == (0, 0)


# Registered destination and exact request framing

FRAMES = {
    "multibyte": (
        URL,
        b'{"value":"\xc3\xa9"}',
        "2025-03-26",
        "/tools",
        "127.0.0.1:9443",
        ("127.0.0.1", 9443),
    ),
    "escaped": (
        "https://127.0.0.1:9443/a%2Fb/%E2%82%AC",
        BODY,
        PROTOCOL_VERSION,
        "/a%2Fb/%E2%82%AC",
        "127.0.0.1:9443",
        ("127.0.0.1", 9443),
    ),
    "default": (
        "https://example.test/tools",
        BODY,
        PROTOCOL_VERSION,
        "/tools",
        "example.test",
        ("example.test", 443),
    ),
    "explicit-default": (
        "https://example.test:443/tools",
        BODY,
        PROTOCOL_VERSION,
        "/tools",
        "example.test",
        ("example.test", 443),
    ),
    "port": (
        "https://example.test:9443/tools",
        BODY,
        PROTOCOL_VERSION,
        "/tools",
        "example.test:9443",
        ("example.test", 9443),
    ),
    "ipv6": (
        "https://[::1]:9443/tools",
        BODY,
        PROTOCOL_VERSION,
        "/tools",
        "[::1]:9443",
        ("::1", 9443),
    ),
    "idna": (
        "https://bücher.example/tools",
        BODY,
        PROTOCOL_VERSION,
        "/tools",
        "xn--bcher-kva.example",
        ("xn--bcher-kva.example", 443),
    ),
    **{
        f"protocol-{protocol}": (
            URL,
            BODY,
            protocol,
            "/tools",
            "127.0.0.1:9443",
            ("127.0.0.1", 9443),
        )
        for protocol in PROTOCOLS
    },
    "body-cap": (
        URL,
        b"x" * MAX_RESPONSE_BYTES,
        PROTOCOL_VERSION,
        "/tools",
        "127.0.0.1:9443",
        ("127.0.0.1", 9443),
    ),
}
DEFECTIVE_URLS = {
    "host-empty": {"raw_host": b""},
    "target-relative": {"raw_path": b"tools"},
    "target-control": {"raw_path": b"/to\x01ols"},
    "authority-control": {"netloc": b"127.0.0.1:9443\x01"},
}
FRAME_REFUSALS = ("head-over", "url-direct", "percent-host", *DEFECTIVE_URLS)


@pytest.mark.parametrize("name", [*FRAMES, "head-cap", *FRAME_REFUSALS])
async def test_frames_exact_registered_request(
    transport, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    header_calls: list[str] = []
    if hasattr(transport, "mcp_headers"):
        saved_headers = transport.mcp_headers

        def headers(token: str) -> dict[str, str]:
            header_calls.append(token)
            return saved_headers(token)

        monkeypatch.setattr(transport, "mcp_headers", headers)

    token = TOKEN
    protocol = PROTOCOL_VERSION
    body = BODY
    server = declaration(None)
    expected_host: tuple[str, int] = ("127.0.0.1", 9443)
    if name in FRAMES:
        url, body, protocol, target, authority, expected_host = FRAMES[name]
        server = declaration(None, url=url)
        expected = request_bytes(target, authority, token=token, protocol=protocol, body=body)
    elif name in ("head-cap", "head-over"):
        one = request_bytes("/tools", "127.0.0.1:9443", token="a")
        head = len(one) - len(BODY)
        token = "a" * (1 + MAX_RESPONSE_BYTES - head + (name == "head-over"))
        expected = request_bytes("/tools", "127.0.0.1:9443", token=token)
        assert len(expected) - len(BODY) == MAX_RESPONSE_BYTES + (name == "head-over")
    elif name == "url-direct":
        server = server.model_copy(update={"url": "https://example.test/tools?x=1"})
    elif name == "percent-host":
        server = server.model_copy(update={"url": "https://a%25b.example/tools"})
        monkeypatch.setattr(transport, "valid_door_url", lambda url: True)
    elif name in DEFECTIVE_URLS:
        saved = httpx.URL(URL)
        values = {
            "raw_host": saved.raw_host,
            "netloc": saved.netloc,
            "raw_path": saved.raw_path,
            "port": saved.port,
        } | DEFECTIVE_URLS[name]
        monkeypatch.setattr(
            transport, "httpx", SimpleNamespace(URL=lambda url: SimpleNamespace(**values))
        )

    value = None
    error = None
    try:
        value = transport._frame(server, token, protocol, body)
    except Exception as caught:
        error = caught

    if name in FRAMES or name == "head-cap":
        host, port, frame = value
        expected_frame = expected
        assert frame == expected_frame
        assert (host, port) == expected_host
        head = frame[: frame.index(b"\r\n\r\n")]
        assert head.count(b"\r\nHost: ") == 1
        assert head.count(b"\r\nContent-Length: ") == 1
        assert error is None
        return

    assert type(error) is ValueError
    assert error.args == (INVALID,)
    assert value is None
    if name == "head-over":
        assert header_calls == [token]
    else:
        assert header_calls == []


# Refusal before connection setup

BYPASSED_URLS = {
    "scheme": "http://127.0.0.1:9443/tools",
    "userinfo": "https://user@127.0.0.1:9443/tools",
    "query": "https://127.0.0.1:9443/tools?a=1",
    "fragment": "https://127.0.0.1:9443/tools#a",
    "backslash": "https://127.0.0.1:9443/to\\ols",
    "space": "https://127.0.0.1:9443/to ols",
    "port-zero": "https://127.0.0.1:0/tools",
    "port-high": "https://127.0.0.1:65536/tools",
}
REVALIDATION = (*BYPASSED_URLS, "bad-ca", "declaration", "no-workspaces")
CLAIM_MISMATCHES = (
    "claim-status",
    "claim-time",
    "server-name",
    "url",
    "registration",
    "changed-ca",
    "changed-url",
    "changed-name",
)
FRAME_INPUTS = {
    "protocol": {"protocol": "2099-01-01"},
    "token-empty": {"token": ""},
    "token-crlf": {"token": "a\r\nb"},
    "token-unicode": {"token": "é"},
    "body-type": {"body": bytearray(BODY)},
    "body-empty": {"body": b""},
    "body-over": {"body": b"x" * (MAX_RESPONSE_BYTES + 1)},
}
BOUNDS = (
    "dispatch-inf",
    "request-inf",
    "dispatch-nan",
    "request-nan",
    "dispatch-elapsed",
    "request-elapsed",
)


@pytest.mark.parametrize(
    "name", [*REVALIDATION, *CLAIM_MISMATCHES, *FRAME_INPUTS, *BOUNDS, "prepared-expired"]
)
async def test_preparation_refuses_before_connect(world: World, transport, name: str) -> None:
    rig = world.rig
    secret = canary()
    attempts: list[tuple[str, int]] = []

    async def refusing(host: str, port: int, deadline: float) -> socket.socket:
        rig.connects += 1
        attempts.append((host, port))
        raise OSError(secret)

    world.rig.monkeypatch.setattr(transport, "_connect", refusing)
    server = world.server
    claim = world.claim
    attachment = claim.evidence.attachment
    changes: dict[str, Any] = {}
    if name in BYPASSED_URLS:
        server = server.model_copy(update={"url": BYPASSED_URLS[name]})
    elif name == "bad-ca":
        server = server.model_copy(update={"ca_certificate": "not a certificate"})
    elif name == "no-workspaces":
        server = server.model_copy(update={"workspaces": None})
    elif name == "declaration":
        server = server.model_copy(update={"audience": "other"})
        claim = claim.model_copy(
            update={
                "evidence": claim.evidence.model_copy(
                    update={
                        "attachment": attachment.model_copy(
                            update={"registration_digest": registration_digest(server)}
                        )
                    }
                )
            }
        )
    elif name == "claim-status":
        claim = claim.model_copy(update={"status": "approved"})
    elif name == "claim-time":
        claim = claim.model_copy(update={"claimed_at": None})
    elif name == "server-name":
        claim = claim.model_copy(update={"server": "other"})
    elif name in ("url", "registration"):
        moved = (
            {"upstream_url": "https://127.0.0.1:9443/other"}
            if name == "url"
            else {"registration_digest": "E" * 43}
        )
        claim = claim.model_copy(
            update={
                "evidence": claim.evidence.model_copy(
                    update={"attachment": attachment.model_copy(update=moved)}
                )
            }
        )
    elif name == "changed-ca":
        server = declaration(world.second_pem)
    elif name == "changed-url":
        server = declaration(world.ca_pem, url="https://127.0.0.1:9443/changed")
    elif name == "changed-name":
        server = declaration(world.ca_pem, name="other")
    elif name in FRAME_INPUTS:
        changes = dict(FRAME_INPUTS[name])
    elif name == "dispatch-inf":
        changes = {"dispatch_deadline": math.inf}
    elif name == "request-inf":
        changes = {"request_deadline": math.inf}
    elif name == "dispatch-nan":
        changes = {"dispatch_deadline": math.nan}
    elif name == "request-nan":
        changes = {"request_deadline": math.nan}
    elif name == "dispatch-elapsed":
        changes = {"dispatch_deadline": rig.sample}
    elif name == "request-elapsed":
        changes = {"request_deadline": rig.sample}
    elif name == "prepared-expired":

        def expire() -> None:
            rig.now = rig.dispatch_deadline

        rig.on_frame = expire
    if name in REVALIDATION:
        with pytest.raises(ValidationError):
            DoorServer.model_validate(server.model_dump())

    result, error, owner = await run_once(transport, world, claim=claim, server=server, **changes)

    connects = rig.connects
    frame_calls = rig.frame_calls
    if name == "dispatch-elapsed":
        assert frame_calls == 0
    assert connects == 0
    consumptions = owner.consumptions
    assert consumptions == 0
    first_attempts = rig.first_attempts
    assert first_attempts == 0
    assert_public(error, transport.WriteSuppressed, NOT_SENT, secret, TOKEN, world.ca_pem)
    assert result is None
    assert attempts == []
    assert rig.guard_entries == 0
    assert rig.lock_calls == []
    if name in REVALIDATION or name in CLAIM_MISMATCHES or name in BOUNDS:
        assert frame_calls == 0
    elif name in FRAME_INPUTS:
        assert (frame_calls, rig.frames) == (1, [])
    else:
        assert frame_calls == 1
        assert len(rig.frames) == 1
    assert await committed(world) == world.claim


# Address selection and connection cleanup

FIRST_ENDPOINT = ("192.0.2.1", 9443)
SECOND_ENDPOINT = ("192.0.2.2", 9443)


class ScriptedLoop:
    """The genuine loop, except resolution and connection follow a script."""

    def __init__(self, loop: asyncio.AbstractEventLoop, name: str, clock: SimpleNamespace) -> None:
        self.loop = loop
        self.name = name
        self.clock = clock
        self.resolved: list[tuple[str, int, int, int]] = []
        self.endpoints: list[tuple[str, int]] = []
        self.connected: list[tuple[socket.socket, int, int, bool]] = []

    async def getaddrinfo(
        self,
        host: str,
        port: int,
        *,
        family: int = 0,
        type: int = 0,
        proto: int = 0,
        flags: int = 0,
    ) -> list[tuple[Any, ...]]:
        self.resolved.append((host, port, type, proto))
        if self.name == "resolver-error":
            raise OSError("resolution failed")
        if self.name == "empty":
            return []
        if self.name == "dns-expired":
            self.clock.now = self.clock.deadline
        return [
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", FIRST_ENDPOINT),
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", SECOND_ENDPOINT),
        ]

    async def sock_connect(self, sock: socket.socket, address: tuple[str, int]) -> None:
        self.endpoints.append(address)
        self.connected.append((sock, sock.family, sock.type, sock.getblocking()))
        if self.name == "fail-first" and address == FIRST_ENDPOINT:
            raise OSError("connection refused")
        if self.name == "cancel-connect":
            raise asyncio.CancelledError
        if self.name == "connect-expired":
            self.clock.now = self.clock.deadline

    def __getattr__(self, name: str) -> Any:
        return getattr(self.loop, name)


class Forwarding:
    """A module stand-in that forwards everything it does not override."""

    def __init__(self, module: Any, **overrides: Any) -> None:
        self._module = module
        self.__dict__.update(overrides)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._module, name)


@pytest.mark.parametrize(
    "name",
    [
        "first",
        "fail-first",
        "cancel-connect",
        "resolver-error",
        "empty",
        "dns-expired",
        "connect-expired",
    ],
)
async def test_connect_uses_one_resolved_address(
    transport, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    loop = asyncio.get_running_loop()
    clock = SimpleNamespace(now=loop.time(), deadline=loop.time() + 20.0)
    scripted = ScriptedLoop(loop, name, clock)
    created: list[socket.socket] = []

    def make_socket(*args: Any, **kwargs: Any) -> socket.socket:
        made = socket.socket(*args, **kwargs)
        created.append(made)
        return made

    monkeypatch.setattr(transport, "_now", lambda: clock.now)
    monkeypatch.setattr(
        transport, "asyncio", Forwarding(asyncio, get_running_loop=lambda: scripted)
    )
    monkeypatch.setattr(transport, "socket", Forwarding(socket, socket=make_socket))
    expected_resolution = [("receiver.example", 9443, socket.SOCK_STREAM, socket.IPPROTO_TCP)]
    first_endpoint = FIRST_ENDPOINT

    result = None
    try:
        task = asyncio.create_task(transport._connect("receiver.example", 9443, clock.deadline))
        result, error = await collect(task)
        resolved = scripted.resolved
        endpoints = scripted.endpoints
        if name == "first":
            assert resolved == expected_resolution
            assert error is None
            assert endpoints == [first_endpoint]
            assert created == [result]
            assert result.family == socket.AF_INET
            assert result.type == socket.SOCK_STREAM
            assert result.getblocking() is False
            assert scripted.connected == [(result, socket.AF_INET, socket.SOCK_STREAM, False)]
            return
        if name == "fail-first":
            assert endpoints == [first_endpoint]
            assert type(error) is OSError
        elif name == "cancel-connect":
            assert created[0].fileno() == -1
            assert type(error) is asyncio.CancelledError
            assert endpoints == [first_endpoint]
        elif name == "resolver-error":
            assert type(error) is OSError
            assert endpoints == []
        elif name == "empty":
            assert type(error) is ValueError
            assert error.args == (INVALID,)
        elif name == "dns-expired":
            assert created == []
            assert type(error) is TimeoutError
        elif name == "connect-expired":
            assert type(error) is TimeoutError
            assert endpoints == [first_endpoint]
        assert result is None
        assert resolved == expected_resolution
        if name in ("resolver-error", "empty", "dns-expired"):
            assert created == []
        else:
            assert len(created) == 1
        for made in created:
            assert made.fileno() == -1
    finally:
        if result is not None:
            result.close()
        for made in created:
            made.close()


# Certificate verification and protocol negotiation

TLS_CASES = (
    "trusted",
    "missing-ca",
    "unrelated-ca",
    "wrong-host",
    "alpn-none",
    "alpn-http11",
    "alpn-h2",
)


@pytest.mark.parametrize("name", TLS_CASES)
async def test_tls_requires_the_registered_trust_and_hostname(
    case, db_committing_engine, transport, monkeypatch, tmp_path, name: str
) -> None:
    def server_of(ca_pem: str, second_pem: str) -> DoorServer:
        if name == "missing-ca":
            return declaration(None)
        if name == "unrelated-ca":
            return declaration(second_pem)
        if name == "wrong-host":
            return declaration(ca_pem, url="https://127.0.0.2:9443/tools")
        return declaration(ca_pem)

    world = await make_world(
        case, db_committing_engine, transport, monkeypatch, tmp_path, server_of=server_of
    )
    rig = world.rig
    try:
        if name == "alpn-h2":
            rig.alpn_answer = "h2"
        rig.provide(world.server_context, Reply(alpn=name != "alpn-none"))
        host = "127.0.0.2" if name == "wrong-host" else "127.0.0.1"
        frame = request_bytes("/tools", f"{host}:9443")

        result, error, owner = await run_once(transport, world)
        failures = await settle_peers(rig)
        peer = peer_at(rig)

        assert rig.connect_args == [(host, 9443)]
        assert rig.wrap_arguments == [
            {
                "server_hostname": host,
                "do_handshake_on_connect": False,
                "suppress_ragged_eofs": False,
            }
        ]
        assert rig.alpn_offers == [["http/1.1"]]
        if name in ("trusted", "alpn-none", "alpn-http11"):
            assert peer.request == frame
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert peer.application_bytes == len(frame)
            assert owner.consumptions == 1
            assert rig.cert_failures == []
            assert rig.alpn_selected == ([None] if name == "alpn-none" else ["http/1.1"])
            assert failures == []
        elif name == "alpn-h2":
            guard_entries = rig.guard_entries
            assert guard_entries == 0
            assert rig.handshakes == 1
            assert rig.alpn_selected == ["http/1.1"]
            assert peer.handshake_done is True
            assert peer.application_bytes == 0
            assert owner.consumptions == 0
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
        else:
            assert peer.application_bytes == 0
            assert peer.handshake_error is not None or peer.end is not None
            assert owner.consumptions == 0
            assert rig.handshakes == 0
            assert [type(failure) for failure in rig.cert_failures] == [
                ssl.SSLCertVerificationError
            ]
            if name == "wrong-host":
                assert rig.cert_failures[0].verify_code == 64
            assert failures == []
            assert rig.guard_entries == 0
            assert_public(error, transport.WriteSuppressed, NOT_SENT, world.ca_pem)
        assert rig.clients[0].fileno() == -1
    finally:
        await rig.close()


# HTTP evidence passed to the caller

ADDED = b'{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"Added."}]}}'
EMPTY_RESULT = b'{"jsonrpc":"2.0","id":1,"result":{"content":[]}}'
JSON = "Content-Type: application/json"
EVIDENCE = {
    "added": (response("200 OK", (JSON,), ADDED), (200, "application/json", False, ADDED)),
    "403": (response("403 Forbidden", (JSON,), b"{}"), (403, "application/json", False, b"{}")),
    "502": (response("502 Bad Gateway", (JSON,), b"{}"), (502, "application/json", False, b"{}")),
    "sse": (
        response(
            "200 OK",
            ("Content-Type: text/event-stream",),
            b"data: " + EMPTY_RESULT + b"\n\n",
        ),
        (200, "text/event-stream", False, b"data: " + EMPTY_RESULT + b"\n\n"),
    ),
    "session": (
        response("200 OK", (JSON, "mCp-SeSsIoN-iD:"), EMPTY_RESULT),
        (200, "application/json", True, EMPTY_RESULT),
    ),
    "string-id": (
        response("200 OK", (JSON,), b'{"jsonrpc":"2.0","id":"1","result":{"content":[]}}'),
        (200, "application/json", False, b'{"jsonrpc":"2.0","id":"1","result":{"content":[]}}'),
    ),
    "json": (response("200 OK", (JSON,), ANSWER), (200, "application/json", False, ANSWER)),
    "sse-nine": (
        response("200 OK", ("Content-Type: text/event-stream",), SSE),
        (200, "text/event-stream", False, SSE),
    ),
    "empty": (response("200 OK"), (200, "", False, b"")),
    "binary": (
        response("200 OK", ("Content-Type: application/octet-stream",), b"\xff\x00"),
        (200, "application/octet-stream", False, b"\xff\x00"),
    ),
    "not-json": (
        response("200 OK", (JSON,), b"not json"),
        (200, "application/json", False, b"not json"),
    ),
    "redirect": (
        response("307 Temporary Redirect", ("Location: https://elsewhere.example/tools",)),
        (307, "", False, b""),
    ),
    "204": (response("204 No Content", length=False), (204, "", False, b"")),
    "304": (response("304 Not Modified", length=False), (304, "", False, b"")),
    "json-chunked": (
        chunked("200 OK", (JSON,), ANSWER[:10], ANSWER[10:]),
        (200, "application/json", False, ANSWER),
    ),
    "sse-chunked": (
        chunked("200 OK", ("Content-Type: text/event-stream",), SSE[:7], SSE[7:]),
        (200, "text/event-stream", False, SSE),
    ),
    "media": (
        response("200 OK", ('Content-Type: Application/JSON; charset="utf-8"',), ANSWER),
        (200, "application/json", False, ANSWER),
    ),
    "session-duplicate": (
        response("200 OK", (JSON, "Mcp-Session-Id: a", "mcp-session-id: b"), ANSWER),
        (200, "application/json", True, ANSWER),
    ),
}


@pytest.mark.parametrize("name", list(EVIDENCE))
async def test_hands_off_http_evidence_without_interpretation(
    world: World, transport, name: str
) -> None:
    rig = world.rig
    wire, expected = EVIDENCE[name]
    rig.provide(world.server_context, Reply(wire=(wire,)))

    result, error, owner = await run_once(transport, world)
    failures = await settle_peers(rig)

    assert result == expected
    assert type(result) is tuple
    assert [type(value) for value in result] == [int, str, bool, bytes]
    assert error is None
    assert rig.connects == 1
    assert owner.consumptions == 1
    assert peer_at(rig).request == request_bytes("/tools", "127.0.0.1:9443")
    assert failures == []


# Selection and scope of the shared proof lock


async def with_sibling(configured: Case) -> WriteProofRow:
    """A pending sibling in the same run, issued before the original is claimed."""
    issued = await configured.commit(
        replace(
            configured.issue("sibling", seconds=90),
            arguments={"person": {"name": "item-b", "n": 1}},
        )
    )
    assert issued.outcome is proofs.Outcome.ISSUED
    assert issued.row is not None
    return issued.row


def guard_sql(rig: Rig) -> tuple[Statement, list[str]]:
    (statement,) = rig.proof_selects()
    return statement, normalize_where(statement.sql)


def assert_selected_row_sql(rig: Rig, claim: WriteProofRow) -> None:
    statement, predicate_columns = guard_sql(rig)
    assert predicate_columns == ["tenant_id", "run_id", "id"]
    assert list(statement.parameters) == [claim.tenant_id, claim.run_id, claim.id]
    normal = statement.normal
    where = normal.partition(" where ")[2]
    assert normal.endswith(" for share")
    assert "status" not in where
    for word in (" join ", " skip ", " nowait", " for update", " for no key"):
        assert word not in normal
    assert statement.options.get("populate_existing") is True
    names = [s.normal.split()[0] for s in rig.guard_statements()]
    assert names == ["set", "select", "select"]
    assert rig.guard_statements()[0].sql == ISOLATION
    assert len([task for task, _ in rig.checkouts if task is rig.guard_task]) == 1
    assert {s.pid for s in rig.guard_statements()} == {rig.clock_records[0].pid}


@pytest.mark.parametrize("name", ["scope", "sql", "isolation", "no-write", "dirty"])
async def test_only_the_selected_claim_is_share_locked(
    case, db_committing_engine, transport, monkeypatch, tmp_path, name: str
) -> None:
    world = await make_world(
        case,
        db_committing_engine,
        transport,
        monkeypatch,
        tmp_path,
        prepare=with_sibling if name == "scope" else None,
    )
    rig = world.rig
    gate = asyncio.Event()
    task: asyncio.Task[Any] | None = None
    try:
        rig.provide(world.server_context)
        if name == "scope":
            sibling = world.prepared
            assert sibling is not None
            other = world.case.another_run()
            other_row = await other.issue_row("other", seconds=90)
            rows = await world.case.rows()
            assert sibling.status == "pending" and rows[sibling.id] == sibling
            assert len({sibling.id, other_row.id, world.claim.id}) == 3
            assert other_row.run_id != world.claim.run_id

            async def hold(record: ClockRecord) -> None:
                await gate.wait()

            rig.on_clock = hold
            task, bound = start(transport, world)
            reached_clock = await reached(rig.reached_clock, task)
            assert reached_clock is True
            sibling_update_acquired = await probe(world, sibling.id, "FOR NO KEY UPDATE NOWAIT")
            other_update_acquired = await probe(world, other_row.id, "FOR NO KEY UPDATE NOWAIT")
            target_share_acquired = await probe(world, world.claim.id, "FOR SHARE NOWAIT")
            target_update_acquired = await probe(world, world.claim.id, "FOR NO KEY UPDATE NOWAIT")
            assert sibling_update_acquired is True
            assert other_update_acquired is True
            assert target_share_acquired is True
            assert target_update_acquired is False
            gate.set()
            result, error = await collect(task)
            assert_selected_row_sql(rig, world.claim)
            assert rig.locked_rows == [world.claim]
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert (await world.case.rows())[sibling.id] == sibling
            assert bound.result().consumptions == 1
        elif name == "sql":
            result, error, owner = await run_once(transport, world)
            statement, predicate_columns = guard_sql(rig)
            assert predicate_columns == ["tenant_id", "run_id", "id"]
            assert_selected_row_sql(rig, world.claim)
            assert_success(result, error, (200, "application/json", False, ANSWER))
        elif name == "isolation":
            result, error, owner = await run_once(transport, world)
            expected_isolation_sql = [ISOLATION]
            isolation_sql = [
                s.sql for s in rig.guard_statements() if s.normal.startswith("set transaction")
            ]
            assert isolation_sql == expected_isolation_sql
            statements = rig.guard_statements()
            assert statements.index(rig.proof_selects()[0]) > 0
            assert statements[0].sql == ISOLATION
            assert_success(result, error, (200, "application/json", False, ANSWER))
        elif name == "no-write":
            result, error, owner = await run_once(transport, world)
            modifying_statements = [
                s.sql
                for s in rig.guard_statements()
                if s.normal.split()[0] in ("update", "insert", "delete", "merge")
            ]
            assert modifying_statements == []
            assert_selected_row_sql(rig, world.claim)
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert await committed(world) == world.claim
        elif name == "dirty":
            observer = TopTransaction(fake={1: object()})
            monkeypatch.setattr(transport, "getattr", observer, raising=False)
            result, error, owner = await run_once(transport, world)
            transaction_statements = [s.sql for s in rig.guard_statements()]
            assert transaction_statements == []
            assert observer.calls == 1
            assert rig.invalidations == 1
            assert rig.lock_calls == []
            assert rig.first_attempts == 0
            assert owner.consumptions == 0
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
        await assert_released(world)
        assert await settle_peers(rig) == []
    finally:
        gate.set()
        if task is not None and not task.done():
            await collect(task)
        await rig.close()


class TopTransaction:
    """A module-local getattr that changes chosen driver transaction observations."""

    def __init__(self, fake: dict[int, object]) -> None:
        self.fake = fake
        self.calls = 0

    def __call__(self, target: object, name: str, *default: object) -> object:
        if name != "_top_xact":
            return builtins.getattr(target, name, *default)
        self.calls += 1
        if self.calls in self.fake:
            return self.fake[self.calls]
        return builtins.getattr(target, name, *default)


# Identity of the committed claim

LOCKED_MISMATCHES = (
    "tenant",
    "run",
    "missing-id",
    "sibling",
    "approved",
    "terminal",
    "microsecond",
    "different-digest",
    "locked-server",
    "locked-attachment",
    "returned-tenant",
    "returned-run",
    "returned-id",
    "returned-null-time",
)
OTHER_RELAY = "https://service.example/mcp-identity/other"


def with_execution(claim: WriteProofRow, **changes: object) -> WriteProofRow:
    execution = claim.evidence.execution.model_copy(update=changes)
    return claim.model_copy(
        update={"evidence": claim.evidence.model_copy(update={"execution": execution})}
    )


def with_attachment(claim: WriteProofRow, **changes: object) -> WriteProofRow:
    attachment = claim.evidence.attachment.model_copy(update=changes)
    return claim.model_copy(
        update={"evidence": claim.evidence.model_copy(update={"attachment": attachment})}
    )


@pytest.mark.parametrize("name", [*LOCKED_MISMATCHES, "offset", "absent-time"])
async def test_guard_requires_the_exact_committed_claim(
    case, db_committing_engine, transport, monkeypatch, tmp_path, name: str
) -> None:
    world = await make_world(
        case,
        db_committing_engine,
        transport,
        monkeypatch,
        tmp_path,
        prepare=with_sibling if name == "sibling" else None,
        claim=name != "approved",
        subject_changes={"server": "other"} if name == "locked-server" else None,
        attachment_changes={"relay_url": OTHER_RELAY} if name == "locked-attachment" else None,
    )
    rig = world.rig
    try:
        rig.provide(world.server_context)
        claim = world.claim
        keys: tuple[UUID, UUID, UUID] | None = None
        if name in ("tenant", "run", "missing-id"):
            field_name = {"tenant": "tenant_id", "run": "run_id", "missing-id": "id"}[name]
            claim = claim.model_copy(update={field_name: uuid4()})
            keys = (claim.tenant_id, claim.run_id, claim.id)
        elif name == "sibling":
            assert world.prepared is not None
            claim = claim.model_copy(update={"id": world.prepared.id})
        elif name == "approved":
            approved = world.claim
            assert approved.status == "approved"
            claim = approved.model_copy(update={"status": "claimed", "claimed_at": at(3)})
        elif name == "terminal":
            settled = await world.case.commit(
                settlement(claim, proofs.WriteResolution.REFUSED), seconds=4
            )
            assert settled.outcome is proofs.Outcome.SETTLED
        elif name == "microsecond":
            claim = claim.model_copy(
                update={"claimed_at": claim.claimed_at + timedelta(microseconds=1)}
            )
        elif name == "different-digest":
            claim = with_execution(claim, attempt_digest="E" * 43)
        elif name == "offset":
            claim = claim.model_copy(
                update={"claimed_at": claim.claimed_at.astimezone(timezone(timedelta(hours=8)))}
            )
        elif name == "absent-time":
            claim = claim.model_copy(update={"claimed_at": None})
        elif name == "locked-server":
            assert claim.server == "other"
            claim = claim.model_copy(update={"server": "sample"})
        elif name == "locked-attachment":
            assert claim.evidence.attachment.relay_url == OTHER_RELAY
            claim = with_attachment(claim, relay_url="https://service.example/mcp-identity/sample")
        elif name.startswith("returned-"):
            replaced = {
                "returned-tenant": {"tenant_id": uuid4()},
                "returned-run": {"run_id": uuid4()},
                "returned-id": {"id": uuid4()},
                "returned-null-time": {"claimed_at": None},
            }[name]

            def substitute(row: WriteProofRow | None) -> WriteProofRow | None:
                assert row is not None
                return row.model_copy(update=replaced)

            rig.on_locked = substitute
        before = await world.case.rows()

        result, error, owner = await run_once(transport, world, claim=claim)
        failures = await settle_peers(rig)
        locked = rig.locked_rows[0] if rig.locked_rows else None
        first_attempts = rig.first_attempts

        if name == "offset":
            assert first_attempts == 1
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert owner.consumptions == 1
            assert rig.clock_trace == ["locked", "clock"]
            assert failures == []
        elif name == "absent-time":
            assert first_attempts == 0
            assert rig.connects == 0
            assert rig.lock_calls == []
            assert owner.consumptions == 0
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
        else:
            assert first_attempts == 0
            assert rig.lock_calls == [(claim.tenant_id, claim.run_id, claim.id)]
            if keys is not None:
                assert locked is None
                assert list(rig.proof_selects()[0].parameters) == list(keys)
            elif name == "sibling":
                assert locked == world.prepared
                assert locked.status == "pending"
            elif name == "approved":
                assert locked == world.claim
            elif name == "terminal":
                assert locked is not None and locked.status == "failed"
                assert locked.claimed_at == world.claim.claimed_at
                assert (
                    locked.evidence.execution.attempt_digest
                    == world.claim.evidence.execution.attempt_digest
                )
            elif name == "locked-server":
                assert locked is not None and locked.server == "other"
                assert locked.model_copy(update={"server": "sample"}) == claim
            elif name == "locked-attachment":
                assert locked is not None
                assert locked.evidence.attachment.relay_url == OTHER_RELAY
                assert locked.evidence.attachment.upstream_url == world.server.url
            else:
                assert locked == world.claim
            assert rig.clock_calls == 0
            assert owner.consumptions == 0
            assert result is None
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
            assert rig.handshakes == 1
            assert peer_at(rig).application_bytes == 0
        assert await world.case.rows() == before
        await assert_released(world)
    finally:
        await rig.close()


# Database dispatch deadline

DATABASE_CUTOFF = {
    "before": (at(23) - timedelta(microseconds=1), 1),
    "equal": (at(23), 0),
    "after": (at(23) + timedelta(microseconds=1), 0),
    "jump": (at(200), 0),
}


@pytest.mark.parametrize("name", list(DATABASE_CUTOFF))
async def test_dispatch_database_cutoff_is_strict(world: World, transport, name: str) -> None:
    rig = world.rig
    rig.db_instant, expected_attempts = DATABASE_CUTOFF[name]
    rig.provide(world.server_context)

    result, error, owner = await run_once(transport, world)
    failures = await settle_peers(rig)

    first_attempts = rig.first_attempts
    assert first_attempts == expected_attempts, error
    clock_pid = rig.clock_records[0].pid
    proof_pid = rig.proof_selects()[0].pid
    assert clock_pid == proof_pid
    assert owner.consumptions == expected_attempts
    assert rig.clock_trace == ["locked", "clock"]
    record = rig.clock_records[0]
    assert record.root is not None and record.session_tx is not None
    assert record.value.tzinfo is not None
    if expected_attempts:
        assert_success(result, error, (200, "application/json", False, ANSWER))
        assert failures == []
    else:
        assert result is None
        assert_public(error, transport.WriteSuppressed, NOT_SENT)
        assert rig.writable_calls == 0
    await assert_released(world)


# Monotonic dispatch deadline

MONOTONIC = (
    "before",
    "equal",
    "after",
    "backwards",
    "prepared",
    "after-lock",
    "after-handshake",
    "after-clock",
    "last-check",
)


@pytest.mark.parametrize("name", MONOTONIC)
async def test_dispatch_monotonic_cutoff_is_strict(world: World, transport, name: str) -> None:
    rig = world.rig
    rig.provide(world.server_context)
    limit = rig.dispatch_deadline
    boundary = {
        "before": math.nextafter(limit, -math.inf),
        "equal": limit,
        "after": math.nextafter(limit, math.inf),
    }

    async def advance_on_clock(record: ClockRecord) -> None:
        rig.now = boundary.get(name, limit)

    def advance() -> None:
        rig.now = limit

    if name in boundary or name in ("backwards", "after-clock"):
        rig.on_clock = advance_on_clock
    if name == "backwards":
        rig.db_instant = at(1)
    elif name == "prepared":
        rig.now = rig.sample + 5.0
        rig.on_guard_entry = advance
    elif name == "after-lock":

        def after_lock(row: WriteProofRow | None) -> WriteProofRow | None:
            advance()
            return row

        rig.on_locked = after_lock
    elif name == "after-handshake":
        rig.on_handshake = lambda tls: advance()
    elif name == "last-check":
        rig.on_writable = lambda value: advance() if value else None

    result, error, owner = await run_once(transport, world)
    failures = await settle_peers(rig)
    expected_attempts = 1 if name == "before" else 0

    if name in ("before", "equal", "after", "prepared"):
        first_attempts = rig.first_attempts
        assert first_attempts == expected_attempts, error
    if name == "after-lock":
        clock_calls = rig.clock_calls
        assert clock_calls == 0
    elif name == "after-handshake":
        guard_entries = rig.guard_entries
        assert guard_entries == 0
    elif name == "after-clock":
        writable_calls = rig.writable_calls
        assert writable_calls == 0
    elif name == "last-check":
        consume_calls = owner.consume_calls
        assert consume_calls == 0
    assert rig.first_attempts == expected_attempts
    assert owner.consumptions == expected_attempts
    if expected_attempts:
        assert_success(result, error, (200, "application/json", False, ANSWER))
        assert failures == []
    else:
        assert result is None
        assert_public(error, transport.WriteSuppressed, NOT_SENT)
        assert owner.consume_calls == 0
        reach = {
            "equal": ("clock", 1),
            "after": ("clock", 1),
            "backwards": ("clock", 1),
            "prepared": ("guard", 1),
            "after-lock": ("locked", 1),
            "after-handshake": ("handshake", 1),
            "after-clock": ("clock", 1),
            "last-check": ("writable", 1),
        }[name]
        observed = {
            "clock": rig.clock_calls,
            "guard": rig.guard_entries,
            "locked": len(rig.locked_rows),
            "handshake": rig.handshakes,
            "writable": rig.writable_calls,
        }
        assert observed[reach[0]] == reach[1]
    await assert_released(world)


# Clock sampling after a contested lock


@asynccontextmanager
async def holder(world: World) -> AsyncIterator[SimpleNamespace]:
    """A separate manual transaction holding the target row FOR UPDATE."""
    conn = await world.engine.connect()
    tx = await conn.begin()
    try:
        await conn.execute(
            text("SELECT id FROM write_proofs WHERE id=:id FOR UPDATE"), {"id": world.claim.id}
        )
        pid = await conn.scalar(text("SELECT pg_backend_pid()"))
        yield SimpleNamespace(conn=conn, tx=tx, pid=pid)
    finally:
        if tx.is_active:
            await tx.rollback()
        await conn.close()


async def blocked_on(
    world: World, *, blocker: int, waiter: int, signals: tuple[asyncio.Future[Any], ...]
) -> bool:
    """Race the lock observer against passage and completion, then ask PostgreSQL once."""
    observer = asyncio.ensure_future(
        wait_for_origin_lock(world.case.factory, blocker=blocker, waiter=waiter)
    )
    try:
        done, _ = await asyncio.wait(
            {observer, *signals}, timeout=WATCHDOG, return_when=asyncio.FIRST_COMPLETED
        )
        assert done, "watchdog: no lock observation or participant progress"
    finally:
        if not observer.done():
            observer.cancel()
        with suppress(asyncio.CancelledError):
            await observer
    async with world.case.factory() as observer_session:
        return await observer_session.scalar(
            text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))"),
            {"blocker": blocker, "waiter": waiter},
        )


def event_future(event: asyncio.Event) -> asyncio.Future[Any]:
    return asyncio.ensure_future(event.wait())


@pytest.mark.parametrize(
    "name",
    [
        "db-commit",
        "db-rollback",
        "local-commit",
        "local-rollback",
        "valid-commit",
        "valid-rollback",
    ],
)
async def test_delayed_guard_samples_after_acquisition(world: World, transport, name: str) -> None:
    rig = world.rig
    rig.provide(world.server_context)
    passed: asyncio.Future[Any] | None = None
    task: asyncio.Task[Any] | None = None
    try:
        async with holder(world) as held:
            task, bound = start(transport, world)
            guard_pid = await pid_of(rig.guard_pid, task)
            assert guard_pid is not None
            assert guard_pid != held.pid
            passed = event_future(rig.passed_select)
            blocked = await blocked_on(
                world, blocker=held.pid, waiter=guard_pid, signals=(passed, task)
            )
            assert blocked is True
            assert rig.clock_trace == []
            if name.startswith("db"):
                rig.db_instant = at(23)
            elif name.startswith("local"):
                rig.now = rig.dispatch_deadline
            if name.endswith("commit"):
                await held.tx.commit()
            else:
                await held.tx.rollback()
            result, error = await collect(task)
        failures = await settle_peers(rig)
        clock_trace = rig.clock_trace
        expected_attempts = 1 if name.startswith("valid") else 0
        if name.startswith("local"):
            assert clock_trace == ["locked"]
        else:
            assert clock_trace == ["locked", "clock"]
        assert rig.first_attempts == expected_attempts
        assert bound.result().consumptions == expected_attempts
        if expected_attempts:
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert failures == []
        else:
            assert result is None
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
        await assert_released(world)
    finally:
        if passed is not None:
            passed.cancel()
        if task is not None and not task.done():
            await collect(task)


# Transaction ownership and cancellation

OWNERSHIP_FAULTS = (
    "session-rollback",
    "connection-rollback",
    "replace-root",
    "nested-session",
    "nested-connection",
    "invalidate",
    "terminate",
    "closed-tls",
    "binding",
    "sync-binding",
    "session-root",
    "connection-root",
    "inactive-session",
    "inactive-root",
    "invalid-proxy",
    "changed-driver",
    "closed-driver",
    "outside-transaction",
    "physical",
    "missing-physical",
    "pending-cancel",
    "cancel-held",
)
PROXY_FAULTS = ("invalid-proxy", "changed-driver", "closed-driver", "outside-transaction")


class DriverView:
    """The genuine driver connection, except one armed observation."""

    def __init__(self, driver: Any, armed: dict[str, bool]) -> None:
        self._driver = driver
        self._armed = armed

    def is_closed(self) -> bool:
        if self._armed.pop("closed-driver", False):
            return True
        return self._driver.is_closed()

    def is_in_transaction(self) -> bool:
        if self._armed.pop("outside-transaction", False):
            return False
        return self._driver.is_in_transaction()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._driver, name)


class ProxyView:
    """The genuine pool proxy, except one armed observation."""

    def __init__(self, proxy: Any, armed: dict[str, bool]) -> None:
        self._proxy = proxy
        self._armed = armed
        self._driver = DriverView(proxy.driver_connection, armed)

    @property
    def is_valid(self) -> bool:
        if self._armed.pop("invalid-proxy", False):
            return False
        return self._proxy.is_valid

    @property
    def driver_connection(self) -> Any:
        if self._armed.pop("changed-driver", False):
            return DriverView(self._proxy.driver_connection, {})
        return self._driver

    def __getattr__(self, name: str) -> Any:
        return getattr(self._proxy, name)


@pytest.mark.parametrize("name", OWNERSHIP_FAULTS)
async def test_guard_refuses_lost_ownership_and_cancellation(
    world: World, transport, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    rig = world.rig
    rig.provide(world.server_context)
    armed: dict[str, bool] = {}
    injected: list[str] = []
    effects: list[bool] = []
    nested: list[Any] = []
    hold = asyncio.Event()
    cancelling: list[int] = []
    spare = await world.engine.connect()
    spare_session = AsyncSession(bind=spare)
    restore: list[Callable[[], None]] = []
    task: asyncio.Task[Any] | None = None
    observer = TopTransaction(fake={3: object()} if name == "physical" else {})
    if name == "missing-physical":
        observer = TopTransaction(fake={2: None})
    try:
        spare_session_tx = await spare_session.begin()
        await spare_session.execute(text("SELECT 1"))
        spare_root = spare.get_transaction()
        monkeypatch.setattr(transport, "getattr", observer, raising=False)

        if name in PROXY_FAULTS:
            saved_raw = AsyncConnection.get_raw_connection
            views: list[ProxyView] = []

            async def get_raw_connection(self: AsyncConnection) -> Any:
                proxy = await saved_raw(self)
                if asyncio.current_task() is rig.guard_task and not views:
                    views.append(ProxyView(proxy, armed))
                    return views[0]
                return proxy

            monkeypatch.setattr(AsyncConnection, "get_raw_connection", get_raw_connection)

        def guard_record() -> ClockRecord:
            return rig.clock_records[0]

        saved_session_get = AsyncSession.get_transaction
        saved_conn_get = AsyncConnection.get_transaction
        saved_session_active = AsyncSessionTransaction.is_active
        saved_root_active = AsyncTransaction.is_active

        def session_get(self: AsyncSession) -> Any:
            value = saved_session_get(self)
            if (
                rig.clock_records
                and self is guard_record().session
                and armed.pop("session-root", False)
            ):
                return spare_session_tx
            return value

        def conn_get(self: AsyncConnection) -> Any:
            value = saved_conn_get(self)
            if (
                rig.clock_records
                and self.sync_connection is guard_record().conn.sync_connection
                and armed.pop("connection-root", False)
            ):
                return spare_root
            return value

        def session_active(self: AsyncSessionTransaction) -> bool:
            if (
                rig.clock_records
                and self is guard_record().session_tx
                and armed.pop("inactive-session", False)
            ):
                return False
            return saved_session_active.fget(self)

        def root_active(self: AsyncTransaction) -> bool:
            if (
                rig.clock_records
                and self is guard_record().root
                and armed.pop("inactive-root", False)
            ):
                return False
            return saved_root_active.fget(self)

        monkeypatch.setattr(AsyncSession, "get_transaction", session_get)
        monkeypatch.setattr(AsyncConnection, "get_transaction", conn_get)
        monkeypatch.setattr(AsyncSessionTransaction, "is_active", property(session_active))
        monkeypatch.setattr(AsyncTransaction, "is_active", property(root_active))

        async def inject(record: ClockRecord) -> None:
            session, conn = record.session, record.conn
            injected.append(name)
            if name == "session-rollback":
                await session.rollback()
                effects.append(not saved_session_active.fget(record.session_tx))
            elif name == "connection-rollback":
                await conn.rollback()
                effects.append(not saved_root_active.fget(record.root))
            elif name == "replace-root":
                await conn.rollback()
                await conn.begin()
                current = saved_conn_get(conn)
                effects.append(current is not None and current is not record.root)
            elif name == "nested-session":
                nested.append(await session.begin_nested())
                await session.scalar(text("SELECT 1"))
                effects.append(session.in_nested_transaction())
            elif name == "nested-connection":
                nested.append(await conn.begin_nested())
                effects.append(conn.in_nested_transaction())
            elif name == "invalidate":
                await conn.invalidate()
                effects.append(conn.invalidated)
            elif name == "terminate":
                proxy = await conn.get_raw_connection()
                proxy.driver_connection.terminate()
                effects.append(record.driver.is_closed())
            elif name == "closed-tls":
                assert rig.client is not None
                rig.client.close()
                effects.append(rig.client.fileno() == -1)
            elif name == "binding":
                session.bind = spare
                restore.append(lambda: setattr(session, "bind", conn))
                effects.append(session.bind is spare)
            elif name == "sync-binding":
                session.sync_session.bind = spare.sync_connection
                restore.append(lambda: setattr(session.sync_session, "bind", conn.sync_connection))
                effects.append(session.sync_session.bind is spare.sync_connection)
            elif name in (
                *PROXY_FAULTS,
                "session-root",
                "connection-root",
                "inactive-session",
                "inactive-root",
            ):
                armed[name] = True
                effects.append(True)
            elif name == "physical":
                effects.append(observer.calls == 2)
            elif name == "pending-cancel":
                current = asyncio.current_task()
                assert current is not None
                current.cancel()
                try:
                    await asyncio.sleep(0)
                except asyncio.CancelledError:
                    cancelling.append(current.cancelling())
                effects.append(bool(cancelling) and cancelling[0] > 0)
            elif name == "cancel-held":
                effects.append(True)
                await hold.wait()

        rig.on_clock = inject
        task, bound = start(transport, world)
        if name == "cancel-held":
            assert await reached(rig.reached_clock, task) is True
            task.cancel()
        result, error = await collect(task)
        owner = bound.result()
        for undo in restore:
            undo()
        restore.clear()

        if name == "pending-cancel":
            consume_calls = owner.consume_calls
            assert consume_calls == 0
        if name == "missing-physical":
            proof_selects = len(rig.proof_selects())
            assert proof_selects == 0
        first_attempts = rig.first_attempts
        assert first_attempts == 0
        assert owner.consume_calls == 0
        assert owner.consumptions == 0
        assert result is None
        if name in ("pending-cancel", "cancel-held"):
            assert type(error) is asyncio.CancelledError
            frames = traceback.extract_tb(error.__traceback__)
            if name == "pending-cancel":
                assert frames[-1].name == "_check"
                assert cancelling == [1]
        else:
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
        if name == "missing-physical":
            assert injected == []
            assert observer.calls == 2
            assert rig.lock_calls == []
        else:
            assert injected == [name]
            assert effects == [True]
            assert rig.clock_trace == ["locked", "clock"]
            assert rig.locked_rows == [world.claim]
            assert armed == {}
        if name == "physical":
            assert observer.calls == 3
        await settle_peers(rig)
        await assert_released(world)
    finally:
        hold.set()
        for undo in restore:
            undo()
        if task is not None and not task.done():
            task.cancel()
            await captured(lambda: task)
        for handle in nested:
            with suppress(Exception):
                if handle.is_active:
                    await handle.rollback()
        await spare_session.close()
        await spare.close()
        await rig.close()


# Single-use authorization and synchronous first send

HOLDERS = (
    "adjacent",
    "replay",
    "foreign",
    "used",
    "false",
    "truthy",
    "raises",
    "pre-secret",
    "concurrent",
    "concurrent-before-send",
    "concurrent-suffix",
)


def assert_consumption_adjacent_to_send(transport: Any) -> None:
    tree = ast.parse(textwrap.dedent(inspect.getsource(transport.exchange_guarded)))
    guards = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncWith)
        and any(
            isinstance(item.context_expr, ast.Call)
            and isinstance(item.context_expr.func, ast.Name)
            and item.context_expr.func.id == "guard"
            for item in node.items
        )
    ]
    assert len(guards) == 1
    body = guards[0].body

    def named(node: ast.AST, name: str) -> bool:
        return isinstance(node, ast.Name) and node.id == name and isinstance(node.ctx, ast.Load)

    def is_consume(node: ast.AST) -> bool:
        return isinstance(node, ast.Call) and named(node.func, "consume")

    def is_send(node: ast.AST) -> bool:
        return (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and named(node.func.value, "tls")
            and node.func.attr == "send"
        )

    nodes = [node for statement in body for node in ast.walk(statement)]
    assert sum(is_consume(node) for node in nodes) == 1
    assert sum(is_send(node) for node in nodes) == 1
    position = next(
        i for i, statement in enumerate(body) if any(is_consume(n) for n in ast.walk(statement))
    )
    assert position >= 1
    assert len(body) >= position + 3
    checking, consuming, marking, sending = body[position - 1 : position + 3]

    assert isinstance(checking, ast.Expr)
    check = checking.value
    assert isinstance(check, ast.Call)
    assert named(check.func, "_check")
    assert len(check.args) == 1
    assert named(check.args[0], "first_deadline")
    assert not check.keywords

    assert isinstance(consuming, ast.If)
    condition = consuming.test
    assert isinstance(condition, ast.Compare)
    assert isinstance(condition.left, ast.Call)
    assert is_consume(condition.left)
    assert not condition.left.args
    assert not condition.left.keywords
    assert len(condition.ops) == 1
    assert isinstance(condition.ops[0], ast.IsNot)
    assert len(condition.comparators) == 1
    expected = condition.comparators[0]
    assert isinstance(expected, ast.Constant)
    assert expected.value is True
    assert not consuming.orelse
    assert len(consuming.body) == 1
    refusal = consuming.body[0]
    assert isinstance(refusal, ast.Raise)
    assert refusal.cause is None
    assert isinstance(refusal.exc, ast.Call)
    assert named(refusal.exc.func, "ValueError")
    assert len(refusal.exc.args) == 1
    assert named(refusal.exc.args[0], "_INVALID")
    assert not refusal.exc.keywords

    assert isinstance(marking, ast.Assign)
    assert len(marking.targets) == 1
    marker = marking.targets[0]
    assert isinstance(marker, ast.Name)
    assert marker.id == "attempted"
    assert isinstance(marker.ctx, ast.Store)
    assert isinstance(marking.value, ast.Constant)
    assert marking.value.value is True

    assert isinstance(sending, ast.Assign)
    assert len(sending.targets) == 1
    target = sending.targets[0]
    assert isinstance(target, ast.Name)
    assert target.id == "count"
    assert isinstance(target.ctx, ast.Store)
    call = sending.value
    assert isinstance(call, ast.Call)
    assert is_send(call)
    assert len(call.args) == 1
    assert named(call.args[0], "first")
    assert not call.keywords


@pytest.mark.parametrize("name", HOLDERS)
async def test_consumption_is_single_use_and_adjacent_to_send(
    world: World, transport, name: str
) -> None:
    rig = world.rig
    loop = asyncio.get_running_loop()
    secret = canary()
    release = asyncio.Event()
    rig.provide(world.server_context, Reply(hold=release) if name == "concurrent" else None)
    drain_refused = asyncio.Event()
    if name == "replay":
        rig.provide(world.server_context)
    elif name.startswith("concurrent"):
        rig.provide(world.server_context, Reply(read_after=drain_refused))
    other_owner = asyncio.create_task(asyncio.Event().wait())
    tasks: list[asyncio.Task[Any]] = [other_owner]
    try:
        changes: dict[str, Any] = {}
        if name == "adjacent":

            def adjacent(owner: Owner) -> bool:
                acquired = owner.consume()
                if acquired:
                    loop.call_soon(owner.trace.append, "turn")
                return acquired

            changes["script"] = adjacent
        elif name == "foreign":
            changes["owner"] = other_owner
        elif name == "used":
            changes["used"] = True
        elif name == "false":
            changes["script"] = lambda owner: False
        elif name == "truthy":
            changes["script"] = lambda owner: 1
        elif name in ("raises", "pre-secret"):
            message = secret if name == "pre-secret" else "holder failed"

            def refuse(owner: Owner) -> bool:
                raise ScriptedFault(message)

            changes["script"] = refuse

        if name == "replay":
            outcomes: list[tuple[Any, BaseException | None]] = []
            bound: asyncio.Future[Owner] = loop.create_future()

            async def twice() -> None:
                owner = bind(world, owner=asyncio.current_task())
                bound.set_result(owner)
                outcomes.append(await captured(lambda: exchange(transport, world, owner)))
                outcomes.append(await captured(lambda: exchange(transport, world, owner)))

            task = asyncio.create_task(twice())
            rig.guard_task = task
            tasks.append(task)
            await collect(task)
            owner = bound.result()
            failures = await settle_peers(rig)
            first_attempts = rig.first_attempts
            assert first_attempts == 1
            assert owner.consumptions == 1
            assert owner.consume_calls == 2
            assert_success(*outcomes[0], (200, "application/json", False, ANSWER))
            assert outcomes[1][0] is None
            assert_public(outcomes[1][1], transport.WriteSuppressed, NOT_SENT)
            assert rig.connects == 2
            assert peer_at(rig, 1).application_bytes == 0
            assert failures == []
            return

        if name.startswith("concurrent"):
            paused = asyncio.Event()
            body = approved_body(8192) if name == "concurrent-suffix" else BODY

            async def pause_before_send(record: ClockRecord) -> None:
                rig.on_clock = None
                paused.set()
                await release.wait()

            async def pause_before_suffix() -> None:
                paused.set()
                await release.wait()

            if name == "concurrent-before-send":
                rig.on_clock = pause_before_send
            elif name == "concurrent-suffix":
                rig.on_finish_entry = pause_before_suffix

            first, bound = start(transport, world, body=body)
            tasks.append(first)
            checkpoint = rig.guard_ended if name == "concurrent" else paused
            assert await reached(checkpoint, first) is True
            owner = bound.result()
            owner_fd = rig.clients[0].fileno()
            if name == "concurrent-before-send":
                assert owner.consume_calls == 0
                assert rig.send_calls == 0
            elif name == "concurrent-suffix":
                assert rig.guard_ended.is_set()
                assert [len(part) for part in rig.accepted] == [4096]
                assert rig.response_entries == 0

            async def contender() -> Any:
                return await exchange(transport, world, owner)

            second = asyncio.create_task(contender())
            rig.guard_task = second
            tasks.append(second)
            second_result, second_error = await collect(second)
            assert second_result is None
            assert_public(second_error, transport.WriteSuppressed, NOT_SENT)
            owner_pending = not first.done()
            client_fds = [client.fileno() for client in rig.clients]
            receiver_fds = [peer.tls.fileno() for peer in rig.peers]
            reads_started = [peer.read_started for peer in rig.peers]
            if name == "concurrent-suffix":
                rig.now = rig.sample + 25.0
            release.set()
            try:
                result, error = await collect(first)
            finally:
                drain_refused.set()

            assert_success(result, error, (200, "application/json", False, ANSWER))
            failures = await settle_peers(rig)
            peer = rig.peers[0]
            frame = request_bytes("/tools", "127.0.0.1:9443", body=body)
            assert owner_pending is True
            assert owner_fd >= 0
            assert client_fds == [owner_fd, -1]
            assert len(receiver_fds) == 2
            assert all(fd >= 0 for fd in receiver_fds)
            assert len({owner_fd, *receiver_fds}) == 3
            assert reads_started[1] is False
            assert rig.first_attempts == 1
            assert owner.consumptions == 1
            assert owner.consume_calls == 2
            assert rig.connects == 2
            assert len(rig.clients) == 2
            assert rig.clients[0] is not rig.clients[1]
            assert all(client.fileno() == -1 for client in rig.clients)
            assert rig.probes == [(1, ssl.SSLWantReadError)] * 2
            assert rig.finish_entries == 1
            assert rig.response_entries == 1
            assert rig.send_tasks == [first] * rig.send_calls
            assert rig.send_fds == [owner_fd] * rig.send_calls
            assert rig.owned_at_send is True
            if name == "concurrent-suffix":
                assert rig.accepted == [frame[:4096], frame[4096:]]
                assert rig.guard_open_at_send == [True, False]
            else:
                assert rig.accepted == [frame]
                assert rig.guard_open_at_send == [True]
            assert peer.request == frame
            assert peer.request_complete.is_set()
            assert peer.records_sent == len(peer.reply.wire)
            assert peer.shutdown_started.is_set()
            assert peer.end is None
            assert bytes(rig.received) == b"".join(peer.reply.wire)
            assert rig.read_ends == [b""]
            refused = rig.peers[1]
            assert refused.handshake_done is True
            assert refused.read_started is True
            assert refused.application_bytes == 0
            assert refused.request == b""
            assert refused.records_sent == 0
            assert refused.end == "eof" or isinstance(
                refused.end, (ssl.SSLEOFError, BrokenPipeError, ConnectionResetError)
            )
            assert failures == []
            return

        result, error, owner = await run_once(transport, world, **changes)
        failures = await settle_peers(rig)
        trace = rig.trace
        if name == "adjacent":
            consume_index = trace.index("consume")
            assert trace[consume_index : consume_index + 2] == ["consume", "send"]
            assert trace.index("turn") > trace.index("send")
            assert rig.send_tasks == [owner.owner]
            assert rig.send_fds == [rig.client_fd]
            assert owner.consumptions == 1
            assert rig.first_attempts == 1
            assert_consumption_adjacent_to_send(transport)
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert failures == []
            return
        first_attempts = rig.first_attempts
        assert first_attempts == 0
        consumptions = owner.consumptions
        assert consumptions == 0
        assert owner.consume_calls == 1
        assert result is None
        assert type(error) is transport.WriteSuppressed
        assert error.__suppress_context__ is True
        assert error.args == ("write not sent",)
        assert_public(error, transport.WriteSuppressed, NOT_SENT, secret)
        assert "consume" not in trace
        assert peer_at(rig).application_bytes == 0
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
            await captured(lambda task=task: task)
        for peer in rig.peers:
            if peer.reply.hold is not None:
                peer.reply.hold.set()


# Ambiguous first attempts

FIRST_SEND_FAULTS: dict[str, Callable[[int], Any]] = {
    "want-read": lambda length: ssl.SSLWantReadError(),
    "want-write": lambda length: ssl.SSLWantWriteError(),
    "blocking": lambda length: BlockingIOError(),
    "reset": lambda length: ConnectionResetError(),
    "timeout": lambda length: TimeoutError(),
    "zero": lambda length: "zero",
    "over": lambda length: ("claim", lambda count: length + 1),
    "prefix-loss": lambda length: ("prefix-raise", 17, ConnectionResetError()),
}


@pytest.mark.parametrize("name", list(FIRST_SEND_FAULTS))
async def test_ambiguous_first_attempt_is_never_repeated(
    world: World, transport, name: str
) -> None:
    rig = world.rig
    frame = request_bytes("/tools", "127.0.0.1:9443")
    rig.provide(world.server_context)
    rig.send_script = lambda index, data: (
        FIRST_SEND_FAULTS[name](len(frame)) if index == 0 else None
    )

    result, error, owner = await run_once(transport, world)
    failures = await settle_peers(rig)

    first_attempts = rig.first_attempts
    send_calls = rig.send_calls
    if name == "zero":
        assert send_calls == 1
    if name in ("reset", "over"):
        assert type(error) is transport.WriteUnconfirmed
    assert first_attempts == 1
    assert send_calls == 1
    assert owner.consumptions == 1
    assert [call for call in rig.ready_calls if call[1]] == []
    assert rig.connects == 1
    assert rig.clients[0].fileno() == -1
    assert result is None
    assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED)
    if name not in ("zero", "over"):
        expected_fault = FIRST_SEND_FAULTS[name](len(frame))
        if name == "prefix-loss":
            expected_fault = expected_fault[2]
        assert type(error.__context__) is type(expected_fault)
    if name == "prefix-loss":
        assert rig.accepted == [frame[:17]]
        assert peer_at(rig).request == frame[:17]
    elif name == "over":
        assert rig.accepted == [frame]
    else:
        assert rig.accepted == []
        assert peer_at(rig).application_bytes == 0
    assert failures == []


# Request transmission under socket backpressure


def approved_body(size: int) -> bytes:
    payload = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {"name": "change", "arguments": ARGS},
        },
        separators=(",", ":"),
    ).encode()
    assert len(payload) <= size
    return payload.ljust(size, b" ")


def constrain_sender(tls: ssl.SSLSocket) -> None:
    tls.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 106496)


@pytest.mark.parametrize("name", ["64KiB", "256KiB", "1MiB", "both-limits"])
async def test_large_request_on_one_connection(
    world: World, transport: Any, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    rig = world.rig
    size = {"64KiB": 65536, "256KiB": 262144}.get(name, MAX_RESPONSE_BYTES)
    body = approved_body(size)
    token = TOKEN
    if name == "both-limits":
        sample = request_bytes("/tools", "127.0.0.1:9443", token="a", body=body)
        token = "a" * (1 + MAX_RESPONSE_BYTES - (len(sample) - len(body)))
    expected = request_bytes("/tools", "127.0.0.1:9443", token=token, body=body)
    if name == "both-limits":
        assert len(expected) == 2 * MAX_RESPONSE_BYTES
    else:
        monkeypatch.setattr(ssl.SSLSocket, "send", rig.originals["send"])
    rig.on_handshake = constrain_sender
    rig.provide(world.server_context, Reply(target=len(expected)))
    before = await committed(world)

    result, error, owner = await run_once(transport, world, token=token, body=body)
    failures = await settle_peers(rig)
    peer = rig.peers[0]

    assert rig.send_script is None
    assert rig.handshakes == 1
    assert rig.connects == 1
    assert rig.lock_calls == [(world.claim.tenant_id, world.claim.run_id, world.claim.id)]
    assert owner.consume_calls == 1
    assert owner.consumptions == 1
    assert error is None, (type(error.__context__) if error else None, peer.application_bytes)
    assert_success(result, error, (200, "application/json", False, ANSWER))
    assert peer.application_bytes == len(expected)
    assert peer.request == expected
    assert peer.request_complete.is_set()
    assert rig.finish_entries == 1
    assert rig.response_entries == 1
    assert rig.trace.index("guard_end") < rig.trace.index("continuation")
    if name == "both-limits":
        assert rig.first_attempts == 1
        assert len(rig.supplied[0]) == 4096
        assert rig.accepted == [expected[:4096], expected[4096:]]
        assert rig.owned_at_send is True
        assert rig.guard_open_at_send == [True] + [False] * (rig.send_calls - 1)
        assert rig.send_fds == [rig.client_fd] * rig.send_calls
        assert rig.send_tasks == [owner.owner] * rig.send_calls
        assert (True, True) in rig.ready_calls
        assert len(rig.supplied) >= 3
        suffix = rig.supplied[1]
        assert bytes(suffix) == expected[4096:]
        assert all(data is suffix for data in rig.supplied[1:])
    else:
        assert ssl.SSLSocket.send is rig.originals["send"]
        if name != "64KiB":
            assert (True, True) in rig.ready_calls
    assert rig.clients[0].fileno() == -1
    assert await committed(world) == before
    assert failures == []
    await assert_released(world)


async def test_first_count_cannot_exceed_supplied_prefix(world: World, transport: Any) -> None:
    rig = world.rig
    body = approved_body(8192)
    frame = request_bytes("/tools", "127.0.0.1:9443", body=body)
    rig.provide(world.server_context, Reply(target=4096))

    def overstate(index: int, data: Any) -> Any:
        if index == 0:
            return ("claim", lambda count: count + 1)
        return ScriptedFault("unexpected continuation")

    rig.send_script = overstate
    result, error, owner = await run_once(transport, world, body=body)
    failures = await settle_peers(rig)

    assert len(rig.supplied[0]) == 4096
    assert rig.send_calls == 1
    assert rig.accepted == [frame[:4096]]
    assert rig.first_attempts == 1
    assert owner.consumptions == 1
    assert rig.response_entries == 0
    assert result is None
    assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED)
    assert type(error.__context__) is ValueError
    assert failures == []
    await assert_released(world)


# Continuation offsets, retained buffers and readiness callbacks

CONTINUATIONS = (
    "suffix",
    "continuation-zero",
    "continuation-over",
    "retry-buffer",
    "read-direction",
    "write-direction",
    "ready-cancel-read",
    "ready-cancel-write",
    "ready-double",
)


class RegisteringLoop:
    """The genuine loop, except readiness registrations are recorded and held."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.registered = asyncio.Event()
        self.callbacks: list[Callable[[], None]] = []
        self.additions: list[tuple[str, int]] = []
        self.removals: list[tuple[str, int]] = []
        self.callback_errors: list[BaseException] = []

    def add_reader(self, fd: int, callback: Callable[[], None]) -> None:
        self.additions.append(("read", fd))
        self.callbacks.append(callback)
        self.registered.set()

    def add_writer(self, fd: int, callback: Callable[[], None]) -> None:
        self.additions.append(("write", fd))
        self.callbacks.append(callback)
        self.registered.set()

    def remove_reader(self, fd: int) -> bool:
        self.removals.append(("read", fd))
        return True

    def remove_writer(self, fd: int) -> bool:
        self.removals.append(("write", fd))
        return True

    def invoke(self) -> None:
        for callback in self.callbacks:
            try:
                callback()
            except Exception as error:
                self.callback_errors.append(error)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.loop, name)


@pytest.mark.parametrize("name", CONTINUATIONS)
async def test_partial_acceptance_continues_only_the_unsent_suffix(
    world: World, transport, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    rig = world.rig
    frame = request_bytes("/tools", "127.0.0.1:9443")
    expected_frame = frame

    if name.startswith("ready-"):
        facade = RegisteringLoop(asyncio.get_running_loop())
        monkeypatch.setattr(
            transport, "asyncio", Forwarding(asyncio, get_running_loop=lambda: facade)
        )
        stand_in, other_end = socket.socketpair()
        fd = stand_in.fileno()
        write = name == "ready-cancel-write"
        try:
            waiter = asyncio.create_task(rig.originals["_ready"](stand_in, write=write))
            assert await reached(facade.registered, waiter) is True
            if name == "ready-double":
                facade.callbacks[0]()
                facade.invoke()
                result, error = await collect(waiter)
                callback_errors = facade.callback_errors
                assert callback_errors == []
                assert (result, error) == (None, None)
                assert facade.removals == [("read", fd)]
                return
            waiter.cancel()
            result, error = await collect(waiter)
            removals = facade.removals
            if write:
                assert removals == [("write", fd)]
            else:
                assert removals == [("read", fd)]
            assert type(error) is asyncio.CancelledError
            assert facade.additions == removals
            return
        finally:
            stand_in.close()
            other_end.close()

    rig.provide(world.server_context, Reply(target=len(frame)))
    directions: list[str] = []
    scripts: dict[str, list[Any]] = {
        "suffix": [
            ("prefix", 17),
            ("prefix", 13),
            ssl.SSLWantReadError(),
            ssl.SSLWantWriteError(),
            None,
        ],
        "continuation-zero": [("prefix", 17), "zero", ScriptedFault("further send")],
        "continuation-over": [("prefix", 17), ("claim", lambda count: count + 1)],
        "retry-buffer": [("prefix", 17), ssl.SSLWantWriteError(), None],
        "read-direction": [("prefix", 17), ssl.SSLWantReadError(), None],
        "write-direction": [("prefix", 17), ssl.SSLWantWriteError(), None],
    }
    script = scripts[name]

    def send_script(index: int, data: Any) -> Any:
        return script[index] if index < len(script) else ScriptedFault("unexpected send")

    rig.send_script = send_script

    def beyond_dispatch(count: int) -> None:
        if len(rig.accepted) == 1:
            rig.now = rig.sample + 25.0

    rig.on_accept = beyond_dispatch

    async def explicit(write: bool) -> bool:
        directions.append("write" if write else "read")
        released = asyncio.Event()
        asyncio.get_running_loop().call_soon(released.set)
        await released.wait()
        return True

    if name in ("suffix", "read-direction", "write-direction"):
        rig.on_continuation_ready = explicit

    result, error, owner = await run_once(transport, world)
    failures = await settle_peers(rig)
    accepted = rig.accepted
    supplied = [len(frame) - len(data) for data in rig.supplied]

    if name == "suffix":
        assert b"".join(accepted) == expected_frame, error
        expected_supplied = [0, 17, 30, 30, 30]
        assert supplied == expected_supplied
        assert rig.supplied[2] is rig.supplied[3] is rig.supplied[4]
        assert [bytes(data) for data in rig.supplied[1:]] == [frame[17:]] + [frame[30:]] * 3
        assert directions == ["read", "write"]
        assert len(accepted[0]) == 17 and len(accepted[1]) == 13
        assert peer_at(rig).request == frame
        assert_success(result, error, (200, "application/json", False, ANSWER))
    elif name == "continuation-zero":
        send_calls = rig.send_calls
        assert send_calls == 2
        assert accepted == [frame[:17]]
        assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED)
    elif name == "continuation-over":
        assert rig.send_calls == 2
        assert type(error) is transport.WriteUnconfirmed
        assert accepted == [frame[:17], frame[17:]]
        assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED)
    elif name == "retry-buffer":
        original_view = rig.supplied[1]
        retry_view = rig.supplied[2]
        assert retry_view is original_view
        assert supplied == [0, 17, 17]
        assert_success(result, error, (200, "application/json", False, ANSWER))
    else:
        if name == "read-direction":
            assert directions == ["read"]
        else:
            assert directions == ["write"]
        assert supplied == [0, 17, 17]
        assert_success(result, error, (200, "application/json", False, ANSWER))
    assert rig.connects == 1
    assert owner.consumptions == 1
    assert rig.first_attempts == 1
    assert failures == []


# Abandonment acquires the proof lock first


@pytest.mark.parametrize("name", ["commit", "rollback"])
async def test_real_sweep_blocks_the_guard_until_abandonment_commits(
    world: World, transport, name: str
) -> None:
    rig = world.rig
    rig.provide(world.server_context)
    loop = asyncio.get_running_loop()
    rollback = name == "rollback"
    sweep_trace: list[str] = []
    malformed: list[object] = []
    sweep_pid: asyncio.Future[int] = loop.create_future()
    sweep_locked = asyncio.Event()
    release_sweep = asyncio.Event()
    release_guard = asyncio.Event()

    async def sweep_clock(session: AsyncSession) -> datetime:
        if session.in_transaction():
            sweep_trace.append("candidate")
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            if sweep_pid.done():
                malformed.append(pid)
            else:
                sweep_pid.set_result(pid)
            sweep_locked.set()
            await release_sweep.wait()
            if rollback:
                raise RuntimeError("rollback candidate")
        else:
            sweep_trace.append("discovery")
        return at(33)

    async def guard_clock(record: ClockRecord) -> None:
        if not release_sweep.is_set():
            await release_guard.wait()

    rig.on_clock = guard_clock
    sweep = asyncio.create_task(proofs.sweep(world.case.factory, clock=sweep_clock))
    sender: asyncio.Task[Any] | None = None
    passed: asyncio.Future[Any] | None = None
    try:
        assert await reached(sweep_locked, sweep) is True
        sender, bound = start(transport, world)
        guard_pid = await pid_of(rig.guard_pid, sender)
        assert guard_pid is not None
        assert guard_pid != sweep_pid.result()
        passed = event_future(rig.passed_select)
        blocked = await blocked_on(
            world, blocker=sweep_pid.result(), waiter=guard_pid, signals=(passed, sender)
        )
        assert blocked is True
        assert not sender.done()
        assert rig.first_attempts == 0
        assert bound.result().consumptions == 0
        (statement,) = rig.proof_selects()
        assert statement.normal.endswith(" for share")

        release_sweep.set()
        sweep_result, sweep_error = await collect(sweep)
        result, error = await collect(sender)
        failures = await settle_peers(rig)
        owner = bound.result()
        assert malformed == []
        if rollback:
            assert type(sweep_error) is RuntimeError
            assert sweep_error.args == ("rollback candidate",)
            assert sweep_trace == ["discovery", "candidate"]
            assert await committed(world) == world.claim
            assert rig.locked_rows == [world.claim]
            assert rig.clock_calls == 1
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert owner.consumptions == 1
            assert peer_at(rig).request == request_bytes("/tools", "127.0.0.1:9443")
            assert failures == []
        else:
            assert (sweep_result, sweep_error) == (0, None)
            assert sweep_trace == ["discovery", "candidate", "discovery"]
            assert result is None
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
            assert rig.clock_calls == 0
            after = (await world.case.rows())[world.claim.id]
            assert after.status == "unconfirmed"
            assert after.unconfirmed_at == at(33)
            assert after.receipt is not None and after.receipt.reason == "abandoned"
            assert rig.first_attempts == 0
            assert owner.consumptions == 0
        await assert_released(world)
    finally:
        release_sweep.set()
        release_guard.set()
        if passed is not None:
            passed.cancel()
        for task in (sweep, sender):
            if task is not None and not task.done():
                await captured(lambda task=task: asyncio.wait_for(task, WATCHDOG))


# The guarded first attempt acquires the proof lock first


@pytest.mark.parametrize("name", ["partial", "full"])
async def test_real_sweep_cannot_pass_the_guarded_first_attempt(
    world: World, transport, name: str
) -> None:
    rig = world.rig
    loop = asyncio.get_running_loop()
    reply_hold = asyncio.Event()
    rig.provide(world.server_context, Reply(hold=reply_hold))
    release_guard_clock = asyncio.Event()
    release_io = asyncio.Event()
    io_entered = asyncio.Event()
    snapshots: list[bool] = []
    candidate_pid: asyncio.Future[int] = loop.create_future()
    candidate_passed = asyncio.Event()
    io_entry = "continuation" if name == "partial" else "response"
    sweep: asyncio.Task[int] | None = None
    signals: list[asyncio.Future[Any]] = []

    async def pause(record: ClockRecord) -> None:
        await release_guard_clock.wait()

    async def hold_io() -> None:
        snapshots.append(rig.guard_ended.is_set())
        io_entered.set()
        await release_io.wait()

    def candidate(statement: Statement, after: bool) -> None:
        normal = statement.normal
        if (
            sweep is not None
            and statement.task is sweep
            and " from write_proofs" in normal
            and normal.endswith(" for update")
        ):
            if after:
                candidate_passed.set()
            elif not candidate_pid.done():
                candidate_pid.set_result(statement.pid)

    rig.on_clock = pause
    rig.statement_hooks.append(candidate)
    body = approved_body(8192) if name == "partial" else BODY
    if name == "partial":
        rig.on_finish_entry = hold_io
    else:
        rig.on_response_entry = hold_io
    sender, bound = start(transport, world, body=body)
    try:
        assert await reached(rig.reached_clock, sender) is True
        guard_pid = rig.clock_records[0].pid
        assert rig.locked_rows == [world.claim]
        assert rig.now < rig.dispatch_deadline

        sweep = asyncio.create_task(proofs.sweep(world.case.factory, clock=fixed_clock(at(33))))
        sweep_pid = await pid_of(candidate_pid, sweep)
        assert sweep_pid is not None
        assert sweep_pid != guard_pid
        signals = [event_future(candidate_passed), sweep]
        blocked = await blocked_on(
            world, blocker=guard_pid, waiter=sweep_pid, signals=tuple(signals)
        )
        assert blocked is True
        assert rig.first_attempts == 0
        assert not sweep.done()

        rig.db_instant = at(4)
        release_guard_clock.set()
        assert await reached(io_entered, sender) is True
        released_before_io = snapshots[0]
        assert released_before_io is True
        assert rig.owned_at_send is True
        trace = rig.trace
        assert trace.index("consume") < trace.index("send")
        assert trace.index("send") < trace.index("accepted")
        assert trace.index("accepted") < trace.index("guard_end")

        sweep_result, sweep_error = await collect(sweep)
        assert (sweep_result, sweep_error) == (0, None)
        async with world.case.factory() as fresh:
            observed = await fresh.scalar(
                text("SELECT status FROM write_proofs WHERE id=:id"), {"id": world.claim.id}
            )
        assert observed == "unconfirmed"
        trace.append("sweep_observed")

        release_io.set()
        peer = rig.peers[0]
        assert await reached(peer.request_complete, sender) is True
        trace.append("reply_released")
        reply_hold.set()
        result, error = await collect(sender)
        failures = await settle_peers(rig)

        if name == "partial":
            assert len(rig.accepted[0]) == 4096
            assert rig.send_calls == 2
            assert rig.guard_open_at_send == [True, False]
            assert rig.send_script is None
        assert trace.index("consume") < trace.index("send")
        assert trace.index("send") < trace.index("accepted")
        assert trace.index("accepted") < trace.index("guard_end")
        assert trace.index("guard_end") < trace.index(io_entry)
        assert trace.index("sweep_observed") < trace.index("reply_released")
        assert_success(result, error, (200, "application/json", False, ANSWER))
        assert bound.result().consumptions == 1
        assert peer.request == request_bytes("/tools", "127.0.0.1:9443", body=body)
        after = await committed(world)
        assert after.status == "unconfirmed"
        assert after.unconfirmed_at == at(33)
        assert after.receipt is not None and after.receipt.reason == "abandoned"
        assert failures == []
        await assert_released(world)
    finally:
        release_io.set()
        release_guard_clock.set()
        reply_hold.set()
        for signal in signals:
            if isinstance(signal, asyncio.Future) and signal is not sweep:
                signal.cancel()
        for task in (sender, sweep):
            if task is not None and not task.done():
                await captured(lambda task=task: asyncio.wait_for(task, WATCHDOG))


# HTTP framing, fragmented input and incomplete responses


class ScriptedTLS:
    """A synchronous receive over independent fragments, then one scripted end."""

    def __init__(
        self,
        fragments: tuple[bytes, ...],
        *,
        end: str | BaseException = "eof",
        eof_limit: int = 1,
    ) -> None:
        self.fragments = list(fragments)
        self.end = end
        self.eof_limit = eof_limit
        self.requested: list[int] = []
        self.eof_reads = 0
        self.read_past_bound = False

    def recv(self, n: int) -> bytes:
        self.requested.append(n)
        if self.fragments:
            part = self.fragments[0]
            taken, rest = part[:n], part[n:]
            if rest:
                self.fragments[0] = rest
            else:
                self.fragments.pop(0)
            return taken
        if self.end == "unexpected":
            self.read_past_bound = True
            raise UnexpectedRead
        if isinstance(self.end, BaseException):
            raise self.end
        self.eof_reads += 1
        if self.eof_reads > self.eof_limit:
            raise UnexpectedRead
        return b""

    def fileno(self) -> int:
        return -1


def wire(*headers: bytes, status: bytes = b"HTTP/1.1 200 OK", body: bytes = b"{}") -> bytes:
    return status + b"\r\n" + b"".join(header + b"\r\n" for header in headers) + b"\r\n" + body


CL2 = b"Content-Length: 2"
TE = b"Transfer-Encoding: chunked"
CHUNKS = b"2\r\n{}\r\n0\r\n\r\n"

MALFORMED: dict[str, tuple[bytes, ...]] = {
    "empty-response": (b"",),
    "status-eof": (b"HTTP/1.1 20",),
    "http-one-zero": (wire(CL2, status=b"HTTP/1.0 200 OK"),),
    "http-two": (wire(CL2, status=b"HTTP/2 200 OK"),),
    "invalid-version": (wire(CL2, status=b"HTTP/1.x 200 OK"),),
    "missing-status": (wire(CL2, status=b"HTTP/1.1  OK"),),
    "short-status": (wire(CL2, status=b"HTTP/1.1 20 OK"),),
    "long-status": (wire(CL2, status=b"HTTP/1.1 2000 OK"),),
    "nondecimal-status": (wire(CL2, status=b"HTTP/1.1 2a0 OK"),),
    "status-below-range": (wire(CL2, status=b"HTTP/1.1 099 OK"),),
    "status-above-range": (wire(CL2, status=b"HTTP/1.1 600 OK"),),
    "leading-status-space": (wire(CL2, status=b" HTTP/1.1 200 OK"),),
    "bare-lf": (b"HTTP/1.1 200 OK\nContent-Length: 2\r\n\r\n{}",),
    "bare-status-cr": (b"HTTP/1.1 200 OK\rContent-Length: 2\r\n\r\n{}",),
    "reason-control": (wire(CL2, status=b"HTTP/1.1 200 O\x01K"),),
    "status-info": (wire(CL2, status=b"HTTP/1.1 100 Continue"),),
    "switching-protocols": (wire(CL2, status=b"HTTP/1.1 101 Switching Protocols"),),
    "early-hints": (wire(CL2, status=b"HTTP/1.1 103 Early Hints"),),
    "status-space": (wire(CL2, status=b"HTTP/1.1 200"),),
    "missing-header-colon": (wire(b"X-Test value", CL2),),
    "empty-header-name": (wire(b": value", CL2),),
    "space-before-colon": (wire(b"X-Test : value", CL2),),
    "bad-field": (wire(b"Bad Name: value", CL2),),
    "invalid-header-token": (wire(b"X(Test): value", CL2),),
    "folded-header": (wire(b"X-Test: a", b" b", CL2),),
    "header-bare-lf": (wire(b"X-Test: a\nY: b", CL2),),
    "header-bare-cr": (wire(b"X-Test: a\rb", CL2),),
    "bad-value": (wire(b"X-Test: a\x00b", CL2),),
    "header-delete": (wire(b"X-Test: a\x7fb", CL2),),
    "header-control": (wire(b"X-Test: a\x01b", CL2),),
    "unterminated-headers": (b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n",),
    "no-length": (wire(body=b""),),
    "empty-length": (wire(b"Content-Length: "),),
    "length-sign": (wire(b"Content-Length: +2"),),
    "fractional-length": (wire(b"Content-Length: 2.0"),),
    "hexadecimal-length": (wire(b"Content-Length: 0x2"),),
    "space-in-length": (wire(b"Content-Length: 1 2", body=b"x" * 12),),
    "length-list": (wire(b"Content-Length: 2, 2"),),
    "duplicate": (wire(CL2, CL2),),
    "conflicting-lengths": (wire(CL2, b"Content-Length: 3"),),
    "length-overflow": (wire(b"Content-Length: 99999999999999999999", body=b""),),
    "short-body": (wire(CL2, body=b"{"),),
    "long-body": (wire(b"Content-Length: 1"),),
    "length-transfer": (wire(CL2, TE, body=CHUNKS),),
    "transfer-length": (wire(TE, CL2, body=CHUNKS),),
    "duplicate-transfer": (wire(TE, TE, body=CHUNKS),),
    "repeated-chunked": (wire(b"Transfer-Encoding: chunked, chunked", body=CHUNKS),),
    "transfer": (wire(b"Transfer-Encoding: gzip", body=CHUNKS),),
    "transfer-list": (wire(b"Transfer-Encoding: gzip, chunked", body=CHUNKS),),
    "transfer-parameter": (wire(b"Transfer-Encoding: chunked;q=1", body=CHUNKS),),
    "empty-transfer": (wire(b"Transfer-Encoding: ", body=CHUNKS),),
    "encoding": (wire(CL2, b"Content-Encoding: gzip"),),
    "duplicate-encoding": (
        wire(CL2, b"Content-Encoding: identity", b"Content-Encoding: identity"),
    ),
    "upgrade": (wire(CL2, b"Upgrade: websocket"),),
    "connection-upgrade": (wire(CL2, b"Connection: upgrade"),),
    "conflicting-connection": (wire(CL2, b"Connection: close, keep-alive"),),
    "duplicate-connection": (wire(CL2, b"Connection: close", b"Connection: close"),),
    "trailer": (wire(CL2, b"Trailer: X-End"),),
    "connection": (wire(CL2, b"Connection: keep-alive"),),
    "duplicate-media": (
        wire(CL2, b"Content-Type: application/json", b"Content-Type: application/json"),
    ),
    "conflicting-media": (
        wire(CL2, b"Content-Type: application/json", b"Content-Type: text/plain"),
    ),
    "media-list": (wire(CL2, b"Content-Type: application/json, text/plain"),),
    "media-base": (wire(CL2, b"Content-Type: text"),),
    "empty-subtype": (wire(CL2, b"Content-Type: text/"),),
    "invalid-media-token": (wire(CL2, b"Content-Type: te(xt/plain"),),
    "unfinished-media-quote": (wire(CL2, b'Content-Type: text/plain; a="b'),),
    "empty-parameter-name": (wire(CL2, b"Content-Type: text/plain; =1"),),
    "invalid-parameter-value": (wire(CL2, b"Content-Type: text/plain; a=@"),),
    "media-duplicate": (wire(CL2, b"Content-Type: text/plain; A=1; a=2"),),
    "media-tail": (wire(CL2, b"Content-Type: text/plain; bad"),),
    "empty-chunk-size": (wire(TE, body=b"\r\n{}\r\n0\r\n\r\n"),),
    "nonhex-chunk-size": (wire(TE, body=b"zz\r\n{}\r\n0\r\n\r\n"),),
    "chunk-sign": (wire(TE, body=b"+2\r\n{}\r\n0\r\n\r\n"),),
    "chunk-whitespace": (wire(TE, body=b" 2\r\n{}\r\n0\r\n\r\n"),),
    "chunk-extension": (wire(TE, body=b"2;x=1\r\n{}\r\n0\r\n\r\n"),),
    "chunk-17": (wire(TE, body=b"0" * 16 + b"2\r\n{}\r\n0\r\n\r\n"),),
    "oversized-chunk": (wire(TE, body=f"{MAX_RESPONSE_BYTES + 1:x}\r\n".encode()),),
    "truncated-chunk": (wire(TE, body=b"2\r\n{"),),
    "missing-chunk-delimiter": (wire(TE, body=b"2\r\n{}0\r\n\r\n"),),
    "missing-terminal-chunk": (wire(TE, body=b"2\r\n{}\r\n"),),
    "terminal-short": (wire(TE, body=b"2\r\n{}\r\n0\r\n"),),
    "chunk-trailer": (wire(TE, body=b"2\r\n{}\r\n0\r\nX: y\r\n\r\n"),),
    "chunk-surplus": (wire(TE, body=CHUNKS + b"x"),),
    "chunk-delimiter": (wire(TE, body=b"2\r\n{}XX0\r\n\r\n"),),
    "bodyless-length": (wire(b"Content-Length: 1", status=b"HTTP/1.1 204 No Content", body=b""),),
    "bodyless-conflict": (
        wire(b"Content-Length: 0", TE, status=b"HTTP/1.1 204 No Content", body=b"0\r\n\r\n"),
    ),
    "bodyless-entity": (wire(status=b"HTTP/1.1 204 No Content", body=b"x"),),
    "bodyless-transfer": (wire(TE, status=b"HTTP/1.1 304 Not Modified", body=b""),),
    "multiple-responses": (BASE_WIRE + BASE_WIRE,),
    "buffer-surplus": (BASE_WIRE + b"x",),
    "chunk-ragged-end": (wire(TE, body=b"2\r\n{"),),
}
POSITIVE: dict[str, tuple[tuple[bytes, ...], tuple[int, str, bool, bytes]]] = {
    "ok-length-zero": ((wire(b"Content-Length: 0", body=b""),), (200, "", False, b"")),
    "ok-whitespace": ((wire(b"cOnTeNt-LeNgTh: \t 2 \t"),), (200, "", False, b"{}")),
    "ok-empty-reason": ((wire(CL2, status=b"HTTP/1.1 200 "),), (200, "", False, b"{}")),
    "ok-media": (
        (wire(CL2, b'Content-Type: Text/Plain ; a=b;c="x\\"y"'),),
        (200, "text/plain", False, b"{}"),
    ),
    "ok-unknown": ((wire(CL2, b"X-Unknown: value"),), (200, "", False, b"{}")),
    "ok-session-empty": ((wire(CL2, b"Mcp-Session-Id:"),), (200, "", True, b"{}")),
    "ok-session-duplicate": (
        (wire(CL2, b"Mcp-Session-Id: a", b"MCP-SESSION-ID: b"),),
        (200, "", True, b"{}"),
    ),
    "ok-session-value": ((wire(CL2, b"mcp-session-id: abc"),), (200, "", True, b"{}")),
    "ok-chunks": (
        (wire(TE, body=b"2\r\n{}\r\nA\r\n0123456789\r\n000a\r\nabcdefghij\r\n0\r\n\r\n"),),
        (200, "", False, b"{}0123456789abcdefghij"),
    ),
    "ok-chunk-16": (
        (wire(TE, body=b"0" * 15 + b"2\r\n{}\r\n0\r\n\r\n"),),
        (200, "", False, b"{}"),
    ),
    "ok-204-absent": ((wire(status=b"HTTP/1.1 204 No Content", body=b""),), (204, "", False, b"")),
    "ok-204-zero": (
        (wire(b"Content-Length: 0", status=b"HTTP/1.1 204 No Content", body=b""),),
        (204, "", False, b""),
    ),
    "ok-304-absent": (
        (wire(status=b"HTTP/1.1 304 Not Modified", body=b""),),
        (304, "", False, b""),
    ),
    "ok-304-zero": (
        (wire(b"Content-Length: 0", status=b"HTTP/1.1 304 Not Modified", body=b""),),
        (304, "", False, b""),
    ),
    "ok-connection-close": ((wire(CL2, b"Connection: CLOSE"),), (200, "", False, b"{}")),
    "ok-identity": ((wire(CL2, b"Content-Encoding: IdEnTiTy"),), (200, "", False, b"{}")),
    "ok-one-byte": (
        tuple(bytes([byte]) for byte in BASE_WIRE),
        (200, "", False, b"{}"),
    ),
    "ok-boundaries": (
        (
            b"HTTP/1.1 2",
            b"00 OK\r\nTransfer-Enc",
            b"oding: chunked\r\n\r\n",
            b"2\r",
            b"\n{",
            b"}\r\n0",
            b"\r\n",
            b"\r\n",
        ),
        (200, "", False, b"{}"),
    ),
}
TLS_MALFORMED = (
    "tls-status-info",
    "tls-bad-field",
    "tls-duplicate",
    "tls-length-transfer",
    "tls-encoding",
    "tls-media-duplicate",
    "tls-chunk-delimiter",
    "tls-bodyless-length",
    "tls-short-body",
    "surplus-later-record",
    "ragged",
)
SPLIT_OVER_TLS = (
    b"HTTP/1.1 2",
    b"00 OK\r\nContent-Type: application/json\r\nTransfer-Enc",
    b"oding: chunked\r\n\r\n",
    b"2\r",
    b"\n{",
    b"}\r\n0",
    b"\r\n\r\n",
)


async def tls_exchange(
    database: tuple[Case, AsyncEngine],
    transport: Any,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    reply: Callable[[World], Reply],
    gate: bool = False,
) -> tuple[World, Any, BaseException | None, Owner, list[BaseException]]:
    world = await make_world(*database, transport, monkeypatch, tmp_path)
    try:
        rig = world.rig
        rig.provide(world.server_context, reply(world))
        if gate:

            async def until_shutdown() -> None:
                peer = rig.peers[0]
                assert await reached(peer.shutdown_started, *rig.peer_tasks) is True

            rig.on_response_entry = until_shutdown
        result, error, owner = await run_once(transport, world)
        failures = await settle_peers(rig)
        return world, result, error, owner, failures
    finally:
        await world.rig.close()


@pytest.mark.parametrize(
    "name", [*MALFORMED, "embedded-cr", *POSITIVE, *TLS_MALFORMED, "tls-split"]
)
async def test_incomplete_or_conflicting_http_is_unconfirmed(
    database, transport, monkeypatch, tmp_path, name: str
) -> None:
    if database is not None:
        if name == "tls-split":
            wire_records: tuple[bytes, ...] = SPLIT_OVER_TLS
        elif name in ("surplus-later-record", "ragged"):
            wire_records = (BASE_WIRE, b"x") if name == "surplus-later-record" else (BASE_WIRE,)
        else:
            wire_records = MALFORMED[name.removeprefix("tls-")]
        world, result, error, owner, failures = await tls_exchange(
            database,
            transport,
            monkeypatch,
            tmp_path,
            lambda world: Reply(wire=wire_records, close="ragged" if name == "ragged" else "clean"),
            gate=name == "surplus-later-record",
        )
        peer = world.rig.peers[0]
        if name in ("tls-split", "ragged"):
            media = "application/json" if name == "tls-split" else ""
            assert_success(result, error, (200, media, False, b"{}"))
            assert peer.records_sent == len(wire_records)
            if name == "ragged":  # Google's front end closes this way after every answer.
                assert world.rig.read_ends == [ssl.SSLEOFError]
        else:
            assert type(error) is transport.WriteUnconfirmed, (result, world.rig.read_ends)
            assert result is None
            assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED)
            assert peer.records_sent == len(wire_records)
            assert peer.shutdown_started.is_set()
            assert bytes(world.rig.received) == b"".join(wire_records)
            assert type(error.__context__) is ValueError
            if name == "tls-short-body":
                assert world.rig.read_ends == [b""]
            elif name == "surplus-later-record":
                assert world.rig.read_ends == []
        assert world.rig.response_entries == 1
        assert owner.consumptions == 1
        assert world.rig.first_attempts == 1
        assert peer.request == request_bytes("/tools", "127.0.0.1:9443")
        assert failures == []
        return

    deadline = asyncio.get_running_loop().time() + 20.0
    if name == "embedded-cr":
        reader = transport._Reader(ScriptedTLS((b"a\rb\r\n",)), deadline)
        result, error = await captured(lambda: reader.line(32))
        assert type(error) is ValueError
        assert error.args == (INVALID,)
        assert result is None
        return

    if name in POSITIVE:
        fragments, expected = POSITIVE[name]
        scripted = ScriptedTLS(fragments)
        result, error = await captured(lambda: transport._response(scripted, deadline))
        assert result == expected
        assert error is None
        assert scripted.fragments == []
        assert scripted.eof_reads == 1
        return

    fragments = MALFORMED[name]
    end: str | BaseException = "eof"
    if name == "chunk-ragged-end":
        end = ssl.SSLEOFError()
    elif name == "oversized-chunk":
        end = "unexpected"
    scripted = ScriptedTLS(fragments, end=end, eof_limit=2 if name == "short-body" else 1)
    result, error = await captured(lambda: transport._response(scripted, deadline))
    if name == "short-body":
        eof_reads = scripted.eof_reads
        assert eof_reads == 1
    if name == "chunk-ragged-end":
        assert type(error) is ssl.SSLEOFError
    else:
        assert type(error) is ValueError
        assert error.args == (INVALID,)
    assert result is None
    assert scripted.read_past_bound is False


# Response header and entity limits

CAP = MAX_RESPONSE_BYTES


def header_cap(extra: int) -> tuple[bytes, ...]:
    status = b"HTTP/1.1 200 OK\r\n"
    length = b"Content-Length: 0\r\n"
    fixed = len(status) + len(length) + len(b"X-Pad: ") + len(b"\r\n") + len(b"\r\n")
    fill = b"a" * (CAP - fixed + extra)
    return (status + length + b"X-Pad: " + fill, b"\r\n\r\n")


BOUNDED: dict[str, tuple[tuple[bytes, ...], Any]] = {
    "fixed-cap": (
        (wire(f"Content-Length: {CAP}".encode(), body=b"x" * CAP),),
        (200, "", False, b"x" * CAP),
    ),
    "fixed-over": ((wire(f"Content-Length: {CAP + 1}".encode(), body=b""),), "before-read"),
    "decimal-huge": ((wire(b"Content-Length: " + b"9" * 100, body=b""),), "before-read"),
    "chunk-cap": (
        (wire(TE, body=f"{CAP:x}\r\n".encode() + b"x" * CAP + b"\r\n0\r\n\r\n"),),
        (200, "", False, b"x" * CAP),
    ),
    "chunk-over": ((wire(TE, body=f"{CAP + 1:x}\r\n".encode()),), "before-read"),
    "cumulative-over": (
        (wire(TE, body=f"{CAP:x}\r\n".encode() + b"x" * CAP + b"\r\n1\r\n"),),
        "before-read",
    ),
    "header-cap": (header_cap(0), (200, "", False, b"")),
    "header-over": (header_cap(1), "invalid"),
}
TLS_BOUNDED = ("tls-fixed-cap", "tls-chunk-cap", "tls-header-over", "tls-cumulative-over")


@pytest.mark.parametrize("name", [*BOUNDED, "read-size", "line-limit", *TLS_BOUNDED])
async def test_response_entity_and_headers_are_bounded(
    database, transport, monkeypatch, tmp_path, name: str
) -> None:
    if database is not None:
        records = BOUNDED[name.removeprefix("tls-")][0]
        world, result, error, owner, failures = await tls_exchange(
            database, transport, monkeypatch, tmp_path, lambda world: Reply(wire=records)
        )
        if name in ("tls-fixed-cap", "tls-chunk-cap"):
            assert_success(result, error, (200, "", False, b"x" * CAP))
        else:
            assert result is None
            assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED)
            assert type(error.__context__) is ValueError
            assert world.rig.read_ends == []
        assert world.rig.response_entries == 1
        assert owner.consumptions == 1
        assert world.rig.first_attempts == 1
        assert failures == []
        return

    deadline = asyncio.get_running_loop().time() + 20.0
    if name == "line-limit":
        scripted = ScriptedTLS((b"abcdefgh",), end="unexpected")
        reader = transport._Reader(scripted, deadline)
        result, error = await captured(lambda: reader.line(8))
        read_past_bound = scripted.read_past_bound
        assert read_past_bound is False
        assert type(error) is ValueError
        assert error.args == (INVALID,)
        assert result is None
        return
    if name == "read-size":
        body = b"x" * CAP
        head = wire(f"Content-Length: {CAP}".encode(), body=b"")
        fragments = (head, *(body[start : start + 50_000] for start in range(0, CAP, 50_000)))
        scripted = ScriptedTLS(fragments)
        result, error = await captured(lambda: transport._response(scripted, deadline))
        requested_sizes = scripted.requested
        assert max(requested_sizes) == 16 * 1024
        assert set(requested_sizes) == {16 * 1024}
        assert result == (200, "", False, body)
        assert error is None
        return

    fragments, expectation = BOUNDED[name]
    huge_values: list[bytes | str] = []
    if name == "decimal-huge":

        def observed_int(value: Any, *args: Any) -> int:
            if isinstance(value, (bytes, str)) and len(value) == 100:
                huge_values.append(value)
            return builtins.int(value, *args)

        monkeypatch.setattr(transport, "int", observed_int, raising=False)
    end = "unexpected" if expectation == "before-read" else "eof"
    scripted = ScriptedTLS(fragments, end=end)
    result, error = await captured(lambda: transport._response(scripted, deadline))
    if name == "decimal-huge":
        huge_conversions = len(huge_values)
        assert huge_conversions == 0
    if expectation == "before-read":
        read_past_bound = scripted.read_past_bound
        assert read_past_bound is False
        assert type(error) is ValueError
        assert error.args == (INVALID,)
        assert result is None
    elif expectation == "invalid":
        assert type(error) is ValueError
        assert error.args == (INVALID,)
        assert result is None
    else:
        assert result == expectation
        assert error is None
        assert scripted.fragments == []
        assert scripted.eof_reads == 1


# Connection state immediately before authorization

WAITING_PEERS = ("peer-closed", "early-response", "idle-ticket", "peer-ragged")
EARLY_RESPONSE = b"HTTP/1.1 408 Request Timeout\r\nContent-Length: 0\r\n\r\n"


async def check_waiting_peer(world: World, transport: Any, name: str) -> None:
    rig = world.rig
    release = asyncio.Event()
    closing = name in ("peer-closed", "peer-ragged")
    world.server_context.minimum_version = ssl.TLSVersion.TLSv1_3
    world.server_context.num_tickets = 2
    if closing:
        reply = Reply(
            wire=(),
            target=0,
            hold=release,
            close="ragged" if name == "peer-ragged" else "clean",
        )
    elif name == "early-response":
        reply = Reply(wire=())
    else:
        reply = Reply()
    rig.provide(world.server_context, reply)
    tickets: list[bool] = []

    def observe_ticket(value: bool) -> None:
        client = rig.client
        if client is not None:
            session = client.session
            tickets.append(session is not None and session.has_ticket)

    rig.on_writable = observe_ticket
    task: asyncio.Task[Any] | None = None
    passed: asyncio.Future[Any] | None = None
    try:
        async with holder(world) as held:
            task, bound = start(transport, world)
            waiter = await pid_of(rig.guard_pid, task)
            assert waiter is not None
            assert waiter != held.pid
            passed = event_future(rig.passed_select)
            blocked = await blocked_on(
                world, blocker=held.pid, waiter=waiter, signals=(passed, task)
            )
            assert blocked is True
            assert rig.clock_trace == []
            peer = rig.peers[0]
            assert await reached(peer.established, *rig.peer_tasks) is True
            client = rig.client
            assert client is not None
            assert client.version() == "TLSv1.3"
            assert client.getblocking() is False
            assert client.pending() == 0
            assert bound.result().consume_calls == 0
            assert rig.send_calls == 0

            if closing:
                release.set()
                if name == "peer-ragged":
                    assert await reached(peer.half_closed, *rig.peer_tasks) is True
                else:
                    assert await reached(peer.shutdown_started, *rig.peer_tasks) is True
                    assert peer.end is None
                    peer.tls.shutdown(socket.SHUT_WR)
            elif name == "early-response":
                assert peer.tls.send(EARLY_RESPONSE) == len(EARLY_RESPONSE)
            else:
                session = client.session
                assert session is not None
                assert session.has_ticket is False

            with selectors_module.DefaultSelector() as selector:
                selector.register(client.fileno(), selectors_module.EVENT_READ)
                assert selector.select(0)
            assert client.pending() == 0
            assert not task.done()
            await held.tx.commit()
            result, error = await collect(task)

        owner = bound.result()
        failures = await settle_peers(rig)
        assert rig.clock_trace == ["locked", "clock"]
        assert rig.writable_calls == 1
        if name == "idle-ticket":
            assert owner.consumptions == 1
            assert rig.send_calls == 1
            assert rig.probes == [(1, ssl.SSLWantReadError)]
            assert tickets == [True]
            assert rig.writable_results == [True]
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert peer.request == request_bytes("/tools", "127.0.0.1:9443")
        else:
            assert owner.consume_calls == 0
            assert owner.consumptions == 0
            assert rig.first_attempts == 0
            assert rig.send_calls == 0
            assert rig.finish_entries == 0
            assert rig.response_entries == 0
            assert peer.application_bytes == 0
            assert result is None
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
            if name == "peer-closed":
                assert rig.probes == [(1, b"")]
                assert rig.writable_results == [False]
            elif name == "early-response":
                assert rig.probes == [(1, b"H")]
                assert rig.writable_results == [False]
            else:
                assert rig.probes == [(1, ssl.SSLEOFError)]
                assert type(error.__context__) is ssl.SSLEOFError
                assert rig.writable_results == []
        assert rig.connects == 1
        assert rig.clients[0].fileno() == -1
        assert failures == []
        assert await committed(world) == world.claim
        await assert_released(world)
    finally:
        release.set()
        if passed is not None:
            passed.cancel()
            with suppress(asyncio.CancelledError):
                await passed
        if task is not None and not task.done():
            task.cancel()
            await captured(lambda: task)


READINESS = (
    *WAITING_PEERS,
    "probe-want-write",
    "ready",
    "not-ready",
    "blocking",
    "descriptor",
    "negative-fd",
    "no-version",
    "socket-error",
    "peer-error",
    "last-sample",
)


class EmptySelector:
    """The genuine selector, except it reports no ready descriptor."""

    def __init__(self, timeouts: list[float | None]) -> None:
        self._selector = selectors_module.DefaultSelector()
        self._timeouts = timeouts

    def register(self, fd: int, events: int) -> Any:
        return self._selector.register(fd, events)

    def select(self, timeout: float | None = None) -> list[Any]:
        self._timeouts.append(timeout)
        return []

    def __enter__(self) -> EmptySelector:
        return self

    def __exit__(self, *args: object) -> None:
        self._selector.close()


@pytest.mark.parametrize("name", READINESS)
async def test_connection_must_be_ready_before_consumption(
    world: World, transport, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    rig = world.rig
    if name in WAITING_PEERS:
        await check_waiting_peer(world, transport, name)
        return
    if name == "probe-want-write":
        saved_recv = ssl.SSLSocket.recv
        attempted_reads: list[int] = []

        def need_write(tls: ssl.SSLSocket, buflen: int = 1024, flags: int = 0) -> bytes:
            if tls is rig.client and rig.in_writable:
                attempted_reads.append(buflen)
                raise ssl.SSLWantWriteError
            return saved_recv(tls, buflen, flags)

        monkeypatch.setattr(ssl.SSLSocket, "recv", need_write)
        rig.provide(world.server_context)
        result, error, owner = await run_once(transport, world)
        failures = await settle_peers(rig)
        assert owner.consume_calls == 0
        assert owner.consumptions == 0
        assert rig.send_calls == 0
        assert attempted_reads == [1]
        assert rig.writable_results == []
        assert result is None
        assert_public(error, transport.WriteSuppressed, NOT_SENT)
        assert type(error.__context__) is ssl.SSLWantWriteError
        assert failures == []
        await assert_released(world)
        return
    rig.provide(world.server_context)
    reached_fault: list[str] = []
    select_timeouts: list[float | None] = []
    fileno_in_writable: list[int] = []
    armed = {"negative-fd": False}
    saved_fileno = ssl.SSLSocket.fileno
    saved_version = ssl.SSLSocket.version
    saved_getsockopt = ssl.SSLSocket.getsockopt
    saved_getpeername = ssl.SSLSocket.getpeername

    def fileno(tls: ssl.SSLSocket) -> int:
        value = saved_fileno(tls)
        if tls is not rig.client:
            return value
        if armed["negative-fd"]:
            armed["negative-fd"] = False
            reached_fault.append(name)
            return -1
        if rig.in_writable:
            fileno_in_writable.append(value)
            if name == "descriptor" and len(fileno_in_writable) == 1:
                reached_fault.append(name)
                return value + 1000
        return value

    def version(tls: ssl.SSLSocket) -> str | None:
        if tls is rig.client and rig.in_writable and name == "no-version":
            reached_fault.append(name)
            return None
        return saved_version(tls)

    def getsockopt(tls: ssl.SSLSocket, *args: Any) -> Any:
        if (
            tls is rig.client
            and rig.in_writable
            and name == "socket-error"
            and args == (socket.SOL_SOCKET, socket.SO_ERROR)
        ):
            reached_fault.append(name)
            return errno.ECONNRESET
        return saved_getsockopt(tls, *args)

    def getpeername(tls: ssl.SSLSocket) -> Any:
        if tls is rig.client and rig.in_writable and name == "peer-error":
            reached_fault.append(name)
            raise OSError(errno.ENOTCONN, "not connected")
        return saved_getpeername(tls)

    monkeypatch.setattr(ssl.SSLSocket, "fileno", fileno)
    monkeypatch.setattr(ssl.SSLSocket, "version", version)
    monkeypatch.setattr(ssl.SSLSocket, "getsockopt", getsockopt)
    monkeypatch.setattr(ssl.SSLSocket, "getpeername", getpeername)

    if name == "not-ready":
        monkeypatch.setattr(
            transport,
            "selectors",
            Forwarding(selectors_module, DefaultSelector=lambda: EmptySelector(select_timeouts)),
        )
    elif name == "blocking":

        def make_blocking(tls: ssl.SSLSocket) -> None:
            tls.setblocking(True)
            reached_fault.append(name)

        rig.on_handshake = make_blocking
    elif name == "negative-fd":

        def arm(tls: ssl.SSLSocket) -> None:
            armed["negative-fd"] = True

        rig.on_handshake = arm

    def after_writable(value: bool) -> None:
        if name == "blocking" and rig.client is not None:
            rig.client.setblocking(False)
        if name == "last-sample" and value:
            reached_fault.append(name)
            rig.now = rig.dispatch_deadline

    rig.on_writable = after_writable

    result, error, owner = await run_once(transport, world)
    failures = await settle_peers(rig)
    assert rig.blocking_probes == []
    if name in ("ready", "not-ready", "last-sample"):
        assert rig.probes == [(1, ssl.SSLWantReadError)]
    else:
        assert rig.probes == []

    if name == "last-sample":
        consume_calls = owner.consume_calls
        assert consume_calls == 0
    consumptions = owner.consumptions
    if name == "ready":
        assert consumptions == 1
        assert rig.writable_results == [True]
        assert rig.first_attempts == 1
        assert rig.send_fds == [rig.client_fd]
        assert_success(result, error, (200, "application/json", False, ANSWER))
        assert failures == []
        return
    assert consumptions == 0
    assert rig.first_attempts == 0
    assert owner.consume_calls == 0
    assert result is None
    assert_public(error, transport.WriteSuppressed, NOT_SENT)
    if name == "not-ready":
        assert select_timeouts == [0]
    else:
        assert reached_fault == [name]
    if name == "negative-fd":
        assert fileno_in_writable == []
    assert rig.writable_calls == 1
    assert rig.writable_results == ([] if name == "peer-error" else [name == "last-sample"])
    await assert_released(world)


selectors_module = importlib.import_module("selectors")


# Original request budget and cancellation

BUDGETS = (
    "request-first",
    "interval-first",
    "late-entry",
    "reschedule",
    "setup-delay",
    "first-delay",
    "guard-exit-delay",
    "continuation-delay",
    "answer-delay",
    "end-delay",
    "timeout-before",
    "timeout-after",
    "cancel-answer",
    "cancel-guard-exit",
)


class TimeoutRecorder:
    """Records each absolute deadline the transport installs or reschedules."""

    def __init__(self) -> None:
        self.deadlines: list[float] = []
        self.whens: list[float | None] = []

    def timeout_at(self, when: float) -> Any:
        self.deadlines.append(when)
        real = asyncio.timeout_at(when)
        recorder = self

        class Rescheduling:
            def reschedule(self, value: float) -> None:
                recorder.deadlines.append(value)
                real.reschedule(value)
                recorder.whens.append(real.when())

            def when(self) -> float | None:
                return real.when()

        class Context:
            async def __aenter__(self) -> Rescheduling:
                await real.__aenter__()
                recorder.whens.append(real.when())
                return Rescheduling()

            async def __aexit__(self, *exc: Any) -> bool | None:
                return await real.__aexit__(*exc)

        return Context()


@pytest.mark.parametrize("name", BUDGETS)
@pytest.mark.usefixtures("shipped_io_default")
async def test_exchange_keeps_the_original_io_budget(
    world: World, transport, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    rig = world.rig
    recorder = TimeoutRecorder()
    monkeypatch.setattr(transport, "asyncio", Forwarding(asyncio, timeout_at=recorder.timeout_at))
    rig.provide(world.server_context)
    hold = asyncio.Event()
    held = asyncio.Event()
    changes: dict[str, Any] = {}
    sample = rig.sample
    request_deadline = sample + 70.0
    if name in ("request-first", "setup-delay"):
        request_deadline = sample + 12.0
        changes["request_deadline"] = request_deadline
    entry = sample + 5.0 if name == "late-entry" else sample
    rig.now = entry
    dispatch_deadline = rig.dispatch_deadline
    io_limit = min(request_deadline, entry + 30.0)
    expected_deadlines = [min(dispatch_deadline, io_limit), io_limit]

    def to_io_limit() -> None:
        rig.now = io_limit

    async def hold_here() -> None:
        held.set()
        await hold.wait()

    if name == "reschedule":

        async def past_dispatch() -> None:
            rig.now = dispatch_deadline + 1.0

        rig.on_guard_exit = past_dispatch
    elif name == "setup-delay":
        rig.on_frame = to_io_limit
    elif name == "first-delay":
        rig.on_writable = lambda value: to_io_limit() if value else None
    elif name == "guard-exit-delay":

        async def at_exit() -> None:
            to_io_limit()

        rig.on_guard_exit = at_exit
    elif name == "continuation-delay":
        changes["body"] = approved_body(8192)
        rig.send_script = lambda index, data: ssl.SSLWantWriteError() if index == 1 else None

        async def delay(write: bool) -> bool:
            to_io_limit()
            return False

        rig.on_continuation_ready = delay
    elif name == "answer-delay":

        async def before_answer() -> None:
            to_io_limit()

        rig.on_response_entry = before_answer
    elif name == "end-delay":
        rig.on_recv_eof = to_io_limit
    elif name == "timeout-before":

        async def timing_out(host: str, port: int, deadline: float) -> socket.socket:
            rig.connects += 1
            raise TimeoutError

        monkeypatch.setattr(transport, "_connect", timing_out)
    elif name == "timeout-after":

        def time_out(calls: int) -> None:
            raise TimeoutError

        rig.on_recv = time_out
    elif name == "cancel-answer":
        rig.on_response_entry = hold_here
    elif name == "cancel-guard-exit":
        rig.on_guard_exit = hold_here

    task, bound = start(transport, world, **changes)
    try:
        if name.startswith("cancel-"):
            assert await reached(held, task) is True
            task.cancel()
        result, error = await collect(task)
        owner = bound.result()
        failures = await settle_peers(rig)
        deadlines = recorder.deadlines

        if name in ("request-first", "interval-first", "late-entry", "reschedule"):
            assert deadlines == expected_deadlines
            assert recorder.whens == expected_deadlines
            assert_success(result, error, (200, "application/json", False, ANSWER))
            assert owner.consumptions == 1
            assert failures == []
            return
        if name == "guard-exit-delay":
            finish_entries = rig.finish_entries
            assert finish_entries == 0
        if name == "continuation-delay":
            send_calls = rig.send_calls
            assert send_calls == 2
            assert len(rig.accepted[0]) == 4096
            assert rig.guard_open_at_send == [True, False]
            assert (True, True) in rig.ready_calls
        if name in ("cancel-answer", "cancel-guard-exit"):
            assert type(error) is asyncio.CancelledError
            assert result is None
            assert owner.used is True
            assert owner.consumptions == 1
            assert rig.clients[0].fileno() == -1
            if name == "cancel-guard-exit":
                assert rig.finish_entries == 0
            await assert_released(world)
            return
        assert result is None
        if name in ("setup-delay", "first-delay", "timeout-before"):
            assert_public(error, transport.WriteSuppressed, NOT_SENT)
            assert owner.consume_calls == 0
            assert rig.first_attempts == 0
        else:
            assert type(error) is transport.WriteUnconfirmed
            assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED)
            assert owner.consumptions == 1
            assert rig.first_attempts == 1
        if name in ("timeout-before", "timeout-after"):
            assert type(error.__context__) is TimeoutError
            assert rig.connects == 1
            assert rig.recv_calls == (1 if name == "timeout-after" else 0)
        if name == "end-delay":
            assert rig.read_ends == [b""]
            assert rig.now == io_limit
            assert type(error.__context__) is TimeoutError
        if name == "setup-delay":
            assert rig.connects == 0
        if name == "answer-delay":
            assert rig.recv_calls == 0
        if name == "guard-exit-delay":
            assert rig.send_calls == 1
        await assert_released(world)
    finally:
        hold.set()
        if not task.done():
            await captured(lambda: asyncio.wait_for(task, WATCHDOG))


# Loss, replay refusal and settlement

LOSSES = (
    "prefix-reset",
    "no-answer",
    "ragged",
    "terminal-chunk",
    "exit-error",
    "continuation-error",
    "post-secret",
    "no-reconnect",
)


@pytest.mark.parametrize("name", LOSSES)
async def test_loss_never_restores_the_original_right(world: World, transport, name: str) -> None:
    rig = world.rig
    secret = canary()
    reply = Reply()
    if name in ("no-answer", "no-reconnect"):
        reply = Reply(wire=())
    elif name == "ragged":
        reply = Reply(wire=(BASE_WIRE[:-1],), close="ragged")
    elif name == "terminal-chunk":
        reply = Reply(wire=(wire(TE, body=b"2\r\n{}\r\n0\r\n"),))
    body = BODY
    failure: BaseException | None = None
    lost_prefix: list[bytes] = []
    if name in ("prefix-reset", "continuation-error", "post-secret"):
        body = approved_body(8192)
    if name == "prefix-reset":
        reply = Reply(target=4096, hold=asyncio.Event())

        async def disconnect() -> None:
            peer = rig.peers[0]
            receiver = next(iter(rig.peer_tasks))
            if await reached(peer.request_complete, receiver):
                lost_prefix.append(peer.request)
            receiver.cancel()
            await captured(lambda: receiver)

        rig.on_finish_entry = disconnect
    elif name in ("continuation-error", "post-secret"):
        failure = ScriptedFault(secret if name == "post-secret" else "continuation failed")
        rig.send_script = lambda index, data: failure if index == 1 else None
    rig.provide(world.server_context, reply)
    if name == "exit-error":
        raised: list[bool] = []

        async def fail_after_release() -> None:
            if not raised:
                raised.append(True)
                raise ScriptedFault("guard exit failed")

        rig.on_guard_exit = fail_after_release

    loop = asyncio.get_running_loop()
    bound: asyncio.Future[Owner] = loop.create_future()
    outcomes: list[tuple[Any, BaseException | None]] = []
    snapshots: dict[str, Any] = {}

    async def owner_task() -> None:
        owner = bind(world, owner=asyncio.current_task(), body=body)
        bound.set_result(owner)
        outcomes.append(await captured(lambda: exchange(transport, world, owner)))
        snapshots["connects"] = rig.connects
        snapshots["attempts"] = rig.first_attempts
        snapshots["consumptions"] = owner.consumptions
        snapshots["received"] = bytes(rig.received)
        snapshots["ends"] = rig.read_ends.copy()
        snapshots["committed"] = await committed(world)
        rig.send_script = None
        rig.provide(world.server_context)
        outcomes.append(await captured(lambda: exchange(transport, world, owner)))

    task = asyncio.create_task(owner_task())
    rig.guard_task = task
    await collect(task)
    owner = bound.result()
    failures = await settle_peers(rig)
    (result, error), (replay_result, replay_error) = outcomes

    first_invocation_connects = snapshots["connects"]
    if name == "no-reconnect":
        assert first_invocation_connects == 1
    assert type(error) is transport.WriteUnconfirmed, (result, snapshots["ends"])
    assert error.__suppress_context__ is True
    assert error.args == ("write outcome unconfirmed",)
    assert_public(error, transport.WriteUnconfirmed, UNCONFIRMED, secret, TOKEN)
    assert result is None
    assert first_invocation_connects == 1
    assert (snapshots["consumptions"], snapshots["attempts"]) == (1, 1)
    assert snapshots["committed"] == world.claim
    assert replay_result is None
    assert_public(replay_error, transport.WriteSuppressed, NOT_SENT)
    assert rig.connects == 2
    assert (owner.consumptions, rig.first_attempts) == (1, 1)
    assert peer_at(rig, 1).application_bytes == 0
    assert await committed(world) == world.claim
    if name == "prefix-reset":
        frame = request_bytes("/tools", "127.0.0.1:9443", body=body)
        assert lost_prefix == [frame[:4096]]
        assert rig.accepted == [frame[:4096]]
        assert rig.send_calls == 2
        assert rig.guard_open_at_send == [True, False]
        assert isinstance(error.__context__, OSError)
    if name in ("continuation-error", "post-secret"):
        assert failure is not None
        assert error.__context__ is failure
        assert len(rig.accepted[0]) == 4096
        assert rig.guard_open_at_send == [True, False]
    if name in ("no-answer", "no-reconnect", "ragged", "terminal-chunk"):
        peer = rig.peers[0]
        assert peer.request == request_bytes("/tools", "127.0.0.1:9443")
        assert peer.records_sent == len(reply.wire)
        assert peer.shutdown_started.is_set() is (name != "ragged")
        assert snapshots["received"] == b"".join(reply.wire)
        if name == "ragged":
            assert snapshots["ends"] == [ssl.SSLEOFError]
            assert type(error.__context__) is ssl.SSLEOFError
        else:
            assert snapshots["ends"] == [b""]
            assert type(error.__context__) is ValueError

    settled = await world.case.commit(
        settlement(world.claim, proofs.WriteResolution.LOST), seconds=5
    )
    assert settled.outcome is proofs.Outcome.SETTLED
    uncertain = await committed(world)
    assert uncertain.status == "unconfirmed"
    assert uncertain.unconfirmed_at == at(5)
    assert uncertain.receipt is not None and uncertain.receipt.reason == "answer_lost"
    again = await world.case.commit(world.case.claim(), seconds=6)
    assert again.outcome is proofs.Outcome.UNCONFIRMED
    assert await committed(world) == uncertain
    assert failures == []
    await assert_released(world)
