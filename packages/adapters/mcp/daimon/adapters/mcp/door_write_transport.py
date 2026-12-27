"""One guarded application-write attempt on a verified receiver connection."""

from __future__ import annotations

import asyncio
import math
import re
import selectors
import socket
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import timedelta
from typing import Protocol, cast

import httpx
from daimon.adapters.mcp.door_transport import supported_door_protocol
from daimon.core.config import DoorServer
from daimon.core.door_registration import registration_digest
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES, mcp_headers
from daimon.core.mcp_server_url import valid_door_url
from daimon.core.stores import mux_state, write_proofs
from daimon.core.stores.domain import WriteProofRow
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

_DISPATCH = timedelta(seconds=20)
_IO_SECONDS = 30.0
_READ_SIZE = 16 * 1024
_FIRST_SEND = 4096
_INVALID = "invalid write exchange"
_TOKEN = rb"[!#$%&'*+\-.^_`|~0-9A-Za-z]+"
_FIELD = re.compile(_TOKEN)
_STATUS = re.compile(rb"HTTP/1\.1 ([2-5][0-9]{2}) [\t\x20-\x7e\x80-\xff]*")
_VALUE = re.compile(rb"[\t\x20-\x7e\x80-\xff]*")
_MEDIA = re.compile(rb"(" + _TOKEN + rb"/" + _TOKEN + rb")")
_QUOTED = rb'"(?:[\t\x20\x21\x23-\x5b\x5d-\x7e\x80-\xff]|\\[\t\x20-\x7e\x80-\xff])*"'
_PARAMETER = re.compile(rb"[ \t]*;[ \t]*(" + _TOKEN + rb")=(?:" + _TOKEN + rb"|" + _QUOTED + rb")")
_SINGLE = frozenset(
    {
        b"content-length",
        b"content-type",
        b"content-encoding",
        b"transfer-encoding",
        b"connection",
    }
)


class WriteSuppressed(RuntimeError):
    """No application send was attempted by this invocation."""


class WriteUnconfirmed(RuntimeError):
    """The first send was attempted and no complete answer is available."""


type SendGuard = Callable[[float], AbstractAsyncContextManager[None]]
"""Entered on a ready connection, just before the first byte; it refuses by raising."""


class _Driver(Protocol):
    def is_closed(self) -> bool: ...
    def is_in_transaction(self) -> bool: ...


def _now() -> float:
    return asyncio.get_running_loop().time()


def _check(deadline: float) -> None:
    task = asyncio.current_task()
    if task is None or task.cancelling():
        raise asyncio.CancelledError
    if not _now() < deadline:
        raise TimeoutError


def _frame(server: DoorServer, token: str, protocol: str, body: bytes) -> tuple[str, int, bytes]:
    if (
        not valid_door_url(server.url)
        or not supported_door_protocol(protocol)
        or re.fullmatch(r"[A-Za-z0-9._~-]+", token) is None
        or type(body) is not bytes
        or not 0 < len(body) <= MAX_RESPONSE_BYTES
    ):
        raise ValueError(_INVALID)

    url = httpx.URL(server.url)
    host = url.raw_host.decode("ascii")
    authority = url.netloc.decode("ascii")
    target = url.raw_path.decode("ascii")
    if (
        not host
        or "%" in host
        or not target.startswith("/")
        or re.fullmatch(r"[\x21-\x7e]+", target) is None
        or re.fullmatch(r"[\x21-\x7e]+", authority) is None
    ):
        raise ValueError(_INVALID)

    headers = mcp_headers(token)
    headers["MCP-Protocol-Version"] = protocol
    headers["Content-Type"] = "application/json"
    headers["Accept-Encoding"] = "identity"
    headers["Content-Length"] = str(len(body))
    headers["Connection"] = "close"
    lines = [f"POST {target} HTTP/1.1", f"Host: {authority}"]
    lines.extend(f"{name}: {value}" for name, value in headers.items())
    head = ("\r\n".join(lines) + "\r\n\r\n").encode("ascii")
    if len(head) > MAX_RESPONSE_BYTES:
        raise ValueError(_INVALID)
    return host, url.port or 443, head + body


async def _connect(host: str, port: int, deadline: float) -> socket.socket:
    loop = asyncio.get_running_loop()
    addresses = await loop.getaddrinfo(
        host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
    )
    _check(deadline)
    if not addresses:
        raise ValueError(_INVALID)
    family, kind, proto, _, address = addresses[0]
    raw = socket.socket(family, kind, proto)
    try:
        raw.setblocking(False)
        await loop.sock_connect(raw, address)
        _check(deadline)
        return raw
    except BaseException:
        raw.close()
        raise


async def _ready(tls: ssl.SSLSocket, *, write: bool) -> None:
    loop = asyncio.get_running_loop()
    fd = tls.fileno()
    ready: asyncio.Future[None] = loop.create_future()

    def wake() -> None:
        if not ready.done():
            ready.set_result(None)

    if write:
        loop.add_writer(fd, wake)
    else:
        loop.add_reader(fd, wake)
    try:
        await ready
    finally:
        if write:
            loop.remove_writer(fd)
        else:
            loop.remove_reader(fd)


async def _io[T](tls: ssl.SSLSocket, deadline: float, operation: Callable[[], T]) -> T:
    while True:
        _check(deadline)
        try:
            return operation()
        except ssl.SSLWantReadError:
            await _ready(tls, write=False)
        except ssl.SSLWantWriteError:
            await _ready(tls, write=True)


def _writable(tls: ssl.SSLSocket, fd: int) -> bool:
    if (
        fd < 0
        or tls.fileno() != fd
        or tls.getblocking()
        or tls.version() is None
        or tls.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
    ):
        return False
    tls.getpeername()
    # TLS processes control records. EOF and early application data both disqualify the peer.
    try:
        tls.recv(1)
    except ssl.SSLWantReadError:
        pass
    else:
        return False
    with selectors.DefaultSelector() as selector:
        selector.register(fd, selectors.EVENT_WRITE)
        return bool(selector.select(0))


@asynccontextmanager
async def _guard(
    engine: AsyncEngine,
    claim: WriteProofRow,
    deadline: float,
    before_send: Callable[[AsyncSession], Awaitable[None]],
) -> AsyncIterator[None]:
    async with engine.connect() as conn:
        _check(deadline)
        proxy = await conn.get_raw_connection()
        _check(deadline)
        driver = cast(_Driver | None, proxy.driver_connection)
        if (
            driver is None
            or driver.is_closed()
            or driver.is_in_transaction()
            or conn.in_transaction()
            or conn.in_nested_transaction()
            or getattr(driver, "_top_xact", None) is not None
        ):
            await conn.invalidate()
            raise ValueError(_INVALID)

        async with (
            AsyncSession(bind=conn, autoflush=False) as session,
            session.begin() as session_tx,
        ):
            await session.execute(
                text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE")
            )
            _check(deadline)
            root = conn.get_transaction()
            physical: object = getattr(driver, "_top_xact", None)
            if root is None or physical is None:
                raise ValueError(_INVALID)

            row = await write_proofs.lock_dispatch_proof(
                session,
                tenant=claim.tenant_id,
                run=claim.run_id,
                proof=claim.id,
            )
            _check(deadline)
            if (
                row is None
                or row.tenant_id != claim.tenant_id
                or row.run_id != claim.run_id
                or row.id != claim.id
                or row.status != "claimed"
                or row.claimed_at is None
                or row.claimed_at != claim.claimed_at
                or row.evidence.execution.attempt_digest != claim.evidence.execution.attempt_digest
                or row.server != claim.server
                or row.evidence.attachment != claim.evidence.attachment
            ):
                raise ValueError(_INVALID)

            now = await mux_state.database_clock(session)
            if not now < row.claimed_at + _DISPATCH:
                raise ValueError(_INVALID)
            await before_send(session)
            if (
                conn.closed
                or conn.invalidated
                or session.bind is not conn
                or session.sync_session.bind is not conn.sync_connection
                or session.get_transaction() is not session_tx
                or conn.get_transaction() is not root
                or not session_tx.is_active
                or not root.is_active
                or session.in_nested_transaction()
                or conn.in_nested_transaction()
                or not proxy.is_valid
                or proxy.driver_connection is not driver
                or driver.is_closed()
                or not driver.is_in_transaction()
                or getattr(driver, "_top_xact", None) is not physical
            ):
                raise ValueError(_INVALID)
            _check(deadline)
            yield


async def _finish(tls: ssl.SSLSocket, frame: bytes, offset: int, deadline: float) -> None:
    if not 0 < offset <= min(len(frame), _FIRST_SEND):
        raise ValueError(_INVALID)
    view = memoryview(frame)
    while offset < len(frame):
        remaining = view[offset:]

        def send(data: memoryview = remaining) -> int:
            return tls.send(data)

        count = await _io(tls, deadline, send)
        if not 0 < count <= len(remaining):
            raise ValueError(_INVALID)
        offset += count


class _Reader:
    def __init__(self, tls: ssl.SSLSocket, deadline: float) -> None:
        self.tls = tls
        self.deadline = deadline
        self.buffer = bytearray()

    async def receive(self) -> bytes:
        return await _io(self.tls, self.deadline, lambda: self.tls.recv(_READ_SIZE))

    async def line(self, limit: int) -> bytes:
        start = 0
        while True:
            _check(self.deadline)
            end = self.buffer.find(b"\n", start)
            if end >= 0:
                if end < 1 or self.buffer[end - 1] != 13 or end + 1 > limit:
                    raise ValueError(_INVALID)
                value = bytes(self.buffer[: end - 1])
                del self.buffer[: end + 1]
                if b"\r" in value:
                    raise ValueError(_INVALID)
                return value
            if len(self.buffer) >= limit:
                raise ValueError(_INVALID)
            start = len(self.buffer)
            part = await self.receive()
            if not part:
                raise ValueError(_INVALID)
            self.buffer.extend(part)

    async def exact(self, count: int) -> bytes:
        # The length and chunk decoders bound the count before requesting data.
        while len(self.buffer) < count:
            part = await self.receive()
            if not part:
                raise ValueError(_INVALID)
            self.buffer.extend(part)
        value = bytes(self.buffer[:count])
        del self.buffer[:count]
        return value

    async def end(self) -> None:
        """Check that nothing follows a complete answer.

        Its length or last chunk already proved that it is whole, so a peer may close
        without a TLS goodbye, as Google's front end does.
        """
        if self.buffer:
            raise ValueError(_INVALID)
        try:
            surplus = await self.receive()
        except ssl.SSLEOFError:
            return
        if surplus:
            raise ValueError(_INVALID)


def _media_type(value: bytes) -> str:
    matched = _MEDIA.match(value)
    if matched is None:
        raise ValueError(_INVALID)
    media = matched.group(1).decode("ascii").lower()
    position = matched.end()
    names: set[bytes] = set()
    while position < len(value):
        parameter = _PARAMETER.match(value, position)
        if parameter is None:
            raise ValueError(_INVALID)
        name = parameter.group(1).lower()
        if name in names:
            raise ValueError(_INVALID)
        names.add(name)
        position = parameter.end()
    return media


async def _headers(reader: _Reader) -> tuple[int, dict[bytes, bytes], bool]:
    status_line = await reader.line(MAX_RESPONSE_BYTES)
    status = _STATUS.fullmatch(status_line)
    if status is None:
        raise ValueError(_INVALID)

    remaining = MAX_RESPONSE_BYTES - len(status_line) - 2
    fields: dict[bytes, bytes] = {}
    session = False
    while True:
        line = await reader.line(remaining)
        remaining -= len(line) + 2
        if not line:
            break
        name, separator, value = line.partition(b":")
        if not separator or _FIELD.fullmatch(name) is None or _VALUE.fullmatch(value) is None:
            raise ValueError(_INVALID)
        name = name.lower()
        value = value.strip(b" \t")
        if name in (b"upgrade", b"trailer"):
            raise ValueError(_INVALID)
        if name == b"mcp-session-id":
            session = True
        if name in _SINGLE:
            if name in fields:
                raise ValueError(_INVALID)
            fields[name] = value

    if fields.get(b"connection", b"close").lower() != b"close":
        raise ValueError(_INVALID)
    if fields.get(b"content-encoding", b"identity").lower() != b"identity":
        raise ValueError(_INVALID)
    return int(status.group(1)), fields, session


def _length(value: bytes) -> int:
    if not value.isdigit():
        raise ValueError(_INVALID)
    digits = value.lstrip(b"0") or b"0"
    if len(digits) > len(str(MAX_RESPONSE_BYTES)):
        raise ValueError(_INVALID)
    length = int(digits)
    if length > MAX_RESPONSE_BYTES:
        raise ValueError(_INVALID)
    return length


async def _chunks(reader: _Reader) -> bytes:
    body = bytearray()
    while True:
        line = await reader.line(18)
        if re.fullmatch(rb"[0-9A-Fa-f]+", line) is None:
            raise ValueError(_INVALID)
        size = int(line, 16)
        if size == 0:
            await reader.line(2)
            return bytes(body)
        if size > MAX_RESPONSE_BYTES - len(body):
            raise ValueError(_INVALID)
        body.extend(await reader.exact(size))
        if await reader.exact(2) != b"\r\n":
            raise ValueError(_INVALID)


async def _response(tls: ssl.SSLSocket, deadline: float) -> tuple[int, str, bool, bytes]:
    reader = _Reader(tls, deadline)
    status, fields, session = await _headers(reader)
    media = _media_type(fields[b"content-type"]) if b"content-type" in fields else ""
    length = fields.get(b"content-length")
    transfer = fields.get(b"transfer-encoding")
    if status in (204, 304):
        if transfer is not None or (length is not None and _length(length) != 0):
            raise ValueError(_INVALID)
        body = b""
    elif transfer is not None:
        if length is not None or transfer.lower() != b"chunked":
            raise ValueError(_INVALID)
        body = await _chunks(reader)
    elif length is not None:
        body = await reader.exact(_length(length))
    else:
        raise ValueError(_INVALID)
    await reader.end()
    _check(deadline)
    return status, media, session, body


def _proof_guard(
    engine: AsyncEngine,
    claim: WriteProofRow,
    before_send: Callable[[AsyncSession], Awaitable[None]],
) -> SendGuard:
    return lambda deadline: _guard(engine, claim, deadline, before_send)


async def exchange_write(
    *,
    engine: AsyncEngine,
    claim: WriteProofRow,
    server: DoorServer,
    token: str,
    protocol: str,
    body: bytes,
    dispatch_deadline: float,
    request_deadline: float,
    consume: Callable[[], bool],
    before_send: Callable[[AsyncSession], Awaitable[None]],
) -> tuple[int, str, bool, bytes]:
    """Send one approval pressed on a card, its proof row locked while the first bytes leave."""
    try:
        server = DoorServer.model_validate(server.model_dump())
        attachment = claim.evidence.attachment
        if (
            claim.status != "claimed"
            or claim.claimed_at is None
            or claim.server != server.name
            or attachment.upstream_url != server.url
            or attachment.registration_digest != registration_digest(server)
        ):
            raise ValueError(_INVALID)
    except Exception:
        raise WriteSuppressed("write not sent") from None
    return await exchange_guarded(
        server=server,
        token=token,
        protocol=protocol,
        body=body,
        dispatch_deadline=dispatch_deadline,
        request_deadline=request_deadline,
        consume=consume,
        guard=_proof_guard(engine, claim, before_send),
    )


async def exchange_guarded(
    *,
    server: DoorServer,
    token: str,
    protocol: str,
    body: bytes,
    dispatch_deadline: float,
    request_deadline: float,
    consume: Callable[[], bool],
    guard: SendGuard,
    io_seconds: float = _IO_SECONDS,
) -> tuple[int, str, bool, bytes]:
    """Attempt one prepared request. The caller owns the original single-use right."""
    attempted = False
    try:
        if not all(map(math.isfinite, (dispatch_deadline, request_deadline, io_seconds))):
            raise ValueError(_INVALID)
        io_deadline = min(request_deadline, _now() + io_seconds)
        first_deadline = min(dispatch_deadline, io_deadline)
        _check(first_deadline)
        server = DoorServer.model_validate(server.model_dump())
        host, port, frame = _frame(server, token, protocol, body)
        first = memoryview(frame)[:_FIRST_SEND]
        trust = ssl.create_default_context()
        if server.ca_certificate is not None:
            trust.load_verify_locations(cadata=server.ca_certificate)
        trust.set_alpn_protocols(["http/1.1"])
        _check(first_deadline)

        async with asyncio.timeout_at(first_deadline) as timeout:
            raw = await _connect(host, port, first_deadline)
            with (
                raw,
                trust.wrap_socket(
                    raw,
                    server_hostname=host,
                    do_handshake_on_connect=False,
                    suppress_ragged_eofs=False,
                ) as tls,
            ):
                tls.setblocking(False)
                await _io(tls, first_deadline, tls.do_handshake)
                _check(first_deadline)
                if tls.selected_alpn_protocol() not in (None, "http/1.1"):
                    raise ValueError(_INVALID)
                fd = tls.fileno()
                async with guard(first_deadline):
                    if not _writable(tls, fd):
                        raise ValueError(_INVALID)
                    _check(first_deadline)
                    if consume() is not True:
                        raise ValueError(_INVALID)
                    attempted = True
                    count = tls.send(first)
                    timeout.reschedule(io_deadline)

                _check(io_deadline)
                await _finish(tls, frame, count, io_deadline)
                return await _response(tls, io_deadline)
    except asyncio.CancelledError:
        raise
    except Exception:
        if attempted:
            raise WriteUnconfirmed("write outcome unconfirmed") from None
        raise WriteSuppressed("write not sent") from None
