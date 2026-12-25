"""The pool manager's egress proxy: a conversation container's only way out.

Containers have no network. Their loopback forwarder pipes tools' proxy traffic to this Unix
socket, which takes `CONNECT host:port` and absolute-form `http://` requests. The proxy resolves
the name itself, decides on the addresses it got, and connects to one of those same addresses, so
a name that resolves differently a second time (DNS rebinding) or a private address spelled as
IPv6 cannot reach the manager's networks, the host or cloud metadata. Public addresses are
reachable on ports 80 and 443; the operator's allowlist names further exact `host:port` pairs.
The proxy adds no credential, and logs only the destination of a refused request.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import socket
from collections.abc import Awaitable, Callable, Sequence
from ipaddress import IPv4Address, IPv6Address, IPv6Network, ip_address
from pathlib import Path
from typing import Final
from urllib.parse import urlsplit

from .egress_forward import TUNNELS, refuse_busy

logger = logging.getLogger("daimon_harness.pool_egress")

type Address = IPv4Address | IPv6Address
type Destination = tuple[str, int]
type Resolver = Callable[[str, int], Awaitable[Sequence[Address]]]
type Connector = Callable[[str, int], Awaitable[tuple[asyncio.StreamReader, asyncio.StreamWriter]]]

PORTS: Final = frozenset({80, 443})
HEAD_TIMEOUT_S: Final = 30.0
CONNECT_TIMEOUT_S: Final = 10.0
IDLE_TIMEOUT_S: Final = 300.0  # a connection quiet both ways for this long is closed
CHUNK: Final = 64 * 1024
NAT64: Final = IPv6Network("64:ff9b::/96")
DROPPED: Final = (b"connection", b"keep-alive", b"proxy-")
PHRASES: Final = {400: "Bad Request", 403: "Forbidden", 502: "Bad Gateway"}


class _Refused(Exception):
    def __init__(self, status: int, reason: str, destination: Destination | None = None) -> None:
        super().__init__(reason)
        self.status, self.reason, self.destination = status, reason, destination


def canonical(address: Address) -> Address:
    """An IPv4 address carried in IPv6 (mapped `::ffff:a.b.c.d` or compatible `::a.b.c.d`) is
    that IPv4 address: it is checked and connected to as such."""
    if isinstance(address, IPv6Address):
        if address.ipv4_mapped is not None:
            return address.ipv4_mapped
        if address.packed[:12] == bytes(12):
            return IPv4Address(address.packed[12:])
    return address


def public(address: Address) -> bool:
    """Globally reachable unicast, and so is any IPv4 address a 6to4 or NAT64 form leads to.
    Excludes private and shared ranges, loopback, link-local (cloud metadata), multicast."""
    address = canonical(address)
    if not address.is_global or address.is_multicast:
        return False
    if isinstance(address, IPv6Address):
        inner = address.sixtofour
        if inner is None and address in NAT64:
            inner = IPv4Address(address.packed[12:])
        return inner is None or public(inner)
    return True


def permitted(
    host: str, port: int, addresses: Sequence[Address], allow: frozenset[Destination]
) -> bool:
    """An allowlisted `host:port` as written, or every resolved address public on 80 or 443."""
    if (host, port) in allow:
        return True
    return port in PORTS and bool(addresses) and all(public(address) for address in addresses)


def _authority(text: str) -> Destination | None:
    """`host:port` (an IPv6 host in brackets), host lowercased; None for anything else."""
    try:
        url = urlsplit("//" + text)
        port = url.port
    except ValueError:
        return None
    if "@" in text or url.netloc != text or not url.hostname or not port:
        return None
    return url.hostname, port


def allowlist(text: str) -> frozenset[Destination]:
    """Parse `HARNESS_POOL_EGRESS_ALLOW`: comma-separated `host:port` entries."""
    found: set[Destination] = set()
    for entry in filter(None, (part.strip() for part in text.split(","))):
        destination = _authority(entry)
        if destination is None:
            raise ValueError(f"HARNESS_POOL_EGRESS_ALLOW entry {entry!r} is not host:port")
        found.add(destination)
    return frozenset(found)


def _request(head: bytes) -> tuple[Destination, bytes | None]:
    """The destination, and for absolute form the head to send upstream (origin form, hop-by-hop
    and `Proxy-*` headers dropped, `Connection: close`); None for CONNECT."""
    lines = head.removesuffix(b"\r\n\r\n").split(b"\r\n")
    parts = lines[0].split(b" ")
    if len(parts) != 3 or not parts[2].startswith(b"HTTP/1."):
        raise _Refused(400, "malformed request line")
    method, target, version = parts
    try:
        text = target.decode("ascii")
        if method == b"CONNECT":
            destination = _authority(text)
            if destination is None:
                raise _Refused(400, "CONNECT needs host:port")
            return destination, None
        url = urlsplit(text)
        port = url.port or 80
    except ValueError:
        raise _Refused(400, "malformed request target") from None
    if url.scheme != "http" or not url.hostname:
        raise _Refused(400, "absolute http:// target or CONNECT required")
    path = (url.path or "/") + (f"?{url.query}" if url.query else "")
    headers: list[bytes] = []
    for line in lines[1:]:
        if line[:1] in (b" ", b"\t"):
            raise _Refused(400, "folded header")
        if not line.split(b":", 1)[0].strip().lower().startswith(DROPPED):
            headers.append(line)
    request_line = b" ".join((method, path.encode("ascii"), version))
    return (url.hostname, port), b"\r\n".join(
        (request_line, *headers, b"Connection: close", b"", b"")
    )


def reaches(head: bytes, hosts: frozenset[str]) -> bool:
    """Whether a proxy request opens a TLS tunnel to one of `hosts`, read exactly as the proxy
    reads it. Plain HTTP is refused: its `Host` header, and any later request on the connection,
    could name another site behind the same address. Inside the tunnel nothing is read, so a site
    that shares an address with others is trusted not to serve them under its own name."""
    try:
        (host, port), plain = _request(head)
    except _Refused:
        return False
    return plain is None and port == 443 and host in hosts


async def _resolve(host: str, port: int) -> list[Address]:
    infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(ip_address(info[4][0]) for info in infos))


async def _open(
    destination: Destination,
    allow: frozenset[Destination],
    resolve: Resolver,
    connect: Connector,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Resolve once, decide on those addresses, connect to one of them and never to the name."""
    host, port = destination
    if (host, port) not in allow and port not in PORTS:
        raise _Refused(403, "port not allowed", destination)
    try:
        addresses = list(await resolve(host, port))
    except (OSError, UnicodeError, ValueError):
        addresses = []  # refused as a private name is, so neither tells which internal names exist
    if not permitted(host, port, addresses, allow):
        raise _Refused(403, "destination not allowed", destination)
    for address in addresses:
        with contextlib.suppress(OSError, TimeoutError):
            async with asyncio.timeout(CONNECT_TIMEOUT_S):
                return await connect(str(canonical(address)), port)
    raise _Refused(502, "destination unreachable", destination)


async def _pipe(
    source: asyncio.StreamReader, target: asyncio.StreamWriter, active: list[float]
) -> None:
    """Copy until EOF. `active` is when either direction last moved data: when both have been
    quiet for `IDLE_TIMEOUT_S`, `target` is closed, which ends the other direction too."""
    loop = asyncio.get_running_loop()
    with contextlib.suppress(OSError):
        while True:
            try:
                async with asyncio.timeout(IDLE_TIMEOUT_S):
                    data = await source.read(CHUNK)
            except TimeoutError:
                if loop.time() - active[0] < IDLE_TIMEOUT_S:
                    continue
                target.close()
                return
            if not data:
                break
            active[0] = loop.time()
            target.write(data)
            await target.drain()
        if target.can_write_eof():
            target.write_eof()


async def _handle(
    allow: frozenset[Destination],
    resolve: Resolver,
    connect: Connector,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    try:
        try:
            async with asyncio.timeout(HEAD_TIMEOUT_S):
                head = await reader.readuntil(b"\r\n\r\n")
            destination, upstream_head = _request(head)
            upstream_reader, upstream_writer = await _open(destination, allow, resolve, connect)
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError, OSError):
            return
        except _Refused as refused:
            host, port = refused.destination or ("-", 0)
            logger.info("egress.refused host=%.255r port=%d status=%d", host, port, refused.status)
            body = f"{refused.reason}\n".encode()
            status = f"{refused.status} {PHRASES[refused.status]}"
            writer.write(
                f"HTTP/1.1 {status}\r\nContent-Type: text/plain\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                + body
            )
            with contextlib.suppress(OSError):
                await writer.drain()
            return
        if upstream_head is None:
            writer.write(b"HTTP/1.1 200 Connection established\r\n\r\n")
        else:
            upstream_writer.write(upstream_head)
        active = [asyncio.get_running_loop().time()]
        sending = asyncio.create_task(_pipe(reader, upstream_writer, active))
        try:
            await _pipe(upstream_reader, writer, active)
        finally:
            sending.cancel()
            upstream_writer.close()
    finally:
        writer.close()


async def serve_egress(
    path: Path,
    allow: frozenset[Destination] = frozenset(),
    *,
    limit: int = TUNNELS,
    resolve: Resolver = _resolve,
    connect: Connector = asyncio.open_connection,
) -> asyncio.Server:
    """Serve the egress proxy on the Unix socket `path` (the containers' `egress.sock`), with at
    most `limit` connections open at once. `allow` is `allowlist(HARNESS_POOL_EGRESS_ALLOW)`;
    `resolve` and `connect` are for tests."""
    held = 0

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal held
        if held >= limit:
            await refuse_busy(reader, writer)
            return
        held += 1
        try:
            await _handle(allow, resolve, connect, reader, writer)
        finally:
            held -= 1

    path.unlink(missing_ok=True)
    return await asyncio.start_unix_server(handle, path)
