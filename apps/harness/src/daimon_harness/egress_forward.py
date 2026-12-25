"""Loopback forwarder: a conversation container has no network, so tools reach the manager's
egress proxy through a TCP port on `lo` that pipes every connection to one Unix socket."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from pathlib import Path

#: The port tools find in their proxy variables.
EGRESS_PORT = 3128
CHUNK = 64 * 1024
HEAD_TIMEOUT_S = 30.0
#: Connections one conversation may hold open through the proxy at once.
TUNNELS = 64
#: The answer to a connection over a limit.
BUSY = (
    b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 21\r\n"
    b"Connection: close\r\n\r\ntoo many connections\n"
)
#: The answer to a connection to a host the turn may not reach.
NOT_ALLOWED = (
    b"HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nContent-Length: 17\r\n"
    b"Connection: close\r\n\r\nhost not allowed\n"
)
#: Whether a connection with this request head may go on.
Admits = Callable[[bytes], bool]


async def refuse_busy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Answer `BUSY` once the request head is read (for a second at most): closing a socket
    with unread data resets it, and the client would never see why."""
    with contextlib.suppress(OSError, ValueError, asyncio.IncompleteReadError, TimeoutError):
        async with asyncio.timeout(1):
            await reader.readuntil(b"\r\n\r\n")
    with contextlib.suppress(OSError):
        writer.write(BUSY)
        await writer.drain()
    writer.close()


async def pipe(source: asyncio.StreamReader, target: asyncio.StreamWriter) -> None:
    try:
        while data := await source.read(CHUNK):
            target.write(data)
            await target.drain()
        if target.can_write_eof():
            target.write_eof()
    except OSError:
        target.close()


async def forward_loopback(
    port: int,
    socket: Path,
    limit: int = TUNNELS,
    admits: Callable[[], Admits | None] = lambda: None,
) -> asyncio.Server:
    """Listen on 127.0.0.1:`port` and pipe each connection to `socket`, and nowhere else; at
    most `limit` at once, so one conversation cannot take the manager's file descriptors.
    `admits`, asked for each connection, gives the running turn's rule, None for no rule."""
    held = 0

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal held
        if held >= limit:
            await refuse_busy(reader, writer)
            return
        held += 1
        head = b""
        if (rule := admits()) is not None:
            with contextlib.suppress(
                OSError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError
            ):
                async with asyncio.timeout(HEAD_TIMEOUT_S):
                    head = await reader.readuntil(b"\r\n\r\n")
            if not head or not rule(head):
                held -= 1
                with contextlib.suppress(OSError):
                    writer.write(NOT_ALLOWED)
                    await writer.drain()
                writer.close()
                return
        try:
            upstream_reader, upstream_writer = await asyncio.open_unix_connection(socket)
        except OSError:
            held -= 1
            writer.close()
            return
        upstream_writer.write(head)
        try:
            await asyncio.gather(pipe(reader, upstream_writer), pipe(upstream_reader, writer))
        finally:
            held -= 1
            writer.close()
            upstream_writer.close()

    return await asyncio.start_server(handle, "127.0.0.1", port)
