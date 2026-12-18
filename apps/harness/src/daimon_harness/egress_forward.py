"""Loopback forwarder: a conversation container has no network, so tools reach the manager's
egress proxy through a TCP port on `lo` that pipes every connection to one Unix socket."""

from __future__ import annotations

import asyncio
from pathlib import Path

#: The port tools find in their proxy variables.
EGRESS_PORT = 3128
CHUNK = 64 * 1024


async def _pipe(source: asyncio.StreamReader, target: asyncio.StreamWriter) -> None:
    try:
        while data := await source.read(CHUNK):
            target.write(data)
            await target.drain()
        if target.can_write_eof():
            target.write_eof()
    except OSError:
        target.close()


async def forward_loopback(port: int, socket: Path) -> asyncio.Server:
    """Listen on 127.0.0.1:`port` and pipe each connection to `socket`, and nowhere else."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            upstream_reader, upstream_writer = await asyncio.open_unix_connection(socket)
        except OSError:
            writer.close()
            return
        try:
            await asyncio.gather(_pipe(reader, upstream_writer), _pipe(upstream_reader, writer))
        finally:
            writer.close()
            upstream_writer.close()

    return await asyncio.start_server(handle, "127.0.0.1", port)
