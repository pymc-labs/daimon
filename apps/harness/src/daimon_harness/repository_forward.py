"""Repository access without the token: git in the tool home reaches a granted repository
through this loopback forwarder, which runs as the service and adds the repository's token
upstream. No file, variable or process a tool can read ever holds it."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import ipaddress
import re
import secrets
import ssl
from collections.abc import Awaitable, Callable, Mapping
from urllib.parse import urlsplit

from .egress_forward import TUNNELS, pipe, refuse_busy
from .runtime import tool_env

Connect = Callable[[str, int], Awaitable[tuple[asyncio.StreamReader, asyncio.StreamWriter]]]
HEAD_TIMEOUT_S = 30
CAPABILITY = 32  # hex characters
#: What git asks of a repository over HTTP; only these carry the token.
GIT_PATH = re.compile(
    r"(?:\.git)?/(?:info/refs|git-upload-pack|git-receive-pack|HEAD"
    r"|objects(?:/[0-9A-Za-z][0-9A-Za-z._-]*)+)"
)
DROPPED = {b"host", b"connection", b"keep-alive", b"proxy-connection", b"proxy-authorization"}
# A head line holds printable ASCII only: a bare LF or CR could start a second request upstream
# that carries the token added after it.
LINE = re.compile(rb"[\x20-\x7e]*")


def answer(status: str) -> bytes:
    return f"HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode()


async def open_upstream(host: str, port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """TLS to `host:port` the way a tool's git would go: through the tools' proxy, if any."""
    env, context = tool_env(), ssl.create_default_context()
    proxy = env.get("https_proxy") or env.get("HTTPS_PROXY")
    names = (env.get("no_proxy") or env.get("NO_PROXY") or "").split(",")
    skip = [name.strip().lstrip(".") for name in names if name.strip()]
    if not proxy or "*" in skip or any(host == name or host.endswith("." + name) for name in skip):
        return await asyncio.open_connection(host, port, ssl=context)
    address = urlsplit(proxy)
    reader, writer = await asyncio.open_connection(address.hostname, address.port or 80)
    writer.write(f"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n".encode())
    if (await reader.readuntil(b"\r\n\r\n")).split(b" ", 2)[1:2] != [b"200"]:
        writer.close()
        raise OSError("the proxy refused the repository host")
    await writer.start_tls(context, server_hostname=host)
    return reader, writer


class RepositoryForwarder:
    """Each granted repository gets a random capability, `http://127.0.0.1:<port>/<capability>`,
    that git uses in its place for the turn; the turn's end revokes it."""

    def __init__(self, connect: Connect = open_upstream, limit: int = TUNNELS) -> None:
        self.connect, self.limit, self.held = connect, limit, 0
        self.grants: dict[str, tuple[str, str, str]] = {}  # capability: turn, repository, token
        self.server: asyncio.Server | None = None
        self.starting = asyncio.Lock()

    async def grant(self, turn_id: str, tokens: Mapping[str, str]) -> dict[str, str]:
        """For each repository URL, the forwarder URL git should use instead."""
        self.revoke(turn_id)
        if not tokens:
            return {}
        async with self.starting:
            if self.server is None:
                self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        port = self.server.sockets[0].getsockname()[1]
        bases: dict[str, str] = {}
        for url, token in tokens.items():
            capability = secrets.token_hex(CAPABILITY // 2)
            self.grants[capability] = (turn_id, url.removesuffix(".git"), token)
            bases[url] = f"http://127.0.0.1:{port}/{capability}"
        return bases

    def revoke(self, turn_id: str) -> None:
        for capability, (owner, _, _) in list(self.grants.items()):
            if owner == turn_id:
                del self.grants[capability]

    def close(self) -> None:
        if self.server is not None:
            self.server.close()

    def rewrite(self, head: bytes, peer: tuple[str, int]) -> tuple[str, int, bytes] | None:
        """The upstream host, port and request head for a request from `peer`; None refuses it.

        The token is added only for git's own paths under the granted repository, so another
        repository whose URL starts with the same text is reached without it."""
        line, *fields = lines = head.removesuffix(b"\r\n\r\n").split(b"\r\n")
        if not all(LINE.fullmatch(each) for each in lines):
            return None
        method, target, version = line.split(b" ")
        path, _, query = target.decode("ascii").partition("?")
        grant = self.grants.get(path[1 : CAPABILITY + 1]) if path[:1] == "/" else None
        if not ipaddress.ip_address(peer[0]).is_loopback or grant is None:
            return None
        repository, rest = urlsplit(grant[1]), path[CAPABILITY + 1 :]
        host, port = repository.hostname or "", repository.port or 443
        upstream = repository.path + rest + ("?" + query if query else "")
        signed = GIT_PATH.fullmatch(rest) is not None
        dropped = DROPPED | ({b"authorization"} if signed else set[bytes]())
        kept = [field for field in fields if field.split(b":")[0].strip().lower() not in dropped]
        if signed:
            secret = base64.b64encode(f"x-access-token:{grant[2]}".encode())
            kept.append(b"Authorization: Basic " + secret)
        kept += [f"Host: {repository.netloc}".encode(), b"Connection: close"]
        start = b" ".join([method, upstream.encode(), version])
        return host, port, b"\r\n".join([start, *kept, b"", b""])

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.held >= self.limit:
            await refuse_busy(reader, writer)
            return
        self.held += 1
        upstream: asyncio.StreamWriter | None = None
        try:
            async with asyncio.timeout(HEAD_TIMEOUT_S):
                head = await reader.readuntil(b"\r\n\r\n")
            if (request := self.rewrite(head, writer.get_extra_info("peername"))) is None:
                writer.write(answer("404 Not Found"))
                return
            host, port, data = request
            try:
                upstream_reader, upstream = await self.connect(host, port)
            except OSError:
                writer.write(answer("502 Bad Gateway"))
                return
            upstream.write(data)
            sending = asyncio.create_task(pipe(reader, upstream))
            await pipe(upstream_reader, writer)
            sending.cancel()
        except (OSError, ValueError, EOFError, asyncio.LimitOverrunError, TimeoutError):
            pass
        finally:
            self.held -= 1
            with contextlib.suppress(OSError):
                await writer.drain()
            writer.close()
            if upstream is not None:
                upstream.close()
