"""A network between a test and its database that can fall silent."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

from daimon.testing.db import build_test_engine, isolated_test_schema
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import NullPool, Pool


class Network:
    """The way to the database, where one connection can fall silent while others work.

    It does so at a statement chosen by `stall`: on the `request`, which the server gets only
    after `let_go`, on its `sync`, so that the server runs it and does not commit, or on the
    `answer`, once the server has run it. The client's hang-up
    reaches the server at once unless the connection is `severed`: then with the rest, late.

    `go_dark`, or a stall `everywhere`, silences all of it: every connection is severed, and a
    new one is accepted and never answered.
    """

    def __init__(self, host: str, port: int) -> None:
        self.target = host, port
        self.clients = 0  # not hung up yet
        self.opened = 0
        self.statement: Callable[[str], bool] | None = None
        self.at, self.severed = "", False
        self.everywhere = self.dark = False
        self.silent: set[asyncio.Event] = set()
        self.held, self.let_go = asyncio.Event(), asyncio.Event()

    def stall(
        self,
        statement: Callable[[str], bool],
        at: str,
        *,
        severed: bool = False,
        everywhere: bool = False,
    ) -> None:
        self.statement, self.at, self.severed = statement, at, severed
        self.everywhere = everywhere

    def go_dark(self) -> None:
        self.dark = self.severed = True
        for silent in self.silent:
            silent.set()
        self.held.set()

    async def serve(self, client: asyncio.StreamReader, answers: asyncio.StreamWriter) -> None:
        self.clients += 1
        self.opened += 1
        if self.dark:
            await self._never_answer(client, answers)
            return
        silent = asyncio.Event()  # this connection's answers are held back
        self.silent.add(silent)
        replies, server = await asyncio.open_connection(*self.target)
        backwards = asyncio.create_task(self._answers(replies, answers, silent))
        unsent: list[bytes] = []
        through = True
        last = False  # the stalled statement is still on its way to the server

        async def later() -> None:
            nonlocal through
            await self.let_go.wait()
            server.write(b"".join(unsent))
            through = True

        rest = asyncio.create_task(later())
        try:
            async for statement, message in self._messages(client):
                runs = self.at != "sync" or message[:1] == b"B"  # not when it is only prepared
                if self.statement is not None and self.statement(statement) and runs:
                    self.statement = None
                    silent.set()
                    self.held.set()
                    through = last = self.at != "request"
                    if self.everywhere:
                        self.go_dark()
                if self.dark and not last:
                    through = self.let_go.is_set()
                if silent.is_set() and message[:1] == b"S" and self.at == "sync":
                    through = self.let_go.is_set()
                if through:
                    server.write(message)
                else:
                    unsent.append(message)
                if silent.is_set() and message[:1] == b"S":  # the end of the stalled statement
                    through, last = self.let_go.is_set(), False
        finally:
            self.clients -= 1
            self.silent.discard(silent)
            if silent.is_set() and self.severed:
                await rest
            rest.cancel()
            server.close()
            await asyncio.gather(backwards, rest, return_exceptions=True)

    async def _never_answer(
        self, client: asyncio.StreamReader, answers: asyncio.StreamWriter
    ) -> None:
        hung_up, over = (
            asyncio.ensure_future(client.read()),
            asyncio.ensure_future(self.let_go.wait()),
        )
        await asyncio.wait({hung_up, over}, return_when=asyncio.FIRST_COMPLETED)
        self.clients -= 1
        answers.close()
        over.cancel()
        await asyncio.gather(hung_up, over, return_exceptions=True)

    async def _messages(self, client: asyncio.StreamReader) -> AsyncIterator[tuple[str, bytes]]:
        """Each protocol message, with the SQL where it runs a statement; until the hang-up."""
        prepared: dict[bytes, str] = {}
        started = False
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            while True:
                kind = await client.readexactly(1) if started else b""
                size = await client.readexactly(4)
                body = await client.readexactly(int.from_bytes(size) - 4)
                started = started or body[:4] == b"\x00\x03\x00\x00"  # not a request for TLS
                sql = ""
                if kind == b"P":
                    name, query, _ = body.split(b"\0", 2)
                    prepared[name] = query.decode()
                elif kind == b"B":
                    sql = prepared[body.split(b"\0", 2)[1]]
                elif kind == b"Q":
                    sql = body[:-1].decode()
                yield sql, kind + size + body

    async def _answers(
        self, source: asyncio.StreamReader, sink: asyncio.StreamWriter, silent: asyncio.Event
    ) -> None:
        with contextlib.suppress(ConnectionError):
            while data := await source.read(65536):
                if silent.is_set():
                    await self.let_go.wait()
                sink.write(data)
        sink.close()


@asynccontextmanager
async def through_a_network(
    direct: AsyncEngine, poolclass: type[Pool] = NullPool, **engine_kwargs: object
) -> AsyncIterator[tuple[Network, AsyncEngine]]:
    """A network to the database of `direct`, and an engine whose connections all take it."""
    schema = isolated_test_schema(direct)
    assert schema is not None and direct.url.host is not None
    path = Network(direct.url.host, direct.url.port or 5432)
    server = await asyncio.start_server(path.serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    url = direct.url.set(host="127.0.0.1", port=port).render_as_string(hide_password=False)
    engine = build_test_engine(url, schema, poolclass=poolclass, **engine_kwargs)
    try:
        yield path, engine
    finally:
        path.let_go.set()
        await engine.dispose()
        server.close()
