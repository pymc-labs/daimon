"""Discord's HTTP side on this machine, behind discord.py's own client.

`wired` logs a bot in to it. After that it answers the first requests with a rate limit or an error, so a
test sees what discord.py does by itself: its pauses and its repeats.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import discord.http
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from discord.http import Route


class Wire:
    """Fails with `failures` in turn and calls `then` after each; afterwards takes everything."""

    def __init__(self, bot: discord.Client) -> None:
        self.bot = bot
        self.asked: list[str] = []
        self.at: list[float] = []
        self.failures: list[int] = []
        self.then: Callable[[], None] = lambda: None
        #: Awaited before each answer, once the request is here. The login is answered at once.
        self.hold: Callable[[], Awaitable[None]] | None = None
        #: A 429 then stands for a limit of the whole client, for this long.
        self.global_s: float | None = None
        #: How long by method, where that differs.
        self.global_by: dict[str, float] = {}

    async def answer(self, request: web.Request) -> web.Response:
        # Without `Via`, or with another content type, discord.py takes a 429 for a ban.
        headers, status, body = {"Via": "1.1 discord"}, 200, dict[str, object](id="5")
        if not request.path.endswith("/users/@me"):
            self.asked.append(request.method)
            self.at.append(asyncio.get_running_loop().time())
            if self.hold is not None:
                await self.hold()
            if self.failures:
                status = self.failures.pop(0)
                pause_s = self.global_by.get(request.method, self.global_s)
                body = {"retry_after": 0.01 if pause_s is None else pause_s}
                body["global"] = pause_s is not None
                if pause_s is not None:  # Discord's header has whole seconds, rounded up.
                    whole = str(math.ceil(pause_s))
                    headers |= {"X-RateLimit-Global": "true", "Retry-After": whole}
                self.then()
        return web.Response(
            body=json.dumps(body).encode(),
            status=status,
            content_type="application/json",
            headers=headers,
        )

    async def send(self, *_: object, **__: object) -> Any:
        await self.ask("POST")
        return SimpleNamespace(id=5)

    async def react(self, _emoji: str) -> None:
        await self.ask("PUT")

    async def edit(self, *_: object, **__: object) -> None:
        await self.ask("PATCH")

    async def ask(self, method: str, channel_id: int = 5) -> None:
        # discord.py counts its limits by route: by method and by channel.
        route = Route(method, "/channels/{channel_id}/messages", channel_id=channel_id)
        await self.bot.http.request(route)


@asynccontextmanager
async def wired(bot: discord.Client, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Wire]:
    async def sleep(delay: float) -> None:
        # Its pause after a server error is cut short.
        await asyncio.sleep(0.01 if delay >= 1 else delay)  # sleep-ok: stands in for discord.py's

    wire, app = Wire(bot), web.Application()
    app.router.add_route("*", "/{path:.*}", wire.answer)
    async with TestServer(app) as server:
        monkeypatch.setattr(Route, "BASE", str(server.make_url("")).rstrip("/"))
        monkeypatch.setattr(
            discord.http, "asyncio", SimpleNamespace(**(vars(asyncio) | {"sleep": sleep}))
        )
        await bot.http.static_login("token")
        try:
            yield wire
        finally:
            await bot.http.close()
