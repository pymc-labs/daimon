"""Open discord.py's gate when a global rate limit is over, whoever gives up meanwhile.

On a global 429 discord.py closes a gate at which the client's next requests wait, sleeps in the
request that was limited, and opens the gate again. If that request is cancelled during the
sleep, as by a time limit around it, nothing may ever open the gate. So once the bot has logged
in, its gate also opens by itself, when the last of the pauses that Discord asked for is over.
discord.py alone opens it when the first of two is. During the login itself the gate is
discord.py's own.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Callable
from contextvars import ContextVar

import aiohttp

from discord.http import HTTPClient
from discord.types.user import User

__all__ = ["GlobalPause", "end_pauses_on_time", "pause_asked_s"]

#: The pause where the gate was closed for a 429 without a usable time.
_FALLBACK_S = 60.0

#: What the latest 429 asked the running task to wait. discord.py closes the gate in that task.
_asked_s: ContextVar[float] = ContextVar("discord_pause_asked_s", default=_FALLBACK_S)


def pause_asked_s(body: bytes) -> float:
    """How long the gate stays closed if discord.py closes it for this 429: its `retry_after`. The
    fallback does not change how long discord.py itself sleeps."""
    try:
        asked = float(json.loads(body)["retry_after"])
    except (ValueError, TypeError, KeyError, OverflowError):
        return _FALLBACK_S
    return asked if math.isfinite(asked) else _FALLBACK_S


class GlobalPause(asyncio.Event):
    """discord.py's gate. `clear` begins a pause of `asked_s()`; the gate opens when the last one
    is over. There is one deadline, which only moves later: the timer of an earlier one finds
    another deadline and does nothing."""

    def __init__(self, asked_s: Callable[[], float] = _asked_s.get) -> None:
        super().__init__()
        self._asked_s = asked_s
        super().set()
        self._until = -math.inf

    def clear(self) -> None:
        super().clear()
        loop = asyncio.get_running_loop()
        self._until = max(self._until, loop.time() + self._asked_s())
        loop.call_at(self._until, self._end, self._until)

    def set(self) -> None:
        """discord.py slept through one pause. A longer one may be left: then its timer opens."""
        if asyncio.get_running_loop().time() >= self._until:
            super().set()

    def _end(self, until: float) -> None:
        if until == self._until:  # Else a pause that ends later began since.
            super().set()


def end_pauses_on_time(http: HTTPClient) -> None:
    """Give `http` such a gate each time it has logged in. To be called before it does."""

    async def told(_session: object, _context: object, end: aiohttp.TraceRequestEndParams) -> None:
        # Only the bot's own requests to the API: a file's download does not touch the gate.
        if end.response.status == 429 and "Authorization" in end.headers:
            # The response keeps its body, which discord.py decodes next.
            _asked_s.set(pause_asked_s(await end.response.read()))

    async def static_login(token: str) -> User:
        user = await HTTPClient.static_login(http, token)
        http._global_over = GlobalPause()  # pyright: ignore[reportPrivateUsage]
        return user  # pyright: ignore[reportReturnType]

    trace = http.http_trace or aiohttp.TraceConfig()
    trace.on_request_end.append(told)
    http.http_trace = trace
    http.static_login = static_login  # type: ignore[method-assign]
