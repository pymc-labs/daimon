"""Ask before each request that discord.py makes whether it may still go out.

discord.py waits for its rate limits, and repeats a request by itself after a rate limit or a
server error. What was asked before the send is old by then: the process can have lost its
messages, or a stop can have taken the promise back. `bot.py` gives every request of the client
`request_trace`, so `while_wanted` also covers what discord.py does on its own. The waiting and
the repeating stay discord.py's. A repeat inside aiohttp after a lost connection is not asked.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar

import aiohttp

import discord

__all__ = ["NoLongerWanted", "request_trace", "wanted_now", "while_wanted"]


class NoLongerWanted(discord.ClientException):
    """The request was not made: what it was for is over."""


def _always() -> bool:
    return True


_wanted: ContextVar[Callable[[], bool]] = ContextVar("discord_wanted", default=_always)


@contextmanager
def while_wanted(wanted: Callable[[], bool]) -> Iterator[None]:
    """Ask `wanted` in the step before each request made in here, besides what an enclosing
    block asks. A no raises `NoLongerWanted`, and the request is not made."""
    outer = _wanted.get()
    token = _wanted.set(lambda: outer() and wanted())
    try:
        yield
    finally:
        _wanted.reset(token)


def wanted_now() -> Callable[[], bool]:
    """What the next request would ask, for a write that is repeated later from elsewhere."""
    return _wanted.get()


def request_trace() -> aiohttp.TraceConfig:
    """What `discord.Client` takes as `http_trace`."""

    async def before(_session: object, _context: object, _params: object) -> None:
        if not _wanted.get()():
            raise NoLongerWanted("this is no longer to be sent")

    trace = aiohttp.TraceConfig()
    trace.on_request_start.append(before)
    return trace
