"""Whether a send that Slack's SDK repeats by itself is still wanted after the SDK's wait.

The SDK sends a call again once the connection broke, or when Slack asked it to come back
later, which can be a minute. A process may have lost its messages meanwhile. So whoever asks
before a send says here what it asked, and the SDK asks the same right before it repeats.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar

import aiohttp
from slack_sdk.errors import SlackApiError
from slack_sdk.http_retry.async_handler import AsyncRetryHandler
from slack_sdk.http_retry.builtin_async_handlers import (
    AsyncConnectionErrorRetryHandler,
    AsyncRateLimitErrorRetryHandler,
)
from slack_sdk.http_retry.request import HttpRequest
from slack_sdk.http_retry.response import HttpResponse
from slack_sdk.http_retry.state import RetryState

#: How a call ends without an answer that says yes: Slack refused it or put it off, the
#: connection broke, or the time ran out, which is an OSError too.
CALL_ERRORS = (SlackApiError, aiohttp.ClientError, OSError)

_asks: ContextVar[Callable[[], bool] | None] = ContextVar("slack_send_wanted", default=None)


def still_wanted() -> bool:
    """What the innermost `only_while` asks; True where there is none."""
    asks = _asks.get()
    return asks is None or asks()


@contextmanager
def only_while(wanted: Callable[[], bool]) -> Iterator[None]:
    """Repeat no call made in this block once `wanted` says no. It then ends as its last try
    did, in one of `CALL_ERRORS`. The first try is the caller's to ask about, and so is whether
    the messages are still its own after such an end."""
    before = _asks.set(wanted)
    try:
        yield
    finally:
        _asks.reset(before)


class _Asking(AsyncRetryHandler):
    async def prepare_for_next_attempt_async(
        self,
        *,
        state: RetryState,
        request: HttpRequest,
        response: HttpResponse | None = None,
        error: Exception | None = None,
    ) -> None:
        await super().prepare_for_next_attempt_async(
            state=state, request=request, response=response, error=error
        )
        if not still_wanted():
            state.next_attempt_requested = False


class ConnectionErrorRetry(_Asking, AsyncConnectionErrorRetryHandler):
    """The SDK's default: one more try after a broken connection."""


class RateLimitRetry(_Asking, AsyncRateLimitErrorRetryHandler):
    """One more try after the wait that Slack asked for."""
