"""Reach sessions left behind in the deployment's previous Anthropic workspace.

Anthropic resources belong to the workspace that created them. When a
deployment moves to another workspace, every session created before the move
stays in the old one, and the current key gets a 404 for it.
`DAIMON_ANTHROPIC__LEGACY_API_KEY` is the old workspace's key. It is used only
for a session, or a session's file, that the current key cannot find, and only
to read it, settle its usage or delete it: never to run a turn.

Unset, the legacy client is None and every caller behaves exactly as before.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

import anthropic
from anthropic import AsyncAnthropic
from daimon.core.config import AnthropicSettings
from daimon.core.constants import MA_MAX_RETRIES


@asynccontextmanager
async def open_legacy_client(settings: AnthropicSettings) -> AsyncIterator[AsyncAnthropic | None]:
    """The previous workspace's client for the life of a process, or None when unset."""
    if settings.legacy_api_key is None:
        yield None
        return
    async with AsyncAnthropic(
        api_key=settings.legacy_api_key.get_secret_value(),
        base_url=str(settings.base_url),
        max_retries=MA_MAX_RETRIES,
    ) as client:
        yield client


async def with_legacy_fallback[C, T](
    primary: C,
    legacy: C | None,
    call: Callable[[C], Awaitable[T]],
) -> T:
    """`call` on the current client, then once on the legacy one after a 404.

    `C` is the client itself or something bound to it (a session's turn I/O).
    Only a 404 from both means the resource is gone: the legacy side's own
    `NotFoundError` propagates. Without a legacy client the first 404 does.
    """
    try:
        return await call(primary)
    except anthropic.NotFoundError:
        if legacy is None:
            raise
    return await call(legacy)
