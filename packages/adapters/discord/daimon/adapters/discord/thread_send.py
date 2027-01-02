"""Archive-safe thread message sending for Discord."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import structlog
from daimon.adapters.discord.post_transport import DiscordPostTransport

import discord

log = structlog.get_logger()


async def safe_thread_send(
    thread: discord.Thread,
    content: str | None = None,
    *,
    view: discord.ui.View | discord.ui.LayoutView | None = None,
    transport: DiscordPostTransport | None = None,
    reference: discord.MessageReference | None = None,
    allowed_mentions: discord.AllowedMentions | None = None,
    before_retry: Callable[[], Awaitable[bool]] | None = None,
) -> discord.Message:
    """Send to thread; un-archive and retry if thread is archived.

    `before_retry` is asked once the thread is open again, and a False raises the first error:
    the thread, its rules or this process can have changed while Discord reopened it.
    """
    args = (content,) if content is not None else ()
    kwargs: dict[str, Any] = {}
    if view is not None:
        kwargs["view"] = view
    if reference is not None:
        kwargs["reference"] = reference
    if allowed_mentions is not None:
        kwargs["allowed_mentions"] = allowed_mentions
    try:
        if transport is not None:
            return await transport.send(*args, **kwargs)
        return await thread.send(*args, **kwargs)
    except discord.HTTPException as exc:
        if exc.code == 50083:  # Thread is archived
            await thread.edit(archived=False)
            log.debug("thread_unarchived", thread_id=thread.id)
            if before_retry is not None and not await before_retry():
                raise
            return await thread.send(*args, **kwargs)
        raise
