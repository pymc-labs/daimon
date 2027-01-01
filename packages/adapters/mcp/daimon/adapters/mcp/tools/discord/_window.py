"""`read_window`: permitted messages in some channels and their threads over a time window, whole
or not at all, for a routine or a workflow that reads what happened since its last run."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
from typing import Any, Final, Literal

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import ChannelReadPolicy
from daimon.adapters.mcp.tools._untrusted import UntrustedResult
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    _require_discord_identity,  # pyright: ignore[reportPrivateUsage]
    _require_guild_channel,  # pyright: ignore[reportPrivateUsage]
    _require_guild_id,  # pyright: ignore[reportPrivateUsage]
    _resolve_channel,  # pyright: ignore[reportPrivateUsage]
    _resolve_member,  # pyright: ignore[reportPrivateUsage]
    rest_client,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._read import (
    _sealed_thread_named,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._visibility import (
    _bot_read_error,  # pyright: ignore[reportPrivateUsage]
    _BotReadPermissionCheck,  # pyright: ignore[reportPrivateUsage]
    _check_history_permission,  # pyright: ignore[reportPrivateUsage]
    _check_view_permission,  # pyright: ignore[reportPrivateUsage]
    _history_allowed,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.own_tools import RETRY_HINT
from daimon.core.stores.execution_grants import execution_is_active
from fastmcp.exceptions import ToolError
from pydantic import BaseModel

MAX_CHANNELS: Final = 20
MAX_MESSAGES: Final = 5000
MAX_BYTES: Final = 4 << 20
NO_INTENT: Final = "Daimon's bot has no message content access, so it can't read a window."
RUN_ENDED: Final = "This routine's run has ended, so it reads nothing more. Nothing was done."
#: A private thread is never read: a window holds what its channels' readers all see.
_PUBLIC_THREADS: Final = (discord.ChannelType.public_thread, discord.ChannelType.news_thread)
TOO_MUCH: Final = (
    f"The window holds over {MAX_MESSAGES} messages or {MAX_BYTES >> 20} MiB. Read a shorter one."
)


class WindowChannel(BaseModel):
    id: str
    name: str


class WindowThread(BaseModel):
    id: str
    parent: str
    name: str


class WindowMessage(BaseModel):
    id: str
    channel: str
    #: The thread's channel, for a message in a thread.
    parent: str | None
    author: str
    #: The author's server nickname when Discord sent one, else their display name.
    author_name: str
    bot: bool
    webhook: bool
    type: str
    forwarded: bool
    #: The channel of the message this one replies to or forwards.
    reply_channel: str | None
    at: str
    content: str


class Window(UntrustedResult):
    until: str
    channels: list[WindowChannel]
    threads: list[WindowThread]
    messages: list[WindowMessage]


def _row(m: discord.Message, parent: str | None) -> WindowMessage:
    ref = m.reference
    forwarded = ref is not None and ref.type is discord.MessageReferenceType.forward
    snapshots = m.message_snapshots if forwarded else []
    return WindowMessage(
        id=str(m.id),
        channel=str(m.channel.id),
        parent=parent,
        author=str(m.author.id),
        author_name=m.author.display_name,
        bot=m.author.bot,
        webhook=m.webhook_id is not None,
        type=m.type.name,
        forwarded=forwarded,
        reply_channel=str(ref.channel_id) if ref is not None and ref.channel_id else None,
        at=m.created_at.isoformat(),
        content=m.content or "\n".join(s.content for s in snapshots),
    )


async def walk_window(
    parents: Sequence[Any],
    active: Callable[[], Awaitable[Sequence[Any]]],
    may_read: Callable[[Any], bool],
    *,
    since: datetime,
    until: datetime,
    exclude: frozenset[str],
    threads: bool,
    read_policy: ChannelReadPolicy,
    bot_read_status: Callable[[Any, Any | None], Awaitable[str | None]],
) -> Window:
    """Permitted messages in `parents` and, with `threads`, their public threads that `may_read`
    allows, in `[since, until)`, oldest first. An excluded channel's threads are left out too.
    Active threads are listed before and after the archive walk, so one archived meanwhile is
    not missed. Any failed page raises: there is no partial window."""
    ids = {str(p.id) for p in parents if str(p.id) not in exclude}
    found: dict[str, Any] = {}
    if threads:
        for t in await active():
            found[str(t.id)] = t
        for parent in parents:
            if str(parent.id) in exclude or not hasattr(parent, "archived_threads"):
                continue
            try:
                async for t in parent.archived_threads(limit=None):
                    if t.archive_timestamp < since:
                        break  # newest archived first: the rest ended before the window
                    found[str(t.id)] = t
            except discord.Forbidden as exc:
                missing = await bot_read_status(parent, None)
                raise _bot_read_error(parent, missing_history=missing != "view") from exc
        for t in await active():
            found[str(t.id)] = t
    kept = [
        t
        for i, t in found.items()
        if str(t.parent_id) in ids
        and i not in exclude
        and t.type in _PUBLIC_THREADS
        and discord.utils.snowflake_time(t.id) < until
        and may_read(t)
    ]
    messages: list[WindowMessage] = []
    # Discord's times are whole milliseconds, so ask from the first id of `since`'s millisecond
    # to the last of `until`'s; the check below keeps the period exact.
    after = discord.Object(id=max(0, discord.utils.time_snowflake(since) - 1))
    before = until + timedelta(milliseconds=1)
    size = 0
    count = 0
    places = [(p, None) for p in parents if str(p.id) not in exclude]
    parents_by_id = {str(p.id): p for p in parents}
    for place, parent in [*places, *((t, str(t.parent_id)) for t in kept)]:
        saw_message = False
        parent_room = parents_by_id[parent] if parent is not None else None
        try:
            async for m in place.history(limit=None, after=after, before=before, oldest_first=True):
                saw_message = True
                if m.created_at < since or m.created_at >= until:
                    continue
                row = _row(m, parent)
                size += len(row.model_dump_json())
                count += 1
                if count > MAX_MESSAGES or size > MAX_BYTES:
                    raise ToolError(TOO_MUCH)
                if _sealed_thread_named(m, read_policy, parent_id=str(place.id)) is not None:
                    continue
                if row.forwarded:
                    row = row.model_copy(update={"content": ""})
                messages.append(row)
        except discord.Forbidden as exc:
            missing = await bot_read_status(place, parent_room)
            raise _bot_read_error(place, missing_history=missing != "view") from exc
        if not saw_message and (missing := await bot_read_status(place, parent_room)):
            raise _bot_read_error(place, missing_history=missing == "history")
    messages.sort(key=lambda r: (r.at, int(r.id)))
    return Window(
        until=until.isoformat(),
        channels=[WindowChannel(id=str(p.id), name=p.name) for p in parents],
        threads=[WindowThread(id=str(t.id), parent=str(t.parent_id), name=t.name) for t in kept],
        messages=messages,
    )


def thread_allowed(
    thread: Any,  # noqa: ANN401 - a discord.Thread
    parents: Sequence[Any],
    member: discord.Member,
    read_policy: ChannelReadPolicy,
) -> bool:
    """A public thread whose parent the caller may read, as the read policy allows."""
    parent = next(p for p in parents if p.id == thread.parent_id)
    return thread.type in _PUBLIC_THREADS and read_policy.allows(
        str(thread.id),
        str(parent.id),
        caller_checked=_history_allowed(parent, member),
        public_thread=True,
    )


def _when(value: str, name: Literal["since", "until"]) -> datetime:
    try:
        at = datetime.fromisoformat(value)
    except ValueError:
        raise ToolError(f"{name} must be an ISO 8601 time") from None
    if at.tzinfo is None:
        raise ToolError(f"{name} needs a time zone, like 2026-01-01T00:00:00Z")
    return at


async def require_live_run(runtime: McpRuntime, auth: AuthIdentity) -> None:
    """Refuse a routine's credential once its fire is over: only the running fire reads a
    window, as an Action step's credential serves only its running step."""
    if auth.routine_id is None:
        return
    if auth.execution_id is not None:
        async with runtime.session_factory() as session:
            if await execution_is_active(
                session, auth.tenant_id, auth.routine_id, auth.execution_id
            ):
                return
    raise ToolError(RUN_ENDED)


async def _read_window_impl(  # pyright: ignore[reportUnusedFunction]
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channels: list[str],
    since: str,
    until: str,
    exclude: list[str],
    threads: bool,
    read_policy: ChannelReadPolicy,
) -> Window:
    """`walk_window` as the caller: each channel needs their View and History and the bot's
    own read; the bot needs message content."""
    start, end = _when(since, "since"), _when(until, "until")
    if not 0 < len(channels) <= MAX_CHANNELS:
        raise ToolError(f"Name 1 to {MAX_CHANNELS} channels")
    if start >= end:
        raise ToolError("since must be before until")
    user = _require_discord_identity(auth)
    guild_id = _require_guild_id(auth)
    async with rest_client(_require_bot_token(runtime)) as c:
        flags = (await c.application_info()).flags
        if not (flags.gateway_message_content or flags.gateway_message_content_limited):
            raise ToolError(NO_INTENT)
        guild, member = await _resolve_member(c, guild_id, user)
        parents: list[Any] = []
        for channel_id in dict.fromkeys(channels):
            channel = _require_guild_channel(await _resolve_channel(c, channel_id), guild_id)
            if isinstance(channel, discord.Thread) or not isinstance(
                channel, discord.abc.Messageable
            ):
                raise ToolError(f"{channel_id} is not a channel with messages")
            _check_view_permission(channel, member)
            read_policy.require(str(channel.id), caller_checked=_history_allowed(channel, member))
            _check_history_permission(channel, member)
            parents.append(channel)

        try:
            window = await walk_window(
                parents,
                guild.active_threads,
                lambda t: thread_allowed(t, parents, member, read_policy),
                since=start,
                until=end,
                exclude=frozenset(exclude),
                threads=threads,
                read_policy=read_policy,
                bot_read_status=_BotReadPermissionCheck(guild).missing,
            )
        except discord.Forbidden as exc:
            raise _bot_read_error(channels[0]) from exc
        except discord.HTTPException as exc:
            raise ToolError(f"Discord failed a page of the window. {RETRY_HINT}") from exc
        await read_policy.record_reach(runtime)
    return window
