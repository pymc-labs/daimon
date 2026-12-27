"""Discord channel and thread permission checks."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import require_channel_writable
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.core.authz import Place
from daimon.core.channel_visibility import create_thread_refusal, send_refusal
from daimon.core.discord_rest import classify_discord_member_404
from fastmcp.exceptions import ToolError


def _check_view_permission(  # pyright: ignore[reportUnusedFunction]
    channel: discord.abc.GuildChannel | discord.Thread, member: discord.Member
) -> None:
    # Admins and owners bypass channel overrides; in REST-only mode guild.owner
    # is unreliable, so check guild_permissions.administrator directly.
    if member.guild_permissions.administrator:
        return
    if not channel.permissions_for(member).view_channel:
        raise ToolError("missing view_channel permission")


def _check_history_permission(  # pyright: ignore[reportUnusedFunction]
    channel: discord.abc.GuildChannel | discord.Thread, member: discord.Member
) -> None:
    """Refuse unless the member may read the channel's earlier messages.

    Discord's Read Message History: without it a member sees only messages
    posted while they look, so no tool reads earlier ones for them. Watches
    and the Discord commands apply the same rule. A thread takes it from its
    parent, so cache the parent first (`_ensure_thread_parent_cached`).
    """
    if member.guild_permissions.administrator:
        return
    if not channel.permissions_for(member).read_message_history:
        raise ToolError("missing read_message_history permission")


def _history_allowed(  # pyright: ignore[reportUnusedFunction]
    channel: discord.abc.GuildChannel | discord.Thread, member: discord.Member
) -> bool:
    """`_check_history_permission` as a yes or no: the evidence for own-DM reach."""
    try:
        _check_history_permission(channel, member)
    except ToolError:
        return False
    return True


def _bot_read_error(  # pyright: ignore[reportUnusedFunction]
    channel: discord.abc.GuildChannel | discord.Thread | str,
    *,
    missing_history: bool = False,
) -> ToolError:
    """Explain a Discord bot permission denial without exposing an HTTP error."""
    label = f"#{channel.name}" if not isinstance(channel, str) else f"#{channel}"
    verb = "read" if missing_history else "view"
    return ToolError(
        f"daimon's Discord role can't {verb} {label}; a server admin can grant "
        "View Channel and Read Message History"
    )


async def _bot_lacks_read_permission(  # pyright: ignore[reportUnusedFunction]
    guild: discord.Guild, channel: discord.abc.GuildChannel | discord.Thread
) -> str | None:
    """Check the bot's actual role permissions after an empty read."""
    return await _BotReadPermissionCheck(guild).missing(channel)


class _BotReadPermissionCheck:
    """One bot member and one permission decision per parent room in a window."""

    def __init__(self, guild: discord.Guild) -> None:
        self.guild = guild
        self.bot: discord.Member | None = None
        self.rooms: dict[int, str | None] = {}

    async def missing(
        self,
        channel: discord.abc.GuildChannel | discord.Thread,
        parent: discord.abc.GuildChannel | None = None,
    ) -> str | None:
        room_id = (
            parent.id
            if parent is not None
            else (channel.parent_id if isinstance(channel, discord.Thread) else channel.id)
        )
        if room_id in self.rooms:
            return self.rooms[room_id]
        me = self.guild._state.user  # pyright: ignore[reportPrivateUsage]
        if me is None:
            return None
        if self.bot is None:
            self.bot = await self.guild.fetch_member(me.id)
        room = parent or (
            await _ensure_thread_parent_cached(channel)
            if isinstance(channel, discord.Thread)
            else channel
        )
        perms = room.permissions_for(self.bot)
        missing = (
            "view"
            if not perms.view_channel
            else ("history" if not perms.read_message_history else None)
        )
        self.rooms[room.id] = missing
        return missing


def _check_send_permission(  # pyright: ignore[reportUnusedFunction]
    channel: discord.abc.GuildChannel | discord.Thread, member: discord.Member
) -> None:
    """Core's send rule (`channel_visibility.send_refusal`) on this member's permissions."""
    admin = member.guild_permissions.administrator
    bits = 0 if admin else channel.permissions_for(member).value
    if refusal := send_refusal(bits, admin=admin, thread=isinstance(channel, discord.Thread)):
        raise ToolError(refusal)


def _check_create_thread_permission(  # pyright: ignore[reportUnusedFunction]
    channel: discord.TextChannel | discord.ForumChannel, member: discord.Member
) -> None:
    """Core's thread creation rule (`channel_visibility.create_thread_refusal`): a forum or
    media post's starter is the post, so it needs only send; a text channel's thread also
    needs send in threads, as the starter is posted into it on the caller's behalf."""
    admin = member.guild_permissions.administrator
    bits = 0 if admin else channel.permissions_for(member).value
    forum = isinstance(channel, discord.ForumChannel)
    if refusal := create_thread_refusal(bits, admin=admin, forum=forum):
        raise ToolError(refusal)


def _check_rename_thread_permission(  # pyright: ignore[reportUnusedFunction]
    thread: discord.Thread, member: discord.Member, *, bot_user_id: int | None
) -> None:
    """Renaming someone else's thread is moderation, so it takes manage_threads
    exactly as Discord itself requires. A thread daimon opened for a chat is
    the caller's own conversation: being able to post in it is enough, and
    daimon, as the thread's owner, performs the edit on their behalf. Locked
    and archived are moderation state too, so they fall back to
    manage_threads even on daimon's threads. Requires the parent cached
    (``_ensure_thread_parent_cached``) first."""
    if member.guild_permissions.administrator:
        return
    perms = thread.permissions_for(member)
    if not perms.view_channel:
        raise ToolError("missing view_channel permission")
    if perms.manage_threads:
        return
    if bot_user_id is None or thread.owner_id != bot_user_id:
        raise ToolError(
            "missing manage_threads permission — only threads daimon opened can be "
            "renamed without it"
        )
    if thread.locked or thread.archived:
        raise ToolError("this thread is locked or archived — renaming it needs manage_threads")
    if not perms.send_messages_in_threads:
        raise ToolError("missing send_messages_in_threads permission")


def is_public_thread(channel: object) -> bool:
    """Discord's live word that this is a public thread (a forum post and an announcement
    thread included): it lies in its parent's room. A private thread is False."""
    return isinstance(channel, discord.Thread) and channel.type in (
        discord.ChannelType.public_thread,
        discord.ChannelType.news_thread,
    )


async def _ensure_thread_parent_cached(  # pyright: ignore[reportUnusedFunction]
    thread: discord.Thread,
) -> discord.TextChannel | discord.ForumChannel:
    """Fetch + cache the thread's parent channel when the REST-only client's
    guild channel cache doesn't have it. ``Thread.permissions_for`` raises
    ``ClientException('Parent channel not found')`` on an uncached parent, so
    every permission check on a thread must run through this first."""
    parent = thread.parent  # cached iff guild._add_channel was called
    if parent is not None:
        return parent
    if thread.parent_id is None:  # pyright: ignore[reportUnnecessaryComparison]  # runtime safety: deleted parent
        raise ToolError("thread parent channel not found")
    try:
        fetched = await thread.guild.fetch_channel(thread.parent_id)
    except (discord.NotFound, discord.Forbidden) as e:
        raise ToolError("thread parent channel not found or inaccessible") from e
    if not isinstance(fetched, (discord.TextChannel, discord.ForumChannel)):
        raise ToolError("thread parent is not a text channel")
    thread.guild._add_channel(fetched)  # pyright: ignore[reportPrivateUsage]
    return fetched


async def _check_thread_view(  # pyright: ignore[reportUnusedFunction]
    c: discord.Client,
    thread: discord.Thread,
    member: discord.Member,
    user_id: str,
    *,
    in_thread: Callable[[], Awaitable[bool]] | None = None,
) -> None:
    """Caller may view a thread iff they can view the parent channel; private
    threads additionally require manage_threads or thread membership. `in_thread`
    answers membership when the caller already asks Discord for it."""
    if member.guild_permissions.administrator:
        return
    parent = await _ensure_thread_parent_cached(thread)
    perms = parent.permissions_for(member)
    if not perms.view_channel:
        raise ToolError("missing view_channel permission")
    if thread.type is discord.ChannelType.private_thread and not perms.manage_threads:
        if in_thread is not None:
            if not await in_thread():
                raise ToolError("missing view_channel permission")
            return
        if not await _is_thread_member(thread, int(user_id)):
            raise ToolError("missing view_channel permission")


async def _is_thread_member(thread: discord.Thread, user_id: int) -> bool:
    """Check thread membership, leaving an inconclusive 404 retryable."""
    try:
        await thread.fetch_member(user_id)
    except discord.NotFound as exc:
        if exc.status == 404 and exc.code == 10003:  # The thread was deleted.
            return False
        if classify_discord_member_404(exc.status, {"code": exc.code}) == "not_member":
            return False
        raise ToolFailedForNow(
            "Daimon couldn't check your Discord thread membership. Try again."
        ) from exc
    return True


async def _require_discord_channel_writable(  # pyright: ignore[reportUnusedFunction]
    runtime: McpRuntime,
    auth: AuthIdentity,
    channel: discord.abc.GuildChannel | discord.Thread,
    *,
    origin: Place | None = None,
) -> None:
    """The tenant write guard for a Discord target: the channel, the parent of a
    thread, and the category either sits in. A thread whose parent can't be
    resolved is refused by ``_ensure_thread_parent_cached``. Call after the
    caller-permission check; admins get no bypass here."""
    if isinstance(channel, discord.Thread):
        parent = await _ensure_thread_parent_cached(channel)
        await require_channel_writable(
            runtime,
            auth,
            channel_id=str(channel.id),
            parent_channel_id=str(parent.id),
            category_id=str(parent.category_id) if parent.category_id is not None else None,
            origin=origin,
        )
        return
    category_id = channel.category_id
    await require_channel_writable(
        runtime,
        auth,
        channel_id=str(channel.id),
        category_id=str(category_id) if category_id is not None else None,
        origin=origin,
    )
