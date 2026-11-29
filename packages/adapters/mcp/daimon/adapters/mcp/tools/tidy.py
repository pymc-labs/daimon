"""Channel tidy tools: edit_message, delete_message, delete_reply, archive_thread,
delete_thread.

Registered beside the channel tools, with the same per-platform dispatch.
Teams has edit_message, delete_message and delete_reply only. Rules: ``tools/_tidy.py``.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._outbound import render_edit
from daimon.adapters.mcp.tools._tidy import TidyResult
from daimon.adapters.mcp.tools.discord._tidy import (
    _archive_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _delete_message_impl,  # pyright: ignore[reportPrivateUsage]
    _delete_reply_impl,  # pyright: ignore[reportPrivateUsage]
    _delete_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _edit_message_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.slack._tidy import (
    _slack_delete_message_impl,  # pyright: ignore[reportPrivateUsage]
    _slack_delete_reply_impl,  # pyright: ignore[reportPrivateUsage]
    _slack_delete_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _slack_edit_message_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.teams._tidy import (
    _teams_delete_message_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_delete_reply_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_edit_message_impl,  # pyright: ignore[reportPrivateUsage]
)
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError

# Each dispatch below is the whole of a tidy tool after its auth: every front that
# edits or deletes a post calls the same one, so each runs the same steps in order.


async def edit_message_for(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    message_id: str,
    content: str,
    origin_context_id: str | None,
    read_old: Callable[[str | None], None] | None = None,
    read_new: Callable[[str], None] | None = None,
) -> TidyResult:
    """Render the new text through the edit gate, then edit on the caller's platform.

    `read_old` gets the text before the edit where the platform gives it back; Teams
    does not, so it is never called there. `read_new` gets the text the edit sent, as
    rendered: a person who asked never to be tagged is named, not pinged.
    """
    content = await render_edit(runtime, auth, content, place=channel_id)
    if auth.platform == "teams":
        result = await _teams_edit_message_impl(
            runtime,
            auth,
            channel_id=channel_id,
            message_id=message_id,
            content=content,
            origin_context_id=origin_context_id,
        )
    else:
        impl = _slack_edit_message_impl if auth.platform == "slack" else _edit_message_impl
        result = await impl(
            runtime,
            auth,
            channel_id=channel_id,
            message_id=message_id,
            content=content,
            origin_context_id=origin_context_id,
            read_old=read_old,
        )
    if read_new is not None:
        read_new(content)
    return result


async def delete_message_for(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    message_id: str,
    origin_context_id: str | None,
) -> TidyResult:
    impl = (
        _teams_delete_message_impl
        if auth.platform == "teams"
        else _slack_delete_message_impl
        if auth.platform == "slack"
        else _delete_message_impl
    )
    return await impl(
        runtime,
        auth,
        channel_id=channel_id,
        message_id=message_id,
        origin_context_id=origin_context_id,
    )


async def delete_reply_for(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    message_id: str,
    origin_context_id: str | None,
) -> TidyResult:
    impl = (
        _teams_delete_reply_impl
        if auth.platform == "teams"
        else _slack_delete_reply_impl
        if auth.platform == "slack"
        else _delete_reply_impl
    )
    return await impl(
        runtime,
        auth,
        channel_id=channel_id,
        message_id=message_id,
        origin_context_id=origin_context_id,
    )


async def archive_thread_for(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    thread_id: str,
    origin_context_id: str | None,
    tool_name: str = "archive_thread",
    archived: bool = True,
    read_old: Callable[[bool], None] | None = None,
) -> TidyResult:
    """Archive, or with `archived=False` reopen, through the same chain."""
    if auth.platform != "discord":
        raise ToolError(f"{tool_name} isn't available here")
    return await _archive_thread_impl(
        runtime,
        auth,
        thread_id=thread_id,
        origin_context_id=origin_context_id,
        archived=archived,
        read_old=read_old,
    )


async def delete_thread_for(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    thread_id: str,
    origin_context_id: str | None,
    teams_refusal: str = (
        "delete_thread isn't available here; delete your own posts with delete_message"
    ),
    shared_root_alone: bool = False,
    check_part: Callable[[str], Awaitable[None]] | None = None,
) -> TidyResult:
    """`shared_root_alone`: on Slack, a thread someone else replied in loses just its root,
    as the message delete takes it, instead of being refused. `check_part` is called with
    the older tool that will run (`delete_thread`, or `delete_message` for that root),
    once that is known and before anything is deleted, and refuses by raising."""
    if auth.platform == "teams":
        raise ToolError(teams_refusal)
    if auth.platform == "slack":
        return await _slack_delete_thread_impl(
            runtime,
            auth,
            thread_id=thread_id,
            origin_context_id=origin_context_id,
            shared_root_alone=shared_root_alone,
            check_part=check_part,
        )
    if check_part is not None:
        await check_part("delete_thread")
    return await _delete_thread_impl(
        runtime, auth, thread_id=thread_id, origin_context_id=origin_context_id
    )


def register_tidy_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def edit_message(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        message_id: str,
        content: str,
        origin_context_id: str | None = None,
    ) -> TidyResult:
        """Replace the text of a message you posted.

        Use it to correct or update your own post instead of posting again.
        Your own posts are those you sent with send_message or create_thread
        and, where the chat shows them, your chat replies and status cards (a status
        card's embed is replaced by the new text). A person's message, another
        agent's or another bot's is refused. A reply or card is refused while
        its turn is still running, and unless the person asking started that
        turn, opened the thread, or is an admin. channel_id is where the message is,
        as send_message or a read tool returned it (the thread id for a message in a
        thread; the channel id with message_id as the message ts; or the
        conversation_id with the activity_id send_message returned). Pass this
        turn's origin_context_id. Limited to 10 edits or deletes per turn and
        40 per hour. Refused in protected channels, channels you may not post
        in, sealed channels outside their own conversations and the support
        escalation channel.
        """
        return await edit_message_for(
            runtime,
            await _auth(ctx),
            channel_id=channel_id,
            message_id=message_id,
            content=content,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def delete_message(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        message_id: str,
        origin_context_id: str | None = None,
    ) -> TidyResult:
        """Delete one message you posted: one part of a reply, or one card.

        Use it only when asked for a specific message. A reply often spans
        several messages plus status, notice and controls cards; to remove
        "your reply" or "your last reply", use delete_reply. The same rules
        as edit_message: only your own posts and replies, pass
        origin_context_id, the same limits and the same refused channels.
        """
        return await delete_message_for(
            runtime,
            await _auth(ctx),
            channel_id=channel_id,
            message_id=message_id,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def delete_reply(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        message_id: str,
        origin_context_id: str | None = None,
    ) -> TidyResult:
        """Delete a whole reply of yours: every message of it and its cards.

        Use it when asked to delete "your reply" or "your last reply". Pass
        any one message of the reply; its text messages and its status,
        notice and controls cards all go, or every part of one routine
        result. A send_message post is a reply of one message. Each deletion
        takes the rules and limits of delete_message, checked before the
        first; a limit or failure stops with how many were deleted and how
        many are left. Pass origin_context_id.
        """
        return await delete_reply_for(
            runtime,
            await _auth(ctx),
            channel_id=channel_id,
            message_id=message_id,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def archive_thread(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        thread_id: str,
        origin_context_id: str | None = None,
    ) -> TidyResult:
        """Archive a Discord thread you opened, with create_thread or from a mention.

        Its messages stay readable and a new post reopens it. Use it for a
        finished or abandoned thread of yours that others wrote in. A thread
        opened from someone's mention can be archived only when that person
        or an admin asks. The thread you are answering in is archived
        when your turn ends (action "archive_scheduled"), so say it will be
        archived rather than that it is. Pass origin_context_id.
        """
        return await archive_thread_for(
            runtime, await _auth(ctx), thread_id=thread_id, origin_context_id=origin_context_id
        )

    @mcp.tool(tags={"discord", "slack"})  # pyright: ignore[reportArgumentType]
    async def delete_thread(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        thread_id: str,
        origin_context_id: str | None = None,
    ) -> TidyResult:
        """Remove your own messages from a thread you opened.

        A thread from create_thread or from a mention (the latter only when the
        person who mentioned you or an admin asks); your posts, replies and status
        cards go, except the running turn's and replies to someone the person asking
        cannot speak for. The thread and everyone else's messages stay; a thread
        with other people's replies may be refused. Reads at most 50 messages.
        Each deletion is checked, audited and counted against the 10 per turn
        and 40 per hour limits. A refusal stops with the number deleted.
        thread_id is the thread id as turn_controls or create_thread gives it.
        Pass this turn's origin_context_id.
        """
        return await delete_thread_for(
            runtime, await _auth(ctx), thread_id=thread_id, origin_context_id=origin_context_id
        )
