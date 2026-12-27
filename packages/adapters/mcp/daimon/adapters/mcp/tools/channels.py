"""Shared channel MCP tools with per-platform dispatch.

One registration serves every platform: ``auth.platform == "slack"`` routes to
``tools/slack/`` impls, ``"teams"`` to ``tools/teams/``, anything else to
``tools/discord/`` impls (which raise their own identity errors for non-discord
callers). Slack-unsupported tools raise a uniform ToolError.
"""

from __future__ import annotations

import difflib
import re
from dataclasses import dataclass
from typing import Annotated

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import (
    OPEN_READ_POLICY,
    ChannelReadPolicy,
    list_running_origins,
    load_read_policy,
)
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._outbound import (
    MessageDraft,
    OutgoingPost,
    ReachApproved,
    ThreadDraft,
    approve_reach_impl,
    is_media,
    prepare_posts,
    refuse_dm_to_opted_out,
)
from daimon.adapters.mcp.tools._outbound import any_media_upload as _any_media_upload
from daimon.adapters.mcp.tools.direct_messages import DirectMessageResult, send_direct_message_impl
from daimon.adapters.mcp.tools.discord import (
    ChannelRow,
    DisplayIdentityRow,
    MessageRow,
    ParsedLink,
    ReadChannelResult,
    ReadThreadResult,
    SearchResult,
    ThreadRow,
    _create_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _get_message_impl,  # pyright: ignore[reportPrivateUsage]
    _list_channels_impl,  # pyright: ignore[reportPrivateUsage]
    _list_threads_impl,  # pyright: ignore[reportPrivateUsage]
    _list_visible_threads_impl,  # pyright: ignore[reportPrivateUsage]
    _parse_link_impl,  # pyright: ignore[reportPrivateUsage]
    _read_channel_impl,  # pyright: ignore[reportPrivateUsage]
    _read_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _rename_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _search_messages_impl,  # pyright: ignore[reportPrivateUsage]
    _send_message_impl,  # pyright: ignore[reportPrivateUsage]
    _set_display_identity_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._window import (
    Window,
    _read_window_impl,  # pyright: ignore[reportPrivateUsage]
    require_live_run,
)
from daimon.adapters.mcp.tools.own_tool_texts import POST_INPUTS, POST_TEXT
from daimon.adapters.mcp.tools.slack._models import (
    SlackChannelResult,
    SlackChannelRow,
    SlackMessageRow,
    SlackParsedLink,
    SlackSearchResult,
    SlackThreadResult,
)
from daimon.adapters.mcp.tools.slack._parse_link import (
    _slack_parse_link_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.slack._read import (
    _slack_get_message_impl,  # pyright: ignore[reportPrivateUsage]
    _slack_list_channels_impl,  # pyright: ignore[reportPrivateUsage]
    _slack_read_channel_impl,  # pyright: ignore[reportPrivateUsage]
    _slack_read_thread_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.slack._search import (
    _slack_search_messages_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.slack._send import (
    _slack_create_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _slack_send_message_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.teams._models import (
    TeamsChannelResult,
    TeamsChannelRow,
    TeamsParsedLink,
    TeamsReadMessage,
    TeamsSearchResult,
    TeamsThreadResult,
    TeamsThreadRow,
)
from daimon.adapters.mcp.tools.teams._read import (
    _teams_get_message_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_list_channels_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_list_threads_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_parse_link_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_read_channel_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_read_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_search_messages_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.teams._send import (
    GROUP_CHAT_REFUSED,
    TeamsMessageRow,
    TeamsReplacedFile,
    _teams_create_thread_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_replace_file_impl,  # pyright: ignore[reportPrivateUsage]
    _teams_send_message_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.outbound.reach import ReachPlan
from daimon.core.teams_threads import is_group_chat
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

_PAGE_WITH_CURSOR = (
    "before isn't accepted here: pass next_cursor from the previous result as cursor"
)
_PAGE_WITH_BEFORE = (
    "cursor isn't accepted here: pass next_before from the previous result as before"
)


def _slack_unsupported(tool_name: str) -> ToolError:
    raise ToolError(f"{tool_name} isn't available here yet")


async def _read_policy(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None
) -> ChannelReadPolicy:
    # Teams reads a private or shared channel only from inside it, so its
    # origin is resolved even when nothing is sealed.
    read = await load_read_policy(
        runtime,
        auth,
        origin_context_id=origin_context_id,
        resolve_without_seals=auth.platform == "teams",
    )
    if auth.platform != "teams":
        return read
    if read.origin is not None:
        in_group_chat = is_group_chat(read.origin.parent_channel_id)
    elif read.hold is not None:
        in_group_chat = is_group_chat(read.hold.channel_id)
    else:
        # A signed session grant still identifies a group-chat execution when
        # the model omits its origin, as `_held_origin` identifies its hold.
        in_group_chat = read.origin_place is None and any(
            is_group_chat(origin.parent_channel_id)
            for origin in await list_running_origins(runtime, auth)
        )
    if in_group_chat:
        raise ToolError(GROUP_CHAT_REFUSED)
    return read


async def _send_one(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    content: str,
    files: tuple[list[dict[str, str]] | None, list[str] | None],
) -> MessageRow | SlackMessageRow | TeamsMessageRow:
    """Send one already-rendered message on the caller's platform."""
    attachments, file_handles = files
    if auth.platform == "teams":
        return await _teams_send_message_impl(
            runtime,
            auth,
            channel_id=channel_id,
            content=content,
            attachments=attachments,
            file_handles=file_handles,
        )
    if auth.platform == "slack":
        return await _slack_send_message_impl(
            runtime,
            auth,
            channel_id=channel_id,
            content=content,
            attachments=attachments,
            file_handles=file_handles,
            read_policy=(
                await _read_policy(runtime, auth, None)
                if attachments or auth.hold is not None
                else OPEN_READ_POLICY
            ),
        )
    return await _send_message_impl(
        runtime,
        auth,
        channel_id=channel_id,
        content=content,
        attachments=attachments,
        file_handles=file_handles,
    )


async def send_messages(
    runtime: McpRuntime,
    auth: AuthIdentity,
    drafts: list[MessageDraft],
    *,
    plan: ReachPlan | None,
    attachments: list[dict[str, str]] | None,
    file_handles: list[str] | None,
) -> list[MessageRow | SlackMessageRow | TeamsMessageRow]:
    """Render, count and send `drafts` in order; files go with the first one only.

    Every front that posts messages calls this, so each runs the same steps.
    """
    media = any(is_media(a.get("filename", "")) for a in attachments or []) or bool(
        file_handles and await _any_media_upload(runtime, auth, file_handles)
    )
    rendered = await prepare_posts(
        runtime,
        auth,
        [
            OutgoingPost(text=d.content, place=d.channel_id, media=media and i == 0)
            for i, d in enumerate(drafts)
        ],
        plan=plan,
    )
    rows: list[MessageRow | SlackMessageRow | TeamsMessageRow] = []
    for i, (draft, post) in enumerate(zip(drafts, rendered, strict=True)):
        files = (attachments, file_handles) if i == 0 else (None, None)
        rows.append(
            await _send_one(
                runtime, auth, channel_id=draft.channel_id, content=post.text, files=files
            )
        )
    return rows


async def create_threads(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    drafts: list[ThreadDraft],
    plan: ReachPlan | None,
) -> list[ThreadRow | SlackMessageRow | TeamsMessageRow]:
    """Render, count and open one thread per draft in `channel_id`, in order."""
    rendered = await prepare_posts(
        runtime,
        auth,
        [OutgoingPost(text=d.content, place=channel_id, new_thread=True) for d in drafts],
        plan=plan,
    )
    rows: list[ThreadRow | SlackMessageRow | TeamsMessageRow] = []
    for draft, post in zip(drafts, rendered, strict=True):
        if auth.platform == "slack":
            row = await _slack_create_thread_impl(
                runtime, auth, channel_id=channel_id, content=post.text
            )
        elif auth.platform == "teams":
            row = await _teams_create_thread_impl(
                runtime, auth, channel_id=channel_id, content=post.text
            )
        else:
            row = await _create_thread_impl(
                runtime, auth, channel_id=channel_id, name=draft.name, content=post.text
            )
        rows.append(row)
    return rows


async def rename_thread_on_platform(
    runtime: McpRuntime, auth: AuthIdentity, *, thread_id: str, name: str, tool_name: str
) -> ThreadRow:
    """Rename a Discord thread; Slack has no thread titles. `tool_name` names the refusal."""
    if auth.platform == "slack":
        raise _slack_unsupported(tool_name)
    return await _rename_thread_impl(runtime, auth, thread_id=thread_id, name=name)


@dataclass(frozen=True)
class Place:
    """A channel or thread, as the send tools take it (`channel_id`), and its name if known."""

    id: str
    name: str | None = None


_SLACK_ID = re.compile(r"[CDG][A-Z0-9]{2,}(:[0-9]+\.[0-9]+)?")
# A Discord link to a channel or thread (`/G/C`, `/G/P/threads/T`) or to a message
# (`/G/C/M`), and nothing after it but a query or fragment.
_DISCORD_PLACE_LINK = re.compile(
    r"https?://(?:ptb\.|canary\.)?discord(?:app)?\.com/channels/(\d+)/(\d+)"
    r"(?:/threads/(\d+)|/(\d+))?/?(?:[?#].*)?"
)
#: The kinds of Discord channel a message can be posted to.
_POSTABLE_DISCORD = frozenset({"text", "news", "forum"})
#: The kinds of Slack conversation a name can mean.
_NAMED_SLACK = frozenset({"public_channel", "private_channel"})
_NOT_A_PLACE = (
    "That link names no channel, thread or message Daimon can post to. Give the channel "
    "or thread by name, id or link. Nothing was done."
)


def _is_id(platform: str | None, text: str) -> bool:
    if platform == "slack":
        return _SLACK_ID.fullmatch(text) is not None
    if platform == "teams":
        return text.startswith("19:")
    return text.isdigit()


def _place_from_link(auth: AuthIdentity, url: str) -> Place:
    """The channel or thread a link points at, in the form the send tools take: a
    thread's link is that thread, and a message's link is where the message is (on Slack
    and Teams, its thread)."""
    if auth.platform == "slack":
        slack = _slack_parse_link_impl(url)
        return Place(f"{slack.channel_id}:{slack.thread_ts or slack.message_ts}")
    if auth.platform == "teams":
        teams = _teams_parse_link_impl(url)
        thread = teams.thread_id or (teams.message_id if teams.link_type == "message" else None)
        return Place(f"{teams.channel_id};messageid={thread}" if thread else teams.channel_id)
    match = _DISCORD_PLACE_LINK.fullmatch(url)
    if match is None:
        raise ToolError(_NOT_A_PLACE)
    guild, channel, thread, _message = match.groups()
    if auth.external_id is not None and guild != auth.external_id:
        raise ToolError("That link is to another server. Nothing was done.")
    # A message lives in the channel or thread its link names first.
    return Place(thread or channel)


async def _named_places(runtime: McpRuntime, auth: AuthIdentity) -> list[tuple[str, str]]:
    """(id, name) of every channel and named thread here the caller may post in."""
    read_policy = await _read_policy(runtime, auth, None)
    if auth.platform == "slack":
        rows = await _slack_list_channels_impl(runtime, auth, read_policy)
        return [(r.id, r.name) for r in rows if r.type in _NAMED_SLACK]
    if auth.platform == "teams":
        return [(r.id, r.name) for r in await _teams_list_channels_impl(runtime, auth, read_policy)]
    channels = await _list_channels_impl(runtime, auth, read_policy)
    threads = await _list_visible_threads_impl(runtime, auth, read_policy)
    return [(r.id, r.name) for r in channels if r.type in _POSTABLE_DISCORD] + [
        (t.id, t.name) for t in threads
    ]


async def _place_by_name(runtime: McpRuntime, auth: AuthIdentity, name: str) -> Place:
    """The one channel or thread here called `name` that the caller may post in; else
    the candidates. Channels and threads are matched together."""
    rows = await _named_places(runtime, auth)
    matches = [(id_, n) for id_, n in rows if n.casefold() == name.casefold()]
    if len(matches) == 1:
        return Place(matches[0][0], matches[0][1])
    if matches:
        listed = ", ".join(f"#{n} ({id_})" for id_, n in matches)
        raise ToolError(
            f'More than one channel or thread here is called "#{name}": {listed}. '
            "Give its id or link. Nothing was done."
        )
    near = difflib.get_close_matches(name, [n for _, n in rows], n=5, cutoff=0.5)
    hint = f" Closest: {', '.join(f'#{n}' for n in near)}." if near else ""
    raise ToolError(
        f'No channel or thread here you can see is called "#{name}".{hint} Nothing was done.'
    )


async def resolve_place(runtime: McpRuntime, auth: AuthIdentity, to: str) -> Place:
    """A channel or thread given by name ("#general"), id or link, as the send tools take
    it. A name matches the channels the caller may see; none or several matches refuse,
    naming the candidates. Every tool that takes a place by name calls this."""
    text = to.strip()
    if text.startswith(("http://", "https://")):
        return _place_from_link(auth, text)
    if _is_id(auth.platform, text):
        return Place(text)
    return await _place_by_name(runtime, auth, text.removeprefix("#"))


class PostResult(BaseModel):
    """Where a post landed. `place` is written as `send_message` takes a channel id; a new
    thread also gives its `parent` channel. `fix_post` and `delete_post` take `message`."""

    place: str
    parent: str | None = None
    to_name: str | None = None
    message: str | None = None
    link: str | None = None


def _discord_link(auth: AuthIdentity, channel_id: str, message_id: str | None = None) -> str | None:
    if auth.external_id is None:
        return None
    tail = f"/{message_id}" if message_id else ""
    return f"https://discord.com/channels/{auth.external_id}/{channel_id}{tail}"


async def post_for(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    to: str,
    text: str,
    new_thread: str | None,
    files: list[str] | None,
    plan: ReachPlan | None,
) -> PostResult:
    """`post`: a message, or a new thread, at a place given by name, id or link, through the
    same steps as `send_message` and `create_thread`."""
    place = await resolve_place(runtime, auth, to)
    # Read as `candidate_old_names` reads it: an empty title opens no thread.
    if not new_thread:
        [sent] = await send_messages(
            runtime,
            auth,
            [MessageDraft(channel_id=place.id, content=text)],
            plan=plan,
            attachments=None,
            file_handles=files,
        )
        if isinstance(sent, MessageRow):
            message, link = sent.id, _discord_link(auth, sent.channel_id, sent.id)
        elif isinstance(sent, SlackMessageRow):
            message, link = sent.ts, None
        else:
            message, link = sent.activity_id, None
        return PostResult(place=place.id, to_name=place.name, message=message, link=link)
    if files:
        raise ToolError(
            "A new thread opens with text only. Open it, then post the files into it with "
            "`to` set to the thread the answer names. Nothing was done."
        )
    [opened] = await create_threads(
        runtime,
        auth,
        channel_id=place.id,
        drafts=[ThreadDraft(name=new_thread, content=text)],
        plan=plan,
    )
    if isinstance(opened, ThreadRow):
        # A Discord thread is a channel: its id is the place, and no message id is
        # given, so `delete_post` is never handed the thread for its first message.
        thread, message, link = opened.id, None, _discord_link(auth, opened.id)
    elif isinstance(opened, SlackMessageRow):
        thread, message, link = f"{place.id}:{opened.ts}", opened.ts, None
    else:
        thread, message, link = opened.conversation_id, opened.activity_id, None
    return PostResult(place=thread, parent=place.id, to_name=place.name, message=message, link=link)


def register_channel_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def send_direct_message(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, recipient_id: str, content: str, plan: ReachPlan | None = None
    ) -> DirectMessageResult:
        """Privately message one human member of the current workspace.

        ``plan`` counts everything this reply posts outside this conversation: threads,
        places and people; a DM to anyone but the requester needs it.
        A person who asked never to be tagged is not messaged on someone else's
        request; say so rather than retrying.

        Pass a user ID exactly as turn_controls or a read tool gives it, not a
        channel or mention. Both sender and recipient must still belong to this
        tenant, and the message arrives in the recipient's private chat with daimon.
        Tenant policy may disable delivery or restrict recipients to an allowlist.
        Plain text only, up to 19000 characters, split into bounded messages. Returns
        all delivery IDs; a partial failure states how many messages were already
        sent, so do not blindly resend the whole message. No attachments or
        cross-tenant messages.
        """
        auth = await _auth(ctx)
        await refuse_dm_to_opted_out(runtime, auth, recipient_id)
        [post] = await prepare_posts(
            runtime, auth, [OutgoingPost(text=content, place=recipient_id)], plan=plan
        )
        return await send_direct_message_impl(
            runtime, auth, recipient_id=recipient_id, content=post.text
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def list_channels(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str | None = None
    ) -> list[ChannelRow] | list[SlackChannelRow] | list[TeamsChannelRow]:
        """List the channels here that you can view.

        From inside a confidential channel (its own agent, or origin_context_id
        placing this turn there) only that channel is listed. Where channels belong
        to a group, each row names it. A group appears once daimon has seen activity
        in it since being added.
        """
        auth = await _auth(ctx)
        read_policy = await _read_policy(runtime, auth, origin_context_id)
        if auth.platform == "slack":
            return await _slack_list_channels_impl(runtime, auth, read_policy)
        if auth.platform == "teams":
            return await _teams_list_channels_impl(runtime, auth, read_policy)
        return await _list_channels_impl(runtime, auth, read_policy)

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def read_channel(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        limit: int = 50,
        before: str | None = None,
        cursor: str | None = None,
        origin_context_id: str | None = None,
    ) -> ReadChannelResult | SlackChannelResult | TeamsChannelResult:
        """Read channel messages, oldest-first, with pagination metadata.

        For threads use read_thread. Pass channel_id as turn_controls or
        list_channels gives it (``parent_channel_id`` for the current channel). At
        most 200 messages per call, and a smaller page may come back; where posts
        carry replies you get up to 50 posts with their replies, ordered by latest
        activity. To read older ones, pass the result's next_cursor as cursor, or its
        next_before as before; the other parameter is rejected. A private 1:1 chat
        cannot be read back.

        A channel the workspace sealed is readable only from a conversation inside
        it: pass this turn's origin_context_id when reading one. Private and shared
        channels can need it too; a refusal says so.
        """
        auth = await _auth(ctx)
        read_policy = await _read_policy(runtime, auth, origin_context_id)
        # MCP clients often send "" for an optional param they mean to omit —
        # treat it as absent, not as the wrong platform's cursor.
        before = before or None
        cursor = cursor or None
        if auth.platform == "teams":
            if before is not None:
                raise ToolError(_PAGE_WITH_CURSOR)
            return await _teams_read_channel_impl(
                runtime,
                auth,
                channel_id=channel_id,
                limit=limit,
                cursor=cursor,
                read_policy=read_policy,
            )
        if auth.platform == "slack":
            if before is not None:
                raise ToolError(_PAGE_WITH_CURSOR)
            return await _slack_read_channel_impl(
                runtime,
                auth,
                channel_id=channel_id,
                limit=limit,
                cursor=cursor,
                read_policy=read_policy,
            )
        if cursor is not None:
            raise ToolError(_PAGE_WITH_BEFORE)
        return await _read_channel_impl(
            runtime,
            auth,
            channel_id=channel_id,
            limit=limit,
            before=before,
            read_policy=read_policy,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def read_thread(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        thread_id: str,
        limit: int = 50,
        before: str | None = None,
        origin_context_id: str | None = None,
        cursor: str | None = None,
    ) -> ReadThreadResult | SlackThreadResult | TeamsThreadResult:
        """Read messages from a thread, oldest-first.

        Pass thread_id exactly as turn_controls, list_threads or parse_link gives
        it. Returns the root and the newest replies, at most 200 messages per call
        with the root included (fewer where a limit applies); a limit below 2 still
        reads the root and one reply. To read older ones, pass the result's
        next_cursor as cursor, or its next_before as before; the other parameter is
        rejected. Threads under a sealed channel need origin_context_id, as
        read_channel does.
        """
        auth = await _auth(ctx)
        read_policy = await _read_policy(runtime, auth, origin_context_id)
        before = before or None
        cursor = cursor or None
        if auth.platform == "teams":
            if before is not None:
                raise ToolError(_PAGE_WITH_CURSOR)
            return await _teams_read_thread_impl(
                runtime,
                auth,
                thread_id=thread_id,
                limit=limit,
                cursor=cursor,
                read_policy=read_policy,
            )
        if auth.platform == "slack":
            if before is not None:
                raise ToolError(_PAGE_WITH_CURSOR)
            return await _slack_read_thread_impl(
                runtime,
                auth,
                thread_id=thread_id,
                limit=limit,
                cursor=cursor,
                read_policy=read_policy,
            )
        if cursor is not None:
            raise ToolError(_PAGE_WITH_BEFORE)
        return await _read_thread_impl(
            runtime,
            auth,
            thread_id=thread_id,
            limit=limit,
            before=before,
            read_policy=read_policy,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def get_message(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        message_id: str,
        origin_context_id: str | None = None,
    ) -> MessageRow | SlackMessageRow | TeamsReadMessage:
        """Fetch a single message by channel and message id.

        Pass the ids as turn_controls or a read tool gives them. A reply is addressed
        under its thread: use the thread id as channel_id. Sealed channels need
        origin_context_id, as read_channel does.
        """
        auth = await _auth(ctx)
        read_policy = await _read_policy(runtime, auth, origin_context_id)
        if auth.platform == "teams":
            return await _teams_get_message_impl(
                runtime,
                auth,
                channel_id=channel_id,
                message_id=message_id,
                read_policy=read_policy,
            )
        if auth.platform == "slack":
            return await _slack_get_message_impl(
                runtime,
                auth,
                channel_id=channel_id,
                message_id=message_id,
                read_policy=read_policy,
            )
        return await _get_message_impl(
            runtime,
            auth,
            channel_id=channel_id,
            message_id=message_id,
            read_policy=read_policy,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def read_window(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channels: list[str],
        since: str,
        until: str,
        exclude: list[str] | None = None,
        threads: bool = True,
        origin_context_id: str | None = None,
    ) -> Window:
        """Read permitted messages from since up to (not including) until, oldest first.

        Only for a scheduled routine's run or a workflow's Action step, never a chat.
        Takes up to 20 channel ids and ISO 8601 times with a time zone. With threads, it
        also reads each thread under them, active or archived, that you can open; exclude
        names channels or threads to leave out. Returns the whole window or fails: never
        part of it. Sealed thread notices and forwarded text are withheld. An unreadable
        channel or public thread fails the window. It fails over 5,000 messages or 4 MiB,
        so read a shorter window. author_name is each author's name; write that, not the id.
        Discord only.
        """
        auth = await _auth(ctx)
        if auth.platform in ("slack", "teams"):
            raise _slack_unsupported("read_window")
        await require_live_run(runtime, auth)
        read_policy = await _read_policy(runtime, auth, origin_context_id)
        return await _read_window_impl(
            runtime,
            auth,
            channels=channels,
            since=since,
            until=until,
            exclude=exclude or [],
            threads=threads,
            read_policy=read_policy,
        )

    @mcp.tool(tags={"discord", "teams"})  # pyright: ignore[reportArgumentType]
    async def list_threads(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        origin_context_id: str | None = None,
    ) -> list[ThreadRow] | list[TeamsThreadRow]:
        """List active and archived public threads for a channel.

        Archived private threads are not listed. Where every post is a thread, this
        lists the 50 most recently active with their reply counts. Sealed channels
        need origin_context_id, as read_channel does.
        """
        auth = await _auth(ctx)
        if auth.platform == "slack":
            raise _slack_unsupported("list_threads")
        read_policy = await _read_policy(runtime, auth, origin_context_id)
        if auth.platform == "teams":
            return await _teams_list_threads_impl(
                runtime, auth, channel_id=channel_id, read_policy=read_policy
            )
        return await _list_threads_impl(
            runtime, auth, channel_id=channel_id, read_policy=read_policy
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def create_thread(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        name: str,
        content: str,
        plan: ReachPlan | None = None,
        batch: list[ThreadDraft] | None = None,
    ) -> (
        ThreadRow
        | SlackMessageRow
        | TeamsMessageRow
        | list[ThreadRow | SlackMessageRow | TeamsMessageRow]
    ):
        """Create a new thread and post content as its first message.

        ``plan`` counts everything this turn posts outside this conversation: threads,
        places and people tagged; posts here need none. Past the limit the call is
        refused until approve_reach returns approved. ``batch`` opens more threads in
        the same channel in one call, counted together; the result is then a list.

        ``content`` is required and becomes the thread's first message; a thread
        cannot open without one. ``name`` is the thread's title (1-100 characters)
        where threads have titles, and is ignored elsewhere. On a text channel this
        creates a PUBLIC thread; on a forum channel it creates a post. Pass
        channel_id as turn_controls gives it (``parent_channel_id``, no
        ``;messageid=``). Text only, and you must be a member of the channel.

        The result names the new thread. If it returns a ``conversation_id``, pass
        that as ``channel_id`` to send_message to reply in it. If it returns only a
        ``ts``, address the thread as the composite ``channel_id:ts`` in send_message
        and read_thread (e.g. a ``ts`` of ``1717171717.123456`` in channel
        ``C0123456789`` is ``C0123456789:1717171717.123456``).

        Only create a thread when the user asked for one. Refused in channels the
        workspace marked protected.
        """
        rows = await create_threads(
            runtime,
            await _auth(ctx),
            channel_id=channel_id,
            drafts=[ThreadDraft(name=name, content=content), *(batch or [])],
            plan=plan,
        )
        return rows if batch else rows[0]

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def rename_thread(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        thread_id: str,
        name: str,
    ) -> ThreadRow:
        """Rename a Discord thread; ``name`` is the new title (1-100 characters).

        Use when the user asks to rename or retitle a thread, including the
        one you are chatting in — ``thread_id`` is the thread's channel id.
        Anyone who can post in a thread daimon opened may rename it; other
        threads need Manage Threads.
        """
        return await rename_thread_on_platform(
            runtime, await _auth(ctx), thread_id=thread_id, name=name, tool_name="rename_thread"
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def set_display_identity(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        display_name: str | None = None,
        avatar_url: str | None = None,
        origin_context_id: str | None = None,
    ) -> DisplayIdentityRow:
        """Change how Daimon appears in this Discord server: its display name,
        its avatar, or both.

        Use when the user asks you to rename yourself or change your profile
        picture. ``display_name`` is the new nickname (1-32 characters).
        ``avatar_url`` is the URL of an image the user attached to a message
        (a cdn.discordapp.com or media.discordapp.net link); png, jpeg, gif
        and webp work. Both apply to the whole server: Discord has no
        per-channel identity, so tell the user when they asked for one
        channel. There is no reset yet: an empty ``display_name`` is treated
        as omitted, so a name cannot be cleared back to the default. Needs a
        server admin. Pass this turn's origin_context_id: a pinned agent, or a
        turn in a confidential channel, can't change it. Discord-only.
        """
        auth = await _auth(ctx)
        if auth.platform == "slack":
            raise _slack_unsupported("set_display_identity")
        # MCP clients often send "" for an optional param they mean to omit.
        return await _set_display_identity_impl(
            runtime,
            auth,
            display_name=display_name or None,
            avatar_url=avatar_url or None,
            origin_context_id=origin_context_id or None,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def parse_link(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        url: str,
    ) -> ParsedLink | SlackParsedLink | TeamsParsedLink:
        """Extract IDs from a channel or message link.

        - If link_type is "channel": use read_channel(channel_id)
        - If link_type is "message_or_thread": try read_thread(thread_id) first; if
          read_thread fails, it is a message: use get_message(channel_id, message_id)
        - If the result carries channel_id, a message ts and maybe a thread_ts, try
          read_thread(thread_id=f"{channel_id}:{thread_ts or message_ts}") first; if
          that fails, use get_message(channel_id, message_ts).
        - If a message link returns a thread_id, pass it to read_thread and
          get_message.
        """
        auth = await _auth(ctx)
        if auth.platform == "slack":
            return _slack_parse_link_impl(url)
        if auth.platform == "teams":
            return _teams_parse_link_impl(url)
        return _parse_link_impl(url, caller_guild_id=auth.external_id)

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def send_message(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        content: str,
        plan: ReachPlan | None = None,
        attachments: list[dict[str, str]] | None = None,
        file_handles: list[str] | None = None,
        batch: list[MessageDraft] | None = None,
    ) -> (
        MessageRow
        | SlackMessageRow
        | TeamsMessageRow
        | list[MessageRow | SlackMessageRow | TeamsMessageRow]
    ):
        """Post a message to a channel.

        ``plan`` counts everything this turn posts outside this conversation: threads,
        places and people tagged; posts here need none. Past the limit the call is
        refused until approve_reach returns approved. Tags become plain names for
        people who asked not to be tagged.
        ``batch`` sends more text messages, each to its own ``channel_id``, in the same
        call, counted together; files go with the first message only, and the result is
        then a list.

        For TEXT: only call this when the user explicitly asks you to send or
        post something to a channel. Do NOT call it to share results,
        summaries, or outputs unless the user specifically requested a post.
        Deliver text output in your reply instead.

        FILES follow the same rule. A file for the person in the chat you
        were invoked from goes in /mnt/session/outputs, and daimon attaches it
        to your reply after the turn; posting it into that thread with this tool
        delivers a duplicate. Use ``file_handles`` to post a file somewhere else you
        were asked to post, or from a scheduled routine, which has no reply, or
        a file from a cloud computer, which cannot reach /mnt/session/outputs.

        ``file_handles=[handle_id, ...]`` references a file daimon is
        holding: to post a file you made in your sandbox, call
        ``create_file_upload_url`` first and PUT the bytes to the URL it
        returns — never base64 a file into a tool argument. Where it is accepted,
        ``attachments=[{url, filename}]`` takes the file links the conversation or a
        read tool gave you (<=25 MiB each); other URLs are refused. Combined cap of
        10 files per message. Include a short caption: the text posts first, then
        files upload into that thread. If upload fails, the text remains posted;
        do not send it again. A refusal says what permission or setup is missing.

        ``channel_id`` is a channel or conversation id exactly as turn_controls or a
        read tool gives it: ``thread_id`` from turn_controls replies in the current
        thread. A thread can also be addressed as ``channel_id:thread_ts`` or
        ``<channel>;messageid=<root>``, the composite forms the read and create tools
        return. Content is sent as-is, nothing is escaped, and a too-long message is
        refused with its limit: split it across several calls. You must be a member
        of the channel or conversation. A group chat takes no files. Channels the
        workspace marked protected, and threads under them,
        refuse every post — tell the caller rather than retrying elsewhere
        unasked.
        """
        rows = await send_messages(
            runtime,
            await _auth(ctx),
            [MessageDraft(channel_id=channel_id, content=content), *(batch or [])],
            plan=plan,
            attachments=attachments,
            file_handles=file_handles,
        )
        return rows if batch else rows[0]

    @mcp.tool(name="post", description=POST_TEXT, tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def post(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        to: Annotated[str, Field(description=POST_INPUTS["to"])],
        text: Annotated[str, Field(description=POST_INPUTS["text"])],
        new_thread: Annotated[str | None, Field(description=POST_INPUTS["new_thread"])] = None,
        files: Annotated[list[str] | None, Field(description=POST_INPUTS["files"])] = None,
        plan: Annotated[ReachPlan | None, Field(description=POST_INPUTS["plan"])] = None,
    ) -> PostResult:
        return await post_for(
            runtime,
            await _auth(ctx),
            to=to,
            text=text,
            new_thread=new_thread,
            files=files,
            plan=plan,
        )

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def approve_reach(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        threads: int,
        places: int,
        people: int,
        where: str,
    ) -> ReachApproved:
        """Ask the person on a card before posting more widely than the turn's limit.

        Call it when a send or thread tool refuses with the limit. Pass the whole
        turn's counts and ``where`` naming the channels. The person sees one card;
        on Approve, post within those counts. On Cancel, or where no card can
        show, post nothing and offer one thread with a checklist instead. One card
        a turn is enough, so plan everything before asking.
        """
        plan = ReachPlan.from_args({"threads": threads, "places": places, "people": people})
        return await approve_reach_impl(runtime, await _auth(ctx), plan)

    @mcp.tool(tags={"teams"})  # pyright: ignore[reportArgumentType]
    async def replace_channel_file(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        link: str,
        version: str,
        file_handle: str,
        origin_context_id: str | None = None,
    ) -> TeamsReplacedFile:
        """Save an edited file over a Teams channel file as its new version.

        Use this when asked to update, fix or edit a file that is already in
        the channel's Files, instead of posting a renamed copy. Download the
        current file, edit it, stage the result with
        ``create_file_upload_url`` (PUT the bytes) and pass that
        ``file_handle``, of the same file type.

        ``link`` and ``version`` come together from where you downloaded the
        file: an ``[attachment]`` line or ``<attachment>`` element of this
        conversation, or a file of read_channel, read_thread or get_message.
        ``channel_id`` is this conversation's channel or thread id and
        ``origin_context_id`` this turn's, from turn_controls: only a file
        inside the Files folder of the channel this turn started in can be
        replaced, and you must be able to post there.

        SharePoint keeps every earlier version, so an edit can be restored.
        Refusals say what to do: a file changed since you read it is not
        overwritten (download it again and redo the edit); a file open in a
        desktop app is locked; a permission, retention policy or sensitivity
        label can block the write. Then post your version as a new file with
        send_message instead. If saving did not finish, read the channel
        before trying again: it may have been saved. Put the returned
        ``markdown`` line in your reply as it is: it opens the file in Office
        for the web. To replace it again, pass the returned ``link`` and
        ``version``.
        """
        auth = await _auth(ctx)
        if auth.platform != "teams":
            raise ToolError("replace_channel_file isn't available here")
        return await _teams_replace_file_impl(
            runtime,
            auth,
            channel_id=channel_id,
            link=link,
            version=version,
            file_handle=file_handle,
            origin_context_id=origin_context_id or None,
        )

    _VALID_AUTHOR_TYPES = frozenset({"user", "bot", "webhook"})
    _VALID_HAS = frozenset({"image", "video", "file", "sticker", "embed", "link", "poll", "sound"})

    @mcp.tool(tags={"discord", "slack", "teams"})  # pyright: ignore[reportArgumentType]
    async def search_messages(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        content: str | None = None,
        channel_ids: list[str] | None = None,
        author_ids: list[str] | None = None,
        author_types: list[str] | None = None,
        mentions: list[str] | None = None,
        has: list[str] | None = None,
        limit: int = 25,
        offset: int = 0,
        origin_context_id: str | None = None,
    ) -> SearchResult | SlackSearchResult | TeamsSearchResult:
        """Search messages with server-side filters.

        Limit caps at 25 per page — paginate with offset. When the search is
        scoped to channel_ids, total_results is the exact count for those
        channels (you must be able to view them; they are rejected before
        searching). Unscoped searches report only the visible rows — the
        workspace-wide count is withheld because it includes channels you cannot
        view. Which filters apply depends on where you are: content is always
        supported, and a call using a filter that is not accepted is refused with
        the ones that are. Some searches scan only the most recently active posts
        (and their replies) of up to 10 channels; complete=false says the scan
        stopped short. 1:1 private-chat hits are only returned in a private chat
        with daimon. Hits in sealed channels are withheld unless origin_context_id
        places this turn inside that channel; scoping to one from outside is
        refused.
        """
        auth = await _auth(ctx)
        read_policy = await _read_policy(runtime, auth, origin_context_id)
        if auth.platform == "teams":
            if content is None:
                raise ToolError("search requires a content query here")
            if any((author_types, mentions, has, offset)):
                raise ToolError(
                    "search here supports only content, channel_ids, author_ids and limit"
                )
            return await _teams_search_messages_impl(
                runtime,
                auth,
                content=content,
                channel_ids=channel_ids,
                author_ids=author_ids,
                limit=limit,
                read_policy=read_policy,
            )
        if auth.platform == "slack":
            if content is None:
                raise ToolError("search requires a content query here")
            if any((channel_ids, author_ids, author_types, mentions, has, offset)):
                raise ToolError("search here supports only content and limit")
            return await _slack_search_messages_impl(
                runtime, auth, content=content, limit=limit, read_policy=read_policy
            )
        # Validate enum-typed params at the tool boundary (shell) so the impl
        # receives the precise Literal types without type-ignore suppressions.
        if author_types and any(a not in _VALID_AUTHOR_TYPES for a in author_types):
            raise ToolError(f"invalid author_type; valid: {sorted(_VALID_AUTHOR_TYPES)}")
        if has and any(h not in _VALID_HAS for h in has):
            raise ToolError(f"invalid has value; valid: {sorted(_VALID_HAS)}")
        return await _search_messages_impl(
            runtime,
            auth,
            content=content,
            channel_ids=channel_ids,
            author_ids=author_ids,
            author_types=author_types,  # type: ignore[arg-type]  # validated above
            mentions=mentions,
            has=has,  # type: ignore[arg-type]  # validated above
            limit=limit,
            offset=offset,
            read_policy=read_policy,
        )
