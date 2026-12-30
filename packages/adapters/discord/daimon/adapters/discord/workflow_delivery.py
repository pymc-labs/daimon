"""Discord's `WorkflowPoster`: a workflow's Finish result, ask, reminder, ask update or notice.

Run by the bot's delivery poller next to the routine poster. The channel (or thread,
a channel too) must be in the workflow's own, live server, and the speaker (the run-as
person, or the owner for a notice) must be able to post there themselves; a DM goes to
the person core named. The rules every workflow post passes come from
`daimon.core.workflows.delivery`. A notice is a card with a button to its run; a result is
markdown, with only the people it tags pinged; its files go on its last message while they
fit the upload limit together, the rest after it (`prepare_files`). An ask carries its
buttons on its last message, opens its thread when asked to, and records where it landed; a
reminder replies there and an update edits the ask, its buttons gone, and deletes the
reminders. A reaction goes on the message its run started from. A titled post finds its
thread by record, then by exact name among the channel's active and archived threads
(unarchived), else opens one; an origin message not in a thread gets the thread on it.
"""

from __future__ import annotations

from contextlib import suppress
from dataclasses import replace
from functools import partial
from typing import cast

import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.discord.card import card_rows, card_view
from daimon.adapters.discord.output_delivery import (
    DEFAULT_MAX_BYTES_PER_FILE,
    discord_file,
    upload_limit,
    upload_output_file,
)
from daimon.adapters.discord.post_transport import DiscordPostTransport
from daimon.adapters.discord.routine_delivery import (
    ChannelFetcher,
    DmOpener,
    channel_placement,
    creator_may_post,
)
from daimon.adapters.discord.workflow_asks import MAX_CHARS, ask_view, post_words, settled_words
from daimon.core.config import Settings
from daimon.core.delivery import (
    CREATOR_ACCESS_UNAVAILABLE,
    DeliveryOutcome,
    NothingPosted,
    WorkflowPoster,
    failure_fields,
    files_envelope,
    job_payload,
    sent_first,
)
from daimon.core.membership import MembershipResolver
from daimon.core.message_split import split_fenced
from daimon.core.output_delivery import DeliverableFile
from daimon.core.routine_delivery import resolve_post_identity
from daimon.core.routine_files import deliver_routine_files
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.web_links import WebAt
from daimon.core.workflows import asks
from daimon.core.workflows.delivery import (
    PostFiles,
    WorkflowPost,
    clear_post,
    files_after_post,
    load_files,
    place_refusal,
    post_refusal,
    prepare_files,
    reach_limits,
    titled_thread,
    unsent_line,
    with_cut,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord
from discord.utils import MISSING

__all__ = ["make_discord_workflow_poster"]

log = structlog.get_logger(__name__)

_Placed = discord.TextChannel | discord.Thread | discord.DMChannel
#: Every kind of server channel that holds messages.
_REACTS_IN = (
    discord.TextChannel,
    discord.VoiceChannel,
    discord.StageChannel,
    discord.Thread,
)
#: Discord's answer for an emoji it has not, or one this bot cannot use.
_UNKNOWN_EMOJI = 10014


def _skipped(note: str) -> DeliveryOutcome:
    return DeliveryOutcome(status="skipped", note=note)


def _unreachable(lookup: str, err: Exception) -> str:
    """`destination_unavailable`, logged with the lookup that failed and Discord's answer."""
    log.warning(
        "workflow.discord_destination_unavailable",
        lookup=lookup,
        error_type=type(err).__name__,
        status=getattr(err, "status", None),
        code=getattr(err, "code", None),
    )
    return "destination_unavailable"


#: Discord's answers for a bot that may not do what it was asked: missing permissions, access.
_BOT_DENIED = (50013, 50001)


def _bot_denied(err: BaseException) -> bool:
    """Whether Discord refused the bot itself (a `Forbidden` with one of `_BOT_DENIED`)."""
    cause = err.__cause__ if isinstance(err, NothingPosted) else err
    return isinstance(cause, discord.Forbidden) and cause.code in _BOT_DENIED


def _unplaceable(why: str, channel: object, **fields: object) -> str:
    """`destination_unavailable` for a channel Daimon cannot post in, with why in the log."""
    log.warning(
        "workflow.discord_destination_unavailable",
        lookup="placement",
        why=why,
        channel_type=type(channel).__name__,
        **fields,
    )
    return "destination_unavailable"


def bot_lacks(source: object, channel: object, *, threads: bool, files: bool) -> list[str]:
    """What the bot may not do in `channel` that the post needs: see, send, make threads,
    attach files. `source` is the channel whose permissions apply."""
    guild = getattr(channel, "guild", None)
    me = getattr(guild, "me", None)  # None before the bot is logged in
    if me is None or not isinstance(source, discord.TextChannel | discord.ForumChannel):
        return []
    perms = source.permissions_for(me)
    in_thread = isinstance(channel, discord.Thread)
    needs = {
        "view the channel": perms.view_channel,
        "send messages": perms.send_messages_in_threads if in_thread else perms.send_messages,
        "create threads": not threads or perms.create_public_threads,
        "attach files": not files or perms.attach_files,
    }
    return [what for what, ok in needs.items() if not ok]


async def find_thread(channel: discord.TextChannel, title: str) -> str | None:
    """The channel's public thread named exactly `title`, active or archived, else None. A
    private thread is never adopted: the channel's approvers could not see the posts."""
    for thread in await channel.guild.active_threads():
        if thread.parent_id == channel.id and thread.name == title and not thread.is_private():
            return str(thread.id)
    async for thread in channel.archived_threads(limit=None):
        if thread.name == title and not thread.is_private():
            return str(thread.id)
    return None


def _placed(sent: discord.Message, opened: bool) -> dict[str, str | bool | None]:
    """Where a post landed, as the run's step output reads it."""
    at = sent.channel
    thread = isinstance(at, discord.Thread)
    return {
        "channel": str(at.parent_id if thread else at.id),
        "thread": str(at.id) if thread else None,
        "message": str(sent.id),
        "link": sent.jump_url,
        "opened": opened,
    }


def bot_cannot_react(channel: discord.abc.GuildChannel | discord.Thread) -> list[str]:
    """What the bot may not do in `channel`, of any kind, that a reaction needs."""
    perms = channel.permissions_for(channel.guild.me)
    needs = {
        "view the channel": perms.view_channel,
        "read message history": perms.read_message_history,
        "add reactions": perms.add_reactions,
    }
    return [what for what, ok in needs.items() if not ok]


def make_discord_workflow_poster(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    settings: Settings,
    links: WebAt,
    fetch_channel: ChannelFetcher,
    open_dm: DmOpener,
    membership_resolver: MembershipResolver | None = None,
    output_client: AsyncAnthropic | None = None,
    client: discord.Client | None = None,
    default_agent_name: str | None = None,
) -> WorkflowPoster:
    async def speaker(post: WorkflowPost, channel: _Placed) -> _Placed | DiscordPostTransport:
        """The bot, or the Post's `as_agent` under its own name and face where identity is on."""
        if post.as_agent is None or client is None or output_client is None:
            return channel
        async with sessionmaker() as session:
            tenant = await get_tenant(session, post.row.tenant_id)
        if tenant is None:
            return channel
        identity = await resolve_post_identity(
            sessionmaker,
            output_client,
            settings,
            tenant_id=post.row.tenant_id,
            agent_name=post.as_agent,
            agent_id=None,
            platform="discord",
            workspace_id=tenant.external_id,
            default_agent_name=default_agent_name,
        )
        if identity.builtin:
            return channel
        return DiscordPostTransport(
            client,
            channel,
            name=identity.name,
            avatar_url=identity.avatar_url,
            builtin=False,
            identity_enabled=True,
        )

    async def placed_refusal(post: WorkflowPost, mentioned: tuple[str, ...]) -> str | None:
        """Where the post goes and why it may not, rechecked before each send."""
        async with sessionmaker() as session:
            tenant = await get_tenant(session, post.row.tenant_id)
        if tenant is None:
            return "destination_unavailable"
        if not post.channel_id.isdigit():
            log.warning("workflow.discord_destination_invalid", why="not_a_snowflake")
            return "destination_invalid"
        try:
            channel = await fetch_channel(int(post.channel_id))
        except discord.HTTPException as err:
            return _unreachable("channel", err)
        placed = await channel_placement(channel, fetch_channel)
        if placed is None:
            # A forum, voice or stage channel, or a thread whose parent is out of reach.
            return _unplaceable("not_a_text_channel_or_thread", channel)
        if str(placed[2]) != tenant.external_id:
            return _unplaceable("other_server", channel)
        parent, category, _guild, permissions = placed
        may_post = await creator_may_post(channel, permissions, int(post.speaker))
        if may_post is None:
            return CREATOR_ACCESS_UNAVAILABLE
        if not may_post:
            return "creator_cannot_post"
        lacking = bot_lacks(
            permissions,
            channel,
            threads=post.title is not None or post.open_on is not None,
            files=bool(job_payload(post.row).files),
        )
        if lacking:
            log.warning("workflow.discord_bot_missing_permissions", lacks=lacking)
            return "bot_missing_permissions"
        return await post_refusal(
            post,
            place_id=post.channel_id,
            parent_channel_id=parent,
            category_id=category,
            limits=reach_limits(settings),
            mentioned=mentioned,
        )

    async def react(post: WorkflowPost) -> DeliveryOutcome:
        """The post's emoji on the message its run started from. Nothing is written, so only
        the room's audience holds it, not who may post there."""
        async with sessionmaker() as session:
            tenant = await get_tenant(session, post.row.tenant_id)
        try:
            channel = await fetch_channel(int(post.channel_id))
        except discord.HTTPException as err:
            return _skipped(_unreachable("channel", err))
        thread = channel if isinstance(channel, discord.Thread) else None
        if not isinstance(channel, _REACTS_IN):
            return _skipped(_unplaceable("holds_no_messages", channel))
        if tenant is None or str(channel.guild.id) != tenant.external_id:
            return _skipped(_unplaceable("other_server", channel))
        if lacking := bot_cannot_react(channel):
            log.warning("workflow.discord_bot_missing_permissions", lacks=lacking)
            return _skipped("bot_missing_permissions")
        assert post.gate is not None, "a reaction is not a DM"
        refused = await place_refusal(
            post.gate,
            post.policy,
            place_id=post.channel_id,
            parent_channel_id=str(thread.parent_id) if thread else None,
            posts=False,
        )
        if refused is not None:
            return _skipped(refused)
        message = channel.get_partial_message(int(post.message_id or 0))
        try:
            await message.add_reaction(str(post.row.payload.get("text")))
        except discord.HTTPException as err:
            if _bot_denied(err):
                return _skipped("bot_missing_permissions")
            if err.code == _UNKNOWN_EMOJI:
                return _skipped("unknown_emoji")
            return _skipped(_unreachable("message", err))
        return DeliveryOutcome(
            status="delivered",
            placed={
                "channel": str(thread.parent_id if thread else channel.id),
                "thread": str(thread.id) if thread else None,
                "message": str(message.id),
                "link": message.jump_url,
                "opened": False,
            },
        )

    async def cleared(row: DeliveryRow) -> WorkflowPost | str:
        return await clear_post(
            sessionmaker,
            row,
            platform="discord",
            dm_policies=settings.direct_message_policies,
            links=links,
            membership_resolver=membership_resolver,
        )

    async def checked(post: WorkflowPost, mentioned: tuple[str, ...]) -> str | None:
        """A DM, reminder or update is placed already; a channel post is checked there."""
        if post.dm_to is not None or post.placed:
            return None
        return await placed_refusal(post, mentioned)

    async def place(post: WorkflowPost) -> discord.abc.Messageable:
        if post.dm_to is not None:
            async with sessionmaker() as session:
                tenant = await get_tenant(session, post.row.tenant_id)
            assert tenant is not None
            return await open_dm(int(tenant.external_id), int(post.dm_to))
        # A reminder goes into the ask's thread; an update edits the card where it was posted,
        # the channel an `open_thread` ask's thread was made from.
        reply = post.placed and post.row.kind != "ask_update"
        into = post.thread_id if reply and post.thread_id else post.channel_id
        channel = await fetch_channel(int(into))
        if not isinstance(channel, discord.abc.Messageable):
            raise LookupError("not a channel Daimon can post in")
        return channel

    async def threaded(post: WorkflowPost, channel: discord.abc.Messageable) -> _Placed:
        """The thread on the origin message, or the one titled `post.title` under the channel."""
        if not isinstance(channel, discord.TextChannel):
            raise LookupError("a thread opens under a text channel")
        if post.open_on is not None:
            with suppress(discord.NotFound):
                if isinstance(made := await fetch_channel(int(post.open_on)), discord.Thread):
                    return made
            name = post.title or str(post.row.payload.get("workflow") or "Workflow")
            message = channel.get_partial_message(int(post.open_on))
            return await message.create_thread(name=name[:100])

        async def create(title: str) -> str:
            made = await channel.create_thread(name=title, type=discord.ChannelType.public_thread)
            return str(made.id)

        async def find(title: str) -> str | None:
            return await find_thread(channel, title)

        seen: dict[str, object] = {}

        async def alive(thread_id: str) -> bool:
            """A recorded thread someone deleted is gone for good: make a new one."""
            try:
                seen[thread_id] = await fetch_channel(int(thread_id))
            except discord.NotFound:
                return False
            return True

        thread_id = await titled_thread(
            sessionmaker, post, platform="discord", create=create, find=find, alive=alive
        )
        found = seen.get(thread_id) or await fetch_channel(int(thread_id))
        if not isinstance(found, discord.Thread):
            raise LookupError("the titled thread is not a thread")
        if found.archived:
            found = await found.edit(archived=False)
        return found

    async def placed_post(post: WorkflowPost, text: str) -> DeliveryOutcome:
        """A reminder in the ask's thread or DM, or the ask edited to say how it ended."""
        channel = cast(
            "discord.TextChannel | discord.Thread | discord.DMChannel", await place(post)
        )
        ask = channel.get_partial_message(int(post.message_id or 0))
        if post.row.kind == "ask_update":
            none = discord.AllowedMentions.none()
            await ask.edit(content=settled_words(text), view=None, allowed_mentions=none)
            await unremind(post)
            return DeliveryOutcome(status="delivered")
        send = channel.send if post.thread_id else ask.reply
        sent = await send(content=text[:MAX_CHARS], allowed_mentions=discord.AllowedMentions.none())
        return DeliveryOutcome(status="delivered", placed=_placed(sent, False))

    async def unremind(post: WorkflowPost) -> None:
        """Delete the reminders of a settled question. One that stays does no harm."""
        for message_id in asks.reminders_of(post.row.payload):
            try:
                channel = await fetch_channel(int(post.thread_id or post.channel_id))
                await cast("discord.Thread", channel).get_partial_message(int(message_id)).delete()
            except discord.HTTPException as err:
                log.info("workflow.discord_reminder_left", **failure_fields(err))

    async def upload_room(post: WorkflowPost) -> int:
        """The upload limit where the post goes: a DM's default, else its server's."""
        if post.dm_to is not None or not post.channel_id.isdigit():
            return DEFAULT_MAX_BYTES_PER_FILE
        channel = await fetch_channel(int(post.channel_id))
        if not isinstance(channel, discord.abc.Messageable):
            raise LookupError("not a channel Daimon can post in")
        return upload_limit(channel)

    async def _send(row: DeliveryRow) -> DeliveryOutcome:
        post = await cleared(row)
        if isinstance(post, str):
            return _skipped(post)
        if post.reaction:
            return await react(post)
        files = PostFiles()
        if job_payload(row).files:
            try:
                room = await upload_room(post)
            except (discord.HTTPException, LookupError) as err:
                return _skipped(_unreachable("upload_limit", err))
            files = prepare_files(post, per_file=room, per_message=room)
        attached, unsent = await load_files(
            post, files.attach, client=output_client, sessions=sessionmaker
        )
        lines = [*files.lines, *unsent]
        rendered = await post_words(sessionmaker, client, row, link=post.link, lines=lines)
        if (refused := await checked(post, rendered.user_ids)) is not None:
            return _skipped(refused)
        try:
            if post.placed:
                return await placed_post(post, rendered.text)
            channel = await place(post)
            opened = isinstance(channel, discord.TextChannel) and (
                post.title is not None or post.open_on is not None
            )
            if opened:
                channel = await threaded(post, channel)
        except (discord.HTTPException, LookupError) as err:
            if _bot_denied(err):
                log.warning("workflow.discord_bot_denied", lookup="place", **failure_fields(err))
                return _skipped("bot_missing_permissions")
            return _skipped(_unreachable("edit" if post.placed else "place", err))
        pings = discord.AllowedMentions(
            everyone=False, roles=False, users=[discord.Object(int(u)) for u in rendered.user_ids]
        )
        if post.notice:
            controls = (
                []
                if post.link is None
                else card_rows([discord.ui.Button(label="Open run", url=post.link)])
            )
            await channel.send(
                view=card_view(rendered.text, title=post.heading, controls=controls),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            return DeliveryOutcome(status="delivered")
        ask = asks.ask_of(row.payload) if row.kind == "ask" else None
        voice = channel if ask is not None else await speaker(post, cast("_Placed", channel))
        chunks = split_fenced(rendered.text, MAX_CHARS, word_boundary=True)
        first: discord.Message | None = None
        for index, chunk in enumerate(chunks):
            if index and (refused := await checked(post, rendered.user_ids)) is not None:
                return _skipped(refused)
            last = index == len(chunks) - 1
            # Files go on the last message, under the ask's buttons too.
            on = [discord_file(f) for f in attached] if last and attached else MISSING
            if ask is not None and last:
                sent = await sent_first(
                    channel.send(
                        content=chunk, allowed_mentions=pings, view=ask_view(ask), files=on
                    ),
                    first=not index,
                )
                await recorded(row, post, sent, ask)
            else:
                sent = await sent_first(
                    voice.send(content=chunk, allowed_mentions=pings, files=on), first=not index
                )
            first = first or sent
        done = DeliveryOutcome(
            status="delivered", placed=None if first is None else _placed(first, opened)
        )
        done = with_cut(done, files)
        if not files.later:
            return done

        async def may_post() -> bool:
            again = await cleared(row)
            return not isinstance(again, str) and await checked(again, ()) is None

        async def notice(text: str) -> None:
            await channel.send(content=text, allowed_mentions=discord.AllowedMentions.none())

        async def upload(file: DeliverableFile) -> None:
            await upload_output_file(channel, file)

        sending = partial(
            deliver_routine_files,
            output_client,
            files_envelope(files.later),
            max_bytes=upload_limit(channel),
            post=upload,
            notice=notice,
            may_post=may_post,
            sessions=sessionmaker,
            tenant_id=row.tenant_id,
            keep_staged=True,
            unreadable=partial(unsent_line, post),
        )
        return replace(done, note=await files_after_post(sending))

    async def recorded(
        row: DeliveryRow, post: WorkflowPost, sent: discord.Message, ask: dict[str, object]
    ) -> None:
        """Where the ask landed; a thread ask opens its thread from the post."""
        in_thread = post.dm_to is None and isinstance(sent.channel, discord.Thread)
        thread_id = str(sent.channel.id) if in_thread else None
        if row.target.get("open_thread") and isinstance(sent.channel, discord.TextChannel):
            title = str(ask.get("title") or post.row.payload.get("workflow") or "Answer")
            try:
                thread_id = str((await sent.create_thread(name=title[:100])).id)
            except discord.HTTPException as err:
                # The card is out and must stay answerable: record it, a reply to it answers.
                log.warning(
                    "workflow.discord_ask_thread_failed",
                    error_type=type(err).__name__,
                    status=err.status,
                    code=err.code,
                )
        async with sessionmaker.begin() as session:
            await asks.record_post(
                session,
                row,
                platform="discord",
                channel_id=str(sent.channel.id),
                thread_id=thread_id,
                message_id=str(sent.id),
                link=sent.jump_url,
                at=sent.created_at,
            )

    async def _post(row: DeliveryRow) -> DeliveryOutcome:
        try:
            return await _send(row)
        except NothingPosted as err:
            # The first send was refused: the bot may not post (or make threads) there.
            if not _bot_denied(err):
                raise
            log.warning("workflow.discord_bot_denied", lookup="send", **failure_fields(err))
            return _skipped("bot_missing_permissions")

    return _post
