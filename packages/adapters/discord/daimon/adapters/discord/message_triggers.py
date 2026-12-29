"""MessageTriggerCog -- hands each new message to the workflows that listen to messages.

A listener-only cog beside `away_reaction.py`: it adds to the bot's own `on_message`, never
changes it, and wraps its whole body in one broad catch, the module's outermost boundary, as
discord.py swallows what a listener raises. `core.workflows.messages` decides and records;
this names the message and answers who can read its channel, from the cache or Discord.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING

import structlog
from cachetools import TTLCache
from daimon.adapters.discord.gating import mentioned_people, person_wrote
from daimon.adapters.discord.outsiders import is_public_thread
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.workflows.mentions import Mention
from daimon.core.workflows.messages import SeenMessage, record_message

import discord
from discord.ext import commands

if TYPE_CHECKING:
    from daimon.adapters.discord.bot import DaimonBot

log = structlog.get_logger()


class MessageTriggerCog(commands.Cog):
    """Records a new server message for each workflow whose message trigger it matches."""

    def __init__(self, bot: DaimonBot) -> None:
        self._bot = bot
        #: Who Discord said is not in a server or thread: not asked again for five minutes.
        self._absent = TTLCache[tuple[int, int], bool](1000, 300)

    async def _find[T](
        self, place_id: int, member_id: int, fetch: Callable[[int], Awaitable[T]]
    ) -> T | None:
        """Someone the cache does not hold, as the bot loads its members only after start;
        None for one who has left, or never joined."""
        if (place_id, member_id) in self._absent:
            return None
        try:
            return await fetch(member_id)
        except discord.NotFound:
            self._absent[place_id, member_id] = True
            return None

    async def _reads(
        self, guild: discord.Guild, channel: discord.abc.MessageableChannel, who: str
    ) -> bool:
        """Whether a member can read the channel, as Discord decides it: a thread by its
        channel, and a private one also by joining it or managing threads. A Discord error
        also means no, so it stops this trigger and no other."""
        member_id = int(who)
        thread = channel if isinstance(channel, discord.Thread) else None
        room = channel if thread is None else thread.parent
        try:
            member = guild.get_member(member_id) or await self._find(
                guild.id, member_id, guild.fetch_member
            )
            if member is None or not isinstance(room, discord.abc.GuildChannel):
                return False
            can = room.permissions_for(member)
            if not can.view_channel:
                return False
            if thread is None or not thread.is_private() or can.manage_threads:
                return True
            if any(m.id == member_id for m in thread.members):
                return True
            return await self._find(thread.id, member_id, thread.fetch_member) is not None
        except discord.HTTPException as err:
            log.warning("message_triggers.read_check_failed", status=err.status)
            return False

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        try:
            await self._record(message)
        except Exception as err:  # adapter boundary: see the module docstring
            log.exception("message_triggers.failed", err_type=type(err).__name__)

    async def _record(self, message: discord.Message) -> None:
        runtime, guild, channel = self._bot.runtime, message.guild, message.channel
        if not person_wrote(message, self._bot.user, runtime.settings) or guild is None:
            return
        thread = channel if isinstance(channel, discord.Thread) else None
        room = channel if thread is None else thread.parent
        category = getattr(room, "category_id", None)
        await record_message(
            runtime.sessionmaker,
            runtime.settings,
            SeenMessage(
                message=Mention(
                    tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(guild.id)),
                    platform="discord",
                    author=str(message.author.id),
                    message_id=str(message.id),
                    text=message.content,
                    channel_id=str(thread.parent_id if thread else channel.id),
                    thread_id=str(thread.id) if thread else None,
                    files=tuple(a.filename for a in message.attachments),
                    link=message.jump_url,
                    thread_link=thread.jump_url if thread else None,
                ),
                tagged=mentioned_people(message),
                reads=partial(self._reads, guild, channel),
                public_thread=is_public_thread(channel),
                category_id=None if category is None else str(category),
            ),
            now=datetime.now(UTC),
        )


__all__ = ["MessageTriggerCog"]
