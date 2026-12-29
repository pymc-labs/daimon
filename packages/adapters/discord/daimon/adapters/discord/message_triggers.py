"""MessageTriggerCog -- hands each new message to the workflows that listen to messages.

A listener-only cog beside `away_reaction.py`: it adds to the bot's own `on_message`, never
changes it, and wraps its whole body in one broad catch, the module's outermost boundary, as
discord.py swallows what a listener raises. `core.workflows.messages` decides and records;
this names the message and answers who can read its channel, from the cache or Discord.
"""

from __future__ import annotations

from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING

import structlog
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


async def reads_channel(
    guild: discord.Guild, channel: discord.abc.MessageableChannel, who: str
) -> bool:
    """Whether a member can read the channel, by the rule `channel_member_check` asks Discord
    for: its own permissions, a thread's channel's, and membership of a private thread.
    Someone the cache does not hold is fetched, as the bot loads its members only after
    start; one who has left, or never joined a private thread, cannot. Any other Discord
    error also means no, so it stops this trigger and no other."""
    member_id = int(who)
    try:
        member = guild.get_member(member_id) or await guild.fetch_member(member_id)
        room: object = channel
        if isinstance(channel, discord.Thread):
            if channel.is_private() and all(m.id != member_id for m in channel.members):
                await channel.fetch_member(member_id)  # raises NotFound when not in it
            room = channel.parent
    except discord.HTTPException as err:
        if err.status != 404:
            log.warning("message_triggers.read_check_failed", status=err.status)
        return False
    return isinstance(room, discord.abc.GuildChannel) and room.permissions_for(member).view_channel


class MessageTriggerCog(commands.Cog):
    """Records a new server message for each workflow whose message trigger it matches."""

    def __init__(self, bot: DaimonBot) -> None:
        self._bot = bot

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
                reads=partial(reads_channel, guild, channel),
                public_thread=is_public_thread(channel),
                category_id=None if category is None else str(category),
            ),
            now=datetime.now(UTC),
        )


__all__ = ["MessageTriggerCog", "reads_channel"]
