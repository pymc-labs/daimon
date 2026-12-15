"""AwayReactionCog -- a reaction on a message that mentions someone who is away.

A listener-only cog like `feedback_reactions.py`: it adds to the bot's own `on_message`
and never changes it, and no agent turn runs for the reaction. discord.py's event
dispatcher swallows what a listener raises, so `on_message` wraps its whole body in one
broad catch that logs with structlog -- the single outermost boundary in this module. A
failure here never reaches the turn path, which has its own handler for the same message.

Pipeline, cheapest and most certain gates first, so a message that mentions nobody does no
I/O: (1) a server message from a person, not a webhook or a bot other than an allow-listed
QA driver (`discord.qa_bot_user_ids`, as the turn gate allows); (2) the people it
mentions, other than its author and bots (a reply's pinged author is one of them);
(3) the `away_reaction` feature at the message's place; (4) the room is internal: its
stored facts are known and not contained, a thread taking its parent's as
`channel_audience` does -- unknown or contained gets nothing; (5) one query for who of them
is away or limited now; (6) one reaction, the beach for away, else the turtle for limited.
The `audience_hold` mode is not read: the facts are kept current whatever the mode.

The reaction stays among the bot's "other reactions" that `reactions.arrange_reactions`
keeps after the status and model emoji, so a turn on the same message does not remove it.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import structlog
from daimon.adapters.discord.gating import is_allowed_bot_author
from daimon.adapters.discord.outsiders import is_public_thread
from daimon.core.away import AwayKind
from daimon.core.features.snapshot import FeaturePlace, place_feature
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.audience_facts import read_channel_facts
from daimon.core.stores.away import away_at

import discord
from discord.ext import commands

if TYPE_CHECKING:
    from daimon.adapters.discord.bot import DaimonBot

log = structlog.get_logger()

AWAY_MARK = "\N{BEACH WITH UMBRELLA}\N{VARIATION SELECTOR-16}"
LIMITED_MARK = "\N{TURTLE}"
"""Neither looks like the hourglass the bot shows while it works."""


def mark_for(kinds: set[AwayKind]) -> str | None:
    """The one reaction for the kinds found: away beats limited."""
    if AwayKind.AWAY in kinds:
        return AWAY_MARK
    return LIMITED_MARK if AwayKind.LIMITED in kinds else None


def mentioned_people(message: discord.Message) -> set[str]:
    """Ids of the people a message mentions: not its author, not a bot."""
    return {
        str(user.id) for user in message.mentions if not user.bot and user.id != message.author.id
    }


class AwayReactionCog(commands.Cog):
    """Reacts to a new message in an internal room that mentions someone away."""

    def __init__(self, bot: DaimonBot) -> None:
        self._bot = bot

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        try:
            await self._react(message)
        except Exception as err:  # adapter boundary: see the module docstring
            log.exception("away_reaction.failed", err_type=type(err).__name__)

    def _qa_driver(self, author_id: str) -> bool:
        """A bot the deployment allow-lists as a QA driver writes as a person would."""
        discord_settings = self._bot.runtime.settings.discord
        me = self._bot.user
        return is_allowed_bot_author(
            author_id=author_id,
            self_user_id=None if me is None else str(me.id),
            qa_bot_user_ids=() if discord_settings is None else discord_settings.qa_bot_user_ids,
        )

    async def _react(self, message: discord.Message) -> None:
        guild = message.guild
        if guild is None or message.webhook_id is not None:
            return
        if message.author.bot and not self._qa_driver(str(message.author.id)):
            return
        people = mentioned_people(message)
        if not people:
            return
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild.id))
        channel = message.channel
        thread = channel if isinstance(channel, discord.Thread) else None
        parent_id = str(thread.parent_id) if thread is not None else None
        # A thread's setting lives under its parent channel; its own id is no channel.
        place = FeaturePlace.of(
            tenant_id, "discord", parent_id or str(channel.id), str(thread.id) if thread else None
        )
        runtime = self._bot.runtime
        if not (
            await place_feature(runtime.sessionmaker, runtime.settings, place, "away_reaction")
        ).on:
            return
        now = datetime.now(UTC)
        async with runtime.sessionmaker() as session:
            facts = await read_channel_facts(
                session,
                tenant_id=tenant_id,
                channel_id=str(channel.id),
                now=now,
                parent_id=parent_id,
                public_thread=is_public_thread(channel),
            )
            if not facts.known or facts.contained:
                return
            found = await away_at(
                session, tenant_id=tenant_id, platform="discord", user_ids=people, now=now
            )
        mark = mark_for(set(found.values()))
        if mark is not None:
            await message.add_reaction(mark)


__all__ = ["AWAY_MARK", "LIMITED_MARK", "AwayReactionCog", "mark_for", "mentioned_people"]
