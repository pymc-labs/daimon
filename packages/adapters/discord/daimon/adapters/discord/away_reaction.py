"""AwayReactionCog -- a reaction on a message that mentions someone who is away.

A listener-only cog like `feedback_reactions.py`: it adds to the bot's own `on_message`
and never changes it, and no agent turn runs for the reaction. discord.py's event
dispatcher swallows what a listener raises, so `on_message` wraps its whole body in one
broad catch that logs with structlog -- the single outermost boundary in this module. A
failure here never reaches the turn path, which has its own handler for the same message.

Pipeline, cheapest and most certain gates first, so a message that mentions nobody does no
I/O: (1) a server message from a person (`gating.person_wrote`, shared with the message
triggers); (2) the people it mentions, other than its author and bots (a reply's pinged
author is one of them); (3) the `away_reaction` feature at the message's place; (4) who of
them is away or limited now, which only an internal room is told (`away_in_room`): stored
facts known and not contained, a thread taking its parent's as `channel_audience` does;
(5) one reaction, the beach for away, else the turtle for limited.
The `audience_hold` mode is not read: the facts are kept current whatever the mode.

The reaction stays among the bot's "other reactions" that `reactions.arrange_reactions`
keeps after the status and model emoji, so a turn on the same message does not remove it.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import structlog
from daimon.adapters.discord.gating import mentioned_people, person_wrote
from daimon.adapters.discord.outsiders import is_public_thread
from daimon.core.away import AwayKind
from daimon.core.features.snapshot import FeaturePlace, place_feature
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.away import away_in_room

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

    async def _react(self, message: discord.Message) -> None:
        runtime = self._bot.runtime
        if not person_wrote(message, self._bot.user, runtime.settings) or message.guild is None:
            return
        people = mentioned_people(message)
        if not people:
            return
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(message.guild.id))
        channel = message.channel
        thread = channel if isinstance(channel, discord.Thread) else None
        parent_id = str(thread.parent_id) if thread is not None else None
        # A thread's setting lives under its parent channel; its own id is no channel.
        place = FeaturePlace.of(
            tenant_id, "discord", parent_id or str(channel.id), str(thread.id) if thread else None
        )
        if not (
            await place_feature(runtime.sessionmaker, runtime.settings, place, "away_reaction")
        ).on:
            return
        now = datetime.now(UTC)
        async with runtime.sessionmaker() as session:
            found = await away_in_room(
                session,
                tenant_id=tenant_id,
                platform="discord",
                channel_id=str(channel.id),
                parent_id=parent_id,
                public_thread=is_public_thread(channel),
                user_ids=people,
                now=now,
            )
        mark = mark_for(set(found.values()))
        if mark is not None:
            await message.add_reaction(mark)


__all__ = ["AWAY_MARK", "LIMITED_MARK", "AwayReactionCog", "mark_for"]
