"""The "Start fresh without repos" button on the card for an unknown GitHub answer.

Posted on the error card when nobody can say yet whether the agent may use its repos here
and no fresh read is coming (`daimon.core.turn.errors.GithubAccessUnknown`). A press by the
conversation's own person records a fresh start and queues the refused message again
(`daimon.core.github_fresh_start`); this button only finds the person and the message.

A dynamic item, like `FeedbackButton`: its custom_id carries the conversation's id and the
refused message's channel and id, and discord.py's dispatcher swallows what `from_custom_id`
and `callback` raise, so `callback` answers the press itself. The gate is the write path: a
press by someone who neither owns the conversation nor wrote the refused message (a shared
conversation's owner is no person), or on a conversation no longer live, is refused there.
The `gfr:` prefix is disjoint from every other registered template.
"""

from __future__ import annotations

import contextlib
import re
import uuid
from typing import Any, Final, Self, cast

import structlog
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.notice_card import build_notice_embed
from daimon.core.continuity.messages import (
    START_FRESH_WITHOUT_REPOS,
    render_fresh_without_repos,
)
from daimon.core.github_fresh_start import start_fresh_without_repos
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.identity import find_platform_principal

import discord

_log = structlog.get_logger()

CUSTOM_ID_TEMPLATE: Final = (
    r"gfr:(?P<mapping_id>[0-9a-f-]{36}):(?P<channel_id>[0-9]{1,20}):(?P<message_id>[0-9]{1,20})"
)
_GONE: Final = "This conversation has moved on. Send your message again."
_ALREADY: Final = "This conversation is already starting fresh."
_FAILED: Final = "Daimon couldn't start fresh. Ask an admin or an owner if this keeps happening."


def fresh_without_repos_view(
    mapping_id: uuid.UUID, *, channel_id: int, message_id: int
) -> discord.ui.View:
    """The card's one button, for the refused message `message_id` in `channel_id`."""
    view = discord.ui.View(timeout=None)
    view.add_item(
        GithubFreshButton(
            mapping_id=str(mapping_id), channel_id=str(channel_id), message_id=str(message_id)
        )
    )
    return view


class GithubFreshButton(
    discord.ui.DynamicItem[discord.ui.Button[discord.ui.View]], template=CUSTOM_ID_TEMPLATE
):
    """Start this conversation over without repos, and run the refused message again."""

    def __init__(self, *, mapping_id: str, channel_id: str, message_id: str) -> None:
        super().__init__(
            discord.ui.Button(
                style=discord.ButtonStyle.primary,
                label=START_FRESH_WITHOUT_REPOS,
                custom_id=f"gfr:{mapping_id}:{channel_id}:{message_id}",
            )
        )
        self.mapping_id = mapping_id
        self.channel_id = channel_id
        self.message_id = message_id

    @classmethod
    async def from_custom_id(  # type: ignore[override]  # discord.py's ClientT is a free TypeVar
        cls,
        interaction: discord.Interaction,
        item: discord.ui.Item[Any],
        match: re.Match[str],
        /,
    ) -> Self:
        return cls(
            mapping_id=match["mapping_id"],
            channel_id=match["channel_id"],
            message_id=match["message_id"],
        )

    async def callback(self, interaction: discord.Interaction) -> None:  # type: ignore[override]
        # Dynamic-item dispatch swallows errors, so this boundary answers the press itself.
        try:
            await interaction.response.defer(ephemeral=True)
            text = await self._press(interaction)
        except Exception as err:
            _log.exception("github_fresh_button.failed", err_type=type(err).__name__)
            text = _FAILED
        await interaction.followup.send(
            embed=build_notice_embed(text, neutral=text != _FAILED), ephemeral=True
        )

    async def _press(self, interaction: discord.Interaction) -> str:
        thread = interaction.channel
        if interaction.guild is None or not isinstance(thread, discord.Thread):
            return _GONE
        bot = cast(DaimonBot, interaction.client)
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild.id))
        refused = await _refused_message(bot, int(self.channel_id), int(self.message_id))
        async with bot.runtime.sessionmaker.begin() as session:
            principal = await find_platform_principal(
                session,
                tenant_id=tenant_id,
                platform="discord",
                external_id=str(interaction.user.id),
            )
            if principal is None:
                return _GONE
            outcome = await start_fresh_without_repos(
                session,
                mapping_id=uuid.UUID(self.mapping_id),
                account_id=principal.account_id,
                platform="discord",
                parent_channel_id=str(thread.parent_id),
                requester_external_user_id=str(interaction.user.id),
                requested_work=None if refused is None else refused.content or None,
                asked_by_presser=refused is not None and refused.author.id == interaction.user.id,
            )
        if outcome == "gone":
            return _GONE
        if outcome == "already_started":
            return _ALREADY
        if interaction.message is not None:
            # The press is recorded; a button left on the card only says it already started.
            with contextlib.suppress(discord.HTTPException):
                await interaction.message.edit(view=None)
        bot._spawn(  # pyright: ignore[reportPrivateUsage]  # the bot's tracked fire-and-forget helper; the turn must not block this press
            bot.dispatch_continuations_in_thread(
                tenant_id=tenant_id, thread=thread, guild_id=str(interaction.guild.id)
            )
        )
        return render_fresh_without_repos()


async def _refused_message(
    bot: DaimonBot, channel_id: int, message_id: int
) -> discord.Message | None:
    """The message the card refused, which may be in the thread or in its parent room."""
    try:
        channel = bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
        if not isinstance(channel, discord.abc.Messageable):
            return None
        return await channel.fetch_message(message_id)
    except discord.HTTPException:
        return None


__all__ = ["CUSTOM_ID_TEMPLATE", "GithubFreshButton", "fresh_without_repos_view"]
