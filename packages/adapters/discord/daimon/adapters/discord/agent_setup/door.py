"""The one door of the set-up panel: the command and every control of it ask here first.

An outside person is told where to look instead, and nothing of any agent is read for them. A
panel keeps its live buttons for minutes, so each press asks again with the roles it carries.
`tests/agent_setup/test_door.py` finds every control from the code.
"""

from __future__ import annotations

from typing import Any, cast

from daimon.adapters.discord.agent_setup.hydrate import panel_location, panel_person
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import is_guild_admin, is_platform_admin
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.admin_actions import DelegatedAction
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.setup_door import setup_door_refusal
from daimon.core.who_answers import Person
from sqlalchemy.exc import SQLAlchemyError

import discord


async def setup_door_words(interaction: discord.Interaction[Any]) -> str | None:
    """What this person is told instead of the panel; None when it opens for them."""
    if is_platform_admin(interaction):
        return None
    runtime = cast(DiscordRuntime, interaction.client.runtime)
    async with runtime.sessionmaker() as session:
        person = await panel_person(
            session,
            tenant_id=derive_tenant_uuid(
                platform="discord", workspace_id=str(interaction.guild_id)
            ),
            channel_id=panel_location(interaction)[0],
            user=interaction.user,
            is_admin=False,
        )
    assert person is not None  # only an admin has none
    return await setup_words_for(interaction, person)


async def setup_words_for(interaction: discord.Interaction[Any], person: Person) -> str | None:
    """`setup_door_words` for a caller that has read who is asking and is no server admin."""
    refusal = setup_door_refusal(person)
    if refusal is None or await is_guild_admin(interaction, action=DelegatedAction.AGENT_SETTINGS):
        return None
    return refusal


async def refuse_at_setup_door(interaction: discord.Interaction[Any]) -> bool:
    """Whether the panel stays shut for this person; they have then been told why."""
    try:
        words = await setup_door_words(interaction)
    except (DaimonError, SQLAlchemyError) as exc:
        # A press has no handler above it: shut, and say why, as the command does.
        words = render_error(exc, request_id=generate_request_id())
    if words is None:
        return False
    card = notice_card(words)
    if interaction.response.is_done():
        await interaction.followup.send(view=card, ephemeral=True)
    else:
        await interaction.response.send_message(view=card, ephemeral=True)
    return True


class SetupModal(discord.ui.Modal):
    """A form of the set-up panel: its submit asks the door, as every button does."""

    async def interaction_check(self, interaction: discord.Interaction[Any]) -> bool:
        return not await refuse_at_setup_door(interaction)
