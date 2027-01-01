"""The one door of the set-up panel: the command and every control of it ask here first.

A press settles who the person is once (`setup_standing`), and the door, the roster and every
page of that press use that one result. An outside person is told where to look instead, and
nothing of any agent is read for them. A panel keeps its live buttons for minutes, so each
press asks again with the roles it carries. `tests/agent_setup/test_door.py` finds every
control from the code.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final, cast

from daimon.adapters.discord.agent_setup.hydrate import panel_location
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import event_roles, is_platform_admin, read_guild_admin
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.admin_actions import DelegatedAction
from daimon.core.authz import Subject, build_subject
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.setup_door import setup_door_refusal
from daimon.core.stores.answering import resolve_asking_person
from daimon.core.who_answers import Person
from sqlalchemy.exc import SQLAlchemyError

import discord

_SETTLED: Final = "setup_standing"


@dataclass(frozen=True)
class SetupStanding:
    """Who pressed, for the whole of this press."""

    #: The authority the panel is drawn with.
    is_admin: bool
    #: What they are told instead of the panel; None when it opens for them.
    refusal: str | None
    #: None for a server admin, whose panel is about the place.
    person: Person | None


async def setup_standing(interaction: discord.Interaction[Any]) -> SetupStanding:
    """Who this is, read once however often one press asks. A server admin needs no read."""
    settled = interaction.extras.get(_SETTLED)
    if isinstance(settled, SetupStanding):
        return settled
    if is_platform_admin(interaction):
        standing = SetupStanding(is_admin=True, refusal=None, person=None)
    else:
        runtime = cast(DiscordRuntime, interaction.client.runtime)
        async with runtime.sessionmaker() as session:
            asking = await resolve_asking_person(
                session,
                tenant_id=derive_tenant_uuid(
                    platform="discord", workspace_id=str(interaction.guild_id)
                ),
                platform="discord",
                channel_id=panel_location(interaction)[0],
                user_id=str(interaction.user.id),
                event_role_ids=event_roles(interaction.user),
            )
        is_admin = await read_guild_admin(interaction, action=DelegatedAction.AGENT_SETTINGS)
        refusal = None if is_admin else setup_door_refusal(asking.person)
        standing = SetupStanding(is_admin=is_admin, refusal=refusal, person=asking.person)
    interaction.extras[_SETTLED] = standing
    return standing


async def setup_subject(interaction: discord.Interaction[Any]) -> Subject:
    """The person acting through the panel, as core's own rules see them."""
    standing = await setup_standing(interaction)
    shut = standing.refusal is not None
    return build_subject(
        is_admin=standing.is_admin,
        platform_user_id=str(interaction.user.id),
        client=shut,
        membership_lookup_failed=shut
        and standing.person is not None
        and standing.person.internal is None,
    )


async def ask_setup_door(interaction: discord.Interaction[Any]) -> SetupStanding | None:
    """Who came in; None when the panel stays shut, and they have then been told why."""
    try:
        standing = await setup_standing(interaction)
    except (DaimonError, SQLAlchemyError, ValueError) as exc:
        # A press has no handler above it: shut, and say why, as the command does.
        words = render_error(exc, request_id=generate_request_id())
    else:
        if standing.refusal is None:
            return standing
        words = standing.refusal
    card = notice_card(words)
    if interaction.response.is_done():
        await interaction.followup.send(view=card, ephemeral=True)
    else:
        await interaction.response.send_message(view=card, ephemeral=True)
    return None
