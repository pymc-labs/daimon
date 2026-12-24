"""A connection's request card: the press, and the private form for its shared key.

The core holds every rule (`connections.connect`). Here a press opens the key form or is passed
on, and what comes back is drawn: the card again, a sign-in link for the presser alone, or a
word to them. A key or a link is never logged, echoed or put in an error.
"""

from __future__ import annotations

from contextlib import suppress

import structlog
from daimon.adapters.discord.bot import admission_refusal_message
from daimon.adapters.discord.card import card_rows, card_view, notice_card
from daimon.adapters.discord.checks import is_platform_admin
from daimon.adapters.discord.credential_modals import (
    _text_input_of,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.discord.credential_origin import is_credential_interaction_valid
from daimon.adapters.discord.posted_controls import edit_posted_card
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.connections import connect
from daimon.core.connections.model import Actor, Person
from daimon.core.mcp_oauth import INVITE_BUTTON_LABEL
from daimon.core.membership_subject import membership_refusal, resolve_subject
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.errors import AdmissionDenied

import discord

_log = structlog.get_logger()

_UNAVAILABLE = "Connections are not set up on this Daimon yet. Ask whoever runs this Daimon."
_FAILED = "Something went wrong. Nothing was saved. Try again."


def build_invite_card(text: str, url: str) -> discord.ui.LayoutView:
    """The sign-in notice with its link button inside the card."""
    button = discord.ui.Button[discord.ui.LayoutView](label=INVITE_BUTTON_LABEL, url=url)
    return card_view(text, controls=card_rows([button]), timeout=None)


async def _say(interaction: discord.Interaction, text: str) -> None:
    await interaction.followup.send(view=notice_card(text), ephemeral=True)


async def _presser(
    interaction: discord.Interaction, runtime: DiscordRuntime, row: CredentialRequestRow
) -> Actor:
    """Who presses, in the workspace of the card, with their admin standing read now."""
    user = str(interaction.user.id)
    async with runtime.sessionmaker.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=row.tenant_id, platform="discord", external_id=user
        )
    if interaction.guild_id is not None:
        guild, admin = str(interaction.guild_id), is_platform_admin(interaction)
    else:
        # A private chat says nothing of the server: ask it who they are there now.
        async with runtime.sessionmaker() as session:
            tenant = await get_tenant(session, row.tenant_id)
        guild = None if tenant is None else tenant.external_id
        subject = await resolve_subject(
            runtime.sessionmaker,
            runtime.turn_deps.membership_resolver,
            tenant_id=row.tenant_id,
            user_id=user,
            require_fresh=True,
        )
        if subject.verified_membership is not True:
            raise AdmissionDenied(reason=membership_refusal(subject))
        admin = subject.is_admin
    person = Person(row.tenant_id, principal.account_id, "discord", user, guild)
    return Actor(person, admin and principal.foreign_home_id is None)


class ConnectionKeyModal(discord.ui.Modal):
    """The shared key of one server, typed by the person who asked for the form."""

    def __init__(
        self, *, runtime: DiscordRuntime, request_row: CredentialRequestRow, choice: str | None
    ) -> None:
        super().__init__(title=f"Shared key for {request_row.target}"[:45])
        self._runtime = runtime
        self._row = request_row
        self._choice = choice
        self.add_item(
            discord.ui.TextDisplay(
                f"-# Everyone who uses {request_row.target} through Daimon uses this key."
            )
        )
        key_label: discord.ui.Label[ConnectionKeyModal] = discord.ui.Label(
            text="Key",
            component=discord.ui.TextInput(required=True, max_length=4000),
        )
        self.key_input = _text_input_of(key_label)
        self.add_item(key_label)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        key = str(self.key_input.value or "")
        await _answer(interaction, self._runtime, self._row, choice=self._choice, key=key)


async def press_connection_card(
    interaction: discord.Interaction,
    *,
    runtime: DiscordRuntime,
    row: CredentialRequestRow,
    choice: str | None,
) -> None:
    """The press on a connection's card: `choice` is the button's, which the key form keeps."""
    if connect.wants_key(row, choice):
        form = ConnectionKeyModal(runtime=runtime, request_row=row, choice=choice)
        await interaction.response.send_modal(form)
        return
    await _answer(interaction, runtime, row, choice=choice)


async def _answer(
    interaction: discord.Interaction,
    runtime: DiscordRuntime,
    row: CredentialRequestRow,
    *,
    choice: str | None,
    key: str | None = None,
) -> None:
    await interaction.response.defer(ephemeral=True, thinking=True)
    if not is_credential_interaction_valid(interaction, row):
        await _say(interaction, NO_LONGER_VALID_MESSAGE)
        return
    if (deps := runtime.connections) is None:
        await _say(interaction, _UNAVAILABLE)
        return
    try:
        actor = await _presser(interaction, runtime, row)
        step = await connect.press(deps, actor, row.token, choice=choice, key=key)
    except AdmissionDenied as err:
        await _say(interaction, admission_refusal_message(err.reason, runtime.settings, in_dm=True))
        return
    except Exception as err:
        # Class name only: the exception may carry the submitted key.
        _log.warning("connection_forms.press_failed", err_type=type(err).__name__)
        await _say(interaction, _FAILED)
        return
    if step.row is not None:
        await edit_posted_card(interaction.client, row=step.row, state=step.state)
    if step.link is not None:
        text = f"Sign in to {row.target}. This link is yours alone and works for ten minutes."
        await interaction.followup.send(view=build_invite_card(text, step.link), ephemeral=True)
    elif step.text:
        await _say(interaction, step.text)
    else:
        with suppress(discord.HTTPException):
            await interaction.delete_original_response()
