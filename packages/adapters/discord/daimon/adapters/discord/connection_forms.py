"""A connection's request card: the press, and the private form for its shared key.

The core holds every rule (`connections.connect`). Here a press opens the key form or is passed
on, and what comes back is drawn: the card again, a sign-in link for the presser alone, or a
word to them. A key or a link is never logged, echoed or put in an error.
"""

from __future__ import annotations

from contextlib import suppress

import structlog
from daimon.adapters.discord.card import card_rows, card_view
from daimon.adapters.discord.checks import PressRefused, card_presser
from daimon.adapters.discord.credential_modals import (
    _text_input_of,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.discord.credential_origin import is_credential_interaction_valid
from daimon.adapters.discord.names import server_name_of
from daimon.adapters.discord.posted_controls import edit_posted_card
from daimon.adapters.discord.press import acknowledge, pressed_in_dm, tell_presser
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.connections import connect
from daimon.core.connections.connect_card import key_note
from daimon.core.connections.presser import Presser
from daimon.core.mcp_oauth import INVITE_BUTTON_LABEL
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE
from daimon.core.stores.domain import CredentialRequestRow

import discord

_log = structlog.get_logger()


def build_invite_card(text: str, url: str) -> discord.ui.LayoutView:
    """The sign-in notice with its link button inside the card."""
    button = discord.ui.Button[discord.ui.LayoutView](label=INVITE_BUTTON_LABEL, url=url)
    return card_view(text, controls=card_rows([button]), timeout=None)


class ConnectionKeyModal(discord.ui.Modal):
    """The shared key of one server, typed by the person who asked for the form."""

    def __init__(
        self,
        *,
        runtime: DiscordRuntime,
        request_row: CredentialRequestRow,
        choice: str | None,
        server: str | None = None,
    ) -> None:
        super().__init__(title=f"Shared key for {request_row.target}"[:45])
        self._runtime = runtime
        self._row = request_row
        self._choice = choice
        note = key_note(request_row, choice, server=server)
        self.add_item(discord.ui.TextDisplay(f"-# {note}"))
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
        in_dm = interaction.guild_id is None
        server = server_name_of(interaction.client, row.tenant_id) if in_dm else None
        form = ConnectionKeyModal(runtime=runtime, request_row=row, choice=choice, server=server)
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
    await acknowledge(interaction)
    if not is_credential_interaction_valid(interaction, row):
        await tell_presser(interaction, NO_LONGER_VALID_MESSAGE)
        return
    if (deps := runtime.connections) is None:
        await tell_presser(interaction, connect.UNAVAILABLE)
        return
    try:
        who = await card_presser(interaction, runtime, row.tenant_id)
        presser = Presser(row.tenant_id, "discord", who.user_id, who.server_id, who.admin)
        step = await connect.press(deps, presser, row.token, choice=choice, key=key)
    except PressRefused as refused:
        await tell_presser(interaction, str(refused))
        return
    except Exception as err:
        # Class name only: the exception may carry the submitted key.
        _log.warning("connection.form_press_failed", err_type=type(err).__name__)
        await tell_presser(interaction, connect.FAILED)
        return
    if step.row is not None:
        await edit_posted_card(interaction.client, row=step.row, state=step.state)
    if step.link is not None:
        # A sign-in link is for the person alone and does not stay in the history.
        text = connect.LINK_FOR.format(server=row.target)
        await interaction.followup.send(view=build_invite_card(text, step.link), ephemeral=True)
    elif step.text:
        await tell_presser(interaction, step.text)
    elif pressed_in_dm(interaction) is None:
        with suppress(discord.HTTPException):
            await interaction.delete_original_response()
