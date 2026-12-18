"""A connection's shared key and a person's sign-in, from a card only the asker can use.

The key is typed into a private form (`ConnectionKeyModal`); the sign-in link is shown to the
presser alone (`start_sign_in_from_click`). Both spend the card, work out afresh who presses
and whether they act as an admin, then call the core as them. The connection is found again
by workspace and the exact address the card row holds, never by anything typed. A key or a
link is never logged, echoed or put in an error.
"""

from __future__ import annotations

from datetime import UTC, datetime

import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import is_platform_admin
from daimon.adapters.discord.credential_modals import (
    _text_input_of,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.discord.credential_oauth import build_invite_card
from daimon.adapters.discord.credential_origin import is_credential_interaction_valid
from daimon.adapters.discord.posted_controls import edit_posted_card
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.connections import calls, keys, words
from daimon.core.connections.model import Actor, Done, Person, Refused
from daimon.core.constants import MAX_SECRET_VALUE_BYTES
from daimon.core.continuity.messages import ConfigurationChange
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE
from daimon.core.stores import connections as store
from daimon.core.stores import credential_requests
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.identity import get_or_create_platform_principal

import discord

_log = structlog.get_logger()

_UNAVAILABLE = "Connections are not set up on this Daimon yet. Ask whoever runs this Daimon."
_FAILED = "Something went wrong. Nothing was saved. Try again."
_GONE = "That connection is gone. Ask an admin."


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
    guild = None if interaction.guild_id is None else str(interaction.guild_id)
    person = Person(row.tenant_id, principal.account_id, "discord", user, guild)
    return Actor(person, is_platform_admin(interaction) and principal.foreign_home_id is None)


async def _spend(
    runtime: DiscordRuntime, row: CredentialRequestRow
) -> tuple[CredentialRequestRow, ConnectionRow | None] | None:
    """Spend the card, and find its connection by the exact address it holds. None when the
    card is no longer usable."""
    async with runtime.sessionmaker.begin() as session:
        consumed = await credential_requests.consume_credential_request(
            session, token=row.token, now=datetime.now(UTC)
        )
        if consumed is None:
            return None
        found = [
            conn
            for conn in await store.list_connections(session, tenant_id=consumed.tenant_id)
            if conn.url == consumed.mcp_server_url
        ]
    return consumed, (found[0] if found else None)


async def _refused(
    interaction: discord.Interaction, runtime: DiscordRuntime, row: CredentialRequestRow, text: str
) -> None:
    async with runtime.sessionmaker.begin() as session:
        await credential_requests.set_credential_request_outcome(
            session, token=row.token, outcome="policy_refused"
        )
    await edit_posted_card(
        interaction.client, row=row, state="refused", refusal="connection_refused"
    )
    await _say(interaction, text)


class ConnectionKeyModal(discord.ui.Modal):
    """The shared key of one connection, typed by the person who asked for the form.

    Submitting spends the card, then sets the key as whoever submits, so a person who has
    stopped managing the connection since is refused. The key is never logged or echoed.
    """

    def __init__(self, *, runtime: DiscordRuntime, request_row: CredentialRequestRow) -> None:
        super().__init__(title=f"Shared key for {request_row.target}"[:45])
        self._runtime = runtime
        self._row = request_row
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
        await interaction.response.defer(ephemeral=True)
        if not is_credential_interaction_valid(interaction, self._row):
            await _say(interaction, NO_LONGER_VALID_MESSAGE)
            return
        value = str(self.key_input.value or "").strip()
        if not value:
            await _say(interaction, "The key cannot be empty. Try again.")
            return
        if len(value.encode()) > MAX_SECRET_VALUE_BYTES:
            await _say(
                interaction, f"That key is too long. The most is {MAX_SECRET_VALUE_BYTES} bytes."
            )
            return
        deps = self._runtime.connections
        if deps is None:
            await _say(interaction, _UNAVAILABLE)
            return
        try:
            actor = await _presser(interaction, self._runtime, self._row)
            spent = await _spend(self._runtime, self._row)
            if spent is None:
                await _say(interaction, NO_LONGER_VALID_MESSAGE)
                return
            row, conn = spent
            if conn is None:
                await _refused(interaction, self._runtime, row, _GONE)
                return
            outcome = await keys.set_key(deps.changes, actor, conn.id, value)
        except Exception as err:
            # Class name only: the exception may carry the submitted key.
            _log.warning("connection_forms.key_failed", err_type=type(err).__name__)
            await _say(interaction, _FAILED)
            return
        if isinstance(outcome, Refused):
            await _refused(interaction, self._runtime, row, outcome.text)
            return
        async with self._runtime.sessionmaker.begin() as session:
            await credential_requests.set_credential_request_outcome(
                session, token=row.token, outcome="applied"
            )
        _log.info("connection_forms.key_saved", connection_id=str(conn.id))
        await edit_posted_card(
            interaction.client,
            row=row,
            state="applied",
            outcome=ConfigurationChange(
                target_name=row.target_name or "Daimon",
                kind="connection_key",
                availability="saved",
                detail=conn.name,
            ),
        )
        if isinstance(outcome, Done) and outcome.unsynced:
            await _say(interaction, words.UNSYNCED)


async def start_sign_in_from_click(
    interaction: discord.Interaction, *, runtime: DiscordRuntime, row: CredentialRequestRow
) -> None:
    """Answer the press with the presser's own sign-in link, shown to them alone."""
    await interaction.response.defer(ephemeral=True, thinking=True)
    if not is_credential_interaction_valid(interaction, row):
        await _say(interaction, NO_LONGER_VALID_MESSAGE)
        return
    deps = runtime.connections
    if deps is None:
        await _say(interaction, _UNAVAILABLE)
        return
    try:
        actor = await _presser(interaction, runtime, row)
        spent = await _spend(runtime, row)
        if spent is None:
            await _say(interaction, NO_LONGER_VALID_MESSAGE)
            return
        consumed, conn = spent
        if conn is None:
            await _refused(interaction, runtime, consumed, _GONE)
            return
        link = await calls.start_sign_in(deps, actor, conn.id)
    except Exception as err:
        _log.warning("connection_forms.sign_in_failed", err_type=type(err).__name__)
        await _say(interaction, _FAILED)
        return
    if not isinstance(link, str):
        await _refused(interaction, runtime, consumed, link.text)
        return
    await edit_posted_card(
        interaction.client,
        row=consumed,
        state="received",
        saving_notice="Your sign-in link was sent to you privately.",
    )
    _log.info("connection_forms.sign_in_started", connection_id=str(conn.id))
    await interaction.followup.send(
        view=build_invite_card(
            f"Sign in to {conn.name}. This link is yours alone and works for ten minutes.", link
        ),
        ephemeral=True,
    )
