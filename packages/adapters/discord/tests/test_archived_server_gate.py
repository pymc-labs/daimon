"""An archived server that the allowed list refuses answers no command and sends no notice."""

from __future__ import annotations

import inspect
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import checks
from daimon.adapters.discord.checks import (
    require_registered_guild,
    require_registered_guild_or_dm,
    resolve_tenant_for_interaction,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import AllowedWorkspacesSettings
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.builders import provision_workspace
from daimon.testing.settings_mock import mock_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot
from .test_bot import _make_runtime
from .test_bot_mention_routing import _make_channel_message

_GUILD = "940000001"
_LISTED = "940000002"
_NOT_REGISTERED = "This server is not registered. Ask an operator to register it."


def _bot(sm: async_sessionmaker[AsyncSession], listed: tuple[str, ...] | None):
    runtime = _make_runtime(sm)
    runtime.settings.allowed_workspaces = AllowedWorkspacesSettings(discord=listed)
    runtime.settings.billing.signup_credit = Decimal("0")
    return make_bot(runtime)


def _interaction(bot, guild_id: str):
    interaction = MagicMock()
    interaction.guild_id = int(guild_id)
    interaction.client = bot
    interaction.response.send_message = AsyncMock()
    return interaction


async def _tenant(sm: async_sessionmaker[AsyncSession], guild_id: str, *, archived: bool):
    result = await provision_workspace(sm, guild_id)
    if archived:
        await set_provision_status(sm, tenant_id=result.tenant_id, archive=True)
    return result.tenant_id


@pytest.mark.parametrize(
    ("listed", "archived", "refused"),
    [
        ((_LISTED,), True, True),  # archived and refused by the list
        ((_LISTED,), False, False),  # live, not listed: exactly as before
        ((_GUILD,), True, False),  # archived but listed: brought back, answers as before
        (None, True, False),  # no list set: brought back at the next start, answers meanwhile
        (None, False, False),
    ],
)
async def test_which_servers_resolve(
    db_session_factory: async_sessionmaker[AsyncSession],
    listed: tuple[str, ...] | None,
    archived: bool,
    refused: bool,
) -> None:
    tenant_id = await _tenant(db_session_factory, _GUILD, archived=archived)
    bot = _bot(db_session_factory, listed)
    resolved = await resolve_tenant_for_interaction(bot, _interaction(bot, _GUILD))
    assert resolved == (None if refused else tenant_id)
    # The commands about a person's own data ask for the archived one on purpose.
    kept = await resolve_tenant_for_interaction(
        bot, _interaction(bot, _GUILD), include_archived=True
    )
    assert kept == tenant_id


@pytest.mark.parametrize("gate", [require_registered_guild, require_registered_guild_or_dm])
async def test_a_refused_server_gets_the_words_an_unregistered_one_gets(
    db_session_factory: async_sessionmaker[AsyncSession], gate
) -> None:
    await _tenant(db_session_factory, _GUILD, archived=True)
    bot = _bot(db_session_factory, (_LISTED,))
    ran = AsyncMock()

    @gate
    async def command(self, interaction) -> None:
        await ran()

    refused = _interaction(bot, _GUILD)
    await command(None, refused)
    unregistered = _interaction(bot, "940000099")
    await command(None, unregistered)
    ran.assert_not_awaited()
    words = [
        _text(call.send_message.call_args.kwargs["view"])
        for call in (refused.response, unregistered.response)
    ]
    assert words[0] == words[1]
    assert _NOT_REGISTERED in words[0]


def _text(view) -> str:
    from daimon.core.discord_card import component_text

    return "\n".join(component_text(view.to_components()))


async def _every_command_callback(bot):
    """The commands the bot itself loads, found from its command tree, not from a list."""
    await bot._async_setup_hook()  # pyright: ignore[reportPrivateUsage]  # as login does
    await bot.setup_hook()
    for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
        task.cancel()
    assert bot.cogs, "the bot loaded no cogs"
    for command in bot.tree.walk_commands():
        if isinstance(command, discord.app_commands.Command):
            yield command.qualified_name, command.callback


# A command that is open in an archived server on purpose, and why.
_OPEN_ON_PURPOSE = {
    "privacy": "a person's own data: viewing and erasing it stays available",
    # `allowed_contexts(guilds=False)`: no server is ever in the interaction, and a DM is
    # answered only for a live workspace (`core/dm_access.py`, `archived_at is None`).
    "dm-settings": "direct messages only",
}


async def test_every_command_is_gated_or_open_on_purpose(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bot = _bot(db_session_factory, None)
    seen = {
        name: getattr(callback, "registered_guild_gate", False)
        async for name, callback in _every_command_callback(bot)
    }
    assert seen, "found no commands"
    ungated = {name for name, gated in seen.items() if not gated}
    assert ungated == set(_OPEN_ON_PURPOSE), f"ungated commands: {sorted(ungated)}"
    assert set(_OPEN_ON_PURPOSE) <= set(seen)


def test_privacy_asks_for_the_archived_server_on_purpose() -> None:
    from daimon.adapters.discord.commands import privacy
    from daimon.adapters.discord.privacy_panel import modal

    for module in (privacy, modal):
        assert "include_archived=True" in inspect.getsource(module)
    assert checks.resolve_tenant_for_interaction


async def test_a_mention_in_a_protected_channel_of_a_refused_server_sends_no_notice(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    told = await _protected_mention_notices(db_session_factory, archived=True, listed=(_LISTED,))
    assert told == []


async def _protected_mention_notices(
    sm: async_sessionmaker[AsyncSession], *, archived: bool, listed: tuple[str, ...] | None
) -> list[str]:
    tenant_id = await _tenant(sm, _GUILD, archived=archived)
    async with sm() as session:
        await set_access_policy(
            session,
            tenant_id=tenant_id,
            policy=TenantAccessPolicy(protected_channel_ids=("789",)),
        )
        await session.commit()
    bot = _bot(sm, listed)
    message = _make_channel_message(guild_id=int(_GUILD))
    bot._connection._guilds[int(_GUILD)] = message.guild  # pyright: ignore[reportPrivateUsage]
    message.author.send = AsyncMock()
    await bot.on_message(message)
    return [
        name
        for name, mock in (("reaction", message.add_reaction), ("dm", message.author.send))
        if mock.await_count
    ]


async def test_the_same_mention_in_a_live_server_is_still_told(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    told = await _protected_mention_notices(db_session_factory, archived=False, listed=(_LISTED,))
    assert told, "a live server keeps its notice"


def test_a_mock_settings_stand_in_gets_the_production_default() -> None:
    bot_runtime = MagicMock()
    bot_runtime.settings = MagicMock()
    from daimon.testing.settings_mock import with_open_workspace_list

    with_open_workspace_list(bot_runtime.settings)
    assert bot_runtime.settings.allowed_workspaces.discord is None
    assert mock_settings().allowed_workspaces.slack is None
