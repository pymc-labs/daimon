"""Fakes and helpers that several test files in this directory share."""

from __future__ import annotations

import asyncio
import types
from unittest.mock import AsyncMock, MagicMock

import discord
from anthropic import AsyncAnthropic
from daimon.core.config import Settings
from daimon.core.ma_resolver import ResolverCache
from daimon.core.scope import DeploymentDefault
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class InitOnlySettings(Settings):
    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (init_settings,)


def controlled_waits(monkeypatch, module):
    """Park a module's scheduled pauses until the test releases each one."""
    waits = asyncio.Queue()

    async def sleep(delay):
        release = asyncio.Event()
        waits.put_nowait((delay, release))
        await release.wait()

    async def next_wait(delay):
        actual, release = await asyncio.wait_for(waits.get(), 5)
        assert actual == delay, "the expected phase reached its scheduled pause"
        return release

    monkeypatch.setattr(
        module, "asyncio", types.SimpleNamespace(**(vars(asyncio) | {"sleep": sleep}))
    )
    return next_wait


class AsyncIter:
    """Minimal async iterator for history stubs in bot tests."""

    def __init__(self, items: list[discord.Message]) -> None:
        self._items = iter(items)

    def __aiter__(self) -> AsyncIter:
        return self

    async def __anext__(self) -> discord.Message:
        try:
            return next(self._items)
        except StopIteration as err:
            raise StopAsyncIteration from err


def make_turn_deps(
    settings: MagicMock,
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    resolver_cache: ResolverCache,
    deployment_default: DeploymentDefault,
) -> TurnDeps:
    return build_turn_deps(
        settings,
        anthropic,
        sessionmaker,
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        billing_config=None,
    )


def make_channel_message(
    *,
    content: str = "<@999> hello",
    guild_id: int = 123456,
    channel_id: int = 789,
    author_id: int = 111,
) -> discord.Message:
    message = MagicMock(spec=discord.Message)
    message.content = content
    message.author = MagicMock()
    message.author.bot = False
    message.author.id = author_id
    message.guild = MagicMock(spec=discord.Guild)
    message.guild.id = guild_id
    message.channel = MagicMock()
    message.channel.__class__ = discord.TextChannel
    message.channel.id = channel_id
    message.channel.send = AsyncMock()
    message.channel.history = MagicMock(return_value=AsyncIter([]))
    message.create_thread = AsyncMock()
    message.add_reaction = AsyncMock()
    message.attachments = []
    message.mentions = [types.SimpleNamespace(id=999)]
    return message


def posted(
    *, content: str = "", view: discord.ui.LayoutView | discord.ui.View | None = None, id: int = 888
):
    """The message as discord.py reads it back from Discord."""
    card = isinstance(view, discord.ui.LayoutView)
    channel = MagicMock(spec=discord.DMChannel)
    channel.id = 555
    return discord.Message(
        state=MagicMock(),
        channel=channel,
        data={
            "id": str(id),
            "channel_id": "555",
            "type": 0,
            "content": content,
            "flags": 1 << 15 if card else 0,
            "components": [] if view is None else view.to_components(),
            "author": {"id": "1", "username": "daimon", "discriminator": "0", "avatar": None},
            "attachments": [],
            "embeds": [],
            "mentions": [],
            "mention_roles": [],
            "mention_everyone": False,
            "pinned": False,
            "tts": False,
            "timestamp": "2026-12-29T15:00:00+00:00",
            "edited_timestamp": None,
        },
    )


def press(
    message: discord.Message | MagicMock | None,
    *,
    guild_id: int | None = None,
    acknowledged: bool = False,
) -> MagicMock:
    it = MagicMock(spec=discord.Interaction, guild_id=guild_id, message=message)
    it.response.is_done = MagicMock(return_value=acknowledged)

    def taken(*_args, **_kwargs):
        it.response.is_done.return_value = True

    for call in ("defer", "send_message", "edit_message"):
        setattr(it.response, call, AsyncMock(side_effect=taken))
    it.original_response = AsyncMock(return_value=message)
    it.edit_original_response = AsyncMock()
    it.followup.send = AsyncMock()
    return it
