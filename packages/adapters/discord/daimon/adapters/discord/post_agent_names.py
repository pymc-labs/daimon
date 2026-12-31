"""Name recorded Discord bot posts with one history read per channel."""

from __future__ import annotations

import uuid
from collections.abc import Sequence

import structlog
from anthropic import AsyncAnthropic
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_posts import get_post, list_posts_in
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

log = structlog.get_logger()


class PostAgentNames:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        anthropic: AsyncAnthropic,
        tenant_id: uuid.UUID,
    ) -> None:
        self.sessions = sessions
        self.anthropic = anthropic
        self.tenant_id = tenant_id
        self.owners: dict[tuple[str, str], uuid.UUID] = {}
        self.checked: set[tuple[str, str]] = set()
        self.names: dict[uuid.UUID, str] | None = None

    async def prepare(self, messages: Sequence[discord.Message]) -> None:
        by_channel: dict[str, list[str]] = {}
        for msg in messages:
            if msg.author.bot:
                key = (str(msg.channel.id), str(msg.id))
                self.checked.add(key)
                by_channel.setdefault(key[0], []).append(key[1])
        if not by_channel:
            return
        async with self.sessions() as session:
            for channel_id, ids in by_channel.items():
                for post in await list_posts_in(
                    session,
                    tenant_id=self.tenant_id,
                    platform="discord",
                    channel_id=channel_id,
                    message_ids=ids,
                ):
                    self.owners[(channel_id, post.message_id)] = post.agent_id

    async def __call__(self, msg: discord.Message) -> str | None:
        key = (str(msg.channel.id), str(msg.id))
        owner = self.owners.get(key)
        if owner is None and key not in self.checked:
            async with self.sessions() as session:
                post = await get_post(
                    session,
                    tenant_id=self.tenant_id,
                    platform="discord",
                    channel_id=key[0],
                    message_id=key[1],
                )
            if post is None:
                return None
            owner = self.owners[key] = post.agent_id
        if owner is None:
            return None
        if self.names is None:
            try:
                agents = await list_agents_by_tenant(
                    self.anthropic,
                    tenant_id=self.tenant_id,
                    records=self.sessions,
                    include_archived=True,
                )
            except Exception:
                log.warning("discord.history.agent_names_unavailable", exc_info=True)
                self.names = {}
            else:
                self.names = {
                    derive_agent_uuid(
                        tenant_id=self.tenant_id, ma_agent_id=found.id
                    ): found.metadata.get(MA_METADATA_KEY_NAME) or found.name
                    for found in agents
                }
        return self.names.get(owner)
