"""Where one of Daimon's own cards may be posted on Discord: the one check of every card poster.

A channel or thread of the caller's server takes a card under the send tools' own checks: the
requester sees it and may write there, and the tenant's rules let the agent post. The only
direct message that takes one is the requester's own with Daimon, while they are still a member
of that server and under the same agent rules, channel holds and read latch as any post.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import require_channel_writable
from daimon.adapters.mcp.tools.discord._client import (
    _require_discord_identity,  # pyright: ignore[reportPrivateUsage]
    _require_guild_channel,  # pyright: ignore[reportPrivateUsage]
    _require_guild_id,  # pyright: ignore[reportPrivateUsage]
    _resolve_channel,  # pyright: ignore[reportPrivateUsage]
    _resolve_member,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._visibility import (
    _check_send_permission,  # pyright: ignore[reportPrivateUsage]
    _check_thread_view,  # pyright: ignore[reportPrivateUsage]
    _ensure_thread_parent_cached,  # pyright: ignore[reportPrivateUsage]
    _require_discord_channel_writable,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.authz import Place
from daimon.core.posted_controls import PostedCard, dm_card
from fastmcp.exceptions import ToolError


@dataclass(frozen=True)
class CardPlace:
    channel: discord.abc.Messageable
    #: The server a card in the requester's own direct message is from; None in a server.
    dm_server: str | None = None

    @property
    def own_dm(self) -> bool:
        return self.dm_server is not None

    def shown(self, card: PostedCard) -> PostedCard:
        """`card` as this place shows it."""
        return card if self.dm_server is None else dm_card(card, self.dm_server)

    async def send(self, **message: Any) -> discord.Message:  # noqa: ANN401 - discord.py's own
        """Post here. In a direct message nobody is mentioned: its one reader is the requester."""
        if not self.own_dm:
            return await self.channel.send(**message)
        message["allowed_mentions"] = discord.AllowedMentions.none()
        try:
            return await self.channel.send(**message)
        except discord.HTTPException as err:
            raise ToolError("could not post in the private chat") from err


async def card_place(
    c: discord.Client,
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    origin: Place | None = None,
) -> CardPlace:
    """The place `channel_id` names, once the requester and the agent may both post there."""
    requester_id = _require_discord_identity(auth)
    guild_id = _require_guild_id(auth)
    guild, member = await _resolve_member(c, guild_id, requester_id)
    raw_channel = await _resolve_channel(c, channel_id)
    if isinstance(raw_channel, discord.DMChannel):
        if raw_channel.recipient is None or str(raw_channel.recipient.id) != requester_id:
            raise ToolError("this private chat is not the requester's")
        await require_channel_writable(
            runtime, auth, channel_id=str(raw_channel.id), origin=origin, own_dm=True
        )
        return CardPlace(raw_channel, guild.name)
    channel = _require_guild_channel(raw_channel, guild_id)
    if isinstance(channel, discord.Thread):
        # Thread.permissions_for needs the parent in the guild cache;
        # the per-call REST client starts with an empty one.
        await _ensure_thread_parent_cached(channel)
        await _check_thread_view(c, channel, member, requester_id)
    _check_send_permission(channel, member)
    await _require_discord_channel_writable(runtime, auth, channel, origin=origin)
    if not isinstance(channel, discord.abc.Messageable):
        raise ToolError("channel does not support sending messages")
    return CardPlace(channel)
