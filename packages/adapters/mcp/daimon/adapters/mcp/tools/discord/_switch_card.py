"""Post Daimon's own provider card to a turn's Discord conversation.

For a turn whose provider shows no confirmation card (OpenAI, Gemini): the
card is posted from the MCP process and pressed in the Discord bot process
(`daimon.adapters.discord.posted_controls.switch_card`), which re-verifies the
switch before applying it. It reaches only a place the requester can see and
Daimon may write (`_card_place`).
"""

from __future__ import annotations

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.discord._card_place import card_place
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    _require_discord_identity,  # pyright: ignore[reportPrivateUsage]
    rest_client,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.discord._posted_card import build_card_view
from daimon.core.authz import Place
from daimon.core.posted_controls import PostedCard


async def post_switch_card(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    card: PostedCard,
    origin: Place,
) -> str:
    """Post `card` into `channel_id` (the turn's thread or direct message); the message id."""
    requester_id = _require_discord_identity(auth)
    async with rest_client(_require_bot_token(runtime)) as c:
        place = await card_place(c, runtime, auth, channel_id=channel_id, origin=origin)
        sent = await place.send(
            view=build_card_view(place.shown(card)),
            # The footer's mention pings the requester alone.
            allowed_mentions=discord.AllowedMentions(
                users=[discord.Object(id=int(requester_id))],
                everyone=False,
                roles=False,
                replied_user=False,
            ),
        )
        return str(sent.id)
