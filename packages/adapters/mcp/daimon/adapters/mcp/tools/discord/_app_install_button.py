"""Post the GitHub App install-page link as a Discord link button.

Posted from the MCP process (Cloud Run). Unlike the credential button
(`_credential_button.py`), this button carries no custom id and is never
dispatched by the Discord bot process (worker VM) — Discord opens the ``url``
directly when the button is clicked. That is the load-bearing difference
from the credential button: it is what stops a future reader from "completing"
this by adding a bot-process handler. Nothing here creates a request row, a
minted token, an expiry, or a dynamic item, and nothing should.

Where it may go is `_card_place`'s to say.

Imports the install-URL builder from `daimon.core.github_app_auth` — that is
the single place the URL is constructed. This module defines no URL template
and no local builder.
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
from daimon.core.github_app_auth import build_app_install_url
from daimon.core.notice_facts import fact_lines
from daimon.core.outbound.opt_out import untag_opted_out


def _build_message_body(*, who: str, purpose: str) -> str:
    return (
        f"{who} to reach a private GitHub repository "
        f"({purpose}) — installing the GitHub App grants read access to the "
        "repositories you choose, so skill sync and repo cloning can reach them "
        "without anyone pasting a token.\n"
        "Click the button below to open the install page on GitHub."
    )


async def _post_app_install_button_impl(  # pyright: ignore[reportUnusedFunction]
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    slug: str,
    purpose: str,
) -> str:
    """Post the App install link as a Discord link button. Returns the sent message id."""
    requester_id = _require_discord_identity(auth)
    bot_token = _require_bot_token(runtime)

    url = build_app_install_url(slug)
    button: discord.ui.Button[discord.ui.View] = discord.ui.Button(
        style=discord.ButtonStyle.link,
        label="Install GitHub App",
        url=url,
    )
    view: discord.ui.View = discord.ui.View(timeout=None)
    view.add_item(button)

    async with rest_client(bot_token) as c:
        place = await card_place(c, runtime, auth, channel_id=channel_id)
        if place.dm_server is not None:
            said = _build_message_body(who="You want", purpose=purpose)
            server = fact_lines(("Server", discord.utils.escape_markdown(place.dm_server)))
            return str((await place.send(content=f"{said}\n-# {server}", view=view)).id)
        # Someone who asked never to be tagged is named, not pinged.
        content = await untag_opted_out(
            runtime.session_factory,
            tenant_id=auth.tenant_id,
            platform="discord",
            text=_build_message_body(who=f"<@{requester_id}> wants", purpose=purpose),
        )
        ping = f"<@{requester_id}>" in content
        sent = await place.send(
            content=content,
            view=view,
            allowed_mentions=discord.AllowedMentions(
                users=ping, everyone=False, roles=False, replied_user=False
            ),
        )
        return str(sent.id)
