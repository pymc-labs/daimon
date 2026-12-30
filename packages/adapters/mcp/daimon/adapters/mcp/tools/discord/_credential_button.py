"""Post the credential-request card to a Discord channel.

Posted from the MCP process (Cloud Run); dispatched later by the Discord bot
process (worker VM) via `CredentialRequestButton`, a `discord.ui.DynamicItem`
matching `CUSTOM_ID_TEMPLATE`, and edited in place by that same process once
the form comes back. The two processes cannot import each other
(import-linter's independence contract), so the copy the card wears is built
by `daimon.core.posted_controls` and drawn by `_posted_card.build_card_view`
— never spelled out here. A divergent copy would silently desync the posted
card from the one the bot edits it into.

The card is a components-v2 `LayoutView`, which is why nothing here sends
`content`: such a message may not carry any. The footer's requester mention
is the one and only ping in a request's whole lifecycle — every later edit
goes out with mentions suppressed.

Where it may go is `_card_place`'s to say.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import cast

import discord
import structlog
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
from daimon.core.connections.connect_card import Shown
from daimon.core.continuity.messages import ConfigurationChange
from daimon.core.credential_requests import (
    CredentialRequestKind,
    discord_card_channel,
    split_skill_repo_target,
)
from daimon.core.github_repo_auth import normalize_owner_repo
from daimon.core.posted_controls import (
    CardKind,
    CardState,
    RefusalReason,
    build_posted_card,
    dm_card,
)
from daimon.core.stores.direct_messages import is_dm_thread
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.tenants import get_tenant
from fastmcp.exceptions import ToolError
from sqlalchemy.exc import SQLAlchemyError

_log = structlog.get_logger()

_REPO_KINDS: frozenset[CredentialRequestKind] = frozenset({"repo", "skill_repo"})


def _repo_display(kind: CredentialRequestKind, target: str) -> str | None:
    """`owner/repo` for the two repo kinds, `None` for every other kind.

    The repo kinds pack `repo_url@branch#path` into `target`; the card names
    the repo, not the packed string.
    """
    if kind not in _REPO_KINDS:
        return None
    repo_url, _, _ = split_skill_repo_target(target)
    return normalize_owner_repo(repo_url)


async def _post_credential_button_impl(  # pyright: ignore[reportUnusedFunction]
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    kind: CredentialRequestKind,
    target: str,
    token: str,
    agent_name: str,
    purpose: str,
    expires_at: datetime,
    responder_name: str,
    branch: str | None = None,
    origin: Place | None = None,
    shown: Shown | None = None,
) -> str:
    """Post the `requested` card for one credential request.

    Returns the sent message id, which the caller records on the row so the
    bot process can find this exact message to edit later.

    `purpose` is the agent's reason for asking. It is deliberately not
    rendered: the card's own facts already say what the value is for and who
    can use it, and a model-authored sentence on a public card is the one
    place an injected mention could reach the channel.

    `branch` is required for the two repo kinds: the card names it, and
    `build_posted_card` raises for a request that arrives without it.
    """
    requester_id = _require_discord_identity(auth)
    bot_token = _require_bot_token(runtime)

    card = build_posted_card(
        kind=kind,
        state="requested",
        agent_name=agent_name,
        responder_name=responder_name,
        target=target,
        requester_platform_user_id=requester_id,
        expires_at=expires_at,
        token=token,
        repo=_repo_display(kind, target),
        branch=branch,
        shown=None if shown is None else shown.model_dump(mode="json"),
    )
    async with rest_client(bot_token) as c:
        place = await card_place(c, runtime, auth, channel_id=channel_id, origin=origin)
        sent = await place.send(
            view=build_card_view(place.shown(card)),
            allowed_mentions=discord.AllowedMentions(
                users=True, everyone=False, roles=False, replied_user=False
            ),
        )
        return str(sent.id)


async def edit_card_state(
    runtime: McpRuntime,
    *,
    row: CredentialRequestRow,
    state: CardState,
    outcome: ConfigurationChange | None = None,
    refusal: RefusalReason | None = None,
) -> None:
    """Edit one card into `state` from the mcp process. Never raises.

    The OAuth callback lands here rather than in the bot process, and so does a request that
    a newer form of the same person, thread and agent replaced. The durable outcome is already
    recorded when this runs, so a process with no Discord bot token (the mcp service can be
    deployed without one) or an unreachable message only costs the card its final words.

    A row with no thread or message id never had a card to edit.
    """
    card_channel = discord_card_channel(row)
    if card_channel is None or row.posted_message_id is None:
        return
    card = build_posted_card(
        kind=cast("CardKind", row.kind),
        state=state,
        agent_name=row.target_name or "the agent",
        responder_name=row.responder_name or "Daimon",
        target=row.target,
        requester_platform_user_id=row.requester_platform_user_id,
        expires_at=row.expires_at,
        token=row.token,
        outcome=outcome,
        refusal=refusal,
        shown=row.shown,
    )
    try:
        async with rest_client(_require_bot_token(runtime)) as c:
            if is_dm_thread("discord", row.origin_thread_id or ""):
                card = dm_card(card, await _server_name(c, runtime, row.tenant_id))
            message = c.get_partial_messageable(int(card_channel)).get_partial_message(
                int(row.posted_message_id)
            )
            await message.edit(
                view=build_card_view(card), allowed_mentions=discord.AllowedMentions.none()
            )
    except (ToolError, ValueError, SQLAlchemyError, discord.DiscordException) as err:
        _log.warning(
            "posted_card.edit_failed", err_type=type(err).__name__, kind=row.kind, state=state
        )


async def _server_name(c: discord.Client, runtime: McpRuntime, tenant_id: uuid.UUID) -> str | None:
    """The server a card in a direct message is from; None when Discord does not say."""
    async with runtime.session_factory() as session:
        tenant = await get_tenant(session, tenant_id)
    if tenant is None:
        return None
    try:
        return (await c.fetch_guild(int(tenant.external_id))).name
    except discord.HTTPException:
        return None
