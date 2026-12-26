"""Make the bot leave a Discord server, and archive its workspace.

The operator command `daimon tenants leave discord <server id>` uses this. A
removed workspace stays removed only when the bot is gone from its server, since
a bot that is still there is a way back in. The command runs in its own process,
so it cannot take the bot's in-process `_guild_lifecycle_lock_for` lock. It does
not need to: it refuses a server that is on the list of allowed workspaces, and for
a server that is not, `provision_tenant` and `set_provision_status(clear_archive=True)`
refuse inside their own transaction, under the tenant row lock. The bot can then only
archive, which is what the command does as well.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Literal

import httpx
from daimon.core._models import UsageEvent
from daimon.core.discord_rest import DISCORD_API
from daimon.core.errors import StoreError
from daimon.core.stores import tenant_ledger
from daimon.core.stores.tenants import get_tenant_dependent_counts
from daimon.core.workspace_admission import AllowedWorkspaces
from pydantic import SecretStr
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

_TIMEOUT_S = 15.0


@dataclass(frozen=True)
class WorkspaceReview:
    """What an operator sees before the bot leaves."""

    external_id: str
    name: str | None
    balance: Decimal
    routines: int
    last_use: datetime | None
    archived: bool


def refuse_if_allowed(allowed: AllowedWorkspaces, *, guild_id: str) -> None:
    """The bot only leaves a server that the list does not name, or no list is set."""
    if not allowed.restricts("discord"):
        raise StoreError(
            "No list of allowed Discord servers is set, so every server is allowed. "
            "Set DAIMON_ALLOWED_WORKSPACES__DISCORD first, or the bot would be added back."
        )
    if allowed.allows("discord", guild_id):
        raise StoreError(f"Discord server {guild_id} is on the allowed list. Nothing was changed.")


async def review_workspace(
    session: AsyncSession, *, tenant_id: uuid.UUID, external_id: str, name: str | None
) -> WorkspaceReview | None:
    """The workspace's balance, routines and last use; None when it has no record."""
    from daimon.core.stores.tenants import get_tenant

    tenant = await get_tenant(session, tenant_id)
    if tenant is None:
        return None
    counts = await get_tenant_dependent_counts(session, tenant_id=tenant_id)
    last_use = (
        await session.execute(
            select(func.max(UsageEvent.occurred_at)).where(UsageEvent.tenant_id == tenant_id)
        )
    ).scalar_one()
    return WorkspaceReview(
        external_id=external_id,
        name=name,
        balance=await tenant_ledger.get_balance(session, tenant_id=tenant_id),
        routines=counts.routines,
        last_use=last_use,
        archived=tenant.archived_at is not None,
    )


def _client(token: SecretStr, transport: httpx.AsyncBaseTransport | None) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=DISCORD_API,
        headers={
            "Authorization": f"Bot {token.get_secret_value()}",
            "User-Agent": "DiscordBot (https://github.com/pymc-labs/daimon, 1)",
        },
        transport=transport,
        timeout=_TIMEOUT_S,
    )


async def server_name(
    token: SecretStr, guild_id: str, *, transport: httpx.AsyncBaseTransport | None = None
) -> str | None:
    """The server's name as Discord gives it, or None when the bot cannot read it."""
    try:
        async with _client(token, transport) as client:
            response = await client.get(f"/guilds/{guild_id}")
    except httpx.HTTPError:
        return None
    if response.status_code != 200:
        return None
    name = response.json().get("name")
    return name if isinstance(name, str) else None


async def leave_server(
    token: SecretStr, guild_id: str, *, transport: httpx.AsyncBaseTransport | None = None
) -> Literal["left", "not_in_server"]:
    """Ask Discord to remove the bot from the server (by id, never by name)."""
    try:
        async with _client(token, transport) as client:
            response = await client.delete(f"/users/@me/guilds/{guild_id}")
    except httpx.HTTPError as error:
        raise StoreError(
            f"Discord could not be reached ({type(error).__name__}). Nothing changed."
        ) from error
    if response.status_code == 204:
        return "left"
    if response.status_code == 404:
        return "not_in_server"
    if response.status_code == 429:
        raise StoreError("Discord asked to slow down. Wait a minute and run the command again.")
    raise StoreError(f"Discord refused to remove the bot (HTTP {response.status_code}).")
