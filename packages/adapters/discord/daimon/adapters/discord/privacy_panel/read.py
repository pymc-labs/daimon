"""The reads behind the panel: whose account, in which servers, and what deleting removes.

None creates an account. The command shows "no account" only when these find none; a read
that fails raises, and the caller says that it could not check.
"""

from __future__ import annotations

import uuid
from dataclasses import replace

from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.privacy_panel.state import HeldAccount, PrivacyPanel
from daimon.core.monitoring import monitors_any
from daimon.core.privacy import (
    PurgePreview,
    account_other_providers,
    account_tenants,
    collect_purge_preview,
    place_names,
)
from daimon.core.stores import identity as identity_store
from daimon.core.stores.direct_messages import get_conversation
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

#: Discord allows 100 characters in a dropdown row; a name and its reference fit.
_NAME_CHARS = 75


async def resolve_privacy_account(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform_user_id: str,
) -> uuid.UUID | None:
    """Return the account_id for this Discord user, or None if no principal exists.

    D-SCOPE-02: must NOT create a principal on miss. Uses the read-only
    `find_platform_principal` helper.
    """
    principal = await identity_store.find_platform_principal(
        session,
        tenant_id=tenant_id,
        platform="discord",
        external_id=platform_user_id,
    )
    return None if principal is None else principal.account_id


async def read_dm_accounts(
    session: AsyncSession, client: discord.Client, *, user_id: int, channel_id: int | None
) -> tuple[HeldAccount, ...]:
    """The person's accounts in every server, for a direct message: the one this
    conversation is with first, then the last used."""
    platform_user_id = str(user_id)
    principals = await identity_store.list_platform_principals_for_user(
        session, platform="discord", external_id=platform_user_id
    )
    talking_to = await get_conversation(
        session,
        platform="discord",
        route_key=str(channel_id),
        external_user_id=platform_user_id,
    )
    if talking_to is not None:
        principals.sort(key=lambda p: p.tenant_id != talking_to.tenant_id)
    theirs: dict[uuid.UUID, uuid.UUID] = {}
    for principal in principals:
        theirs.setdefault(principal.account_id, principal.tenant_id)
    reach = {account_id: await account_tenants(session, account_id) for account_id in theirs}

    names: dict[uuid.UUID, str] = {}
    for tenant_id in frozenset[uuid.UUID]().union(*reach.values()):
        tenant = await get_tenant(session, tenant_id)
        on_discord = tenant is not None and tenant.platform == "discord"
        name = server_name(client, tenant.external_id) if tenant and on_discord else None
        names[tenant_id] = (name or "").strip()[:_NAME_CHARS]
    shown = place_names(names, unnamed="Unnamed server")
    return tuple(
        HeldAccount(
            account_id,
            tenant_id,
            tenant_ids=reach[account_id],
            servers=(
                shown[tenant_id],
                *sorted(shown[t] for t in reach[account_id] if t != tenant_id),
            ),
        )
        for account_id, tenant_id in theirs.items()
    )


async def choose_account(panel: PrivacyPanel, account: HeldAccount) -> PrivacyPanel:
    """`panel` on `account`, with what its text says about that account."""
    sm = panel.runtime.sessionmaker
    async with sm() as session:
        monitored = False
        for tenant_id in account.tenant_ids or (account.tenant_id,):
            monitored = monitored or await monitors_any(
                session, panel.runtime.settings, tenant_id=tenant_id, platform="discord"
            )
    providers = await account_other_providers(sm, account_id=account.account_id)
    return replace(panel, chosen=account, monitored=monitored, providers=providers)


async def load_purge_preview(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
) -> PurgePreview:
    """Thin wrapper around daimon.core.privacy.collect_purge_preview."""
    return await collect_purge_preview(sm=session_factory, account_id=account_id)
