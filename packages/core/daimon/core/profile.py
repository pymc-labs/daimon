"""A person's own data in a workspace: memory, connected accounts and sign-ins.

Every function acts on the account it is given and nothing else: no argument names another
person, so nobody reaches anyone's data through it. The caller reads the account from its own
session and passes the acting `Subject`, which must not be an agent key: a long-lived key never
manages a person's data on their behalf.

Memory is the personal store each agent keeps for the person, with Anthropic or, for an
agent whose record is Daimon's, in Daimon's own database (`stores.selfhosted_memory`). A
connected account is a saved Microsoft 365 or Slack access, or an MCP server the person signed
in to. Disconnecting deletes what Daimon holds; it does not ask the other service to revoke the
grant.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

import anthropic
from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.authz import Subject
from daimon.core.errors import UserFacingError
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.mcp_vault import hold_agent_vault_lock
from daimon.core.memory_store import AnthropicMemoryStore
from daimon.core.memory_view import delete_memory_records
from daimon.core.mux_backend import platform_scope, resource_scope
from daimon.core.mux_compat import delete_credential, list_credentials, list_vaults
from daimon.core.platform_words import words_for
from daimon.core.stores import (
    agent_memory_stores,
    connector_tokens,
    identity,
    selfhosted_memory,
    tenants,
    web_identities,
)
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores import microsoft_user_tokens as microsoft_store
from daimon.core.stores import slack_user_tokens as slack_store
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type ConnectionKind = Literal["microsoft", "slack", "mcp"]


class ProfileRefused(UserFacingError):
    """The person may not do this; the message is safe to show them."""


def _own_data(subject: Subject) -> None:
    if subject.via_agent_key:
        raise ProfileRefused("An agent key can't manage a person's data.")


@dataclass(frozen=True, slots=True)
class PersonalMemory:
    """One agent's personal memory for the person: its files, by path."""

    agent_id: uuid.UUID
    paths: tuple[str, ...]


async def list_personal_memory(
    session: AsyncSession,
    client: AsyncAnthropic,
    *,
    subject: Subject,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> list[PersonalMemory]:
    """The person's personal memory with each agent that holds any, files listed."""
    _own_data(subject)
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(account_id))
    stores = await agent_memory_stores.list_live_personal_memory_stores(
        session, tenant_id=tenant_id, account_id=account_id
    )
    paths: dict[uuid.UUID, list[str]] = {}
    for agent_id, store_id in stores:
        try:
            records = await AnthropicMemoryStore(client, store_id, scope).records()
        except anthropic.NotFoundError:
            continue  # the store is gone, so is the memory
        paths.setdefault(agent_id, []).extend(r.path for r in records)
    for agent_id, daimon_id in await selfhosted_memory.list_live_personal_stores(
        session, tenant_id=tenant_id, account_id=account_id
    ):
        rows = await selfhosted_memory.list_memories(
            session, tenant_id=tenant_id, store_id=daimon_id
        )
        paths.setdefault(agent_id, []).extend(path for _, path, _ in rows)
    return [PersonalMemory(agent_id, tuple(sorted(p))) for agent_id, p in paths.items() if p]


async def forget_personal_memory(
    session: AsyncSession,
    client: AsyncAnthropic,
    *,
    subject: Subject,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> int:
    """Delete the person's memories with one agent; how many went.

    Daimon's store is cleared in one statement. On Anthropic each memory listed here is
    deleted only while unchanged, so one written meanwhile stays, as in the `memory`
    command. The stores and their bindings stay.
    """
    _own_data(subject)
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(account_id))
    stores = dict(
        await agent_memory_stores.list_live_personal_memory_stores(
            session, tenant_id=tenant_id, account_id=account_id
        )
    )
    daimon_id = dict(
        await selfhosted_memory.list_live_personal_stores(
            session, tenant_id=tenant_id, account_id=account_id
        )
    ).get(agent_id)
    store_id = stores.get(agent_id)
    if store_id is None and daimon_id is None:
        raise ProfileRefused("You have no memory with this agent.")
    removed = 0
    if daimon_id is not None:
        removed = await selfhosted_memory.clear_memories(
            session, tenant_id=tenant_id, store_id=daimon_id
        )
    if store_id is None:
        return removed
    store = AnthropicMemoryStore(client, store_id, scope)
    try:
        records = await store.records()
    except anthropic.NotFoundError:
        if daimon_id is None:
            raise ProfileRefused("You have no memory with this agent.") from None
        return removed
    return removed + await delete_memory_records(store, records)


@dataclass(frozen=True, slots=True)
class Connection:
    """Something connected to the person's account that they can disconnect.

    `key` names it to `disconnect`: the server URL for an MCP sign-in, else empty.
    `agent_id` is set only for an MCP sign-in.
    """

    kind: ConnectionKind
    label: str
    key: str = ""
    agent_id: uuid.UUID | None = None


_TOKEN_LABELS: dict[ConnectionKind, str] = {
    "microsoft": "Microsoft 365",
    "slack": words_for("slack").label,
}


async def list_connections(
    session: AsyncSession, *, subject: Subject, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> list[Connection]:
    """Saved Microsoft 365 and Slack access, and MCP sign-ins, in this workspace."""
    _own_data(subject)
    principals = [
        p
        for p in await identity.list_platform_principals_for_account(session, account_id=account_id)
        if p.tenant_id == tenant_id
    ]
    found: list[Connection] = []
    tenant = await tenants.get_tenant(session, tenant_id)
    for p in principals:
        if (
            p.platform == "teams"
            and await microsoft_store.count_microsoft_user_tokens(
                session, tenant_id=tenant_id, user_id=p.external_id
            )
            > 0
        ):
            found.append(Connection("microsoft", _TOKEN_LABELS["microsoft"]))
        if (
            p.platform == "slack"
            and tenant is not None
            and await slack_store.get_slack_user_token(
                session, team_id=tenant.external_id, slack_user_id=p.external_id
            )
            is not None
        ):
            found.append(Connection("slack", _TOKEN_LABELS["slack"]))
    for sign_in in await flows_store.list_account_sign_ins(
        session, tenant_id=tenant_id, account_id=account_id
    ):
        found.append(
            Connection(
                "mcp", sign_in.server_name, key=sign_in.mcp_server_url, agent_id=sign_in.agent_id
            )
        )
    return found


async def disconnect_token(
    session: AsyncSession,
    *,
    subject: Subject,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    kind: Literal["microsoft", "slack"],
) -> int:
    """Delete the person's saved Microsoft 365 or Slack access here; how many rows went."""
    _own_data(subject)
    platform = "teams" if kind == "microsoft" else "slack"
    tenant = await tenants.get_tenant(session, tenant_id)
    deleted = 0
    for p in await identity.list_platform_principals_for_account(session, account_id=account_id):
        if p.tenant_id != tenant_id or p.platform != platform:
            continue
        if kind == "microsoft":
            deleted += await microsoft_store.delete_microsoft_user_token(
                session, tenant_id=tenant_id, user_id=p.external_id
            )
        elif tenant is not None:
            token = await slack_store.get_slack_user_token(
                session, team_id=tenant.external_id, slack_user_id=p.external_id
            )
            if token is not None:
                await slack_store.delete_slack_user_token(
                    session, team_id=tenant.external_id, slack_user_id=p.external_id
                )
                deleted += 1
    return deleted


async def disconnect_mcp_sign_in(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    subject: Subject,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    server_url: str,
) -> bool:
    """End the person's own sign-in to one server on one agent, everywhere it is kept.

    Daimon's own token goes first, so the relay stops at once and no refresh or vault mirror
    brings it back. Then the copy in each of the person's vaults for the agent (a Slack-turn
    vault included), under the vault lock. The completed mark goes last, together with any
    token a sign-in stored meanwhile: a failure raises with the sign-in still listed, and a
    retry finishes. False when nothing was left. A token the agent shares is not theirs and stays.
    """
    _own_data(subject)

    async def forget_tokens(session: AsyncSession) -> int:
        return await connector_tokens.delete_own_connector_tokens(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=agent_id,
            server_url=server_url,
        )

    async with sessionmaker() as session, session.begin():
        removed = await forget_tokens(session)
    prefix = f"daimon-mcp:{account_id}:{agent_id}"
    listing = platform_scope("daimon.core.profile:disconnect_mcp_sign_in")
    vault_ids: list[str] = []
    if anthropic_configured(client):  # with no key there is no vault to clear
        vault_ids = [
            vault.id
            async for vault in list_vaults(client, scope=listing)
            if vault.archived_at is None
            and (vault.display_name == prefix or vault.display_name.startswith(prefix + ":"))
        ]
    owner = resource_scope(tenant_id=str(tenant_id), account_id=str(account_id))
    async with hold_agent_vault_lock(
        sessionmaker, account_id=account_id, agent_id=agent_id
    ) as locked:
        for vault_id in vault_ids:
            try:
                held = [
                    credential.id
                    async for credential in list_credentials(client, vault_id, scope=owner)
                    if credential.auth.type == "mcp_oauth"
                    and same_mcp_url(credential.auth.mcp_server_url, server_url)
                ]
            except anthropic.NotFoundError:
                continue  # deleted since it was listed, with everything in it
            for credential_id in held:
                try:
                    await delete_credential(client, vault_id, credential_id, scope=owner)
                except anthropic.NotFoundError:
                    continue
                removed += 1
        removed += await flows_store.forget_account_sign_in(
            locked,
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=agent_id,
            server_url=server_url,
        )
        # After the mark: a sign-in stores its token before its mark, so none stays unlisted.
        removed += await forget_tokens(locked)
    return removed > 0


async def unlink_web_sign_in(
    session: AsyncSession,
    *,
    subject: Subject,
    tenant_id: uuid.UUID,
    person_id: uuid.UUID,
    identity_id: uuid.UUID,
) -> bool:
    """Detach one of the person's own web sign-ins; False when it is not theirs.

    The last sign-in stays: without one the person could not come back.
    """
    _own_data(subject)
    mine = await web_identities.list_for_person(session, person_id=person_id)
    target = next((i for i in mine if i.id == identity_id and i.tenant_id == tenant_id), None)
    if target is None:
        return False
    if len(mine) < 2:
        raise ProfileRefused("This is your only sign-in. Add another before removing it.")
    await web_identities.delete_identity(
        session,
        tenant_id=tenant_id,
        provider=target.provider,
        issuer=target.issuer,
        subject=target.subject,
    )
    return True
