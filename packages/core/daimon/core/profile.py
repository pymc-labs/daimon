"""A person's own data in a workspace: memory, connected accounts and sign-ins.

Every function acts on the account it is given and nothing else: no argument names another
person, so nobody reaches anyone's data through it. The caller reads the account from its own
session and passes the acting `Subject`, which must not be an agent key: a long-lived key never
manages a person's data on their behalf.

Memory is the personal store each agent keeps for the person, with Anthropic or, for an
agent whose record is Daimon's, in Daimon's own database (`stores.selfhosted_memory`). A
connected account is a saved Microsoft 365 or Slack access; `connections.sign_in` has the
person's sign-ins to connections. Disconnecting deletes what Daimon holds; it does not ask the
other service to revoke the grant.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

import anthropic
from anthropic import AsyncAnthropic
from daimon.core.authz import Subject
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.errors import UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_store import AnthropicMemoryStore
from daimon.core.memory_view import delete_memory_records
from daimon.core.mux_backend import resource_scope
from daimon.core.platform_words import words_for
from daimon.core.stores import (
    agent_memory_stores,
    identity,
    selfhosted_memory,
    tenants,
    web_identities,
)
from daimon.core.stores import microsoft_user_tokens as microsoft_store
from daimon.core.stores import slack_user_tokens as slack_store
from mux.errors import ProviderError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type ConnectionKind = Literal["microsoft", "slack"]


class ProfileRefused(UserFacingError):
    """The person may not do this; the message is safe to show them."""


def _own_data(subject: Subject) -> None:
    if subject.via_agent_key:
        raise ProfileRefused("An agent key can't manage a person's data.")


@dataclass(frozen=True, slots=True)
class ErasableMemoryAgent:
    id: str
    name: str


async def resolve_agent_names(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    agent_ids: set[uuid.UUID],
    records: async_sessionmaker[AsyncSession] | None = None,
) -> dict[uuid.UUID, str]:
    """Resolve labels only for the given tenant-scoped references."""
    if not agent_ids or (client is None and records is None):
        return {}
    names: dict[uuid.UUID, str] = {}
    try:
        agents = await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
    except (anthropic.APIError, ProviderError):
        # A catalog outage must not hide a person's own erasure targets.
        agents = (
            await list_agents_by_tenant(None, tenant_id=tenant_id, records=records)
            if records is not None
            else []
        )
    for agent in agents:
        agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
        if agent_id in agent_ids:
            names[agent_id] = str(agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name)
    return names


async def list_erasable_memory_agents(
    sessionmaker: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic | None,
    *,
    subject: Subject,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> list[ErasableMemoryAgent]:
    """The caller's live personal-store pointers, with labels but no stored notes."""
    _own_data(subject)
    async with sessionmaker() as session:
        provider = await agent_memory_stores.list_live_personal_memory_stores(
            session, tenant_id=tenant_id, account_id=account_id
        )
        selfhosted = await selfhosted_memory.list_live_personal_stores(
            session, tenant_id=tenant_id, account_id=account_id
        )
    agent_ids = {agent_id for agent_id, _ in (*provider, *selfhosted)}
    names = await resolve_agent_names(
        client, tenant_id=tenant_id, agent_ids=agent_ids, records=records
    )
    return [
        ErasableMemoryAgent(str(agent_id), names.get(agent_id, "Removed agent"))
        for agent_id in sorted(agent_ids)
    ]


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
    """Something connected to the person's account that they can disconnect."""

    kind: ConnectionKind
    label: str


_TOKEN_LABELS: dict[ConnectionKind, str] = {
    "microsoft": "Microsoft 365",
    "slack": words_for("slack").label,
}


async def list_connections(
    session: AsyncSession, *, subject: Subject, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> list[Connection]:
    """Saved Microsoft 365 and Slack access in this workspace."""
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
