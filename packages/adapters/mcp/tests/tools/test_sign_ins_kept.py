"""What keeps a person's MCP sign-in on purpose: only the person, their account or their
workspace ends it. A new place that ends or keeps sign-ins is added to `_KEPT`."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
import pytest
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.agent_lifecycle import archive_agent_and_cleanup
from daimon.core.agent_mcp_credentials import remove_agent_mcp_token, save_agent_mcp_credential
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import agent_mcp_credentials, connector_tokens, workspace_members
from daimon.core.stores.domain import WebPersonRow
from daimon.core.web_admin import WebAdmin, change_person
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.mcp_sign_ins import SIGN_IN_URL, SignInVaults, record_sign_in, store_token
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity
from .test_agent_removal import _detach_mcp_server_impl, _runtime

_AGENT = "ag_docs"


@dataclass
class Place:
    client: AsyncAnthropic
    sessions: async_sessionmaker[AsyncSession]
    fernet: MultiFernet
    person: WebPersonRow
    admin: uuid.UUID


async def _server_removed(p: Place) -> None:
    await _detach_mcp_server_impl(
        _runtime(p.client, session_factory=p.sessions),
        auth_identity(p.admin, p.person.tenant_id, token_kind="cli"),
        agent_name="docs-bot",
        server_name="docs",
    )


async def _shared_key_saved(p: Place) -> None:
    await save_agent_mcp_credential(
        sessionmaker=p.sessions,
        fernet=p.fernet,
        tenant_id=p.person.tenant_id,
        agent_id=derive_agent_uuid(tenant_id=p.person.tenant_id, ma_agent_id=_AGENT),
        mcp_server_url=SIGN_IN_URL,
        plaintext_token="shared",
    )


async def _shared_key_removed(p: Place) -> None:
    await _shared_key_saved(p)
    await remove_agent_mcp_token(
        p.client,
        sessionmaker=p.sessions,
        tenant_id=p.person.tenant_id,
        agent_id=derive_agent_uuid(tenant_id=p.person.tenant_id, ma_agent_id=_AGENT),
        mcp_server_url=SIGN_IN_URL,
        public_url=None,
    )
    async with p.sessions() as db:
        left = await agent_mcp_credentials.list_credentials(
            db,
            tenant_id=p.person.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=p.person.tenant_id, ma_agent_id=_AGENT),
        )
    assert left == (), "the shared key itself is gone"


async def _agent_archived(p: Place) -> None:
    await archive_agent_and_cleanup(
        p.client,
        p.sessions,
        tenant_id=p.person.tenant_id,
        name="docs-bot",
        agent=_agent(p.person.tenant_id, p.admin),
        scope=resource_scope(tenant_id=str(p.person.tenant_id)),
    )


async def _person_suspended(p: Place) -> None:
    async with p.sessions.begin() as db:
        admin = WebAdmin(tenant_id=p.person.tenant_id, account_id=p.admin, role="owner")
        await change_person(db, admin, datetime.now(UTC), p.person.id, status="suspended")


async def _person_left(p: Place) -> None:
    async with p.sessions.begin() as db:
        await workspace_members.delete_member(
            db, tenant_id=p.person.tenant_id, platform_user_id="person", now=datetime.now(UTC)
        )


# Place: what it does, and whether Daimon's own token stays beside the vault copy.
_KEPT: dict[str, tuple[Callable[[Place], Awaitable[None]], bool]] = {
    "the server is removed from the agent": (_server_removed, True),
    "an admin saves a shared key for the server": (_shared_key_saved, True),
    "an admin removes the shared key": (_shared_key_removed, True),
    "the person is suspended": (_person_suspended, True),
    "the person leaves the workspace": (_person_left, True),
    # Nothing can use the agent again, so its vault copy is out of reach.
    "the agent is archived": (_agent_archived, False),
}


def _agent(tenant_id: uuid.UUID, creator: uuid.UUID):
    return ma_agent(
        id=_AGENT,
        name="docs-bot",
        metadata={
            "daimon_tenant": str(tenant_id),
            "daimon_name": "docs-bot",
            "daimon_account": str(creator),
        },
        mcp_servers=[{"name": "docs", "type": "url", "url": SIGN_IN_URL}],
    )


@pytest.mark.parametrize("place", _KEPT)
async def test_these_places_keep_a_persons_sign_in(
    db_session: AsyncSession, committing_sessionmaker: async_sessionmaker[AsyncSession], place: str
) -> None:
    act, token_stays = _KEPT[place]
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    person = await make_web_person(db_session, tenant=tenant, account=account)
    await make_platform_principal(
        db_session, platform=tenant.platform, external_id="person", tenant=tenant, account=account
    )
    admin = await make_account(db_session, tenant=tenant)
    agent, vaults, fernet = _agent(tenant.id, admin.id), SignInVaults(), make_fernet()
    body = agent.model_dump(mode="json")
    vaults.router.add_agent_list(agent)
    vaults.router.add_agent(agent)
    for path in (f"/v1/agents/{_AGENT}", f"/v1/agents/{_AGENT}/archive"):
        vaults.router.add("POST", path, lambda _r, _m: httpx.Response(200, json=body))
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT)
    owner = {"tenant_id": tenant.id, "account_id": person.account_id, "agent_id": agent_id}
    await record_sign_in(db_session, **owner)
    await store_token(db_session, fernet, **owner)
    await workspace_members.upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id="person",
        is_admin=False,
        now=datetime.now(UTC),
    )
    await db_session.commit()
    copy = vaults.hold(person.account_id, agent_id)

    await act(Place(vaults.client(), committing_sessionmaker, fernet, person, admin.id))

    assert list(vaults.credentials) == [copy], "their vault keeps the sign-in"
    async with committing_sessionmaker() as db:
        left = await connector_tokens.list_connector_tokens(db, **owner)
    assert bool(left) is token_stays, "Daimon's own copy"
