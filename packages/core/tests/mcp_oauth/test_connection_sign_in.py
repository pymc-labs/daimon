"""A person's sign-in to a connection: the grant is stored for that person, that connection
and that address only, and a connection that went or moved while they signed in gets none."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from daimon.core.connections import sign_in
from daimon.core.connections.model import Person
from daimon.core.stores import connections as connections_store
from daimon.core.stores import connector_tokens as token_store
from daimon.core.stores import credential_requests as requests_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import McpOAuthFlowRow
from daimon.core.stores.tenants import get_tenant
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
ROOT = "https://daimon.example.com"
URL = "https://docs.example.com/mcp"
FERNET = make_fernet()


async def _begun(session: AsyncSession) -> tuple[Person, ConnectionRow, McpOAuthFlowRow, str]:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    person = Person(tenant.id, account.id, "discord", "u-1", "g-1")
    conn = await connections_store.create_connection(
        session,
        tenant_id=tenant.id,
        key="docs",
        name="Docs",
        url=URL,
        sign_in="person",
        signed_server=None,
        added_by=None,
    )
    link = await sign_in.begin(session, person, conn, ROOT, NOW)
    state = parse_qs(urlsplit(link).query)["state"][0]
    flow = await flows_store.get_flow(session, state=state)
    assert flow is not None
    flow = await flows_store.save_flow_client(
        session,
        state=state,
        client_id="cid",
        client_secret_encrypted=None,
        token_endpoint_auth_method="none",
        token_endpoint="https://auth.example.com/token",
        authorization_endpoint="https://auth.example.com/authorize",
        resource=None,
        scope=None,
    )
    assert flow is not None
    return person, conn, flow, link


def _authorization_server() -> httpx.AsyncClient:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "at", "refresh_token": "rt"})

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def _complete(
    flow: McpOAuthFlowRow, sessions: async_sessionmaker[AsyncSession]
) -> ConnectionRow:
    async with _authorization_server() as http:
        return await sign_in.complete(
            http, flow=flow, code="code", fernet=FERNET, now=NOW, session_factory=sessions
        )


async def _grants(
    sessions: async_sessionmaker[AsyncSession], person: Person, holder: uuid.UUID
) -> int:
    async with sessions() as session:
        row = await token_store.get_connector_token(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=holder,
            server_url=URL,
        )
    return 0 if row is None else 1


async def test_the_link_is_the_persons_own_and_the_flow_is_held_by_the_connection(
    db_session: AsyncSession,
) -> None:
    person, conn, flow, link = await _begun(db_session)
    assert link.startswith(f"{ROOT}/oauth/mcp/start?state=")
    assert (flow.tenant_id, flow.account_id, flow.agent_id) == (
        person.tenant_id,
        person.account_id,
        conn.id,
    ), "the grant will be this person's, for this connection"
    request = await requests_store.peek_credential_request(db_session, token=flow.request_token)
    assert request is not None and request.used_at == NOW
    assert sign_in.is_connection_flow(request, flow), "the callback can tell it from an agent's"
    assert not sign_in.is_connection_flow(
        request.model_copy(update={"target_ma_agent_id": "agent_abc"}), flow
    )


@pytest.mark.parametrize("kind", ["key", "other_workspace"])
async def test_only_a_persons_sign_in_to_a_connection_of_their_workspace_begins(
    db_session: AsyncSession, kind: str
) -> None:
    person, conn, _, _ = await _begun(db_session)
    if kind == "key":
        conn = conn.model_copy(update={"sign_in": "key"})
    else:
        person = Person(uuid.uuid4(), person.account_id, "discord", "u-1", "g-1")
    with pytest.raises(ValueError, match="own sign-in"):
        await sign_in.begin(db_session, person, conn, ROOT, NOW)


async def test_a_finished_sign_in_stores_the_grant_for_that_person_and_connection_only(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    person, conn, flow, _ = await _begun(db_session)
    other = await make_account(db_session, tenant=await make_tenant(db_session))
    await db_session.commit()

    assert (await _complete(flow, db_session_factory)).id == conn.id
    assert await _grants(db_session_factory, person, conn.id) == 1
    assert await _grants(db_session_factory, person, uuid.uuid4()) == 0, "no other holder"
    assert (
        await _grants(
            db_session_factory, Person(person.tenant_id, other.id, "discord", "u-2", "g-1"), conn.id
        )
        == 0
    )


async def test_signing_out_deletes_that_persons_grant_and_no_other(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    person, conn, flow, _ = await _begun(db_session)
    other_account = await make_account(
        db_session, tenant=await get_tenant(db_session, person.tenant_id)
    )
    other = Person(person.tenant_id, other_account.id, "discord", "u-2", "g-1")
    await db_session.commit()
    await _complete(flow, db_session_factory)
    async with db_session_factory.begin() as session:
        assert not await sign_in.end(session, other, conn), "they were never signed in"
    assert await _grants(db_session_factory, person, conn.id) == 1
    async with db_session_factory.begin() as session:
        assert await sign_in.end(session, person, conn)
    assert await _grants(db_session_factory, person, conn.id) == 0


@pytest.mark.parametrize("change", ["deleted", "moved"])
async def test_a_connection_that_went_or_moved_while_signing_in_gets_no_grant(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], change: str
) -> None:
    person, conn, flow, _ = await _begun(db_session)
    if change == "deleted":
        await connections_store.delete_connection(
            db_session, tenant_id=conn.tenant_id, connection_id=conn.id
        )
    else:
        flow = flow.model_copy(update={"mcp_server_url": "https://moved.example.com/mcp"})
    await db_session.commit()
    with pytest.raises(sign_in.ConnectionSignInRefusedError):
        await _complete(flow, db_session_factory)
    assert await _grants(db_session_factory, person, conn.id) == 0
