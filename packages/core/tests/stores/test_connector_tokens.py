"""Real-Postgres tests for the connector_tokens store: round trip, tenancy, claims."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import ConnectorToken
from daimon.core.stores import connector_tokens as store
from daimon.core.stores.domain import ConnectorRefreshOwner, ConnectorTokenRow
from daimon.core.stores.spaces import named_space_id, put_named_spaces
from daimon.testing.db import statements
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

_NOW = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
_URL = "https://mcp.example.com/mcp"
_AGENT = uuid.UUID("00000000-0000-0000-0000-0000000000a7")


async def _put(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    *,
    access: bytes = b"at",
    now: datetime = _NOW,
    owner: ConnectorRefreshOwner = "daimon",
    agent_id: uuid.UUID = _AGENT,
    server_url: str = _URL,
) -> ConnectorTokenRow:
    return await store.upsert_connector_token(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        server_url=server_url,
        access_token_encrypted=access,
        refresh_token_encrypted=b"rt",
        token_endpoint="https://auth.example.com/token",
        client_id="client",
        client_secret_encrypted=None,
        token_endpoint_auth_method="none",
        scope="read",
        resource=server_url,
        expires_at=now + timedelta(hours=1),
        refresh_owner=owner,
        now=now,
    )


async def test_personal_and_agent_wide_rows_are_separate_and_per_tenant(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    other = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    mine = await _put(db_session, tenant.id, account.id, access=b"mine")
    shared = await _put(db_session, tenant.id, None, access=b"shared")
    again = await _put(db_session, tenant.id, account.id, access=b"new", now=_NOW + timedelta(1))
    assert again.id == mine.id, "a reconnect must replace the personal row, not add one"
    assert again.access_token_encrypted == b"new", "a reconnect must store the new ciphertext"
    wide = await store.get_connector_token(
        db_session, tenant_id=tenant.id, account_id=None, agent_id=_AGENT, server_url=_URL
    )
    assert wide is not None and wide.id == shared.id, "the agent-wide row reads by account None"
    assert wide.access_token_encrypted == b"shared", "agent-wide and personal rows never mix"
    foreign = await store.get_connector_token(
        db_session, tenant_id=other.id, account_id=account.id, agent_id=_AGENT, server_url=_URL
    )
    assert foreign is None, "another tenant must not read this tenant's grant"
    by_id = await store.get_connector_token_by_id(db_session, tenant_id=other.id, token_id=mine.id)
    assert by_id is None, "a row id from another tenant must not resolve"


async def test_token_urls_list_only_daimon_owned_personal_rows(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await _put(db_session, tenant.id, account.id)
    await _put(db_session, tenant.id, None, server_url="https://shared.example/mcp")
    urls = await store.list_connector_token_urls(
        db_session,
        tenant_id=tenant.id,
        agent_id=_AGENT,
        account_id=account.id,
    )
    assert urls == frozenset({_URL}), "the URL the person holds a token for is listed"
    await _put(db_session, tenant.id, account.id, owner="ma", now=_NOW + timedelta(1))
    urls = await store.list_connector_token_urls(
        db_session, tenant_id=tenant.id, agent_id=_AGENT, account_id=account.id
    )
    assert urls == frozenset(), "an MA-owned row is not a Daimon token"


async def test_mount_token_urls_cover_both_owners_and_space_rows(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, id=uuid.UUID(int=1), workspace_id="100")
    other = await make_tenant(
        db_session, id=uuid.UUID("00000002-0000-0000-0000-000000000000"), workspace_id="200"
    )
    account = await make_account(db_session, tenant=tenant, id=uuid.UUID(int=3))
    sibling = await make_account(db_session, tenant=tenant, id=uuid.UUID(int=4))
    await put_named_spaces(db_session, tenant_id=tenant.id, rooms={"room": ()})
    room_id = named_space_id(tenant.id, "room")
    for label, account_id, owner, space_id in (
        ("personal", account.id, "ma", None),
        ("personal-room", account.id, "daimon", room_id),
        ("shared", None, "daimon", None),
        ("shared-room", None, "ma", room_id),
    ):
        row = await _put(
            db_session,
            tenant.id,
            account_id,
            owner=owner,
            now=_NOW - timedelta(days=1),
            server_url=f"https://service.example/{label}",
        )
        if space_id is not None:
            await db_session.execute(
                update(ConnectorToken).where(ConnectorToken.id == row.id).values(space_id=space_id)
            )
    await _put(db_session, tenant.id, sibling.id, server_url="https://other.example/account")
    await _put(db_session, other.id, None, server_url="https://other.example/tenant")
    await _put(
        db_session,
        tenant.id,
        None,
        agent_id=uuid.UUID(int=5),
        server_url="https://other.example/agent",
    )

    bind = db_session.bind
    assert isinstance(bind, AsyncConnection), "the SQL log must observe the test connection"
    with statements(bind.engine) as seen:
        urls = await store.list_mount_token_urls(
            db_session, tenant_id=tenant.id, agent_id=_AGENT, account_id=account.id
        )
    assert urls == frozenset(
        {
            "https://service.example/personal",
            "https://service.example/personal-room",
            "https://service.example/shared",
            "https://service.example/shared-room",
        }
    ), "all four applicable reservations hold, even when expired"
    assert [query.split("FROM", 1)[0].strip() for query in seen] == [
        "SELECT connector_tokens.server_url"
    ], "one query reads only the address"


async def test_one_claim_wins_and_the_write_releases_it(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    row = await _put(db_session, tenant.id, None)
    later = _NOW + timedelta(minutes=1)
    stale = later - timedelta(minutes=2)
    claim = await store.claim_refresh(
        db_session,
        tenant_id=tenant.id,
        token_id=row.id,
        read_at=row.updated_at,
        stale_before=stale,
        now=later,
    )
    assert claim is not None, "the first refresher must win the claim"
    second = await store.claim_refresh(
        db_session,
        tenant_id=tenant.id,
        token_id=row.id,
        read_at=claim.updated_at,
        stale_before=stale,
        now=later + timedelta(seconds=1),
    )
    assert second is None, "a live claim must refuse a second refresher"
    written = await store.update_refreshed_token(
        db_session,
        tenant_id=tenant.id,
        token_id=row.id,
        read_at=claim.updated_at,
        access_token_encrypted=b"at2",
        refresh_token_encrypted=b"rt2",
        scope="read",
        expires_at=None,
        now=later + timedelta(seconds=2),
    )
    assert written is not None and written.refresh_started_at is None, "the write ends the claim"
    stale_write = await store.update_refreshed_token(
        db_session,
        tenant_id=tenant.id,
        token_id=row.id,
        read_at=claim.updated_at,
        access_token_encrypted=b"at3",
        refresh_token_encrypted=b"rt3",
        scope="read",
        expires_at=None,
        now=later + timedelta(seconds=3),
    )
    assert stale_write is None, "a write over a changed row must be dropped"


async def test_a_dead_claim_can_be_taken_over_and_ma_rows_never_claim(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await _put(db_session, tenant.id, None)
    first = await store.claim_refresh(
        db_session,
        tenant_id=tenant.id,
        token_id=row.id,
        read_at=row.updated_at,
        stale_before=_NOW,
        now=_NOW + timedelta(seconds=1),
    )
    assert first is not None, "the first claim must win"
    taken = await store.claim_refresh(
        db_session,
        tenant_id=tenant.id,
        token_id=row.id,
        read_at=first.updated_at,
        stale_before=_NOW + timedelta(minutes=5),
        now=_NOW + timedelta(minutes=5),
    )
    assert taken is not None, "a claim older than the lease must be taken over"
    ma = await _put(db_session, tenant.id, None, owner="ma", now=_NOW + timedelta(minutes=6))
    refused = await store.claim_refresh(
        db_session,
        tenant_id=tenant.id,
        token_id=ma.id,
        read_at=ma.updated_at,
        stale_before=_NOW + timedelta(minutes=6),
        now=_NOW + timedelta(minutes=7),
    )
    assert refused is None, "an MA-owned grant is never refreshed by Daimon"


async def test_a_grant_is_handed_over_once_and_never_while_it_is_renewed(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await _put(db_session, tenant.id, account.id)
    holder = uuid.uuid4()

    async def hand_over(at: datetime) -> None:
        await store.hand_over(
            db_session,
            token_id=row.id,
            agent_id=holder,
            server_url=_URL,
            stale_before=at - timedelta(minutes=1),
            now=at,
        )

    async def held() -> tuple[ConnectorTokenRow, ...]:
        return await store.list_holders(
            db_session, tenant_id=tenant.id, agent_id=holder, server_url=_URL
        )

    claim = await store.claim_refresh(
        db_session,
        tenant_id=tenant.id,
        token_id=row.id,
        read_at=row.updated_at,
        stale_before=_NOW,
        now=_NOW + timedelta(seconds=1),
    )
    assert claim is not None, "the renewal began"
    with pytest.raises(store.GrantBusy):
        await hand_over(_NOW + timedelta(seconds=2))
    assert await held() == (), "the renewal would end the copy"

    await hand_over(_NOW + timedelta(minutes=5))
    [copy] = await held()
    await hand_over(_NOW + timedelta(minutes=6))
    assert await held() == (copy,), "the old row is no longer Daimon's to renew"


async def test_account_purge_counts_and_deletes_only_personal_rows(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await _put(db_session, tenant.id, account.id)
    await _put(db_session, tenant.id, None)
    count = await store.count_connector_tokens_for_account(db_session, account_id=account.id)
    assert count == 1, "only the personal row belongs to the account"
    deleted = await store.delete_connector_tokens_for_account(db_session, account_id=account.id)
    assert deleted == 1, "the purge must delete exactly the counted rows"
    wide = await store.get_connector_token(
        db_session, tenant_id=tenant.id, account_id=None, agent_id=_AGENT, server_url=_URL
    )
    assert wide is not None, "the agent-wide grant must survive a personal purge"
