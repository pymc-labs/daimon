"""Connections: unique keys, shares that stay single, levels that hold by name, yeses that stay
one per person, and what erasing an account and deleting a workspace leave."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from daimon.core._models import Tenant
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import connection_approvals, connection_openings
from daimon.core.stores import connections as store
from daimon.core.stores.connection_openings import Channel
from daimon.core.stores.connections import ConnectionRow, ConnectionTaken, ToolNote
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)


async def _connection(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    key: str = "docs",
    *,
    added_by: uuid.UUID | None = None,
) -> ConnectionRow:
    return await store.create_connection(
        session,
        tenant_id=tenant_id,
        key=key,
        name="Docs",
        url=f"https://{key}.example.com/mcp",
        sign_in="none",
        signed_server=None,
        added_by=added_by,
    )


async def _count(session: AsyncSession, table: str) -> int:
    return int(await session.scalar(select(func.count()).select_from(text(table))) or 0)


async def test_a_key_in_use_is_refused_and_an_address_is_not(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    first = await _connection(db_session, tenant.id)
    with pytest.raises(ConnectionTaken):
        await _connection(db_session, tenant.id)
    await store.create_connection(
        db_session,
        tenant_id=tenant.id,
        key="other",
        name="Other",
        url=first.url,
        sign_in="none",
        signed_server=None,
        added_by=None,
    )
    other = await make_tenant(db_session)
    await _connection(db_session, other.id)


async def test_a_share_made_twice_is_one_row(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    ids = {"tenant_id": tenant.id, "connection_id": (await _connection(db_session, tenant.id)).id}
    first = await store.add_share(db_session, **ids, audience="everyone", requested_by=admin.id)
    again = await store.add_share(db_session, **ids, audience="everyone", requested_by=None)
    assert again.id == first.id, "the same share is one row"
    assert [s.id for s in await store.list_shares(db_session, tenant_id=tenant.id)] == [first.id]


async def test_a_level_holds_by_name_through_every_new_wording(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    ids = {"tenant_id": tenant.id, "connection_id": (await _connection(db_session, tenant.id)).id}

    async def listed(*names: str, words: str) -> dict[str, tuple[str | None, object]]:
        notes = [ToolNote(name, "read", {"description": words}) for name in names]
        await store.note_tools(db_session, **ids, listed=notes)
        found = await store.list_tools(db_session, **ids)
        return {tool.name: (tool.level, tool.snapshot["description"]) for tool in found}

    assert await listed("find", "save", words="a") == {"find": (None, "a"), "save": (None, "a")}
    await store.set_level(db_session, **ids, name="save", level="none")
    found = await listed("find", "save", words="b")
    assert found == {"find": (None, "b"), "save": ("none", "b")}, "through a new wording"


async def test_one_yes_per_person_until_they_take_it_back(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    connection = await _connection(db_session, tenant.id)

    async def yeses(account_id: uuid.UUID) -> set[uuid.UUID]:
        return await connection_approvals.of_person(
            db_session, tenant_id=tenant.id, account_id=account_id
        )

    yes = {"account_id": ana.id, "connection_id": connection.id}
    for _ in range(2):
        await connection_approvals.approve(db_session, tenant_id=tenant.id, **yes)
    assert await yeses(ana.id) == {connection.id} and await yeses(ben.id) == set()
    assert await connection_approvals.stop(db_session, **yes) is True
    assert await connection_approvals.stop(db_session, **yes) is False, "nothing is left to stop"
    assert await yeses(ana.id) == set()


async def test_erasing_an_account_removes_what_names_it_and_keeps_the_workspace_setup(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="730000000000000021", tenant=tenant, account=ana
    )
    ben = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id, added_by=ana.id)
    shared = {"tenant_id": tenant.id, "connection_id": connection.id}
    await store.add_share(
        db_session,
        **shared,
        audience="person",
        person_id=ana.id,
        requested_by=ana.id,  # type: ignore[arg-type]
    )
    await store.add_share(
        db_session,
        **shared,
        audience="person",
        person_id=ben.id,
        requested_by=ana.id,  # type: ignore[arg-type]
    )
    for person in (ana, ben):
        await connection_approvals.approve(
            db_session, tenant_id=tenant.id, account_id=person.id, connection_id=connection.id
        )
    await db_session.flush()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=ana.id)
    report = (
        await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    ).db
    assert (preview.connection_shares.count, preview.connection_approvals.count) == (1, 1)
    assert (report.connection_shares, report.connection_approvals) == (1, 1)

    left = await connection_approvals.list_people(db_session, tenant_id=tenant.id)
    assert left == {ben.id}, "their yes goes, nobody else's"
    assert [s.person_id for s in await store.list_shares(db_session, tenant_id=tenant.id)] == [
        ben.id
    ], "the share made to the person is deleted"
    still = await store.get_connection(db_session, tenant_id=tenant.id, connection_id=connection.id)
    assert still is not None and still.added_by is None, "the connection stays, unowned"


async def test_a_person_sign_in_held_by_a_connection_is_erased_with_the_person(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    from daimon.core.stores import connector_tokens

    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id)
    await connector_tokens.upsert_connector_token(
        db_session,
        tenant_id=tenant.id,
        account_id=ana.id,
        agent_id=connection.id,
        server_url=connection.url,
        access_token_encrypted=b"x",
        refresh_token_encrypted=None,
        token_endpoint="https://auth.example.com/token",
        client_id="client",
        client_secret_encrypted=None,
        token_endpoint_auth_method="none",
        scope=None,
        resource=None,
        expires_at=None,
        refresh_owner="daimon",
        now=NOW,
    )
    await purge_account(sm=db_session_factory, account_id=ana.id, doors=(), confirmation=None)
    assert await _count(db_session, "connector_tokens") == 0, "the sign-in goes with the person"


async def test_deleting_a_workspace_removes_its_connections(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    connection = await _connection(db_session, tenant.id)
    await store.add_share(
        db_session,
        tenant_id=tenant.id,
        connection_id=connection.id,
        audience="everyone",
        requested_by=admin.id,
    )
    await connection_approvals.approve(
        db_session, tenant_id=tenant.id, account_id=admin.id, connection_id=connection.id
    )
    await store.note_tools(
        db_session,
        tenant_id=tenant.id,
        connection_id=connection.id,
        listed=[ToolNote("find", "read", {})],
    )
    await connection_openings.open_in(
        db_session, tenant_id=tenant.id, connection_id=connection.id, channel=Channel("slack", "C1")
    )
    await db_session.flush()

    await db_session.execute(delete(Tenant).where(Tenant.id == tenant.id))
    for table in (
        "connections",
        "connection_shares",
        "connection_tools",
        "connection_approvals",
        "connection_consents",
        "connection_openings",
    ):
        assert await _count(db_session, table) == 0, f"{table} goes with the workspace"
