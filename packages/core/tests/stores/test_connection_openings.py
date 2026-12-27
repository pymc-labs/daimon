"""The channels where a connection may be used although people from outside read there."""

from __future__ import annotations

import uuid
from dataclasses import replace

from daimon.core.stores import connection_consents, connection_openings
from daimon.core.stores import connections as connection_store
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connection_openings import Channel
from daimon.core.stores.domain import TenantRow
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

HERE, THERE = Channel("slack", "C1"), Channel("slack", "C2")


async def _connection(session: AsyncSession, tenant: TenantRow, key: str) -> dict[str, uuid.UUID]:
    conn = await connection_store.create_connection(
        session, tenant_id=tenant.id, key=key, name=key, url="https://docs.example.com/mcp",
        sign_in="none", signed_server=None, added_by=None,
    )  # fmt: skip
    return {"tenant_id": tenant.id, "connection_id": conn.id}


async def test_an_opening_is_for_one_connection_in_one_channel_of_one_workspace(
    db_session: AsyncSession,
) -> None:
    tenant, other = [await make_tenant(db_session) for _ in range(2)]
    docs, wiki = [await _connection(db_session, tenant, key) for key in ("docs", "wiki")]
    for _ in range(2):
        await connection_openings.open_in(db_session, **docs, channel=HERE)
    await connection_openings.open_in(db_session, **wiki, channel=THERE)

    async def open_in(tenant_id: uuid.UUID, channel: Channel) -> frozenset[uuid.UUID]:
        return await connection_openings.list_open_in(
            db_session, tenant_id=tenant_id, channel=channel
        )

    assert await open_in(tenant.id, HERE) == {docs["connection_id"]}
    assert await open_in(tenant.id, THERE) == {wiki["connection_id"]}
    assert await open_in(tenant.id, replace(HERE, platform="teams")) == frozenset()
    assert await open_in(other.id, HERE) == frozenset(), "another workspace's channel"
    assert await connection_openings.list_channels(db_session, **docs) == [HERE], "once"
    await connection_openings.close_in(db_session, **docs, channel=THERE)
    assert await open_in(tenant.id, HERE), "closing it elsewhere changes nothing here"
    await connection_openings.close_in(db_session, **docs, channel=HERE)
    assert await open_in(tenant.id, HERE) == frozenset()
    assert await open_in(tenant.id, THERE), "nor does closing another one"


async def test_the_undo_of_the_move_leaves_what_an_admin_opened(db_session: AsyncSession) -> None:
    """Also where the move opened it first, or tried to after them."""
    tenant = await make_tenant(db_session)
    docs = await _connection(db_session, tenant, "docs")
    first, second, moved = HERE, THERE, Channel("slack", "C3")
    await connection_openings.open_in(db_session, **docs, channel=first)
    for channel in (first, second, moved):
        await connection_openings.open_in(db_session, **docs, channel=channel, by_move=True)
    await connection_openings.open_in(db_session, **docs, channel=second)
    await connection_openings.close_moved(db_session, connection_id=docs["connection_id"])
    assert set(await connection_openings.list_channels(db_session, **docs)) == {first, second}


async def test_an_admins_answer_replaces_what_the_move_kept_for_people_from_outside(
    db_session: AsyncSession,
) -> None:
    """In that channel alone, and never a team member's own entry."""
    tenant = await make_tenant(db_session)
    ana = await make_account(db_session, tenant=tenant)
    docs = await _connection(db_session, tenant, "docs")
    guests = ConsentKey(tenant.id, None, "agent_1", "slack", "C1")
    keys = [guests, replace(guests, account_id=ana.id), replace(guests, place_id="C2")]

    async def kept() -> list[bool]:
        return [bool(await connection_consents.held(db_session, key)) for key in keys]

    for change in (connection_openings.open_in, connection_openings.close_in):
        for key in keys:
            await connection_consents.allow(db_session, key, docs["connection_id"])
        await connection_openings.open_in(db_session, **docs, channel=HERE, by_move=True)
        assert await kept() == [True, True, True], "the move's own opening ends nothing"
        await change(db_session, **docs, channel=HERE)
        assert await kept() == [False, True, True], change.__name__
