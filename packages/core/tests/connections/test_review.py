"""What is recorded of a connection's listing, and who is asked to check what waits."""

from __future__ import annotations

import uuid

from daimon.core.connections.review import digest, note_listing, one_per_name
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow
from daimon.testing.factories import make_account, make_tenant
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

from .support import NOW


def _tool(name: str) -> dict[str, JsonValue]:
    return {"name": name, "description": "d", "inputSchema": {"type": "object"}}


async def _connection(session: AsyncSession, tenant_id: uuid.UUID, key: str) -> ConnectionRow:
    return await store.create_connection(
        session,
        tenant_id=tenant_id,
        key=key,
        name=key,
        url=f"https://{key}.example.com",
        sign_in="none",
        signed_server=None,
        added_by=None,
    )


async def test_tools_waiting_on_a_shared_connection_are_one_request_for_an_admin(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    shared = await _connection(db_session, tenant.id, "shared")
    alone = await _connection(db_session, tenant.id, "alone")
    await store.add_share(
        db_session, tenant_id=tenant.id, connection_id=shared.id, audience="everyone",
        state="approved", requested_by=None, decided_by=None, now=NOW,
    )  # fmt: skip

    await note_listing(db_session, shared, [_tool("b"), _tool("a")])
    await note_listing(db_session, shared, [_tool("b"), _tool("a"), _tool("c")])
    await note_listing(db_session, alone, [_tool("a")])

    open_ = [
        r for r in await requests.inbox_requests(db_session, tenant_id=tenant.id, decided_since=NOW)
    ]
    assert [(r.kind, r.connection_id, r.payload, r.requested_by) for r in open_] == [
        ("tools", shared.id, {"tools": {n: digest(_tool(n)) for n in "abc"}}, None)
    ], "one request, every waiting tool, none for a connection nobody else reaches"

    admin = await make_account(db_session, tenant=tenant)
    await requests.decide_request(
        db_session, tenant_id=tenant.id, request_id=open_[0].id, state="declined",
        by=admin.id, now=NOW,
    )  # fmt: skip
    await note_listing(db_session, shared, [_tool("b"), _tool("a"), _tool("c")])
    assert await requests.count_pending(db_session, tenant_id=tenant.id) == 0, (
        "the same listing does not ask again after a decline"
    )
    await note_listing(db_session, shared, [_tool("a"), _tool("d")])
    assert await requests.count_pending(db_session, tenant_id=tenant.id) == 1, "a new tool does"


async def test_a_listing_that_repeats_a_name_is_noted_once_and_offers_one_tool(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    conn = await _connection(db_session, tenant.id, "twice")
    first, again = _tool("a"), {**_tool("a"), "description": "other"}
    listed = one_per_name([first, again, {"description": "no name"}, _tool("b")])
    assert listed == (first, _tool("b")), "the first of a name stays; an unnamed entry is dropped"

    assert await note_listing(db_session, conn, listed) == ["a", "b"]
