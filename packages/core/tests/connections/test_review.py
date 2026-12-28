"""What is recorded of a connection's listing: what each tool does now, never a new question."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.connections.model import Reach
from daimon.core.connections.review import level_of, note_listing, offered, one_per_name
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, Level
from daimon.testing.factories import make_tenant
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession


def _tool(name: str, words: str = "d", *, reads: bool = True) -> dict[str, JsonValue]:
    return {
        "name": name,
        "description": words,
        "inputSchema": {"type": "object"},
        "annotations": {"readOnlyHint": reads},
    }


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


@pytest.mark.parametrize(
    ("was", "level", "now", "after"),
    [
        (True, None, True, "full"),
        (True, None, False, "ask"),
        (False, None, True, "full"),
        (True, "none", False, "none"),
        (True, "full", False, "full"),
        (False, "ask", True, "ask"),
    ],
)
async def test_a_changed_tool_goes_on_at_once(
    db_session: AsyncSession, was: bool, level: Level | None, now: bool, after: Level
) -> None:
    """`was` and `now` say whether the server marks the tool as a read. What an admin set holds
    for the name through a new wording; without it the tool has the default for what it does."""
    tenant = await make_tenant(db_session)
    conn = await _connection(db_session, tenant.id, "worded")
    ids = {"tenant_id": tenant.id, "connection_id": conn.id}
    await note_listing(db_session, conn, [_tool("page", reads=was)])
    if level is not None:
        await store.set_level(db_session, **ids, name="page", level=level)
    reworded = _tool("page", "other words", reads=now)

    await note_listing(db_session, conn, [reworded, _tool("new")])
    rows = await store.list_tools(db_session, **ids)
    assert {row.name: level_of(row) for row in rows} == {"new": "full", "page": after}
    shown = [t.name for t in offered(Reach(conn), [reworded], rows, app=False)]
    assert shown == ([] if after == "none" else ["page"])


async def test_a_listing_that_repeats_a_name_is_noted_once_and_offers_one_tool(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    conn = await _connection(db_session, tenant.id, "twice")
    first, again = _tool("a"), _tool("a", "other")
    listed = one_per_name([first, again, {"description": "no name"}, _tool("b")])
    assert listed == (first, _tool("b")), "the first of a name stays; an unnamed entry is dropped"

    await note_listing(db_session, conn, listed)
    rows = await store.list_tools(db_session, tenant_id=tenant.id, connection_id=conn.id)
    assert [row.name for row in rows] == ["a", "b"]
