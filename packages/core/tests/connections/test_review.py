"""What is recorded of a connection's listing, and who is asked to check what waits."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.connections.model import Reach
from daimon.core.connections.review import (
    digest,
    note_listing,
    offered,
    one_per_name,
    waiting,
)
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, Level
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

    open_ = await requests.list_open(db_session, tenant_id=tenant.id)
    assert [(r.kind, r.connection_id, r.payload, r.requested_by) for r in open_] == [
        ("tools", shared.id, {"tools": {digest(_tool(n)): n for n in "abc"}}, None)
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


async def test_each_wording_of_a_tool_is_reviewed_once_and_stays_offered_once_approved(
    db_session: AsyncSession,
) -> None:
    """A server that words a tool for each person: an approved wording stays offered while
    another person's listing shows a different one, and only a new wording waits."""
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    conn = await _connection(db_session, tenant.id, "worded")
    await store.add_share(
        db_session, tenant_id=tenant.id, connection_id=conn.id, audience="everyone",
        state="approved", requested_by=None, decided_by=None, now=NOW,
    )  # fmt: skip
    ana, ben, cy = ({**_tool("a"), "description": f"Search {who}'s files"} for who in "ABC")
    ids = {"tenant_id": tenant.id, "connection_id": conn.id}

    assert await note_listing(db_session, conn, [ana]) == ["a"]
    assert await note_listing(db_session, conn, [ben]) == ["a"]
    (asked,) = await requests.list_open(db_session, tenant_id=tenant.id)
    assert asked.payload == {"tools": {digest(ana): "a", digest(ben): "a"}}, "one request"
    for wording in (ana, ben):
        await store.set_tool(
            db_session, **ids, name="a", level="full", by=admin.id, now=NOW,
            digest=digest(wording),
        )  # fmt: skip
    await requests.decide_request(
        db_session, tenant_id=tenant.id, request_id=asked.id, state="approved", by=admin.id,
        now=NOW,
    )  # fmt: skip

    assert await note_listing(db_session, conn, [ana]) == [], "a known wording raises nothing"
    assert await note_listing(db_session, conn, [cy]) == ["a"], "a new wording waits"
    rows = await store.list_tools(db_session, **ids)
    reach = Reach(conn, tester=False)
    assert [
        t.description for w in (ana, ben, cy) for t in offered(reach, [w], rows, app=False)
    ] == [
        "Search A's files",
        "Search B's files",
    ], "both approved wordings stay offered; the new one is offered to nobody"
    (again,) = await requests.list_open(db_session, tenant_id=tenant.id)
    assert again.payload == {"tools": {digest(cy): "a"}}, "the new wording opens one request"


@pytest.mark.parametrize(
    ("was", "level", "now", "proposed"),
    [
        (True, "ask", True, "ask"),
        (True, "full", False, "ask"),
        (True, "ask", False, "ask"),
        (False, "full", False, "full"),
        (False, "full", True, "full"),
        (False, "ask", True, "ask"),
    ],
)
async def test_a_reworded_tool_waits_again_with_the_level_it_had(
    db_session: AsyncSession, was: bool, level: Level, now: bool, proposed: Level
) -> None:
    """`was` and `now` say whether the server marks the tool as a read. A tool that turns from a
    read into a change waits again though its words stay the same, and never keeps full access
    without an admin."""
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    conn = await _connection(db_session, tenant.id, "worded")
    ids = {"tenant_id": tenant.id, "connection_id": conn.id}

    def tool(reads: bool, text: str) -> dict[str, JsonValue]:
        return {**_tool("page"), "description": text, "annotations": {"readOnlyHint": reads}}

    first = tool(was, "d")
    second = tool(now, "other words" if was == now else "d")
    await note_listing(db_session, conn, [first])
    await store.set_tool(db_session, **ids, name="page", level=level, by=admin.id, now=NOW)

    assert await note_listing(db_session, conn, [second]) == ["page"], "it waits"
    rows = await store.list_tools(db_session, **ids)
    assert offered(Reach(conn, tester=False), [second], rows, app=False) == [], "nobody has it"
    assert [(t.kind, t.level) for t in waiting(rows)] == [("read" if now else "change", proposed)]


async def test_a_tool_with_no_access_keeps_none_however_it_is_worded(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    conn = await _connection(db_session, tenant.id, "worded")
    ids = {"tenant_id": tenant.id, "connection_id": conn.id}
    other = {**_tool("a"), "description": "other"}
    await note_listing(db_session, conn, [_tool("a")])
    await store.set_tool(db_session, **ids, name="a", level="none", by=admin.id, now=NOW)

    before = await store.list_tools(db_session, **ids)
    assert offered(Reach(conn, tester=True), [other], before, app=True) == [], (
        "the tester gets no new wording at once either, before it is noted"
    )
    assert await note_listing(db_session, conn, [other]) == [], "nothing waits for an admin"
    rows = await store.list_tools(db_session, **ids)
    assert {row.level for row in rows} == {"none"} and len(rows) == 2
    for tester in (False, True):
        assert offered(Reach(conn, tester=tester), [other], rows, app=True) == []


async def test_a_tool_whose_input_schema_alone_changes_waits_again(
    db_session: AsyncSession,
) -> None:
    """A server adds a parameter to an approved tool: its name and words stay the same."""
    tenant = await make_tenant(db_session)
    admin = await make_account(db_session, tenant=tenant)
    conn = await _connection(db_session, tenant.id, "schema")
    ids = {"tenant_id": tenant.id, "connection_id": conn.id}
    wider = {
        **_tool("a"),
        "inputSchema": {"type": "object", "properties": {"force": {"type": "boolean"}}},
    }
    assert digest(wider) != digest(_tool("a"))
    await note_listing(db_session, conn, [_tool("a")])
    await store.set_tool(db_session, **ids, name="a", level="full", by=admin.id, now=NOW)

    assert await note_listing(db_session, conn, [wider]) == ["a"], "it waits for an admin"
    rows = await store.list_tools(db_session, **ids)
    assert offered(Reach(conn, tester=False), [wider], rows, app=False) == []
    assert [(t.digest, t.level) for t in waiting(rows)] == [(digest(wider), "full")]


async def test_a_listing_that_repeats_a_name_is_noted_once_and_offers_one_tool(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    conn = await _connection(db_session, tenant.id, "twice")
    first, again = _tool("a"), {**_tool("a"), "description": "other"}
    listed = one_per_name([first, again, {"description": "no name"}, _tool("b")])
    assert listed == (first, _tool("b")), "the first of a name stays; an unnamed entry is dropped"

    assert await note_listing(db_session, conn, listed) == ["a", "b"]
