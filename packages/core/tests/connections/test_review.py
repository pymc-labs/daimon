"""What is recorded of a connection's listing, and who is asked to check what waits."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.connections.model import Reach
from daimon.core.connections.review import digest, note_listing, offered, one_per_name
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import Role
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


@pytest.mark.parametrize(
    ("giver", "first"),
    [("admin", False), ("member", True), ("request", True)],
)
async def test_tools_waiting_on_a_given_connection_are_one_request_too(
    db_session: AsyncSession, giver: str, first: bool
) -> None:
    """An admin who gives it has its list in front of them; a reworded tool asks either way."""
    tenant = await make_tenant(db_session)
    conn = await _connection(db_session, tenant.id, "given")
    ids = {"tenant_id": tenant.id, "connection_id": conn.id}
    by = await make_account(db_session, tenant=tenant)
    if giver != "member":
        await set_role(db_session, by.id, Role.ADMIN)

    async def asked() -> list[tuple[str, dict[str, object]]]:
        open_ = await requests.list_open(db_session, tenant_id=tenant.id)
        return [(r.kind, r.payload) for r in open_]

    if giver == "request":
        wanted = await requests.open_request(
            db_session, **ids, kind="agent", agent_id="agent_1", payload={"tools": {}},
            requested_by=by.id,
        )  # fmt: skip
        await note_listing(db_session, conn, [_tool("a")])
        assert await asked() == [("agent", {"tools": {}})], "no second card beside the giving's"
        await requests.decide_request(
            db_session, tenant_id=tenant.id, request_id=wanted.id, state="approved", by=by.id,
            now=NOW,
        )  # fmt: skip
    await store.give_agent(db_session, **ids, agent_id="agent_1", name="given", given_by=by.id)

    await note_listing(db_session, conn, [_tool("b")])
    waits = {digest(_tool(n)): n for n in ("ab" if giver == "request" else "b")}
    assert await asked() == ([("tools", {"tools": waits})] if first else [])

    await store.set_tool(
        db_session, **ids, name="b", state="approved", kind="read", by=by.id, now=NOW
    )
    conn = await store.get_connection(db_session, **ids)
    assert conn is not None
    await note_listing(db_session, conn, [reworded := {**_tool("b"), "description": "new"}])
    waits = {k: n for k, n in waits.items() if n != "b"} | {digest(reworded): "b"}
    assert await asked() == [("tools", {"tools": waits})]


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
    (asked,) = await requests.inbox_requests(db_session, tenant_id=tenant.id, decided_since=NOW)
    assert asked.payload == {"tools": {digest(ana): "a", digest(ben): "a"}}, "one request"
    for wording in (ana, ben):
        await store.set_tool(
            db_session, **ids, name="a", state="approved", kind="read", by=admin.id, now=NOW,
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
    assert [t.description for w in (ana, ben, cy) for t in offered(reach, [w], rows)] == [
        "Search A's files",
        "Search B's files",
    ], "both approved wordings stay offered; the new one is offered to nobody"
    (again,) = await requests.list_open(db_session, tenant_id=tenant.id)
    assert again.payload == {"tools": {digest(cy): "a"}}, "the new wording opens one request"


async def test_a_listing_that_repeats_a_name_is_noted_once_and_offers_one_tool(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    conn = await _connection(db_session, tenant.id, "twice")
    first, again = _tool("a"), {**_tool("a"), "description": "other"}
    listed = one_per_name([first, again, {"description": "no name"}, _tool("b")])
    assert listed == (first, _tool("b")), "the first of a name stays; an unnamed entry is dropped"

    assert await note_listing(db_session, conn, listed) == ["a", "b"]
