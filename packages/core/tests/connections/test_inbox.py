"""What an admin card, a list or a notice says about a connection request."""

from __future__ import annotations

import uuid

from daimon.core.connections import inbox, requests
from daimon.core.connections.model import Decided, Done, Waiting
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ToolNote

from .conftest import World
from .support import NOW, named_space


async def _added(world: World) -> store.ConnectionRow:
    done = await requests.add(
        world.deps, world.member, name="Docs", url="https://docs.example.com/mcp", sign_in="none"
    )
    assert isinstance(done, Done) and done.connection is not None
    return done.connection


async def test_open_requests_come_oldest_first_with_what_a_decision_needs(world: World) -> None:
    conn = await _added(world)
    space = await named_space(world.deps.sessions, world.tenant_id, "Research")
    async with world.deps.sessions.begin() as session:
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id,
            listed=[ToolNote("look", "d-look", "read", {}), ToolNote("edit", "d-edit", "change", {})],
        )  # fmt: skip
    first = await requests.share(
        world.deps, world.member, conn.id, audience="space", space_id=space
    )
    assert isinstance(first, Waiting)
    async with world.deps.sessions.begin() as session:
        tools = await queue.open_request(
            session, tenant_id=conn.tenant_id, kind="tools", connection_id=conn.id,
            payload={"tools": {"d-edit": "edit", "d-gone": "gone"}}, requested_by=None,
        )  # fmt: skip

    waiting = await inbox.open_requests(world.deps.sessions, world.tenant_id)
    assert [a.request.id for a in waiting] == [first.request.id, tools.id]
    share, new_tools = waiting
    assert (share.name, share.space, share.first_share) == ("Docs", "Research", True)
    assert inbox.detail(share) == (
        "Research\nTools it approves with full access: look\nTools it approves that ask first: edit"
    )
    assert [t.name for t in new_tools.tools] == ["edit"], "only a waiting tool it names"
    assert inbox.detail(new_tools) == "New tools that ask first: edit"

    by_id = await inbox.asked(world.deps.sessions, world.tenant_id, first.request.id)
    assert by_id == share
    assert await inbox.asked(world.deps.sessions, world.tenant_id, uuid.uuid4()) is None


async def test_who_a_share_is_for_and_what_the_requester_is_told(world: World) -> None:
    conn = await _added(world)
    person = world.other_member.person.account_id
    asked = await requests.share(
        world.deps, world.member, conn.id, audience="person", person_id=person
    )
    assert isinstance(asked, Waiting)
    entry = await inbox.asked(world.deps.sessions, world.tenant_id, asked.request.id)
    assert entry is not None
    assert inbox.detail(entry) == "One person" and inbox.detail(entry, who="Sam") == "Sam"

    decided = await requests.decide(world.deps, world.admin, asked.request.id, approve=True)
    assert isinstance(decided, Decided)
    assert decided.told == "Your request to share Docs was approved."
    settled = await inbox.asked(world.deps.sessions, world.tenant_id, asked.request.id)
    assert settled is not None and not settled.first_share, "an approved share is not a first one"
    declined = decided.request.model_copy(update={"state": "declined"})
    assert inbox.told(declined, "Docs").endswith("was declined. Ask an admin.")


def test_a_change_with_full_access_is_named_first_and_says_so() -> None:
    def tool(name: str, kind: store.ToolKind, level: store.Level) -> store.ConnectionToolRow:
        return store.ConnectionToolRow(
            tenant_id=uuid.uuid4(), connection_id=uuid.uuid4(), name=name, digest=name, kind=kind,
            level=level, snapshot={}, reviewed_by=None, reviewed_at=None, noted_at=NOW,
        )  # fmt: skip

    assert inbox.tool_lines("Tools", [
        tool("look", "read", "full"), tool("edit", "change", "full"),
        tool("save", "change", "ask"), tool("drop", "change", "none"),
    ]) == [
        "Tools with full access: edit (changes things), look",
        "Tools that ask first: save",
        "Tools with no access: drop",
    ]  # fmt: skip
