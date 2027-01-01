"""A change through a data server's connection from the person's own coding tool: one call, sent
once at most, and the answer is true."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import timedelta
from typing import Any

import pytest
from daimon.adapters.mcp import company_data_changes as changes
from daimon.adapters.mcp.connection_tools import Connection
from daimon.adapters.mcp.door_sender import DoorSender, Routes
from daimon.adapters.mcp.door_write_transport import WriteUnconfirmed
from daimon.core.company_data_calls import CallLog
from daimon.core.connections.access import reached
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build as build_connection_deps
from daimon.core.connections.model import Person
from daimon.core.mcp_identity import identity_signer
from daimon.core.stores import company_data_changes as store
from daimon.core.stores import connections

from packages.core.tests import test_personal_access as private

from .test_agent_company_data import ASKER, GUILD, Setup
from .test_company_data_changes import certified_room as certified_room
from .test_company_data_changes import chat as chat
from .test_company_data_changes import evidence_time as evidence_time
from .test_company_data_changes import on as on
from .test_company_data_changes import pinned_identity as pinned_identity
from .test_company_data_changes import prepare, rows, sql, switch
from .test_company_data_changes import sessions as sessions
from .test_confirm_company_data_change import Wire, age, answer, check, confirm, stop

SAVED = "It was saved."
WAYS: dict[str, Callable[..., tuple[str, dict[str, object]]]] = {
    "by-name": lambda tool, given: (f"company__{tool}", given),
    "make-change": lambda tool, given: (
        "make_change",
        {"connection": "company", "tool": tool, "arguments": given},
    ),
}


class Own:
    """The person's coding tool on the hub, and the wire to the data server."""

    def __init__(self, on: Setup, wire: Wire) -> None:
        self.on, self.wire, self.wait_s = on, wire, 5.0
        self.deps: CallDeps | None = None

    async def ask(self, name: str, **arguments: object) -> dict[str, Any]:
        return await self.on.ask_hub(name, bearer="fresh", **arguments)

    async def change(self, tool: str = "edit", way: str = "by-name", **given: object) -> Any:
        name, arguments = WAYS[way](tool, given or {"title": "Plan"})
        result = await self.ask(name, **arguments)
        return bool(result.get("isError")), result["content"][0]["text"]

    async def level(self, tool: str, level: Any) -> None:
        room = self.on.room
        async with room.sessions.begin() as db:
            (conn,) = await connections.list_connections(db, tenant_id=room.tenant_id)
            await sql(
                self.on,
                "UPDATE connection_tools SET level = :level"
                " WHERE connection_id = :id AND name = :name",
                level=level,
                id=conn.id,
                name=tool,
            )


@pytest.fixture
async def own(on: Setup) -> AsyncIterator[Own]:
    wire = Wire()
    wire.desk = on.make_desk(exchange=wire)
    signer = identity_signer(on.settings.mcp_identity)
    assert signer is not None
    no: Any = None
    state = on.app.state
    log = CallLog(on.room.sessions)
    sender = DoorSender(on.settings, signer, log)
    made = Own(on, wire)
    routes: Any = (no, no, state.decide_personal, wire.desk, state.file_desk)
    sender.routes = Routes(*routes, lambda: made.wait_s)
    deps = build_connection_deps(
        sessions=on.room.sessions, client=no, fernet=None, settings=on.settings, sender=sender
    )
    made.deps = deps
    on.hub = on.make_hub(desk=wire.desk, files=state.file_desk, connections=deps)
    yield made
    await log.close()


@pytest.mark.parametrize("level", ["ask", "full"])
@pytest.mark.parametrize("way", WAYS)
async def test_one_call_is_one_change(own: Own, way: str, level: str) -> None:
    await own.level("edit", level)
    assert await own.change(way=way) == (False, SAVED)
    (row,) = await rows(own.on)
    assert len(own.wire.sent) == 1 and b"Plan" in own.wire.sent[0]
    assert (row.status, row.agent_id, row.conversation) == ("changed", None, None)


async def test_a_call_that_only_reads_never_changes_anything(own: Own) -> None:
    refused, said = await own.change(way="make-change")
    assert not refused, said
    given = {"connection": "company", "tool": "edit", "arguments": {"title": "Other"}}
    result = await own.ask("use_tool", **given)
    assert result["isError"] and "make_change" in result["content"][0]["text"]
    assert len(own.wire.sent) == 1


async def test_the_same_change_right_after_is_not_sent_again(own: Own) -> None:
    """An app that lost the answer asks again and cannot be told from a person who wants more."""
    assert await own.change() == (False, SAVED)
    refused, said = await own.change()
    assert not refused and said.startswith(f"{SAVED}\nYou already did this at ")
    assert "To do it again, wait until " in said and len(own.wire.sent) == 1
    assert await own.change(title="Another") == (False, SAVED)
    await age(own.on, finished_at=store.AGAIN)
    assert await own.change() == (False, SAVED)
    assert len(own.wire.sent) == 3


async def test_the_same_change_at_once_is_sent_once(own: Own) -> None:
    said = await asyncio.gather(*(own.change() for _ in range(4)))
    assert len(own.wire.sent) == 1 and len(await rows(own.on)) == 1
    assert (False, SAVED) in said and not any(refused for refused, _ in said)


async def test_a_slow_change_goes_on_and_is_never_sent_twice(own: Own) -> None:
    going = asyncio.Event()

    async def wait() -> None:
        await going.wait()

    own.wire.at["sent"], own.wait_s = wait, 0.5
    assert await own.change() == (False, changes.RUNNING)
    assert await own.change() == (False, changes.RUNNING)
    going.set()
    async with asyncio.timeout(5):
        while (await check(own.on))["structuredContent"]["state"] == "running":
            await asyncio.sleep(0.05)
    assert (await check(own.on))["content"][0]["text"] == SAVED
    assert len(own.wire.sent) == 1


async def test_a_lost_answer_says_so_and_is_not_sent_again(own: Own) -> None:
    own.wire.answer = WriteUnconfirmed("lost")
    assert await own.change() == (True, changes.UNKNOWN)
    await age(own.on, finished_at=store.AGAIN)
    assert await own.change() == (True, changes.UNKNOWN)
    assert len(own.wire.sent) == 1


@pytest.mark.parametrize(("point", "sends"), [("connected", 1), ("committed", 0), ("sent", 1)])
async def test_a_stop_before_or_after_the_send_never_sends_twice(
    own: Own, point: str, sends: int
) -> None:
    """The process ends between the record and the answer, and the app asks again."""
    own.wire.at[point] = stop
    assert await own.change() == (False, changes.RUNNING)
    own.wire.at.clear()
    assert await own.change() == (False, changes.RUNNING)
    await age(own.on, claimed_at=store.START_WITHIN)
    if point != "connected":
        await age(own.on, dispatch_started_at=store.UNKNOWN_AFTER)
    expected = (False, SAVED) if point == "connected" else (True, changes.UNKNOWN)
    assert await own.change() == expected
    assert len(own.wire.sent) == sends


@pytest.mark.parametrize("fact", ["level", "space", "switch"])
@pytest.mark.parametrize("prepared", [False, True], ids=["app", "agent"])
async def test_what_is_taken_away_before_the_send_stops_it(
    own: Own, fact: str, prepared: bool
) -> None:
    async def close() -> None:
        if fact == "level":
            await own.level("edit", "none")
        elif fact == "space":
            await private._set_spaces(own.on.room, {})
        else:
            await switch(own.on, enabled=False)

    if prepared:
        assert not (await prepare(own.on))[0]
        await close()
        refused, said = await confirm(own.on)
    else:
        if fact != "level":
            own.wire.at["connected"] = close
        else:
            await close()
        refused, said = await own.change()
    assert refused and own.wire.sent == [], said
    assert "Nothing changed" in said or "no access" in said


async def test_a_server_that_refuses_says_that_nothing_happened(own: Own) -> None:
    own.wire.answer = answer("Not from an app yet.", wrong=True)
    assert await own.change() == (True, "Nothing changed.\nNot from an app yet.")


async def test_a_tool_an_admin_gave_no_access_is_never_sent(own: Own) -> None:
    await own.level("edit", "none")
    refused, said = await own.change()
    assert refused and "admin" in said and own.wire.sent == [] and await rows(own.on) == []


async def test_the_switch_and_the_hourly_limit_stay(own: Own) -> None:
    for n in range(store.PER_HOUR["everyday"]):
        assert await own.change(title=f"Plan {n}") == (False, SAVED)
    refused, said = await own.change(title="One more")
    assert refused and "in the last hour" in said
    await age(own.on, claimed_at=timedelta(hours=1))
    await switch(own.on, enabled=False)
    assert await own.change(title="One more") == (True, changes.OFF)
    assert len(own.wire.sent) == store.PER_HOUR["everyday"]


async def test_a_change_only_for_chat_is_named_and_refused(own: Own) -> None:
    listed = (await own.ask("what_can_i_use"))["content"][0]["text"]
    assert "Only in a Daimon chat: chat" in listed and "chat (changes things" not in listed
    for way in WAYS:
        assert await own.change("chat", way) == (True, changes.CHAT)
    assert own.wire.sent == [] and await rows(own.on) == []


@pytest.mark.parametrize(
    ("contained", "said"),
    [
        (
            False,
            "- company (company)\n  Tools: edit (changes things)\n  Only in a Daimon chat: chat",
        ),
        (True, "- company (company)\n  Tools: edit (changes things)"),
    ],
    ids=["ordinary", "contained"],
)
async def test_only_a_contained_list_leaves_out_what_works_in_chat_alone(
    own: Own, contained: bool, said: str
) -> None:
    """Narrowed to one tool either way; only what a grant cut names nothing outside it."""
    assert own.deps is not None
    room = own.on.room
    person = Person(room.tenant_id, room.caller.person, "discord", ASKER, GUILD)
    have = await reached(own.deps.upstream.sessions, person, now=own.deps.upstream.clock())
    (reach,) = have.reaches
    shown = Connection(
        own.deps, person, reach, reach.handle, only=frozenset({"edit"}), contained=contained
    )
    assert await shown.overview() == said
