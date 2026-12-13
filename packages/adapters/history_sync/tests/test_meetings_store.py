"""The meetings pass against the real history store, as the worker's own login.

The pass itself is tested on an in-memory store (`test_meetings_source`); here the same
pass writes the real store through `store.Writer`, so the SQL behind each write is what
decides: what lands, what a rebuilt part holds, what the listing's end removes, and that
an erased person's lines never come back.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from daimon.adapters.history_sync import worker as worker_module
from daimon.adapters.history_sync.meetings_source import Budget, Result, copy_meetings
from daimon.adapters.history_sync.recorder import Recorders
from daimon.adapters.history_sync.store import MEETINGS, Writer, meetings_unit
from daimon.core.history_copy import RECORDER_KEY
from daimon.core.stores import history as history_store
from daimon.core.stores import space_keys
from sqlalchemy import text

from . import test_history_sync as chat
from .test_history_sync import World
from .test_meetings_source import (
    HELD,
    NOW,
    OTHER,
    URL,
    FakeRecorder,
    Meet,
    clock,
    connect,
    saved,
)

world = chat.world  # the worker's store, as the chat copy's tests use it
ADA = "email::ada@example.test"


async def _pass(
    world: World, fake: FakeRecorder, held: frozenset[str] = frozenset({HELD})
) -> Result:
    async with Writer.hold(world.writer, world.tenant_id, MEETINGS, schema=world.schema) as writer:
        assert writer is not None
        return await copy_meetings(
            writer, connect(fake), held, budget=Budget(10, 50), stop=asyncio.Event(), clock=clock
        )


async def _parts(world: World) -> dict[str, list[str]]:
    """Each stored meeting's rebuilt part texts, in order."""
    rows = await world.rows(
        "SELECT i.ext_id, p.text FROM {s}.items i JOIN {s}.parts p"
        " ON p.tenant_id = i.tenant_id AND p.item_id = i.id ORDER BY i.ext_id, p.ord"
    )
    out: dict[str, list[str]] = {}
    for meeting, body in rows:
        out.setdefault(meeting, []).append(body)
    return out


async def _units(world: World) -> set[str]:
    return {u for (u,) in await world.rows("SELECT DISTINCT unit FROM {s}.items")}


async def test_the_pass_writes_the_store_and_removes_what_the_recorder_no_longer_shows(
    world: World,
) -> None:
    """A held meeting lands with its lines in a rebuilt part, and its collection's copy is
    complete; a personal recording and a meeting of a collection no Space holds never
    land. A meeting moved out, then the collection a Space lost, leave the store."""
    fake = FakeRecorder(
        meetings={"m1": Meet(HELD), "m2": Meet(HELD), "mine": Meet(None), "x": Meet(OTHER)}
    )
    result = await _pass(world, fake)
    assert result.complete and result.failed is None
    parts = await _parts(world)
    assert set(parts) == {"m1", "m2"}
    assert parts["m1"] == ["Decisions\nShip it\nPlan B\nAda: Hello all"]
    passes = await world.rows("SELECT unit, complete_at IS NOT NULL FROM {s}.passes")
    assert (meetings_unit(HELD), True) in passes

    fake.meetings["m2"].collection = OTHER
    await _pass(world, fake)
    assert set(await _parts(world)) == {"m1"}

    await _pass(world, fake, frozenset())
    assert await _units(world) == set()
    assert await world.rows("SELECT count(*) FROM {s}.meeting_lines") == [(0,)]


async def _erase(world: World, *keys: str) -> int:
    async with world.sessions.begin() as s:
        return (
            await s.execute(
                text(
                    f"SELECT {world.schema}.erase_person(CAST(:t AS uuid), CAST(:k AS text[]), NULL)"
                ),
                {"t": world.tenant_id, "k": list(keys)},
            )
        ).scalar_one()


async def _preview(world: World, *keys: str) -> int:
    async with world.sessions.begin() as s:
        return (
            await s.execute(
                text(f"SELECT {world.schema}.erase_preview(CAST(:t AS uuid), CAST(:k AS text[]))"),
                {"t": world.tenant_id, "k": list(keys)},
            )
        ).scalar_one()


async def _note(world: World, delivery: str, meeting: str, collection: str | None = HELD) -> bool:
    async with world.sessions.begin() as s:
        return await history_store.note_meeting_delivery(
            s,
            tenant_id=world.tenant_id,
            delivery_id=delivery,
            meeting_id=meeting,
            collection=collection,
            held=frozenset({HELD}),
            schema=world.schema,
        )


async def _rebuild(world: World) -> None:
    async with Writer.hold(world.writer, world.tenant_id, MEETINGS, schema=world.schema) as w:
        assert w is not None
        await w.rebuild()


async def test_an_erased_speaker_s_lines_go_and_never_come_back(world: World) -> None:
    """Erasure removes the lines the person spoke and cuts their name from the rest and the
    title; the record kept for the meeting applies to every later copy, even one whose
    participant list no longer names them."""
    said = (("Ada", "Hello all"), ("Ben", "Thanks Ada, noted."))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, title="Ada's review", said=said)})
    await _pass(world, fake)
    assert await _preview(world, ADA) == 1, "one spoken line would go"
    assert await _erase(world, ADA) == 1
    await _rebuild(world)
    assert (await _parts(world))["m1"] == [
        "Decisions\nShip it\nPlan B\nBen: Thanks former member, noted."
    ]
    titles: list[Any] = await world.rows("SELECT title FROM {s}.items")
    assert titles == [("former member's review",)]
    stored = await world.rows("SELECT name IS NOT NULL, whole FROM {s}.meeting_erasures")
    assert stored == [(True, False)], "digests only, by lines"

    assert await _note(world, "msg_1", "m1", None), "the stored meeting's collection is held"
    assert not await _note(world, "msg_1", "m1", None), "a replayed delivery changes nothing"
    fake.meetings["m1"].title = "Ada's review, again"
    fake.meetings["m1"].people = ()
    await _pass(world, fake)
    assert fake.reads().count("m1") == 2, "the noted meeting was read again"
    assert (await _parts(world))["m1"] == [
        "Decisions\nShip it\nPlan B\nBen: Thanks former member, noted."
    ]
    assert await world.rows("SELECT title FROM {s}.items") == [("former member's review, again",)]
    assert await world.rows("SELECT count(*) FROM {s}.meeting_people") == [(0,)]


@pytest.mark.parametrize(
    ("people", "said"),
    [
        pytest.param(
            (("ada@example.test", "Ada"), ("ada.b@example.test", "Ada")),
            (("Ada", "Hello"),),
            id="two-people-one-name",
        ),
        pytest.param((("ada@example.test", "Ada"),), (("Speaker 1", "Hello"),), id="no-label"),
        pytest.param(
            (("ada@example.test", "Ada"),), (("Ada", "Hello"), ("ADA", "Bye")), id="two-labels"
        ),
        pytest.param((("ada@example.test", "Ada J."),), (("Ada J.", "Hello"),), id="ends-in-stop"),
        pytest.param((("ada@example.test", "Zoë"),), (("Zoë", "Hello"),), id="other-letters"),
    ],
)
async def test_where_the_lines_cannot_be_told_apart_the_whole_meeting_goes_and_stays_out(
    world: World, people: tuple[tuple[str, str], ...], said: tuple[tuple[str, str], ...]
) -> None:
    ben = Meet(HELD, people=(("ben@example.test", "Ben"),), said=(("Ben", "Hi"),))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, people=people, said=said), "m2": ben})
    await _pass(world, fake)
    assert await _preview(world, ADA) == 1, "one whole meeting would go"
    assert await _erase(world, ADA) == 1
    assert set(await _parts(world)) == {"m2"}
    assert await world.rows("SELECT name, whole FROM {s}.meeting_erasures") == [(None, True)]
    assert await _note(world, "msg_1", "m1")
    fake.calls.clear()
    result = await _pass(world, fake)
    assert fake.reads() == [] and set(await _parts(world)) == {"m2"}, "never read again"
    assert result.deliveries == 1


async def test_a_person_erased_before_a_meeting_is_first_copied_is_cut_from_it(
    world: World,
) -> None:
    await _erase(world, ADA)
    fake = FakeRecorder(
        meetings={
            "m1": Meet(HELD, said=(("Ada", "Hi"), ("Ben", "Hi Ada"))),
            "m2": Meet(HELD, people=(("ada@example.test", "Ada"), ("x@example.test", "Ada"))),
        }
    )
    await _pass(world, fake)
    assert await _parts(world) == {"m1": ["Decisions\nShip it\nPlan B\nBen: Hi former member"]}


async def test_an_unchanged_meeting_read_again_invalidates_nothing(world: World) -> None:
    said = tuple((("Ada", "Ben")[i % 2], f"line {i} " + "word " * 60) for i in range(12))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, said=said)})
    await _pass(world, fake)
    before = await world.rows(
        "SELECT p.id, p.need, p.text, i.stamp FROM {s}.parts p JOIN {s}.items i"
        " ON i.tenant_id = p.tenant_id AND i.id = p.item_id ORDER BY p.ord"
    )
    assert len(before) > 1, "a meeting of several parts"
    assert await _note(world, "msg_1", "m1")
    result = await _pass(world, fake)
    assert fake.reads().count("m1") == 2 and result.put == 0
    after = await world.rows(
        "SELECT p.id, p.need, p.text, i.stamp FROM {s}.parts p JOIN {s}.items i"
        " ON i.tenant_id = p.tenant_id AND i.id = p.item_id ORDER BY p.ord"
    )
    assert after == before, "no text emptied, no version bumped"


async def test_a_long_line_is_cut_at_a_sentence_and_keeps_its_speaker(world: World) -> None:
    long = " ".join(f"Sentence {i} is here." for i in range(120))
    fake = FakeRecorder(meetings={"m1": Meet(HELD, said=(("Ada", long),))})
    await _pass(world, fake)
    parts = (await _parts(world))["m1"]
    assert len(parts) > 2 and all(len(p) <= 1100 for p in parts)
    assert all(p.startswith(("Ada: ", "Decisions")) for p in parts)
    assert all(line.endswith(".") for p in parts for line in p.split("\n") if "Sentence" in line)


async def test_deliveries_are_kept_only_for_held_collections_and_within_bounds(
    world: World,
) -> None:
    assert not await _note(world, "d1", "m9", OTHER), "a collection no Space holds"
    assert not await _note(world, "d2", "m9", None), "an unknown meeting naming no collection"
    assert await _note(world, "d3", "m9", HELD)
    async with world.sessions.begin() as s:
        for name, at, n in (("old", "now() - interval '8 days'", 5), ("q", "now()", 999)):
            await s.execute(
                text(
                    f"INSERT INTO {world.schema}.meeting_deliveries"
                    " (tenant_id, delivery, meeting, received_at)"
                    f" SELECT CAST(:t AS uuid), '{name}-' || g, 'm9', {at}"
                    f" FROM generate_series(1, {n}) g"
                ),
                {"t": world.tenant_id},
            )
    assert not await _note(world, "d4", "m9", HELD), "a full queue takes no more"
    unread = await world.rows("SELECT count(*) FROM {s}.meeting_deliveries WHERE read_at IS NULL")
    assert unread == [(1000,)], "the expired ones went"

    # Admission is one at a time: of six deliveries at once with room for three, exactly
    # three are kept, and none that waits is pushed out.
    await _sql(world, "DELETE FROM {s}.meeting_deliveries WHERE delivery IN ('q-1', 'q-2', 'q-3')")
    taken = await asyncio.gather(*(_note(world, f"c{i}", "m9", HELD) for i in range(6)))
    assert sum(taken) == 3
    unread = await world.rows("SELECT count(*) FROM {s}.meeting_deliveries WHERE read_at IS NULL")
    assert unread == [(1000,)]

    # Every pass's read of the waiting deliveries forgets the ones done with, though no
    # delivery or acknowledgement came: unread for 7 days, or read a day ago.
    await _sql(
        world,
        "UPDATE {s}.meeting_deliveries SET received_at = now() - interval '8 days'"
        " WHERE delivery LIKE 'q-%'",
    )
    await _sql(
        world,
        "UPDATE {s}.meeting_deliveries SET read_at = now() - interval '2 days'"
        " WHERE delivery LIKE 'c%'",
    )
    async with Writer.hold(world.writer, world.tenant_id, MEETINGS, schema=world.schema) as w:
        assert w is not None
        waiting = await w.meeting_changes(10)
    assert [meeting for _, meeting, _ in waiting] == ["m9"]
    assert await world.rows("SELECT delivery FROM {s}.meeting_deliveries") == [("d3",)]


async def _sql(world: World, statement: str) -> None:
    async with world.sessions.begin() as s:
        await s.execute(text(statement.format(s=world.schema)))


@dataclass
class _Recording:
    """The worker with a fake recorder, a held collection and a token near its end saved."""

    fake: FakeRecorder
    tokens: list[httpx.Request]
    recorders: Recorders

    def calls(self) -> int:
        return len(self.fake.calls) + len(self.fake.tokens) + len(self.tokens)


async def _recording(world: World, monkeypatch: pytest.MonkeyPatch) -> _Recording:
    async def held(*_args: Any) -> frozenset[str]:
        return frozenset({HELD})

    monkeypatch.setattr(worker_module, "held_collections", held)
    fake = FakeRecorder(meetings={"m1": Meet(HELD)})
    tokens: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            tokens.append(request)
            return httpx.Response(200, json={"access_token": "new-a", "expires_in": 900})
        return fake.handler(request)

    http = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    await _near_its_end(world)
    return _Recording(
        fake, tokens, Recorders(world.sessions, http, url=URL, timeout_s=5.0, clock=clock)
    )


async def _near_its_end(world: World) -> None:
    """A saved sign-in whose token any call would renew first."""
    async with world.sessions.begin() as s:
        await space_keys.save_copy_key(
            s, tenant_id=world.tenant_id, name=RECORDER_KEY, values=saved("a", "r", 0.5)
        )


async def test_the_recorder_is_called_only_while_history_search_is_report_only_or_on(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A copy kept for Spaces alone never calls the recorder: with `history_search` Off the
    worker sends it nothing, not even a sign-in renewal, and removes the meetings copy."""
    rec = await _recording(world, monkeypatch)
    await world.switch("spaces", "on")
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert set(await _parts(world)) == {"m1"} and len(rec.tokens) == 1

    await world.switch("history_search", "off")
    await _near_its_end(world)
    before = rec.calls()
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert rec.calls() == before
    assert await _units(world) == set() and await _parts(world) == {}


@pytest.mark.parametrize("off", ["both switches", "a failing chat pass"])
async def test_meetings_are_removed_at_off_whatever_the_chat_copy_does(
    world: World, monkeypatch: pytest.MonkeyPatch, off: str
) -> None:
    """The meetings step runs on its own: with both switches Off (no chat copy kept), and
    with Spaces On while the chat pass fails, the meetings copy is removed with no call to
    the recorder. Once nothing is left, later passes do not open the copy at all."""
    rec = await _recording(world, monkeypatch)
    await world.switch("spaces", "on")
    await world.switch("history_search", "shadow")
    await world.worker(at=NOW, recorder=rec.recorders).pass_once()
    assert set(await _parts(world)) == {"m1"}

    await world.switch("history_search", "off")
    if off == "both switches":
        await world.switch("spaces", "off")
    else:

        async def broken(*_args: Any) -> None:
            raise RuntimeError("the chat pass failed")

        monkeypatch.setattr(worker_module.HistorySync, "_copy_discord", broken)
    await _near_its_end(world)
    before = rec.calls()
    worker = world.worker(at=NOW, recorder=rec.recorders)
    await worker.pass_once()
    assert rec.calls() == before
    assert await _units(world) == set() and await _parts(world) == {}
    await worker.pass_once()  # finds nothing left
    world.connections.clear()
    await worker.pass_once()
    assert world.connections == [] and rec.calls() == before
