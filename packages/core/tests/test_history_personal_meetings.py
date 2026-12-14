"""A person's own meetings in the history store's one search and release, and the live
check at answer time.

In a person's own place, a copied meeting the recorder lists them among, from a collection
no Space opens there, shows only once the recorder opened it, just now, as them. A meeting
of a collection a Space opens there needs no check, as before. A room never shows a
person's own meetings; it says something was held back only once the check opened one,
or at once for a meeting the person's own Spaces hold. A recording in no collection is one
of a person's own only when the recorder names them its uploader or shares it with them,
never as a participant. The place decision is real but for its shares, which these tests set
per place. The recorder is a fake check; nothing waits past a short deadline.
"""

from __future__ import annotations

# pyright: reportPrivateUsage=false
import asyncio
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from daimon.core import history_search, place_audience
from daimon.core.call_place import CallPlace
from daimon.core.history_copy import PersonRecorder
from daimon.core.history_search import Filters, Found
from daimon.core.place_audience import PlaceDecision
from daimon.core.spaces import Share
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from . import test_history_search as chat
from .stores.test_discord_raw_facts import GENERAL, SMALL
from .test_history_meetings import _meeting, _rebuilt, _sql
from .test_history_search import MIGRATIONS, Copy, _dm, _room
from .test_history_store import _one, _run

copy = chat.copy  # the copied chat corpus, as the chat search's tests use it
TEAM, OTHER, WIDE = "col-team", "col-other", "col-wide"
OPENS: dict[tuple[str | None, str | None], tuple[str, ...]] = {
    ("channel", GENERAL): (TEAM,),
    ("channel", SMALL): (),
    ("dm", None): (TEAM, WIDE),
}
"""The collections a Space opens at each place: the team room its own, the person's DM
also a wider one; no place opens `OTHER`."""
ANA_MAIL, ANA = "ana@example.test", "email::ana@example.test"
BEN_MAIL, BEN = "ben@example.test", "email::ben@example.test"
PAT_MAIL, PAT = "pat@example.test", "email::pat@example.test"
PERSON = uuid.UUID("00000000-0000-4000-8000-0000000000a2")
WAY = PersonRecorder("person-token-0123456789", datetime.now(UTC) + timedelta(hours=1), ANA_MAIL)


@pytest.fixture(autouse=True)
def shares(monkeypatch: pytest.MonkeyPatch) -> None:
    real = place_audience.place_decision

    async def decided(sessions: Any, place: CallPlace) -> PlaceDecision:
        decision = await real(sessions, place)
        opened = OPENS.get((place.kind, place.room_id), ())
        audience = replace(
            decision.audience, shares=tuple(Share("meetings", c, "a space") for c in opened)
        )
        return replace(decision, audience=audience)

    monkeypatch.setattr(history_search, "place_decision", decided)


@dataclass
class Person:
    """Who `history_copy.recorder_person` says the person is."""

    answer: PersonRecorder | str | Exception = WAY


@pytest.fixture
def person(monkeypatch: pytest.MonkeyPatch) -> Person:
    found = Person()

    async def recorder_person(_s: AsyncSession, _t: uuid.UUID, account: uuid.UUID) -> Any:
        assert account == PERSON
        if isinstance(found.answer, Exception):
            raise found.answer
        return found.answer

    monkeypatch.setattr(history_search, "recorder_person", recorder_person)
    return found


@dataclass
class Recorder:
    """The recorder as the live check sees it: the meetings it opens for the person now."""

    opens: set[str] = field(default_factory=lambda: {"m-mine", "m-mine-2", "m-bens"})
    slow: set[str] = field(default_factory=set[str])
    calls: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])

    async def __call__(self, way: PersonRecorder, meeting_id: str) -> bool:
        self.calls.append((way.email, meeting_id))
        if meeting_id in self.slow:
            await asyncio.Event().wait()
        return meeting_id in self.opens


def _complete(*collections: str) -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        for c in collections:
            await conn.execute(
                text(
                    f"SELECT {schema}.put_listed(:t, :u, '{{}}'),"
                    f" {schema}.end_pass(:t, 'meetings', :u, {schema}.next_stamp(), true,"
                    " now(), NULL)"
                ),
                {"t": tenant, "u": f"meetings:{c}"},
            )

    return step


async def _copied(copy: Copy) -> None:
    """The team's meeting lists no one; Ana's own, in a collection no place opens, lists
    her; Ben's lists only him; the wider collection's meeting is the DM's Spaces'."""
    await copy.write(
        _meeting("m-team", TEAM, (("Ana", "the budget for the offsite is approved"),)),
        _meeting(
            "m-mine",
            OTHER,
            (("Ana", "the budget Ana keeps for the retreat"),),
            people=[(ANA, "Ana")],
        ),
        _meeting(
            "m-bens", OTHER, (("Ben", "the budget Ben keeps for hiring"),), people=[(BEN, "Ben")]
        ),
        _meeting("m-wide", WIDE, (("Ana", "the harbour lease is signed"),)),
        _rebuilt,
        _complete(TEAM, OTHER, WIDE),
        lock="meetings",
    )


def _ask(copy: Copy, place: CallPlace, recorder: Recorder | None, **given: Any) -> Any:
    return replace(copy.ask(replace(place, person=PERSON)), recorder=recorder, **given)


async def _found(
    copy: Copy, place: CallPlace, recorder: Recorder | None, query: str = "budget", **given: Any
) -> Found:
    ask = _ask(copy, place, recorder, **given)
    return await history_search.search(ask, query, Filters(), limit=10)


def _meetings(found: Found) -> list[str]:
    return sorted(part.meeting for part in found.meetings)


async def test_an_own_meeting_shows_in_the_own_place_once_the_recorder_opens_it(
    copy: Copy, person: Person
) -> None:
    """The DM shows its Spaces' meeting with no check, and Ana's own once the recorder opened
    it as her; never Ben's. Refused, timed out, no check, no way in or a failed lookup: her
    own is left out. A room never shows it (what it says instead is the next tests')."""
    await _copied(copy)
    recorder = Recorder()
    found = await _found(copy, _dm(copy), recorder)
    assert _meetings(found) == ["m-mine", "m-team"]
    assert recorder.calls == [(ANA_MAIL, "m-mine")], "only her own is checked"
    (mine,) = (p for p in found.meetings if p.meeting == "m-mine")
    assert (mine.collection, mine.text) == (OTHER, "Ana: the budget Ana keeps for the retreat")

    late = {"live_budget": timedelta(milliseconds=50)}
    for recorder_now, given in (
        (Recorder(opens=set()), {}),
        (Recorder(slow={"m-mine"}), late),
        (None, {}),
    ):
        assert _meetings(await _found(copy, _dm(copy), recorder_now, **given)) == ["m-team"]
    for answer in ("no_access", RuntimeError("the recorder is down")):
        person.answer = answer
        recorder = Recorder()
        assert _meetings(await _found(copy, _dm(copy), recorder)) == ["m-team"]
        assert recorder.calls == []
    person.answer = WAY

    assert _meetings(await _found(copy, _room(copy, GENERAL), Recorder())) == ["m-team"]
    assert _meetings(await _found(copy, _room(copy, SMALL), Recorder())) == []


async def test_the_release_decides_again_and_an_opened_part_is_checked_again(
    copy: Copy, person: Person
) -> None:
    """Ana taken off the meeting's people while it is being opened: left out though the
    recorder opened it. Opening her own meeting's part checks it again."""
    await _copied(copy)
    (part,) = (
        p for p in (await _found(copy, _dm(copy), Recorder())).meetings if p.meeting == "m-mine"
    )
    opened = await history_search.open_window(_ask(copy, _dm(copy), Recorder()), part.window)
    assert [p.meeting for p in opened.meetings] == ["m-mine"]
    shut = await history_search.open_window(
        _ask(copy, _dm(copy), Recorder(opens=set())), part.window
    )
    assert shut.meetings == ()

    class Unlisted(Recorder):
        async def __call__(self, way: PersonRecorder, meeting_id: str) -> bool:
            await copy.write(
                _sql("DELETE FROM {s}.meeting_people WHERE person = :p", p=ANA), lock="meetings"
            )
            return True

    assert _meetings(await _found(copy, _dm(copy), Unlisted())) == ["m-team"]


async def test_a_room_says_when_the_person_s_own_meetings_were_left_out(
    copy: Copy, person: Person
) -> None:
    """A room finds Ana's own meeting by its words but may not show it: held back only once
    the recorder opened it as her, never when it refuses or times out. A meeting of a
    collection her DM's Spaces hold and the room's do not is held back with no check. The
    checks share the call's one cap."""
    await _copied(copy)
    room = _room(copy, GENERAL)
    recorder = Recorder()
    found = await _found(copy, room, recorder, query="retreat")
    assert (_meetings(found), found.held_back) == ([], True)
    assert recorder.calls == [(ANA_MAIL, "m-mine")]
    for recorder_now, given in (
        (Recorder(opens=set()), {}),
        (Recorder(slow={"m-mine"}), {"live_budget": timedelta(milliseconds=50)}),
        (Recorder(), {"live_checks": 0}),
    ):
        found = await _found(copy, room, recorder_now, query="retreat", **given)
        assert found.held_back is False, given

    recorder = Recorder()
    found = await _found(copy, room, recorder, query="harbour")
    assert (_meetings(found), found.held_back, recorder.calls) == ([], True, [])
    assert (await _found(copy, _dm(copy), None, query="harbour")).held_back is False


async def test_the_personal_meetings_migration_undoes_and_redoes_cleanly(
    db_session: AsyncSession,
) -> None:
    if await _one(db_session, "SELECT to_regproc('history.meeting_pick') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    await connection.run_sync(_run(MIGRATIONS[10].downgrade))
    assert await _one(db_session, "SELECT to_regproc('history.meeting_pick')") is None
    assert await _one(db_session, "SELECT to_regproc('history._mine')") is None
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 2
    await connection.run_sync(_run(MIGRATIONS[10].upgrade))
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers


def _recording(
    meeting: str,
    lines: Any,
    uploader: str,
    shared: Sequence[str] = (),
    *,
    people: Any = (),
    collection: str = "",
    got: list[bool] | None = None,
) -> Any:
    """Store `meeting` as the copy worker stores a recording in no collection: with its
    uploader and the people it is shared with. `got` collects whether the store changed."""

    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        changed = await conn.scalar(
            text(
                f"SELECT {schema}.put_meeting(:t, :id, :c, 'Notes', now(), CAST(:keys AS text[]),"
                " CAST(:names AS text[]), CAST(:speakers AS text[]), CAST(:lines AS text[]),"
                f" CAST(:parts AS integer[]), {schema}.next_stamp(), :uploader,"
                " CAST(:shared AS text[]))"
            ),
            {
                "t": tenant,
                "id": meeting,
                "c": collection,
                "keys": [k for k, _ in people],
                "names": [n for _, n in people],
                "speakers": [s for s, _ in lines],
                "lines": [line for _, line in lines],
                "parts": [0 for _ in lines],
                "uploader": uploader or None,
                "shared": list(shared),
            },
        )
        if got is not None:
            got.append(bool(changed))

    return step


async def _viewers(copy: Copy) -> list[tuple[str, str, bool]]:
    """Each stored recording's people: (recording, person, whether they uploaded it)."""
    return [
        tuple(row)
        for row in await copy.one(
            "SELECT i.ext_id, v.person, v.uploader FROM {s}.meeting_viewers v JOIN {s}.items i"
            " ON i.tenant_id = v.tenant_id AND i.id = v.item_id ORDER BY 1, 2"
        )
    ]


async def test_a_recording_in_no_collection_shows_only_to_the_people_it_is_for(
    copy: Copy, person: Person, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ana's recording, which Ben only took part in, shows in her own place once the recorder
    opens it as her; never to Ben, though the recorder would open it to him; never in a
    room, even one whose Space names a collection with no id."""
    await copy.write(
        _recording(
            "r-ana",
            (("Ana", "the budget Ana drafted for the trip"),),
            ANA,
            people=[(BEN, "Ben")],
        ),
        _recording("r-ben", (("Ben", "the budget Ben drafted for the van"),), BEN),
        _rebuilt,
        _complete(""),
        lock="meetings",
    )
    recorder = Recorder(opens={"r-ana", "r-ben"})
    found = await _found(copy, _dm(copy), recorder)
    assert _meetings(found) == ["r-ana"] and recorder.calls == [(ANA_MAIL, "r-ana")]
    (mine,) = found.meetings
    assert mine.collection == ""
    assert _meetings(await _found(copy, _dm(copy), Recorder(opens=set()))) == []

    monkeypatch.setitem(OPENS, ("channel", GENERAL), ("",))
    for place in (_room(copy, GENERAL), _room(copy, SMALL)):
        assert _meetings(await _found(copy, place, Recorder(opens={"r-ana"}))) == []

    person.answer = PersonRecorder("ben-token-0123456789", WAY.expires_at, BEN_MAIL)
    recorder = Recorder(opens={"r-ana", "r-ben"})
    assert _meetings(await _found(copy, _dm(copy), recorder)) == ["r-ben"]
    assert recorder.calls == [(BEN_MAIL, "r-ben")], "a participant alone is never checked"


async def test_a_recording_s_people_are_kept_as_the_recorder_says_and_go_with_it(
    copy: Copy,
) -> None:
    """A recording in no collection, and only one, names its uploader, and only it names
    people it is shared with; a changed list is stored though nothing else changed; an
    erased shared person is never among them. Removing the recording, or every one, takes
    its people with it."""
    said = (("Ana", "the budget"),)
    for meeting, uploader, shared, collection in (
        ("r-x", "", [BEN], ""),
        ("r-y", ANA, [], TEAM),
        ("r-z", "", [BEN], TEAM),
    ):
        with pytest.raises(DBAPIError, match="names the people it is for"):
            await copy.write(
                _recording(meeting, said, uploader, shared, collection=collection),
                lock="meetings",
            )

    got: list[bool] = []
    await copy.write(
        _recording("r-1", said, ANA, got=got),
        _recording("r-1", said, ANA, got=got),
        _recording("r-1", said, ANA, [BEN, ANA, BEN], got=got),
        _recording("r-2", said, ANA),
        lock="meetings",
    )
    assert got == [True, False, True]
    assert await _viewers(copy) == [
        ("r-1", ANA, True),
        ("r-1", BEN, False),
        ("r-2", ANA, True),
    ]

    await copy.write(_sql("SELECT {s}.erase_person(:t, ARRAY[:k], NULL)", k=BEN), lock="meetings")
    await copy.write(_recording("r-1", said, ANA, [BEN]), lock="meetings")
    assert await _viewers(copy) == [("r-1", ANA, True), ("r-2", ANA, True)]

    await copy.write(_sql("SELECT {s}.drop_meeting(:t, 'r-2')"), lock="meetings")
    assert await _viewers(copy) == [("r-1", ANA, True)]
    await copy.write(
        _meeting("m-team", TEAM, said),
        _sql("SELECT {s}.drop_personal(:t)"),
        lock="meetings",
    )
    assert await _viewers(copy) == []
    assert await copy.one("SELECT ext_id FROM {s}.items WHERE origin = 'meetings'") == [("m-team",)]


async def _preview(copy: Copy, key: str) -> int:
    """What erasing `key` would remove, as the erasure preview counts it."""
    preview = "SELECT {s}.erase_preview(CAST(:t AS uuid), ARRAY[:k])"
    ((count,),) = await copy.one(preview, t=str(copy.tenant), k=key)
    return count


async def _erase(copy: Copy, key: str) -> int:
    """Erase `key`; what the erasure says it removed."""
    erased: list[int] = []

    async def erase(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        erased.append(
            await conn.scalar(
                text(f"SELECT {schema}.erase_person(:t, ARRAY[:k], NULL)"), {"t": tenant, "k": key}
            )
        )

    await copy.write(erase, lock="meetings")
    return erased[0]


async def test_erasing_an_uploader_removes_their_recordings_whole_and_keeps_them_out(
    copy: Copy, person: Person
) -> None:
    """Pat uploaded one recording that only Ben spoke in and Ana is shared on, and one that
    names nobody else; Ana uploaded one shared with Pat. Erasing Pat removes Pat's two whole
    (text, parts and their embeddings), counted in the preview and the erasure, and no later
    copy brings them back; Ana's stays hers, and Pat is off it."""
    await copy.write(
        _recording(
            "r-pat",
            (("Ben", "the harbour budget Ben drafted"),),
            PAT,
            [ANA],
            people=[(BEN, "Ben")],
        ),
        _recording("r-solo", (("", "the harbour budget, alone"),), PAT),
        _recording("r-ana", (("Ana", "the harbour budget Ana drafted"),), ANA, [PAT]),
        _rebuilt,
        lock="meetings",
    )
    assert await _preview(copy, PAT) == 2
    assert await _erase(copy, PAT) == 2
    left = (
        "SELECT i.ext_id, count(p.id), count(l.ord) FROM {s}.items i"
        " LEFT JOIN {s}.parts p ON p.tenant_id = i.tenant_id AND p.item_id = i.id"
        " LEFT JOIN {s}.meeting_lines l ON l.tenant_id = i.tenant_id AND l.item_id = i.id"
        " WHERE i.origin = 'meetings' GROUP BY 1"
    )
    assert await copy.one(left) == [("r-ana", 1, 1)]
    assert await copy.one(
        "SELECT count(*) FROM {s}.parts WHERE origin = 'meetings' AND unit = 'meetings:'"
    ) == [(1,)], "no part of Pat's is left, nor its embedding"
    assert await _viewers(copy) == [("r-ana", ANA, True)]

    got: list[bool] = []
    await copy.write(
        _recording("r-pat", (("Ben", "the harbour budget"),), PAT, [ANA], got=got),
        _recording("r-solo", (("", "the harbour budget"),), PAT, got=got),
        lock="meetings",
    )
    assert got == [False, False]
    kept_out: list[tuple[str, bool]] = []

    async def stored(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        rows = await conn.execute(
            text(f"SELECT id, erased FROM {schema}.stored_meetings(:t, ARRAY['r-pat', 'r-solo'])"),
            {"t": tenant},
        )
        kept_out.extend((row[0], row[1]) for row in rows)

    await copy.write(stored, lock="meetings")
    assert sorted(kept_out) == [("r-pat", True), ("r-solo", True)], "never read again"

    recorder = Recorder(opens={"r-ana", "r-pat", "r-solo"})
    assert _meetings(await _found(copy, _dm(copy), recorder, query="harbour")) == ["r-ana"]
    person.answer = PersonRecorder("pat-token-0123456789", WAY.expires_at, PAT_MAIL)
    assert (
        _meetings(await _found(copy, _dm(copy), Recorder(opens={"r-ana"}), query="harbour")) == []
    )


@pytest.mark.parametrize("spoke", [False, True], ids=["no-lines-of-theirs", "lines-of-theirs"])
async def test_an_uploader_who_took_part_is_counted_once_per_recording(
    copy: Copy, spoke: bool
) -> None:
    """Pat uploaded a recording Pat also took part in, with or without lines Pat spoke, and
    spoke one line in a team meeting. The preview and the erasure give the same number: the
    recording once, whole, and the team meeting's one line, never the recording's lines on
    top of it."""
    lines = (("Pat", "the harbour plan Pat drafted"),) if spoke else ()
    await copy.write(
        _recording(
            "r-pat",
            (*lines, ("Ben", "the harbour budget Ben drafted")),
            PAT,
            people=[(PAT, "Pat"), (BEN, "Ben")],
        ),
        _meeting(
            "m-team",
            TEAM,
            (("Pat", "the harbour dates"), ("Ben", "the harbour costs")),
            people=[(PAT, "Pat"), (BEN, "Ben")],
        ),
        _rebuilt,
        lock="meetings",
    )
    assert await _preview(copy, PAT) == 2
    assert await _erase(copy, PAT) == 2
    assert await copy.one("SELECT ext_id FROM {s}.items WHERE origin = 'meetings' ORDER BY 1") == [
        ("m-team",)
    ]
    assert await copy.one(
        "SELECT l.speaker FROM {s}.meeting_lines l JOIN {s}.items i"
        " ON i.tenant_id = l.tenant_id AND i.id = l.item_id ORDER BY 1"
    ) == [("Ben",)]


async def test_the_personal_recordings_migration_undoes_and_redoes_cleanly(
    db_session: AsyncSession,
) -> None:
    if await _one(db_session, "SELECT to_regclass('history.meeting_viewers') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    mine = "SELECT pg_get_functiondef('history._mine'::regproc) LIKE '%meeting_viewers%'"
    assert await _one(db_session, mine) is True
    await connection.run_sync(_run(MIGRATIONS[11].downgrade))
    assert await _one(db_session, "SELECT to_regclass('history.meeting_viewers')") is None
    assert await _one(db_session, mine) is False
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 2
    await connection.run_sync(_run(MIGRATIONS[11].upgrade))
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers
    assert await _one(db_session, mine) is True
