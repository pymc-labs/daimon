"""A person's own meetings in the history store's one search and release, and the live
check at answer time.

In a person's own place, a copied meeting the recorder lists them among, from a collection
no Space opens there, shows only once the recorder opened it, just now, as them. A meeting
of a collection a Space opens there needs no check, as before. A room never shows a
person's own meetings; it says something was held back only once the check opened one,
or at once for a meeting the person's own Spaces hold. The place decision is real but for
its shares, which these tests set per place. The recorder is a fake check; nothing waits
past a short deadline.
"""

from __future__ import annotations

# pyright: reportPrivateUsage=false
import asyncio
import uuid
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
BEN = "email::ben@example.test"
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
