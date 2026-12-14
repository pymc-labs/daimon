"""Copied Drive files in the history store's one search, release and status, and the live
check at answer time.

A Drive file shows only once Drive opened it, just now, as the person it is shown for, and
only within what the place reaches: a folder a Space opens here and a share with everyone,
or in the person's own place, with Drive personal access, a share with them by name. The
place decision is real but for its shares and its personal access, which these tests set
per place, as the meetings tests do. The copy is written
by the store's own write functions, as the worker does (`test_drive_source` runs the
worker's pass on it). Drive itself is a fake check; nothing waits past a short deadline.
"""

from __future__ import annotations

# pyright: reportPrivateUsage=false
import asyncio
import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from daimon.core import history_search, place_audience
from daimon.core.call_place import CallPlace
from daimon.core.history_copy import PersonDrive
from daimon.core.history_search import Filters, Found
from daimon.core.place_audience import PlaceDecision
from daimon.core.spaces import Share
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from . import test_history_search as chat
from .stores.test_discord_raw_facts import GENERAL, SMALL
from .test_history_search import MIGRATIONS, Copy, _dm, _room
from .test_history_store import _one, _run

copy = chat.copy  # the copied chat corpus, as the chat search's tests use it
ROOT, AWAY = "rootfolder01", "awayfolder01"
SHARED, MINE, BENS, ELSEWHERE = "docfile00001", "docfile00002", "docfile00003", "docfile00004"
ANA_MAIL, ANA = "ana@example.test", "email::ana@example.test"
OPENS: dict[tuple[str | None, str | None], tuple[str, ...]] = {
    ("channel", GENERAL): (ROOT,),
    ("channel", SMALL): (),
    ("dm", None): (ROOT,),
}
"""The Drive folders a Space opens at each place: the team room and the DM the team's, the
narrow room none."""
PERSON = uuid.UUID("00000000-0000-4000-8000-0000000000a1")
WAY = PersonDrive("person-token-0123456789", datetime.now(UTC) + timedelta(hours=1), ANA_MAIL)


@dataclass
class Personal:
    """Whether the person's own place has Drive personal access (a Space of theirs with
    `drive.personal_access` on), decision by decision; the last answer stays."""

    answers: list[bool] = field(default_factory=lambda: [True])

    def next(self) -> bool:
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


@pytest.fixture(autouse=True)
def shares(monkeypatch: pytest.MonkeyPatch) -> Personal:
    real = place_audience.place_decision
    personal = Personal()

    async def decided(sessions: Any, place: CallPlace) -> PlaceDecision:
        decision = await real(sessions, place)
        opened = OPENS.get((place.kind, place.room_id), ())
        audience = replace(
            decision.audience,
            shares=tuple(Share("folder", f, "a space") for f in opened),
            personal_drive=decision.audience.own and personal.next(),
        )
        return replace(decision, audience=audience)

    monkeypatch.setattr(history_search, "place_decision", decided)
    return personal


@dataclass
class Person:
    """Who `history_copy.drive_person` says the person is, for each call."""

    answer: PersonDrive | str | Exception = WAY
    asked: int = 0


@pytest.fixture
def person(monkeypatch: pytest.MonkeyPatch) -> Person:
    found = Person()

    async def drive_person(_session: AsyncSession, _tenant: uuid.UUID, account: uuid.UUID) -> Any:
        assert account == PERSON
        found.asked += 1
        if isinstance(found.answer, Exception):
            raise found.answer
        return found.answer

    monkeypatch.setattr(history_search, "drive_person", drive_person)
    return found


@dataclass
class Drive:
    """Drive as the live check sees it: the files it opens for the person now."""

    opens: set[str] = field(default_factory=lambda: {SHARED, MINE, BENS, ELSEWHERE})
    slow: set[str] = field(default_factory=set[str])
    """Files whose check never answers."""
    calls: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])

    async def __call__(self, way: PersonDrive, file_id: str) -> bool:
        self.calls.append((way.email, file_id))
        if way.expires_at <= datetime.now(UTC):
            raise PermissionError("the person's Drive token expired")
        if file_id in self.slow:
            await asyncio.Event().wait()
        return file_id in self.opens


def _file(file_id: str, name: str, words: str, *, everyone: bool, people: Sequence[str]) -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(
            text(
                f"SELECT {schema}.put_drive_file(:t, :id, 1, :everyone, CAST(:people AS text[]),"
                f" CAST(:texts AS text[]), {schema}.next_stamp())"
            ),
            {
                "t": tenant,
                "id": file_id,
                "everyone": everyone,
                "people": list(people),
                "texts": [f"{name}\n{words}"],
            },  # fmt: skip
        )

    return step


def _listed(folder: str, *files: tuple[str, str], started: str = "now()") -> Any:
    """A whole listing of `folder` that showed `files` (id, name), ended at `started`."""

    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        rows = [
            {
                "id": i,
                "name": n,
                "mime": "application/vnd.google-apps.document",
                "modified": "2026-03-30T10:00:00+00:00",
                "version": 1,
                "size": None,
                "trashed": False,
                "by": None,
                "by_name": None,
            }  # fmt: skip
            for i, n in files
        ]
        await conn.execute(
            text(
                f"SELECT {schema}.put_drive_listed(:t, :u, CAST(:files AS jsonb), true),"
                f" {schema}.end_pass(:t, 'drive', :u, {schema}.next_stamp(), true, {started},"
                " NULL)"
            ),
            {"t": tenant, "u": f"drive:{folder}", "files": json.dumps(rows)},
        )

    return step


async def _copied(copy: Copy) -> None:
    """Under the team's folder: a file shared with everyone, one shared with Ben alone;
    under a folder no Space opens here, one shared with Ana by name and one with everyone."""
    await copy.write(
        _listed(ROOT, (SHARED, "Budget"), (BENS, "Ben budget")),
        _listed(AWAY, (MINE, "Ana budget"), (ELSEWHERE, "Away budget")),
        _file(SHARED, "Budget", "The offsite budget is approved.", everyone=True, people=()),
        _file(
            BENS,
            "Ben budget",
            "The budget for Ben.",
            everyone=False,
            people=("email::ben@example.test",),
        ),  # fmt: skip
        _file(MINE, "Ana budget", "The budget Ana keeps.", everyone=False, people=(ANA,)),
        _file(ELSEWHERE, "Away budget", "Another team's budget.", everyone=True, people=()),
        lock="drive",
    )


def _place(place: CallPlace) -> CallPlace:
    return replace(place, person=PERSON)


def _ask(copy: Copy, place: CallPlace, drive: Drive | None, **given: Any) -> history_search.Asking:
    return replace(copy.ask(_place(place)), drive=drive, **given)


async def _found(
    copy: Copy, place: CallPlace, drive: Drive | None, query: str = "budget", **given: Any
) -> Found:
    filters = given.pop("filters", Filters())
    return await history_search.search(_ask(copy, place, drive, **given), query, filters, limit=10)


def _files(found: Found) -> list[str]:
    return sorted(part.file for part in found.drive)


async def test_a_drive_file_shows_only_once_drive_opens_it_for_the_person(
    copy: Copy, person: Person
) -> None:
    """In the person's own place: the team folder's file shared with everyone, and the file
    shared with them by name from any copied folder; in the team room the shared file
    alone; in a room no Space opens a folder to, nothing, and her own files are opened only
    for the held-back notice. Each shown file was opened as the person, once, and is on the
    receipt with its name, link and text."""
    await _copied(copy)
    drive = Drive()
    found = await _found(copy, _dm(copy), drive)
    assert _files(found) == [SHARED, MINE]
    assert sorted(drive.calls) == [(ANA_MAIL, SHARED), (ANA_MAIL, MINE)]
    part = next(p for p in found.drive if p.file == SHARED)
    assert (part.name, part.matched) == ("Budget", True)
    assert part.text == "Budget\nThe offsite budget is approved."
    assert part.link == f"https://drive.google.com/open?id={SHARED}"

    drive.calls.clear()
    assert _files(await _found(copy, _room(copy, GENERAL), drive)) == [SHARED]
    assert drive.calls == [(ANA_MAIL, SHARED)], "a room checks the shared file, as the asker"
    drive.calls.clear()
    narrow = await _found(copy, _room(copy, SMALL), drive)
    assert (_files(narrow), narrow.held_back) == ([], True)
    assert sorted(drive.calls) == [(ANA_MAIL, SHARED), (ANA_MAIL, MINE)], "for the notice alone"
    counted = await copy.one(
        "SELECT count(*) FROM {s}.receipt_items r JOIN {s}.parts p ON p.id = r.part_id"
        " WHERE p.origin = 'drive'"
    )
    assert counted == [(3,)], "each released file is on its receipt"


async def test_without_personal_access_her_own_place_opens_only_the_shared_files(
    copy: Copy, person: Person, shares: Personal
) -> None:
    """With no Space of hers giving Drive personal access, her own place shows the team
    folder's file shared with everyone and never opens the file shared with her by name; a
    room says nothing was held back for it. Personal access ending after the live check,
    before the release or at its last decision, releases only what the release's own
    decision reaches: the shared file, not hers."""
    await _copied(copy)
    shares.answers = [False]
    drive = Drive()
    assert _files(await _found(copy, _dm(copy), drive)) == [SHARED]
    assert drive.calls == [(ANA_MAIL, SHARED)], "her own file was never opened"
    drive.calls.clear()
    found = await _found(copy, _room(copy, GENERAL), drive, query="keeps")
    assert (_files(found), found.held_back, drive.calls) == ([], False, [])

    for answers in ([True, False], [True, True, False]):  # ends before the release, or at it
        shares.answers = answers
        drive = Drive()
        assert _files(await _found(copy, _dm(copy), drive)) == [SHARED], answers
        assert sorted(drive.calls) == [(ANA_MAIL, SHARED), (ANA_MAIL, MINE)], "opened, dropped"


async def test_a_file_drive_does_not_open_in_time_is_left_out(copy: Copy, person: Person) -> None:
    """A file Drive refuses, one whose check outlasts the deadline, and those past the most
    checked are left out; the rest show. No way into Drive as the person, a lookup that
    fails, or no check at all: no file and no call."""
    await _copied(copy)
    drive = Drive(opens={MINE}, slow={SHARED})
    found = await _found(copy, _dm(copy), drive, live_budget=timedelta(milliseconds=50))
    assert _files(found) == [MINE]
    drive = Drive()
    capped = await _found(copy, _dm(copy), drive, live_checks=1)
    assert len(capped.drive) == 1 and len(drive.calls) == 1

    for answer in ("no_access", RuntimeError("Google is down")):
        person.answer = answer
        drive = Drive()
        assert _files(await _found(copy, _dm(copy), drive)) == [] and drive.calls == []
    person.answer = WAY
    asked = person.asked
    assert _files(await _found(copy, _dm(copy), None)) == []
    assert person.asked == asked, "no check, no lookup"


async def test_the_release_decides_again_in_its_own_snapshot(
    copy: Copy, person: Person, shares: Personal
) -> None:
    """A file whose share with everyone is taken away while it is being opened, and a file
    held in the meantime, are left out though Drive opened them. In her own place without
    Drive personal access, a file shared with everyone at the selection and with her alone
    by the release is left out too: the release takes the selection's Drive rule. A search
    for a room or a person finds no file."""
    await _copied(copy)

    def sharing(**shared: Any) -> Any:
        async def check(way: PersonDrive, file_id: str) -> bool:
            if file_id == SHARED:
                await copy.write(
                    _file(SHARED, "Budget", "The offsite budget is approved.", **shared),
                    lock="drive",
                )
            return True

        return check

    unshared = sharing(everyone=False, people=())
    assert _files(await _found(copy, _room(copy, GENERAL), unshared)) == []
    only_hers, everyone = sharing(everyone=False, people=(ANA,)), sharing(everyone=True, people=())
    for personal, shown in ((False, []), (True, [SHARED])):
        await everyone(WAY, SHARED)
        shares.answers = [personal]
        drive = Drive()
        assert _files(await _found(copy, _dm(copy), drive, query="offsite")) == [SHARED]
        found = await _found(copy, _dm(copy), only_hers, query="offsite")
        assert _files(found) == shown, f"personal access {personal}"

    async def held(way: PersonDrive, file_id: str) -> bool:
        await copy.write(_sql("SELECT {s}.hold_drive_file(:t, :id)", id=file_id), lock="drive")
        return True

    assert _files(await _found(copy, _dm(copy), held)) == []  # type: ignore[arg-type]
    await copy.write(
        _file(SHARED, "Budget", "The offsite budget is approved.", everyone=True, people=()),
        lock="drive",
    )
    drive = Drive()
    for filters in (Filters(room=(GENERAL,)), Filters(author="730000000000000001")):
        assert _files(await _found(copy, _dm(copy), drive, filters=filters)) == []
    assert drive.calls == []


def _sql(sql: str, **params: Any) -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(text(sql.format(s=schema)), {"t": tenant, **params})

    return step


async def test_an_opened_part_is_checked_again(copy: Copy, person: Person) -> None:
    """Opening a file's part checks it in Drive again: shown while Drive opens it."""
    await _copied(copy)
    (part,) = (await _found(copy, _room(copy, GENERAL), Drive())).drive
    ask = _ask(copy, _room(copy, GENERAL), Drive())
    opened = await history_search.open_window(ask, part.window)
    assert [p.file for p in opened.drive] == [SHARED]
    shut = await history_search.open_window(
        _ask(copy, _room(copy, GENERAL), Drive(opens=set())), part.window
    )
    assert shut.drive == ()


async def test_a_room_says_when_the_person_s_own_files_were_left_out(
    copy: Copy, person: Person, shares: Personal
) -> None:
    """The team room finds Ana's own file by its words but may not show it: the answer says
    something was held back only once Drive opened that file as her in the same live check,
    and her own place still has Drive personal access after it. Drive refusing it, her
    token expired, the check outlasting the deadline, personal access turned off during the
    check or the call's checks used up: no notice. Her DM holds nothing back."""
    await _copied(copy)
    room = _room(copy, GENERAL)
    drive = Drive()
    found = await _found(copy, room, drive, query="keeps")
    assert (_files(found), found.held_back) == ([], True)
    assert drive.calls == [(ANA_MAIL, MINE)], "the notice's file was opened as her"

    expired = replace(WAY, expires_at=datetime.now(UTC) - timedelta(minutes=1))
    late = timedelta(milliseconds=50)
    cases = [  # refused, expired, timed out
        (Drive(opens={SHARED}), WAY, timedelta(seconds=3)),
        (Drive(), expired, timedelta(seconds=3)),
        (Drive(slow={MINE}), WAY, late),
    ]
    for drive, answer, budget in cases:
        person.answer = answer
        found = await _found(copy, room, drive, query="keeps", live_budget=budget)
        assert (_files(found), found.held_back) == ([], False), drive
        assert drive.calls == [(ANA_MAIL, MINE)]
    person.answer = WAY

    class EndsDuring(Drive):
        """Drive opens her file while her Space's Drive personal access is turned off."""

        async def __call__(self, way: PersonDrive, file_id: str) -> bool:
            shares.answers = [False]
            return await super().__call__(way, file_id)

    found = await _found(copy, room, EndsDuring(), query="keeps")
    assert (_files(found), found.held_back) == ([], False), "turned off during the check"
    shares.answers = [True]
    capped = await _found(copy, room, Drive(), query="offsite keeps", live_checks=1)
    assert (_files(capped), capped.held_back) == ([SHARED], False), "the shown file came first"
    found = await _found(copy, _dm(copy), Drive(), query="keeps")
    assert (_files(found), found.held_back) == ([MINE], False)


@pytest.mark.parametrize(
    "broken",
    [
        "UPDATE {s}.passes SET complete_at = now() - interval '4 hours' WHERE unit = :u",
        "DELETE FROM {s}.passes WHERE unit = :u",
        "UPDATE {s}.passes SET no_access_since = now() WHERE unit = :u",
        "UPDATE {s}.passes SET gone_at = now() WHERE unit = :u",
        "UPDATE {s}.drive_files SET read_at = now() - interval '8 days' WHERE ext_id = :f",
        "UPDATE {s}.passes SET complete_at = now() + interval '1 hour' WHERE unit = :u",
        "UPDATE {s}.drive_files SET read_at = now() + interval '1 hour' WHERE ext_id = :f",
    ],
    ids=[
        "stale_pass",
        "missing_pass",
        "access_lost",
        "folder_gone",
        "sharing_read_long_ago",
        "pass_dated_ahead",
        "sharing_dated_ahead",
    ],
)
async def test_a_room_shows_a_file_only_on_fresh_folder_facts(
    copy: Copy, person: Person, broken: str
) -> None:
    """A room shows a shared file only while its folder's copy is fresh by the rule every
    source's copy is (a whole listing within three hours, access not lost, the folder not
    gone) and the file's sharing was read within the copy's re-read interval for its age
    plus that three hours. A fact dated ahead of the clock counts as no fact.
    Otherwise neither a search nor opening the part shows it, and Drive is not asked. The
    person's own place rests on the live check alone."""
    await _copied(copy)
    room = _room(copy, GENERAL)
    (part,) = (await _found(copy, room, Drive())).drive
    week_old = "UPDATE {s}.drive_files SET read_at = now() - interval '6 days' WHERE ext_id = :f"
    await copy.write(_sql(week_old, f=SHARED), lock="drive")
    assert _files(await _found(copy, room, Drive())) == [SHARED], "a file last changed months ago"

    await copy.write(_sql(broken, u=f"drive:{ROOT}", f=SHARED), lock="drive")
    drive = Drive()
    assert _files(await _found(copy, room, drive)) == []
    assert (await history_search.open_window(_ask(copy, room, drive), part.window)).drive == ()
    assert drive.calls == []
    assert SHARED in _files(await _found(copy, _dm(copy), Drive()))


async def test_the_status_lists_the_drive_folders_opened_here(copy: Copy, person: Person) -> None:
    """Each folder a Space opens here, by its copy's state: shown when its last whole listing
    is fresh, stale after three hours, `sign_in` when the reader needs connecting again;
    none where no Space opens a folder."""

    async def status(place: CallPlace) -> dict[str, history_search.RoomCopy]:
        rows = await history_search.copy_status(copy.ask(place))
        return {r.room: r for r in rows if r.drive}

    assert (await status(_dm(copy)))[f"drive:{ROOT}"].state == "not_copied"
    await _copied(copy)
    assert (await status(_room(copy, GENERAL)))[f"drive:{ROOT}"].state == "shown"
    assert await status(_room(copy, SMALL)) == {}
    await copy.write(_listed(ROOT, started="now() - interval '4 hours'"), lock="drive")
    await copy.write(
        _sql(
            "UPDATE {s}.passes SET complete_at = now() - interval '4 hours' WHERE unit = :u",
            u=f"drive:{ROOT}",
        ),  # fmt: skip
        lock="drive",
    )
    assert (await status(_dm(copy)))[f"drive:{ROOT}"].state == "stale"
    await copy.write(
        _sql("UPDATE {s}.passes SET note = 'sign_in' WHERE unit = :u", u=f"drive:{ROOT}"),
        lock="drive",
    )
    assert (await status(_dm(copy)))[f"drive:{ROOT}"].state == "sign_in"


async def test_the_drive_reads_migration_undoes_and_redoes_cleanly(
    db_session: AsyncSession,
) -> None:
    if await _one(db_session, "SELECT to_regproc('history.drive_pick') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    await connection.run_sync(_run(MIGRATIONS[8].downgrade))
    assert await _one(db_session, "SELECT to_regproc('history.drive_pick')") is None
    assert await _one(db_session, "SELECT to_regproc('history._drive_may')") is None
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 5
    await connection.run_sync(_run(MIGRATIONS[8].upgrade))
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers
