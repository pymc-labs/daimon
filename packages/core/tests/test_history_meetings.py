"""Copied meetings in the history store's one search, release and status.

A meeting is found, opened and counted only where a Space opens its recorder collection
(`Audience.shares`), only while that collection's copy is fresh, and only as its rebuilt
text now. The place decision is real but for its shares, which these tests set per place:
how Spaces decide them is `test_spaces`'s. The copy is written by the store's own write
functions, as the worker does (`test_meetings_store` runs the worker's pass on it).
"""

from __future__ import annotations

# pyright: reportPrivateUsage=false
import uuid
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from typing import Any

import pytest
from daimon.core import history_search, place_audience
from daimon.core.call_place import CallPlace
from daimon.core.history_search import Filters, Found
from daimon.core.place_audience import PlaceDecision
from daimon.core.spaces import Share
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from . import test_history_search as chat
from .stores.test_discord_raw_facts import GENERAL, SMALL
from .test_history_search import MIGRATIONS, Copy, _axis, _dm, _room
from .test_history_store import _one, _run

copy = chat.copy  # the copied chat corpus, as the chat search's tests use it
TEAM, OTHER = "col-team", "col-other"
OPENS: dict[tuple[str | None, str | None], tuple[str, ...]] = {
    ("channel", GENERAL): (TEAM,),
    ("channel", SMALL): (),
    ("dm", None): (TEAM, OTHER),
}
"""The collections a Space opens at each place: the team room its own, the person's DM
both of their Spaces', the narrow room none."""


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


def _meeting(
    meeting: str,
    collection: str,
    lines: Sequence[tuple[str, str]],
    *,
    title: str = "Planning",
    people: Sequence[tuple[str, str]] = (),
    at: datetime | None = None,
) -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(
            text(
                f"SELECT {schema}.put_meeting(:t, :id, :c, :title, coalesce(:at, now()),"
                " CAST(:keys AS text[]), CAST(:names AS text[]), CAST(:speakers AS text[]),"
                f" CAST(:lines AS text[]), CAST(:parts AS integer[]), {schema}.next_stamp())"
            ),
            {
                "t": tenant,
                "id": meeting,
                "c": collection,
                "title": title,
                "at": at,
                "keys": [k for k, _ in people],
                "names": [n for _, n in people],
                "speakers": [s for s, _ in lines],
                "lines": [line for _, line in lines],
                "parts": [i // 2 for i in range(len(lines))],
            },
        )

    return step


async def _rebuilt(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
    """Build every changed meeting part from its lines, as the worker does after a pass."""
    parts = await conn.execute(
        text(f"SELECT id FROM {schema}.dirty_parts(:t, 'meetings', 100)"), {"t": tenant}
    )
    for (part,) in parts.all():
        need, body, keys = (
            await conn.execute(
                text(f"SELECT need, body, mentions FROM {schema}.part_inputs(:t, 'meetings', :p)"),
                {"t": tenant, "p": part},
            )
        ).one()
        await conn.execute(
            text(
                f"SELECT {schema}.put_part(:t, 'meetings', :p, :body, NULL, :v,"
                " CAST(:keys AS text[]))"
            ),
            {"t": tenant, "p": part, "body": body, "v": need, "keys": list(keys)},
        )


def _complete(collection: str, started: str = "now()") -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(
            text(
                f"SELECT {schema}.put_listed(:t, :u, '{{}}'),"
                f" {schema}.end_pass(:t, 'meetings', :u, {schema}.next_stamp(), true,"
                f" {started}, NULL),"
                f" {schema}.put_collections(:t, ARRAY[:team, :other], ARRAY['Team', 'Other'])"
            ),
            {"t": tenant, "u": f"meetings:{collection}", "team": TEAM, "other": OTHER},
        )

    return step


def _sql(sql: str, **params: Any) -> Any:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(text(sql.format(s=schema)), {"t": tenant, **params})

    return step


BUDGET = (("Ana", "the budget for the offsite is approved"), ("Ben", "and the venue is booked"))


async def _copied(copy: Copy) -> None:
    await copy.write(
        _meeting("m-team", TEAM, BUDGET),
        _meeting("m-other", OTHER, (("Ben", "the budget for hiring waits"),)),
        _rebuilt,
        _complete(TEAM),
        _complete(OTHER),
        lock="meetings",
    )


async def _found(copy: Copy, place: CallPlace, query: str = "budget", **filters: Any) -> Found:
    return await history_search.search(copy.ask(place), query, Filters(**filters), limit=10)


def _meetings(found: Found) -> list[str]:
    return sorted(part.meeting for part in found.meetings)


async def test_a_meeting_shows_only_where_a_space_opens_its_collection(copy: Copy) -> None:
    """The team room finds its collection's meeting, the DM both, the narrow room none; a
    search for a room or a person finds chat only. What is released is the rebuilt text,
    and the receipt counts the part."""
    await _copied(copy)
    team = await _found(copy, _room(copy, GENERAL))
    assert _meetings(team) == ["m-team"]
    (part,) = team.meetings
    assert part.text == "Ana: the budget for the offsite is approved\nBen: and the venue is booked"
    assert (part.title, part.collection, part.matched) == ("Planning", TEAM, True)
    assert _meetings(await _found(copy, _dm(copy))) == ["m-other", "m-team"]
    assert _meetings(await _found(copy, _room(copy, SMALL))) == []
    assert _meetings(await _found(copy, _dm(copy), room=(GENERAL,))) == []
    async with copy.engine.connect() as conn:
        await conn.execute(text("SELECT set_config('daimon.tenant_id', :t, false)"), {"t": str(copy.tenant)})  # fmt: skip
        counted = await conn.scalar(
            text(
                f"SELECT count(*) FROM {copy.schema}.receipt_items r JOIN {copy.schema}.parts p"
                " ON p.id = r.part_id WHERE p.origin = 'meetings'"
            )
        )
    assert counted == 3, "each released meeting part is on its receipt"


async def test_a_guest_only_person_finds_no_meeting_in_their_dm(
    copy: Copy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A person who is only a guest gets no Space's shares on any path, a DM included
    (`test_spaces.test_guests_keep_a_room_open_but_a_guest_alone_never_uses_a_space`), and a
    DM with no share opens no collection: a private place has no meetings of its own."""
    monkeypatch.setitem(OPENS, ("dm", None), ())
    await _copied(copy)
    assert _meetings(await _found(copy, _dm(copy))) == []


async def test_a_collection_shows_only_while_its_copy_is_complete_and_fresh(copy: Copy) -> None:
    """Before its first whole listing ends a collection's meetings show nothing, and the
    status says it is being copied; once complete it is searchable, by its name; a copy
    older than the meetings source's bound (3 h 30 min) shows nothing and is stale; a
    refused recorder sign-in shows as needing to be connected again."""
    await copy.write(
        _meeting("m-team", TEAM, BUDGET), _rebuilt, lock="meetings"
    )  # fmt: skip
    place = _room(copy, GENERAL)
    assert _meetings(await _found(copy, place)) == []
    status = {r.room: r for r in await history_search.copy_status(copy.ask(place))}
    assert status[f"meetings:{TEAM}"].state == "not_copied" and status[f"meetings:{TEAM}"].meetings
    assert f"meetings:{OTHER}" not in status, "only what a Space opens here is listed"

    await copy.write(_complete(TEAM), lock="meetings")
    status = {r.room: r for r in await history_search.copy_status(copy.ask(place))}
    assert (status[f"meetings:{TEAM}"].state, status[f"meetings:{TEAM}"].name) == ("shown", "Team")
    assert _meetings(await _found(copy, place)) == ["m-team"]

    await copy.write(_complete(TEAM, "now() - interval '4 hours'"), lock="meetings")
    await copy.write(
        _sql("UPDATE {s}.passes SET complete_at = now() - interval '4 hours' WHERE unit = :u",
             u=f"meetings:{TEAM}"),
    )  # fmt: skip
    assert _meetings(await _found(copy, place)) == []
    status = {r.room: r for r in await history_search.copy_status(copy.ask(place))}
    assert status[f"meetings:{TEAM}"].state == "stale"

    await copy.write(
        _sql("UPDATE {s}.passes SET note = 'sign_in' WHERE unit = :u", u=f"meetings:{TEAM}"),
    )
    status = {r.room: r for r in await history_search.copy_status(copy.ask(place))}
    assert status[f"meetings:{TEAM}"].state == "sign_in", "the recorder needs connecting again"


async def test_an_edit_hides_the_old_text_until_rebuilt_and_a_removal_is_at_once(
    copy: Copy,
) -> None:
    """A changed meeting is hidden from the moment it is stored until its parts are
    rebuilt, so its old text is never found; then only its new text is. A meeting moved to
    a collection not opened here, dropped, or left out of a whole listing goes at once."""
    await _copied(copy)
    place = _room(copy, GENERAL)
    edited = (("Ana", "the offsite moved to spring"),)
    await copy.write(_meeting("m-team", TEAM, edited), lock="meetings")
    assert _meetings(await _found(copy, place)) == []
    assert _meetings(await _found(copy, place, "spring")) == [], "not yet rebuilt"
    await copy.write(_rebuilt, lock="meetings")
    assert _meetings(await _found(copy, place)) == []
    assert _meetings(await _found(copy, place, "spring")) == ["m-team"]

    await copy.write(_meeting("m-team", OTHER, edited), _rebuilt, lock="meetings")
    assert _meetings(await _found(copy, place, "spring")) == []
    assert _meetings(await _found(copy, _dm(copy), "spring")) == ["m-team"]

    await copy.write(_sql("SELECT {s}.drop_meeting(:t, 'm-team')"), lock="meetings")
    assert _meetings(await _found(copy, _dm(copy), "spring")) == []
    await copy.write(
        _sql("SELECT {s}.put_listed(:t, :u, ARRAY['elsewhere']), {s}.sweep_listed(:t, :u)",
             u=f"meetings:{OTHER}"),
        lock="meetings",
    )  # fmt: skip
    assert _meetings(await _found(copy, _dm(copy))) == []


async def test_a_meeting_part_opens_whole_only_where_its_collection_is_open(copy: Copy) -> None:
    await _copied(copy)
    (part,) = (await _found(copy, _room(copy, GENERAL))).meetings
    opened = await history_search.open_window(copy.ask(_room(copy, GENERAL)), part.window)
    assert [p.text for p in opened.meetings] == [part.text] and opened.more_after is None
    assert (await history_search.open_window(copy.ask(_room(copy, SMALL)), part.window)) == Found()


async def test_meaning_finds_a_meeting_part_and_an_edit_takes_its_vector(copy: Copy) -> None:
    """A meeting part gets its vector on the same path as a chat window, under the
    meetings source's meaning lock, and is then found by meaning alone. An edit empties
    its vector with its text."""
    await chat._needs_pgvector(copy)
    await _copied(copy)

    async def embed(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        rows = await conn.execute(
            text(f"SELECT id, version, body FROM {schema}.unembedded(:t, 'meetings', 10)"),
            {"t": tenant},
        )
        for part, version, body in rows.all():
            assert body.startswith("Planning\n"), "the title goes with the text"
            await conn.execute(
                text(f"SELECT {schema}.put_vector(:t, 'meetings', :p, :v, CAST(:e AS real[]))"),
                {"t": tenant, "p": part, "v": version, "e": _axis(7)},
            )

    await copy.write(embed, lock="meetings/meaning")

    async def meaning(_words: str) -> list[float]:
        return _axis(7)

    ask = replace(copy.ask(_room(copy, GENERAL)), meaning=meaning)
    found = await history_search.search(ask, "a celebration", Filters(), limit=10)
    assert _meetings(found) == ["m-team"]
    await copy.write(_meeting("m-team", TEAM, (("Ana", "new words"),)), lock="meetings")
    vectors = await copy.engine.connect()
    try:
        await vectors.execute(text("SELECT set_config('daimon.tenant_id', :t, false)"), {"t": str(copy.tenant)})  # fmt: skip
        left = await vectors.scalar(
            text(f"SELECT count(embedding) FROM {copy.schema}.parts WHERE origin = 'meetings'"
                 " AND unit = :u"), {"u": f"meetings:{TEAM}"},
        )  # fmt: skip
    finally:
        await vectors.close()
    assert left == 0


async def test_the_first_search_release_and_status_still_answer_chat_alone(copy: Copy) -> None:
    """The release before this one calls the first signatures: they answer as the new ones
    with no collection, so chat is as it was and no meeting comes through them."""
    await _copied(copy)
    async with copy.engine.begin() as conn:
        await conn.execute(text("SELECT set_config('daimon.tenant_id', :t, true)"), {"t": str(copy.tenant)})  # fmt: skip
        rooms = [f"discord:{_room_key()}"]
        old = await conn.execute(
            text(
                f"SELECT part_id FROM {copy.schema}.search(CAST(:t AS uuid),"
                " CAST(:rooms AS text[]), '{}', 'budget launch', NULL::real[], NULL, NULL,"
                " NULL, NULL, 10)"
            ),
            {"t": copy.tenant, "rooms": rooms},
        )
        new = await conn.execute(
            text(
                f"SELECT part_id FROM {copy.schema}.search(CAST(:t AS uuid),"
                " CAST(:rooms AS text[]), '{}', 'budget launch', NULL::real[], NULL, NULL,"
                " NULL, NULL, 10, NULL::text[])"
            ),
            {"t": copy.tenant, "rooms": rooms},
        )
        assert [r[0] for r in old] == [r[0] for r in new] and new.rowcount != 0
        status = await conn.execute(
            text(f"SELECT unit FROM {copy.schema}.status(CAST(:t AS uuid), CAST(:u AS text[]))"),
            {"t": copy.tenant, "u": [f"meetings:{TEAM}"]},
        )
        assert [r[0] for r in status] == [f"meetings:{TEAM}"]


def _room_key() -> str:
    from .stores.test_discord_raw_facts import GUILD

    return f"{GUILD}:{GENERAL}"


async def test_the_meetings_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    if await _one(db_session, "SELECT to_regclass('history.meeting_lines') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    first = "SELECT prosrc LIKE '%WITH ranks%' FROM pg_proc WHERE oid = CAST('history.search(uuid,text[],text[],text,real[],text,text,timestamptz,timestamptz,integer)' AS regprocedure)"  # fmt: skip
    assert await _one(db_session, first) is False, "the first search calls the new one"
    await connection.run_sync(_run(MIGRATIONS[6].downgrade))
    await connection.run_sync(_run(MIGRATIONS[5].downgrade))
    assert await _one(db_session, "SELECT to_regclass('history.meeting_lines')") is None
    assert await _one(db_session, first) is True, "the first search body is back"
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 18
    await connection.run_sync(_run(MIGRATIONS[5].upgrade))
    await connection.run_sync(_run(MIGRATIONS[6].upgrade))
    assert await _one(db_session, first) is False
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers
