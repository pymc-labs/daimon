"""Searching and opening the copied chat (`daimon.core.history_search`), through the real
place decision and the history store's real read functions.

Each case builds the store in a schema of its own beside committed Discord facts, because
the place decision opens transactions of its own. The facts are the raw facts test's small
server: `general` everyone on the team reads, `small` only one member reads, and a public
thread under `small`.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core import history_search, place_audience
from daimon.core.call_place import CallPlace
from daimon.core.history_search import Asking, Busy, CheckFailed, Filters, Found, PlaceUnknown
from daimon.core.stores import audience_facts
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import PolicyBusyError, lock_policy_writes_exclusive
from daimon.core.stores.discord_raw_facts import ROLE, Channel, Overwrite
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.db import DatabasePreflight, build_test_engine, require_owned_sessionmaker
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import event, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from .stores.test_discord_raw_facts import CATEGORY, FACTS, GENERAL, GUILD, SMALL, TEAM, THREAD, VR
from .test_history_chat_upkeep import _upkeep
from .test_history_store import _all, _as, _one, _run

MIGRATIONS = [
    load_migration(name)
    for name in (
        "history_store",
        "history_chat_copy",
        "history_chat_upkeep",
        "history_search",
        "history_meaning_reads",
        "history_meetings",
        "history_company_posts",
        "history_drive_copy",
        "history_drive_read",
        "history_withheld",
        "history_personal_meetings",
        "history_personal_recordings",
    )
]
ANA, BEN = "730000000000000001", "730000000000000002"
"""Ana reads every room; Ben, on the team too, does not read `small`."""
KEY = f"discord:{GUILD}:"
WITHIN = timedelta(minutes=30)
Step = Callable[[AsyncConnection, str, uuid.UUID], Awaitable[None]]
Page = Sequence[tuple[str, datetime | None]]


@dataclass
class Copy:
    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    schema: str
    tenant: uuid.UUID

    def ask(
        self,
        place: CallPlace,
        *,
        check: history_search.DiscordCheck | None = None,
        checks: int = 5,
        tool: str = "search_history",
        budget: timedelta = timedelta(seconds=5),
    ) -> Asking:
        return Asking(
            self.sessions,
            self.engine.begin,
            place,
            tool,
            check,
            WITHIN,
            checks,
            self.schema,
            budget,
        )

    @asynccontextmanager
    async def held(self, *steps: Step) -> AsyncIterator[Callable[[], Awaitable[None]]]:
        """Run `steps` as the copy worker would, keeping its transaction open; yields what
        commits it."""
        async with self.engine.connect() as conn:
            done = await conn.begin()
            await conn.execute(text("SELECT set_config('daimon.history_sync_protocol', '1', true)"))
            await conn.execute(
                text(f"SELECT pg_advisory_xact_lock({self.schema}.lock_key(:t, 'discord'))"),
                {"t": self.tenant},
            )
            for step in steps:
                await step(conn, self.schema, self.tenant)

            async def commit() -> None:
                if done.is_active:
                    await done.commit()

            yield commit
            if done.is_active:
                await done.rollback()

    async def lose_small(self, *, back: bool = False) -> None:
        """Ana's own access to `small` goes (or comes back), as Discord reports it."""
        mine = () if not back else (Overwrite(raw_facts.MEMBER, ANA, VR, 0),)
        small = Channel(SMALL, 0, CATEGORY, "small", (Overwrite(ROLE, TEAM, 0, VR), *mine))
        async with self.sessions.begin() as s:
            await raw_facts.put_channels(s, tenant_id=self.tenant, channels=[small])

    async def write(self, *steps: Step, lock: str = "discord") -> None:
        """Run `steps` as the copy worker would: holding the source's lock (`lock`; its
        meaning lock is `discord/meaning`)."""
        async with self.engine.begin() as conn:
            await conn.execute(text("SELECT set_config('daimon.history_sync_protocol', '1', true)"))
            await conn.execute(
                text(f"SELECT pg_advisory_xact_lock({self.schema}.lock_key(:t, :lock))"),
                {"t": self.tenant, "lock": lock},
            )
            for step in steps:
                await step(conn, self.schema, self.tenant)

    async def one(self, sql: str, **params: Any) -> Any:
        async with self.engine.begin() as conn:
            await conn.execute(
                text("SELECT set_config('daimon.tenant_id', :t, true)"), {"t": str(self.tenant)}
            )
            return (await conn.execute(text(sql.format(s=self.schema)), params)).all()


def _part(room: str, n: int) -> uuid.UUID:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"{room}|{n}")


@dataclass(frozen=True)
class Said:
    id: str
    room: str
    text: str
    author: str = ANA
    window: int = 0
    edited: datetime | None = None
    deleted: bool = False

    @property
    def unit(self) -> str:
        return SMALL if self.room == THREAD else self.room


SENT = datetime.now(UTC) - timedelta(days=3)
CORPUS = (
    Said("100", GENERAL, "the launch plan is ready"),
    Said("101", GENERAL, "launch launch launch: the launch checklist", BEN),
    Said("110", GENERAL, "the lunch menu for friday", BEN, window=1),
    Said("120", GENERAL, "a launch party maybe", BEN, window=2),
    Said("200", SMALL, "the secret launch budget"),
    Said("300", THREAD, "launch thread notes"),
)


def _put(said: Said) -> Step:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        thread = KEY + said.room if said.room == THREAD else None
        await conn.execute(
            text(
                f"SELECT {schema}.put_message(:t, :id, :unit, :room, :thread, :sent, :author,"
                " false, CAST(:none AS text[]), :text, :edited, :deleted,"
                f" {schema}.next_stamp(), :part, 'a room', CAST(:none AS text[]),"
                " CAST(:kind AS smallint))"
            ),
            {
                "t": tenant,
                "id": said.id,
                "unit": KEY + said.unit,
                "room": KEY + said.room,
                "thread": thread,
                "sent": SENT + timedelta(minutes=int(said.id)),
                "author": said.author,
                "none": [],
                "text": said.text,
                "edited": said.edited,
                "deleted": said.deleted,
                "part": _part(said.room, said.window),
                "kind": 11 if thread else None,
            },
        )

    return step


async def _rebuild(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
    """Build every window from its messages, as the worker does after a page."""
    parts = await conn.execute(
        text(f"SELECT id FROM {schema}.dirty_parts(:t, 'discord', 100)"), {"t": tenant}
    )
    for (part,) in parts.all():
        need, body, keys = (
            await conn.execute(
                text(f"SELECT need, body, mentions FROM {schema}.part_inputs(:t, 'discord', :p)"),
                {"t": tenant, "p": part},
            )
        ).one()
        await conn.execute(
            text(f"SELECT {schema}.put_part(:t, 'discord', :p, :b, NULL, :v, CAST(:k AS text[]))"),
            {"t": tenant, "p": part, "b": body, "v": need, "k": list(keys)},
        )


def _done(unit: str) -> Step:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(
            text(
                f"SELECT {schema}.end_pass(:t, 'discord', :u, {schema}.next_stamp(), true, now(),"
                " NULL)"
            ),
            {"t": tenant, "u": KEY + unit},
        )

    return step


def _read(room: str, at: datetime | None = None) -> Step:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(
            text(f"SELECT {schema}.put_read(:t, :room, '0', NULL, :at)"),
            {"t": tenant, "room": KEY + room, "at": at},
        )

    return step


def _sql(sql: str, **params: Any) -> Step:
    async def step(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        await conn.execute(text(sql.format(s=schema)), {"t": tenant, **params})

    return step


@pytest_asyncio.fixture
async def copy(db_committing_engine: AsyncEngine) -> AsyncIterator[Copy]:
    """The store with the corpus copied and read again just now, beside fresh facts."""
    tag = uuid.uuid4().hex[:10]
    schema = f"h_{tag}"
    absent = MIGRATIONS[0].Roles(*(f"h{tag}_{r}" for r in MIGRATIONS[0].Roles._fields))
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_committing_engine.begin() as conn:
        for migration in MIGRATIONS:
            await conn.run_sync(_run(lambda m=migration: m.install(schema, absent)))
    now = datetime.now(UTC)
    async with sessions.begin() as s:
        tenant = (await make_tenant(s, workspace_id=GUILD)).id
        generation = await audience_facts.publish_facts(
            s, tenant_id=tenant, rooms={}, now=now, fresh_until=now + timedelta(minutes=10)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=tenant, facts=FACTS, generation=generation, now=now
        )
    found = Copy(db_committing_engine, sessions, schema, tenant)
    await found.write(
        *(_put(said) for said in CORPUS),
        _rebuild,
        _done(GENERAL),
        _done(SMALL),
        *(_read(room) for room in (GENERAL, SMALL, THREAD)),
    )
    try:
        yield found
    finally:
        async with sessions.begin() as s:
            await delete_tenant(s, tenant_id=tenant)
        async with db_committing_engine.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA {schema} CASCADE"))


def _room(copy: Copy, room: str, asker: str = ANA) -> CallPlace:
    return CallPlace(copy.tenant, "turn", "discord", "channel", None, asker, room)


def _dm(copy: Copy, asker: str = ANA) -> CallPlace:
    return CallPlace(copy.tenant, "turn", "discord", "dm", None, asker, None)


def _ids(found: Found) -> list[list[str]]:
    return [[m.id for m in window] for window in found.windows]


async def _search(
    copy: Copy, place: CallPlace, query: str = "launch", filters: Filters | None = None, **kw: Any
) -> Found:
    return await history_search.search(copy.ask(place, **kw), query, filters or Filters(), limit=10)


async def test_each_place_shows_only_the_rooms_it_may_and_says_when_it_held_some_back(
    copy: Copy,
) -> None:
    """A DM shows what its person reads: the narrow room and the public thread under it.
    The team room shows neither, says something was held back, and counts nothing of it.
    The narrow room, which only its one member reads, shows what that member reads. A web
    chat of a person with no Discord account here shows no chat, and an unknown place
    reads nothing."""
    mine = await _search(copy, _dm(copy))
    assert sorted(i for w in _ids(mine) for i in w) == ["100", "101", "120", "200", "300"]
    assert not mine.held_back, "nothing is held back in the person's own place"

    team = await _search(copy, _room(copy, GENERAL))
    assert sorted(i for w in _ids(team) for i in w) == ["100", "101", "120"]
    assert team.held_back

    small = await _search(copy, _room(copy, SMALL))
    assert _ids(small) == _ids(mine) and not small.held_back

    with pytest.raises(PlaceUnknown):
        await _search(copy, CallPlace.unknown(copy.tenant, "discord"))
    nobody = CallPlace(copy.tenant, "turn", "web", "web", uuid.uuid4(), None, None)
    assert (await _search(copy, nobody)).windows == ()


async def test_held_back_is_said_only_when_the_person_could_see_a_match_privately(
    copy: Copy,
) -> None:
    assert not (await _search(copy, _room(copy, GENERAL), "lunch")).held_back
    assert not (await _search(copy, _room(copy, GENERAL, BEN))).held_back, "Ben can't read it"


async def test_words_rank_the_windows_best_first_and_filters_narrow_them(copy: Copy) -> None:
    """The window saying the words most ranks first; a word in no window finds nothing. A
    room, a person and dates only narrow what the place may show."""
    ranked = await _search(copy, _room(copy, GENERAL))
    assert _ids(ranked) == [["100", "101"], ["120"]]
    assert [m.matched for m in ranked.windows[0]] == [True, True]
    assert (await _search(copy, _room(copy, GENERAL), "unrelated words")).windows == ()
    assert _ids(await _search(copy, _room(copy, GENERAL), "lunch menu")) == [["110"]]

    by_room = await _search(copy, _dm(copy), filters=Filters(room=(SMALL,)))
    assert sorted(i for w in _ids(by_room) for i in w) == ["200", "300"]
    hidden_room = await _search(copy, _room(copy, GENERAL), filters=Filters(room=(SMALL,)))
    assert (hidden_room.windows, hidden_room.held_back) == ((), True)
    by_ben = await _search(copy, _room(copy, GENERAL), filters=Filters(author=BEN))
    assert _ids(by_ben) == [["100", "101"], ["120"]]
    later = SENT + timedelta(minutes=115)
    assert _ids(await _search(copy, _dm(copy), filters=Filters(since=later, room=(GENERAL,)))) == [
        ["120"]
    ]


async def test_a_room_lost_after_its_copy_shows_nothing_and_counts_nothing(copy: Copy) -> None:
    for why in ("no_access", "gone"):
        await copy.write(_sql(f"SELECT {{s}}.mark_unit(:t, 'discord', :u, '{why}')", u=KEY + SMALL))
        found = await _search(copy, _room(copy, GENERAL))
        assert (found.held_back, found.waiting) == (False, False), why
        for place in (_dm(copy), _room(copy, SMALL)):
            found = await _search(copy, place)
            assert {m.unit for w in found.windows for m in w} == {KEY + GENERAL}, why
            assert not found.waiting, why
        opened = await history_search.open_window(copy.ask(_dm(copy)), _part(SMALL, 0))
        assert opened.windows == (), why
        await copy.write(_sql("SELECT {s}.clear_marks(:t, 'discord', :u)", u=KEY + SMALL))


async def test_a_copy_past_its_bound_is_left_out_and_said_to_be_brought_up_to_date(
    copy: Copy,
) -> None:
    await copy.write(
        _sql(
            "UPDATE {s}.passes SET complete_at = now() - interval '3 hours'"
            " WHERE tenant_id = :t AND unit = :u",
            u=KEY + GENERAL,
        )
    )
    found = await _search(copy, _room(copy, GENERAL))
    assert (found.windows, found.waiting) == ((), True)


async def test_a_deleted_message_and_an_erased_author_never_appear(copy: Copy) -> None:
    await copy.write(
        _put(replace(CORPUS[0], deleted=True)),
        _sql("SELECT {s}.erase_person(:t, ARRAY['discord::' || :ben], NULL)", ben=BEN),
        _rebuild,
    )
    found = await _search(copy, _dm(copy))
    shown = [m for w in found.windows for m in w]
    assert sorted(m.id for m in shown) == ["200", "300"]
    assert all(m.author != BEN for m in shown)


async def test_a_message_not_read_again_lately_shows_only_once_discord_confirms_it(
    copy: Copy,
) -> None:
    """Read again within the bound: shown without asking. Older: shown only if Discord
    returns it with the same edit time; left out if it is gone, edited since, or Discord
    can't be read; and the call's reads are capped, oldest first per room."""
    await copy.write(
        _sql("DELETE FROM {s}.seen WHERE tenant_id = :t AND room = :r", r=KEY + GENERAL),
        _read(GENERAL, datetime.now(UTC) - timedelta(hours=2)),
    )
    asked: list[tuple[str, str]] = []

    def discord(answer: Mapping[str, Page]) -> Any:
        async def check(channel: str, after: str) -> Page | CheckFailed:
            asked.append((channel, after))
            return answer.get(channel, "failed")

        return check

    everything = {GENERAL: [("100", None), ("101", None), ("120", None)]}
    found = await _search(copy, _room(copy, GENERAL), check=discord(everything))
    assert _ids(found) == [["100", "101"], ["120"]] and not found.unconfirmed
    assert asked == [(GENERAL, "99")], "one read covers the room's older messages"

    gone_and_edited = {GENERAL: [("101", datetime(2026, 1, 1, tzinfo=UTC))]}
    found = await _search(copy, _room(copy, GENERAL), check=discord(gone_and_edited))
    assert (found.windows, found.unconfirmed) == ((), True)
    for check, checks in ((discord({}), 5), (None, 5), (discord(everything), 0)):
        found = await _search(copy, _room(copy, GENERAL), check=check, checks=checks)
        assert (found.windows, found.unconfirmed) == ((), True)
    fresh = await _search(copy, _dm(copy), check=discord({}), filters=Filters(room=(SMALL,)))
    assert len(fresh.windows) == 2 and not fresh.unconfirmed, "read again lately: no check"


async def test_a_full_page_from_discord_confirms_up_to_its_last_id_then_reads_on(
    copy: Copy,
) -> None:
    await copy.write(_sql("DELETE FROM {s}.seen WHERE tenant_id = :t"))
    pages = {"99": [(str(i), None) for i in range(1, 100)] + [("100", None)]}
    asked: list[str] = []

    async def check(channel: str, after: str) -> Sequence[tuple[str, datetime | None]]:
        asked.append(after)
        return pages.get(after, [("101", None), ("120", None)])

    found = await _search(copy, _room(copy, GENERAL), check=check)
    assert _ids(found) == [["100", "101"], ["120"]]
    assert asked == ["99", "100"]


def _stale(room: str, after: str | None = None) -> tuple[Step, ...]:
    """`room` was not read again lately, or only its ids after `after` were."""
    gone = _sql("DELETE FROM {s}.seen WHERE tenant_id = :t AND room = :r", r=KEY + room)
    if after is None:
        return (gone,)
    return gone, _sql("SELECT {s}.put_read(:t, :r, :a, NULL, NULL)", r=KEY + room, a=after)


async def test_a_room_discord_refuses_shows_nothing_however_recently_it_was_read(
    copy: Copy,
) -> None:
    """In `general` the oldest messages need a check and the newest was read again just now.
    Discord confirms the first page, then refuses the room: nothing of it shows, neither
    what was read lately nor what was confirmed, and the answer says a room was left out."""
    await copy.write(*_stale(GENERAL, after="110"))
    asked: list[str] = []

    async def check(channel: str, after: str) -> Page | CheckFailed:
        asked.append(after)
        if after == "99":
            return [(str(i), None) for i in range(1, 100)] + [("100", None)]
        return "denied"

    found = await _search(copy, _dm(copy), check=check)
    assert asked == ["99", "100"]
    assert sorted(m.id for w in found.windows for m in w) == ["200", "300"]
    assert found.lost and not found.unconfirmed


async def test_a_rate_limit_or_the_time_budget_ends_the_checks_and_leaves_the_rest_out(
    copy: Copy,
) -> None:
    await copy.write(*_stale(GENERAL), *_stale(SMALL), *_stale(THREAD))
    asked: list[str] = []

    async def limited(channel: str, after: str) -> Page | CheckFailed:
        asked.append(channel)
        return "limited"

    found = await _search(copy, _dm(copy), check=limited)
    assert len(asked) == 1, "no read after Discord asks to wait"
    assert (found.windows, found.unconfirmed, found.lost) == ((), True, False)

    async def slow(channel: str, after: str) -> Page | CheckFailed:
        if channel == SMALL:
            await asyncio.Event().wait()  # never answers: the budget ends it
        return [("100", None), ("101", None), ("120", None)]

    found = await _search(copy, _dm(copy), check=slow, budget=timedelta(milliseconds=20))
    assert sorted(m.id for w in found.windows for m in w) == ["100", "101", "120"]
    assert found.unconfirmed


async def test_access_lost_during_the_checks_with_discord_narrows_the_release(
    copy: Copy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ana loses `small` while Discord is asked about `general`: the release is decided
    after the checks, so `small` and its thread do not show, though both were read lately.
    The guard at the release's end is off here, so this decision alone narrows it."""

    def same(_: object) -> tuple[object, ...]:
        return ()

    monkeypatch.setattr(history_search, "_basis", same)
    await copy.write(*_stale(GENERAL))

    async def check(channel: str, after: str) -> Page | CheckFailed:
        await copy.lose_small()
        return [("100", None), ("101", None), ("120", None)]

    found = await _search(copy, _dm(copy), check=check)
    assert sorted(m.id for w in found.windows for m in w) == ["100", "101", "120"]


async def test_a_decision_that_moves_during_the_release_undoes_it_and_decides_again(
    copy: Copy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Access changes between the decision a release used and its end: that release is
    undone, receipt and all, and runs again on the new decision. A decision that keeps
    moving shows nothing."""
    real = place_audience.place_decision
    calls: list[int] = []
    moves = {2}

    async def deciding(*args: Any, **kwargs: Any) -> Any:
        calls.append(len(calls) + 1)
        if len(calls) in moves:  # Ana's access to `small` changes just before this one
            await copy.lose_small(back=len(calls) % 2 == 1)
        return await real(*args, **kwargs)

    monkeypatch.setattr(history_search, "place_decision", deciding)
    found = await _search(copy, _dm(copy))
    assert sorted(m.id for w in found.windows for m in w) == ["100", "101", "120"]
    assert len(calls) == 3, "searched, then released twice"
    receipts = await copy.one("SELECT count(*) FROM {s}.receipts")
    assert receipts == [(1,)], "the undone release left no receipt"

    calls.clear()
    moves.update(range(1, 10))
    with pytest.raises(PlaceUnknown):
        await _search(copy, _dm(copy))
    assert await copy.one("SELECT count(*) FROM {s}.receipts") == [(1,)]


def _mark(room: str) -> Step:
    return _sql("SELECT {s}.mark_unit(:t, 'discord', :u, 'no_access')", u=KEY + room)


async def test_the_last_decision_is_taken_under_the_policy_fence_just_before_the_commit(
    copy: Copy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The release's boundary is the commit of the reader transaction. The last decision is
    taken after `release` ran, while the access policy's write fence is held shared: a
    policy write tried then is refused. After that decision nothing runs on any connection
    before the commit."""
    real = place_audience.place_decision
    fenced: list[bool] = []
    events: list[str] = []

    async def deciding(*args: Any, **kwargs: Any) -> Any:
        found = await real(*args, **kwargs)
        async with copy.sessions() as session:
            try:
                await lock_policy_writes_exclusive(session, tenant_id=copy.tenant)
                fenced.append(False)
            except PolicyBusyError:
                fenced.append(True)
            await session.rollback()
        events.append("decided")
        return found

    def ran(*_: Any) -> None:
        events.append("sql")

    def committed(*_: Any) -> None:
        events.append("commit")

    monkeypatch.setattr(history_search, "place_decision", deciding)
    event.listen(copy.engine.sync_engine, "before_cursor_execute", ran)
    event.listen(copy.engine.sync_engine, "commit", committed)
    try:
        found = await _search(copy, _dm(copy))
    finally:
        event.remove(copy.engine.sync_engine, "before_cursor_execute", ran)
        event.remove(copy.engine.sync_engine, "commit", committed)
    assert found.windows
    assert fenced == [False, True], "the search's decision is free; the last one is fenced"
    last = len(events) - 1 - events[::-1].index("decided")
    assert events[last + 1] == "commit", events[last:]


async def test_a_room_marked_while_a_release_holds_it_waits_for_the_release(
    copy: Copy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The release locks the rooms it shows: the copy worker's mark of `small`, tried while
    the release holds it, waits for the release's commit (here it gives up at once), and
    the release shows `small`, whose mark was not committed before it."""
    real = place_audience.place_decision
    tried: list[str] = []

    async def deciding(*args: Any, **kwargs: Any) -> Any:
        found = await real(*args, **kwargs)
        if not tried:
            tried.append("search")
        elif len(tried) == 1:
            with pytest.raises(DBAPIError) as waited:
                await copy.write(_sql("SET LOCAL lock_timeout = '10ms'"), _mark(SMALL))
            tried.append(getattr(waited.value.orig, "sqlstate", ""))
        return found

    monkeypatch.setattr(history_search, "place_decision", deciding)
    found = await _search(copy, _dm(copy))
    assert tried == ["search", "55P03"], "the mark had to wait for the release"
    assert {m.unit for w in found.windows for m in w} == {KEY + GENERAL, KEY + SMALL}
    await copy.write(_mark(SMALL))
    assert {m.unit for w in (await _search(copy, _dm(copy))).windows for m in w} == {KEY + GENERAL}


async def test_a_release_meeting_a_mark_under_way_tries_again_and_leaves_the_room_out(
    copy: Copy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The worker is marking `small` when the release comes: the release does not wait for
    its lock, tries again once the mark committed, and leaves `small` and its thread out.
    A writer that keeps the lock through every try leaves nothing shown (`Busy`)."""
    async with copy.held(_mark(SMALL)) as commit:
        paused: list[int] = []

        async def pause() -> None:
            paused.append(1)
            await commit()

        monkeypatch.setattr(history_search, "_pause", pause)
        found = await _search(copy, _dm(copy))
    assert paused == [1]
    assert {m.unit for w in found.windows for m in w} == {KEY + GENERAL}

    await copy.write(_sql("SELECT {s}.clear_marks(:t, 'discord', :u)", u=KEY + SMALL), _done(SMALL))
    async with copy.held(_mark(SMALL)):

        async def wait() -> None:
            return None

        monkeypatch.setattr(history_search, "_pause", wait)
        with pytest.raises(Busy):
            await _search(copy, _dm(copy))
    assert await copy.one("SELECT count(*) FROM {s}.receipts WHERE outcome = 'released'") == [(1,)]


BULK = tuple(Said(str(i), GENERAL, f"bulk note {i}", window=9) for i in range(1000, 1250))


async def test_a_long_stretch_opens_part_by_part_to_its_end_each_message_checked_once(
    copy: Copy,
) -> None:
    """250 older messages, one Discord read a call: each part ends where the checks
    stopped, the next starts there, and the parts reach the end with every message asked
    about once."""
    await copy.write(*(_put(said) for said in BULK), _rebuild, _done(GENERAL), *_stale(GENERAL))
    ids = [int(said.id) for said in BULK]
    asked: list[str] = []
    answered: list[str] = []

    async def check(channel: str, after: str) -> Page | CheckFailed:
        asked.append(after)
        page = [str(i) for i in ids if i > int(after)][:100]
        answered.extend(page)
        return [(i, None) for i in page]

    window, after, parts = _part(GENERAL, 9), None, list[list[str]]()
    for _ in range(5):
        found = await history_search.open_window(copy.ask(_dm(copy), check=check, checks=1), window, after=after)  # fmt: skip
        parts.append([m.id for w in found.windows for m in w])
        assert not found.unconfirmed
        after = found.more_after
        if after is None:
            break
    assert [len(part) for part in parts] == [100, 100, 50]
    assert [i for part in parts for i in part] == [said.id for said in BULK]
    assert asked == ["999", "1099", "1199"]
    assert sorted(answered) == sorted(said.id for said in BULK), "each asked about once"


async def test_a_release_rechecks_the_window_and_writes_a_receipt(copy: Copy) -> None:
    """Open checks the place again: a window another place may not show is not shown there.
    Each release writes a receipt naming the person, the place and the windows shown."""
    person = uuid.uuid4()
    place = replace(_room(copy, SMALL), person=person)
    window = _part(SMALL, 0)
    opened = await history_search.open_window(copy.ask(place, tool="get_history_item"), window)
    assert _ids(opened) == [["200"]]
    elsewhere = await history_search.open_window(copy.ask(_room(copy, GENERAL)), window)
    assert elsewhere.windows == ()
    receipts = await copy.one(
        "SELECT r.account_id, r.place, r.tool, r.outcome, array_agg(i.part_id)"
        " FROM {s}.receipts r LEFT JOIN {s}.receipt_items i ON i.receipt_id = r.id"
        " GROUP BY r.id ORDER BY r.created_at"
    )
    assert receipts == [
        (person, f"turn:discord:channel:{SMALL}", "get_history_item", "released", [window]),
        (None, f"turn:discord:channel:{GENERAL}", "search_history", "nothing", [None]),
    ]
    await copy.write(_sql("UPDATE {s}.parts SET hidden = true WHERE tenant_id = :t"))
    assert (await history_search.open_window(copy.ask(place), window)).windows == ()


async def test_the_read_functions_refuse_a_read_not_scoped_to_its_workspace(copy: Copy) -> None:
    async with copy.engine.begin() as conn:
        with pytest.raises(Exception, match="not scoped"):
            await conn.execute(
                text(
                    f"SELECT * FROM {copy.schema}.search(:t, ARRAY[:r], '{{}}', 'launch', NULL,"
                    " NULL, NULL, NULL, 10)"
                ),
                {"t": copy.tenant, "r": KEY + GENERAL},
            )


READS = {
    "search",
    "withheld",
    "waiting",
    "candidates",
    "release",
    "listing",
    "status",
    "drive_pick",
    "drive_withheld",
}
WRITES = {"put_read", "unembedded", "put_vector"}


async def test_the_reader_runs_only_the_reads_and_the_worker_records_its_reads(
    db_session: AsyncSession,
) -> None:
    """The `reader` login runs the reads and reads no table; the worker's login records the
    ranges it read and the windows' meaning vectors; neither runs the other's."""
    schema, names, _ = await _upkeep(db_session, roles=True)
    connection = await db_session.connection()
    for migration in MIGRATIONS[3:]:
        await connection.run_sync(_run(lambda m=migration: m.install(schema, names)))
    for login, allowed in (
        (names.reader, READS),
        (names.sync_writer, WRITES),
        (names.replayer, set[str]()),
    ):
        granted = {
            name
            for (name,) in await _all(
                db_session,
                "SELECT p.proname FROM pg_proc p WHERE p.pronamespace = CAST(:s AS regnamespace)"
                " AND has_function_privilege(:r, p.oid, 'EXECUTE')",
                s=schema,
                r=login,
            )
        }
        assert granted & (READS | WRITES) == allowed, login
    for table in ("messages", "parts", "passes", "seen", "receipts"):
        assert await _as(db_session, names.reader, f"SELECT count(*) FROM {schema}.{table}") == (
            "denied"
        ), table


async def test_the_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    if await _one(db_session, "SELECT to_regclass('history.seen') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    builds = "SELECT prosrc LIKE '%CREATE INDEX parts_near%' FROM pg_proc WHERE oid = CAST('history.settle(name,name,name,name)' AS regprocedure)"  # fmt: skip
    assert await _one(db_session, builds) is False, "the safe settle builds no index"
    await connection.run_sync(_run(MIGRATIONS[6].downgrade))
    await connection.run_sync(_run(MIGRATIONS[5].downgrade))
    await connection.run_sync(_run(MIGRATIONS[4].downgrade))
    assert await _one(db_session, builds) is True, "the first settle is back, last"
    await connection.run_sync(_run(MIGRATIONS[3].downgrade))
    assert await _one(db_session, "SELECT to_regclass('history.seen')") is None
    assert await _one(db_session, "SELECT to_regprocedure('history._scoped(uuid)')") is None
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 31
    await connection.run_sync(_run(MIGRATIONS[3].upgrade))
    await connection.run_sync(_run(MIGRATIONS[4].install))
    await connection.run_sync(_run(MIGRATIONS[5].install))
    await connection.run_sync(_run(MIGRATIONS[6].install))
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers


# --- search by meaning ---------------------------------------------------------------------


AXIS = {"lunch": 5, "secret": 5, "thread": 5, "launch plan": 1, "party": 2}
"""Which way each window's meaning points: the lunch window, the narrow room's window and
the thread's point the same way."""


def _axis(i: int) -> list[float]:
    return [1.0 if n == i else 0.0 for n in range(384)]


async def _embed(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
    """Give each built window its vector, as the worker does after a pass."""
    rows = await conn.execute(
        text(f"SELECT id, version, body FROM {schema}.unembedded(:t, 'discord', 100)"),
        {"t": tenant},
    )
    for part, version, body in rows.all():
        axis = next((i for word, i in AXIS.items() if word in body), 9)
        assert (
            await conn.execute(
                text(f"SELECT {schema}.put_vector(:t, 'discord', :p, :v, CAST(:e AS real[]))"),
                {"t": tenant, "p": part, "v": version, "e": _axis(axis)},
            )
        ).scalar_one()


async def _vectors(copy: Copy) -> dict[uuid.UUID, bool]:
    return dict(await copy.one("SELECT id, embedding IS NOT NULL FROM {s}.parts"))


async def _needs_pgvector(copy: Copy) -> None:
    """Skip a test of the meaning side on a server without pgvector, where search is by
    words only; the pgvector job (`DAIMON_TEST_PGVECTOR=1`) fails instead of skipping."""
    async with copy.engine.connect() as conn:
        vector = await conn.scalar(
            text("SELECT count(*) FROM pg_extension WHERE extname = 'vector'")
        )
    if os.environ.get("DAIMON_TEST_PGVECTOR") == "1":
        assert vector, "the pgvector job's server must have pgvector"
    if not vector:
        pytest.skip("no pgvector on this server")


async def test_meaning_finds_a_window_by_its_sense_and_only_where_words_may_show(
    copy: Copy,
) -> None:
    """A query sharing no word with a window finds it by meaning; the narrow room's window,
    pointing the same way, never shows in the team room, and the meaning side's finds are
    released as the word side's are. What goes out is the person's own words, and only
    when the place may read some room."""
    await _needs_pgvector(copy)
    await copy.write(_embed, lock="discord/meaning")
    sent: list[str] = []

    async def meaning(words: str) -> list[float]:
        sent.append(words)
        return _axis(5)

    def ask(place: CallPlace) -> Asking:
        return replace(copy.ask(place), meaning=meaning)

    team = await history_search.search(ask(_room(copy, GENERAL)), "something to eat", Filters(), limit=10)  # fmt: skip
    assert _ids(team)[0] == ["110"] and "200" not in str(_ids(team))
    assert sent == ["something to eat"]
    ranked = await copy.one(
        "SELECT part_id FROM {s}.search(:t, CAST(:rooms AS text[]), '{{}}', 'something to eat',"
        " CAST(:v AS real[]), NULL, NULL, NULL, NULL, 50) ORDER BY rank",
        t=copy.tenant,
        rooms=[KEY + GENERAL],
        v=_axis(5),
    )
    assert ranked[0] == (_part(GENERAL, 1),), "the store's own ranking, before any release"
    assert {_part(SMALL, 0), _part(THREAD, 0)}.isdisjoint(p for (p,) in ranked)
    words_only = await _search(copy, _room(copy, GENERAL), "something to eat")
    assert words_only.windows == (), "without a way to compute meaning, words alone"
    mine = await history_search.search(ask(_dm(copy)), "something to eat", Filters(), limit=10)
    assert {"110", "200", "300"} <= {i for w in _ids(mine) for i in w}
    both = await history_search.search(ask(_room(copy, GENERAL)), "launch", Filters(), limit=10)
    assert {w[0] for w in _ids(both)} == {"100", "110", "120"}, "words and meaning fused"
    nobody = CallPlace(copy.tenant, "turn", "web", "web", uuid.uuid4(), None, None)
    sent.clear()
    assert (await history_search.search(ask(nobody), "something", Filters(), limit=10)).windows == ()  # fmt: skip
    assert sent == [], "nothing is sent for a place that reads no room"


CHANGES: dict[str, tuple[Step, set[uuid.UUID]]] = {
    "deletion": (_put(replace(CORPUS[0], deleted=True)), {_part(GENERAL, 0)}),
    "edit": (
        _put(replace(CORPUS[2], text="the dinner menu", edited=SENT + timedelta(days=1))),
        {_part(GENERAL, 1)},
    ),
    "erasure": (
        _sql("SELECT {s}.erase_person(:t, ARRAY['discord::' || :ben], NULL)", ben=BEN),
        {_part(GENERAL, 0), _part(GENERAL, 1), _part(GENERAL, 2)},
    ),
}


async def test_without_its_index_meaning_ranks_by_an_exact_scan_under_the_same_rule(
    copy: Copy,
) -> None:
    """Until the index is built, the meaning side scans the windows the place may see: the
    same finds, and still nothing of a room the place may not read."""
    await _needs_pgvector(copy)
    await copy.write(_embed, lock="discord/meaning")
    async with copy.engine.begin() as conn:
        await conn.execute(text(f"DROP INDEX IF EXISTS {copy.schema}.parts_near"))

    async def meaning(_words: str) -> list[float]:
        return _axis(5)

    team = await history_search.search(
        replace(copy.ask(_room(copy, GENERAL)), meaning=meaning), "something to eat", Filters(),
        limit=10,
    )  # fmt: skip
    assert _ids(team)[0] == ["110"] and "200" not in str(_ids(team))
    mine = await history_search.search(
        replace(copy.ask(_dm(copy)), meaning=meaning), "something to eat", Filters(), limit=10
    )
    assert {"110", "200", "300"} <= {i for w in _ids(mine) for i in w}


@pytest.mark.parametrize("change", CHANGES)
async def test_a_deletion_an_edit_or_an_erasure_takes_its_window_s_vector_at_once(
    copy: Copy, change: str
) -> None:
    """Each alone, in its own transaction and before any rebuild: the windows it touches
    lose their text and vector together; the others keep theirs."""
    await copy.write(_embed, lock="discord/meaning")
    assert all((await _vectors(copy)).values())
    step, touched = CHANGES[change]
    await copy.write(step)
    rows = await copy.one("SELECT id, text, embedding IS NOT NULL, hidden FROM {s}.parts")
    for part, body, vector, hidden in rows:
        if part in touched:
            assert (body, vector, hidden) == ("", False, True), (change, part)
        else:
            assert body and vector and not hidden, (change, part)


async def test_a_rebuilt_window_waits_for_a_vector_of_its_new_text(copy: Copy) -> None:
    """A vector computed from the old text never lands on the rebuilt window, and what is
    sent next holds none of the deleted or erased text."""
    await copy.write(_embed, lock="discord/meaning")
    old = await copy.one("SELECT version FROM {s}.parts WHERE id = :p", p=_part(GENERAL, 0))
    await copy.write(
        _put(replace(CORPUS[0], deleted=True)),
        _sql("SELECT {s}.erase_person(:t, ARRAY['discord::' || :ben], NULL)", ben=BEN),
        _rebuild,
    )
    landed: list[bool] = []
    waiting: list[str] = []

    async def stale(conn: AsyncConnection, schema: str, tenant: uuid.UUID) -> None:
        landed.append(
            (
                await conn.execute(
                    text(f"SELECT {schema}.put_vector(:t, 'discord', :p, :v, CAST(:e AS real[]))"),
                    {"t": tenant, "p": _part(GENERAL, 0), "v": old[0][0], "e": _axis(1)},
                )
            ).scalar_one()
        )
        rows = await conn.execute(
            text(f"SELECT body FROM {schema}.unembedded(:t, 'discord', 100)"), {"t": tenant}
        )
        waiting.extend(rows.scalars())

    await copy.write(stale, lock="discord/meaning")
    assert landed == [False]
    assert "lunch" not in " ".join(waiting) and "launch launch" not in " ".join(waiting)
    assert not any("the launch plan" in body for body in waiting), "the deleted text is gone"


async def test_the_meaning_writes_need_the_meaning_lock_and_not_the_copy_lock(
    copy: Copy,
) -> None:
    with pytest.raises(DBAPIError, match="history lock of discord/meaning"):
        await copy.write(_embed)
    await copy.write(_embed, lock="discord/meaning")
    assert all((await _vectors(copy)).values())


# --- reading in order, and the copy's status --------------------------------------------


async def _reading(copy: Copy, place: CallPlace, *, limit: int = 10, after: str | None = None, **kw: Any) -> Found:  # fmt: skip
    return await history_search.read_messages(
        copy.ask(place, tool="read_history_messages"),
        history_search.Reading(**kw),
        limit=limit,
        after=after,
    )


def _listed(found: Found) -> list[str]:
    return [m.id for m in found.listed]


async def test_a_reading_lists_the_place_s_messages_in_order_part_by_part(copy: Copy) -> None:
    """Oldest first in parts that go on where the last ended, newest first, by person, by
    words and in one thread; only the messages listed are released, never the rest of
    their windows; a room only the person's own place reads shows nothing and says so."""
    team = _room(copy, GENERAL)
    first = await _reading(copy, team, limit=2)
    assert (_listed(first), first.more_after) == (["100", "101"], "101")
    rest = await _reading(copy, team, limit=2, after=first.more_after)
    assert (_listed(rest), rest.more_after) == (["110", "120"], None)
    assert _listed(await _reading(copy, team, newest_first=True)) == ["120", "110", "101", "100"]
    assert _listed(await _reading(copy, team, people=(BEN,))) == ["101", "110", "120"]
    assert _listed(await _reading(copy, team, words="lunch")) == ["110"]
    held = await _reading(copy, team, room=(SMALL,))
    assert (held.listed, held.held_back) == ((), True)
    assert _listed(await _reading(copy, _dm(copy), thread=THREAD)) == ["300"]
    assert _listed(await _reading(copy, _dm(copy), room=(SMALL,))) == ["200", "300"]


async def test_the_status_names_only_the_place_s_rooms_and_how_fresh_each_is(
    copy: Copy,
) -> None:
    team = {r.room: r for r in await history_search.copy_status(copy.ask(_room(copy, GENERAL)))}
    assert KEY + SMALL not in team
    assert team[KEY + GENERAL].state == "shown" and team[KEY + GENERAL].copied_at is not None
    assert team[KEY + GENERAL].since is not None
    await copy.write(_sql("SELECT {s}.mark_unit(:t, 'discord', :u, 'no_access')", u=KEY + SMALL))
    mine = {r.room: r for r in await history_search.copy_status(copy.ask(_dm(copy)))}
    assert (mine[KEY + GENERAL].state, mine[KEY + SMALL].state) == ("shown", "unreadable")
    with pytest.raises(PlaceUnknown):
        await history_search.copy_status(copy.ask(CallPlace.unknown(copy.tenant, "discord")))


def _migrating(step: Callable[[], Any]) -> Callable[[Any], Any]:
    """`step` in a transaction of the migration's own, as Alembic runs one."""

    def inner(sync: Any) -> Any:
        context = MigrationContext.configure(sync)
        with Operations.context(context), context.begin_transaction():
            return step()

    return inner


async def test_the_meaning_index_is_built_without_holding_writes_where_it_is_missing(
    copy: Copy,
) -> None:
    """Where pgvector came after the store filled, the upgrade builds the index concurrently;
    where it is built, it does nothing."""
    async with copy.engine.connect() as conn:
        vector = await conn.scalar(
            text("SELECT count(*) FROM pg_extension WHERE extname = 'vector'")
        )
        if not vector:
            pytest.skip("no pgvector on this server")
        await conn.execute(text(f"DROP INDEX {copy.schema}.parts_near"))
        await conn.commit()
        assert await conn.run_sync(_migrating(lambda: MIGRATIONS[4].build_index(copy.schema)))
        assert not await conn.run_sync(_migrating(lambda: MIGRATIONS[4].build_index(copy.schema)))
        valid = await conn.scalar(
            text("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:n)"),
            {"n": f"{copy.schema}.parts_near"},
        )
    assert valid is True


@pytest_asyncio.fixture
async def bare(db_preflight: DatabasePreflight) -> AsyncIterator[AsyncEngine]:
    """A database of its own, with only a workspaces table: one whose pgvector a test may
    drop and add without touching another test's index."""
    database = f"daimon_test_nc_vector_{os.getpid()}_{secrets.token_hex(4)}"
    admin = build_test_engine(db_preflight.url, db_preflight.schema)
    require_owned_sessionmaker(admin)
    async with admin.connect() as conn:
        conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
        await conn.execute(text(f'CREATE DATABASE "{database}"'))
    url = make_url(db_preflight.url).set(database=database).render_as_string(hide_password=False)
    engine = build_test_engine(url, "public")
    require_owned_sessionmaker(engine)
    try:
        async with engine.begin() as conn:
            offered = await conn.scalar(
                text("SELECT count(*) FROM pg_available_extensions WHERE name = 'vector'")
            )
            if not offered:
                pytest.skip("no pgvector on this server")
            await conn.execute(text("CREATE TABLE tenants (id uuid PRIMARY KEY)"))
        yield engine
    finally:
        await engine.dispose()
        try:
            async with admin.connect() as conn:
                conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
                await conn.execute(text(f'DROP DATABASE "{database}" WITH (FORCE)'))
        finally:
            await admin.dispose()


async def _store(engine: AsyncEngine, schema: str, roles: Any) -> None:
    """The store before this upgrade, on a server that offers pgvector."""
    async with engine.begin() as conn:
        for migration in MIGRATIONS[:4]:
            await conn.run_sync(_run(lambda m=migration: m.install(schema, roles)))


async def _fill_without_pgvector(engine: AsyncEngine, schema: str) -> None:
    """Copied windows in the store, as its writer puts them, and pgvector not added."""
    tenant = uuid.uuid4()
    async with engine.begin() as conn:
        await conn.execute(text("INSERT INTO tenants (id) VALUES (:t)"), {"t": tenant})
        await conn.execute(text("SELECT set_config('daimon.history_sync_protocol', '1', true)"))
        await conn.execute(
            text(f"SELECT pg_advisory_xact_lock({schema}.lock_key(:t, 'discord'))"), {"t": tenant}
        )
        for said in CORPUS:
            await _put(said)(conn, schema, tenant)
        await _rebuild(conn, schema, tenant)
        await conn.execute(text("DROP EXTENSION IF EXISTS vector CASCADE"))


def _statements(engine: AsyncEngine) -> list[str]:
    seen: list[str] = []

    def record(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
        seen.append(" ".join(statement.split()))

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    return seen


async def _index(conn: AsyncConnection, schema: str) -> bool | None:
    return await conn.scalar(
        text("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:n)"),
        {"n": f"{schema}.parts_near"},
    )


async def test_pgvector_added_by_the_upgrade_gets_its_index_built_concurrently(
    bare: AsyncEngine,
) -> None:
    """The server offers pgvector, the database has not added it, the store holds windows:
    the upgrade adds it first, then builds the index concurrently, and the store's own
    `settle` never builds it, now or later; it reports the statements instead."""
    await _store(bare, "history", MIGRATIONS[0].ROLES)
    await _fill_without_pgvector(bare, "history")
    seen = _statements(bare)
    async with bare.connect() as conn:
        await conn.run_sync(_migrating(lambda: MIGRATIONS[4].upgrade()))
        assert await _index(conn, "history") is True
        added = next(i for i, s in enumerate(seen) if s.startswith("DO $$") and "CREATE EXTENSION" in s)  # fmt: skip
        built = [
            i for i, s in enumerate(seen) if s.startswith("CREATE INDEX CONCURRENTLY parts_near")
        ]
        assert built and added < built[0], "added first, then built concurrently"
        await conn.execute(text("DROP INDEX history.parts_near"))
        missing = await conn.scalar(text("SELECT history.settle()"))
        await conn.commit()
        assert await _index(conn, "history") is None, "settle built nothing on rows"
        assert any("CREATE INDEX CONCURRENTLY parts_near ON history.parts" in m for m in missing)
        await conn.execute(text("TRUNCATE history.parts"))
        missing = await conn.scalar(text("SELECT history.settle()"))
        await conn.commit()
        assert await _index(conn, "history") is None, "nor on an empty table"
        assert any("CREATE INDEX CONCURRENTLY" in m for m in missing)


async def _upgrading(conn: AsyncConnection, **broken: str) -> None:
    """The upgrade as Alembic runs it; each step named in `broken` fails when reached."""
    migration = MIGRATIONS[4]
    real = {name: getattr(migration, name) for name in broken}
    if conn.in_transaction():
        await conn.commit()  # each run in a transaction of its own, as Alembic's

    def failing(name: str) -> Callable[..., Any]:
        def step(*args: Any, **kwargs: Any) -> Any:
            if broken[name] == "after":
                real[name](*args, **kwargs)
            raise RuntimeError(f"{name} failed")

        return step

    try:
        for name in broken:
            setattr(migration, name, failing(name))
        await conn.run_sync(_migrating(migration.upgrade))
    finally:
        for name, step in real.items():
            setattr(migration, name, step)
        if conn.in_transaction():
            await conn.rollback()


async def _settle_builds(conn: AsyncConnection) -> bool:
    """Whether the installed `settle` still builds the index itself (the first one does)."""
    source = await conn.scalar(
        text(
            "SELECT prosrc FROM pg_proc WHERE oid = CAST('history.settle(name,name,name,name)' AS regprocedure)"
        )  # fmt: skip
    )
    await conn.commit()
    return "CREATE INDEX parts_near" in source


async def test_an_upgrade_that_fails_at_any_step_is_run_again_to_its_end(
    bare: AsyncEngine,
) -> None:
    """A failure before the concurrent build rolls the whole step back; one after it leaves
    the safe `settle` and pgvector committed, and an index left invalid is reported, never
    built by `settle`. Running the upgrade again finishes it, and its downgrade puts the
    first `settle` back last."""
    await _store(bare, "history", MIGRATIONS[0].ROLES)
    await _fill_without_pgvector(bare, "history")
    async with bare.connect() as conn:
        await conn.commit()
        with pytest.raises(RuntimeError, match="add_extension failed"):
            await _upgrading(conn, add_extension="before")
        assert await _settle_builds(conn), "nothing of the failed transaction stayed"
        with pytest.raises(RuntimeError, match="install failed"):
            await _upgrading(conn, install="before")
        assert not await _settle_builds(conn), "the safe settle came before the build"
        assert await _index(conn, "history") is True
        await conn.execute(
            text(
                "UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'history.parts_near'::regclass"
            )  # fmt: skip
        )  # as a concurrent build that failed leaves it
        missing = await conn.scalar(text("SELECT history.settle()"))
        await conn.commit()
        assert await _index(conn, "history") is False
        assert any("DROP INDEX CONCURRENTLY IF EXISTS history.parts_near" in m for m in missing)
        await _upgrading(conn)
        assert await _index(conn, "history") is True, "dropped and built again"
        refuse = (
            "SELECT to_regprocedure('history.refuse_vector(uuid,text,uuid,bigint)') IS NOT NULL"
        )
        assert await conn.scalar(text(refuse))
        await conn.commit()
        await conn.run_sync(_migrating(MIGRATIONS[4].downgrade))
        assert await _settle_builds(conn), "the first settle is back"


async def test_settle_takes_no_lock_a_writer_waits_for(copy: Copy) -> None:
    """With the index missing and the table empty, `settle` and a window's write run side by
    side, in either order, on two connections: neither waits for the other (each gives up
    after half a second), and no index is built."""
    roles = [f"absent_{copy.schema}_{r}" for r in MIGRATIONS[0].Roles._fields]
    settle = text(f"SELECT {copy.schema}.settle(:a, :b, :c, :d)")
    names = dict(zip("abcd", roles, strict=True))
    said = Said("150", GENERAL, "written while settling", window=3)
    for writer_first in (False, True):
        async with copy.engine.begin() as conn:
            await conn.execute(text(f"DROP INDEX IF EXISTS {copy.schema}.parts_near"))
            await conn.execute(text(f"TRUNCATE {copy.schema}.parts"))
        async with copy.engine.connect() as writer, copy.engine.connect() as settler:
            for conn in (writer, settler):
                await conn.begin()
                await conn.execute(text("SET LOCAL lock_timeout = '500ms'"))
            write = _locked_write(writer, copy, replace(said, id=f"15{int(writer_first)}"))
            if writer_first:
                await write
                await settler.execute(settle, names)
            else:
                await settler.execute(settle, names)
                await write
            await writer.commit()
            await settler.commit()
        async with copy.engine.connect() as conn:
            assert await _index(conn, copy.schema) is None, writer_first


async def _locked_write(conn: AsyncConnection, copy: Copy, said: Said) -> None:
    await conn.execute(text("SELECT set_config('daimon.history_sync_protocol', '1', true)"))
    await conn.execute(
        text(f"SELECT pg_advisory_xact_lock({copy.schema}.lock_key(:t, 'discord'))"),
        {"t": copy.tenant},
    )
    await _put(said)(conn, copy.schema, copy.tenant)


async def test_a_restricted_migrating_login_never_builds_the_index_on_rows(
    bare: AsyncEngine,
) -> None:
    """As a managed database runs it: the migrating login may not add pgvector, so the
    upgrade goes on without it and builds nothing. Once an admin adds it, a later `settle()`
    by that login reports the concurrent build, and the upgrade's own build does it
    concurrently, as the owner of the table."""
    tag = uuid.uuid4().hex[:10]
    schema, roles = f"h_{tag}", MIGRATIONS[0].Roles(*(f"h{tag}_{r}" for r in MIGRATIONS[0].Roles._fields))  # fmt: skip
    migrator = f"h{tag}_migrator"
    async with bare.begin() as conn:
        database = await conn.scalar(text("SELECT current_database()"))
        for field in MIGRATIONS[0].Roles._fields:
            kind = "NOLOGIN" if field == "definer" else "LOGIN CONNECTION LIMIT 3"
            await conn.execute(text(f'CREATE ROLE "{getattr(roles, field)}" {kind} NOINHERIT'))
        for sql in (
            f'CREATE ROLE "{migrator}" LOGIN NOSUPERUSER CREATEROLE NOINHERIT',
            f'GRANT CREATE ON DATABASE "{database}" TO "{migrator}"',
            f'GRANT USAGE ON SCHEMA public TO "{migrator}"',
            f'GRANT REFERENCES ON public.tenants TO "{migrator}"',
            f'GRANT "{roles.definer}" TO "{migrator}" WITH SET TRUE, INHERIT FALSE, ADMIN FALSE',
        ):
            await conn.execute(text(sql))

    def as_migrator(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute(f'SET ROLE "{migrator}"')
        cursor.close()

    async def login(migrating: bool) -> None:
        """Every connection from here on is the migrator's, or (False) an admin's."""
        if migrating != event.contains(bare.sync_engine, "connect", as_migrator):
            (event.listen if migrating else event.remove)(bare.sync_engine, "connect", as_migrator)
        await bare.dispose()

    try:
        await login(True)
        await _store(bare, schema, roles)
        await login(False)
        await _fill_without_pgvector(bare, schema)
        await login(True)
        async with bare.connect() as conn:
            assert await conn.scalar(text("SELECT current_user")) == migrator
            await conn.commit()  # each step below in a transaction of its own, as Alembic's
            for step in (
                MIGRATIONS[4].add_extension,
                lambda: MIGRATIONS[4].build_index(schema),
                lambda: MIGRATIONS[4].install(schema, roles),
            ):
                await conn.run_sync(_migrating(step))
            assert await conn.scalar(text("SELECT count(*) FROM pg_extension WHERE extname = 'vector'")) == 0  # fmt: skip
            assert await _index(conn, schema) is None
            await conn.run_sync(_migrating(lambda: MIGRATIONS[4].uninstall(schema, roles)))
            await conn.run_sync(_migrating(lambda: MIGRATIONS[4].install(schema, roles)))
            assert await conn.scalar(text("SELECT current_user")) == migrator
            await conn.commit()
        await login(False)
        async with bare.begin() as conn:  # an admin adds it
            await conn.execute(text("CREATE EXTENSION vector SCHEMA public"))
        await login(True)
        async with bare.connect() as conn:
            missing = await conn.scalar(
                text(f"SELECT {schema}.settle(:d, :w, :r, :p)"),
                {
                    "d": roles.definer,
                    "w": roles.sync_writer,
                    "r": roles.reader,
                    "p": roles.replayer,
                },
            )
            await conn.commit()
            assert await _index(conn, schema) is None, "settle built nothing on rows"
            assert any("CREATE INDEX CONCURRENTLY" in m for m in missing)
            await conn.commit()
            assert await conn.run_sync(_migrating(lambda: MIGRATIONS[4].build_index(schema)))
            assert await _index(conn, schema) is True
            owner = "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = to_regclass(:i)"
            assert await conn.scalar(text(owner), {"i": f"{schema}.parts_near"}) == roles.definer
            assert await conn.scalar(text("SELECT current_user")) == migrator
    finally:
        await login(False)
        async with bare.begin() as conn:
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
            for name in (*roles, migrator):
                await conn.execute(text(f'DROP OWNED BY "{name}"'))
                await conn.execute(text(f'DROP ROLE "{name}"'))
