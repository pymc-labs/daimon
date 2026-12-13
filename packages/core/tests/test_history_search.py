"""Searching and opening the copied chat (`daimon.core.history_search`), through the real
place decision and the history store's real read functions.

Each case builds the store in a schema of its own beside committed Discord facts, because
the place decision opens transactions of its own. The facts are the raw facts test's small
server: `general` everyone on the team reads, `small` only one member reads, and a public
thread under `small`.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
from daimon.core import history_search, place_audience
from daimon.core.call_place import CallPlace
from daimon.core.history_search import Asking, Busy, CheckFailed, Filters, Found, PlaceUnknown
from daimon.core.stores import audience_facts
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import PolicyBusyError, lock_policy_writes_exclusive
from daimon.core.stores.discord_raw_facts import ROLE, Channel, Overwrite
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from .stores.test_discord_raw_facts import CATEGORY, FACTS, GENERAL, GUILD, SMALL, TEAM, THREAD, VR
from .test_history_chat_upkeep import _upkeep
from .test_history_store import _all, _as, _one, _run

MIGRATIONS = [
    load_migration(name)
    for name in ("history_store", "history_chat_copy", "history_chat_upkeep", "history_search")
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

    async def write(self, *steps: Step) -> None:
        """Run `steps` as the copy worker would: holding the source's lock."""
        async with self.engine.begin() as conn:
            await conn.execute(text("SELECT set_config('daimon.history_sync_protocol', '1', true)"))
            await conn.execute(
                text(f"SELECT pg_advisory_xact_lock({self.schema}.lock_key(:t, 'discord'))"),
                {"t": self.tenant},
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


READS = {"search", "withheld", "waiting", "candidates", "release"}


async def test_the_reader_runs_only_the_reads_and_the_worker_records_its_reads(
    db_session: AsyncSession,
) -> None:
    """The `reader` login runs the five reads and reads no table; the worker's login records
    the ranges it read; neither runs the other's."""
    schema, names, _ = await _upkeep(db_session, roles=True)
    connection = await db_session.connection()
    await connection.run_sync(_run(lambda: MIGRATIONS[3].install(schema, names)))
    for login, allowed in (
        (names.reader, READS),
        (names.sync_writer, {"put_read"}),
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
        assert granted & (READS | {"put_read"}) == allowed, login
    for table in ("messages", "parts", "passes", "seen", "receipts"):
        assert await _as(db_session, names.reader, f"SELECT count(*) FROM {schema}.{table}") == (
            "denied"
        ), table


async def test_the_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    if await _one(db_session, "SELECT to_regclass('history.seen') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    await connection.run_sync(_run(MIGRATIONS[3].downgrade))
    assert await _one(db_session, "SELECT to_regclass('history.seen')") is None
    assert await _one(db_session, "SELECT to_regprocedure('history._scoped(uuid)')") is None
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 6
    await connection.run_sync(_run(MIGRATIONS[3].upgrade))
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers
