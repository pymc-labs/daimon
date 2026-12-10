"""Main's room facts fence every read of copied Discord history (`read_for`): a read opens only
while the directory holds main's set as it stands and main's facts are usable, each statement
checks that set again, and nothing leaves the read until main's facts are checked once more
after its last statement. The clocks are the test's own and move only when a test says; no
test waits.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterator
from dataclasses import replace
from datetime import datetime, timedelta

import pytest
from daimon.core.audience import AudienceContext, scope
from daimon.core.directory import AskedFrom, build_audience, claim_publication, record_main_set
from daimon.core.ids import RoomKey
from daimon.data import read_tool
from daimon.data.read_tool import DemoRead, read_demo
from daimon.data.store import (
    UNUSABLE_LIMIT,
    DirectoryMark,
    FactsAge,
    MainMoved,
    MainState,
    fence,
)
from daimon.testing.data_world import FRESH_UNTIL, World, on_clock
from daimon.testing.sources.chat_world import NOW, at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncConnection

T = datetime(2026, 12, 5, 12, 0, tzinfo=NOW.tzinfo)
STATE = MainState(True, 3, 2, 1, T + timedelta(minutes=3))
MARK = DirectoryMark(3, 2, 1)


@pytest.mark.parametrize(
    ("directory", "state", "now", "cause"),
    [
        (MARK, None, T, "no_state"),
        (None, STATE, T, "no_mark"),
        (DirectoryMark(3, 2, 0), STATE, T, "withdrawn"),
        (DirectoryMark(2, 2, 1), STATE, T, "moved"),
        (DirectoryMark(3, 1, 1), STATE, T, "moved"),
        (MARK, replace(STATE, complete=False), T, "lapsed"),
        (MARK, replace(STATE, fresh_until=None), T, "lapsed"),
        (MARK, STATE, STATE.fresh_until, "lapsed"),
    ],
    ids=[
        "main has no facts",
        "never written",
        "withdrawn since",
        "a newer set",
        "a change folded in place",
        "incomplete",
        "no freshness",
        "past fresh_until",
    ],
)
def test_the_fence_names_why_main_does_not_let_a_read_in(
    directory: DirectoryMark | None, state: MainState | None, now: datetime, cause: str
) -> None:
    with pytest.raises(MainMoved) as refused:
        fence(directory, state, now=now)
    assert refused.value.cause == cause
    fence(MARK, STATE, now=T)  # the set it was written for, while fresh: let in


@pytest.mark.parametrize(
    ("age", "since"),
    [
        (FactsAge(False, None, None, None), None),
        (FactsAge(False, None, None, T), T),
        (FactsAge(True, T + timedelta(hours=1), T, T), None),
        (FactsAge(False, None, T, None), T),
        (FactsAge(True, T, T - timedelta(minutes=3), None), T),
        (FactsAge(True, None, T, None), T),
    ],
    ids=["nothing", "no facts since the policy", "usable", "withdrawn", "lapsed", "no freshness"],
)
def test_main_facts_are_unusable_since_they_were_withdrawn_lapsed_or_owed(
    age: FactsAge, since: datetime | None
) -> None:
    """Unusable since the withdrawal, since ``fresh_until``, or, with no state row, since the
    policy was written; ``lasting`` only past the limit, whichever it is."""
    now = T + timedelta(minutes=5)
    assert age.unusable_since(now) == since
    assert not age.lasting(now)
    if since is not None:
        assert not age.lasting(since + UNUSABLE_LIMIT)
        assert age.lasting(since + UNUSABLE_LIMIT + timedelta(seconds=1))


def asked(login: str, place: RoomKey) -> AskedFrom:
    return AskedFrom(
        "discord", WORLD.guild, place.rsplit(":", 1)[1], None, WORLD.people[login].discord_id
    )


async def said(world: World) -> AudienceContext:
    """A day said in general, copied, and alice's audience there."""
    chat = MadeUpChat()
    chat.say(WORLD.general, at(5), "alice", "the launch is next week")
    await publish(world, chat)
    await run(world, chat)
    audience = await build_audience(
        world.engine, world.tenant_id, asked("alice", WORLD.general), now=NOW
    )
    assert audience is not None
    return audience


MAIN = {
    "a change folded in place": "UPDATE discord_audience_state SET changes = changes + 1",
    "a withdrawal and a recovery": (
        "UPDATE discord_audience_state SET complete = false, generation = generation + 1; "
        "UPDATE discord_audience_state SET complete = true, generation = generation + 1"
    ),
    "facts gone incomplete": "UPDATE discord_audience_state SET complete = false",
}


def meanwhile(
    monkeypatch: pytest.MonkeyPatch, before_content: Callable[[], Awaitable[None]]
) -> None:
    """Run ``before_content`` after the read opened and before its first content query."""
    real = read_tool._read  # pyright: ignore[reportPrivateUsage]

    async def held(conn: AsyncConnection, *args: object) -> DemoRead:
        await before_content()
        return await real(conn, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(read_tool, "_read", held)


@pytest.mark.parametrize("change", sorted(MAIN))
async def test_a_read_held_across_a_change_of_mains_facts_releases_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """Main commits a change of its set while a read is open: the read's next statement is
    refused by the database, so nothing it gathered is returned, whatever the clock says."""
    audience = await said(world)
    assert [r.title for r in (await read_demo(world.engine, audience)).records]

    async def main_changes() -> None:
        for statement in MAIN[change].split("; "):
            await world.as_owner(f"{statement} WHERE tenant_id = :t", {"t": world.tenant_id})

    meanwhile(monkeypatch, main_changes)
    with pytest.raises(MainMoved, match="moved"):
        await read_demo(world.engine, audience)


class Clock:
    """The read's clock: before main's facts lapse until ``lapse`` is called."""

    def __init__(self) -> None:
        self.now = FRESH_UNTIL - timedelta(seconds=1)

    def __call__(self) -> datetime:
        return self.now

    def lapse(self) -> None:
        self.now = FRESH_UNTIL + timedelta(seconds=1)


async def test_a_read_whose_release_finds_main_lapsed_returns_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Main's facts lapse after the read's content query: the release check refuses it."""
    audience, clock = await said(world), Clock()
    real = read_tool._read  # pyright: ignore[reportPrivateUsage]

    async def then_lapse(conn: AsyncConnection, *args: object) -> DemoRead:
        got = await real(conn, *args)  # type: ignore[arg-type]
        clock.lapse()
        return got

    monkeypatch.setattr(read_tool, "_read", then_lapse)
    with pytest.raises(MainMoved, match="lapsed"):
        await read_demo(world.engine, on_clock(audience, clock))


@pytest.fixture
def lapses_during_release(world: World) -> Iterator[Clock]:
    """A clock that main's facts lapse on while the release statement runs."""
    clock = Clock()

    def after(_c: object, _cur: object, statement: str, *_: object) -> None:
        if "ctx_main_fresh_until" in statement:
            clock.lapse()

    event.listen(world.engine.sync_engine, "after_cursor_execute", after)
    yield clock
    event.remove(world.engine.sync_engine, "after_cursor_execute", after)


async def test_time_passing_during_the_release_statement_counts(
    world: World, lapses_during_release: Clock
) -> None:
    """The release reads main's freshness, then the clock: the time the statement itself took
    counts, so facts that lapse while it runs refuse the read."""
    audience = await said(world)
    with pytest.raises(MainMoved, match="lapsed"):
        await read_demo(world.engine, on_clock(audience, lapses_during_release))


async def test_a_quiet_server_main_renews_reads_past_its_first_fresh_until(world: World) -> None:
    """Main renews a quiet server's facts without a new set: the directory, which keeps no
    time of its own, stays good past main's first ``fresh_until``."""
    audience = await said(world)
    first = NOW + timedelta(minutes=3)
    await world.main_publishes(fresh_until=first)
    later = first + timedelta(minutes=1)
    with pytest.raises(MainMoved, match="lapsed"):
        await read_demo(world.engine, on_clock(audience, lambda: later))
    await world.as_owner(
        "UPDATE discord_audience_state SET fresh_until = :f WHERE tenant_id = :t",
        {"f": later + timedelta(minutes=3), "t": world.tenant_id},
    )
    read = await read_demo(world.engine, on_clock(audience, lambda: later))
    assert [r.title for r in read.records] == ["general 2026-12-05"]


async def test_a_set_from_before_a_withdrawal_is_never_read(world: World) -> None:
    """Main withdraws its set and publishes the next. The directory, still written for the
    set before the withdrawal, is refused, and so is a late write of that set; written for the
    next set, it reads."""
    audience = await said(world)
    before = await world.main_publishes()
    await world.as_owner(
        "UPDATE discord_audience_state SET complete = false, generation = generation + 1 "
        "WHERE tenant_id = :t",
        {"t": world.tenant_id},
    )
    with pytest.raises(MainMoved, match="withdrawn"):
        await read_demo(world.engine, audience)
    after = await world.main_writes()
    assert after[2] == before[2] + 1, "the withdrawal was counted"
    with pytest.raises(MainMoved, match="withdrawn"):
        await read_demo(world.engine, audience)
    async with world.engine.begin() as conn:
        assert await claim_publication(conn, world.tenant_id, main_mark=before[:2])
        await record_main_set(conn, world.tenant_id, main_mark=before[:2], withdrawals=before[2])
    with pytest.raises(MainMoved, match="withdrawn"):
        await read_demo(world.engine, audience)
    await world.main_publishes(fresh_until=None)
    assert [r.title for r in (await read_demo(world.engine, audience)).records]


async def test_a_change_and_the_directory_that_covers_it_both_landing_before_release_return_nothing(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After the read's content query, main commits a change and the directory is written for
    it, so the two agree again by release: the read was let in under the set before, and the
    release refuses it all the same."""
    audience = await said(world)
    real = read_tool._read  # pyright: ignore[reportPrivateUsage]

    async def then_covered(conn: AsyncConnection, *args: object) -> DemoRead:
        got = await real(conn, *args)  # type: ignore[arg-type]
        assert got.records, "the content was read"
        await world.main_publishes()
        return got

    monkeypatch.setattr(read_tool, "_read", then_covered)
    with pytest.raises(MainMoved, match="moved"):
        await read_demo(world.engine, audience)


async def test_a_refusal_says_when_no_internal_roles_are_named_and_when_it_has_lasted(
    world: World,
) -> None:
    """Main has no facts for the server. Its policy names no internal roles: the refusal says
    so, however long it lasts. Named at ``T``, the refusal is main's having no facts, lasting
    only past the limit after ``T``; withdrawn at ``T``, the same. The clock is the read's."""
    audience = await said(world)

    async def refused(minutes: int) -> MainMoved:
        later = T + timedelta(minutes=minutes)
        with pytest.raises(MainMoved) as got:
            await read_demo(world.engine, on_clock(audience, lambda: later))
        return got.value

    async def main(sql: str, **args: object) -> None:
        await world.as_owner(f"{sql} WHERE tenant_id = :t", {"t": world.tenant_id, **args})

    await main("DELETE FROM discord_audience_state")
    answers = [await refused(60)]
    await world.as_owner(
        "INSERT INTO tenant_access_policies (tenant_id, policy, updated_at) "
        "VALUES (:t, CAST(:p AS jsonb), :at)",
        {"t": world.tenant_id, "p": '{"internal_role_ids": ["9001"]}', "at": T},
    )
    answers += [await refused(9), await refused(11)]
    await world.main_publishes()
    await main("UPDATE discord_audience_state SET complete = false, updated_at = :at", at=T)
    answers += [await refused(9), await refused(11)]
    assert [(a.cause, a.lasting) for a in answers] == [
        ("no_roles", False),
        ("no_state", False),
        ("no_state", True),
        ("lapsed", False),
        ("lapsed", True),
    ]


async def test_a_read_that_finds_nothing_says_where_the_workspaces_copy_stands(
    world: World,
) -> None:
    """Nothing found: a published source keeps the copy; every source retired, or purged,
    it is no longer kept; one only started is still being set up. Something found says
    nothing of it."""
    audience = await said(world)
    states: list[str] = [(await read_demo(world.engine, audience)).copy]
    for sql in (
        "UPDATE data.sources SET publication = 'retired' WHERE tenant_id = :t",
        "UPDATE data.sources SET publication = 'started' WHERE id = :s",
    ):
        async with world.engine.begin() as conn:
            await scope(conn, world.tenant_id)
            await conn.execute(text(sql), {"s": world.source_id, "t": world.tenant_id})
        states.append((await read_demo(world.engine, audience, query="nowhere")).copy)
    assert states == ["kept", "not_kept", "setting_up"]
