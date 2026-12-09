"""Main's change counter: one counter on a server's audience state, moved for each change the
bot folds in place, and only while a copy's directory counts the workspace. Discord is the
fake of `test_audience_sync`; the directory is a fake hook that only says whether it counts
and records each publish."""

from __future__ import annotations

import ast
import asyncio
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from daimon.adapters.discord import audience_sync
from daimon.adapters.discord.audience_directory import DirectoryHook, MainPublication
from daimon.adapters.discord.audience_sync import AudienceSync
from daimon.core.ids import TenantId
from daimon.core.stores import audience_facts as store
from sqlalchemy import event as sa_event
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import audience_fakes as fake
from .test_audience_sync import (
    TENANT,
    Clock,
    World,
    _fact,  # pyright: ignore[reportPrivateUsage]
    _gate,  # pyright: ignore[reportPrivateUsage]
    _open_room_one,  # pyright: ignore[reportPrivateUsage]
    _raw_channel,  # pyright: ignore[reportPrivateUsage]
    _raw_member,  # pyright: ignore[reportPrivateUsage]
    _stored_rows,  # pyright: ignore[reportPrivateUsage]
    _strip_role,  # pyright: ignore[reportPrivateUsage]
    _writes_done,  # pyright: ignore[reportPrivateUsage]
)
from .test_audience_sync import (
    pooled as pooled,
)

#: The statement `audience_mark` runs, as the listener sees it.
MARK_READ = "SELECT discord_audience_state.generation, discord_audience_state.changes"
COUNTER_WRITE = "UPDATE discord_audience_state SET changes="


@dataclass(frozen=True)
class Publish:
    mark: store.MainMark | None
    counted: bool


class Hook:
    """A copy's directory as the bot sees it. `start_on_publish`: counting starts at the
    first publish that is not counted, which is not used, and the bot is asked for another,
    as a directory that turns on does."""

    def __init__(self, *, counting: bool = False, start_on_publish: bool = False) -> None:
        self.counting = counting
        self.start_on_publish = start_on_publish
        self.publishes: list[Publish] = []
        self.order: list[str] = []

    def counts(self, tenant_id: TenantId) -> bool:
        assert tenant_id == TENANT
        self.order.append("counts")
        return self.counting

    def published(self, publication: MainPublication) -> None:
        p = publication
        assert p.tenant_id == TENANT and p.stands() and p.fresh_until > p.now
        assert p.snapshot.members
        self.publishes.append(Publish(p.mark, p.counted))
        if self.start_on_publish and not p.counted:
            self.counting = True
            p.again()


def _sync(
    world: World,
    factory: async_sessionmaker[AsyncSession],
    hook: DirectoryHook | None,
    **options: Any,
) -> AudienceSync:
    """Main's sync as the bot builds it today (no hook), or with a copy's directory."""
    if hook is not None:
        options["directory"] = hook
    return world.sync(factory, Clock(), **options)


@contextmanager
def _statements(
    factory: async_sessionmaker[AsyncSession], hook: Hook | None = None
) -> Iterator[list[str]]:
    """Every statement main runs on the engine meanwhile, one line each. With `hook`, its
    `order` also records each read of main's mark, so the order of the two shows."""
    engine = factory.kw["bind"].sync_engine
    seen: list[str] = []

    def before(_c: object, _cur: object, statement: str, *_rest: object) -> None:
        line = " ".join(statement.split())
        seen.append(line)
        if hook is not None and line.startswith(MARK_READ):
            hook.order.append("mark")

    sa_event.listen(engine, "before_cursor_execute", before)
    try:
        yield seen
    finally:
        sa_event.remove(engine, "before_cursor_execute", before)


def _writes(statements: list[str]) -> list[str]:
    return [s for s in statements if s.split(" ", 1)[0] in ("INSERT", "UPDATE", "DELETE")]


async def _mark(factory: async_sessionmaker[AsyncSession]) -> store.MainMark:
    async with factory() as session:
        return await store.audience_mark(session, tenant_id=TenantId(TENANT))


# --- Changes that leave every room row of main's as it was ---------------------------------


def _friend_loses_the_role(world: World) -> tuple[str, dict[str, Any]]:
    """The friend loses the friend role: it views no room now, and every room keeps its row."""
    world.server.members[5] = fake.rest_member(20)
    return "GUILD_MEMBER_UPDATE", _raw_member(20)


def _a_core_member_leaves(world: World) -> tuple[str, dict[str, Any]]:
    world.server.members.pop(4)
    return "GUILD_MEMBER_REMOVE", {"guild_id": str(fake.GUILD), "user": _raw_member(14)["user"]}


def _friends_overwrite_is_removed(world: World) -> tuple[str, dict[str, Any]]:
    """Room 1 no longer lets the friend role in: still internal only."""
    room = world.server.channels[0]
    room["permission_overwrites"] = [
        o for o in room["permission_overwrites"] if o["id"] != str(fake.FRIEND)
    ]
    return "CHANNEL_UPDATE", _raw_channel(world.server, 0)


def _the_friend_role_is_deleted(world: World) -> tuple[str, dict[str, Any]]:
    _strip_role(world.server, fake.FRIEND)
    return "GUILD_ROLE_DELETE", {"guild_id": str(fake.GUILD), "role_id": str(fake.FRIEND)}


def _the_outsider_is_let_into_room_one(world: World) -> tuple[str, dict[str, Any]]:
    """Room 1 and its private thread now hold an outsider: both close in place."""
    _open_room_one(world.server)
    return "CHANNEL_UPDATE", _raw_channel(world.server, 0)


CHANGES: dict[str, Callable[[World], tuple[str, dict[str, Any]]]] = {
    "a role removed": _friend_loses_the_role,
    "a member leaves": _a_core_member_leaves,
    "an overwrite removed": _friends_overwrite_is_removed,
}


async def _published(world: World, audience: AudienceSync) -> None:
    await audience.tick([world.guild])
    await audience.settle()


def _event(world: World, audience: AudienceSync, change: tuple[str, dict[str, Any]]) -> None:
    kind, data = change
    audience.gateway_event(kind, fake.GUILD, data, world.guild)


# --- The tests ------------------------------------------------------------------------------


def test_audience_sync_writes_mains_facts_only_through_the_store() -> None:
    """Main's room facts are written only by the store's functions. The sync names no table
    or model of them, builds no write statement, and its only SQL of its own is the step's
    lock timeout; each store function it calls is one of the store's writers or the mark."""
    tree = ast.parse(Path(audience_sync.__file__).read_text())
    called: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "sqlalchemy":
            assert {a.name for a in node.names} <= {"text"}, ast.unparse(node)
        if isinstance(node, ast.ImportFrom):
            assert node.module != "daimon.core._models", ast.unparse(node)
        if isinstance(node, ast.Name):
            assert node.id not in ("DiscordAudienceState", "DiscordChannelAudience"), node.id
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            assert "discord_audience_state" not in node.value
            assert "discord_channel_audience" not in node.value
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "text":
                sql = ast.unparse(node.args[0])
                assert sql.startswith("f'SET LOCAL lock_timeout"), sql
            assert node.func.id not in ("insert", "update", "delete"), ast.unparse(node)
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id == "facts_store"
        ):
            called.add(node.attr)
    assert called == {
        "publish_facts",
        "audience_mark",
        "close_rooms",
        "count_change",
        "retire_facts",
        "mark_unknown",
        "renew_fresh_until",
    }, called


async def test_with_the_copy_off_main_writes_nothing_new(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """A directory that does not count the workspace: a change that closes no room writes
    nothing, one that closes a room writes only its room rows, the mark stays, and no
    publish reads it."""
    world, hook = World(), Hook()
    audience = _sync(world, pooled, hook)
    await _published(world, audience)
    assert hook.publishes == [Publish(None, False)]
    mark = await _mark(pooled)
    gate = _gate(world.server)  # main's follow-up read waits
    with _statements(pooled) as seen:
        _event(world, audience, _friend_loses_the_role(world))
        await _writes_done(audience)
    assert seen == [] and await _mark(pooled) == mark, seen
    with _statements(pooled) as seen:
        _event(world, audience, _the_outsider_is_let_into_room_one(world))
        await _writes_done(audience)
    written = {" ".join(w.split(" ", 2)[:2]) for w in _writes(seen)}
    assert written == {"UPDATE discord_channel_audience"}, seen
    assert (await _fact(pooled, Clock(), "1")).contained, "closed in place"
    assert await _mark(pooled) == mark
    gate.set()
    await audience.settle()
    assert hook.publishes[-1] == Publish(None, False)
    assert (await _mark(pooled))[1] == 0, "never counted"


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(_friend_loses_the_role, id="member"),
        pytest.param(_the_friend_role_is_deleted, id="role"),
    ],
)
async def test_with_the_copy_off_a_member_or_role_change_runs_todays_statements(
    pooled: async_sessionmaker[AsyncSession],
    change: Callable[[World], tuple[str, dict[str, Any]]],
) -> None:
    """The statements main runs for one change and the read it asks for, with no directory
    (the bot as built today) and with one that does not count the workspace: the same
    statements, in the same order."""
    runs: dict[str, list[str]] = {}
    for label, hook in (("no directory", None), ("not counting", Hook())):
        world = World()
        audience = _sync(world, pooled, hook)
        await _published(world, audience)
        with _statements(pooled) as seen:
            _event(world, audience, change(world))
            await audience.settle()
        runs[label] = seen
    print(f"\n{len(runs['no directory'])} statements: {_kinds(runs['no directory'])}")
    assert runs["not counting"] == runs["no directory"]
    assert not any(s.startswith(MARK_READ) for s in runs["no directory"])
    assert not any(s.startswith(COUNTER_WRITE) for s in runs["no directory"])


def _kinds(statements: list[str]) -> dict[str, int]:
    kinds: dict[str, int] = {}
    for s in statements:
        kinds[s.split(" ", 1)[0]] = kinds.get(s.split(" ", 1)[0], 0) + 1
    return kinds


@pytest.mark.parametrize("change", list(CHANGES), ids=list(CHANGES))
async def test_each_change_main_folds_in_place_moves_its_mark_while_counting(
    pooled: async_sessionmaker[AsyncSession], change: str
) -> None:
    """None of these changes a room row of main's, so before the counter nothing durable
    showed them. While counting, each moves the counter by one in the closer's own write,
    and keeps the set and its generation."""
    world, hook = World(), Hook(counting=True)
    audience = _sync(world, pooled, hook)
    await _published(world, audience)
    mark, rows = await _mark(pooled), await _stored_rows(pooled)
    gate = _gate(world.server)
    with _statements(pooled) as seen:
        _event(world, audience, CHANGES[change](world))
        await _writes_done(audience)
    assert await _stored_rows(pooled) == rows, "no room row of main's moved"
    assert await _mark(pooled) == (mark[0], mark[1] + 1), _writes(seen)
    assert _writes(seen) == [s for s in _writes(seen) if s.startswith(COUNTER_WRITE)]
    gate.set()
    await audience.settle()
    after = await _mark(pooled)
    assert after[0] > mark[0] and hook.publishes[-1] == Publish(after, True)


async def test_a_change_between_turning_on_and_the_first_publication_is_not_missed(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """Demo chat turns on; the directory counts from the next publish, which main read before
    it counted, so that publish carries no mark and the directory asks for another. A change
    folded in place before it moved nothing; the publish asked for reads `counts`, then the
    mark, in its own transaction, and its mark is main's after the change."""
    world, hook = World(), Hook()
    audience = _sync(world, pooled, hook)
    await _published(world, audience)
    hook.start_on_publish = True  # turned on: counting starts at the next publish
    gate = _gate(world.server)
    mark = await _mark(pooled)
    _event(world, audience, _friend_loses_the_role(world))
    await _writes_done(audience)
    assert await _mark(pooled) == mark, "not counting yet: main wrote nothing"
    hook.order.clear()
    with _statements(pooled, hook):
        gate.set()
        await audience.settle()
    assert hook.publishes[1:] == [Publish(None, False), Publish(await _mark(pooled), True)]
    assert hook.order[-2:] == ["counts", "mark"] and hook.order.count("mark") == 1, hook.order
    assert (await _mark(pooled))[0] == mark[0] + 2, "both publishes moved the generation"


async def test_main_counts_exactly_while_the_directory_counts(
    pooled: async_sessionmaker[AsyncSession],
) -> None:
    """Counting is decided at each closing write, under the server's lock: a change while
    the directory counts moves the counter, one after it stopped writes nothing."""
    world, hook = World(), Hook(counting=True)
    audience = _sync(world, pooled, hook)
    await _published(world, audience)
    gate = _gate(world.server)
    mark = await _mark(pooled)
    _event(world, audience, _friend_loses_the_role(world))
    await _writes_done(audience)
    assert await _mark(pooled) == (mark[0], mark[1] + 1), "counted"
    hook.counting = False
    with _statements(pooled) as seen:
        _event(world, audience, _a_core_member_leaves(world))
        await _writes_done(audience)
    assert seen == [] and await _mark(pooled) == (mark[0], mark[1] + 1), seen
    gate.set()
    await audience.settle()


async def test_a_failed_counter_write_takes_mains_withdrawal(
    pooled: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The counter is written in the closer's transaction: when it fails, main takes its
    safe path for a failed close, withdrawing the set, which moves the generation. Rooms
    read unknown until the next read publishes."""
    world, hook = World(), Hook(counting=True)
    audience = _sync(world, pooled, hook)
    await _published(world, audience)

    async def failing(session: AsyncSession, **kw: Any) -> None:
        raise OperationalError("UPDATE discord_audience_state", {}, Exception("down"))

    monkeypatch.setattr(store, "count_change", failing)
    gate = _gate(world.server)
    mark = await _mark(pooled)
    _event(world, audience, _friend_loses_the_role(world))
    await _writes_done(audience)
    assert (await _mark(pooled))[0] > mark[0], "withdrawn: the generation moved"
    status = await _status(pooled)
    assert status is not None and not status.complete
    assert not (await _fact(pooled, Clock(), "1")).known
    monkeypatch.undo()
    gate.set()
    await audience.settle()
    assert hook.publishes[-1] == Publish(await _mark(pooled), True), "published again"


async def _status(factory: async_sessionmaker[AsyncSession]) -> store.AudienceStatus | None:
    async with factory() as session:
        return await store.read_status(session, tenant_id=TENANT, now=Clock().now)


@pytest.mark.parametrize("copy", ["on", "off"])
async def test_load_events_over_time_with_concurrent_reads_of_mains_facts(
    pooled: async_sessionmaker[AsyncSession], copy: str
) -> None:
    """100 member events over one second, each giving a core member the friend role or
    taking it away: folded in place, and no room row moves, so only the counter can show
    them. Two readers read a room's facts every 5 ms meanwhile. The reads the events ask for
    wait the bot's own debounce. Measured: what main runs and writes, how often the counter
    moves, the handlers' time and the readers' latency."""
    world, hook = World(), Hook(counting=copy == "on")
    audience = _sync(world, pooled, hook, debounce_s=audience_sync.DEBOUNCE_S)
    await _published(world, audience)
    mark, latencies, handler, done = await _mark(pooled), list[float](), list[float](), [False]
    reader_sql: set[str] = set()

    async def reader() -> None:
        while not done[0]:
            started = time.perf_counter()
            async with pooled() as session:
                await store.read_channel_facts(
                    session, tenant_id=TENANT, channel_id="1", now=Clock().now
                )
            latencies.append((time.perf_counter() - started) * 1000)
            await asyncio.sleep(0.005)

    with _statements(pooled) as probe:
        await reader_once(pooled)
    reader_sql.update(probe)
    with _statements(pooled) as seen:
        readers = [asyncio.create_task(reader()) for _ in range(2)]
        for i in range(100):  # one every 10 ms: one second of a busy server
            roles = (fake.CORE, fake.FRIEND) if i % 2 == 0 else (fake.CORE,)
            world.server.members[0] = fake.rest_member(10, *roles)
            started = time.perf_counter()
            audience.gateway_event(
                "GUILD_MEMBER_UPDATE", fake.GUILD, _raw_member(10, *roles), world.guild
            )
            handler.append((time.perf_counter() - started) * 1000)
            await asyncio.sleep(0.01)
        await audience.settle()
        done[0] = True
        await asyncio.gather(*readers)
    main = [s for s in seen if s not in reader_sql]
    after = await _mark(pooled)
    counter = [s for s in main if s.startswith(COUNTER_WRITE)]
    latencies.sort()
    print(
        f"\n[copy {copy}] 100 events over 1 s: handlers {sum(handler):.1f} ms in all "
        f"(max {max(handler):.2f}); main ran {len(main)} statements, {len(_writes(main))} "
        f"writes; counter moved {after[1] - mark[1]} ({len(counter)} writes), generation "
        f"{after[0] - mark[0]}; directory handed {len(hook.publishes)} publishes; main's facts "
        f"read {len(latencies)} times, p50 {latencies[len(latencies) // 2]:.1f} ms, "
        f"p95 {latencies[int(len(latencies) * 0.95)]:.1f} ms"
    )
    assert len(counter) == after[1] - mark[1]
    if copy == "off":
        assert counter == [] and not any(s.startswith(MARK_READ) for s in main)
    else:  # one counter write per closer run, at most one per event
        assert 0 < len(counter) <= 100, len(counter)


async def reader_once(factory: async_sessionmaker[AsyncSession]) -> None:
    async with factory() as session:
        await store.read_channel_facts(session, tenant_id=TENANT, channel_id="1", now=Clock().now)
