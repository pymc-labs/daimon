"""The chat process's mark writer (`data_changes`): which events mark, the keys it holds, and
how each server's writer flushes, fails, overflows and shuts down, and the entrypoint's exit
on ownership loss. The store is a fake `Write` with no pool, and the writer's waits are
injected; the close deadlines and the wait after a broken wait are real milliseconds, and a
failing test's guard 5 s. The writer's SQL, its locks and a real pool are
`packages/data/tests/test_marks.py`."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import subprocess
import sys
import textwrap
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, date, datetime
from itertools import chain
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import discord.state
import pytest
from daimon.adapters.discord import bot as bot_module
from daimon.adapters.discord.audience_sync import watch_gateway
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.data_changes import (
    CLIENT_EVENTS,
    DATA_EVENTS,
    NOT_MARKS,
    SESSION_EVENTS,
    DataChanges,
    Keys,
    MarksConfig,
    watch_data_changes,
)
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.scope import DeploymentDefault
from daimon.data.marks import DISCORD_EPOCH_MS, MarkIn
from daimon.testing.turn_fakes import deps_for
from structlog.testing import capture_logs

GUILD, OTHER = 111, 222
D1, D2, D3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)


def snowflake(day: date, n: int = 0) -> str:
    at = int(datetime(day.year, day.month, day.day, 12, tzinfo=UTC).timestamp() * 1000)
    return str(((at - DISCORD_EPOCH_MS) << 22) + n)


class Store:
    """A fake store: per server, writes that fail, a gate a write waits at, and a gate a
    cancelled write's rollback waits at."""

    def __init__(self) -> None:
        self.written: dict[int, list[MarkIn]] = {}
        self.wrote: dict[int, asyncio.Event] = {}
        self.fails: dict[int, int] = {}
        self.gates: dict[int, asyncio.Event] = {}
        self.rollbacks: dict[int, asyncio.Event] = {}

    async def __call__(self, guild: int, marks: Sequence[MarkIn]) -> int:
        if guild in self.gates:
            try:
                await self.gates[guild].wait()
            except asyncio.CancelledError:
                while guild in self.rollbacks and not self.rollbacks[guild].is_set():
                    with contextlib.suppress(asyncio.CancelledError):  # as a shielded rollback
                        await self.rollbacks[guild].wait()
                raise
        if self.fails.get(guild, 0):
            self.fails[guild] -= 1
            raise OSError("the store did not answer")
        self.written.setdefault(guild, []).extend(marks)
        self.wrote.setdefault(guild, asyncio.Event()).set()
        return len(marks)

    async def until_written(self, guild: int) -> list[MarkIn]:
        async with asyncio.timeout(5):  # only a failing test reaches this bound
            await self.wrote.setdefault(guild, asyncio.Event()).wait()
        return self.written[guild]


class Naps:
    """The injected sleep: records each wait by its server's task, and returns at once."""

    def __init__(self) -> None:
        self.by_task: dict[str, list[float]] = {}

    async def __call__(self, seconds: float) -> None:
        task = asyncio.current_task()
        self.by_task.setdefault(task.get_name() if task else "", []).append(seconds)
        await asyncio.sleep(0)


async def turns() -> None:
    """Let the writer tasks run until they wait on something the test controls."""
    for _ in range(5):
        await asyncio.sleep(0)


def delete(channel: str, day: date, n: int = 0) -> dict[str, Any]:
    return {"guild_id": str(GUILD), "channel_id": channel, "id": snowflake(day, n)}


# --- which events mark ---------------------------------------------------------------------


ADAPTER = Path(inspect.getfile(bot_module)).parent
CLIENTS = {"Client", "Bot", "AutoShardedClient", "AutoShardedBot"}
#: The lifecycle handlers' events and the session events their parsers are.
LIFECYCLE = {"ready", "resumed", "guild_available", "guild_join", "guild_unavailable"}


def _last_name(node: ast.expr) -> str:
    node = node.func if isinstance(node, ast.Call) else node
    return node.attr if isinstance(node, ast.Attribute) else getattr(node, "id", "")


def gateway_dispatches() -> dict[str, set[str]]:
    """Each gateway event and the client events its parser dispatches, itself or through the
    state's methods it calls (AST of discord.py's `ConnectionState`). A dispatch whose name
    is not a literal fails here: decide it by hand."""
    state = ast.parse(textwrap.dedent(inspect.getsource(discord.state.ConnectionState)))
    methods = [f for f in ast.walk(state) if isinstance(f, ast.FunctionDef | ast.AsyncFunctionDef)]
    sends: dict[str, set[str]] = {}
    calls: dict[str, set[str]] = {}
    for method in methods:
        sends[method.name], calls[method.name] = set(), set()
        for node in ast.walk(method):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            if not (isinstance(node.func.value, ast.Name) and node.func.value.id == "self"):
                continue
            if node.func.attr == "dispatch":
                sends[method.name].add(ast.literal_eval(node.args[0]))
            else:
                calls[method.name].add(node.func.attr)

    def reach(name: str, seen: set[str]) -> set[str]:
        seen.add(name)
        found = set(sends.get(name, ()))
        for callee in calls.get(name, set()) - seen:
            found |= reach(callee, seen)
        return found

    return {
        m.removeprefix("parse_").upper(): reach(m, set()) for m in sends if m.startswith("parse_")
    }


def adapter_handlers() -> set[str]:
    """Every event the adapter listens to, wherever it registers it (AST of the package): an
    `on_*` method of a client class or of a class it inherits from here, a Cog listener, an
    `@*.event` function and an `add_listener` call."""
    trees = [ast.parse(path.read_text()) for path in ADAPTER.rglob("*.py")]
    classes = {c.name: c for t in trees for c in ast.walk(t) if isinstance(c, ast.ClassDef)}
    clients = {n for n, c in classes.items() if CLIENTS & {_last_name(b) for b in c.bases}}
    while True:  # the client classes and every class of the package they inherit from
        bases = {_last_name(b) for n in clients for b in classes[n].bases} & set(classes)
        if bases <= clients:
            break
        clients |= bases
    events: set[str] = set()
    for name in clients:
        events |= {
            f.name
            for f in classes[name].body
            if isinstance(f, ast.FunctionDef | ast.AsyncFunctionDef) and f.name.startswith("on_")
        }
    for node in (n for t in trees for n in ast.walk(t)):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            for deco in node.decorator_list:
                if _last_name(deco) == "listener":
                    args = deco.args if isinstance(deco, ast.Call) else []
                    events.add(ast.literal_eval(args[0]) if args else node.name)
                elif _last_name(deco) == "event":
                    events.add(node.name)
        elif isinstance(node, ast.Call) and _last_name(node) == "add_listener":
            named = node.args[1:] or [kw.value for kw in node.keywords if kw.arg == "name"]
            events.add(ast.literal_eval(named[0]) if named else _last_name(node.args[0]))
    return {e.removeprefix("on_") for e in events}


def inventory_problems(
    gateway: dict[str, set[str]],
    handlers: set[str],
    decided: list[str] | None = None,
    client: set[str] | None = None,
) -> list[str]:
    """What the event tables fail to decide: a gateway event decided twice or never, a name
    that is no gateway event, and a handler whose event no gateway event's parser dispatches
    and `CLIENT_EVENTS` does not name."""
    decided = decided or [*DATA_EVENTS, *SESSION_EVENTS, *chain(*NOT_MARKS.values())]
    client = set(CLIENT_EVENTS) if client is None else client
    problems = [f"{e} is decided twice" for e, n in Counter(decided).items() if n > 1]
    problems += [f"{e} is not decided" for e in sorted(gateway.keys() - set(decided))]
    problems += [f"{e} is no gateway event" for e in sorted(set(decided) - gateway.keys())]
    dispatched = set(chain(*gateway.values()))
    problems += [f"on_{e} is not decided" for e in sorted(handlers - dispatched - client)]
    problems += [f"{e} comes from a gateway event" for e in sorted(client & dispatched)]
    lifecycle = {g for g, sent in gateway.items() if sent & LIFECYCLE & handlers}
    problems += [f"{g} is no session event" for g in sorted(lifecycle - set(SESSION_EVENTS))]
    return problems


def test_every_gateway_event_and_lifecycle_handler_is_decided() -> None:
    """From the code: every gateway event discord.py parses marks, is a session event, or is
    in `NOT_MARKS` with one reason; every handler the adapter registers, anywhere, comes from
    one of those or is in `CLIENT_EVENTS`; the lifecycle handlers come from session events."""
    gateway, handlers = gateway_dispatches(), adapter_handlers()
    assert {"drain", "raw_reaction_add", "ready", "guild_remove"} <= handlers
    assert inventory_problems(gateway, handlers) == []


def test_the_inventory_catches_a_gap_in_the_tables() -> None:
    """The check above fails on a gateway event discord.py dropped or added, a new lifecycle
    listener nobody decided, and an event under two reasons."""
    gateway, handlers = gateway_dispatches(), adapter_handlers()
    without = {e: sent for e, sent in gateway.items() if e != "MESSAGE_DELETE"}
    assert inventory_problems(without, handlers) == ["MESSAGE_DELETE is no gateway event"]
    added = {**gateway, "MESSAGE_SHRED": {"message_shred"}}
    assert inventory_problems(added, handlers) == ["MESSAGE_SHRED is not decided"]
    listener = inventory_problems(gateway, handlers | {"shard_resumed"})
    assert listener == ["on_shard_resumed is not decided"]
    twice = [*DATA_EVENTS, *SESSION_EVENTS, *chain(*NOT_MARKS.values()), "TYPING_START"]
    assert inventory_problems(gateway, handlers, twice) == ["TYPING_START is decided twice"]


def test_the_entrypoint_loads_no_rate_budget() -> None:
    """In a fresh process: importing the Discord entrypoint loads the mark writer and none of
    the copy, the connectors or the rate budgets, whose package `__init__`s the import
    contracts cannot see."""
    loaded = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "import sys, daimon.adapters.discord.__main__; "
            "print(' '.join(m for m in sys.modules if m.startswith('daimon.')))",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    ).stdout.split()
    assert "daimon.data.marks" in loaded
    forbidden = ("daimon.core.limits", "daimon.data.copy", "daimon.data.connectors")
    assert [m for m in loaded if m.startswith(forbidden)] == []


CASES: list[tuple[str, dict[str, Any], list[MarkIn]]] = [
    ("MESSAGE_UPDATE", {**delete("10", D1), "edited_timestamp": "x"}, [MarkIn("10", "edit", D1)]),
    ("MESSAGE_UPDATE", delete("10", D1), []),  # an embed or a pin: no words changed
    ("MESSAGE_DELETE", delete("10", D1), [MarkIn("10", "delete", D1)]),
    ("MESSAGE_DELETE", {**delete("77", D1), "guild_id": None}, []),  # a direct message
    (
        "MESSAGE_DELETE_BULK",
        {
            "guild_id": str(GUILD),
            "channel_id": "10",
            "ids": [snowflake(d) for d in (D3, D1, D3, D2)],
        },
        [MarkIn("10", "delete", D1), MarkIn("10", "delete", D2), MarkIn("10", "delete", D3)],
    ),
    (
        "THREAD_DELETE",
        {"guild_id": str(GUILD), "id": "55", "parent_id": "10"},
        [MarkIn("55", "thread_gone")],
    ),
    ("CHANNEL_DELETE", {"guild_id": str(GUILD), "id": "10"}, [MarkIn("10", "thread_gone")]),
]


@pytest.mark.parametrize(("event", "data", "marks"), CASES)
async def test_each_event_becomes_its_marks_before_discord_py_parses_it(
    event: str, data: dict[str, Any], marks: list[MarkIn]
) -> None:
    """Through the parser wrapper: the event's marks, and the original parser still runs, so
    a handler of chat's that returns early hides nothing. A message in a thread names the
    thread (`channel_id` is the thread's id); a bulk delete marks each of its days once."""
    parsed: list[dict[str, Any]] = []
    parsers: dict[str, Any] = {e: parsed.append for e in (*DATA_EVENTS, *SESSION_EVENTS)}
    store = Store()
    changes = DataChanges(store, sleep=Naps())
    watch_data_changes(parsers, changes)
    parsers[event](data)
    assert parsed == [data]
    if marks:
        assert sorted(await store.until_written(GUILD), key=str) == sorted(marks, key=str)
    assert changes.held() == 0
    await changes.close()


def test_a_malformed_payload_is_logged_and_still_parsed() -> None:
    parsed: list[dict[str, Any]] = []
    parsers: dict[str, Any] = {e: parsed.append for e in (*DATA_EVENTS, *SESSION_EVENTS)}
    watch_data_changes(parsers, DataChanges(Store()))
    with capture_logs() as logs:
        parsers["MESSAGE_DELETE"]({"guild_id": str(GUILD)})
    assert parsed == [{"guild_id": str(GUILD)}]
    assert [e["event"] for e in logs] == ["discord.marks.observe_failed"]


@pytest.mark.parametrize("data_first", [True, False])
async def test_a_channel_delete_reaches_both_watchers_in_either_order(data_first: bool) -> None:
    """`CHANNEL_DELETE` is wrapped by the room-facts watcher and this one: both see it, and
    discord.py parses it once."""
    parsed: list[object] = []
    parsers: dict[str, Any] = {e: parsed.append for e in (*DATA_EVENTS, *SESSION_EVENTS)}
    seen: list[str] = []
    store = Store()
    changes = DataChanges(store, sleep=Naps())
    installs = [
        lambda: watch_data_changes(parsers, changes),
        lambda: watch_gateway(parsers, lambda e, g, d: seen.append(e)),
    ]
    for install in installs if data_first else installs[::-1]:
        install()
    parsers["CHANNEL_DELETE"]({"guild_id": str(GUILD), "id": "10"})
    assert seen == ["CHANNEL_DELETE"] and len(parsed) == 1
    assert await store.until_written(GUILD) == [MarkIn("10", "thread_gone")]
    await changes.close()


def test_the_bot_installs_the_writer_on_its_gateway() -> None:
    """The one real wiring path: `DaimonBot(data_changes=...)` wraps its own parsers."""
    changes = DataChanges(Store())
    runtime = DiscordRuntime(
        settings=MagicMock(),
        anthropic=MagicMock(),
        sessionmaker=MagicMock(),
        notebook_rate_limiter=RateLimiter(max_requests=1),
        billing_config=None,
        deployment_default=DeploymentDefault(agent_name="daimon"),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),
    )
    bot = DaimonBot(runtime=runtime, intents=discord.Intents.default(), data_changes=changes)
    parsers = bot._connection.parsers  # pyright: ignore[reportPrivateUsage]
    assert all(parsers[e].__name__ == "watched" for e in (*DATA_EVENTS, *SESSION_EVENTS))
    assert bot.data_changes is changes


# --- the keys one server holds -------------------------------------------------------------


def test_keys_keep_every_delete_through_merges_and_collapse() -> None:
    """A delete wins over an edit of its day, through a failed batch merged back and through
    a collapse to the whole room; a deleted thread stays its own key."""
    older, newer = Keys(), Keys()
    older.add(MarkIn("10", "delete", D1))
    older.add(MarkIn("55", "thread_gone"))
    newer.add(MarkIn("10", "edit", D1))
    newer.add(MarkIn("20", "edit", D2))
    newer.merge(older)
    assert sorted(newer.marks(), key=str) == sorted(
        [MarkIn("10", "delete", D1), MarkIn("20", "edit", D2), MarkIn("55", "thread_gone")], key=str
    )
    newer.collapse()
    newer.add(MarkIn("20", "delete", D3))  # absorbed by its room, which now hides
    assert sorted(newer.marks(), key=str) == sorted(
        [MarkIn("10", "room_delete"), MarkIn("20", "room_delete"), MarkIn("55", "thread_gone")],
        key=str,
    )


async def test_past_the_limit_a_servers_keys_collapse_counting_the_batch_in_flight() -> None:
    """The limit counts the day keys being written as well as those waiting: with three in
    flight and a limit of four, the second new day key collapses what waits to its rooms."""
    store = Store()
    store.gates[GUILD] = asyncio.Event()
    changes = DataChanges(store, config=MarksConfig(limit=4), sleep=Naps())
    for n, day in enumerate((D1, D2, D3)):
        changes.observe("MESSAGE_DELETE", GUILD, delete("10", day, n))
    await turns()  # the writer took the three days and waits at the gate
    changes.observe("MESSAGE_DELETE", GUILD, delete("20", D1))
    assert changes.held() == 4
    with capture_logs() as logs:
        changes.observe("MESSAGE_UPDATE", GUILD, {**delete("30", D2), "edited_timestamp": "x"})
    assert [e["event"] for e in logs] == ["discord.marks.collapsed"]
    store.gates[GUILD].set()
    await changes.close()
    assert sorted(store.written[GUILD], key=str) == sorted(
        [
            *(MarkIn("10", "delete", d) for d in (D1, D2, D3)),
            MarkIn("20", "room_delete"),
            MarkIn("30", "room_edit"),
        ],
        key=str,
    )


# --- each server's writer ------------------------------------------------------------------


async def test_a_failing_server_holds_no_other_and_backs_off_alone() -> None:
    """Server A's write hangs, then fails three times. Server B is written meanwhile, on its
    first try with only `wait_s` before it. A's waits double from `wait_s` to the cap and
    return to `wait_s` after a success."""
    store, naps = Store(), Naps()
    store.gates[GUILD] = asyncio.Event()
    store.fails[GUILD] = 3
    changes = DataChanges(store, config=MarksConfig(wait_s=0.5, backoff_cap_s=1.5), sleep=naps)
    with capture_logs() as logs:
        changes.observe("MESSAGE_DELETE", GUILD, delete("10", D1))
        changes.observe("MESSAGE_DELETE", OTHER, {**delete("90", D1), "guild_id": str(OTHER)})
        assert await store.until_written(OTHER) == [MarkIn("90", "delete", D1)]
        assert changes.held() == 1, "A's write still hangs"
        store.gates[GUILD].set()
        assert await store.until_written(GUILD) == [MarkIn("10", "delete", D1)]
        store.wrote[GUILD].clear()
        changes.observe("MESSAGE_DELETE", GUILD, delete("10", D2))
        await store.until_written(GUILD)
        await changes.close()
    assert naps.by_task[f"discord.marks.{GUILD}"] == [0.5, 1.0, 1.5, 1.5, 0.5]
    assert naps.by_task[f"discord.marks.{OTHER}"] == [0.5]
    events = [
        e["event"]
        for e in logs
        if e.get("guild_id") == str(GUILD) and e["event"] != "discord.marks.flushed"
    ]
    assert events == ["discord.marks.write_failed", "discord.marks.recovered"]


async def test_a_failure_streak_of_any_length_keeps_retrying_at_the_cap() -> None:
    """Past 1,024 failures `wait_s * 2**failures` is not a float: the wait stays at the cap.
    An error outside the write itself (here the wait, broken three times in a row without
    yielding) is logged and the writer goes on, after a real wait that lets the rest of the
    process run: a heartbeat queued at the first break runs before the second. The broken
    waits take 2 + 4 + 8 ms."""
    store = Store()
    store.fails[GUILD] = 1_100
    naps, raised, beats = Naps(), list[float](), list[int]()

    async def sleep(seconds: float) -> None:
        if len(raised) < 3:
            if not raised:
                asyncio.get_running_loop().call_soon(lambda: beats.append(len(raised)))
            raised.append(seconds)
            raise RuntimeError("a wait that broke")
        await naps(seconds)

    config = MarksConfig(wait_s=0.001, backoff_cap_s=5.0, lock_wait_ms=1)
    changes = DataChanges(store, config=config, sleep=sleep)
    with capture_logs() as logs:
        changes.observe("MESSAGE_DELETE", GUILD, delete("10", D1))
        assert await store.until_written(GUILD) == [MarkIn("10", "delete", D1)]
        await changes.close()
    assert beats == [1], "the heartbeat ran between the first two breaks"
    waits = naps.by_task[f"discord.marks.{GUILD}"]
    assert max(waits) == 5.0 and len(waits) > 1_100
    errors = [e["event"] for e in logs if e["log_level"] == "error"]
    assert errors == ["discord.marks.run_failed"] * 3


# --- shutdown ------------------------------------------------------------------------------


async def test_close_writes_the_batch_in_flight_then_what_waits_and_takes_nothing_after() -> None:
    """A delete is being written when shutdown starts and another waits. `close` lets the
    write in flight finish and writes what waits; an event after `close` began is not taken
    (the gateway has closed: a gap, like a downtime)."""
    store = Store()
    store.gates[GUILD] = asyncio.Event()
    store.fails[GUILD] = 1  # the write in flight fails: its batch is merged back and written
    changes = DataChanges(store, sleep=Naps())
    changes.observe("MESSAGE_DELETE", GUILD, delete("10", D1))
    await turns()  # in flight, at the gate
    changes.observe("MESSAGE_DELETE", GUILD, delete("10", D2))
    closing = asyncio.create_task(changes.close())
    await asyncio.sleep(0)
    changes.observe("MESSAGE_DELETE", GUILD, delete("10", D3))
    store.gates[GUILD].set()
    await closing
    assert sorted(store.written[GUILD], key=str) == [
        MarkIn("10", "delete", D1),
        MarkIn("10", "delete", D2),
    ]
    assert changes.held() == 0


async def test_close_reports_what_it_could_not_write_by_its_deadline() -> None:
    """A store that never answers. One server's write was in flight when `close` began; the
    other's waited, and `close` started it. At `close_s` both writes are cancelled and get
    `write_timeout_s` to roll back: the first has stopped when `close` returns; the second's
    rollback hangs, so it is logged as still running and `close` does not wait for it. Both
    batches are counted as not written."""
    store = Store()
    for guild in (GUILD, OTHER):
        store.gates[guild] = asyncio.Event()  # never set
    store.rollbacks[OTHER] = asyncio.Event()
    config = MarksConfig(close_s=0.01, write_timeout_s=0.05, lock_wait_ms=1)
    changes = DataChanges(store, config=config, sleep=Naps())
    changes.observe("MESSAGE_DELETE", GUILD, delete("10", D1))
    await turns()  # in flight, at the gate
    changes.observe("MESSAGE_DELETE", OTHER, {**delete("90", D1), "guild_id": str(OTHER)})
    try:
        with capture_logs() as logs:
            closing = asyncio.create_task(changes.close())
            done, _ = await asyncio.wait([closing], timeout=5)  # only a failing test waits
            assert closing in done, "close is bounded by its two deadlines"
        assert closing.result() == 2
        assert [(e["event"], e.get("writers"), e.get("keys")) for e in logs] == [
            ("discord.marks.writers_still_running", 1, None),
            ("discord.marks.unflushed", None, 2),
        ]
        live = {t.get_name() for t in asyncio.all_tasks()}  # unfinished tasks only
        assert f"discord.marks.{GUILD}" not in live
        assert changes.held() == 2
        assert store.written == {}
    finally:
        store.rollbacks[OTHER].set()
        await turns()


@pytest.mark.parametrize("main_ends", ["cancels", "awaits"])
async def test_owner_loss_exits_only_once_the_marks_in_flight_are_written(
    monkeypatch: pytest.MonkeyPatch, main_ends: str
) -> None:
    """Ownership is lost while a delete is being written, and the gateway returns at once,
    so main ends the owner-loss task. Whether main cancels it or waits for it, the process
    exits only after the write in flight has committed."""
    from daimon.adapters.discord import __main__ as entry

    store = Store()
    store.gates[GUILD] = asyncio.Event()
    exits: list[list[MarkIn]] = []

    def exit_now(_code: int) -> None:
        exits.append(store.written.get(GUILD, []))

    monkeypatch.setattr(entry.os, "_exit", exit_now)
    changes = DataChanges(store, sleep=Naps())
    bot = MagicMock()
    bot.runtime.ownership_lost = asyncio.Event()
    bot._drain_and_close = AsyncMock()
    bot.data_changes = changes
    changes.observe("MESSAGE_DELETE", GUILD, delete("10", D1))
    await turns()  # in flight, at the gate
    owner = asyncio.create_task(entry.drain_on_owner_loss(bot))
    bot.runtime.ownership_lost.set()
    await turns()  # the owner-loss task is in the mark drain
    if main_ends == "cancels":
        owner.cancel()
        ending: asyncio.Future[None] = owner
    else:
        ending = asyncio.ensure_future(entry.end_owner_drain(bot, owner))
    await turns()
    assert exits == [], "no exit while a write is in flight"
    store.gates[GUILD].set()
    with contextlib.suppress(asyncio.CancelledError):
        await ending
    assert exits == [[MarkIn("10", "delete", D1)]]


# --- gaps ----------------------------------------------------------------------------------


def test_a_new_session_or_a_server_back_logs_a_possible_gap_and_a_resume_does_not() -> None:
    changes = DataChanges(Store())
    with capture_logs() as logs:
        changes.session("READY", {})
        changes.session("RESUMED", {})
        changes.session("GUILD_DELETE", {"id": str(GUILD), "unavailable": True})
        changes.session("GUILD_CREATE", {"id": str(OTHER)})  # never away: no gap
        changes.session("GUILD_CREATE", {"id": str(GUILD)})
        changes.session("GUILD_DELETE", {"id": str(OTHER)})  # removed: the worker's question
        changes.session("READY", {})
    assert [(e["cause"], e.get("guild_id")) for e in logs] == [
        ("process_start", None),
        ("server_back", str(GUILD)),
        ("new_session", None),
    ]
