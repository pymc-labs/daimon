"""A caller that gives up during discord.py's pause for a global rate limit silences nobody."""

from __future__ import annotations

import ast
import asyncio
import re
from collections import Counter
from collections.abc import Callable
from contextvars import ContextVar
from pathlib import Path

import discord
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from daimon.adapters.discord.global_pause import GlobalPause, pause_asked_s
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock

from .discord_wire import wired
from .harness import make_bot
from .test_shutdown import _make_runtime  # pyright: ignore[reportPrivateUsage]

PAUSE_S = 0.1
REPO = Path(__file__).resolve().parents[4]


def _gate(bot: discord.Client) -> GlobalPause:
    gate = bot.http._global_over  # pyright: ignore[reportPrivateUsage]
    assert isinstance(gate, GlobalPause)
    return gate


def _left_s(gate: GlobalPause) -> float:
    return gate._until - asyncio.get_running_loop().time()  # pyright: ignore[reportPrivateUsage]


async def _until(true: Callable[[], bool]) -> None:
    while not true():
        await asyncio.sleep(0)


@pytest.mark.parametrize("how", ["cancelled", "timed out"])
async def test_giving_up_in_a_global_pause_leaves_the_bot_able_to_send(
    monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    bot = make_bot(_make_runtime())
    async with wired(bot, monkeypatch) as wire, hang_limit("the next send"):
        gate = _gate(bot)
        wire.failures, wire.global_s = [429], PAUSE_S

        async def limited() -> None:
            async with asyncio.timeout(None) as limit:
                limits.append(limit)
                await wire.ask("POST")

        limits: list[asyncio.Timeout] = []
        call = asyncio.create_task(limited())
        await _until(lambda: not gate.is_set())
        if how == "cancelled":
            call.cancel()
        else:
            limits[0].reschedule(0)
        with pytest.raises(asyncio.CancelledError if how == "cancelled" else TimeoutError):
            await call
        assert 0 < _left_s(gate) <= PAUSE_S, "as long as the body says; the header says 1 s"
        await wire.ask("PUT", channel_id=6)
        assert wire.asked == ["POST", "PUT"], "what was given up is not repeated"
        assert wire.at[1] >= wire.at[0] + PAUSE_S, "nothing went out during the pause"


async def test_a_short_pause_does_not_end_the_long_one_of_a_request_that_was_given_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both requests are on their way when the limits come. Each pause has its own length."""
    bot, both = make_bot(_make_runtime()), asyncio.Event()
    async with wired(bot, monkeypatch) as wire, hang_limit("the next send"):

        async def together() -> None:
            if len(wire.asked) == 2:
                both.set()
            await both.wait()

        wire.hold, wire.failures = together, [429, 429]
        wire.global_by = {"POST": PAUSE_S, "PATCH": 3 * PAUSE_S}
        gate = _gate(bot)
        short, long = (asyncio.create_task(wire.ask(name)) for name in wire.global_by)
        await _until(lambda: _left_s(gate) > 2 * PAUSE_S)
        long.cancel()
        await wire.ask("PUT", channel_id=6)
        assert wire.at[wire.asked.index("PUT")] >= wire.at[1] + 3 * PAUSE_S
        await short
        with pytest.raises(asyncio.CancelledError):
            await long
        assert sorted(wire.asked) == ["PATCH", "POST", "POST", "PUT"]


#: When a pause begins, how long it is, and when its request is given up, in seconds.
Pause = tuple[int, int, int | None]


@pytest.mark.parametrize(
    "pauses",
    [
        pytest.param([(0, 3, None)], id="one"),
        pytest.param([(0, 3, 1)], id="one, given up"),
        pytest.param([(0, 3, None), (1, 5, None)], id="a second during it, ends later"),
        pytest.param([(0, 3, 2), (1, 5, None)], id="the same, the first given up"),
        pytest.param([(0, 3, None), (1, 5, 2)], id="the same, the second given up"),
        pytest.param([(0, 3, 2), (1, 5, 2)], id="the same, both given up"),
        pytest.param([(0, 5, None), (1, 2, None)], id="a second during it, ends earlier"),
        pytest.param([(0, 5, 2), (1, 2, None)], id="the same, the longer one given up"),
        pytest.param([(0, 2, 1), (3, 2, None)], id="a second after it"),
        pytest.param([(0, 4, 1), (2, 4, 3), (5, 3, None)], id="three in a row"),
    ],
)
async def test_the_gate_is_closed_exactly_while_a_pause_lasts(pauses: list[Pause]) -> None:
    length: ContextVar[int] = ContextVar("length")
    gate = GlobalPause(length.get)

    async def limited(begins: int, lasts: int) -> None:
        """What discord.py does."""
        await asyncio.sleep(begins)  # sleep-ok: on the stopped clock
        length.set(lasts)
        gate.clear()
        await asyncio.sleep(lasts)  # sleep-ok: on the stopped clock
        gate.set()

    with stopped_clock() as clock:
        calls = [asyncio.create_task(limited(begins, lasts)) for begins, lasts, _ in pauses]
        await clock.advance(0.5)
        closed: list[bool] = []
        for second in range(10):
            closed.append(not gate.is_set())
            for call, (_, _, given_up) in zip(calls, pauses, strict=True):
                if given_up == second:
                    call.cancel()
            await clock.advance(1)
    ends = await asyncio.gather(*calls, return_exceptions=True)
    assert [isinstance(end, asyncio.CancelledError) for end in ends] == [
        given_up is not None for _, _, given_up in pauses
    ]
    assert all(end is None or isinstance(end, asyncio.CancelledError) for end in ends)
    assert closed == [
        any(begins <= second < begins + lasts for begins, lasts, _ in pauses)
        for second in range(10)
    ]


async def test_a_limited_download_fails_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    """discord.py does not read the body of a download that failed, and this one is cut off."""

    async def cut_off(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse(status=429, headers={"Content-Length": "100"})
        await response.prepare(request)
        await response.write(b"{")
        assert request.transport is not None
        request.transport.close()
        return response

    bot, app = make_bot(_make_runtime()), web.Application()
    app.router.add_get("/file", cut_off)
    async with wired(bot, monkeypatch), TestServer(app) as files, hang_limit("the download"):
        with pytest.raises(discord.HTTPException):
            await bot.http.get_from_cdn(str(files.make_url("/file")))


@pytest.mark.parametrize(
    ("body", "expected"),
    [(b'{"retry_after": 64.57, "global": true}', 64.57), (b'{"retry_after": 0}', 0.0)]
    + [
        (body, 60.0)
        for body in (b'{"retry_after": null}', b'{"retry_after": NaN}', b"{}", b"[]", b"no json")
    ],
)
def test_the_length_of_a_pause_is_read_from_the_body(body: bytes, expected: float) -> None:
    assert pause_asked_s(body) == expected


# --- Nothing else closes the gate, and no other client stays around ---


def test_only_a_request_closes_discords_gate() -> None:
    """In the task that got the 429. A new version of discord.py may do it elsewhere."""
    root = Path(discord.__file__).parent
    uses = {
        (path.relative_to(root).as_posix(), function.name)
        for path in root.rglob("*.py")
        if "_global_over" in (source := path.read_text())
        for function in ast.walk(ast.parse(source))
        if isinstance(function, ast.AsyncFunctionDef | ast.FunctionDef)
        and "_global_over" in ast.unparse(function)
    }
    assert uses == {("http.py", "__init__"), ("http.py", "request"), ("http.py", "static_login")}


CLIENTS = {
    "discord.Client",
    "discord.AutoShardedClient",
    "discord.shard.AutoShardedClient",
    "discord.ext.commands.bot.Bot",
    "discord.ext.commands.bot.AutoShardedBot",
    "discord.ext.commands.Bot",
    "discord.ext.commands.AutoShardedBot",
    "discord.http.HTTPClient",
}


def _clients_in(source: str) -> int:
    """How often a module makes one of discord.py's clients, or derives a class from one."""
    tree, full = ast.parse(source), dict[str, str]()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            full |= {name.asname or name.name: f"{node.module}.{name.name}" for name in node.names}
        elif isinstance(node, ast.Import):
            full |= {name.asname: name.name for name in node.names if name.asname}
    used: list[ast.expr] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            used.append(node.func)
        elif isinstance(node, ast.ClassDef):
            used += node.bases
    names = (ast.unparse(name).partition(".") for name in used)
    resolved = (full.get(first, first) + dot + rest for first, dot, rest in names)
    return sum(name.replace("discord.client.", "discord.") in CLIENTS for name in resolved)


def test_every_discord_client_in_the_code_is_known() -> None:
    """The bot's own, and the tool server's, which is a fresh one for each call."""
    word = re.compile(r"\b(AutoSharded)?(Client|Bot)\b|\bHTTPClient\b")
    found = Counter[str]()
    for root in [*REPO.glob("packages/**/daimon"), *REPO.glob("apps/*/src")]:
        if "testing" in root.parts or "tests" in root.parts or ".venv" in root.parts:
            continue
        for path in root.rglob("*.py"):
            source = path.read_text()
            if "discord" in source and word.search(source) and (made := _clients_in(source)):
                found[path.relative_to(REPO).as_posix()] = made
    assert found == {
        "packages/adapters/discord/daimon/adapters/discord/bot.py": 1,
        "packages/adapters/mcp/daimon/adapters/mcp/tools/discord/_client.py": 1,
    }
