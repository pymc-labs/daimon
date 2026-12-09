"""The demo as a booted stack: a database of its own, seeded, the demo's two servers (Demo chat
on, and off) started in processes of their own, the operator's `daimon` commands run as
processes, and the scripted conversation's calls sent to the servers over HTTP as two people in
two workspaces. The compose file's stack runs the same seed, servers and script.

Over 5 seconds on purpose: the servers are real ones, started as uvicorn starts them, and the
commands are the real `daimon`, because the point is the tool path over HTTP and the operator's
path as typed; a server's start alone takes several seconds, and so does each command's.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
from collections import Counter
from collections.abc import AsyncIterator, Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from daimon.core.audience import scope
from daimon.data.engine.run import Counts
from daimon.testing.data_template import DataTemplate, clone_database, drop_database, superuser
from daimon.testing.data_world import DataDb, World
from daimon.testing.demo import (
    DEFAULT_SCRIPT,
    FRESH_FOR,
    LOGIN,
    PREFIX_ENV,
    WORKSPACES,
    Script,
    Server,
    Stack,
    Turn,
    converse,
    seed,
)
from daimon.testing.sources.made_up_chat import MadeUpChat
from sqlalchemy import text

PASSWORD = "demo-app-pass"
SECRET = "demo-only-secret-demo-only-secret-0123"
CRYPTO_KEY = "ZGVtby1vbmx5LWtleS1kZW1vLW9ubHkta2V5LTAxMjM="
"""A throwaway Fernet key, as the compose file's."""
REQUIRE_VECTOR = os.environ.get("DAIMON_REQUIRE_VECTOR") == "1"
STARTS_WITHIN = 60.0
"""Seconds a server has to answer its health check."""


@dataclass(frozen=True, slots=True)
class Booted:
    """The stack the driver runs against, and each server's log."""

    stack: Stack
    logs: Mapping[Server, Path]


def _urls(t: DataTemplate, database: str) -> tuple[str, str]:
    """The database owner's URL and the store login's, as the seed and the server take them."""
    owner = t.url(t.migrate_role, database)
    login = t.url(f"{t.prefix}{LOGIN}", database).set(password=PASSWORD)
    return owner.render_as_string(hide_password=False), login.render_as_string(hide_password=False)


async def _offers_vector(t: DataTemplate, database: str) -> bool:
    db = DataDb(t, database).engine(t.migrate_role)
    try:
        async with db.connect() as conn:
            found = await conn.execute(
                text("SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name = 'vector')")
            )
            return bool(found.scalar())
    finally:
        await db.dispose()


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def _healthy(url: str, server: subprocess.Popen[bytes]) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + STARTS_WITHIN
    async with httpx.AsyncClient() as client:
        while loop.time() < deadline:
            assert server.poll() is None, "a demo server stopped while starting"
            try:
                if (await client.get(url, timeout=1)).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.1)
    raise AssertionError("a demo server did not answer its health check")


@asynccontextmanager
async def _servers(env: Mapping[str, str], logs: Path) -> AsyncIterator[dict[Server, str]]:
    """The demo's two servers, Demo chat on and off, started together, each logging to
    ``<logs>/<on|off>.log``; each one's MCP URL."""
    ports: dict[Server, int] = {"on": _free_port(), "off": _free_port()}
    started: dict[Server, subprocess.Popen[bytes]] = {}
    try:
        for server, port in ports.items():
            with (logs / f"{server}.log").open("wb") as out:
                started[server] = subprocess.Popen(
                    [sys.executable, "-m", "uvicorn", "daimon.adapters.mcp.demo_app:create_demo_app",
                     "--factory", "--host", "127.0.0.1", "--port", str(port)],
                    env={**env, "DAIMON_MCP__PUBLIC_URL": f"http://127.0.0.1:{port}",
                         "DAIMON_FEATURES__DEMO_WORKSPACE": server},
                    stdout=out, stderr=subprocess.STDOUT,
                )  # fmt: skip
        await asyncio.gather(
            *(_healthy(f"http://127.0.0.1:{ports[s]}/healthz", p) for s, p in started.items())
        )
        yield {server: f"http://127.0.0.1:{port}/mcp" for server, port in ports.items()}
    finally:
        for process in started.values():
            process.terminate()
        for process in started.values():
            process.wait(timeout=10)


@pytest_asyncio.fixture
async def demo_login(data_template: DataTemplate) -> AsyncIterator[None]:
    """Drops the store login the seed makes: a role is the server's, so it would outlive the
    test's database and show up among the run's roles."""
    yield
    async with superuser(data_template.server) as su:
        await su.execute(text(f'DROP ROLE IF EXISTS "{data_template.prefix}{LOGIN}"'))


@pytest_asyncio.fixture
async def booted(
    data_template: DataTemplate, demo_login: None, tmp_path: Path
) -> AsyncIterator[Booted]:
    database = await clone_database(data_template, "demo")
    owner_url, data_url = _urls(data_template, database)
    try:
        if not await _offers_vector(data_template, database):
            if REQUIRE_VECTOR:
                pytest.fail("DAIMON_REQUIRE_VECTOR=1, but this server does not offer pgvector")
            pytest.skip("the demo searches by meaning, and this server does not offer pgvector")
        await seed(
            owner_url, data_url, PASSWORD, now=datetime.now(UTC), prefix=data_template.prefix
        )
        env = {
            **os.environ,
            "PYTHONUNBUFFERED": "1",
            "DAIMON_DATABASE__URL": owner_url,
            "DAIMON_DATA_STORE__URL": data_url,
            PREFIX_ENV: data_template.prefix,
            "DAIMON_MCP__JWT_SECRET": SECRET,
            "DAIMON_CRYPTO__KEYS": CRYPTO_KEY,
            # The operator's commands say when nothing reads what they change; here it does.
            "DAIMON_FEATURES__DEMO_WORKSPACE": "on",
        }
        async with _servers(env, tmp_path) as servers:
            logs: dict[Server, Path] = {server: tmp_path / f"{server}.log" for server in servers}
            yield Booted(Stack(owner_url, SECRET, servers, env), logs)
    finally:
        await drop_database(data_template, database)


type Logged = tuple[str, tuple[tuple[str, str], ...]]
"""An error line of a server's log: its event, and each exception's type and words."""
REFUSED_EVENT = "Error calling tool 'call_tool'"
"""What FastMCP logs, at error level, for a call through its `call_tool` that is refused. It
names the proxy, not the tool asked for; the refusal's answer is the exception's words."""


def _errors(log: str) -> Counter[Logged]:
    """Each line of a server's log at error level or above, counted."""
    lines = (json.loads(line) for line in log.splitlines() if line.startswith("{"))
    return Counter(
        (line["event"], tuple((e["exc_type"], e["exc_value"]) for e in line.get("exception", [])))
        for line in lines
        if line["level"] in ("error", "critical")
    )


def _refusals(answers: Iterable[str]) -> Counter[Logged]:
    """The error lines a server logs for the refused calls whose answers are ``answers``."""
    return Counter((REFUSED_EVENT, (("ToolError", answer),)) for answer in answers)


def _line(event: str, exc_type: str, words: str) -> str:
    exception = [{"exc_type": exc_type, "exc_value": words}]
    return json.dumps({"event": event, "level": "error", "exception": exception})


#: Server logs against one refused call answered "refused", and whether they hold.
LOGS: Mapping[str, tuple[list[str], bool]] = {
    "the refusal": ([_line(REFUSED_EVENT, "ToolError", "refused")], True),
    "the refusal and another tool error": (
        [_line(REFUSED_EVENT, "ToolError", "refused"), _line(REFUSED_EVENT, "ToolError", "boom")],
        False,
    ),
    "the refusal twice": ([_line(REFUSED_EVENT, "ToolError", "refused")] * 2, False),
    "no refusal": ([], False),
    "another error instead": ([_line("Exception in ASGI application", "KeyError", "x")], False),
}


@pytest.mark.parametrize("log", list(LOGS))
def test_a_server_logs_no_error_but_each_refused_call(log: str) -> None:
    lines, holds = LOGS[log]
    assert (_errors("\n".join(lines)) == _refusals(["refused"])) is holds


async def test_the_scripted_conversation_holds_against_a_booted_server(booted: Booted) -> None:
    """The batch's proof, as `script.json` writes it. The operator applies the first
    workspace's file, binds its notes connection and links alice and bob; each then reads the
    notes they or every reader of the room may read, and nothing more, through each revision,
    an unlink and a loss applied without confirmation. The slice's turns run unchanged: a
    search for "budget", one day, gives the day the word is in, where the made-up vectors alone
    rank another day first and a plain read lists another first; one for "quarterly outlook",
    whose words are in no day, gives the day the made-up vectors rank first (the made-up
    embedder ranks by a hash of the text, not by meaning); bob cannot undo alice's rename of a
    day he reads, asked where she made it, and she then can. Every answered call left one
    receipt of its own and every refused call none, and no receipt holds a title; the named
    receipts hold the decision's items, revision and place. The second workspace names the
    same connection and binds none: the tool is not offered there, refused as a name the
    server does not have. The second server, Demo chat off, offers neither the notes tool nor
    Demo chat's own, and refuses both. Each server logs an error for each call it refused, and
    nothing else."""
    done = await converse(DEFAULT_SCRIPT, booted.stack)
    calls = [c for step in Script.load().steps if isinstance(step, Turn) for c in step.calls]
    # Each call not offered is compared with one call of a name the server does not have.
    assert len(done.refused) == sum(c.refused + c.not_offered for c in calls)
    logged = {server: _errors(log.read_text()) for server, log in booted.logs.items()}
    assert logged == {
        server: _refusals(r.answer for r in done.refused if r.server == server)
        for server in booted.logs
    }


async def test_the_seed_runs_again_after_a_failure_and_renews_the_directory(
    data_template: DataTemplate, data_db: DataDb, demo_login: None
) -> None:
    """A seed that failed partway finishes when it is run again, and each run renews the
    directories' answers, which a demo left for a week would otherwise outlive."""
    owner_url, data_url = _urls(data_template, data_db.name)
    now = datetime(2026, 12, 8, 9, 0, tzinfo=UTC)

    async def source_went_away(world: World, chat: MadeUpChat, now: datetime) -> Counts:
        raise ConnectionError("the chat source went away")

    with pytest.raises(ConnectionError, match="went away"):
        await seed(owner_url, data_url, PASSWORD, now=now, prefix=data_template.prefix,
                   read_chat=source_went_away)  # fmt: skip
    first = await seed(owner_url, data_url, PASSWORD, now=now, prefix=data_template.prefix)
    later = now + timedelta(days=8)
    again = await seed(owner_url, data_url, PASSWORD, now=later, prefix=data_template.prefix)
    assert [one.created for one in first.values()] == [False, True], "the failed run made one"
    assert [(one.tenant_id, one.accounts, one.created) for one in again.values()] == [
        (one.tenant_id, one.accounts, False) for one in first.values()
    ]
    app = data_db.engine()
    counted: list[tuple[object, ...]] = []
    try:
        for ws in WORKSPACES.values():
            async with app.begin() as conn:
                await scope(conn, ws.tenant_id)
                counts = await conn.execute(
                    text(
                        "SELECT (SELECT count(*) FROM data.records), (SELECT count(*) FROM "
                        "data.sources), (SELECT min(valid_until) FROM dir_rooms)"
                    )
                )
                counted.append(tuple(counts.one()))
    finally:
        await app.dispose()
    until = later + FRESH_FOR
    assert counted == [(3, 1, until), (0, 1, until)], "three days in one, both renewed"
