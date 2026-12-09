"""The demo as a booted stack: a database of its own, seeded, the demo's server started in a
process of its own, and the scripted conversation's calls sent to it over HTTP as two people in
different places. The compose file's stack runs the same seed, server and script.

Over 5 seconds on purpose: the server is a real one, started as uvicorn starts it, because the
point is the tool path over HTTP; its start alone takes several seconds.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
from collections.abc import AsyncIterator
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
from daimon.testing.demo import FRESH_FOR, LOGIN, PREFIX_ENV, Script, converse, seed
from daimon.testing.sources.made_up_chat import MadeUpChat
from sqlalchemy import text

PASSWORD = "demo-app-pass"
SECRET = "demo-only-secret-demo-only-secret-0123"
CRYPTO_KEY = "ZGVtby1vbmx5LWtleS1kZW1vLW9ubHkta2V5LTAxMjM="
"""A throwaway Fernet key, as the compose file's."""
REQUIRE_VECTOR = os.environ.get("DAIMON_REQUIRE_VECTOR") == "1"
STARTS_WITHIN = 60.0
"""Seconds the server has to answer its health check."""


@dataclass(frozen=True, slots=True)
class Booted:
    """A seeded database's owner URL, the running server's MCP URL, and its log so far."""

    owner_url: str
    mcp_url: str
    log: Path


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
            assert server.poll() is None, "the demo server stopped while starting"
            try:
                if (await client.get(url, timeout=1)).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.1)
    raise AssertionError("the demo server did not answer its health check")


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
        port = _free_port()
        env = {
            **os.environ,
            "PYTHONUNBUFFERED": "1",
            "DAIMON_DATABASE__URL": owner_url,
            "DAIMON_DATA_STORE__URL": data_url,
            PREFIX_ENV: data_template.prefix,
            "DAIMON_MCP__JWT_SECRET": SECRET,
            "DAIMON_CRYPTO__KEYS": CRYPTO_KEY,
            "DAIMON_MCP__PUBLIC_URL": f"http://127.0.0.1:{port}",
            "DAIMON_FEATURES__DEMO_WORKSPACE": "on",
        }
        log = tmp_path / "server.log"
        with log.open("wb") as out:
            server = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "daimon.adapters.mcp.demo_app:create_demo_app",
                 "--factory", "--host", "127.0.0.1", "--port", str(port)],
                env=env, stdout=out, stderr=subprocess.STDOUT,
            )  # fmt: skip
        try:
            await _healthy(f"http://127.0.0.1:{port}/healthz", server)
            yield Booted(owner_url, f"http://127.0.0.1:{port}/mcp", log)
        finally:
            server.terminate()
            server.wait(timeout=10)
    finally:
        await drop_database(data_template, database)


def _errors(log: Path) -> list[str]:
    """The server's log events at error level or above."""
    lines = (json.loads(line) for line in log.read_text().splitlines() if line.startswith("{"))
    return [line["event"] for line in lines if line["level"] in ("error", "critical")]


async def test_the_scripted_conversation_holds_against_a_booted_server(booted: Booted) -> None:
    """Each path is proved by an answer only it gives. A search for "budget", one day, gives
    the day the word is in: the made-up vectors alone rank another day first, and a plain read
    lists another first. A search for "quarterly outlook", whose words are in no day, gives the
    day the made-up vectors rank first, which is neither a plain read's first nor nothing: so
    the vector ranking ran. The made-up embedder ranks by a hash of the text, not by meaning.
    bob cannot undo alice's rename of a day he reads, asked where she made it; she then can."""
    held = await converse(
        Script.load(), database_url=booted.owner_url, secret=SECRET, url=booted.mcp_url
    )
    assert len(held) == 13 and all(line.startswith("ok  ") for line in held), held
    assert _errors(booted.log) == [], "the demo starts and answers with no error"


async def test_the_seed_runs_again_after_a_failure_and_renews_the_directory(
    data_template: DataTemplate, data_db: DataDb, demo_login: None
) -> None:
    """A seed that failed partway finishes when it is run again, and each run renews main's
    room facts, which a demo left for a week would otherwise outlive."""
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
    assert (first.created, again.created) == (False, False), "the failed run made the workspace"
    assert again.tenant_id == first.tenant_id and again.accounts == first.accounts
    app = data_db.engine()
    try:
        async with app.begin() as conn:
            await scope(conn, first.tenant_id)
            counts = await conn.execute(
                text(
                    "SELECT (SELECT count(*) FROM data.records), "
                    "(SELECT count(*) FROM data.sources), "
                    "(SELECT fresh_until FROM data.ws_discord_audience_state)"
                )
            )
            records, sources, until = counts.one()
    finally:
        await app.dispose()
    assert (records, sources) == (3, 1), "one source, three days"
    assert until == later + FRESH_FOR, "main's room facts were renewed"
