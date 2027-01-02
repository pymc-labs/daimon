"""Teams turn deps, derived from settings like the other chat adapters', and its owner key."""

from __future__ import annotations

import asyncio
import functools
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.runtime import (
    _Shares,  # pyright: ignore[reportPrivateUsage]
    build_runtime,
)
from daimon.core.channel_budget_notice import spawn_budget_notice
from daimon.core.config import load_settings
from daimon.core.features.snapshot import deployment_on
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.process_owner import HardExit, hold_owner_key
from daimon.core.scope import DeploymentDefault
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.deps import build_turn_deps
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma import make_agent_env_echo_handler
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from .conftest import FakeSender, bot_token


@pytest.fixture(autouse=True)
def teams_apps_register() -> None:
    """Not here: these processes register, or fail to, by themselves."""


def test_turn_deps_carry_the_tool_safety_policy() -> None:
    """Without it, a Teams turn runs gated writes unconfirmed while tool safety is on."""
    settings = MagicMock()
    settings.crypto.keys = ()
    settings.mcp.public_url = None
    settings.tool_safety = ToolSafetyPolicy(enabled=True)

    deps = build_turn_deps(
        settings,
        build_fake_anthropic(make_agent_env_echo_handler()),
        MagicMock(),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        billing_config=None,
    )

    assert deps.tool_safety is settings.tool_safety, "Teams must gate writes like Discord and Slack"


class _Registry:
    """What the database shows of the runtime's owner key."""

    def __init__(self, engine: AsyncEngine, owner_key: int) -> None:
        self.engine, self.owner_key = engine, owner_key

    async def ask(self, sql: str, **params: object) -> tuple[object, ...]:
        async with self.engine.begin() as connection:
            rows = await connection.execute(text(sql), {"key": self.owner_key, **params})
            return tuple(rows.one()) if rows.returns_rows else ()

    async def row(self) -> tuple[object, ...]:
        return await self.ask(
            "SELECT platform, mode, last_seen_at IS NULL FROM message_workers "
            "WHERE owner_key = :key"
        )

    async def locked(self) -> tuple[object, ...]:
        """Whether another session finds the key taken."""
        return await self.ask("SELECT NOT pg_try_advisory_xact_lock(:key)")

    async def silent_for(self, seconds: int) -> None:
        await self.ask(
            "UPDATE message_workers SET last_seen_at = clock_timestamp() - "
            "CAST(:seconds AS integer) * interval '1 second' WHERE owner_key = :key",
            seconds=seconds,
        )

    async def beat_since(self) -> bool:
        [recent] = await self.ask(
            "SELECT last_seen_at > clock_timestamp() - interval '60 seconds' "
            "FROM message_workers WHERE owner_key = :key"
        )
        return recent is True


async def test_the_runtime_holds_a_teams_owner_key_until_it_closes(
    teams_process_env: None, db_clean: None, db_nullpool_engine: AsyncEngine
) -> None:
    """The owner key goes last: a clean stop is recorded only once everything else has ended."""
    at_cleanup: list[tuple[object, ...]] = []
    async with build_runtime(
        load_settings(_env_file=None),
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
    ) as runtime:
        registry = _Registry(db_nullpool_engine, runtime.owner_key)
        assert await registry.row() == ("teams", "reader", False)
        assert await registry.locked() == (True,)
        assert runtime.heartbeat.confirmed_at is not None
        assert not runtime.heartbeat.lost.is_set()

        @asynccontextmanager
        async def last_work() -> AsyncIterator[None]:
            at_cleanup.extend([await registry.row(), await registry.locked()])
            raise ConnectionError("nothing more to see")
            yield

        # A notice still being sent: the cleanup waits for it.
        spawn_budget_notice(
            sessionmaker=cast(Any, last_work),
            notifier=AsyncMock(),
            tenant_id=uuid.uuid4(),
            platform="teams",
            channel_id="19:channel@thread.tacv2",
            now=datetime.now(UTC),
        )
    assert at_cleanup == [("teams", "reader", False), (True,)]
    assert await registry.row() == ("teams", "reader", True)
    assert await registry.locked() == (False,)


@pytest.mark.parametrize(("silent", "goes_on"), [(130, True), (141, False)])
@pytest.mark.parametrize("judge", ["database", "own-clock"])
async def test_a_teams_process_gives_up_after_140_seconds_without_a_beat(
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    judge: str,
    silent: int,
    goes_on: bool,
) -> None:
    now = [1000.0]
    limits: list[float] = []
    async with build_runtime(
        load_settings(_env_file=None),
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
        hold_key=functools.partial(
            hold_owner_key,
            interval_s=0.01,
            clock=lambda: now[0],
        ),
        hard_exit=HardExit(pytest.fail, later=lambda after, _: limits.append(after)),
    ) as runtime:
        registry = _Registry(db_nullpool_engine, runtime.owner_key)
        if judge == "database":
            await registry.silent_for(silent)
        else:
            now[0] += silent
        if goes_on:

            async def beat_again() -> bool:
                return runtime.heartbeat.confirmed_at == now[0] and await registry.beat_since()

            assert await eventually(beat_again)
            assert not runtime.heartbeat.lost.is_set()
        else:
            async with hang_limit("the loss"):
                await runtime.heartbeat.lost.wait()
        assert limits == ([] if goes_on else [100])


async def test_a_writers_cleanup_gives_every_step_time() -> None:
    """The first step hangs, and then the first client: each of the rest still runs."""
    ran: list[str] = []

    async def hangs() -> None:
        ran.append("hangs")
        await asyncio.Event().wait()

    async def runs() -> None:
        ran.append("runs")

    begun = time.monotonic()
    for step in _Shares(0.1, (hangs, runs, runs)):
        await step()
    assert ran == ["hangs", "runs", "runs"]
    assert time.monotonic() - begun < 1

    @asynccontextmanager
    async def client(name: str) -> AsyncIterator[str]:
        try:
            yield name
        finally:
            ran.append(f"left {name}")
            if name == "one":
                await asyncio.Event().wait()

    exits = _Shares(0.1, (None, None))
    async with exits.bounded(client("two")) as two, exits.bounded(client("one")) as one:
        ran = [one, two]
    assert ran == ["one", "two", "left one", "left two"]


@pytest.mark.parametrize(("value", "on"), [("on", True), ("off", False), (None, False)])
async def test_the_setting_is_read_once_at_the_start(
    teams_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    value: str | None,
    on: bool,
) -> None:
    setting = "DAIMON_FEATURES__TEAMS_MESSAGE_LIFECYCLE"
    if value is not None:
        monkeypatch.setenv(setting, value)
    async with build_runtime(
        load_settings(_env_file=None),
        make_engine=lambda *_, **__: sibling_nullpool_engine(db_nullpool_engine),
    ) as runtime:
        monkeypatch.setenv(setting, "off" if on else "on")
        changed = load_settings(_env_file=None)
        assert deployment_on(changed, "teams_message_lifecycle", "teams") is not on
        mode = "writer" if on else "reader"
        teams = TeamsApp(runtime=runtime, sender=FakeSender(), commands={}, bot_token=bot_token)
        assert (teams._writes, teams._admissions.mode) == (on, mode)
        assert runtime.writes_messages is on
        registry = _Registry(db_nullpool_engine, runtime.owner_key)
        assert await registry.row() == ("teams", mode, False)
