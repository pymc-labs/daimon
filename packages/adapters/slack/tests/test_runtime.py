"""Tests for SlackRuntime construction and build_runtime bootstrap."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.slack.runtime import (
    SlackRuntime,
    StopClock,
    _shared,  # pyright: ignore[reportPrivateUsage]
    build_runtime,
    cut_off,
)
from daimon.core.channel_budget_notice import BudgetNotice, spawn_budget_notice
from daimon.core.config import Settings, load_settings
from daimon.core.context_provider import McpProvider
from daimon.core.errors import DefaultsError
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.process_owner import HardExit, OwnerHeartbeat, hold_owner_key
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.hang_limit import HANG_LIMIT_S, hang_limit
from daimon.testing.stopped_clock import stopped_clock
from daimon.testing.turn_fakes import deps_for
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs


def _isolate_settings_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Strip DAIMON_* env vars + repo .env so tests see exactly what they construct."""
    for name in list(os.environ):
        if name.startswith("DAIMON_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")


def _unheld(*_args: object, **_limits: object) -> AbstractAsyncContextManager[OwnerHeartbeat]:
    """No owner key: the database host of these settings does not exist."""
    return nullcontext(OwnerHeartbeat())


class TestSlackRuntime:
    def test_is_frozen_dataclass(self) -> None:
        assert dataclasses.is_dataclass(SlackRuntime), "SlackRuntime should be a dataclass"
        fields = {f.name for f in dataclasses.fields(SlackRuntime)}
        assert fields == {
            "settings",
            "anthropic",
            "sessionmaker",
            "billing_config",
            "http_client",
            "resolver_cache",
            "turn_deps",
            "deployment_default",
            "slack_http",
            "group_members",
            "dm_bursts",
            "notice_keys",
            "noticed_files",
            "connections",
            "confirmations",
            "owner_key",
            "heartbeat",
            "message_mode",
            "stop_clock",
        }, (
            "expected exactly settings/anthropic/sessionmaker/billing_config/http_client/"
            "resolver_cache/turn_deps/deployment_default/"
            f"slack_http/group_members/dm_bursts/notice_keys/noticed_files/connections/confirmations/"
            f"owner_key/heartbeat/message_mode/stop_clock fields, "
            f"got {fields}"
        )

    def test_frozen(self) -> None:
        """SlackRuntime should be immutable (frozen=True)."""
        rt = SlackRuntime(
            settings=MagicMock(),  # pyright: ignore[reportArgumentType]  # stub for structural test
            anthropic=MagicMock(),  # pyright: ignore[reportArgumentType]
            sessionmaker=MagicMock(),  # pyright: ignore[reportArgumentType]
            billing_config=None,
            http_client=MagicMock(),  # pyright: ignore[reportArgumentType]
            resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]
            turn_deps=deps_for(),
        )
        with pytest.raises(dataclasses.FrozenInstanceError):
            rt.settings = MagicMock()  # type: ignore[misc]  # intentionally testing frozen


def test_fernet_is_built_once_per_runtime() -> None:
    """Events reuse one cipher; the keys never change in-process."""
    key = Fernet.generate_key().decode()
    settings = MagicMock()
    settings.crypto.keys = (SecretStr(key),)
    rt = SlackRuntime(
        settings=settings,
        anthropic=MagicMock(),  # pyright: ignore[reportArgumentType]
        sessionmaker=MagicMock(),  # pyright: ignore[reportArgumentType]
        billing_config=None,
        http_client=MagicMock(),  # pyright: ignore[reportArgumentType]
        resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]
        turn_deps=MagicMock(),  # pyright: ignore[reportArgumentType]
    )

    assert rt.fernet is rt.fernet, "a second event must reuse the first event's cipher"
    assert decrypt_token(rt.fernet, encrypt_token(Fernet(key.encode()), "xoxb-t")) == "xoxb-t", (
        "the cipher decrypts tokens sealed with the configured key"
    )


def test_fernet_without_keys_raises_on_every_access() -> None:
    """A missing key set stays a per-event failure, not a cached one."""
    settings = MagicMock()
    settings.crypto.keys = ()
    rt = SlackRuntime(
        settings=settings,
        anthropic=MagicMock(),  # pyright: ignore[reportArgumentType]
        sessionmaker=MagicMock(),  # pyright: ignore[reportArgumentType]
        billing_config=None,
        http_client=MagicMock(),  # pyright: ignore[reportArgumentType]
        resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]
        turn_deps=MagicMock(),  # pyright: ignore[reportArgumentType]
    )

    for _ in range(2):
        with pytest.raises(ValueError, match="crypto.keys is empty"):
            _ = rt.fernet


async def test_build_runtime_yields_wired_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """build_runtime yields a SlackRuntime with non-None sessionmaker and anthropic."""
    _isolate_settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "test-signing-secret")
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test-token")
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]

    async with build_runtime(settings, hold_key=_unheld) as runtime:
        assert runtime.sessionmaker is not None, "build_runtime must wire a non-None sessionmaker"
        assert runtime.anthropic is not None, "build_runtime must wire a non-None anthropic client"
        assert runtime.http_client is not None, "build_runtime wires an http_client"
        provider = runtime.turn_deps.context_providers.provider
        assert isinstance(provider, McpProvider)
        task = provider._keepwarm_task
        assert task is not None and not task.done()
    assert task.done()
    assert provider.client.is_closed


async def test_build_runtime_opens_one_slack_session_and_closes_it_on_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every per-event Slack client reuses one pool, released when the process stops."""
    _isolate_settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "test-signing-secret")
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test-token")
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]

    async with build_runtime(settings, hold_key=_unheld) as runtime:
        session = runtime.slack_http
        assert session is not None, "build_runtime wires the shared Slack session"
        assert not session.closed, "the session is open while the runtime is live"
    assert session.closed, "leaving build_runtime closes the shared Slack session"


async def test_main_guard_exits_cleanly_when_slack_unconfigured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """main() calls sys.exit(0) when no DAIMON_SLACK__* env vars are set."""
    _isolate_settings_env(monkeypatch)
    # No DAIMON_SLACK__* vars set, so settings.slack is None

    from daimon.adapters.slack.__main__ import main

    with pytest.raises(SystemExit) as exc_info:
        await main()

    assert exc_info.value.code == 0, (
        "guard must exit cleanly with code 0 when Slack is unconfigured"
    )


async def test_shutdown_waits_for_a_budget_notice_still_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deploy during a refusal must not strand its notice once the engine is gone."""
    _isolate_settings_env(monkeypatch)
    monkeypatch.setenv("DAIMON_SLACK__SIGNING_SECRET", "test-signing-secret")
    monkeypatch.setenv("DAIMON_SLACK__APP_TOKEN", "xapp-test-token")
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]

    @asynccontextmanager
    async def slow_session() -> AsyncIterator[None]:
        await asyncio.sleep(0.2)
        raise RuntimeError("database gone")
        yield

    async def notifier(notice: BudgetNotice) -> int:
        return 0

    async with build_runtime(settings, hold_key=_unheld):
        spawn_budget_notice(
            sessionmaker=cast(Any, slow_session),
            notifier=notifier,
            tenant_id=uuid.uuid4(),
            platform="slack",
            channel_id="C1",
            now=datetime.now(UTC),
        )
        notices = [t for t in asyncio.all_tasks() if t.get_name() == "channel_budget.notice"]

    assert notices, "the refusal spawned a notice"
    assert all(t.done() for t in notices), "shutdown drained it before disposing the engine"


class _Engines:
    """The engines of one runtime on the test database, and the order in which things close."""

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self.by_role: dict[str, AsyncEngine] = {}
        self.order: list[str] = []
        self.keys: list[int] = []

    def make(self, *_: object, role: str, **__: object) -> AsyncEngine:
        name = {"app": "app engine disposed", "advisory_lock": "lock engine disposed"}[role]
        made = self.by_role[role] = sibling_nullpool_engine(self.engine)
        event.listen(made.sync_engine, "engine_disposed", lambda _: self.order.append(name))
        return made

    @asynccontextmanager
    async def hold(
        self, engine: AsyncEngine, owner_key: int, *identity: Any, **limits: Any
    ) -> AsyncIterator[OwnerHeartbeat]:
        """The real owner key, with its place in the order."""
        self.keys.append(owner_key)
        async with hold_owner_key(engine, owner_key, *identity, **limits) as heartbeat:
            self.order.append("held")
            yield heartbeat
        self.order.append("released")

    async def ask(self, sql: str) -> tuple[object, ...]:
        async with self.engine.begin() as connection:
            return tuple((await connection.execute(text(sql), {"key": self.keys[0]})).one())

    async def state(self) -> tuple[object, ...]:
        """Who is registered under the key, whether it has stopped, and whether it is taken."""
        return (
            *await self.ask(
                "SELECT platform, mode, last_seen_at IS NULL FROM message_workers "
                "WHERE owner_key = :key"
            ),
            *await self.ask("SELECT NOT pg_try_advisory_xact_lock(:key)"),
        )


async def test_the_runtime_holds_a_slack_owner_key_until_it_has_closed(
    slack_process_env: None, db_clean: None, db_nullpool_engine: AsyncEngine
) -> None:
    """The key goes last: a clean stop is recorded only once everything else has ended."""
    engines = _Engines(db_nullpool_engine)
    at_cleanup: list[tuple[object, ...]] = []
    async with build_runtime(
        load_settings(_env_file=None), make_engine=engines.make, hold_key=engines.hold
    ) as runtime:
        assert runtime.owner_key == engines.keys[0]
        assert await engines.state() == ("slack", "reader", False, True)
        assert runtime.heartbeat.fresh(within_s=140)

        @asynccontextmanager
        async def last_work() -> AsyncIterator[None]:
            at_cleanup.append(await engines.state())
            raise ConnectionError("nothing more to see")
            yield

        # A notice still being sent: the cleanup waits for it.
        spawn_budget_notice(
            sessionmaker=cast(Any, last_work),
            notifier=AsyncMock(),
            tenant_id=uuid.uuid4(),
            platform="slack",
            channel_id="C1",
            now=datetime.now(UTC),
        )
    assert at_cleanup == [("slack", "reader", False, True)]
    assert await engines.state() == ("slack", "reader", True, False)
    assert engines.order == ["held", "app engine disposed", "released", "lock engine disposed"]


async def test_the_owner_key_gets_its_own_engine_and_the_give_up_time(
    monkeypatch: pytest.MonkeyPatch, slack_process_env: None, db_nullpool_engine: AsyncEngine
) -> None:
    engines = _Engines(db_nullpool_engine)
    hard_exit = HardExit()
    given: list[tuple[tuple[object, ...], dict[str, object]]] = []

    def hold(*args: object, **limits: object) -> AbstractAsyncContextManager[OwnerHeartbeat]:
        given.append((args, limits))
        return nullcontext(OwnerHeartbeat())

    async with build_runtime(
        load_settings(_env_file=None), make_engine=engines.make, hold_key=hold, hard_exit=hard_exit
    ) as runtime:
        [(args, limits)] = given
        assert args == (engines.by_role["advisory_lock"], runtime.owner_key, "slack", "reader")
        assert limits.pop("hard_exit") is hard_exit
        assert limits == {"give_up_s": 140, "silent_for_s": 140}


@pytest.mark.parametrize("fails", ["the settings", "the lock", "a client"])
async def test_a_failed_start_closes_both_engines_and_gives_the_key_back(
    fails: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    slack_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
) -> None:
    engines = _Engines(db_nullpool_engine)
    opened: list[httpx.AsyncClient] = []
    open_http = httpx.AsyncClient.__init__

    def http_client(client: httpx.AsyncClient, **kwargs: Any) -> None:
        opened.append(client)
        open_http(client, **kwargs)

    def slack_session(**_: object) -> aiohttp.ClientSession:
        raise OSError("no session")

    monkeypatch.setattr(httpx.AsyncClient, "__init__", http_client)
    monkeypatch.setattr(aiohttp, "ClientSession", slack_session)
    if fails == "the settings":
        (tmp_path / "config.yaml").write_text("default: [")
        monkeypatch.setenv("DAIMON_DEFAULTS_ROOT", str(tmp_path))

    def make(*args: object, role: str, **kwargs: object) -> AsyncEngine:
        made = engines.make(*args, role=role, **kwargs)
        if fails == "the lock" and role == "advisory_lock":

            def refuse(*_: object) -> None:
                raise ConnectionRefusedError("no database")

            event.listen(made.sync_engine, "do_connect", refuse)
        return made

    with pytest.raises((OSError, DefaultsError)) as failed:
        async with build_runtime(
            load_settings(_env_file=None), make_engine=make, hold_key=engines.hold
        ):
            pytest.fail("no runtime is handed out")
    assert sorted(each for each in engines.order if each.endswith("disposed")) == [
        "app engine disposed",
        "lock engine disposed",
    ]
    if fails == "a client":
        assert str(failed.value) == "no session"
        assert opened, "the clients open behind the key"
        assert engines.order[0] == "held"
        assert await engines.state() == ("slack", "reader", True, False)
    else:
        assert isinstance(failed.value, OSError) is (fails == "the lock")
        assert opened == [], "nothing connects anywhere"
        assert "held" not in engines.order


@pytest.mark.parametrize("closing", ["hangs", "fails"])
async def test_a_failed_start_ends_with_its_own_error_though_no_engine_closes(
    closing: str,
    monkeypatch: pytest.MonkeyPatch,
    slack_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
) -> None:
    """A pooled connection whose network went silent never answers the closing. Nothing else
    ends the process here: no owner key is held whose loss would."""
    engines = _Engines(db_nullpool_engine)
    dispose = AsyncEngine.dispose
    limits: list[float] = []

    async def broken(engine: AsyncEngine, close: bool = True) -> None:
        if engine not in engines.by_role.values():
            await dispose(engine, close)
            return
        assert limits == [100], "the last resort is set before anything closes"
        if closing == "hangs":
            await asyncio.Event().wait()
        else:
            raise ConnectionResetError("closing failed")

    def hold(*_args: object, **_limits: object) -> AbstractAsyncContextManager[OwnerHeartbeat]:
        raise ConnectionRefusedError("no lock")

    monkeypatch.setattr(AsyncEngine, "dispose", broken)
    with capture_logs() as logs, pytest.raises(ConnectionRefusedError, match="no lock"):
        async with (
            hang_limit("the start to fail"),
            build_runtime(
                load_settings(_env_file=None),
                make_engine=engines.make,
                hold_key=hold,
                stop_clock=StopClock(engine_s=0),
                hard_exit=HardExit(pytest.fail, later=lambda after, _: limits.append(after)),
            ),
        ):
            pytest.fail("no runtime is handed out")
    how = {"hangs": "timed_out", "fails": "failed"}[closing]
    event_name = f"process_owner.engine_close_{how}"
    assert [line["engine"] for line in logs if line["event"] == event_name] == ["app", "owner"]


def test_a_runtime_built_by_hand_reads_as_lost() -> None:
    """Whoever needs a live process says so: nothing may take silence for a heartbeat."""
    runtime = SlackRuntime(
        settings=MagicMock(),
        anthropic=MagicMock(),
        sessionmaker=MagicMock(),
        billing_config=None,
        http_client=MagicMock(),
        resolver_cache=MagicMock(),
        turn_deps=deps_for(),
    )
    assert not runtime.heartbeat.fresh(within_s=140)


async def test_a_cleanup_that_hangs_does_not_keep_the_rest_open(
    monkeypatch: pytest.MonkeyPatch,
    slack_process_env: None,
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
) -> None:
    """Each step and each client has a share of the time; the key still goes last."""
    engines = _Engines(db_nullpool_engine)
    release = asyncio.Event()
    # Only a failure waits for it: the step ignores every cancel, a time-out's included.
    hang = asyncio.get_running_loop().call_later(HANG_LIMIT_S, release.set)
    close_session = aiohttp.ClientSession.close

    async def hangs(session: aiohttp.ClientSession) -> None:
        try:
            await release.wait()
        finally:
            await close_session(session)

    @asynccontextmanager
    async def ignores_its_cancel() -> AsyncIterator[None]:
        while not release.is_set():
            with suppress(asyncio.CancelledError):
                await release.wait()
        raise ConnectionError("nothing more to see")
        yield

    monkeypatch.setattr(aiohttp.ClientSession, "close", hangs)
    with capture_logs() as logs:
        async with build_runtime(
            load_settings(_env_file=None),
            make_engine=engines.make,
            hold_key=engines.hold,
            stop_clock=StopClock(limit_s=0.3),
        ):
            spawn_budget_notice(
                sessionmaker=cast(Any, ignores_its_cancel),
                notifier=AsyncMock(),
                tenant_id=uuid.uuid4(),
                platform="slack",
                channel_id="C1",
                now=datetime.now(UTC),
            )
            notices = [t for t in asyncio.all_tasks() if t.get_name() == "channel_budget.notice"]
            await asyncio.sleep(0)
    assert not release.is_set(), "nothing waited for the step"
    hang.cancel()
    release.set()
    await asyncio.gather(*notices, return_exceptions=True)
    assert engines.order == ["held", "app engine disposed", "released", "lock engine disposed"]
    assert await engines.state() == ("slack", "reader", True, False)
    cut = [line["step"] for line in logs if line["event"] == "slack.cleanup.step_timed_out"]
    assert {"budget_notices", "slack_http"} <= set(cut)
    assert len(cut) == len(set(cut))


async def test_an_error_in_the_body_leaves_though_a_client_does_not_close(
    monkeypatch: pytest.MonkeyPatch, slack_process_env: None, db_nullpool_engine: AsyncEngine
) -> None:
    engines = _Engines(db_nullpool_engine)
    close_session = aiohttp.ClientSession.close

    async def hangs(session: aiohttp.ClientSession) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            await close_session(session)

    monkeypatch.setattr(aiohttp.ClientSession, "close", hangs)
    with pytest.raises(RuntimeError, match="the body failed"):
        async with (
            hang_limit("the runtime to close"),
            build_runtime(
                load_settings(_env_file=None),
                make_engine=engines.make,
                hold_key=_unheld,
                stop_clock=StopClock(limit_s=0.3),
            ),
        ):
            raise RuntimeError("the body failed")


async def test_a_later_cleanup_step_gets_the_time_an_earlier_one_left() -> None:
    """81 s, of which 1 s stays for the clients: 80 / 3, then 75 / 2, then what is left."""
    with stopped_clock() as clock:
        began = clock.now()
        stop = StopClock(clock=clock.now)
        cut: list[tuple[str, float]] = []

        async def hangs(name: str) -> None:
            try:
                await asyncio.Event().wait()
            finally:
                cut.append((name, clock.now() - began))

        first, second, third = _shared(
            stop,
            ("first", lambda: asyncio.sleep(5)),
            ("second", lambda: hangs("second")),
            ("third", lambda: hangs("third")),
        )
        stop.begin()
        for step, seconds in ((first, 5.0), (second, 37.5), (third, 37.5)):
            running = asyncio.create_task(step())
            await clock.advance(seconds - 0.5)
            assert not running.done()
            await clock.advance(0.5)
            await clock.finish(running)
    assert cut == [("second", pytest.approx(42.5)), ("third", pytest.approx(80.0))]


def test_a_stop_has_one_limit_from_its_first_sign() -> None:
    now = [1000.0]
    stop = StopClock(clock=lambda: now[0])
    stop.begin()
    assert (stop.left(), stop.left_to_drain()) == (81.0, 76.0)
    now[0] += 10
    stop.begin()
    assert (stop.left(), stop.left_to_drain()) == (71.0, 66.0)
    now[0] += 69
    assert (stop.left(), stop.left_to_drain()) == (2.0, 0.0)
    now[0] += 69
    assert stop.left() == 0.0


async def test_work_over_its_limit_is_cancelled_and_not_waited_for() -> None:
    cancelled, release = asyncio.Event(), asyncio.Event()

    async def ignores_its_cancel() -> None:
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                cancelled.set()

    async def own_time_out() -> None:
        raise TimeoutError("its own")

    async def quick() -> None:
        pass

    async with hang_limit("the cut"):
        assert await cut_off(0, ignores_its_cancel()) is True
        await cancelled.wait()
        assert await cut_off(60, quick()) is False
        with pytest.raises(TimeoutError, match="its own"):
            await cut_off(60, own_time_out())
    release.set()
