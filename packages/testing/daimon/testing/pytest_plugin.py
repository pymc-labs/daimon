"""Shared database preflight and Hypothesis profiles, discovered through the pytest11
entry point."""

from __future__ import annotations

import os
import sys
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, cast

import pytest
import pytest_asyncio
import structlog
from daimon.testing.time_limits import shorten_time_limit
from hypothesis import settings

if TYPE_CHECKING:
    from aiohttp.abc import AbstractStreamWriter
    from anthropic import AsyncAnthropic
    from anthropic.types.beta import FileMetadata
    from daimon.testing.db import DatabasePreflight


# Every property test runs `ci` unless it says otherwise; `--hypothesis-profile=full` runs
# twenty times the examples. No deadline: a shared runner's pauses are not the code's.
settings.register_profile("ci", max_examples=100, deadline=None)
settings.register_profile("full", max_examples=2_000, deadline=None)
settings.load_profile("ci")


def use_plain_console_tracebacks() -> None:
    """Render exceptions in structlog's unconfigured console output as plain text.

    Without a configured chain, `log.exception(...)` goes through structlog's default
    `ConsoleRenderer`, which formats the traceback with `rich` and syntax-highlights every
    frame's source through pygments: about a second of CPU per logged exception, and many
    tests exercise a failure path that logs one. The default processors are shared with
    `structlog.reset_defaults()`, so switching the formatter on that instance also holds
    after a test resets structlog. Which exceptions are logged, and the event fields that
    carry them, do not change; only the traceback's text layout does.
    """
    for processor in structlog.get_config()["processors"]:
        if isinstance(processor, structlog.dev.ConsoleRenderer):
            processor.exception_formatter = structlog.dev.plain_traceback


def ignore_env_file(path: Path) -> None:
    """Make every settings class read the developer's own `.env` as empty.

    Settings default to `.env` in the working directory, so a run from a checkout set up to
    start the stack would test that developer's values. Only this one file is skipped: a test
    that writes its own `.env` and reads it from there still can.
    """
    from pydantic_settings import DotEnvSettingsSource

    skipped = path.resolve()
    read = DotEnvSettingsSource._read_env_file  # pyright: ignore[reportPrivateUsage]

    def read_unless_skipped(
        self: DotEnvSettingsSource, file_path: Path
    ) -> Mapping[str, str | None]:
        return {} if file_path.resolve() == skipped else read(self, file_path)

    DotEnvSettingsSource._read_env_file = read_unless_skipped  # pyright: ignore[reportPrivateUsage]


def let_aioresponses_answer_new_aiohttp() -> None:
    """Give aioresponses' faked responses the argument aiohttp 3.14 made required.

    aioresponses 0.7.9 builds a `ClientResponse` without `stream_writer`. For a request that
    was already sent, aiohttp reads only its `output_size`. Remove this once a release of
    aioresponses passes it.
    """
    try:
        import aioresponses.core as fake
        from aiohttp import ClientResponse
    except ImportError:  # a package tested on its own may not install them
        return
    already_sent = cast("AbstractStreamWriter", SimpleNamespace(output_size=0))
    fake.__dict__["ClientResponse"] = partial(ClientResponse, stream_writer=already_sent)


def pytest_configure(config: pytest.Config) -> None:
    ignore_env_file(config.rootpath / ".env")
    let_aioresponses_answer_new_aiohttp()
    use_plain_console_tracebacks()
    # Tests run with artifacts in every workspace, off for an agent as deployed; a test of
    # the list sets its own, and one of pages turns them on (`features={"artifacts": "on"}`).
    os.environ.setdefault("DAIMON_ARTIFACT_PAGES__WORKSPACES", "*")


@contextmanager
def restoring_structlog_config() -> Iterator[None]:
    """Put structlog's global configuration back the way it was on exit.

    Production setup (`configure_logging`, which app factories such as `create_mcp_app`
    call) swaps in an INFO-filtering, JSON-rendering chain for the whole process. Left in
    place, it drops the debug events a later test captures with
    `structlog.testing.capture_logs()`, which replaces only the processors, so whether that
    test passes depends on what ran before it on the same worker.
    """
    was_configured = structlog.is_configured()
    saved = structlog.get_config()
    saved["processors"] = list(saved["processors"])
    saved_hooks = (sys.excepthook, threading.excepthook)
    try:
        yield
    finally:
        # `configure_logging` also installs the uncaught-exception hooks and names the
        # process, and a shutdown marks every later line; none of that outlives the test.
        sys.excepthook, threading.excepthook = saved_hooks
        logging_setup = sys.modules.get("daimon.core.logging_setup")
        if logging_setup is not None:
            logging_setup.clear_process_state()
        observability = sys.modules.get("daimon.core.observability")
        if observability is not None:
            observability.set_unraisable_logger(None)
        if not was_configured:
            structlog.reset_defaults()
        elif structlog.get_config() != saved:
            structlog.configure(**saved)


@pytest.fixture(autouse=True)
def _restore_structlog_config() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]
    with restoring_structlog_config():
        yield


@pytest.fixture
def room_admission_db_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the per-query budget out of tests of the relay and routine paths."""
    monkeypatch.setattr("daimon.core.stores.discord_admission_kv._DB_STEP_S", 3.0)
    monkeypatch.setattr("daimon.core.discord_admission._SEND_MARGIN_S", 3.0)


@pytest.fixture
def approval_card_work_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave room for real database work in tests of approval-card callers."""
    monkeypatch.setattr("daimon.adapters.discord.room_write_approval._EDIT_BUDGET_S", 60.0)


@pytest.fixture
def short_time_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[ModuleType, str, float], None]:
    """Shorten a registered production limit for one test, then restore it."""
    return lambda owner, name, seconds: shorten_time_limit(monkeypatch, owner, name, seconds)


@pytest.fixture
def fire_error_write_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the write of a failed run room on a slow machine; no test waits this limit out."""
    monkeypatch.setattr("daimon.core.fire.failure.FIRE_ERROR_WRITE_TIMEOUT_S", 10.0)


@pytest.fixture(autouse=True)
def _cancel_background_work() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]
    """Card edits and agent face renders finish in the background; one test's stalled
    edit or render must not hold the next test's card, database or back-off state."""
    yield
    faces = sys.modules.get("daimon.core.agent_identity")
    if faces is not None:
        faces.cancel_pending_agent_faces()
    cards = sys.modules.get("daimon.core.posted_controls.lifecycle")
    if cards is not None:
        cards.cancel_pending_card_edits()


@pytest.fixture(autouse=True)
def _forget_late_turn_costs() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]
    """`LATE_TURN_COSTS` is one process-wide store keyed by (session id, observation id), and
    tests reuse the ids "session" and "usage": a debit settled by one test would be shown
    in the next test's footer, and an edit still waiting to retry would hold its `wait()`."""
    yield
    module = sys.modules.get("daimon.core.provider_turn_cost")
    if module is not None:
        costs = module.LATE_TURN_COSTS
        for task in list(costs._shows):
            task.cancel()
        costs._shows.clear()
        costs._settled.clear()
        costs._waiting.clear()


@pytest_asyncio.fixture(autouse=True)
async def _drain_ops_events() -> AsyncIterator[None]:  # pyright: ignore[reportUnusedFunction]
    """Write a test's coalesced ops events in its own teardown: on the shared loop a pending
    write would otherwise log in, or merge with, a later test."""
    yield
    ops_events = sys.modules.get("daimon.core.ops_events")
    if ops_events is not None:
        await ops_events.drain_ops_events()


@pytest.fixture
def instant_routine_file_settle(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run a routine fire's generated-file settle polls without waiting them out.

    The scheduler calls `collect_routine_files` with its default real `asyncio.sleep`,
    so every routine fire that reaches file collection waits the 6 s settle floor on
    empty listings. Every listing poll and the settle rule still run; only the sleep
    between polls is instant. Core's output-delivery tests prove the real schedule.
    """
    import asyncio

    from daimon.core import output_delivery, routine_files

    real_poll = output_delivery.poll_output_files

    async def no_wait(_delay: float) -> None:
        await asyncio.sleep(0)

    async def poll(
        client: AsyncAnthropic, *, session_id: str, sleep: Callable[[float], Awaitable[None]]
    ) -> dict[str, FileMetadata]:
        del sleep  # The real `asyncio.sleep` the scheduler passes by default.
        return await real_poll(client, session_id=session_id, sleep=no_wait)

    monkeypatch.setattr(routine_files, "poll_output_files", poll)


def _schema_cache_key(request: pytest.FixtureRequest) -> object:
    """Resolve the same schema dependency as the requesting fixture."""
    return request.getfixturevalue("db_schema")


@pytest.hookimpl(tryfirst=True)
def pytest_fixture_setup(fixturedef: pytest.FixtureDef[object]) -> None:
    """Key only our admission fixture by its resolved schema, before setup.

    Conftests re-export session schemas as distinct fixture definitions. The
    default cache key (an indirect parameter, normally None) ignores that
    change. Use FixtureDef's cache-key method for admission only: engines
    retain their normal lifetimes, dynamic fixture requests work identically,
    and database-free collection neither reads a DSN nor imports models.
    """
    if (
        fixturedef.argname == "db_preflight"
        and fixturedef.func.__module__ == __name__
        and fixturedef.func.__name__ == "db_preflight"
    ):
        fixturedef.cache_key = _schema_cache_key


@pytest.fixture(scope="session")
def db_preflight(db_schema: str) -> DatabasePreflight:
    """Admit the configured test database before any shared engine fixture runs.

    Import lazily so database-free tests do not load models or defer name writes.
    Existing conftests importing shared DB fixtures need no additional imports.
    """
    from daimon.testing.db import preflight_test_database

    return preflight_test_database(db_schema)


@pytest.fixture
def provider_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """The deployment holds a key for every provider, so each one is on in every team.

    A call no fake answers never leaves the machine."""
    import httpx
    from daimon.core.provider_keys import DEFAULT_KEY_ENV

    send = httpx.AsyncHTTPTransport.handle_async_request

    async def local_only(self: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        if request.url.host not in ("127.0.0.1", "localhost"):
            raise httpx.ConnectError(f"a test reached for {request.url.host}")
        return await send(self, request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", local_only)

    for name in DEFAULT_KEY_ENV.values():
        monkeypatch.setenv(name, "test-key")


@pytest.fixture
def plain_cards(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The plain card, reactions and in-place answer: the older mode the chat defaults left.

    The admission reads these from the process env, so each set is cleared with the test."""
    from daimon.core.features.deployment import env_features
    from daimon.testing.settings_mock import PLAIN_CARDS

    for key, value in PLAIN_CARDS.items():
        monkeypatch.setenv(f"DAIMON_FEATURES__{key.upper()}", value)
    env_features.cache_clear()
    yield
    monkeypatch.undo()
    env_features.cache_clear()
