"""Shared database preflight, discovered through the pytest11 entry point."""

from __future__ import annotations

import os
import sys
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

import pytest
import pytest_asyncio
import structlog

# The Teams library runs `load_dotenv(find_dotenv(usecwd=True))` when it is imported,
# which walks up from the working folder and loads the first `.env` it finds into the
# process. A test run must take its settings from the environment it was given, never
# from a `.env` in a parent folder, so this switches python-dotenv's loading off before
# any test module is imported. Set here because pytest loads this plugin first.
os.environ["PYTHON_DOTENV_DISABLED"] = "1"

if TYPE_CHECKING:
    from anthropic import AsyncAnthropic
    from anthropic.types.beta import FileMetadata
    from daimon.testing.db import DatabasePreflight
    from sqlalchemy.ext.asyncio import AsyncEngine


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


def pytest_configure() -> None:
    use_plain_console_tracebacks()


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
        # `configure_logging` also installs the uncaught-exception hooks, and a
        # service's shutdown marks every later line; none of that outlives the test.
        sys.excepthook, threading.excepthook = saved_hooks
        logging_setup = sys.modules.get("daimon.core.logging_setup")
        if logging_setup is not None:
            logging_setup.clear_shutting_down()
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
def production_log(capsys: pytest.CaptureFixture[str]) -> Iterator[Callable[[], str]]:
    """Production's whole logging setup (`configure_logging`, as each service starts it) at
    debug, for this test: structlog's JSON lines on stdout, and stdlib records (fastmcp's,
    uvicorn's, a library's warning) through its handlers on stderr, exceptions rendered as a
    deployment's log holds them. Yields what both streams got since the last call. The
    handlers it adds are taken away after the test, and pytest's own put back on root."""
    import logging

    from daimon.core.logging_setup import configure_logging

    root, fastmcp = logging.getLogger(), logging.getLogger("fastmcp")
    kept = (list(root.handlers), list(fastmcp.handlers), sys.unraisablehook)
    for handler in kept[0]:  # production's root has none of pytest's: it adds its own
        root.removeHandler(handler)
    try:
        configure_logging("DEBUG")

        def read() -> str:
            got = capsys.readouterr()
            return got.out + got.err

        yield read
    finally:
        for logger, handlers in ((root, kept[0]), (fastmcp, kept[1])):
            for handler in list(logger.handlers):
                logger.removeHandler(handler)
            for handler in handlers:
                logger.addHandler(handler)
        sys.unraisablehook = kept[2]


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


@pytest_asyncio.fixture(scope="session")
async def app_role_engine(
    db_preflight: DatabasePreflight, db_schema: str, db_engine: AsyncEngine
) -> AsyncIterator[AsyncEngine]:
    """An engine on the worker schema that connects as the app's test login.

    The login, `daimon_app_test`, is neither superuser nor exempt from row policies, so a
    policy binds it as it binds the app. Its setup runs as the database's owner through
    `db_engine`, which builds the schema the login is granted; an owner that cannot create
    roles skips the test. The engine is all it yields: a test sets the workspace itself.
    Import lazily so collection reads no database address and loads no models.
    """
    from daimon.testing.world.app_role import open_app_role_engine

    async with open_app_role_engine(db_engine, db_preflight.url, db_schema) as engine:
        yield engine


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
