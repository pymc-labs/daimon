"""The worker process: settings, logs, health, then one pass after another until stopped.

It needs two logins. Daimon's own (`DAIMON_DATABASE__URL`) reads which workspaces to copy;
the worker's own (`DAIMON_HISTORY_SYNC__DATABASE_URL`, the `sync_writer` login) writes the
history store. Without the second, or without a Discord bot token, it copies nothing, says
so in one log line, and waits to be stopped, so a deployment that has not set it up runs
as before.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import sys
from datetime import timedelta

import httpx
import structlog
from daimon.adapters.history_sync.company_page import CompanyPage
from daimon.adapters.history_sync.discord_source import DiscordReader
from daimon.adapters.history_sync.drive_api import DriveApi
from daimon.adapters.history_sync.recorder import Recorders
from daimon.adapters.history_sync.store import writer_engine
from daimon.adapters.history_sync.worker import HistorySync
from daimon.core import google_access
from daimon.core.config import Settings, load_settings
from daimon.core.db import build_engine, build_session_factory
from daimon.core.health import start_liveness_responder
from daimon.core.history_meaning import Embedder
from daimon.core.logging_setup import configure_logging
from daimon.core.observability import init_sentry
from daimon.core.runtime_health import log_runtime_started, runtime_health
from sentry_sdk.integrations.asyncio import AsyncioIntegration

log = structlog.get_logger(__name__)

PROCESS = "history_sync"


def _stop_on_signals(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)


async def run(*, settings: Settings | None = None, stop: asyncio.Event | None = None) -> int:
    """The process. Returns its exit code."""
    settings = settings or load_settings()
    configure_logging(settings.log.level)
    init_sentry(
        dsn=settings.sentry.dsn.get_secret_value() if settings.sentry.dsn else None,
        environment=settings.sentry.environment,
        process=PROCESS,
        release=None,
        traces_sample_rate=settings.sentry.traces_sample_rate,
        integrations=[AsyncioIntegration()],
    )
    if stop is None:
        stop = asyncio.Event()
        _stop_on_signals(stop)
    # As the scheduler's: the shared responder on all interfaces, for the container's probe.
    server = await start_liveness_responder(settings.history_sync.health_port)
    try:
        why = _off(settings)
        if why is not None:
            log_runtime_started(PROCESS)
            log.warning("history_sync.off", why=why)
            await stop.wait()
            return 0
        return await _serve(settings, stop)
    finally:
        server.close()
        await server.wait_closed()


def _off(settings: Settings) -> str | None:
    """Why the worker copies nothing, in an operator's words; None when it copies."""
    if settings.history_sync.database_url is None:
        return "DAIMON_HISTORY_SYNC__DATABASE_URL is unset"
    if settings.discord is None:
        return "no Discord bot token (DAIMON_DISCORD__BOT_TOKEN)"
    return None


async def _serve(settings: Settings, stop: asyncio.Event) -> int:
    sync = settings.history_sync
    assert sync.database_url is not None and settings.discord is not None
    # Daimon's own login reads workspaces, switches and policies, one session at a time; the
    # shared builder hides bound values in errors and wants room for its session fences.
    engine = build_engine(
        str(settings.database.url),
        pool_size=2,
        max_overflow=2,
        pool_timeout=settings.database.pool_timeout,
    )
    writer = writer_engine(sync.database_url.get_secret_value())
    discord = DiscordReader(settings.discord.bot_token.get_secret_value(), stop=stop)
    key = settings.history_search.embeddings_key
    meaning = None if key is None else httpx.AsyncClient(timeout=httpx.Timeout(30.0))
    if meaning is None:
        log.info("history_sync.meaning_off", why="DAIMON_HISTORY_SEARCH__EMBEDDINGS_KEY is unset")
    sessions = build_session_factory(
        engine,
        crypto_keys=tuple(k.get_secret_value() for k in settings.crypto.keys),
        allow_plaintext=settings.crypto.allow_plaintext,
    )
    recorder_http = httpx.AsyncClient(timeout=httpx.Timeout(sync.recorder_timeout_s))
    recorders = Recorders(sessions, recorder_http, timeout_s=sync.recorder_timeout_s)
    posts_http = httpx.AsyncClient(timeout=httpx.Timeout(sync.posts_timeout_s))
    company_page = CompanyPage(posts_http, version=sync.posts_api_version.strip())
    drive_http = httpx.AsyncClient(timeout=httpx.Timeout(sync.drive_timeout_s))
    # The Drive reader (`history_copy.drive_access`) acts in Google through the operator's
    # binding, read from these settings.
    google_access.use_operator(lambda: settings.google_delegation)
    worker = HistorySync(
        sessions,
        writer,
        discord,
        stop=stop,
        room_pages=sync.room_pages_per_pass,
        workspace_pages=sync.workspace_pages_per_pass,
        recheck=timedelta(hours=sync.recheck_hours),
        recheck_pages=sync.recheck_pages_per_room,
        sweep_pages=sync.sweep_pages_per_room,
        recorder=recorders,
        meeting_pages=sync.meeting_pages_per_pass,
        meeting_reads=sync.meeting_reads_per_pass,
        company_page=company_page,
        post_pages=sync.post_pages_per_pass,
        drive=DriveApi(drive_http),
        drive_pages=sync.drive_pages_per_pass,
        drive_reads=sync.drive_reads_per_pass,
        embedder=None
        if key is None or meaning is None
        else Embedder(key.get_secret_value(), client=meaning),
        embed_batch=sync.embed_batch_size,
        embed_cap=sync.embed_windows_per_pass,
        embed_seconds=sync.embed_seconds_per_pass,
    )
    try:
        async with runtime_health(PROCESS, engine, settings.observability.health_interval_s):
            await worker.run(interval_s=sync.pass_interval_s)
    finally:
        await discord.aclose()
        if meaning is not None:
            await meaning.aclose()
        await recorder_http.aclose()
        await posts_http.aclose()
        await drive_http.aclose()
        await writer.dispose()
        await engine.dispose()
    return 0


def run_sync() -> None:
    """`python -m daimon.adapters.history_sync`."""
    sys.exit(asyncio.run(run()))
