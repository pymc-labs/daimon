"""``python -m daimon.adapters.slack`` entrypoint.

Boots the Socket Mode listener: settings gate → logging → Sentry → runtime →
SocketModeClient + listener registration → SIGTERM drain handler → 8083 liveness
responder → event loop.  Mirrors discord/__main__.py exactly.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import sys
from typing import cast

import structlog
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.boot_sweep import run_boot_sweep
from daimon.adapters.slack.member_sync import SlackMemberSync
from daimon.adapters.slack.runtime import build_runtime
from daimon.core.config import load_settings
from daimon.core.health import start_liveness_responder
from daimon.core.logging_setup import configure_logging, mark_shutting_down
from daimon.core.observability import init_sentry
from daimon.core.runtime_health import runtime_health
from daimon.core.turn.runtimes import preload_channel_runtimes
from sentry_sdk.integrations.asyncio import AsyncioIntegration
from slack_sdk.socket_mode.aiohttp import SocketModeClient
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.ext.asyncio import AsyncEngine

log = structlog.get_logger()


async def _shutdown(app: SlackApp, client: SocketModeClient, stop: asyncio.Event) -> None:
    """Graceful shutdown: drain in-flight turns then signal main() to exit."""
    await app.drain_and_close(client)
    stop.set()


async def main() -> None:
    settings = load_settings()
    if settings.slack is None:
        log.info("slack adapter disabled", reason="no slack settings")
        sys.exit(0)
    if not settings.crypto.keys:
        log.error("slack adapter requires DAIMON_CRYPTO__KEYS for token decryption")
        sys.exit(1)
    # Configure the JSON log chain BEFORE the first log line so it takes effect.
    configure_logging(settings.log.level, process="slack")
    init_sentry(
        dsn=settings.sentry.dsn.get_secret_value() if settings.sentry.dsn else None,
        environment=settings.sentry.environment,
        process="slack",
        release=None,
        traces_sample_rate=settings.sentry.traces_sample_rate,
        integrations=[AsyncioIntegration()],
    )
    async with build_runtime(settings) as runtime:
        member_sync = SlackMemberSync(runtime)
        app = SlackApp(runtime=runtime, member_sync=member_sync)
        client = SocketModeClient(
            app_token=settings.slack.app_token.get_secret_value(),
            web_client=AsyncWebClient(session=runtime.slack_http),
        )
        client.socket_mode_request_listeners.append(app.on_request)  # pyright: ignore[reportUnknownMemberType]  # slack_sdk list attr
        client.message_listeners.append(member_sync.on_socket_message)  # pyright: ignore[reportUnknownMemberType]  # slack_sdk list attr

        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        # Keep strong references to drain tasks — asyncio holds weak refs only.
        _bg_tasks: set[asyncio.Task[None]] = set()

        def _on_signal() -> None:
            mark_shutting_down()
            if app.draining:  # re-entry guard: second signal is a no-op
                return
            task: asyncio.Task[None] = asyncio.create_task(_shutdown(app, client, stop))
            _bg_tasks.add(task)
            task.add_done_callback(_bg_tasks.discard)

        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, _on_signal)

        # 8083 liveness responder co-located on the asyncio loop so a hung
        # loop fails the probe and Fly restarts the process.
        health_server = await start_liveness_responder(settings.slack.health_port)
        await preload_channel_runtimes()  # before recovery or any listener runs a turn
        log.info("starting_slack_listener", health_port=settings.slack.health_port)
        try:
            # Recovery must take its marker snapshot before any turn can
            # register a new active card. Event handlers wait on this task.
            app.start_orphan_recovery()
            await client.connect()
            # Due wakes (timers, background completions) run in their thread
            # through the same dispatch a form submission uses.
            app.start_wake_poller()
            app.start_github_request_expiry_poller()
            app.start_connect_notice_poller()
            app.start_channel_listing()
            app.start_delivery_poller()
            # Boot-time reconcile sweep, in the background so a slow provider
            # cannot delay mention handling. A crash is logged, never raised —
            # the listener must outlive its sweep.
            sweep_task: asyncio.Task[None] = asyncio.create_task(
                run_boot_sweep(
                    anthropic=runtime.anthropic,
                    sessionmaker=runtime.sessionmaker,
                    defaults_root=settings.defaults_root,
                    deployment_default=runtime.deployment_default,
                    public_url=(
                        str(settings.mcp.public_url)
                        if settings.mcp.public_url is not None
                        else None
                    ),
                    settings=settings,
                )
            )
            _bg_tasks.add(sweep_task)
            # Member lists for web access, likewise in the background, loaded again after
            # a reconnect and every few hours.
            members_task = asyncio.create_task(member_sync.keep_loaded())
            _bg_tasks.add(members_task)

            def _on_sweep_done(task: asyncio.Task[None]) -> None:
                _bg_tasks.discard(task)
                if not task.cancelled() and task.exception() is not None:
                    event = (
                        "slack.boot_sweep_crashed"
                        if task is sweep_task
                        else "slack.members.crashed"
                    )
                    log.error(event, exc_info=task.exception())

            sweep_task.add_done_callback(_on_sweep_done)
            members_task.add_done_callback(_on_sweep_done)
            async with runtime_health(
                "slack",
                cast(AsyncEngine, runtime.sessionmaker.kw["bind"]),
                settings.observability.health_interval_s,
                lambda: (app.turn_queue.in_flight(), app.turn_queue.in_flight_max()),
            ):
                await stop.wait()  # released by _shutdown after drain completes
        finally:
            health_server.close()
            await health_server.wait_closed()


def run() -> None:
    asyncio.run(main())


if __name__ == "__main__":
    run()
