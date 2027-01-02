"""``python -m daimon.adapters.slack`` entrypoint.

Boots the Socket Mode listener: settings gate → logging → Sentry → runtime, which takes the
process's owner key → SocketModeClient + listener registration → signal handlers → 8083
liveness responder → recovery → socket → pollers.

Every way out goes through one drain with one time limit: a signal, an error while starting,
and the loss of the owner key, after which the process exits with 1.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
from collections.abc import Callable, Coroutine
from contextlib import AbstractAsyncContextManager
from typing import Any, cast

import structlog
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.boot_sweep import run_boot_sweep
from daimon.adapters.slack.member_sync import SlackMemberSync
from daimon.adapters.slack.runtime import SlackRuntime, build_runtime, cut_off
from daimon.core.config import SlackSettings, load_settings
from daimon.core.health import start_liveness_responder
from daimon.core.logging_setup import configure_logging, mark_shutting_down
from daimon.core.observability import init_sentry
from daimon.core.process_owner import HardExit, stop_on_owner_loss
from daimon.core.runtime_health import runtime_health
from daimon.core.turn.lifecycle import finish_cleanup
from daimon.core.turn.runtimes import preload_channel_runtimes
from sentry_sdk.integrations.asyncio import AsyncioIntegration
from slack_sdk.socket_mode.aiohttp import SocketModeClient
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.ext.asyncio import AsyncEngine

log = structlog.get_logger()

# The liveness responder and the health log close in an instant; this is only so that neither
# can hold up the rest.
_RESPONDER_CLOSE_S = 1.0

# The loop keeps only weak references to tasks, and a start that was given up has no other.
_given_up: set[asyncio.Task[Any]] = set()


def open_socket(settings: SlackSettings, runtime: SlackRuntime) -> SocketModeClient:
    """The Socket Mode client, not connected yet; its Web API calls share the runtime's session."""
    return SocketModeClient(
        app_token=settings.app_token.get_secret_value(),
        web_client=AsyncWebClient(session=runtime.slack_http),
    )


async def _ended_before(task: asyncio.Task[Any], stop: asyncio.Event) -> bool:
    """Wait until `task` has ended or `stop` is set; whether the task has ended."""
    stopped = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({task, stopped}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        stopped.cancel()
    return task.done()


async def _unless_stopped(work: Coroutine[Any, Any, None], stop: asyncio.Event) -> None:
    """Run a step of the start to its end, or until `stop` is set.

    The step is then cancelled and not waited for, since it may hang in a thread or for as
    long as Slack tells it to wait.
    """
    task = asyncio.create_task(work)

    def given_up(done: asyncio.Task[None]) -> None:
        _given_up.discard(done)
        if not done.cancelled() and (error := done.exception()) is not None:
            log.warning("slack.start.late_error", error_type=type(error).__name__)

    try:
        if await _ended_before(task, stop):
            task.result()
    finally:
        if not task.done():
            _given_up.add(task)
            task.add_done_callback(given_up)
            task.cancel()


async def main(
    *,
    build: Callable[..., AbstractAsyncContextManager[SlackRuntime]] = build_runtime,
    open_client: Callable[[SlackSettings, SlackRuntime], SocketModeClient] = open_socket,
    hard_exit: HardExit | None = None,
) -> None:
    """Listen until told to stop; `open_client` makes the client that connects to Slack.
    `hard_exit` ends the process when a stop hangs."""
    hard_exit = hard_exit or HardExit()
    settings = load_settings()
    slack = settings.slack
    if slack is None:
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
    async with hard_exit.leaving(), build(settings, hard_exit=hard_exit) as runtime:
        member_sync = SlackMemberSync(runtime)
        app = SlackApp(runtime=runtime, member_sync=member_sync)
        client = open_client(slack, runtime)
        client.socket_mode_request_listeners.append(app.on_request)  # pyright: ignore[reportUnknownMemberType]  # slack_sdk list attr
        client.message_listeners.append(member_sync.on_socket_message)  # pyright: ignore[reportUnknownMemberType]  # slack_sdk list attr

        lost = runtime.heartbeat.lost
        stop = asyncio.Event()  # set by whatever ends the process first
        draining: asyncio.Task[None] | None = None
        responder: asyncio.Server | None = None
        health: asyncio.Task[None] | None = None
        # Keep strong references to background tasks — asyncio holds weak refs only.
        _bg_tasks: set[asyncio.Task[None]] = set()

        def begin_shutdown() -> None:
            """Begin the one drain. Intake ends here, not when the drain's task first runs."""
            nonlocal draining
            hard_exit.begin()
            runtime.stop_clock.begin()
            stop.set()
            app.begin_stop()
            if draining is None:
                draining = asyncio.create_task(app.drain_and_close(client), name="slack.shutdown")

        def _on_signal() -> None:
            mark_shutting_down()
            begin_shutdown()

        def stopping() -> bool:
            # A loss can come in the very step in which a start returns; the task that turns
            # it into a stop runs only after that.
            return stop.is_set() or lost.is_set()

        async def report_health() -> None:
            async with runtime_health(
                "slack",
                cast(AsyncEngine, runtime.sessionmaker.kw["bind"]),
                settings.observability.health_interval_s,
                lambda: (app.turn_queue.in_flight(), app.turn_queue.in_flight_max()),
            ):
                await asyncio.Event().wait()  # until cancelled, after the drain

        async def serve() -> None:
            nonlocal responder, health
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                with contextlib.suppress(NotImplementedError):
                    loop.add_signal_handler(sig, _on_signal)
            # 8083 liveness responder co-located on the asyncio loop so a hung
            # loop fails the probe and Fly restarts the process. Never cancelled: it only
            # binds a local port, and cut off once it listens, nobody could close it.
            responder = await start_liveness_responder(slack.health_port)
            if stopping():
                return
            # Before recovery or any listener runs a turn.
            await _unless_stopped(preload_channel_runtimes(), stop)
            if stopping():
                return
            log.info("starting_slack_listener", health_port=slack.health_port)
            # Recovery must take its marker snapshot before any turn can
            # register a new active card. Event handlers wait on this task.
            app.start_orphan_recovery()
            # Before the socket, whose connect can retry for ever: notices need none.
            app.start_message_pass()
            await _unless_stopped(client.connect(), stop)
            if stopping():
                return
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
            # A task of its own: entering it can hang, and it goes on until the drain is over.
            health = asyncio.create_task(report_health(), name="slack.health")
            if await _ended_before(health, stop):
                health.result()

        async def drain() -> None:
            begin_shutdown()
            assert draining is not None
            try:
                if await cut_off(runtime.stop_clock.left_to_drain(), draining):
                    log.error("slack.drain_abandoned")
            except Exception:
                log.exception("slack.drain_failed")
                raise

        async def end_messages() -> None:
            """Whatever became of the drain, a cancel included: the pass is closed before the
            clients close and the owner key goes back. After a whole drain it already is."""
            app.give_up()
            await app.messages_ended()

        async def end_health() -> None:
            if health is not None and not health.done():
                health.cancel()
                await asyncio.wait(
                    {health}, timeout=min(_RESPONDER_CLOSE_S, runtime.stop_clock.left())
                )

        async def close_responder() -> None:
            if responder is not None:
                responder.close()
                await cut_off(
                    min(_RESPONDER_CLOSE_S, runtime.stop_clock.left()), responder.wait_closed()
                )

        stopper = asyncio.create_task(
            stop_on_owner_loss(lost, begin_shutdown), name="slack.owner-loss"
        )
        try:
            # In this order, whatever fails; the first error leaves `main`.
            await finish_cleanup(serve, drain, end_messages, end_health, close_responder)
        finally:
            stopper.cancel()
            await asyncio.wait({stopper})
    if lost.is_set():
        sys.exit(1)


def run() -> None:
    asyncio.run(main(hard_exit=HardExit(os._exit)))


if __name__ == "__main__":
    run()
