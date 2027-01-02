"""``python -m daimon.adapters.teams``: settings gate, logging, Sentry, runtime, uvicorn.

SIGINT/SIGTERM run the lifespan shutdown: a bounded turn drain, then the SDK app stops.
So does losing the owner key, and the process then exits with 1.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
import time
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from types import FrameType

import structlog
import uvicorn
from daimon.adapters.teams.app import DRAIN_GRACE_S
from daimon.adapters.teams.http_service import create_teams_http_service
from daimon.adapters.teams.runtime import TeamsRuntime, build_runtime
from daimon.core.config import load_settings
from daimon.core.logging_setup import configure_logging
from daimon.core.observability import init_sentry
from daimon.core.process_owner import HardExit, stop_on_owner_loss
from daimon.core.runtime_health import log_runtime_started
from daimon.core.stores.worker_ownership import OWNER_HARD_EXIT_S
from daimon.core.turn.runtimes import preload_channel_runtimes
from microsoft_teams.common import Client
from sentry_sdk.integrations.asyncio import AsyncioIntegration

log = structlog.get_logger()


# How long a writer waits for open requests, inside the minute its turns have from the signal.
HTTP_GRACE_S = 5
# A stop with `teams_message_lifecycle` off: one wait follows the other there. Requests that are
# open have the 100 s of a chat service, though uvicorn would wait for ever; then the turns have
# their `DRAIN_GRACE_S`, from the end of the requests; then clients and engines close.
READER_STOP_LIMIT_S = OWNER_HARD_EXIT_S + DRAIN_GRACE_S + 40.0


class _Server(uvicorn.Server):
    """`serve` returns after a signal: uvicorn's own handler would raise it again and end
    the process before the runtime is closed.

    `on_stop` runs in the signal handler, so it may only set flags."""

    def __init__(self, config: uvicorn.Config, on_stop: Callable[[], None] = lambda: None) -> None:
        super().__init__(config)
        self._on_stop = on_stop

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        self._on_stop()
        if self.should_exit and sig == signal.SIGINT:  # a second Ctrl+C
            self.force_exit = True
        self.should_exit = True


async def main(
    *,
    build: Callable[..., AbstractAsyncContextManager[TeamsRuntime]] = build_runtime,
    client: Client | None = None,
    hard_exit: HardExit | None = None,
) -> None:
    """Serve until told to stop; `client` is the Teams SDK's outbound HTTP, its own by default.
    `hard_exit` ends the process when a stop hangs."""
    hard_exit = hard_exit or HardExit()
    settings = load_settings()
    if settings.teams is None:
        log.info("teams adapter disabled", reason="no teams settings")
        sys.exit(0)
    if not settings.crypto.keys:
        log.error("teams adapter requires DAIMON_CRYPTO__KEYS for token decryption")
        sys.exit(1)
    # Configure the JSON log chain BEFORE the first log line so it takes effect.
    configure_logging(settings.log.level, process="teams")
    init_sentry(
        dsn=settings.sentry.dsn.get_secret_value() if settings.sentry.dsn else None,
        environment=settings.sentry.environment,
        process="teams",
        release=None,
        traces_sample_rate=settings.sentry.traces_sample_rate,
        integrations=[AsyncioIntegration()],
    )
    async with hard_exit.leaving(), build(settings, hard_exit=hard_exit) as runtime:
        service = create_teams_http_service(settings=settings.teams, runtime=runtime, client=client)

        if not runtime.writes_messages:
            hard_exit.limit_s = READER_STOP_LIMIT_S
        loop = asyncio.get_running_loop()

        def end_taking_over() -> None:
            # From this instant nothing new starts. The rest waits for the loop's next step: a
            # signal can interrupt the queue half-way through a change.
            service.turns.taking_over_ended = True
            loop.call_soon_threadsafe(service.turns.begin_stop, time.monotonic())
            loop.call_soon_threadsafe(hard_exit.begin)

        server = _Server(
            uvicorn.Config(
                service.app,
                host="0.0.0.0",
                port=settings.teams.port,
                log_config=None,  # JSON chain already configured; uvicorn uses structlog.
                timeout_graceful_shutdown=HTTP_GRACE_S if runtime.writes_messages else None,
            ),
            on_stop=end_taking_over,
        )
        log_runtime_started("teams")  # Teams has no health heartbeat to log it
        await preload_channel_runtimes()
        log.info("starting_teams_adapter", port=settings.teams.port)
        lost = runtime.heartbeat.lost

        def stop() -> None:
            hard_exit.begin(OWNER_HARD_EXIT_S)  # its successor counts on that
            # Intake ends here: what arrives until the socket closes is held, not run.
            service.turns.taking_over_ended = True
            service.turns.begin_stop(time.monotonic())
            service.turns.draining = True
            server.should_exit = True

        stopper = asyncio.create_task(stop_on_owner_loss(lost, stop), name="teams.owner-loss")
        try:
            await server.serve()
        finally:
            # Whatever ended the serving: first, before anything is cancelled or waited for.
            hard_exit.begin()
            service.turns.begin_stop(time.monotonic())
            stopper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stopper
            await service.turns.end_without_drain()
    if lost.is_set():
        sys.exit(1)


def run() -> None:
    """Console-script entry point (``daimon-teams``)."""
    asyncio.run(main(hard_exit=HardExit(os._exit)))


if __name__ == "__main__":
    run()
