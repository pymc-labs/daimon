"""``python -m daimon.adapters.web``: settings gate, logging, Sentry, runtime, uvicorn."""

from __future__ import annotations

import asyncio
import signal
import sys
from types import FrameType

import structlog
import uvicorn
from daimon.adapters.web.app import create_app
from daimon.adapters.web.boot_sweep import (
    sweep_expired_artifacts_forever,
    sweep_expired_web_sessions_forever,
    sweep_orphaned_web_turns,
    sweep_stale_web_uploads_forever,
)
from daimon.adapters.web.nodes import NodeConfigError, build_nodes
from daimon.adapters.web.owner_link import owner_link
from daimon.adapters.web.runtime import build_runtime
from daimon.adapters.web.server_skills import server_skills_node, sync_server_skills_forever
from daimon.adapters.web.single_process import WebProcessAlreadyRunning
from daimon.adapters.web.turns import WebTurns
from daimon.adapters.web.watch_runner import WebWatchRunner
from daimon.core.config import Settings, WebSettings, load_settings
from daimon.core.logging_setup import configure_logging, mark_shutting_down
from daimon.core.observability import init_sentry
from daimon.core.runtime_health import log_runtime_started
from daimon.core.turn.runtimes import preload_channel_runtimes
from sentry_sdk.integrations.asyncio import AsyncioIntegration
from sqlalchemy.exc import SQLAlchemyError

log = structlog.get_logger()

#: On shutdown, running turns get this long to finish before they are stopped.
DRAIN_S = 60.0
#: What is open after that, such as the page of a workflow run, connects to the next process.
CLOSE_S = 5


class _Server(uvicorn.Server):
    """Keeps the app reachable while running turns drain, then stops. `serve` returns after
    a signal: uvicorn's own handler would raise it again and end the process there."""

    def __init__(self, config: uvicorn.Config, turns: WebTurns | None) -> None:
        super().__init__(config)
        self.turns = turns
        self.stopping: asyncio.Task[None] | None = None

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        if self.stopping is None:
            mark_shutting_down()
            self.stopping = asyncio.get_running_loop().create_task(self._stop())
        elif sig == signal.SIGINT:  # a second Ctrl+C
            self.should_exit = self.force_exit = True

    async def _stop(self) -> None:
        try:
            if self.turns is not None:
                await self.turns.drain(DRAIN_S)
        except (SQLAlchemyError, OSError):  # `_serve` stops the answers that still run
            log.exception("web.drain_failed")
        finally:
            self.should_exit = True


async def main() -> None:
    settings = load_settings()
    configure_logging(settings.log.level, process="web")
    web = settings.web
    if web is None:
        log.info("web adapter disabled", reason="no web settings")
        sys.exit(0)
    if not settings.crypto.keys:
        log.error("web adapter requires DAIMON_CRYPTO__KEYS for token encryption")
        sys.exit(1)
    if not web.dev and not (
        settings.hub.discord_configured
        or settings.hub.slack_configured
        or settings.microsoft_accounts.configured
    ):
        log.error(
            "web.signin.unconfigured",
            hint="set the Discord or Slack app of DAIMON_HUB__*, or DAIMON_MICROSOFT_ACCOUNTS__*",
        )
        sys.exit(1)
    try:
        build_nodes(settings)
    except NodeConfigError as exc:
        log.error("web.nodes.misconfigured", error=str(exc))
        sys.exit(1)
    init_sentry(
        dsn=settings.sentry.dsn.get_secret_value() if settings.sentry.dsn else None,
        environment=settings.sentry.environment,
        process="web",
        release=None,
        traces_sample_rate=settings.sentry.traces_sample_rate,
        integrations=[AsyncioIntegration()],
    )
    try:
        await _serve(settings, web)
    except WebProcessAlreadyRunning:
        log.error(
            "web.process.already_running",
            hint="one web process per deployment: stop the running one before starting another",
        )
        sys.exit(1)


async def _serve(settings: Settings, web: WebSettings) -> None:
    async with build_runtime(settings) as runtime:
        if runtime.turns is not None:
            await sweep_orphaned_web_turns(runtime.turns.deps.anthropic, runtime.sessionmaker)
        server = _Server(
            uvicorn.Config(
                create_app(runtime),
                host="0.0.0.0",
                port=web.port,
                log_config=None,  # JSON chain already configured; uvicorn uses structlog.
                # The client's address behind a reverse proxy, for per-address limits.
                forwarded_allow_ips=web.forwarded_allow_ips,
                timeout_graceful_shutdown=CLOSE_S,
            ),
            runtime.turns,
        )
        log_runtime_started("web")
        await preload_channel_runtimes()
        log.info("starting_web_adapter", port=web.port)
        sweepers = [
            asyncio.create_task(sweep_expired_web_sessions_forever(runtime.sessionmaker)),
            asyncio.create_task(sweep_stale_web_uploads_forever(runtime.sessionmaker)),
        ]
        watching = None if runtime.turns is None else WebWatchRunner(runtime.turns)

        def draining() -> bool:
            return runtime.turns is not None and runtime.turns.draining

        if watching is not None:
            sweepers.append(asyncio.create_task(watching.wakes(draining)))
        # Pages and their watches run only where a workspace has artifacts.
        if settings.artifact_pages.workspaces != ():
            sweepers.append(
                asyncio.create_task(sweep_expired_artifacts_forever(runtime.sessionmaker))
            )
            if watching is not None:
                sweepers.extend(
                    asyncio.create_task(poller) for poller in watching.reports(draining)
                )
        node = server_skills_node(runtime)
        if node is not None:
            sweepers.append(asyncio.create_task(sync_server_skills_forever(runtime, node)))
        try:
            await server.serve()
        finally:
            for sweeper in sweepers:
                sweeper.cancel()
        if runtime.turns is not None:
            await runtime.turns.drain(0)  # what a forced stop or a failed drain left running


def run() -> None:
    """Console-script entry point: ``daimon-web``, or ``daimon-web owner-link``."""
    if sys.argv[1:2] == ["owner-link"]:
        print(asyncio.run(owner_link(load_settings(), sys.argv[2:])))
        return
    asyncio.run(main())


if __name__ == "__main__":
    run()
